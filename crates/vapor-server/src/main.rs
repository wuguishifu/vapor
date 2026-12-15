use std::ffi::OsString;
use std::io::IsTerminal;
use std::process::ExitCode;

use clap::{CommandFactory, FromArgMatches, Parser};
use tracing::{error, info};
use vapor_server::config::LogLevel;
use vapor_server::{Config, Server, health};

// Values are allocated and freed in megabyte chunks by many threads at once, and freeing one
// has to give the memory back to the system. mimalloc does that once `MIMALLOC_PURGE_DELAY` has
// passed, and only when something later prompts it: the image sets the delay to 0, so freed
// chunks go back at once. See "Giving memory back" in docs/design.md.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// An in-memory key-value store that speaks the Redis protocol and stores values of any size.
#[derive(Debug, Parser)]
#[command(name = "vapor", version = vapor_server::VERSION)]
struct Cli {
    #[command(flatten)]
    config: Config,

    /// Check that the server these settings describe is answering, and exit: 0 if it is
    #[arg(long)]
    healthcheck: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if cli.healthcheck {
        return healthcheck();
    }
    let config = cli.config;
    init_logging(config.loglevel);

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            error!(%error, "couldn't start the runtime");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!(%error, "stopped");
            ExitCode::FAILURE
        }
    }
}

async fn serve(config: Config) -> std::io::Result<()> {
    let (bind, port) = (config.bind.clone(), config.port);
    let server = Server::bind(config).await.map_err(|error| {
        std::io::Error::new(
            error.kind(),
            format!("couldn't listen on {bind}:{port}: {error}"),
        )
    })?;
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none() {
        // The image sets it. Anywhere else, say why memory may not come back when it's freed.
        info!(
            "MIMALLOC_PURGE_DELAY isn't set: freed memory goes back to the system a second or \
             more after it's freed, and not at all while the server is idle. Set it to 0, as \
             the image does, to give it back at once"
        );
    }
    info!(
        version = vapor_server::VERSION,
        address = %server.local_addr(),
        "ready to accept connections"
    );
    server.run(shutdown_signal()).await
}

/// Resolves when the process is asked to stop: `SIGTERM` (what `docker stop` and Kubernetes
/// send) or `SIGINT` (Ctrl-C).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let (Ok(mut terminate), Ok(mut interrupt)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) else {
            // Without handlers the signals end the process as they always would.
            error!("couldn't listen for signals");
            return std::future::pending().await;
        };
        let name = tokio::select! {
            _ = terminate.recv() => "SIGTERM",
            _ = interrupt.recv() => "SIGINT",
        };
        info!(signal = name, "stopping");
    }
    #[cfg(not(unix))]
    {
        if tokio::signal::ctrl_c().await.is_err() {
            return std::future::pending().await;
        }
        info!("stopping");
    }
}

/// Redis's log levels, as the nearest of `tracing`'s.
fn init_logging(level: LogLevel) {
    let level = match level {
        LogLevel::Debug => tracing::Level::TRACE,
        LogLevel::Verbose => tracing::Level::DEBUG,
        LogLevel::Notice => tracing::Level::INFO,
        LogLevel::Warning => tracing::Level::WARN,
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(std::io::stderr)
        // Colors for someone watching, and plain text for whatever collects the log.
        .with_ansi(std::io::stderr().is_terminal())
        .init();
}

/// `vapor --healthcheck`. The server to check is the one this container runs, so its settings
/// are that server's arguments, then this command's own, over the environment they share.
fn healthcheck() -> ExitCode {
    let mut args: Vec<OsString> = std::env::args_os().take(1).collect();
    args.extend(health::server_args("vapor"));
    args.extend(std::env::args_os().skip(1));
    let command = Cli::command().args_override_self(true);
    let config = match command
        .try_get_matches_from(args)
        .and_then(|matches| Cli::from_arg_matches(&matches))
    {
        Ok(cli) => cli.config,
        // The server's own arguments didn't parse here, which they did for the server: go by
        // this command's alone.
        Err(_) => Cli::parse().config,
    };
    match health::check(&config) {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!("unhealthy: {reason}");
            ExitCode::FAILURE
        }
    }
}
