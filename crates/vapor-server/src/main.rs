use std::ffi::OsString;
use std::io::IsTerminal;
use std::process::ExitCode;
use std::time::Duration;

use clap::{CommandFactory, FromArgMatches, Parser};
use tracing::{error, info, warn};
use vapor_server::config::LogLevel;
use vapor_server::{Config, Server, health};

// Values are allocated and freed in megabyte chunks by many threads at once, and freeing one
// has to give the memory back to the system: `give_memory_back` sees to that. See "Giving memory
// back" in docs/design.md.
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
    give_memory_back();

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
    info!(
        version = vapor_server::VERSION,
        address = %server.local_addr(),
        "ready to accept connections"
    );
    server.run(shutdown_signal()).await
}

/// Starts a thread that has mimalloc give freed memory back to the system ten times a second, for
/// as long as the process runs.
///
/// mimalloc gives a freed chunk's pages back (purges them) once its purge delay has passed, a
/// second by default, but only when a later allocation or free somewhere gets round to checking.
/// A server that goes quiet after a burst would keep its peak for good. This thread is what gets
/// round to it on an idle server, so memory goes back within the delay and a tick of it being
/// freed. It purges no more often than mimalloc does by itself on a busy server, at most once a
/// delay, so an upload that replaces a value still mostly reuses the old value's pages; purging
/// every chunk as it's freed (`MIMALLOC_PURGE_DELAY=0`) made such uploads two to six times
/// slower.
///
/// The thread changes none of mimalloc's settings, so an operator's `MIMALLOC_*` variables still
/// apply. With a delay of 0 or -1 nothing is ever waiting to be purged, and each tick is a few
/// loads.
fn give_memory_back() {
    const TICK: Duration = Duration::from_millis(100);
    let spawned = std::thread::Builder::new()
        .name("vapor-purge".to_owned())
        .spawn(move || {
            loop {
                std::thread::sleep(TICK);
                purge_expired();
            }
        });
    if let Err(error) = spawned {
        warn!(%error, "couldn't start the thread that gives freed memory back to the system");
    }
}

/// Has mimalloc purge every arena whose purge delay has passed, whichever threads freed what's in
/// it.
#[allow(unsafe_code)]
fn purge_expired() {
    // Why not safely: the `mimalloc` crate wraps neither call, and nothing else makes mimalloc
    // purge but an allocation or a free that happens to check. Allocating a large block here
    // would do it, but by way of mimalloc's internals, which could change, and the block could
    // take the very pages that are waiting to be purged.
    //
    // SAFETY: both are C functions of the mimalloc that is this process's allocator, declared by
    // `libmimalloc-sys`, the crate that builds it, as its header declares them:
    // `void mi_thread_init(void)` and `void mi_collect(bool force)`. No pointers go in or come
    // out. `mi_thread_init` sets up this thread's heap if it isn't yet, and returns at once if
    // it is: `mi_collect` does nothing on a thread without one, and this thread may never
    // allocate. `mi_collect(false)` frees what this thread's own heap no longer uses, and purges
    // the memory whose delay has passed in the arenas, which every thread's allocations and
    // frees already update at the same time, under mimalloc's own atomics. Neither touches
    // memory of ours, and mimalloc asks nothing more of a caller.
    unsafe {
        libmimalloc_sys::mi_thread_init();
        libmimalloc_sys::mi_collect(false);
    }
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
