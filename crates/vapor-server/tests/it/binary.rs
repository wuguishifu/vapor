//! The `vapor` binary itself: its flags, its environment variables, and how it starts and
//! stops.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

use crate::support::Client;

pub(crate) fn vapor() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_vapor"));
    // Whatever the tests themselves were run with.
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("VAPOR_") {
            command.env_remove(name);
        }
    }
    command
}

fn run(args: &[&str]) -> Output {
    vapor().args(args).output().expect("couldn't run vapor")
}

#[test]
fn the_version_is_reported_as_the_release_workflow_expects() {
    let output = run(&["--version"]);
    assert!(output.status.success());
    let expected = format!("vapor {}\n", vapor_server::VERSION);
    assert_eq!(String::from_utf8_lossy(&output.stdout), expected);
    assert!(output.stderr.is_empty());
}

#[test]
fn help_lists_every_setting_and_its_variable() {
    let output = run(&["--help"]);
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for flag in [
        "bind",
        "port",
        "requirepass",
        "maxmemory",
        "maxmemory-policy",
        "databases",
        "hz",
        "timeout",
        "tcp-keepalive",
        "maxclients",
        "proto-max-bulk-len",
        "setrange-max-gap",
        "loglevel",
    ] {
        assert!(help.contains(&format!("--{flag}")), "--{flag} in:\n{help}");
        let variable = format!("VAPOR_{}", flag.to_uppercase().replace('-', "_"));
        assert!(help.contains(&variable), "{variable} in:\n{help}");
    }
    assert!(help.contains("--healthcheck"));
}

#[test]
fn a_setting_that_makes_no_sense_is_refused_at_startup() {
    for args in [
        ["--port", "70000"],
        ["--maxmemory", "lots"],
        ["--maxmemory-policy", "allkeys-lfu"],
        ["--databases", "0"],
        ["--hz", "0"],
        ["--loglevel", "chatty"],
        ["--proto-max-bulk-len", "5"],
        ["--setrange-max-gap", "wide"],
        ["--nosuch", "1"],
    ] {
        let output = run(&args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("error:"),
            "{args:?}"
        );
    }
    // And one in the environment.
    let output = vapor().env("VAPOR_HZ", "many").output().unwrap();
    assert_eq!(output.status.code(), Some(2));
}

/// A server started as a process, on a port the system picked.
pub(crate) struct Process {
    pub(crate) child: Child,
    pub(crate) addr: SocketAddr,
    log: std::sync::mpsc::Receiver<String>,
}

impl Process {
    pub(crate) fn start(mut command: Command) -> Process {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("couldn't run vapor");
        // The log goes to standard error. The line that says it's ready also says where.
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (lines, log) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                if lines.send(line).is_err() {
                    break;
                }
            }
        });
        let deadline = Instant::now() + Duration::from_secs(20);
        let addr = loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = log
                .recv_timeout(left)
                .expect("vapor never said it was ready");
            if let Some((_, addr)) = line.split_once("address=") {
                assert!(line.contains("ready to accept connections"), "{line}");
                break addr.trim().parse().expect("an address");
            }
        };
        Process { child, addr, log }
    }

    /// Sends the process a signal, by name (`TERM`). Through the shell, whose `kill` is built
    /// in: a small container may have no `kill` program, and sending a signal from here would
    /// take `unsafe`.
    fn signal(&self, signal: &str) {
        let status = Command::new("sh")
            .args(["-c", &format!("kill -s {signal} {}", self.child.id())])
            .status()
            .expect("couldn't run sh");
        assert!(status.success());
    }

    /// Waits for the process to end by itself, and returns how it did and what it logged.
    fn wait(mut self) -> (ExitStatus, String) {
        let deadline = Instant::now() + Duration::from_secs(20);
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "vapor didn't stop");
            std::thread::sleep(Duration::from_millis(10));
        };
        let log: Vec<String> = self.log.iter().collect();
        (status, log.join("\n"))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn healthcheck(args: &[&str]) -> Output {
    vapor()
        .arg("--healthcheck")
        .args(args)
        .output()
        .expect("couldn't run vapor")
}

#[cfg(unix)]
#[tokio::test]
async fn it_serves_until_it_is_told_to_stop() {
    for signal in ["TERM", "INT"] {
        let mut command = vapor();
        command.args(["--port", "0"]);
        let process = Process::start(command);
        assert!(process.addr.ip().is_loopback());
        let mut client = Client::connect(process.addr).await;
        assert_eq!(client.cmd("PING").await, "+PONG\r\n");
        assert_eq!(client.cmd("ECHO hello").await, "$5\r\nhello\r\n");

        let port = process.addr.port().to_string();
        assert!(healthcheck(&["--port", &port]).status.success());

        process.signal(signal);
        // The connection is closed and the process exits cleanly.
        client.expect_closed().await;
        let (status, log) = process.wait();
        assert_eq!(status.code(), Some(0), "after {signal}:\n{log}");
        assert!(log.contains("stopping") && log.contains("stopped"), "{log}");

        let unhealthy = healthcheck(&["--port", &port]);
        assert_eq!(unhealthy.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&unhealthy.stderr).starts_with("unhealthy: "));
    }
}

#[tokio::test]
async fn settings_are_read_from_the_environment_and_flags_win() {
    let mut command = vapor();
    command
        .env("VAPOR_PORT", "0")
        .env("VAPOR_REQUIREPASS", "from-env")
        .env("VAPOR_MAXMEMORY", "64mb")
        .env("VAPOR_MAXMEMORY_POLICY", "allkeys-lru")
        .env("VAPOR_DATABASES", "3")
        .env("VAPOR_HZ", "25")
        .env("VAPOR_TIMEOUT", "100")
        .env("VAPOR_TCP_KEEPALIVE", "30")
        .env("VAPOR_MAXCLIENTS", "77")
        .env("VAPOR_PROTO_MAX_BULK_LEN", "1gb")
        .env("VAPOR_SETRANGE_MAX_GAP", "2gb")
        .env("VAPOR_LOGLEVEL", "verbose")
        .args(["--maxmemory", "32mb", "--timeout", "200"]);
    let process = Process::start(command);
    let mut client = Client::connect(process.addr).await;
    assert_eq!(
        client.cmd("PING").await,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(client.cmd("AUTH from-env").await, "+OK\r\n");
    for (setting, expected) in [
        ("maxmemory", "33554432"),
        ("maxmemory-policy", "allkeys-lru"),
        ("databases", "3"),
        ("hz", "25"),
        ("timeout", "200"),
        ("tcp-keepalive", "30"),
        ("maxclients", "77"),
        ("proto-max-bulk-len", "1073741824"),
        ("setrange-max-gap", "2147483648"),
        ("loglevel", "verbose"),
    ] {
        let reply = client.cmd(["CONFIG", "GET", setting]).await;
        let value = crate::support::normalize::fields(&reply.value);
        assert_eq!(
            crate::support::normalize::text(&value[setting]),
            expected,
            "{setting}"
        );
    }
    // The health check reads the same environment, and doesn't need the password.
    let port = process.addr.port().to_string();
    let healthy = vapor()
        .arg("--healthcheck")
        .env("VAPOR_PORT", &port)
        .env("VAPOR_REQUIREPASS", "from-env")
        .output()
        .unwrap();
    assert!(
        healthy.status.success(),
        "{}",
        String::from_utf8_lossy(&healthy.stderr)
    );

    // SHUTDOWN ends the process too, as cleanly as a signal.
    client.send("SHUTDOWN").await;
    client.expect_closed().await;
    let (status, log) = process.wait();
    assert_eq!(status.code(), Some(0), "{log}");
}

#[test]
fn a_port_that_is_taken_is_an_error_not_a_hang() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let output = run(&["--port", &port]);
    assert_eq!(output.status.code(), Some(1));
    let log = String::from_utf8_lossy(&output.stderr);
    assert!(
        log.contains(&format!("couldn't listen on 127.0.0.1:{port}")),
        "{log}"
    );
}
