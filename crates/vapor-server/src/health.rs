//! `vapor --healthcheck`: asks a running server whether it's answering.
//!
//! The image is `scratch`, with no shell and no `redis-cli`, so its `HEALTHCHECK` can only run
//! the binary it has.

use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use crate::config::Config;

/// How long the server gets to answer.
const PATIENCE: Duration = Duration::from_secs(2);

/// Checks that the server `config` describes answers a `PING`.
///
/// A server that asks for a password is answering, and so is one that has no room for another
/// client: both count as healthy. That keeps the check independent of the password, which
/// `CONFIG SET` can change, and keeps a full server from being restarted for being busy.
pub fn check(config: &Config) -> Result<(), String> {
    let addr = target(config).map_err(|error| format!("{}: {error}", config.bind))?;
    let reply = ping(addr).map_err(|error| format!("{addr}: {error}"))?;
    if is_healthy(&reply) {
        Ok(())
    } else {
        let reply = String::from_utf8_lossy(&reply);
        Err(format!("{addr}: unexpected reply {:?}", reply.trim_end()))
    }
}

/// Where to reach a server that listens on `config.bind`: on the same address, or on the
/// loopback address if it listens on all of them.
fn target(config: &Config) -> io::Result<SocketAddr> {
    let ip = match config.bind.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.into(),
        Ok(IpAddr::V6(ip)) if ip.is_unspecified() => Ipv6Addr::LOCALHOST.into(),
        Ok(ip) => ip,
        // A name. The server binds to the first address it resolves to as well.
        Err(_) => {
            return (config.bind.as_str(), config.port)
                .to_socket_addrs()?
                .next()
                .ok_or_else(|| io::Error::other("the name has no address"));
        }
    };
    Ok(SocketAddr::new(ip, config.port))
}

fn ping(addr: SocketAddr) -> io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect_timeout(&addr, PATIENCE)?;
    stream.set_read_timeout(Some(PATIENCE))?;
    stream.set_write_timeout(Some(PATIENCE))?;
    stream.write_all(b"PING\r\n")?;
    // One line. Every reply that counts is shorter than this.
    let mut reply = Vec::with_capacity(64);
    let mut byte = [0];
    while reply.len() < 256 && !reply.ends_with(b"\r\n") {
        if stream.read(&mut byte)? == 0 {
            break;
        }
        reply.push(byte[0]);
    }
    Ok(reply)
}

fn is_healthy(reply: &[u8]) -> bool {
    reply == b"+PONG\r\n"
        || reply.starts_with(b"-NOAUTH ")
        || reply == b"-ERR max number of clients reached\r\n"
}

/// The arguments the server in this container was started with, if this process is in a
/// container whose main process is `program`.
///
/// A health check runs with the image's environment but not with the arguments given to
/// `docker run`, so `docker run vapor --port 7000` would otherwise be checked on the default
/// port for ever. On Linux the main process's command line is readable at `/proc/1/cmdline`.
/// With `docker run --init` the main process is the init, and the server's command line follows
/// it there.
pub fn server_args(program: &str) -> Vec<OsString> {
    if !cfg!(target_os = "linux") || std::process::id() == 1 {
        return Vec::new();
    }
    match std::fs::read("/proc/1/cmdline") {
        Ok(command_line) => args_after_program(&command_line, program),
        Err(_) => Vec::new(),
    }
}

/// The arguments after `program` in a command line as `/proc/<pid>/cmdline` gives one: each
/// argument followed by a NUL byte. Empty if `program` isn't there.
fn args_after_program(command_line: &[u8], program: &str) -> Vec<OsString> {
    let mut args = command_line
        .strip_suffix(b"\0")
        .unwrap_or(command_line)
        .split(|&byte| byte == 0)
        .map(|arg| String::from_utf8_lossy(arg).into_owned());
    let is_program = |arg: &String| arg.rsplit('/').next() == Some(program);
    if !args.any(|arg| is_program(&arg)) {
        return Vec::new();
    }
    args.map(OsString::from).collect()
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    fn config(bind: &str, port: u16) -> Config {
        Config {
            bind: bind.to_owned(),
            port,
            ..Config::default()
        }
    }

    #[test]
    fn a_server_on_every_address_is_reached_on_loopback() {
        assert_eq!(
            target(&config("0.0.0.0", 7000)).unwrap(),
            "127.0.0.1:7000".parse().unwrap()
        );
        assert_eq!(
            target(&config("::", 7000)).unwrap(),
            "[::1]:7000".parse().unwrap()
        );
        assert_eq!(
            target(&config("10.1.2.3", 6379)).unwrap(),
            "10.1.2.3:6379".parse().unwrap()
        );
        assert!(
            target(&config("localhost", 6379))
                .unwrap()
                .ip()
                .is_loopback()
        );
    }

    #[test]
    fn which_replies_count_as_healthy() {
        assert!(is_healthy(b"+PONG\r\n"));
        assert!(is_healthy(b"-NOAUTH Authentication required.\r\n"));
        assert!(is_healthy(b"-ERR max number of clients reached\r\n"));
        assert!(!is_healthy(b""));
        assert!(!is_healthy(b"+PONG"));
        assert!(!is_healthy(b"-LOADING server is loading\r\n"));
        assert!(!is_healthy(b"HTTP/1.1 400 Bad Request\r\n"));
    }

    /// Something that answers one connection with `reply`.
    fn answering(reply: &'static [u8]) -> (Config, std::thread::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut sent = [0; 6];
            stream.read_exact(&mut sent).unwrap();
            stream.write_all(reply).unwrap();
            sent.to_vec()
        });
        (config("127.0.0.1", port), server)
    }

    #[test]
    fn the_check_sends_a_ping_and_reads_the_reply() {
        let (config, server) = answering(b"+PONG\r\n");
        assert_eq!(check(&config), Ok(()));
        assert_eq!(server.join().unwrap(), b"PING\r\n");

        let (config, server) = answering(b"-ERR nope\r\n");
        let error = check(&config).unwrap_err();
        assert!(error.ends_with("unexpected reply \"-ERR nope\""), "{error}");
        server.join().unwrap();
    }

    #[test]
    fn nothing_listening_is_unhealthy() {
        // Bound and dropped, so the port is free and nothing answers on it.
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        assert!(check(&config("127.0.0.1", port)).is_err());
    }

    #[test]
    fn the_server_s_arguments_are_read_from_its_command_line() {
        let args = |command_line: &[u8]| args_after_program(command_line, "vapor");
        assert_eq!(
            args(b"/usr/local/bin/vapor\0--port\x007000\0"),
            ["--port", "7000"]
        );
        assert_eq!(
            args(b"/sbin/docker-init\0--\0/usr/local/bin/vapor\0--port\x007000\0"),
            ["--port", "7000"]
        );
        assert!(args(b"/usr/local/bin/vapor\0").is_empty());
        assert!(args(b"vapor").is_empty());
        // Some other program's arguments aren't the server's.
        assert!(args(b"/bin/sh\0-c\0sleep 1\0").is_empty());
        assert!(args(b"").is_empty());
    }
}
