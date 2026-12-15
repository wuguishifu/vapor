//! The oracle: a real Redis 7.4 that differential tests compare vapor with.
//!
//! It's the server at `VAPOR_ORACLE_ADDR` if that's set, and otherwise a `redis:7.4` container
//! this process starts with Docker and that goes away with it. With neither, differential tests
//! are skipped, unless `VAPOR_REQUIRE_ORACLE=1` says they have to run (as CI does).
//!
//! The tests empty the oracle and change its settings. Point `VAPOR_ORACLE_ADDR` at a server
//! that holds nothing anyone wants.

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const IMAGE: &str = "redis:7.4";

struct Oracle {
    addr: SocketAddr,
    /// The container this process started, if it did. Its standard input is what keeps it
    /// alive: when this process ends, however it ends, the pipe closes and the container stops.
    _container: Option<Mutex<Child>>,
}

static ORACLE: OnceLock<Option<Oracle>> = OnceLock::new();

/// Where the oracle is, starting one if need be. `None` means there's none and the test should
/// be skipped. Panics instead if an oracle is required.
pub fn addr() -> Option<SocketAddr> {
    let oracle = ORACLE.get_or_init(|| match find() {
        Ok(oracle) => Some(oracle),
        Err(reason) => {
            if std::env::var("VAPOR_REQUIRE_ORACLE").is_ok_and(|value| value == "1") {
                panic!("VAPOR_REQUIRE_ORACLE=1, but there's no oracle: {reason}");
            }
            eprintln!("skipping the differential tests: {reason}");
            None
        }
    });
    oracle.as_ref().map(|oracle| oracle.addr)
}

fn find() -> Result<Oracle, String> {
    if let Ok(configured) = std::env::var("VAPOR_ORACLE_ADDR")
        && !configured.is_empty()
    {
        let addr = configured
            .to_socket_addrs()
            .ok()
            .and_then(|mut addrs| addrs.next())
            .ok_or_else(|| format!("VAPOR_ORACLE_ADDR={configured} isn't an address"))?;
        wait_until_ready(addr, Duration::from_secs(30))
            .map_err(|error| format!("VAPOR_ORACLE_ADDR={configured}: {error}"))?;
        return Ok(Oracle {
            addr,
            _container: None,
        });
    }
    start_container()
}

/// Starts a Redis container on a free loopback port.
fn start_container() -> Result<Oracle, String> {
    let name = format!(
        "vapor-oracle-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.subsec_nanos())
    );
    // The server runs beside a `cat` that reads the container's standard input, and is killed
    // when that ends. `--rm` then removes the container.
    let script = concat!(
        r#"redis-server --save "" --appendonly no --protected-mode no & "#,
        "cat > /dev/null; kill $!"
    );
    let child = Command::new("docker")
        .args(["run", "--rm", "-i", "--name", &name])
        .args(["-p", "127.0.0.1::6379", IMAGE, "sh", "-c", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| format!("no VAPOR_ORACLE_ADDR, and couldn't run docker: {error}"))?;
    let mut child = Mutex::new(child);

    // The first run may have to pull the image.
    let deadline = Instant::now() + Duration::from_secs(180);
    let addr = loop {
        if let Ok(Some(status)) = child.get_mut().unwrap().try_wait() {
            return Err(format!(
                "no VAPOR_ORACLE_ADDR, and docker run {IMAGE} failed: {status}"
            ));
        }
        let port = Command::new("docker")
            .args(["port", &name, "6379/tcp"])
            .stderr(Stdio::null())
            .output()
            .ok()
            .filter(|output| output.status.success())
            .and_then(|output| String::from_utf8(output.stdout).ok())
            .and_then(|out| out.lines().next().and_then(|line| line.trim().parse().ok()));
        if let Some(addr) = port {
            break addr;
        }
        if Instant::now() > deadline {
            let _ = child.get_mut().unwrap().kill();
            return Err(format!("docker run {IMAGE} never published a port"));
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    wait_until_ready(addr, Duration::from_secs(30))?;
    Ok(Oracle {
        addr,
        _container: Some(child),
    })
}

/// Waits for the server at `addr` to answer, and checks it's the Redis the tests are written
/// against.
fn wait_until_ready(addr: SocketAddr, within: Duration) -> Result<(), String> {
    let deadline = Instant::now() + within;
    let version = loop {
        match version(addr) {
            Ok(version) => break version,
            Err(error) if Instant::now() > deadline => {
                return Err(format!("no answer from {addr}: {error}"));
            }
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    };
    if version.starts_with("7.4.") {
        Ok(())
    } else {
        Err(format!(
            "the server at {addr} is Redis {version}, and the tests compare with Redis 7.4"
        ))
    }
}

/// Asks the server for its version. It may have a password left by a test that was cut short.
fn version(addr: SocketAddr) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    let password = super::PASSWORD;
    write!(stream, "AUTH {password}\r\nINFO server\r\nQUIT\r\n")?;
    for line in BufReader::new(stream).lines() {
        if let Some(version) = line?.strip_prefix("redis_version:") {
            return Ok(version.to_owned());
        }
    }
    Err(std::io::Error::other("no redis_version in INFO"))
}

/// Holds the oracle for one test at a time: across the tests of this process, and across
/// processes that share one oracle through `VAPOR_ORACLE_ADDR`.
pub struct Exclusive {
    _in_process: tokio::sync::OwnedMutexGuard<()>,
    /// Locked for as long as it's open.
    _across_processes: File,
}

pub async fn exclusive(addr: SocketAddr) -> Exclusive {
    static IN_PROCESS: OnceLock<std::sync::Arc<tokio::sync::Mutex<()>>> = OnceLock::new();
    let in_process = IN_PROCESS
        .get_or_init(Default::default)
        .clone()
        .lock_owned()
        .await;
    let path = std::env::temp_dir().join(format!(
        "vapor-oracle-{}.lock",
        addr.to_string().replace([':', '.', '[', ']'], "-")
    ));
    let across_processes = tokio::task::spawn_blocking(move || {
        let file = File::create(&path)
            .unwrap_or_else(|error| panic!("couldn't create {}: {error}", path.display()));
        file.lock()
            .unwrap_or_else(|error| panic!("couldn't lock {}: {error}", path.display()));
        file
    })
    .await
    .unwrap();
    Exclusive {
        _in_process: in_process,
        _across_processes: across_processes,
    }
}
