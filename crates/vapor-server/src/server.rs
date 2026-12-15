//! The server: the listening socket, what every connection shares, and the timer.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, trace, warn};
use vapor_store::{Memory, Store};

use crate::client::{Client, ClientEntry, Clients, Totals};
use crate::config::{Config, Settings};
use crate::connection::Connection;

/// A vapor server, listening.
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use vapor_server::{Config, Server};
///
/// let server = Server::bind(Config::default()).await?;
/// println!("listening on {}", server.local_addr());
/// server.run(async { tokio::signal::ctrl_c().await.ok(); }).await
/// # }
/// ```
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    shared: Arc<Shared>,
}

impl Server {
    /// Starts listening on the address in `config`. With port 0 the system picks a free one,
    /// which [`local_addr`](Server::local_addr) then reports.
    pub async fn bind(config: Config) -> io::Result<Server> {
        config
            .validate()
            .map_err(|problem| io::Error::new(io::ErrorKind::InvalidInput, problem))?;
        let listener = TcpListener::bind((config.bind.as_str(), config.port)).await?;
        let addr = listener.local_addr()?;
        let shared = Arc::new(Shared {
            settings: Settings::new(&config),
            store: Arc::new(Store::new(config.store())),
            config,
            clients: Clients::default(),
            stats: Stats::default(),
            started: Instant::now(),
            run_id: random_hex_id(),
            replication_id: random_hex_id(),
            addr,
            next_client_id: AtomicU64::new(1),
            stopping: AtomicBool::new(false),
            stop: Notify::new(),
        });
        Ok(Server { listener, shared })
    }

    /// The address the server is listening on.
    pub fn local_addr(&self) -> SocketAddr {
        self.shared.addr
    }

    /// The server's data. Tests and programs that embed a server reach it here; commands
    /// reach it through their [`Context`](crate::command::Context).
    pub fn store(&self) -> &Arc<Store> {
        &self.shared.store
    }

    /// The counter of the memory the server's data takes, and its limit.
    pub fn memory(&self) -> &Arc<Memory> {
        self.shared.memory()
    }

    #[cfg(test)]
    pub(crate) fn shared(&self) -> &Shared {
        &self.shared
    }

    /// Serves clients until `shutdown` resolves or a client sends `SHUTDOWN`. Then it stops
    /// accepting connections, lets the commands in flight finish and their replies be sent
    /// (for as long as [`Tuning::shutdown_grace`](crate::config::Tuning) at most), and
    /// returns. Nothing of the server is left running when it has.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let Server { listener, shared } = self;
        let timer = tokio::spawn(timer(Arc::clone(&shared)));
        let mut connections = JoinSet::new();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                () = shared.stop_requested() => break,
                accepted = listener.accept() => match accepted {
                    Ok((stream, addr)) => shared.accept(stream, addr, &mut connections),
                    Err(error) => {
                        // Most likely the process is out of file descriptors. Waiting a moment
                        // keeps this from spinning until some are closed.
                        warn!(%error, "couldn't accept a connection");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                },
                // Forget connections as they end, so the set doesn't grow with every client
                // there ever was.
                Some(_) = connections.join_next() => {}
            }
        }

        // No more connections from here on.
        drop(listener);
        shared.request_stop();
        // A connection waiting for its client's next command has nothing in flight, and goes
        // at once. One that's running commands or sending a reply finishes that first.
        shared.clients.wake_all();
        let grace = shared.config.tuning.shutdown_grace;
        let finished = tokio::time::timeout(grace, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        if finished.is_err() {
            warn!(
                connections = connections.len(),
                "closing connections that were still busy"
            );
        }
        connections.shutdown().await;
        // The timer stops by itself, once the sweep it may be in the middle of is done.
        let _ = timer.await;
        info!("stopped");
        Ok(())
    }
}

/// What every connection shares. Handlers reach it through
/// [`Context::server`](crate::command::Context).
#[derive(Debug)]
pub struct Shared {
    /// The settings the server started with. The ones that can change since are in `settings`.
    pub(crate) config: Config,
    pub(crate) settings: Settings,
    /// The keyspace. It owns the memory counter and the two settings it follows, `maxmemory`
    /// and `maxmemory-policy`.
    pub(crate) store: Arc<Store>,
    pub(crate) clients: Clients,
    pub(crate) stats: Stats,
    pub(crate) started: Instant,
    /// A random id for this run of the server, as `INFO` reports one.
    pub(crate) run_id: String,
    pub(crate) replication_id: String,
    /// The address the server listens on.
    pub(crate) addr: SocketAddr,
    next_client_id: AtomicU64,
    /// Set once the server is stopping: by `SHUTDOWN`, or by [`Server::run`] on its way out.
    stopping: AtomicBool,
    stop: Notify,
}

/// Counters for `INFO`. What's counted per connection is in the list of clients.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub connections_received: AtomicU64,
    pub rejected_connections: AtomicU64,
    /// Connections closed for holding more unsent output than `client-output-buffer-limit`
    /// allows.
    pub output_limit_disconnections: AtomicU64,
    /// Commands a second over the last moments, as the timer measured it.
    pub ops_per_sec: AtomicU64,
}

impl Shared {
    /// The counter of the memory the store's data takes, which values are built against.
    pub(crate) fn memory(&self) -> &Arc<Memory> {
        self.store.memory()
    }

    /// Milliseconds since the server started. What idle times are measured in.
    pub(crate) fn uptime_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// Whether `client` has to authenticate before it may run anything but `AUTH` and the like.
    pub(crate) fn auth_required(&self, client: &Client) -> bool {
        self.settings.has_password() && !client.is_authenticated()
    }

    /// Whether the server is on its way out. Connections stop reading new commands once it is.
    pub(crate) fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Relaxed)
    }

    /// Asks the server to stop, as `SHUTDOWN` does.
    pub(crate) fn request_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.stop.notify_waiters();
    }

    /// Resolves once [`request_stop`](Shared::request_stop) has been called.
    async fn stop_requested(&self) {
        loop {
            let notified = self.stop.notified();
            tokio::pin!(notified);
            // Listen before looking, so a request made between the two isn't missed.
            notified.as_mut().enable();
            if self.is_stopping() {
                return;
            }
            notified.await;
        }
    }

    /// Commands, replies and bytes over every connection there has been.
    pub(crate) fn totals(&self) -> Totals {
        self.clients.totals()
    }

    fn accept(
        self: &Arc<Self>,
        stream: TcpStream,
        addr: SocketAddr,
        connections: &mut JoinSet<()>,
    ) {
        self.stats
            .connections_received
            .fetch_add(1, Ordering::Relaxed);
        if let Err(error) = configure(&stream, self.config.tcp_keepalive) {
            debug!(%addr, %error, "couldn't set a connection's socket options");
        }
        let laddr = stream.local_addr().unwrap_or(self.addr);
        let id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let entry = Arc::new(ClientEntry::new(
            id,
            addr,
            laddr,
            raw_fd(&stream),
            self.uptime_ms(),
        ));
        if !self.clients.admit(&entry, self.config.maxclients) {
            self.stats
                .rejected_connections
                .fetch_add(1, Ordering::Relaxed);
            // Redis's reply, sent the way Redis sends it: once, without waiting. A socket
            // this new has room for it.
            let _ = stream.try_write(b"-ERR max number of clients reached\r\n");
            debug!(%addr, "refused a connection: too many clients");
            return;
        }
        debug!(id, %addr, "accepted a connection");
        // As in Redis, a connection made while no password is required counts as
        // authenticated from then on, whatever `CONFIG SET requirepass` does later.
        let authenticated = !self.settings.has_password();
        let connection = Connection::new(stream, Arc::clone(self), entry, authenticated);
        connections.spawn(connection.run());
    }
}

/// `TCP_NODELAY`, since replies are small and clients wait for them, and keepalive probes as
/// Redis sets them up: the first after `keepalive` seconds idle, then every third of that, and
/// the connection is given up after three go unanswered.
fn configure(stream: &TcpStream, keepalive: u64) -> io::Result<()> {
    stream.set_nodelay(true)?;
    if keepalive > 0 {
        let params = socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(keepalive))
            .with_interval(Duration::from_secs((keepalive / 3).max(1)))
            .with_retries(3);
        socket2::SockRef::from(stream).set_tcp_keepalive(&params)?;
    }
    Ok(())
}

#[cfg(unix)]
fn raw_fd(stream: &TcpStream) -> i32 {
    use std::os::fd::AsRawFd;
    stream.as_raw_fd()
}

#[cfg(not(unix))]
fn raw_fd(_: &TcpStream) -> i32 {
    -1
}

/// 40 random hexadecimal digits, like Redis's run id.
fn random_hex_id() -> String {
    (0..40)
        .map(|_| char::from(b"0123456789abcdef"[fastrand::usize(..16)]))
        .collect()
}

/// The time as `TIME` and `INFO` report it.
pub(crate) fn unix_time() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// What the server does on a timer, `hz` times a second, until it stops: removes the keys whose
/// time has come, makes room if the store is over its limit, and measures the rate of commands.
async fn timer(shared: Arc<Shared>) {
    let mut ticks = tokio::time::interval(Duration::from_secs(1) / shared.config.hz.max(1));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut rate = Rate::new(shared.totals().commands);
    loop {
        tokio::select! {
            _ = ticks.tick() => {}
            () = shared.stop_requested() => return,
        }
        // Off the threads that serve connections: a sweep frees what it removes, and what
        // has expired may be gigabytes. The sweep takes the store's gate itself, a batch at
        // a time. It's waited for, so there's never more than one, and a sweep that takes
        // longer than a tick just makes the next one late.
        //
        // A store over its limit (after `CONFIG SET maxmemory`, or small writes that passed
        // it) is brought back under by evicting, as Redis's own timer does, so it doesn't wait
        // for the next write to find out. `ensure_memory` also notes how long it has been over,
        // for `INFO`.
        let store = Arc::clone(&shared.store);
        let sweep = tokio::task::spawn_blocking(move || {
            let removed = store.sweep_expired();
            let _ = store.ensure_memory();
            removed
        });
        match sweep.await {
            Ok(0) => {}
            Ok(removed) => trace!(removed, "removed expired keys"),
            Err(error) => warn!(%error, "the expiry sweep failed"),
        }
        rate.sample(&shared);
    }
}

/// Measures commands a second the way Redis does: a sample every 100 ms or so, and the mean of
/// the last 16.
struct Rate {
    samples: [u64; Rate::SAMPLES],
    next: usize,
    last_count: u64,
    last_time: Instant,
}

impl Rate {
    const SAMPLES: usize = 16;
    const PERIOD: Duration = Duration::from_millis(100);

    fn new(count: u64) -> Rate {
        Rate {
            samples: [0; Rate::SAMPLES],
            next: 0,
            last_count: count,
            last_time: Instant::now(),
        }
    }

    fn sample(&mut self, shared: &Shared) {
        let elapsed = self.last_time.elapsed();
        if elapsed < Rate::PERIOD {
            return;
        }
        let count = shared.totals().commands;
        let done = count.saturating_sub(self.last_count);
        self.samples[self.next] = done * 1000 / (elapsed.as_millis() as u64).max(1);
        self.next = (self.next + 1) % Rate::SAMPLES;
        self.last_count = count;
        self.last_time = Instant::now();
        let mean = self.samples.iter().sum::<u64>() / Rate::SAMPLES as u64;
        shared.stats.ops_per_sec.store(mean, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_accepted_socket_gets_nodelay_and_keepalive() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();

        configure(&stream, 300).unwrap();
        let socket = socket2::SockRef::from(&stream);
        assert!(socket.tcp_nodelay().unwrap());
        assert!(socket.keepalive().unwrap());
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(300)
        );
        assert_eq!(
            socket.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(100)
        );
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
    }

    #[tokio::test]
    async fn keepalive_can_be_turned_off() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();

        configure(&stream, 0).unwrap();
        let socket = socket2::SockRef::from(&stream);
        assert!(socket.tcp_nodelay().unwrap());
        assert!(!socket.keepalive().unwrap());
    }

    #[test]
    fn run_ids_are_forty_hex_digits_and_differ() {
        let id = random_hex_id();
        assert_eq!(id.len(), 40);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(id, random_hex_id());
    }
}
