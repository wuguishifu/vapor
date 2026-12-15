//! What the server keeps for each connection, and the list of them all that `CLIENT LIST` and
//! `INFO` read.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;
use vapor_resp::Protocol;
use vapor_store::{WatchSignal, Watcher};

use crate::command::{Arg, CommandSpec, registry};

/// One connection's state, as its own task sees it. Handlers reach it through
/// [`Context::client`](crate::command::Context).
///
/// What other connections can see of it (`CLIENT LIST`) lives in its [`ClientEntry`], which
/// the setters here keep up to date.
#[derive(Debug)]
pub struct Client {
    entry: Arc<ClientEntry>,
    db: usize,
    protocol: Protocol,
    authenticated: bool,
    no_touch: bool,
    /// Set by a command that ends the connection (`QUIT`): it's closed once the reply is sent.
    closing: bool,
    /// The connection's `MULTI` queue and watched keys.
    pub transaction: Transaction,
}

/// A connection's transaction state: the commands queued since `MULTI`, and the keys it
/// watches.
///
/// The commands in `command/transactions.rs` and the queueing step of dispatch give it its
/// behavior. `RESET` and the end of the connection discard it, and `CLIENT LIST` reports it.
#[derive(Debug, Default)]
pub struct Transaction {
    /// The commands queued since `MULTI`. `None` outside a transaction.
    pub queue: Option<Vec<QueuedCommand>>,
    /// A command was refused while queueing, so `EXEC` has to fail with `EXECABORT`.
    pub aborted: bool,
    /// Whether a queued command is one that's refused while the store is over its memory
    /// limit (`DENY_OOM`). `EXEC` is refused then too, as in Redis.
    pub deny_oom: bool,
    /// While `EXEC` runs the queue, how many commands it holds. The queue has been taken out
    /// to run, and `CLIENT LIST` still shows the connection in `MULTI` with them, as Redis
    /// does.
    pub executing: Option<usize>,
    /// A queue that `DISCARD` or `RESET` let go of. Freeing it may take time in proportion to
    /// the values queued, which isn't work to do under the store's gate, so dispatch drops it
    /// once the gate is released.
    pub retired: Option<Vec<QueuedCommand>>,
    /// What knows whether a key `WATCH` named has changed since: the store's
    /// [`Watcher`], made by `Store::watcher` at the first `WATCH` and dropped by `UNWATCH`,
    /// `EXEC` and `DISCARD`. `None` while the connection watches nothing.
    ///
    /// Dropping a watcher locks shards, so nothing clears this with a [`Guard`] held.
    ///
    /// [`Guard`]: vapor_store::Guard
    pub watcher: Option<Watcher>,
}

/// A command waiting for `EXEC`, with its arguments detached from the read buffer
/// ([`Arg::detached`]).
#[derive(Clone, Debug)]
pub struct QueuedCommand {
    pub spec: &'static CommandSpec,
    pub args: Vec<Arg>,
}

impl Transaction {
    /// Whether the connection is between `MULTI` and `EXEC`.
    pub fn is_active(&self) -> bool {
        self.queue.is_some()
    }

    /// Whether queueing more commands is pointless: `EXEC` will run none of them, because a
    /// command was refused or a watched key has changed. Redis stops keeping commands then, and
    /// so does this, which is what `CLIENT LIST`'s `multi=` shows.
    pub fn is_doomed(&self) -> bool {
        self.aborted || self.watcher.as_ref().is_some_and(Watcher::is_told)
    }

    /// Forgets the queue and the watched keys: `DISCARD`, `RESET`, and the connection's end.
    /// The queue is kept in `retired` for the caller to drop once it holds no gate; dropping
    /// the watcher locks shards, so the caller holds no guard either.
    pub fn clear(&mut self) {
        let queue = self.queue.take();
        *self = Transaction {
            retired: queue,
            ..Transaction::default()
        };
    }
}

impl Client {
    pub(crate) fn new(entry: Arc<ClientEntry>, authenticated: bool) -> Client {
        Client {
            entry,
            db: 0,
            protocol: Protocol::Resp2,
            authenticated,
            no_touch: false,
            closing: false,
            transaction: Transaction::default(),
        }
    }

    pub fn id(&self) -> u64 {
        self.entry.id
    }

    /// The connection's entry in the list of clients.
    pub fn entry(&self) -> &Arc<ClientEntry> {
        &self.entry
    }

    /// The database the connection has selected.
    pub fn db(&self) -> usize {
        self.db
    }

    pub fn select(&mut self, db: usize) {
        self.db = db;
        self.entry.shown.lock().db = db;
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn set_protocol(&mut self, protocol: Protocol) {
        self.protocol = protocol;
        self.entry.shown.lock().protocol = protocol;
    }

    /// Whether the connection has given the password, or connected while none was required.
    pub fn is_authenticated(&self) -> bool {
        self.authenticated
    }

    pub fn set_authenticated(&mut self, authenticated: bool) {
        self.authenticated = authenticated;
    }

    /// The name given with `CLIENT SETNAME` or `HELLO ... SETNAME`. Empty if none was.
    pub fn name(&self) -> Bytes {
        self.entry.shown.lock().name.clone()
    }

    pub fn set_name(&mut self, name: Bytes) {
        self.entry.shown.lock().name = name;
    }

    pub fn set_lib_name(&mut self, name: Bytes) {
        self.entry.shown.lock().lib_name = name;
    }

    pub fn set_lib_version(&mut self, version: Bytes) {
        self.entry.shown.lock().lib_version = version;
    }

    /// `CLIENT NO-EVICT`. vapor never evicts clients, so this only shows in `CLIENT LIST`.
    pub fn set_no_evict(&mut self, on: bool) {
        self.entry.shown.lock().no_evict = on;
    }

    /// `CLIENT NO-TOUCH`: whether the connection's commands leave keys' last-used times alone.
    pub fn no_touch(&self) -> bool {
        self.no_touch
    }

    pub fn set_no_touch(&mut self, on: bool) {
        self.no_touch = on;
        self.entry.shown.lock().no_touch = on;
    }

    /// Closes the connection once the reply to the command now running has been sent.
    pub fn close_after_reply(&mut self) {
        self.closing = true;
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.closing
    }

    /// What `RESET` does: back to how a new connection starts, except for the library name and
    /// version, which Redis keeps too. `authenticated` is what a new connection would be.
    pub fn reset(&mut self, authenticated: bool) {
        self.transaction.clear();
        self.db = 0;
        self.protocol = Protocol::Resp2;
        self.authenticated = authenticated;
        self.no_touch = false;
        let mut shown = self.entry.shown.lock();
        shown.db = 0;
        shown.protocol = Protocol::Resp2;
        shown.name = Bytes::new();
        shown.no_evict = false;
        shown.no_touch = false;
        shown.multi = None;
        shown.watching = 0;
        shown.watch_signal = None;
    }

    /// Copies what `CLIENT LIST` shows of the transaction into the entry. The transactions
    /// commands call this when they change it.
    pub fn publish_transaction(&mut self) {
        let transaction = &self.transaction;
        let mut shown = self.entry.shown.lock();
        shown.multi = transaction
            .queue
            .as_ref()
            .map(Vec::len)
            .or(transaction.executing);
        shown.watching = transaction.watcher.as_ref().map_or(0, Watcher::len);
        shown.watch_signal = transaction.watcher.as_ref().map(Watcher::signal);
    }

    /// Notes the command about to run, for `CLIENT LIST`'s `cmd=`: `None` for one that
    /// doesn't exist, which Redis shows as `NULL`.
    pub(crate) fn running(&self, spec: Option<&'static CommandSpec>) {
        let address = spec.map_or(0, |spec| std::ptr::from_ref(spec) as usize);
        self.entry.last_command.store(address, Ordering::Relaxed);
    }
}

/// What everyone can see of a connection. The connection's task writes it; `CLIENT LIST`,
/// `INFO` and the server's shutdown read it.
#[derive(Debug)]
pub struct ClientEntry {
    pub id: u64,
    /// The client's address, and the server's on this connection.
    pub addr: SocketAddr,
    pub laddr: SocketAddr,
    pub fd: i32,
    pub connected: Instant,
    /// When the connection last read or wrote, in milliseconds since the server started.
    last_active_ms: AtomicU64,
    /// The address of the spec of the last command it ran, or 0. An address rather than a
    /// reference so it fits in an atomic: it's only ever compared with the table's entries.
    last_command: AtomicUsize,
    /// How long its read buffer is and how much room is left in it, as `CLIENT LIST` reports.
    read_buffer: AtomicUsize,
    read_buffer_free: AtomicUsize,
    /// What it has still to send, as `CLIENT LIST` reports it: the bytes of its newest
    /// replies, how many pieces are queued ahead of them, and the bytes those have left.
    output_unsealed: AtomicUsize,
    output_pieces: AtomicUsize,
    output_queued: AtomicU64,
    /// Running totals, written by the connection's task alone.
    pub(crate) commands: AtomicU64,
    pub(crate) error_replies: AtomicU64,
    pub(crate) bytes_in: AtomicU64,
    pub(crate) bytes_out: AtomicU64,
    shown: Mutex<Shown>,
    /// Wakes the connection's task when it's waiting on its socket and something it should
    /// look at has changed: the server is stopping, or the idle timeout was set.
    pub(crate) wake: Notify,
}

/// The parts of a connection's state that `CLIENT LIST` prints and that change rarely. Behind
/// a mutex that's never held for longer than a copy.
#[derive(Debug)]
struct Shown {
    name: Bytes,
    db: usize,
    protocol: Protocol,
    lib_name: Bytes,
    lib_version: Bytes,
    no_evict: bool,
    no_touch: bool,
    /// How many commands are queued in `MULTI`, if the connection is in one.
    multi: Option<usize>,
    watching: usize,
    /// Whether the watcher has been told of a change, which can happen while the connection
    /// sits idle: another connection's command tells it.
    watch_signal: Option<WatchSignal>,
}

impl ClientEntry {
    pub(crate) fn new(id: u64, addr: SocketAddr, laddr: SocketAddr, fd: i32, now_ms: u64) -> Self {
        ClientEntry {
            id,
            addr,
            laddr,
            fd,
            connected: Instant::now(),
            last_active_ms: AtomicU64::new(now_ms),
            last_command: AtomicUsize::new(0),
            read_buffer: AtomicUsize::new(0),
            read_buffer_free: AtomicUsize::new(0),
            output_unsealed: AtomicUsize::new(0),
            output_pieces: AtomicUsize::new(0),
            output_queued: AtomicU64::new(0),
            commands: AtomicU64::new(0),
            error_replies: AtomicU64::new(0),
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            shown: Mutex::new(Shown {
                name: Bytes::new(),
                db: 0,
                protocol: Protocol::Resp2,
                lib_name: Bytes::new(),
                lib_version: Bytes::new(),
                no_evict: false,
                no_touch: false,
                multi: None,
                watching: 0,
                watch_signal: None,
            }),
            wake: Notify::new(),
        }
    }

    pub(crate) fn touch(&self, now_ms: u64) {
        self.last_active_ms.store(now_ms, Ordering::Relaxed);
    }

    /// When the connection last read or wrote, in milliseconds since the server started.
    pub(crate) fn last_active_ms(&self) -> u64 {
        self.last_active_ms.load(Ordering::Relaxed)
    }

    pub(crate) fn set_read_buffer(&self, len: usize, free: usize) {
        self.read_buffer.store(len, Ordering::Relaxed);
        self.read_buffer_free.store(free, Ordering::Relaxed);
    }

    /// Notes what the connection has still to send: see [`Output`](crate::reply::Output) for
    /// the three numbers.
    pub(crate) fn set_output(&self, unsealed: usize, pieces: usize, queued: u64) {
        self.output_unsealed.store(unsealed, Ordering::Relaxed);
        self.output_pieces.store(pieces, Ordering::Relaxed);
        self.output_queued.store(queued, Ordering::Relaxed);
    }

    /// How many keys the connection watches.
    pub fn watching(&self) -> usize {
        self.shown.lock().watching()
    }

    /// Counts a command run, for `INFO`'s `total_commands_processed`. Only the connection's own
    /// task writes these counters, so a load and a store will do.
    pub(crate) fn count_command(&self) {
        let commands = &self.commands;
        commands.store(commands.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    }

    /// Counts an error reply, for `INFO`'s `total_error_replies`.
    pub(crate) fn count_error_reply(&self) {
        let errors = &self.error_replies;
        errors.store(errors.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    }

    /// The connection's line in `CLIENT LIST`, without the line break: Redis's fields, in
    /// Redis's order. The ones about Redis's own buffers that vapor has no counterpart for are
    /// 0.
    ///
    /// The buffers are as the connection last noted them, which it does when it reads and
    /// when it writes: `qbuf` and `qbuf-free` for the read buffer, and for what it has still
    /// to send `obl`, `oll` and `omem`. `tot-mem` is those added up, but for `oll`, which is a
    /// number of pieces and not of bytes. `events` has a `w` while the socket hasn't taken
    /// everything, as Redis's does.
    pub fn describe(&self, now_ms: u64) -> String {
        let shown = self.shown.lock();
        let mut flags = String::new();
        if shown.multi.is_some() {
            flags.push('x');
        }
        if shown.is_dirty() {
            flags.push('d');
        }
        if shown.no_evict {
            flags.push('e');
        }
        if shown.no_touch {
            flags.push('T');
        }
        if flags.is_empty() {
            flags.push('N');
        }
        let command = match self.last_command.load(Ordering::Relaxed) {
            0 => "NULL",
            address => registry::name_at(address).unwrap_or("NULL"),
        };
        let idle_ms = now_ms.saturating_sub(self.last_active_ms.load(Ordering::Relaxed));
        let read_buffer = self.read_buffer.load(Ordering::Relaxed);
        let read_buffer_free = self.read_buffer_free.load(Ordering::Relaxed);
        let unsealed = self.output_unsealed.load(Ordering::Relaxed);
        let pieces = self.output_pieces.load(Ordering::Relaxed);
        let queued = self.output_queued.load(Ordering::Relaxed);
        let total = (read_buffer + read_buffer_free + unsealed) as u64 + queued;
        let events = if unsealed > 0 || pieces > 0 {
            "rw"
        } else {
            "r"
        };
        let mut line = String::with_capacity(256);
        // Writing to a string can't fail.
        let _ = write!(
            line,
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} db={} sub=0 psub=0 \
             ssub=0 multi={} watch={} qbuf={} qbuf-free={} argv-mem=0 multi-mem=0 rbs=0 rbp=0 \
             obl={} oll={} omem={} tot-mem={} events={} cmd={} user=default redir=-1 resp={} \
             lib-name={} lib-ver={}",
            self.id,
            self.addr,
            self.laddr,
            self.fd,
            c_string(&shown.name),
            self.connected.elapsed().as_secs(),
            idle_ms / 1000,
            flags,
            shown.db,
            shown.multi.map_or(-1, |queued| queued as i64),
            shown.watching(),
            read_buffer,
            read_buffer_free,
            unsealed,
            pieces,
            queued,
            total,
            events,
            command,
            match shown.protocol {
                Protocol::Resp2 => 2,
                Protocol::Resp3 => 3,
            },
            c_string(&shown.lib_name),
            c_string(&shown.lib_version),
        );
        line
    }
}

impl Shown {
    /// Whether a watched key has changed: Redis's `d` flag.
    fn is_dirty(&self) -> bool {
        self.watch_signal.as_ref().is_some_and(WatchSignal::is_told)
    }

    /// How many keys the connection watches, as Redis counts them: none once one has changed,
    /// since Redis lets go of them all then.
    fn watching(&self) -> usize {
        if self.is_dirty() { 0 } else { self.watching }
    }
}

/// A name as Redis prints it with `%s`: up to its first NUL byte. A name can hold one, since
/// Redis checks a name's characters the same way.
fn c_string(bytes: &[u8]) -> std::borrow::Cow<'_, str> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end])
}

/// Every open connection, by id.
#[derive(Debug, Default)]
pub struct Clients {
    inner: Mutex<ClientsInner>,
}

#[derive(Debug, Default)]
struct ClientsInner {
    // Ordered, so `CLIENT LIST` shows connections oldest first, as Redis does.
    entries: BTreeMap<u64, Arc<ClientEntry>>,
    /// What the connections that have closed had counted.
    closed: Totals,
}

/// What connections count as they go: for `INFO`'s totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    pub commands: u64,
    pub error_replies: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

impl Totals {
    fn add(&mut self, entry: &ClientEntry) {
        self.commands += entry.commands.load(Ordering::Relaxed);
        self.error_replies += entry.error_replies.load(Ordering::Relaxed);
        self.bytes_in += entry.bytes_in.load(Ordering::Relaxed);
        self.bytes_out += entry.bytes_out.load(Ordering::Relaxed);
    }
}

impl Clients {
    /// Adds a connection, unless `limit` are open already.
    pub(crate) fn admit(&self, entry: &Arc<ClientEntry>, limit: u64) -> bool {
        let mut inner = self.inner.lock();
        if inner.entries.len() as u64 >= limit {
            return false;
        }
        inner.entries.insert(entry.id, Arc::clone(entry));
        true
    }

    /// Takes a connection off the list, keeping what it counted.
    pub(crate) fn remove(&self, id: u64) -> Option<Arc<ClientEntry>> {
        let mut inner = self.inner.lock();
        let removed = inner.entries.remove(&id)?;
        inner.closed.add(&removed);
        Some(removed)
    }

    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, id: u64) -> Option<Arc<ClientEntry>> {
        self.inner.lock().entries.get(&id).cloned()
    }

    /// Every connection, oldest first. A copy of the list, so nothing is done under its lock.
    pub fn all(&self) -> Vec<Arc<ClientEntry>> {
        self.inner.lock().entries.values().cloned().collect()
    }

    /// What every connection there has been has counted, open or closed. A connection moves
    /// from one to the other under the lock this reads under, so none is counted twice or
    /// missed.
    pub fn totals(&self) -> Totals {
        let inner = self.inner.lock();
        let mut totals = inner.closed;
        for entry in inner.entries.values() {
            totals.add(entry);
        }
        totals
    }

    /// Wakes every connection that's waiting on its socket.
    pub(crate) fn wake_all(&self) {
        for entry in self.all() {
            entry.wake.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: u64) -> Arc<ClientEntry> {
        let addr = "127.0.0.1:50000".parse().unwrap();
        let laddr = "127.0.0.1:6379".parse().unwrap();
        Arc::new(ClientEntry::new(id, addr, laddr, 9, 0))
    }

    #[test]
    fn a_new_connection_reads_as_redis_shows_one() {
        let entry = entry(7);
        let line = entry.describe(2_500);
        assert_eq!(
            line,
            "id=7 addr=127.0.0.1:50000 laddr=127.0.0.1:6379 fd=9 name= age=0 idle=2 flags=N \
             db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 \
             multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd=NULL \
             user=default redir=-1 resp=2 lib-name= lib-ver="
        );
    }

    #[test]
    fn what_a_connection_sets_shows() {
        let entry = entry(1);
        let mut client = Client::new(Arc::clone(&entry), true);
        client.select(3);
        client.set_protocol(Protocol::Resp3);
        client.set_name(Bytes::from_static(b"worker"));
        client.set_lib_name(Bytes::from_static(b"redis-py"));
        client.set_lib_version(Bytes::from_static(b"5.0.1"));
        client.set_no_evict(true);
        client.set_no_touch(true);
        let line = entry.describe(0);
        for field in [
            " name=worker ",
            " db=3 ",
            " flags=eT ",
            " resp=3 ",
            " lib-name=redis-py ",
            " lib-ver=5.0.1",
        ] {
            assert!(line.contains(field), "{field:?} not in {line:?}");
        }

        // RESET keeps the library's name and version, as Redis does, and nothing else.
        client.reset(true);
        let line = entry.describe(0);
        for field in [
            " name= ",
            " db=0 ",
            " flags=N ",
            " resp=2 ",
            " lib-name=redis-py ",
            " lib-ver=5.0.1",
        ] {
            assert!(line.contains(field), "{field:?} not in {line:?}");
        }
        assert_eq!(client.db(), 0);
        assert_eq!(client.protocol(), Protocol::Resp2);
    }

    #[test]
    fn a_name_prints_up_to_its_first_nul() {
        let entry = entry(1);
        let mut client = Client::new(Arc::clone(&entry), true);
        client.set_name(Bytes::from_static(b"a\0b"));
        assert!(entry.describe(0).contains(" name=a age="));
        assert_eq!(client.name(), Bytes::from_static(b"a\0b"));
    }

    #[test]
    fn a_transaction_shows_once_published() {
        let store = vapor_store::Store::new(vapor_store::StoreConfig::default());
        let entry = entry(1);
        let mut client = Client::new(Arc::clone(&entry), true);
        client.transaction.queue = Some(Vec::new());
        let mut watcher = store.watcher();
        store.db(0).lock(&[b"k"]).watch(b"k", &mut watcher);
        client.transaction.watcher = Some(watcher);
        client.publish_transaction();
        let line = entry.describe(0);
        assert!(line.contains(" flags=x "), "{line}");
        assert!(line.contains(" multi=0 watch=1 "), "{line}");
        assert_eq!(entry.watching(), 1);
        client.reset(true);
        assert!(!client.transaction.is_active());
        assert!(entry.describe(0).contains(" multi=-1 watch=0 "));
    }

    #[test]
    fn a_changed_watched_key_shows_at_once_without_publishing() {
        let store = vapor_store::Store::new(vapor_store::StoreConfig::default());
        let entry = entry(1);
        let mut client = Client::new(Arc::clone(&entry), true);
        let mut watcher = store.watcher();
        store.db(0).lock(&[b"a", b"b"]).watch(b"a", &mut watcher);
        store.db(0).lock(&[b"b"]).watch(b"b", &mut watcher);
        client.transaction.watcher = Some(watcher);
        client.publish_transaction();
        assert!(entry.describe(0).contains(" flags=N "));
        assert!(entry.describe(0).contains(" watch=2 "));

        // Another connection changes a key: Redis's `d`, and the keys let go of.
        let value = vapor_store::Value::String(vapor_store::Blob::from_slice(store.memory(), b"x"));
        (store.db(0).lock(&[b"b"])).set(b"b", value, vapor_store::Expiry::Clear);
        let line = entry.describe(0);
        assert!(line.contains(" flags=d "), "{line}");
        assert!(line.contains(" multi=-1 watch=0 "), "{line}");
        assert!(client.transaction.is_doomed());

        // In MULTI, then running the queue: still shown in MULTI, with what it's running.
        client.transaction.queue = Some(Vec::new());
        client.publish_transaction();
        assert!(entry.describe(0).contains(" flags=xd "));
        client.transaction.queue = None;
        client.transaction.executing = Some(3);
        client.transaction.watcher = None;
        client.publish_transaction();
        let line = entry.describe(0);
        assert!(line.contains(" flags=x "), "{line}");
        assert!(line.contains(" multi=3 watch=0 "), "{line}");
        client.transaction.clear();
        client.publish_transaction();
        assert!(entry.describe(0).contains(" flags=N "));
    }

    #[test]
    fn the_list_admits_up_to_its_limit() {
        let clients = Clients::default();
        assert!(clients.admit(&entry(1), 2));
        assert!(clients.admit(&entry(2), 2));
        assert!(!clients.admit(&entry(3), 2));
        assert_eq!(clients.len(), 2);
        assert!(clients.remove(1).is_some());
        assert!(clients.remove(1).is_none());
        assert!(clients.admit(&entry(3), 2));
        let ids: Vec<u64> = clients.all().iter().map(|entry| entry.id).collect();
        assert_eq!(ids, [2, 3]);
        assert!(clients.get(3).is_some());
        assert!(clients.get(1).is_none());
    }

    #[test]
    fn what_a_connection_counted_outlives_it() {
        let clients = Clients::default();
        let (first, second) = (entry(1), entry(2));
        assert!(clients.admit(&first, 10));
        assert!(clients.admit(&second, 10));
        first.commands.store(5, Ordering::Relaxed);
        first.bytes_in.store(100, Ordering::Relaxed);
        second.commands.store(2, Ordering::Relaxed);
        second.error_replies.store(1, Ordering::Relaxed);
        second.bytes_out.store(30, Ordering::Relaxed);
        let expected = Totals {
            commands: 7,
            error_replies: 1,
            bytes_in: 100,
            bytes_out: 30,
        };
        assert_eq!(clients.totals(), expected);
        clients.remove(1);
        assert_eq!(clients.totals(), expected);
        clients.remove(2);
        assert_eq!(clients.totals(), expected);
        assert!(clients.is_empty());
    }
}
