//! The server and its store: what the keyspace does through the server before any command
//! reads or writes a key. These tests put the keys in the store themselves.

use std::sync::Arc;
use std::time::{Duration, Instant};

use vapor_store::{Blob, EvictionPolicy, Expiry, Value};

use crate::support::normalize::info_field;
use crate::support::{Config, TestServer, differential, eventually, pattern, tiny_config};

/// Sets a key the way a command would, without one.
fn put(server: &TestServer, db: usize, key: &[u8], value: &[u8], expiry: Expiry) {
    let value = Value::String(Blob::from_slice(server.store.memory(), value));
    server.store.db(db).lock(&[key]).set(key, value, expiry);
}

/// Waits for the store's clock to pass `deadline`.
async fn until_after(server: &TestServer, deadline: u64) {
    while server.store.now_ms() <= deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test]
async fn the_store_is_set_up_from_the_configuration() {
    let config = Config {
        databases: 3,
        maxmemory: 5000,
        maxmemory_policy: EvictionPolicy::VolatileTtl,
        ..tiny_config()
    };
    let chunk_size = config.tuning.chunk_size;
    let server = TestServer::start(config).await;
    let store = &server.store;
    assert_eq!(store.databases(), 3);
    assert_eq!(store.memory().limit(), 5000);
    assert_eq!(store.memory().chunk_size(), chunk_size);
    assert_eq!(store.maxmemory_policy(), EvictionPolicy::VolatileTtl);
    // The counter the server reports is the store's.
    assert!(Arc::ptr_eq(&server.memory, store.memory()));
}

#[tokio::test]
async fn a_server_needs_a_database() {
    let config = Config {
        port: 0,
        databases: 0,
        ..Config::default()
    };
    let error = vapor_server::Server::bind(config).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "databases must be at least 1");
}

#[tokio::test]
async fn select_reaches_the_databases_the_store_has() {
    let config = Config {
        databases: 3,
        ..Config::default()
    };
    let server = TestServer::start(config).await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("SELECT 2").await, "+OK\r\n");
    assert_eq!(
        client.cmd("SELECT 3").await,
        "-ERR DB index is out of range\r\n"
    );
    // A refused SELECT leaves the connection where it was.
    assert!(client.cmd("CLIENT INFO").await.text().contains(" db=2 "));
}

#[tokio::test]
async fn config_set_changes_the_store_s_limit_and_policy() {
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    let set = "CONFIG SET maxmemory 2mb maxmemory-policy allkeys-lru";
    assert_eq!(client.cmd(set).await, "+OK\r\n");
    assert_eq!(server.store.memory().limit(), 2 * 1024 * 1024);
    assert_eq!(server.store.maxmemory_policy(), EvictionPolicy::AllKeysLru);
    let text = client.cmd("INFO memory").await.text();
    assert_eq!(info_field(&text, "maxmemory").unwrap(), "2097152");
    assert_eq!(
        info_field(&text, "maxmemory_policy").unwrap(),
        "allkeys-lru"
    );
}

#[tokio::test]
async fn the_timer_removes_keys_whose_time_has_come() {
    let config = Config {
        hz: 100,
        ..Config::default()
    };
    let server = TestServer::start(config).await;
    let soon = server.store.now_ms() + 30;
    put(&server, 0, b"blob", &pattern(5000), Expiry::At(soon));
    put(&server, 2, b"other", &pattern(3000), Expiry::At(soon));
    put(&server, 0, b"kept", b"x", Expiry::Clear);

    // No command touches these keys, so only the timer's sweep can have removed them.
    let store = &server.store;
    eventually("the keys have expired", || {
        store.db(0).len() == 1 && store.db(2).is_empty()
    })
    .await;
    assert!(server.memory.used() < 1000, "what expired wasn't freed");

    let mut client = server.connect().await;
    let text = client.cmd("INFO").await.text();
    assert_eq!(info_field(&text, "expired_keys").unwrap(), "2");
    assert!(text.ends_with("# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n"));
}

#[tokio::test]
async fn info_reports_the_keyspace_as_redis_does() {
    let mut d = differential!();
    // With no keys the section is its title alone.
    assert_eq!(d.same("INFO keyspace").await.text(), "# Keyspace\r\n");

    // The same keys on both sides: Redis is told, and vapor's store is handed them.
    for command in ["SET a 1", "SET b 2", "SELECT 3", "SET c 3", "SELECT 0"] {
        assert_eq!(d.redis.cmd(command).await, "+OK\r\n");
    }
    put(&d.server, 0, b"a", b"1", Expiry::Clear);
    put(&d.server, 0, b"b", b"2", Expiry::Clear);
    put(&d.server, 3, b"c", b"3", Expiry::Clear);
    let text = d.same("INFO keyspace").await.text();
    assert_eq!(
        text,
        "# Keyspace\r\n\
         db0:keys=2,expires=0,avg_ttl=0,subexpiry=0\r\n\
         db3:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n"
    );

    // Keys that expire are counted apart. Redis estimates how long they have left on average
    // from the keys it samples; vapor doesn't sample, and says 0.
    assert_eq!(d.redis.cmd("SET d 4 EX 1000").await, "+OK\r\n");
    let later = d.server.store.now_ms() + 1_000_000;
    put(&d.server, 0, b"d", b"4", Expiry::At(later));
    let without_avg_ttl = |reply: &crate::support::Reply| -> Vec<String> {
        let fields = reply.text().replace("\r\n", ",");
        let fields = fields
            .split(',')
            .filter(|field| !field.starts_with("avg_ttl="));
        fields.map(str::to_owned).collect()
    };
    let (vapor, _) = d.same_by("INFO keyspace", without_avg_ttl).await;
    assert!(vapor.text().contains("db0:keys=3,expires=1,avg_ttl=0,"));
}

#[tokio::test]
async fn info_reports_what_the_store_counted() {
    let server = TestServer::default().await;
    put(&server, 0, b"a", b"1", Expiry::Clear);
    let db = server.store.db(0);
    assert!(db.lock(&[b"a"]).get(b"a").is_some());
    assert!(db.lock(&[b"b"]).get(b"b").is_none());
    assert!(db.lock(&[b"c"]).peek(b"c").is_none());

    let mut client = server.connect().await;
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(info_field(&text, "keyspace_hits").unwrap(), "1");
    assert_eq!(info_field(&text, "keyspace_misses").unwrap(), "2");
    assert_eq!(info_field(&text, "expired_keys").unwrap(), "0");
    assert_eq!(info_field(&text, "evicted_keys").unwrap(), "0");
    let text = client.cmd("INFO memory").await.text();
    let used: u64 = info_field(&text, "used_memory").unwrap().parse().unwrap();
    assert_eq!(used, server.store.memory().used());
    assert!(used > 0);
}

/// Every command runs under the store's shared gate, so a transaction, which takes the gate
/// exclusively, shuts every command out. Another thread stands in for the transaction here.
///
/// It lets go by itself, and the test waits on nothing but the reply meanwhile: a command that
/// waits for the gate keeps its thread, and a runtime whose threads are all kept that way runs
/// no timers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_waits_for_whoever_holds_the_gate_exclusively() {
    const HELD_FOR: Duration = Duration::from_millis(300);
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("PING").await, "+PONG\r\n");

    let store = Arc::clone(&server.store);
    let (holding, held) = tokio::sync::oneshot::channel();
    let holder = std::thread::spawn(move || {
        let _gate = store.exclusive();
        holding.send(Instant::now()).unwrap();
        std::thread::sleep(HELD_FOR);
    });
    let taken = held.await.unwrap();

    assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    assert!(
        Instant::now() >= taken + HELD_FOR,
        "a command ran while the gate was held"
    );
    holder.join().unwrap();
}

/// `ECHO value` as the bytes of the request, and of the reply.
fn echo(value: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut request = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()).into_bytes();
    request.extend_from_slice(value);
    request.extend_from_slice(b"\r\n");
    let reply = request[14..].to_vec();
    (request, reply)
}

#[tokio::test]
async fn an_upload_with_no_room_drops_what_has_expired_first() {
    // A timer this slow has ticked once, at the start, by the time anything here expires. So
    // it's the upload's own reservation that has to make the room.
    let config = Config {
        maxmemory: 1000,
        hz: 1,
        ..tiny_config()
    };
    let server = TestServer::start(config).await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    let store = &server.store;

    // A key that takes most of the room.
    put(&server, 0, b"old", &pattern(600), Expiry::Clear);
    let (request, reply) = echo(&pattern(600));
    client.send_raw(&request).await;
    assert_eq!(
        client.reply().await,
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
    );
    assert_eq!(store.db(0).len(), 1);

    // Its time comes, and nothing has removed it yet. Now there's room to be made.
    let soon = store.now_ms() + 5;
    assert!(store.db(0).lock(&[b"old"]).set_expiry(b"old", Some(soon)));
    until_after(&server, soon).await;
    client.send_raw(&request).await;
    assert!(client.reply().await.raw == reply);
    assert!(store.db(0).is_empty());
    assert_eq!(store.stats().expired_keys, 1);
    eventually("the value is freed", || server.memory.used() == 0).await;
}
