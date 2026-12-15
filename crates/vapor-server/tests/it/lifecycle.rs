//! A server's life: connections it won't take, connections it closes for being idle, and how it
//! stops.

use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::support::normalize::info_field;
use crate::support::{Client, Config, TestServer, eventually, pattern};

#[tokio::test]
async fn connections_past_maxclients_are_refused_with_redis_s_error() {
    let server = TestServer::start(Config {
        maxclients: 2,
        ..Config::default()
    })
    .await;
    let mut first = server.connect().await;
    let mut second = server.connect().await;
    assert_eq!(first.cmd("PING").await, "+PONG\r\n");
    assert_eq!(second.cmd("PING").await, "+PONG\r\n");

    // What Redis sends a connection it has no room for, and then closes it.
    for _ in 0..3 {
        let mut refused = server.connect().await;
        assert_eq!(
            refused.rest().await,
            b"-ERR max number of clients reached\r\n"
        );
    }
    // The two that got in are untouched, and count as the only ones.
    assert_eq!(first.cmd("PING").await, "+PONG\r\n");
    let info = first.cmd("INFO").await.text();
    assert_eq!(info_field(&info, "connected_clients").unwrap(), "2");
    assert_eq!(info_field(&info, "rejected_connections").unwrap(), "3");
    assert_eq!(
        info_field(&info, "total_connections_received").unwrap(),
        "5"
    );

    // A place opens when one of them leaves.
    drop(second);
    let mut third = loop {
        let mut client = server.connect().await;
        client.send("PING").await;
        match client.rest_or_reply().await {
            Some(reply) if reply == "+PONG\r\n" => break client,
            _ => tokio::time::sleep(Duration::from_millis(2)).await,
        }
    };
    assert_eq!(third.cmd("PING").await, "+PONG\r\n");
}

#[tokio::test]
async fn an_idle_connection_is_closed_after_the_timeout() {
    let server = TestServer::start(Config {
        timeout: 1,
        ..Config::default()
    })
    .await;
    let mut idle = server.connect().await;
    let mut busy = server.connect().await;
    assert_eq!(idle.cmd("PING").await, "+PONG\r\n");
    let start = Instant::now();

    // One that keeps talking stays, however long it has been connected.
    let talking = async {
        while start.elapsed() < Duration::from_millis(1800) {
            assert_eq!(busy.cmd("PING").await, "+PONG\r\n");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    // The idle one is closed without a word, as Redis closes one, about a second in.
    let waiting = async {
        idle.expect_closed().await;
        start.elapsed()
    };
    let ((), closed_after) = tokio::join!(talking, waiting);
    assert!(
        closed_after >= Duration::from_millis(900),
        "closed after {closed_after:?}"
    );
    assert!(
        closed_after < Duration::from_millis(1700),
        "closed after {closed_after:?}"
    );
}

#[tokio::test]
async fn a_connection_that_stalls_in_the_middle_of_a_command_is_idle_too() {
    let server = TestServer::start(Config {
        timeout: 1,
        ..Config::default()
    })
    .await;
    // Half a command, half a large value, and a reply nobody reads.
    let mut half_command = server.connect().await;
    half_command.send_raw("*2\r\n$4\r\nECHO\r\n$5\r\nhel").await;
    let mut half_upload = server.connect().await;
    half_upload
        .send_raw("*2\r\n$4\r\nECHO\r\n$3145728\r\nabc")
        .await;
    eventually("the upload is counted", || {
        server.memory.used() == 3_145_728
    })
    .await;
    let mut unread = TcpStream::connect(server.addr).await.unwrap();
    let value = pattern(32 * 1024 * 1024);
    let request = [
        format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()).as_bytes(),
        &value,
        b"\r\n",
    ]
    .concat();
    tokio::io::AsyncWriteExt::write_all(&mut unread, &request)
        .await
        .unwrap();

    let start = Instant::now();
    half_command.expect_closed().await;
    half_upload.expect_closed().await;
    // Each gave back what it held.
    eventually("the values are freed", || server.memory.used() == 0).await;
    assert!(
        start.elapsed() < Duration::from_millis(2500),
        "took {:?}",
        start.elapsed()
    );
    // The reply that wasn't read was cut short, not delivered in full.
    let mut received = 0;
    let mut buf = vec![0; 1024 * 1024];
    while let Ok(count @ 1..) = unread.read(&mut buf).await {
        received += count;
    }
    assert!(
        received < value.len(),
        "all {received} bytes were delivered"
    );
}

#[tokio::test]
async fn a_timeout_set_while_running_reaches_connections_already_idle() {
    let server = TestServer::default().await;
    let mut idle = server.connect().await;
    let mut admin = server.connect().await;
    assert_eq!(idle.cmd("PING").await, "+PONG\r\n");
    // No timeout: it's still there after a while.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(idle.cmd("PING").await, "+PONG\r\n");

    assert_eq!(admin.cmd("CONFIG SET timeout 1").await, "+OK\r\n");
    let start = Instant::now();
    let keep_alive = async {
        // The connection that set it lives by it as well, and stays while it talks.
        while start.elapsed() < Duration::from_millis(1500) {
            assert_eq!(admin.cmd("PING").await, "+PONG\r\n");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let ((), ()) = tokio::join!(keep_alive, idle.expect_closed());
    assert!(
        start.elapsed() < Duration::from_millis(2500),
        "took {:?}",
        start.elapsed()
    );

    // And taking it away again reaches them too.
    let mut patient = server.connect().await;
    assert_eq!(admin.cmd("CONFIG SET timeout 0").await, "+OK\r\n");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(patient.cmd("PING").await, "+PONG\r\n");
    assert_eq!(admin.cmd("PING").await, "+PONG\r\n");
}

#[tokio::test]
async fn stopping_closes_idle_connections_and_refuses_new_ones() {
    let mut server = TestServer::default().await;
    let addr = server.addr;
    let mut idle = server.connect().await;
    let mut other = server.connect().await;
    assert_eq!(idle.cmd("PING").await, "+PONG\r\n");

    let start = Instant::now();
    server.begin_stop();
    idle.expect_closed().await;
    other.expect_closed().await;
    server.stopped(Duration::from_secs(2)).await;
    // Nothing was in flight, so there was nothing to wait for.
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "took {:?}",
        start.elapsed()
    );
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test]
async fn stopping_lets_a_reply_in_flight_finish() {
    let mut server = TestServer::default().await;
    let mut client = server.connect().await;
    // A reply far longer than the sockets hold, so the server is still sending it when it's
    // told to stop.
    let value = pattern(32 * 1024 * 1024);
    client
        .send_raw(format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()))
        .await;
    client.send_raw(&value).await;
    client.send_raw("\r\n*1\r\n$4\r\nPING\r\n").await;
    let mut start = vec![0; 1024];
    client.stream().read_exact(&mut start).await.unwrap();

    server.begin_stop();
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The whole reply arrives, and then the connection closes. The PING behind it is answered
    // too: it had arrived, so it was in flight.
    let mut rest = Vec::new();
    client.stream().read_to_end(&mut rest).await.unwrap();
    let reply = [start, rest].concat();
    let header = format!("${}\r\n", value.len());
    assert_eq!(reply.len(), header.len() + value.len() + 2 + 7);
    assert!(reply.starts_with(header.as_bytes()));
    assert!(reply[header.len()..header.len() + value.len()] == value);
    assert!(reply.ends_with(b"\r\n+PONG\r\n"));
    server.stopped(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn stopping_drops_an_upload_that_is_not_finished() {
    let mut server = TestServer::default().await;
    let memory = std::sync::Arc::clone(&server.memory);
    let mut client = server.connect().await;
    client.send_raw("*2\r\n$4\r\nECHO\r\n$3145728\r\nabc").await;
    eventually("the upload is counted", || memory.used() == 3_145_728).await;
    server.begin_stop();
    client.expect_closed().await;
    server.stopped(Duration::from_secs(2)).await;
    assert_eq!(memory.used(), 0);
}

#[tokio::test]
async fn stopping_does_not_wait_for_ever_for_a_client_that_will_not_read() {
    let mut server = TestServer::start(Config {
        tuning: vapor_server::Tuning {
            shutdown_grace: Duration::from_millis(300),
            ..Default::default()
        },
        ..Config::default()
    })
    .await;
    let memory = std::sync::Arc::clone(&server.memory);
    let mut client = server.connect().await;
    let value = pattern(32 * 1024 * 1024);
    client
        .send_raw(format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()))
        .await;
    client.send_raw(&value).await;
    client.send_raw("\r\n").await;
    // The reply has started to arrive, and that's all of it this client will read.
    let mut start = vec![0; 1024];
    client.stream().read_exact(&mut start).await.unwrap();
    assert!(memory.used() > 0);

    // The client never reads. The server gives it the grace period and then goes anyway.
    let start = Instant::now();
    server.begin_stop();
    server.stopped(Duration::from_secs(5)).await;
    assert!(
        start.elapsed() >= Duration::from_millis(250),
        "took {:?}",
        start.elapsed()
    );
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "took {:?}",
        start.elapsed()
    );
    eventually("the value is freed", || memory.used() == 0).await;
}

/// `SHUTDOWN` with `options` stops a server: no reply, every connection closed, and `run`
/// returns.
async fn shutdown_stops_the_server(options: &str) {
    let server = TestServer::default().await;
    let addr = server.addr;
    let mut client = server.connect().await;
    let mut bystander = server.connect().await;
    assert_eq!(bystander.cmd("PING").await, "+PONG\r\n");
    // Like Redis, nothing is sent back: the connection just closes. Not even to what came
    // before it in the same write is lost, though.
    client
        .send_raw(format!("PING\r\nSHUTDOWN {options}\r\nPING\r\n"))
        .await;
    assert_eq!(client.rest().await, b"+PONG\r\n", "SHUTDOWN {options}");
    bystander.expect_closed().await;
    server.stopped(Duration::from_secs(2)).await;
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test]
async fn shutdown_stops_the_server_whatever_it_is_told_about_saving() {
    for options in [
        "",
        "NOSAVE",
        "SAVE",
        "NOW",
        "FORCE",
        "nosave now force",
        "SAVE NOW",
    ] {
        shutdown_stops_the_server(options).await;
    }
}

#[tokio::test]
async fn shutdown_that_is_refused_leaves_the_server_running() {
    let server = TestServer::start(Config {
        requirepass: Some("sekrit".to_owned()),
        ..Config::default()
    })
    .await;
    let mut client = server.connect().await;
    // Not without authenticating.
    assert_eq!(
        client.cmd("SHUTDOWN").await,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(client.cmd("AUTH sekrit").await, "+OK\r\n");
    assert_eq!(
        client.cmd("SHUTDOWN NOSAVE SAVE").await,
        "-ERR syntax error\r\n"
    );
    assert_eq!(
        client.cmd("SHUTDOWN ABORT").await,
        "-ERR No shutdown in progress.\r\n"
    );
    assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    let mut another: Client = server.connect().await;
    assert_eq!(another.cmd("AUTH sekrit").await, "+OK\r\n");
    server.stop().await;
}
