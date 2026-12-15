//! `vapor --healthcheck` against a server: what the image's `HEALTHCHECK` runs.

use vapor_server::health;

use crate::support::{Config, TestServer};

/// Runs the check the way the binary does, against `server`, with whatever else is in `config`.
async fn check(server: &TestServer, config: Config) -> Result<(), String> {
    let config = Config {
        bind: "127.0.0.1".to_owned(),
        port: server.addr.port(),
        ..config
    };
    // The check blocks, so it runs off the thread the server is on.
    tokio::task::spawn_blocking(move || health::check(&config))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_running_server_is_healthy() {
    let server = TestServer::default().await;
    assert_eq!(check(&server, Config::default()).await, Ok(()));
    // It finds a server that listens on every address at the loopback one.
    let everywhere = Config {
        bind: "0.0.0.0".to_owned(),
        port: server.addr.port(),
        ..Config::default()
    };
    let checked = tokio::task::spawn_blocking(move || health::check(&everywhere));
    assert_eq!(checked.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_server_with_a_password_is_healthy_whether_or_not_the_check_knows_it() {
    let with_password = Config {
        requirepass: Some("sekrit".to_owned()),
        ..Config::default()
    };
    let server = TestServer::start(with_password.clone()).await;
    assert_eq!(check(&server, with_password).await, Ok(()));
    assert_eq!(check(&server, Config::default()).await, Ok(()));
    // And when the password was changed since the server started.
    let mut client = server.connect().await;
    client.cmd("AUTH sekrit").await;
    assert_eq!(client.cmd("CONFIG SET requirepass other").await, "+OK\r\n");
    assert_eq!(check(&server, Config::default()).await, Ok(()));
}

#[tokio::test]
async fn a_full_server_is_healthy() {
    let server = TestServer::start(Config {
        maxclients: 1,
        ..Config::default()
    })
    .await;
    let mut only = server.connect().await;
    assert_eq!(only.cmd("PING").await, "+PONG\r\n");
    assert_eq!(check(&server, Config::default()).await, Ok(()));
}

#[tokio::test]
async fn a_stopped_server_is_not() {
    let server = TestServer::default().await;
    let port = server.addr.port();
    server.stop().await;
    let config = Config {
        port,
        ..Config::default()
    };
    let result = tokio::task::spawn_blocking(move || health::check(&config))
        .await
        .unwrap();
    let reason = result.unwrap_err();
    assert!(
        reason.starts_with(&format!("127.0.0.1:{port}: ")),
        "{reason}"
    );
}
