//! A vapor server in the test's own process, on a port the system picks.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use vapor_server::{Config, Server};
use vapor_store::{Memory, Store};

use super::Client;

pub struct TestServer {
    pub addr: SocketAddr,
    /// The server's memory counter, to check what a test left counted.
    pub memory: Arc<Memory>,
    /// The server's keyspace, for a test to look into, or to put keys in before any command
    /// can.
    pub store: Arc<Store>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    /// Starts a server with `config`, but on the loopback address and a free port.
    pub async fn start(config: Config) -> TestServer {
        let config = Config {
            bind: "127.0.0.1".to_owned(),
            port: 0,
            ..config
        };
        let server = Server::bind(config).await.expect("couldn't start vapor");
        let addr = server.local_addr();
        let memory = Arc::clone(server.memory());
        let store = Arc::clone(server.store());
        let (stop, stopped) = oneshot::channel::<()>();
        // The server also stops if the test ends without stopping it, since that drops `stop`.
        let task = tokio::spawn(server.run(async {
            let _ = stopped.await;
        }));
        TestServer {
            addr,
            memory,
            store,
            stop: Some(stop),
            task,
        }
    }

    /// A server with the default settings.
    pub async fn default() -> TestServer {
        TestServer::start(Config::default()).await
    }

    pub async fn connect(&self) -> Client {
        Client::connect(self.addr).await
    }

    /// Tells the server to stop, as a signal would, without waiting for it to.
    pub fn begin_stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    /// Waits for the server to have stopped: because it was told to, or because a client sent
    /// `SHUTDOWN`. Panics if it's still running after `within`.
    pub async fn stopped(self, within: Duration) {
        match tokio::time::timeout(within, self.task).await {
            Ok(result) => result
                .expect("the server panicked")
                .expect("the server failed"),
            Err(_) => panic!("the server was still running after {within:?}"),
        }
    }

    /// Stops the server and waits until it has.
    pub async fn stop(mut self) {
        self.begin_stop();
        self.stopped(Duration::from_secs(10)).await;
    }
}
