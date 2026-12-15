//! The differential harness: the same commands to vapor and to Redis, and the replies compared.

use std::fmt::Debug;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};

use vapor_server::Config;

use super::client::escape;
use super::oracle::{self, Exclusive};
use super::{Client, Command, Reply, TestServer};

/// The one password differential tests may give the oracle, so that a test that's cut short
/// doesn't lock the next one out.
pub const PASSWORD: &str = "sekrit";

/// A connection to vapor and one to the oracle, in the same state.
pub struct Pair {
    pub vapor: Client,
    pub redis: Client,
}

impl Pair {
    /// Sends a command to both, and fails unless the replies are the same, byte for byte.
    /// Returns the reply.
    pub async fn same(&mut self, command: impl Command) -> Reply {
        let args = command.into_args();
        let (vapor, redis) = self.both(&args).await;
        assert!(
            vapor == redis,
            "replies differ for {}\n  vapor: {vapor:?}\n  redis: {redis:?}",
            show(&args)
        );
        vapor
    }

    /// Sends a command to both, and fails unless `view` gives the same for each reply. For
    /// replies with parts that legitimately differ: `view` picks out what shouldn't.
    pub async fn same_by<T: PartialEq + Debug>(
        &mut self,
        command: impl Command,
        view: impl Fn(&Reply) -> T,
    ) -> (Reply, Reply) {
        let args = command.into_args();
        let (vapor, redis) = self.both(&args).await;
        let (vapor_view, redis_view) = (view(&vapor), view(&redis));
        assert!(
            vapor_view == redis_view,
            "replies differ for {}\n  vapor: {vapor_view:?}\n  redis: {redis_view:?}\n  \
             vapor's whole reply: {vapor:?}\n  redis's whole reply: {redis:?}",
            show(&args)
        );
        (vapor, redis)
    }

    /// Switches both connections to RESP3. `HELLO`'s reply names the server's version and the
    /// connection's id, so it's never the same bytes: see [`normalize::hello`] to compare it.
    ///
    /// [`normalize::hello`]: super::normalize::hello
    pub async fn resp3(&mut self) {
        let (vapor, redis) = self.both("HELLO 3").await;
        assert!(vapor.raw.starts_with(b"%7\r\n"), "vapor: {vapor:?}");
        assert!(redis.raw.starts_with(b"%7\r\n"), "redis: {redis:?}");
    }

    /// Sends a command to both and returns vapor's reply and Redis's, uncompared.
    pub async fn both(&mut self, command: impl Command) -> (Reply, Reply) {
        let args = command.into_args();
        self.vapor.send(&args).await;
        self.redis.send(&args).await;
        (self.vapor.reply().await, self.redis.reply().await)
    }

    /// Sends bytes as they are to both, reads `replies` replies from each, and fails unless
    /// they're the same. For what a command can't express: inline commands, pipelines, input
    /// split in odd places.
    pub async fn same_raw(&mut self, bytes: impl AsRef<[u8]>, replies: usize) -> Vec<Reply> {
        let bytes = bytes.as_ref();
        self.vapor.send_raw(bytes).await;
        self.redis.send_raw(bytes).await;
        let vapor = self.vapor.replies(replies).await;
        let redis = self.redis.replies(replies).await;
        assert!(
            vapor == redis,
            "replies differ for {}\n  vapor: {vapor:?}\n  redis: {redis:?}",
            escape(bytes)
        );
        vapor
    }

    /// Sends bytes as they are to both, and fails unless both then send the same and close the
    /// connection. For input that ends a connection: protocol errors, `QUIT`.
    pub async fn same_until_closed(&mut self, bytes: impl AsRef<[u8]>) -> Vec<u8> {
        let bytes = bytes.as_ref();
        self.vapor.send_raw(bytes).await;
        self.redis.send_raw(bytes).await;
        let vapor = self.vapor.rest().await;
        let redis = self.redis.rest().await;
        assert!(
            vapor == redis,
            "what was sent before closing differs for {}\n  vapor: {}\n  redis: {}",
            escape(bytes),
            escape(&vapor),
            escape(&redis)
        );
        vapor
    }
}

fn show(args: &[Vec<u8>]) -> String {
    let words: Vec<String> = args.iter().map(|arg| escape(arg)).collect();
    words.join(" ")
}

/// One differential test's setup: a vapor server of its own, the oracle to itself, and a
/// [`Pair`] of connections, which this dereferences to.
pub struct Differential {
    pair: Pair,
    pub server: TestServer,
    oracle: SocketAddr,
    _exclusive: Exclusive,
}

impl Differential {
    /// Starts vapor with `config` and readies the oracle: emptied, with the settings a test
    /// could have changed put back and its counters at zero, and with vapor's password if
    /// `config` sets one (which has to be [`PASSWORD`]). `None` if there's no oracle, and the test should be skipped.
    pub async fn start(config: Config) -> Option<Differential> {
        let oracle = oracle::addr()?;
        let exclusive = oracle::exclusive(oracle).await;
        if let Some(password) = &config.requirepass {
            assert_eq!(
                password, PASSWORD,
                "differential tests use the one password"
            );
        }

        let mut redis = Client::connect(oracle).await;
        // Whichever of these two applies: the first fails where no password is set.
        redis.cmd(["AUTH", PASSWORD]).await;
        for reset in [
            "CONFIG SET requirepass \"\"",
            "FLUSHALL",
            "CONFIG SET maxmemory 0 maxmemory-policy noeviction maxmemory-samples 5 timeout 0",
            "CONFIG SET proto-max-bulk-len 536870912",
            "CONFIG SET client-output-buffer-limit \"normal 0 0 0 slave 268435456 67108864 60 \
             pubsub 33554432 8388608 60\"",
            // A test's own vapor counts hits, misses and expired keys from zero, and so does
            // the oracle once it's told to: FLUSHALL leaves its counters as they were.
            "CONFIG RESETSTAT",
        ] {
            let reply = redis.cmd(reset).await;
            assert!(
                reply == "+OK\r\n",
                "couldn't reset the oracle: {reset}: {reply:?}"
            );
        }
        if config.requirepass.is_some() {
            let reply = redis.cmd(["CONFIG", "SET", "requirepass", PASSWORD]).await;
            assert!(
                reply == "+OK\r\n",
                "couldn't set the oracle's password: {reply:?}"
            );
        }
        drop(redis);

        let server = TestServer::start(config).await;
        let pair = Pair {
            vapor: server.connect().await,
            redis: Client::connect(oracle).await.named("redis"),
        };
        Some(Differential {
            pair,
            server,
            oracle,
            _exclusive: exclusive,
        })
    }

    /// Another connection to each server, as new: RESP2, database 0, not authenticated.
    pub async fn pair(&self) -> Pair {
        Pair {
            vapor: self.server.connect().await,
            redis: Client::connect(self.oracle).await.named("redis"),
        }
    }
}

impl Deref for Differential {
    type Target = Pair;

    fn deref(&self) -> &Pair {
        &self.pair
    }
}

impl DerefMut for Differential {
    fn deref_mut(&mut self) -> &mut Pair {
        &mut self.pair
    }
}
