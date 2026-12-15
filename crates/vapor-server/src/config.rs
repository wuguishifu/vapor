//! How a server is set up: the flags of the `vapor` binary, each also read from `VAPOR_<NAME>`,
//! and the handful of them `CONFIG SET` can change while the server runs.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::RwLock;
use vapor_resp::Limits;
use vapor_store::{EvictionPolicy, StoreConfig};

/// The settings a server starts with. The flags are named as Redis names its settings.
#[derive(Clone, Debug, PartialEq, clap::Args)]
pub struct Config {
    /// The address to listen on
    #[arg(
        long,
        env = "VAPOR_BIND",
        default_value = "127.0.0.1",
        value_name = "ADDRESS"
    )]
    pub bind: String,

    /// The port to listen on
    #[arg(long, env = "VAPOR_PORT", default_value_t = 6379)]
    pub port: u16,

    /// Require clients to authenticate with this password (AUTH <password>)
    #[arg(
        long,
        env = "VAPOR_REQUIREPASS",
        value_name = "PASSWORD",
        hide_env_values = true
    )]
    pub requirepass: Option<String>,

    /// The most memory to use for data, e.g. 512mb or 4gb. 0 is no limit
    #[arg(
        long,
        env = "VAPOR_MAXMEMORY",
        default_value = "0",
        value_name = "BYTES",
        value_parser = parse_memory
    )]
    pub maxmemory: u64,

    /// What to drop when a write doesn't fit under maxmemory: noeviction, allkeys-lru,
    /// volatile-lru, allkeys-random, volatile-random or volatile-ttl
    #[arg(
        long,
        env = "VAPOR_MAXMEMORY_POLICY",
        default_value = "noeviction",
        value_name = "POLICY",
        value_parser = parse_policy
    )]
    pub maxmemory_policy: EvictionPolicy,

    /// How many keys the LRU policies look at for each key they evict, from 1 to 64
    #[arg(long, env = "VAPOR_MAXMEMORY_SAMPLES", default_value_t = vapor_store::DEFAULT_SAMPLES, value_parser = parse_samples)]
    pub maxmemory_samples: usize,

    /// How many numbered databases SELECT can reach
    #[arg(long, env = "VAPOR_DATABASES", default_value_t = 16, value_parser = parse_databases)]
    pub databases: usize,

    /// How many times a second expired keys are swept
    #[arg(long, env = "VAPOR_HZ", default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=500))]
    pub hz: u32,

    /// Close a connection after it has been idle for this many seconds. 0 is never
    #[arg(long, env = "VAPOR_TIMEOUT", default_value_t = 0, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(..=MAX_TIMEOUT))]
    pub timeout: u64,

    /// Seconds between TCP keepalive probes on idle connections. 0 turns them off
    #[arg(long, env = "VAPOR_TCP_KEEPALIVE", default_value_t = 300, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(..=MAX_TIMEOUT))]
    pub tcp_keepalive: u64,

    /// The most clients connected at once
    #[arg(long, env = "VAPOR_MAXCLIENTS", default_value_t = 10000, value_parser = clap::value_parser!(u64).range(1..=u32::MAX as u64))]
    pub maxclients: u64,

    /// The longest argument accepted, e.g. 512mb. 0 is no limit
    #[arg(
        long,
        env = "VAPOR_PROTO_MAX_BULK_LEN",
        default_value = "0",
        value_name = "BYTES",
        value_parser = parse_proto_max_bulk_len
    )]
    pub proto_max_bulk_len: u64,

    /// How much to log: debug, verbose, notice or warning
    #[arg(
        long,
        env = "VAPOR_LOGLEVEL",
        default_value = "notice",
        value_name = "LEVEL"
    )]
    pub loglevel: LogLevel,

    /// Sizes that aren't settings: tests shrink them to cross every boundary with small values.
    #[arg(skip)]
    pub tuning: Tuning,
}

/// Redis's own bound on `timeout` and `tcp-keepalive`.
const MAX_TIMEOUT: u64 = i32::MAX as u64;

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: "127.0.0.1".to_owned(),
            port: 6379,
            requirepass: None,
            maxmemory: 0,
            maxmemory_policy: EvictionPolicy::NoEviction,
            maxmemory_samples: vapor_store::DEFAULT_SAMPLES,
            databases: 16,
            hz: 10,
            timeout: 0,
            tcp_keepalive: 300,
            maxclients: 10000,
            proto_max_bulk_len: 0,
            loglevel: LogLevel::Notice,
            tuning: Tuning::default(),
        }
    }
}

impl Config {
    /// What the flags' parsers refuse, for a `Config` that was built in code and never went
    /// through them. The store panics on these.
    pub fn validate(&self) -> Result<(), String> {
        if self.databases == 0 {
            return Err("databases must be at least 1".to_owned());
        }
        if self.tuning.chunk_size == 0 {
            return Err("the chunk size must be at least 1".to_owned());
        }
        Ok(())
    }

    /// How the store is set up for a server with these settings.
    pub fn store(&self) -> StoreConfig {
        StoreConfig {
            databases: self.databases,
            chunk_size: self.tuning.chunk_size,
            maxmemory: self.maxmemory,
            maxmemory_policy: self.maxmemory_policy,
            maxmemory_samples: self.maxmemory_samples,
            ..StoreConfig::default()
        }
    }
}

/// Buffer and chunk sizes. The defaults are what the server runs with.
#[derive(Clone, Debug, PartialEq)]
pub struct Tuning {
    /// The most bytes one chunk of a value holds.
    pub chunk_size: usize,
    /// An argument longer than this is streamed into the store instead of being buffered, where
    /// a command takes a value.
    pub large_arg_threshold: usize,
    /// How much room a read from the socket is given. Also what the read buffer shrinks back to
    /// after a command that made it grow.
    pub read_buffer: usize,
    /// Replies collect in the write buffer until it's this long, or until there's nothing left
    /// to answer. Then they're flushed, and nothing more is read until they have been.
    pub write_buffer_high_water: usize,
    /// A value up to this long is copied into the write buffer. A longer one is written to the
    /// socket straight from its chunks.
    pub inline_blob_max: usize,
    /// How long commands in flight get to finish once the server is told to stop.
    pub shutdown_grace: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            chunk_size: vapor_store::DEFAULT_CHUNK_SIZE,
            large_arg_threshold: Limits::DEFAULT.large_arg_threshold,
            read_buffer: 16 * 1024,
            write_buffer_high_water: 64 * 1024,
            inline_blob_max: 16 * 1024,
            shutdown_grace: Duration::from_secs(5),
        }
    }
}

/// Redis's log levels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum LogLevel {
    Debug,
    Verbose,
    Notice,
    Warning,
}

impl LogLevel {
    pub const fn name(self) -> &'static str {
        match self {
            LogLevel::Debug => "debug",
            LogLevel::Verbose => "verbose",
            LogLevel::Notice => "notice",
            LogLevel::Warning => "warning",
        }
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The policies vapor implements, by Redis's names, in the order Redis lists them. Redis's LFU
/// policies aren't here: vapor doesn't implement them, and says so rather than pretending.
pub const POLICIES: &[(&str, EvictionPolicy)] = &[
    ("volatile-lru", EvictionPolicy::VolatileLru),
    ("volatile-random", EvictionPolicy::VolatileRandom),
    ("volatile-ttl", EvictionPolicy::VolatileTtl),
    ("allkeys-lru", EvictionPolicy::AllKeysLru),
    ("allkeys-random", EvictionPolicy::AllKeysRandom),
    ("noeviction", EvictionPolicy::NoEviction),
];

/// Redis's name for a policy.
pub fn policy_name(policy: EvictionPolicy) -> &'static str {
    POLICIES
        .iter()
        .find(|(_, p)| *p == policy)
        .map_or("noeviction", |(name, _)| name)
}

/// The policy with this name, whatever its case.
pub fn policy_by_name(name: &[u8]) -> Option<EvictionPolicy> {
    POLICIES
        .iter()
        .find(|(n, _)| n.as_bytes().eq_ignore_ascii_case(name))
        .map(|(_, policy)| *policy)
}

fn parse_policy(name: &str) -> Result<EvictionPolicy, String> {
    policy_by_name(name.as_bytes()).ok_or_else(|| {
        let names: Vec<&str> = POLICIES.iter().map(|(name, _)| *name).collect();
        format!("must be one of: {}", names.join(", "))
    })
}

fn parse_memory(text: &str) -> Result<u64, String> {
    memory_size(text.as_bytes()).ok_or_else(|| "must be a memory value, e.g. 512mb".to_owned())
}

/// Redis doesn't accept a `proto-max-bulk-len` under 1 MiB. vapor adds 0, for no limit.
pub const MIN_PROTO_MAX_BULK_LEN: u64 = 1024 * 1024;
pub const MAX_PROTO_MAX_BULK_LEN: u64 = i64::MAX as u64;

fn parse_proto_max_bulk_len(text: &str) -> Result<u64, String> {
    match parse_memory(text)? {
        0 => Ok(0),
        len if (MIN_PROTO_MAX_BULK_LEN..=MAX_PROTO_MAX_BULK_LEN).contains(&len) => Ok(len),
        _ => Err(format!(
            "must be 0 or between {MIN_PROTO_MAX_BULK_LEN} and {MAX_PROTO_MAX_BULK_LEN}"
        )),
    }
}

fn parse_samples(text: &str) -> Result<usize, String> {
    match usize::from_str(text) {
        Ok(samples) if (1..=vapor_store::MAX_SAMPLES).contains(&samples) => Ok(samples),
        _ => Err(format!(
            "must be between 1 and {}",
            vapor_store::MAX_SAMPLES
        )),
    }
}

fn parse_databases(text: &str) -> Result<usize, String> {
    match usize::from_str(text) {
        Ok(databases) if (1..=i32::MAX as usize).contains(&databases) => Ok(databases),
        _ => Err("must be at least 1".to_owned()),
    }
}

/// Reads a size the way Redis's `memtoull` does: digits, then an optional unit in any case.
/// `k`, `m` and `g` are powers of 1000, and `kb`, `mb` and `gb` are powers of 1024.
///
/// Its quirks are kept, since `CONFIG SET maxmemory` goes through here: no digits at all is 0,
/// digits past `u64::MAX` are `u64::MAX`, and the multiplication wraps.
pub fn memory_size(text: &[u8]) -> Option<u64> {
    // It reads a C string, which ends at the first zero byte.
    let text = text.split(|&byte| byte == 0).next().unwrap_or_default();
    let digits = text.iter().take_while(|b| b.is_ascii_digit()).count();
    let unit: u64 = match text[digits..].to_ascii_lowercase().as_slice() {
        b"" | b"b" => 1,
        b"k" => 1000,
        b"kb" => 1024,
        b"m" => 1000 * 1000,
        b"mb" => 1024 * 1024,
        b"g" => 1000 * 1000 * 1000,
        b"gb" => 1024 * 1024 * 1024,
        _ => return None,
    };
    // Redis copies the digits into a buffer of 128 bytes first.
    if digits >= 128 {
        return None;
    }
    let value = text[..digits].iter().fold(0u64, |value, digit| {
        value
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0'))
    });
    Some(value.wrapping_mul(unit))
}

/// The settings `CONFIG SET` can change while the server runs. Connections read them on every
/// command, so each is an atomic or behind a lock that's only ever held for a moment.
///
/// `maxmemory` and `maxmemory-policy` aren't here: they live in the [`Store`](vapor_store::Store),
/// which is what follows them.
#[derive(Debug)]
pub struct Settings {
    /// The password, if one is required.
    requirepass: RwLock<Option<Bytes>>,
    /// Whether there's a password, to check without taking the lock.
    has_password: AtomicBool,
    timeout: AtomicU64,
    proto_max_bulk_len: AtomicU64,
}

impl Settings {
    pub fn new(config: &Config) -> Settings {
        let settings = Settings {
            requirepass: RwLock::new(None),
            has_password: AtomicBool::new(false),
            timeout: AtomicU64::new(config.timeout),
            proto_max_bulk_len: AtomicU64::new(config.proto_max_bulk_len),
        };
        let password = config.requirepass.as_deref().unwrap_or_default();
        settings.set_requirepass(Bytes::copy_from_slice(password.as_bytes()));
        settings
    }

    /// Whether clients have to authenticate.
    pub fn has_password(&self) -> bool {
        self.has_password.load(Ordering::Relaxed)
    }

    /// The password, or empty if there's none.
    pub fn requirepass(&self) -> Bytes {
        self.requirepass.read().clone().unwrap_or_default()
    }

    /// Sets the password. An empty one means none is required, as in Redis.
    pub fn set_requirepass(&self, password: Bytes) {
        let password = (!password.is_empty()).then_some(password);
        let mut current = self.requirepass.write();
        self.has_password
            .store(password.is_some(), Ordering::Relaxed);
        *current = password;
    }

    /// Whether `attempt` is the password. Takes the same time wherever the first difference is,
    /// so the time a wrong guess takes says nothing about how much of it was right.
    pub fn password_matches(&self, attempt: &[u8]) -> bool {
        let current = self.requirepass.read();
        let Some(password) = current.as_deref() else {
            return false;
        };
        let mut difference = password.len() ^ attempt.len();
        for (i, byte) in attempt.iter().enumerate() {
            // Compare against the password's own bytes over and over when the attempt is
            // longer, so the loop's length depends on the attempt alone.
            let expected = password
                .get(i % password.len().max(1))
                .copied()
                .unwrap_or(0);
            difference |= usize::from(expected ^ byte);
        }
        difference == 0
    }

    /// How long a connection may sit idle. `None` is forever.
    pub fn timeout(&self) -> Option<Duration> {
        match self.timeout.load(Ordering::Relaxed) {
            0 => None,
            seconds => Some(Duration::from_secs(seconds)),
        }
    }

    pub fn timeout_secs(&self) -> u64 {
        self.timeout.load(Ordering::Relaxed)
    }

    pub fn set_timeout_secs(&self, seconds: u64) {
        self.timeout.store(seconds, Ordering::Relaxed);
    }

    /// The longest argument accepted. 0 is no limit.
    pub fn proto_max_bulk_len(&self) -> u64 {
        self.proto_max_bulk_len.load(Ordering::Relaxed)
    }

    pub fn set_proto_max_bulk_len(&self, len: u64) {
        self.proto_max_bulk_len.store(len, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Cli {
        #[command(flatten)]
        config: Config,
    }

    fn parse(args: &[&str]) -> Result<Config, clap::Error> {
        let args = std::iter::once("vapor").chain(args.iter().copied());
        Cli::try_parse_from(args).map(|cli| cli.config)
    }

    #[test]
    fn no_flags_gives_the_defaults() {
        // Only true while no VAPOR_ variable is set, which is how the tests are run.
        assert_eq!(parse(&[]).unwrap(), Config::default());
    }

    #[test]
    fn every_flag_is_read() {
        let config = parse(&[
            "--bind",
            "0.0.0.0",
            "--port",
            "7000",
            "--requirepass",
            "sekrit",
            "--maxmemory",
            "4gb",
            "--maxmemory-policy",
            "allkeys-lru",
            "--maxmemory-samples",
            "10",
            "--databases",
            "4",
            "--hz",
            "50",
            "--timeout",
            "30",
            "--tcp-keepalive",
            "60",
            "--maxclients",
            "5",
            "--proto-max-bulk-len",
            "512mb",
            "--loglevel",
            "debug",
        ])
        .unwrap();
        assert_eq!(
            config,
            Config {
                bind: "0.0.0.0".to_owned(),
                port: 7000,
                requirepass: Some("sekrit".to_owned()),
                maxmemory: 4 << 30,
                maxmemory_policy: EvictionPolicy::AllKeysLru,
                maxmemory_samples: 10,
                databases: 4,
                hz: 50,
                timeout: 30,
                tcp_keepalive: 60,
                maxclients: 5,
                proto_max_bulk_len: 512 << 20,
                loglevel: LogLevel::Debug,
                tuning: Tuning::default(),
            }
        );
    }

    #[test]
    fn bad_values_are_refused() {
        for args in [
            ["--port", "70000"],
            ["--maxmemory", "lots"],
            ["--maxmemory", "-1"],
            ["--maxmemory", "1.5gb"],
            ["--maxmemory-policy", "allkeys-lfu"],
            ["--maxmemory-policy", "sometimes"],
            ["--maxmemory-samples", "0"],
            ["--maxmemory-samples", "65"],
            ["--databases", "0"],
            ["--hz", "0"],
            ["--maxclients", "0"],
            ["--proto-max-bulk-len", "1000"],
            ["--loglevel", "chatty"],
            ["--timeout", "-1"],
        ] {
            assert!(parse(&args).is_err(), "{args:?} was accepted");
        }
    }

    #[test]
    fn memory_sizes_are_redis_s() {
        for (text, bytes) in [
            ("0", 0),
            ("1", 1),
            ("1b", 1),
            ("5B", 5),
            ("1k", 1000),
            ("1kb", 1024),
            ("1K", 1000),
            ("1Kb", 1024),
            ("1m", 1_000_000),
            ("5mb", 5 << 20),
            ("5MB", 5 << 20),
            ("1g", 1_000_000_000),
            ("1gb", 1 << 30),
            ("1G", 1_000_000_000),
            ("512mb", 512 << 20),
            // Redis's quirks.
            ("", 0),
            ("mb", 0),
            ("99999999999999999999", u64::MAX),
            ("99999999999gb", 15_140_462_030_378_500_096),
        ] {
            assert_eq!(memory_size(text.as_bytes()), Some(bytes), "{text:?}");
        }
        for text in [
            "abc", "-1", "+5", " 5", "5 ", "1.5gb", "5tb", "5 mb", "0x10",
        ] {
            assert_eq!(memory_size(text.as_bytes()), None, "{text:?}");
        }
        assert_eq!(memory_size("1".repeat(128).as_bytes()), None);
    }

    #[test]
    fn policies_go_by_redis_s_names() {
        for (name, policy) in POLICIES {
            assert_eq!(policy_name(*policy), *name);
            assert_eq!(policy_by_name(name.as_bytes()), Some(*policy));
            assert_eq!(
                policy_by_name(name.to_uppercase().as_bytes()),
                Some(*policy)
            );
        }
        assert_eq!(policy_by_name(b"allkeys-lfu"), None);
    }

    #[test]
    fn an_empty_password_is_no_password() {
        let settings = Settings::new(&Config {
            requirepass: Some(String::new()),
            ..Config::default()
        });
        assert!(!settings.has_password());
        assert!(!settings.password_matches(b""));
        assert_eq!(settings.requirepass(), Bytes::new());
    }

    #[test]
    fn a_password_matches_itself_alone() {
        let settings = Settings::new(&Config {
            requirepass: Some("sekrit".to_owned()),
            ..Config::default()
        });
        assert!(settings.has_password());
        assert!(settings.password_matches(b"sekrit"));
        for wrong in [
            &b""[..],
            b"s",
            b"sekri",
            b"sekrit!",
            b"sekritsekrit",
            b"SEKRIT",
            b"xekrit",
        ] {
            assert!(!settings.password_matches(wrong), "{wrong:?} matched");
        }
        settings.set_requirepass(Bytes::from_static(b"other"));
        assert!(settings.password_matches(b"other"));
        assert!(!settings.password_matches(b"sekrit"));
        settings.set_requirepass(Bytes::new());
        assert!(!settings.has_password());
        assert!(!settings.password_matches(b"other"));
    }
}
