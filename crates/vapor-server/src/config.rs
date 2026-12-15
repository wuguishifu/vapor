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

    /// The most zeros one SETRANGE may add between the end of a value and its offset, e.g. 1gb.
    /// 0 is no limit
    #[arg(
        long,
        env = "VAPOR_SETRANGE_MAX_GAP",
        default_value = "512mb",
        value_name = "BYTES",
        value_parser = parse_memory
    )]
    pub setrange_max_gap: u64,

    /// Close a client that leaves this many bytes of replies unread, as Redis's setting does:
    /// normal <hard> <soft> <seconds>. 0 is no limit
    #[arg(
        long,
        env = "VAPOR_CLIENT_OUTPUT_BUFFER_LIMIT",
        default_value = "normal 0 0 0",
        value_name = "LIMITS",
        value_parser = parse_output_buffer_limits
    )]
    pub client_output_buffer_limit: OutputBufferLimits,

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

/// The default `setrange-max-gap`. Redis as it comes lets no string past 512 MB, so it never
/// makes a gap this long, and a `SETRANGE` it accepts isn't refused for its gap here.
pub const DEFAULT_SETRANGE_MAX_GAP: u64 = 512 * 1024 * 1024;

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
            setrange_max_gap: DEFAULT_SETRANGE_MAX_GAP,
            client_output_buffer_limit: OutputBufferLimits::default(),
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
    /// to answer. Then the socket is given what it will take of them, and what it won't is
    /// queued in blocks of about this size.
    pub write_buffer_high_water: usize,
    /// A value up to this long is copied into the write buffer. A longer one is written to the
    /// socket straight from its chunks.
    pub inline_blob_max: usize,
    /// A connection that hasn't had to wait for its socket lets the others on its thread go
    /// first each time it has read and written this many bytes. That's what keeps a large
    /// transfer from holding up the small commands of other connections.
    pub yield_after_bytes: usize,
    /// And each time it has run this many commands, which does the same for a pipeline that
    /// never runs dry.
    pub yield_after_commands: usize,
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
            yield_after_bytes: 1024 * 1024,
            yield_after_commands: 256,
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

fn parse_output_buffer_limits(text: &str) -> Result<OutputBufferLimits, String> {
    let change = OutputBufferLimitsChange::parse(text.as_bytes()).map_err(str::to_owned)?;
    let mut limits = OutputBufferLimits::default();
    limits.apply(&change);
    Ok(limits)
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

/// A limit on the replies that wait to be sent to one client: the `<hard> <soft> <seconds>` of
/// Redis's `client-output-buffer-limit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutputBufferLimit {
    /// A client is closed as soon as this many bytes wait. 0 is no limit.
    pub hard: u64,
    /// A client is closed once this many bytes have waited for `soft_seconds` on end. 0 is no
    /// limit.
    pub soft: u64,
    pub soft_seconds: u32,
}

impl OutputBufferLimit {
    /// Whether this limits anything.
    pub const fn is_set(&self) -> bool {
        self.hard != 0 || self.soft != 0
    }
}

/// Redis's `client-output-buffer-limit`: a limit for each of its classes of client.
///
/// Every client of vapor is a `normal` one, so that's the limit that's enforced. The other two
/// are kept and reported as Redis keeps and reports them, and apply to nothing, so that what a
/// script written for Redis sets and reads back is what it would be there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputBufferLimits {
    pub normal: OutputBufferLimit,
    pub replica: OutputBufferLimit,
    pub pubsub: OutputBufferLimit,
}

/// Redis's own defaults: no limit for normal clients.
impl Default for OutputBufferLimits {
    fn default() -> Self {
        const MB: u64 = 1024 * 1024;
        OutputBufferLimits {
            normal: OutputBufferLimit::default(),
            replica: OutputBufferLimit {
                hard: 256 * MB,
                soft: 64 * MB,
                soft_seconds: 60,
            },
            pubsub: OutputBufferLimit {
                hard: 32 * MB,
                soft: 8 * MB,
                soft_seconds: 60,
            },
        }
    }
}

impl OutputBufferLimits {
    /// Changes the limits of the classes `change` names.
    pub fn apply(&mut self, change: &OutputBufferLimitsChange) {
        let classes = [&mut self.normal, &mut self.replica, &mut self.pubsub];
        for (limit, new) in classes.into_iter().zip(change.0) {
            if let Some(new) = new {
                *limit = new;
            }
        }
    }
}

/// As `CONFIG GET client-output-buffer-limit` prints them in Redis, which calls a replica a
/// slave here.
impl fmt::Display for OutputBufferLimits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let classes = [
            ("normal", self.normal),
            ("slave", self.replica),
            ("pubsub", self.pubsub),
        ];
        for (index, (name, limit)) in classes.into_iter().enumerate() {
            let space = if index == 0 { "" } else { " " };
            let OutputBufferLimit {
                hard,
                soft,
                soft_seconds,
            } = limit;
            write!(f, "{space}{name} {hard} {soft} {soft_seconds}")?;
        }
        Ok(())
    }
}

/// What a value of `client-output-buffer-limit` changes: the limit of each class it names, in
/// the order normal, replica, pubsub.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutputBufferLimitsChange([Option<OutputBufferLimit>; 3]);

impl OutputBufferLimitsChange {
    /// Reads a value the way Redis's `updateClientOutputBufferLimit` does, and refuses one in
    /// its words: `<class> <hard> <soft> <seconds>`, any number of times, with one space
    /// between words. A class that isn't named keeps its limit, so the empty value changes
    /// nothing.
    ///
    /// Its quirks are kept, since `CONFIG SET` goes through here. The sizes are read as
    /// `maxmemory` is. The seconds are read by C's `strtoll` and then kept in an `int`: an
    /// empty word is 0, and a number past an `int` is whatever its low 32 bits say.
    pub fn parse(text: &[u8]) -> Result<OutputBufferLimitsChange, &'static str> {
        const NUMBERS: &str =
            "Error in hard, soft or soft_seconds setting in buffer limit configuration.";
        // Splitting nothing gives no words, where `split` would give one empty word.
        let words: Vec<&[u8]> = match text {
            [] => Vec::new(),
            text => text.split(|&byte| byte == b' ').collect(),
        };
        if !words.len().is_multiple_of(4) {
            return Err("Wrong number of arguments in buffer limit configuration.");
        }
        let mut change = OutputBufferLimitsChange::default();
        for group in words.chunks_exact(4) {
            // Redis compares the name as a C string, which ends at the first zero byte.
            let name = group[0].split(|&byte| byte == 0).next().unwrap_or_default();
            let class = [&b"normal"[..], b"slave", b"pubsub"]
                .iter()
                .position(|class| name.eq_ignore_ascii_case(class))
                .or_else(|| name.eq_ignore_ascii_case(b"replica").then_some(1))
                .ok_or("Invalid client class specified in buffer limit configuration.")?;
            let hard = memory_size(group[1]).ok_or(NUMBERS)?;
            let soft = memory_size(group[2]).ok_or(NUMBERS)?;
            let soft_seconds = c_seconds(group[3]).ok_or(NUMBERS)?;
            change.0[class] = Some(OutputBufferLimit {
                hard,
                soft,
                soft_seconds,
            });
        }
        Ok(change)
    }
}

/// A number of seconds as Redis reads one here: with C's `strtoll`, into an `int`, and refused
/// if that comes out negative or anything follows the number.
fn c_seconds(text: &[u8]) -> Option<u32> {
    // A C string ends at the first zero byte.
    let text = text.split(|&byte| byte == 0).next().unwrap_or_default();
    let blank = |byte: &u8| matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r');
    let start = text.iter().take_while(|byte| blank(byte)).count();
    let (negative, digits) = match text[start..].split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, &text[start..]),
    };
    let count = digits.iter().take_while(|b| b.is_ascii_digit()).count();
    if count == 0 {
        // No number: `strtoll` says 0 and that it read nothing, which passes only if there
        // was nothing to read.
        return text.is_empty().then_some(0);
    }
    if count != digits.len() {
        return None;
    }
    let value = digits.iter().fold(0i64, |value, digit| {
        let digit = i64::from(digit - b'0');
        if negative {
            value.saturating_mul(10).saturating_sub(digit)
        } else {
            value.saturating_mul(10).saturating_add(digit)
        }
    });
    // The `int` Redis keeps it in holds its low 32 bits.
    u32::try_from(value as i32).ok()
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
    setrange_max_gap: AtomicU64,
    output_buffer_limits: RwLock<OutputBufferLimits>,
    /// Whether normal clients have a limit, to check without taking the lock.
    output_limited: AtomicBool,
}

impl Settings {
    pub fn new(config: &Config) -> Settings {
        let limits = config.client_output_buffer_limit;
        let settings = Settings {
            requirepass: RwLock::new(None),
            has_password: AtomicBool::new(false),
            timeout: AtomicU64::new(config.timeout),
            proto_max_bulk_len: AtomicU64::new(config.proto_max_bulk_len),
            setrange_max_gap: AtomicU64::new(config.setrange_max_gap),
            output_buffer_limits: RwLock::new(limits),
            output_limited: AtomicBool::new(limits.normal.is_set()),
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

    /// The most zeros one `SETRANGE` may add. 0 is no limit.
    pub fn setrange_max_gap(&self) -> u64 {
        self.setrange_max_gap.load(Ordering::Relaxed)
    }

    pub fn set_setrange_max_gap(&self, len: u64) {
        self.setrange_max_gap.store(len, Ordering::Relaxed);
    }

    /// `client-output-buffer-limit`, for every class.
    pub fn output_buffer_limits(&self) -> OutputBufferLimits {
        *self.output_buffer_limits.read()
    }

    /// The limit on the replies waiting to be sent to a client, if there is one.
    pub fn output_buffer_limit(&self) -> Option<OutputBufferLimit> {
        if !self.output_limited.load(Ordering::Relaxed) {
            return None;
        }
        let limit = self.output_buffer_limits.read().normal;
        limit.is_set().then_some(limit)
    }

    pub fn change_output_buffer_limits(&self, change: &OutputBufferLimitsChange) {
        let mut limits = self.output_buffer_limits.write();
        limits.apply(change);
        self.output_limited
            .store(limits.normal.is_set(), Ordering::Relaxed);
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
            "--setrange-max-gap",
            "1gb",
            "--client-output-buffer-limit",
            "normal 64mb 16mb 30",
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
                setrange_max_gap: 1 << 30,
                client_output_buffer_limit: OutputBufferLimits {
                    normal: OutputBufferLimit {
                        hard: 64 << 20,
                        soft: 16 << 20,
                        soft_seconds: 30,
                    },
                    ..OutputBufferLimits::default()
                },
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
            ["--setrange-max-gap", "-1"],
            ["--setrange-max-gap", "wide"],
            ["--loglevel", "chatty"],
            ["--timeout", "-1"],
            ["--client-output-buffer-limit", "normal 1mb 0"],
            ["--client-output-buffer-limit", "master 0 0 0"],
            ["--client-output-buffer-limit", "normal lots 0 0"],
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

    /// The limits a value of `client-output-buffer-limit` leaves, starting from the defaults.
    fn limits_after(value: &str) -> Result<String, &'static str> {
        let change = OutputBufferLimitsChange::parse(value.as_bytes())?;
        let mut limits = OutputBufferLimits::default();
        limits.apply(&change);
        Ok(limits.to_string())
    }

    // What a Redis 7.4 answers to each of these is in the differential tests; these are the
    // same cases without one.
    #[test]
    fn output_buffer_limits_are_read_as_redis_reads_them() {
        const DEFAULTS: &str =
            "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60";
        assert_eq!(OutputBufferLimits::default().to_string(), DEFAULTS);
        for (value, limits) in [
            // Only the classes named change, and naming none changes nothing.
            ("", DEFAULTS),
            (
                "normal 1mb 512kb 10",
                "normal 1048576 524288 10 slave 268435456 67108864 60 pubsub 33554432 8388608 60",
            ),
            (
                "pubsub 1 2 3",
                "normal 0 0 0 slave 268435456 67108864 60 pubsub 1 2 3",
            ),
            (
                "NORMAL 1k 2K 3 Replica 4 5 6 slave 7 8 9",
                "normal 1000 2000 3 slave 7 8 9 pubsub 33554432 8388608 60",
            ),
            // The numbers' quirks: a size past 64 bits is the most there is, seconds keep
            // their low 32 bits, and an empty word is 0.
            (
                "normal 99999999999999999999 0 +5",
                "normal 18446744073709551615 0 5 slave 268435456 67108864 60 pubsub 33554432 \
                 8388608 60",
            ),
            (
                "normal 1 1 4294967297",
                "normal 1 1 1 slave 268435456 67108864 60 pubsub 33554432 8388608 60",
            ),
            (
                "normal 7 7 ",
                "normal 7 7 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60",
            ),
            (
                "normal 7 7 -4294967296",
                "normal 7 7 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60",
            ),
        ] {
            assert_eq!(limits_after(value).as_deref(), Ok(limits), "{value:?}");
        }
        for (value, error) in [
            (
                "normal 0 0",
                "Wrong number of arguments in buffer limit configuration.",
            ),
            (
                "normal  0 0 0",
                "Wrong number of arguments in buffer limit configuration.",
            ),
            (
                " normal 0 0 0",
                "Wrong number of arguments in buffer limit configuration.",
            ),
            (
                "master 0 0 0",
                "Invalid client class specified in buffer limit configuration.",
            ),
            (
                "everyone 0 0 0",
                "Invalid client class specified in buffer limit configuration.",
            ),
            (
                "normal -1 0 0",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 1tb 0",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 0 -3",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 0 3s",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 0 2147483648",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 0 9223372036854775807",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            (
                "normal 0 0 +",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
            // One bad class and none of the value is taken.
            (
                "normal 1 1 1 pubsub x 0 0",
                "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
            ),
        ] {
            assert_eq!(limits_after(value), Err(error), "{value:?}");
        }
    }

    #[test]
    fn only_a_limit_on_normal_clients_limits_them() {
        let settings = Settings::new(&Config::default());
        assert_eq!(settings.output_buffer_limit(), None);
        // The other classes have limits from the start, which apply to no client vapor has.
        assert!(settings.output_buffer_limits().pubsub.is_set());

        let change = OutputBufferLimitsChange::parse(b"normal 0 100 5").unwrap();
        settings.change_output_buffer_limits(&change);
        assert_eq!(
            settings.output_buffer_limit(),
            Some(OutputBufferLimit {
                hard: 0,
                soft: 100,
                soft_seconds: 5
            })
        );
        let change = OutputBufferLimitsChange::parse(b"normal 0 0 5 pubsub 1 1 1").unwrap();
        settings.change_output_buffer_limits(&change);
        assert_eq!(settings.output_buffer_limit(), None);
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
