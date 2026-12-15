//! A client for the tests, on `vapor-resp`'s client side. It keeps each reply's bytes beside
//! what they decode to, because the bytes are what has to match Redis.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vapor_resp::{Value, decode_value, encode_command};

/// How long a reply may take before the test fails rather than hangs.
const PATIENCE: Duration = Duration::from_secs(10);

pub struct Client {
    stream: TcpStream,
    buf: BytesMut,
    /// Which server this talks to, for messages.
    server: &'static str,
    /// The start of what was last sent, for messages.
    last_sent: Vec<u8>,
}

/// One reply: its bytes on the wire, and what they decode to.
#[derive(Clone)]
pub struct Reply {
    pub raw: Vec<u8>,
    pub value: Value,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Client {
        let stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|error| panic!("couldn't connect to {addr}: {error}"));
        // Each write goes out as it's made, so a test that splits a command across writes
        // really does.
        stream.set_nodelay(true).unwrap();
        Client {
            stream,
            buf: BytesMut::new(),
            server: "vapor",
            last_sent: Vec::new(),
        }
    }

    /// Says which server this is a connection to, when it isn't vapor.
    pub fn named(mut self, server: &'static str) -> Client {
        self.server = server;
        self
    }

    /// Sends a command and reads its reply.
    pub async fn cmd(&mut self, command: impl Command) -> Reply {
        self.send(command).await;
        self.reply().await
    }

    /// Sends a command without reading anything.
    pub async fn send(&mut self, command: impl Command) {
        let mut out = BytesMut::new();
        encode_command(&command.into_args(), &mut out);
        self.send_raw(&out).await;
    }

    /// Sends bytes as they are.
    pub async fn send_raw(&mut self, bytes: impl AsRef<[u8]>) {
        let bytes = bytes.as_ref();
        self.last_sent = bytes[..bytes.len().min(200)].to_vec();
        // A server that has closed the connection already has said what it had to say.
        let _ = self.stream.write_all(bytes).await;
    }

    /// Reads one reply. Panics if the connection closes or stays quiet instead.
    pub async fn reply(&mut self) -> Reply {
        match self.try_reply().await {
            Some(reply) => reply,
            None => panic!(
                "{} closed the connection instead of replying to {}",
                self.server,
                escape(&self.last_sent)
            ),
        }
    }

    /// Reads `count` replies.
    pub async fn replies(&mut self, count: usize) -> Vec<Reply> {
        let mut replies = Vec::with_capacity(count);
        for _ in 0..count {
            replies.push(self.reply().await);
        }
        replies
    }

    /// Reads one reply, or `None` if the server closed the connection cleanly before one.
    pub async fn try_reply(&mut self) -> Option<Reply> {
        loop {
            let before = self.buf.clone();
            match decode_value(&mut self.buf) {
                Ok(Some(value)) => {
                    let raw = before[..before.len() - self.buf.len()].to_vec();
                    return Some(Reply { raw, value });
                }
                Ok(None) => {}
                Err(error) => panic!(
                    "{} sent something that isn't a reply ({error}): {}",
                    self.server,
                    escape(&self.buf)
                ),
            }
            if !self.read_more().await {
                assert!(
                    self.buf.is_empty(),
                    "{} closed the connection part-way through a reply: {}",
                    self.server,
                    escape(&self.buf)
                );
                return None;
            }
        }
    }

    /// Reads one reply, or `None` if the connection ended instead, however it ended. For a
    /// connection the server may have refused.
    pub async fn rest_or_reply(&mut self) -> Option<Reply> {
        loop {
            let before = self.buf.clone();
            if let Ok(Some(value)) = decode_value(&mut self.buf) {
                let raw = before[..before.len() - self.buf.len()].to_vec();
                return Some(Reply { raw, value });
            }
            if !self.read_more().await {
                return None;
            }
        }
    }

    /// Reads until the server closes the connection, and returns every byte it sent first.
    pub async fn rest(&mut self) -> Vec<u8> {
        while self.read_more().await {}
        self.buf.split().to_vec()
    }

    /// Asserts that the server closes the connection without sending anything more.
    pub async fn expect_closed(&mut self) {
        let rest = self.rest().await;
        assert!(
            rest.is_empty(),
            "{} sent this before closing: {}",
            self.server,
            escape(&rest)
        );
    }

    /// Whether more bytes arrived. `false` is the end of the connection, however it ended: a
    /// server that closes a connection it still had unread input on resets it.
    async fn read_more(&mut self) -> bool {
        match tokio::time::timeout(PATIENCE, self.stream.read_buf(&mut self.buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => false,
            Ok(Ok(_)) => true,
            Err(_) => panic!(
                "nothing from {} for {PATIENCE:?} after sending {}. Read so far: {}",
                self.server,
                escape(&self.last_sent),
                escape(&self.buf)
            ),
        }
    }

    /// The socket, for tests that read and write it their own way.
    pub fn stream(&mut self) -> &mut TcpStream {
        &mut self.stream
    }
}

impl Reply {
    /// The reply's text: a string of any kind, or an error's message.
    pub fn text(&self) -> String {
        match &self.value {
            Value::SimpleString(text)
            | Value::Error(text)
            | Value::BulkString(text)
            | Value::BulkError(text)
            | Value::BigNumber(text)
            | Value::VerbatimString { text, .. } => String::from_utf8_lossy(text).into_owned(),
            other => panic!("not a string: {other:?}"),
        }
    }

    pub fn int(&self) -> i64 {
        match self.value {
            Value::Integer(n) => n,
            ref other => panic!("not an integer: {other:?}"),
        }
    }

    pub fn is_error(&self) -> bool {
        matches!(self.value, Value::Error(_) | Value::BulkError(_))
    }
}

/// Replies are equal when their bytes are.
impl PartialEq for Reply {
    fn eq(&self, other: &Reply) -> bool {
        self.raw == other.raw
    }
}

impl PartialEq<&str> for Reply {
    fn eq(&self, other: &&str) -> bool {
        self.raw == other.as_bytes()
    }
}

impl PartialEq<Vec<u8>> for Reply {
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.raw == *other
    }
}

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&escape(&self.raw))
    }
}

/// Bytes as a string literal, cut short if they're long, for messages.
pub fn escape(bytes: &[u8]) -> String {
    const SHOWN: usize = 2000;
    let mut text = format!("\"{}\"", bytes[..bytes.len().min(SHOWN)].escape_ascii());
    if bytes.len() > SHOWN {
        text.push_str(&format!("... ({} bytes)", bytes.len()));
    }
    text
}

/// What can be sent as a command: a string, split into words as `redis-cli` splits its input,
/// or a list of arguments, sent as they are.
pub trait Command {
    fn into_args(self) -> Vec<Vec<u8>>;
}

impl Command for &str {
    fn into_args(self) -> Vec<Vec<u8>> {
        words(self)
    }
}

impl Command for String {
    fn into_args(self) -> Vec<Vec<u8>> {
        words(&self)
    }
}

impl Command for &String {
    fn into_args(self) -> Vec<Vec<u8>> {
        words(self)
    }
}

impl<A: AsRef<[u8]>, const N: usize> Command for [A; N] {
    fn into_args(self) -> Vec<Vec<u8>> {
        self.iter().map(|arg| arg.as_ref().to_vec()).collect()
    }
}

impl<A: AsRef<[u8]>> Command for &[A] {
    fn into_args(self) -> Vec<Vec<u8>> {
        self.iter().map(|arg| arg.as_ref().to_vec()).collect()
    }
}

impl<A: AsRef<[u8]>> Command for Vec<A> {
    fn into_args(self) -> Vec<Vec<u8>> {
        self.iter().map(|arg| arg.as_ref().to_vec()).collect()
    }
}

impl<A: AsRef<[u8]>> Command for &Vec<A> {
    fn into_args(self) -> Vec<Vec<u8>> {
        self.iter().map(|arg| arg.as_ref().to_vec()).collect()
    }
}

/// Splits a command line into words. Words are separated by spaces. One in double quotes can
/// hold spaces, and the escapes `\"`, `\\`, `\r`, `\n`, `\t`, `\0` and `\xHH`; `""` is an
/// empty word.
pub fn words(line: &str) -> Vec<Vec<u8>> {
    let mut words = Vec::new();
    let mut bytes = line.bytes().peekable();
    loop {
        while bytes.next_if(|byte| byte.is_ascii_whitespace()).is_some() {}
        let Some(&first) = bytes.peek() else {
            return words;
        };
        let mut word = Vec::new();
        if first == b'"' {
            bytes.next();
            loop {
                match bytes.next().expect("a quoted word that never ends") {
                    b'"' => break,
                    b'\\' => word.push(match bytes.next().expect("an escape that never ends") {
                        b'r' => b'\r',
                        b'n' => b'\n',
                        b't' => b'\t',
                        b'0' => 0,
                        b'x' => {
                            let digits = [bytes.next().unwrap(), bytes.next().unwrap()];
                            let digits = std::str::from_utf8(&digits).unwrap();
                            u8::from_str_radix(digits, 16).expect("two hex digits after \\x")
                        }
                        other => other,
                    }),
                    byte => word.push(byte),
                }
            }
        } else {
            while let Some(byte) = bytes.next_if(|byte| !byte.is_ascii_whitespace()) {
                word.push(byte);
            }
        }
        words.push(word);
    }
}

#[test]
fn a_command_line_is_split_into_words() {
    let split = |line| -> Vec<String> {
        words(line)
            .iter()
            .map(|word| word.escape_ascii().to_string())
            .collect()
    };
    assert_eq!(split("PING"), ["PING"]);
    assert_eq!(split("  SET  key   value "), ["SET", "key", "value"]);
    assert_eq!(split(r#"SET key "a b""#), ["SET", "key", "a b"]);
    assert_eq!(split(r#"ECHO """#), ["ECHO", ""]);
    assert_eq!(
        split(r#"ECHO "a\r\n\t\0\x00\xff\"\\""#),
        ["ECHO", r#"a\r\n\t\x00\x00\xff\"\\"#]
    );
    assert!(split("").is_empty());
    assert_eq!(["A", "b c"].into_args(), [b"A".to_vec(), b"b c".to_vec()]);
}
