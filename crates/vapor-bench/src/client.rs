//! A Redis-protocol client for load generation: pipelined small commands, and values streamed
//! in and out without ever being held whole.
//!
//! Commands are encoded with `vapor_resp::encode_command` and replies read with
//! `vapor_resp::decode_value`, except a downloaded bulk string, whose bytes are counted and
//! thrown away as they arrive.

use std::io;

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use vapor_resp::{Value, decode_value, encode, encode_command};

/// How much a read asks for. Large enough that a download costs a few syscalls a megabyte.
const READ_SIZE: usize = 256 * 1024;

/// Where to connect, and how to authenticate.
#[derive(Clone, Debug)]
pub struct Target {
    /// `host:port`.
    pub addr: String,
    pub password: Option<String>,
}

impl Target {
    pub async fn connect(&self) -> io::Result<Conn> {
        Conn::connect(self).await
    }
}

/// One connection.
pub struct Conn {
    stream: TcpStream,
    read: BytesMut,
    write: BytesMut,
}

/// What a download got back.
#[derive(Debug, PartialEq)]
pub enum Download {
    /// A bulk string of this many bytes, read and thrown away.
    Bulk(u64),
    /// Anything else: a null for a missing key, or an error.
    Other(Value),
}

impl Conn {
    pub async fn connect(target: &Target) -> io::Result<Conn> {
        let stream = TcpStream::connect(&target.addr).await?;
        // Every client library sets this, and a server's latency means nothing without it.
        stream.set_nodelay(true)?;
        let mut conn = Conn {
            stream,
            read: BytesMut::with_capacity(READ_SIZE),
            write: BytesMut::with_capacity(16 * 1024),
        };
        if let Some(password) = &target.password {
            conn.command(&[b"AUTH".as_slice(), password.as_bytes()])
                .await?;
        }
        Ok(conn)
    }

    /// Adds a command to what the next [`flush`](Conn::flush) sends.
    pub fn queue<A: AsRef<[u8]>>(&mut self, args: &[A]) {
        encode_command(args, &mut self.write);
    }

    /// Sends every queued command.
    pub async fn flush(&mut self) -> io::Result<()> {
        self.stream.write_all(&self.write).await?;
        self.write.clear();
        Ok(())
    }

    /// Reads the next reply. An error reply is an `Err`: nothing here expects one.
    pub async fn reply(&mut self) -> io::Result<Value> {
        check(self.any_reply().await?)
    }

    /// Reads the next reply, errors included.
    pub async fn any_reply(&mut self) -> io::Result<Value> {
        loop {
            if let Some(value) = decode_value(&mut self.read).map_err(io::Error::other)? {
                return Ok(value);
            }
            self.fill().await?;
        }
    }

    /// Sends one command and reads its reply, which mustn't be an error.
    pub async fn command<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Value> {
        self.queue(args);
        self.flush().await?;
        self.reply().await
    }

    /// Sends a command with a value of `len` bytes after the arguments in `before` and ahead of
    /// those in `after` (`SET key <value> PX 1000` is `before = [SET, key]`, `after = [PX,
    /// 1000]`). The value is `pattern` over and over, written straight to the socket.
    pub async fn upload<A: AsRef<[u8]>, B: AsRef<[u8]>>(
        &mut self,
        before: &[A],
        len: u64,
        after: &[B],
        pattern: &[u8],
    ) -> io::Result<Value> {
        assert!(
            !pattern.is_empty() || len == 0,
            "a value needs bytes to repeat"
        );
        encode::array_header(&mut self.write, before.len() + 1 + after.len());
        for arg in before {
            encode::bulk_string(&mut self.write, arg.as_ref());
        }
        encode::bulk_header(&mut self.write, len);
        self.flush().await?;
        let mut left = len;
        while left > 0 {
            let take = pattern
                .len()
                .min(usize::try_from(left).unwrap_or(usize::MAX));
            self.stream.write_all(&pattern[..take]).await?;
            left -= take as u64;
        }
        self.write.extend_from_slice(b"\r\n");
        for arg in after {
            encode::bulk_string(&mut self.write, arg.as_ref());
        }
        self.flush().await?;
        self.reply().await
    }

    /// Sends a command whose reply may be a long bulk string (`GET key`) and reads the reply,
    /// counting a bulk string's bytes rather than keeping them.
    pub async fn download<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Download> {
        self.queue(args);
        self.flush().await?;
        self.next_download().await
    }

    /// Reads the next reply as [`download`](Conn::download) does, for a command already sent.
    pub async fn next_download(&mut self) -> io::Result<Download> {
        let len = loop {
            match bulk_start(&self.read) {
                BulkStart::Incomplete => self.fill().await?,
                BulkStart::Other => return Ok(Download::Other(self.any_reply().await?)),
                BulkStart::Bulk { header, len } => {
                    self.read.advance(header);
                    break len;
                }
            }
        };
        // The value, then the two bytes that end it.
        let mut left = len + 2;
        loop {
            let take = self
                .read
                .len()
                .min(usize::try_from(left).unwrap_or(usize::MAX));
            self.read.advance(take);
            left -= take as u64;
            if left == 0 {
                return Ok(Download::Bulk(len));
            }
            self.fill().await?;
        }
    }

    /// Reads whatever the socket has into the read buffer.
    async fn fill(&mut self) -> io::Result<()> {
        if self.read.is_empty() {
            // Reuse the whole buffer rather than let it creep along its allocation.
            self.read.clear();
        }
        self.read.reserve(READ_SIZE);
        if self.stream.read_buf(&mut self.read).await? == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the server closed the connection",
            ));
        }
        Ok(())
    }
}

/// An error reply as an `Err`, anything else as it is.
pub fn check(value: Value) -> io::Result<Value> {
    match value {
        Value::Error(message) | Value::BulkError(message) => Err(io::Error::other(format!(
            "the server replied -{}",
            String::from_utf8_lossy(&message)
        ))),
        value => Ok(value),
    }
}

/// How a reply starts, as far as a download cares.
#[derive(Debug, PartialEq)]
enum BulkStart {
    /// Not enough of it has arrived to tell.
    Incomplete,
    /// A bulk string of `len` bytes, after a header of `header` bytes.
    Bulk { header: usize, len: u64 },
    /// Something else, a null bulk string included: read it as a whole reply.
    Other,
}

fn bulk_start(buf: &[u8]) -> BulkStart {
    match buf.first() {
        None => return BulkStart::Incomplete,
        Some(b'$') => {}
        Some(_) => return BulkStart::Other,
    }
    let Some(end) = buf.windows(2).position(|pair| pair == b"\r\n") else {
        return BulkStart::Incomplete;
    };
    // `$-1` and RESP3's streamed `$?` are left to the full decoder.
    match std::str::from_utf8(&buf[1..end])
        .ok()
        .and_then(|len| len.parse::<u64>().ok())
    {
        Some(len) => BulkStart::Bulk {
            header: end + 2,
            len,
        },
        None => BulkStart::Other,
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn a_bulk_header_is_found_whole() {
        assert_eq!(bulk_start(b""), BulkStart::Incomplete);
        assert_eq!(bulk_start(b"$"), BulkStart::Incomplete);
        assert_eq!(bulk_start(b"$1048576\r"), BulkStart::Incomplete);
        assert_eq!(
            bulk_start(b"$1048576\r\nabc"),
            BulkStart::Bulk {
                header: 10,
                len: 1 << 20
            }
        );
        assert_eq!(
            bulk_start(b"$0\r\n\r\n"),
            BulkStart::Bulk { header: 4, len: 0 }
        );
        assert_eq!(bulk_start(b"$-1\r\n"), BulkStart::Other);
        assert_eq!(bulk_start(b"_\r\n"), BulkStart::Other);
        assert_eq!(bulk_start(b"-ERR no\r\n"), BulkStart::Other);
        assert_eq!(bulk_start(b"+OK\r\n"), BulkStart::Other);
    }

    #[test]
    fn error_replies_are_errors() {
        assert!(check(Value::Error("ERR nope".into())).is_err());
        assert!(check(Value::BulkError("SYNTAX nope".into())).is_err());
        assert_eq!(check(Value::Integer(1)).unwrap(), Value::Integer(1));
    }

    /// A server that answers with `replies`, written in pieces of `piece` bytes, after reading
    /// `expect` bytes of request, which it hands back.
    async fn fake_server(
        replies: Vec<u8>,
        expect: usize,
        piece: usize,
    ) -> (Target, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; expect];
            socket.read_exact(&mut request).await.unwrap();
            for part in replies.chunks(piece.max(1)) {
                socket.write_all(part).await.unwrap();
                socket.flush().await.unwrap();
            }
            // Hold the connection open until the client has read everything.
            let mut rest = Vec::new();
            let _ = socket.read_to_end(&mut rest).await;
            request
        });
        let target = Target {
            addr,
            password: None,
        };
        (target, task)
    }

    #[tokio::test]
    async fn a_pipeline_gets_its_replies_in_order() {
        let mut expected = BytesMut::new();
        encode_command(&["SET", "k", "v"], &mut expected);
        encode_command(&["GET", "k"], &mut expected);
        let replies = b"+OK\r\n$1\r\nv\r\n".to_vec();
        let (target, server) = fake_server(replies, expected.len(), 3).await;
        let mut conn = target.connect().await.unwrap();
        conn.queue(&["SET", "k", "v"]);
        conn.queue(&["GET", "k"]);
        conn.flush().await.unwrap();
        assert_eq!(
            conn.reply().await.unwrap(),
            Value::SimpleString("OK".into())
        );
        assert_eq!(conn.reply().await.unwrap(), Value::BulkString("v".into()));
        drop(conn);
        assert_eq!(server.await.unwrap(), expected.to_vec());
    }

    #[tokio::test]
    async fn an_upload_is_the_command_a_client_would_send() {
        let value: Vec<u8> = (0..10_000u32).map(|i| (i % 7) as u8).collect();
        let mut expected = BytesMut::new();
        encode_command(
            &[&b"SET"[..], b"key", &value, b"PX", b"5000"],
            &mut expected,
        );
        let (target, server) = fake_server(b"+OK\r\n".to_vec(), expected.len(), 64).await;
        let mut conn = target.connect().await.unwrap();
        let pattern: Vec<u8> = (0..7).collect();
        let reply = conn
            .upload(
                &["SET", "key"],
                value.len() as u64,
                &["PX", "5000"],
                &pattern,
            )
            .await
            .unwrap();
        assert_eq!(reply, Value::SimpleString("OK".into()));
        drop(conn);
        assert_eq!(server.await.unwrap(), expected.to_vec());
    }

    #[tokio::test]
    async fn a_download_counts_the_bytes_and_leaves_the_next_reply() {
        let len = 3 * READ_SIZE + 17;
        let mut replies = format!("${len}\r\n").into_bytes();
        replies.resize(replies.len() + len, b'x');
        replies.extend_from_slice(b"\r\n$-1\r\n-ERR boom\r\n:7\r\n");
        let mut request = BytesMut::new();
        for _ in 0..4 {
            encode_command(&["GET", "k"], &mut request);
        }
        let (target, server) = fake_server(replies, request.len(), 4096 + 3).await;
        let mut conn = target.connect().await.unwrap();
        // Send all four requests first, so the fake server has what it waits for.
        for _ in 0..3 {
            conn.queue(&["GET", "k"]);
        }
        assert_eq!(
            conn.download(&["GET", "k"]).await.unwrap(),
            Download::Bulk(len as u64)
        );
        assert_eq!(
            conn.next_download().await.unwrap(),
            Download::Other(Value::Null)
        );
        assert_eq!(
            conn.next_download().await.unwrap(),
            Download::Other(Value::Error("ERR boom".into()))
        );
        assert_eq!(conn.reply().await.unwrap(), Value::Integer(7));
        drop(conn);
        assert_eq!(server.await.unwrap(), request.to_vec());
    }

    #[tokio::test]
    async fn a_closed_connection_is_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // Half a reply, then gone.
            socket.write_all(b"+OK\r").await.unwrap();
        });
        let target = Target {
            addr,
            password: None,
        };
        let mut conn = target.connect().await.unwrap();
        let error = conn.reply().await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }
}
