//! Replies that wait to be sent. A client may write a whole pipeline before it reads the first
//! reply, and while it's writing it reads nothing, so the server has to go on reading from it
//! with its replies unsent. These are the tests of that: what arrives and in what order, what
//! the server holds meanwhile, and what `client-output-buffer-limit` does about a client that
//! never reads.
//!
//! How much two sockets hold between them is the system's business: a few megabytes each way
//! at the most, where nobody has raised the limits. Every pipeline here is several times that
//! in each direction, so it can't be written whole unless the server reads it with its replies
//! unread, and can't be answered whole unless the server keeps them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::timeout;
use vapor_server::config::{OutputBufferLimit, OutputBufferLimits};

use crate::connection::{pipeline as every_kind_of_request, without_id};
use crate::support::client::escape;
use crate::support::normalize::{client_fields, info_field};
use crate::support::{Client, Config, TestServer, Tuning, differential, eventually, pattern, tiny};

/// How long anything here may take before the test fails rather than hangs. A server that
/// stops reading from a client that isn't reading shows as this running out.
const PATIENCE: Duration = Duration::from_secs(60);

/// A connection with a send buffer of a fixed, modest size, so that a pipeline the server isn't
/// reading has little room to wait in.
///
/// The receive buffer is left to the system, which gives it little enough while the client
/// isn't reading. Fixing its size as well stops Linux growing it, and then a server that sends
/// a few bytes at a time, as one with the tiny sizes does, uses the buffer up in the overhead
/// of small segments while there's still room in the window the client offered. On Linux 7.0
/// the client's kernel then drops what the server sends as beyond its window (it counts them
/// as `BeyondWindow`), the word that the server's own window is open along with it, and never
/// sends the rest of the pipeline: 440 KB unsent, to a server that had read all it was sent
/// and was waiting for more. That's between the two kernels, whatever the server is: a
/// program that only reads what it's sent and writes five bytes at a time is left the same.
async fn connect(addr: SocketAddr) -> TcpStream {
    connect_with(addr, None).await
}

/// A connection like [`connect`]'s whose receive buffer is `receive` bytes and stays that
/// long, so that the server can send only as fast as the client reads. Left to the system,
/// the buffer grows as soon as the client starts to read, and takes megabytes at once. Only
/// for a server with the sizes it really runs with: see [`connect`].
async fn connect_reading_through(addr: SocketAddr, receive: u32) -> TcpStream {
    connect_with(addr, Some(receive)).await
}

async fn connect_with(addr: SocketAddr, receive: Option<u32>) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    if let Some(receive) = receive {
        socket.set_recv_buffer_size(receive).unwrap();
    }
    socket.set_send_buffer_size(256 * 1024).unwrap();
    let stream = socket.connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}

/// A pipeline, and the replies it should get.
#[derive(Default)]
struct Pipeline {
    input: Vec<u8>,
    expected: Vec<u8>,
    replies: usize,
}

impl Pipeline {
    /// Adds a command and the reply to it.
    fn add(&mut self, args: &[&[u8]], reply: impl AsRef<[u8]>) {
        self.input
            .extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            self.input
                .extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            self.input.extend_from_slice(arg);
            self.input.extend_from_slice(b"\r\n");
        }
        self.expected.extend_from_slice(reply.as_ref());
        self.replies += 1;
    }

    /// `count` small commands of several kinds. Every reply says which command it answers, so
    /// one that's lost, repeated or out of place shows.
    fn small(count: usize) -> Pipeline {
        let mut pipeline = Pipeline::default();
        pipeline.add_small(0, count);
        pipeline
    }

    fn add_small(&mut self, from: usize, count: usize) {
        let filler = "x".repeat(120);
        for i in from..from + count {
            match i % 5 {
                0 => {
                    let (key, value) = (format!("key{}", i % 1000), format!("value{i}"));
                    self.add(&[b"SET", key.as_bytes(), value.as_bytes()], "+OK\r\n");
                }
                1 => {
                    let (key, value) =
                        (format!("key{}", (i - 1) % 1000), format!("value{}", i - 1));
                    self.add(&[b"GET", key.as_bytes()], bulk(value.as_bytes()));
                }
                2 => {
                    let word = format!("{i}{filler}");
                    self.add(&[b"ECHO", word.as_bytes()], bulk(word.as_bytes()));
                }
                3 => {
                    let counter = format!("counter{from}");
                    let reply = format!(":{}\r\n", (i - from) / 5 + 1);
                    self.add(&[b"INCR", counter.as_bytes()], reply);
                }
                _ => {
                    let name = format!("NOSUCH{i}");
                    let reply =
                        format!("-ERR unknown command '{name}', with args beginning with: \r\n");
                    self.add(&[name.as_bytes()], reply);
                }
            }
        }
    }

    /// `rounds` rounds of everything that moves a long value, in each direction, among small
    /// commands and `small` more of those a round. The values are about `size` bytes, and each
    /// round has its own, so a reply that's another round's shows. Every key is gone by the
    /// end of its round.
    ///
    /// `refusals` adds a long argument where no value goes, which vapor reads and throws away
    /// and Redis takes as a key.
    fn mixed(rounds: usize, size: usize, small: usize, refusals: bool) -> Pipeline {
        let mut pipeline = Pipeline::default();
        let source = pattern(size + rounds + 64);
        for i in 0..rounds {
            let first = &source[i..i + size];
            let second = &source[i + 7..i + size + 12];
            let echoed = &source[i + 31..i + size + 28];
            let (key, plain) = (format!("big{i}"), format!("plain{i}"));
            let (key, plain) = (key.as_bytes(), plain.as_bytes());
            let word = format!("word{i}");

            // An upload with replies unread ahead of it, and a download of it behind them.
            pipeline.add(&[b"SET", plain, word.as_bytes()], "+OK\r\n");
            pipeline.add(&[b"SET", key, first], "+OK\r\n");
            pipeline.add(&[b"GET", key], bulk(first));
            // A value that's only ever an argument, which its reply alone holds.
            pipeline.add(&[b"ECHO", echoed], bulk(echoed));
            // A transaction: an upload that's queued, and one reply with a long value in it.
            pipeline.add(&[b"MULTI"], "+OK\r\n");
            pipeline.add(&[b"SET", key, second], "+QUEUED\r\n");
            pipeline.add(&[b"GET", key], "+QUEUED\r\n");
            pipeline.add(&[b"STRLEN", key], "+QUEUED\r\n");
            let results = [
                b"*3\r\n+OK\r\n".to_vec(),
                bulk(second),
                format!(":{}\r\n", second.len()).into_bytes(),
            ];
            pipeline.add(&[b"EXEC"], results.concat());
            // Part of a value.
            let end = (second.len() - 6).to_string();
            pipeline.add(
                &[b"GETRANGE", key, b"5", end.as_bytes()],
                bulk(&second[5..second.len() - 5]),
            );
            pipeline.add(&[b"GET", plain], bulk(word.as_bytes()));
            // The key goes while replies that read its value are still waiting.
            pipeline.add(&[b"DEL", key], ":1\r\n");
            pipeline.add(&[b"GET", key], "$-1\r\n");
            if refusals {
                pipeline.add(
                    &[b"GET", first],
                    "-ERR Protocol error: argument too large\r\n",
                );
            }
            pipeline.add(&[b"DEL", plain], ":1\r\n");
            pipeline.add_small(i * small, small);
        }
        // The counters and keys the small commands left.
        pipeline.add(&[b"FLUSHALL"], "+OK\r\n");
        pipeline
    }
}

/// The [`tiny`] sizes, for a pipeline of megabytes. A connection with those gives way every
/// 200 bytes, which is most of what it does when there are millions of them; here it does
/// every few thousand, which is still thousands of times in a pipeline.
fn tiny_for_megabytes() -> Config {
    Config {
        tuning: Tuning {
            yield_after_bytes: 8 * 1024,
            yield_after_commands: 100,
            ..tiny()
        },
        ..Config::default()
    }
}

fn bulk(value: &[u8]) -> Vec<u8> {
    [format!("${}\r\n", value.len()).as_bytes(), value, b"\r\n"].concat()
}

/// Writes all of `input`, and only then starts to read. Returns the next `len` bytes the
/// server sends.
async fn write_then_read(stream: &mut TcpStream, input: &[u8], len: usize) -> Vec<u8> {
    write_whole(stream, input).await;
    read_exactly(stream, len).await
}

async fn write_whole(stream: &mut TcpStream, input: &[u8]) {
    timeout(PATIENCE, stream.write_all(input))
        .await
        .expect("the server stopped reading a pipeline whose replies nobody was reading")
        .expect("the server closed the connection in the middle of a pipeline");
}

async fn read_exactly(stream: &mut TcpStream, len: usize) -> Vec<u8> {
    let mut replies = vec![0; len];
    timeout(PATIENCE, stream.read_exact(&mut replies))
        .await
        .expect("the replies stopped coming")
        .expect("the connection ended before every reply had come");
    replies
}

/// Fails unless `replies` are `expected`, and says where they part.
#[track_caller]
fn assert_same(replies: &[u8], expected: &[u8]) {
    if replies == expected {
        return;
    }
    let at = (replies.iter().zip(expected))
        .position(|(got, expected)| got != expected)
        .unwrap_or(replies.len().min(expected.len()));
    let from = at.saturating_sub(60);
    panic!(
        "the replies differ at byte {at}, {} bytes against {} expected:\n  got:      {}\n  \
         expected: {}",
        replies.len(),
        expected.len(),
        escape(&replies[from..replies.len().min(at + 200)]),
        escape(&expected[from..expected.len().min(at + 200)])
    );
}

/// What `CLIENT LIST` says of connection `id`, by field, or `None` once it's gone.
async fn client_line(watcher: &mut Client, id: i64) -> Option<BTreeMap<String, String>> {
    let line = watcher.cmd(format!("CLIENT LIST ID {id}")).await.text();
    (!line.is_empty()).then(|| client_fields(&line).into_iter().collect())
}

/// A number among a `CLIENT LIST` line's fields.
fn number(line: &BTreeMap<String, String>, field: &str) -> u64 {
    line[field].parse().unwrap()
}

/// Waits until `CLIENT LIST` says of connection `id` what `condition` wants to hear, and
/// returns the line. `None` is the connection having gone.
async fn client_line_when(
    watcher: &mut Client,
    id: i64,
    what: &str,
    condition: impl Fn(Option<&BTreeMap<String, String>>) -> bool,
) -> Option<BTreeMap<String, String>> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let line = client_line(watcher, id).await;
        if condition(line.as_ref()) {
            return line;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting until {what}: {line:?}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The id of a connection the test reads and writes itself.
async fn id_of(stream: &mut TcpStream) -> i64 {
    stream
        .write_all(b"*2\r\n$6\r\nCLIENT\r\n$2\r\nID\r\n")
        .await
        .unwrap();
    let mut reply = Vec::new();
    while !reply.ends_with(b"\r\n") {
        reply.push(stream.read_u8().await.unwrap());
    }
    let text = std::str::from_utf8(&reply).unwrap();
    text[1..].trim_end().parse().unwrap()
}

/// A config that limits what waits for a client, as `client-output-buffer-limit normal` does.
fn limited(hard: u64, soft: u64, soft_seconds: u32) -> Config {
    Config {
        client_output_buffer_limit: OutputBufferLimits {
            normal: OutputBufferLimit {
                hard,
                soft,
                soft_seconds,
            },
            ..OutputBufferLimits::default()
        },
        ..Config::default()
    }
}

/// How many connections `INFO` says were closed for passing the limit.
async fn closed_at_the_limit(client: &mut Client) -> String {
    let info = client.cmd("INFO stats").await.text();
    info_field(&info, "client_output_buffer_limit_disconnections").unwrap()
}

/// `count` commands that each ask for a kilobyte back, and the replies to them.
fn kilobytes(count: usize) -> Pipeline {
    let mut pipeline = Pipeline::default();
    let filler = "k".repeat(990);
    for i in 0..count {
        let word = format!("{i:010}{filler}");
        pipeline.add(&[b"ECHO", word.as_bytes()], bulk(word.as_bytes()));
    }
    pipeline
}

#[tokio::test]
async fn a_pipeline_written_whole_before_any_reply_is_read() {
    let server = TestServer::default().await;
    // 16 MB of commands and 14 MB of replies.
    let pipeline = Pipeline::small(300_000);
    let mut stream = connect(server.addr).await;
    let replies = write_then_read(&mut stream, &pipeline.input, pipeline.expected.len()).await;
    assert_same(&replies, &pipeline.expected);

    // And the connection is as good as new: nothing more comes unasked, nothing is left
    // waiting, and the next command is answered.
    let mut watcher = server.connect().await;
    let id = id_of(&mut stream).await;
    let line = client_line(&mut watcher, id).await.unwrap();
    assert_eq!(
        (
            &*line["obl"],
            &*line["oll"],
            &*line["omem"],
            &*line["events"]
        ),
        ("0", "0", "0", "r")
    );
    assert_eq!(
        write_then_read(&mut stream, b"PING\r\n", 7).await,
        b"+PONG\r\n"
    );
}

#[tokio::test]
async fn long_replies_wait_their_turn_behind_replies_nobody_has_read() {
    let server = TestServer::default().await;
    // A few chunks and a bit.
    let value = pattern(2 * 1024 * 1024 + 17);
    let mut setup = server.connect().await;
    let reply = setup.cmd([b"SET".as_slice(), b"big", &value]).await;
    assert_eq!(reply, "+OK\r\n");
    let held = server.memory.used();

    // 12 MB of commands, and 100 MB of replies: the value whole, a part of it, and an
    // argument long enough to be sent back from where it is.
    let part = &value[500_000..1_500_000];
    let argument = pattern(400_000);
    let mut pipeline = Pipeline::default();
    for i in 0..30 {
        let word = format!("round {i}");
        pipeline.add(&[b"GET", b"big"], bulk(&value));
        pipeline.add(&[b"ECHO", word.as_bytes()], bulk(word.as_bytes()));
        pipeline.add(&[b"GETRANGE", b"big", b"500000", b"1499999"], bulk(part));
        pipeline.add(&[b"ECHO", &argument], bulk(&argument));
        pipeline.add(&[b"STRLEN", b"big"], format!(":{}\r\n", value.len()));
    }
    let mut stream = connect(server.addr).await;
    write_whole(&mut stream, &pipeline.input).await;
    // Sixty replies read the value, and none of them is a copy of it: the store holds what
    // it held.
    assert_eq!(server.memory.used(), held);
    let replies = read_exactly(&mut stream, pipeline.expected.len()).await;
    assert_same(&replies, &pipeline.expected);
    assert_eq!(server.memory.used(), held);
}

#[tokio::test]
async fn long_values_both_ways_in_a_pipeline_written_whole_before_any_reply_is_read() {
    // With sizes that make a few hundred bytes a long value, in many rounds, and with the
    // sizes vapor runs with. Either way it's well over 10 MB in each direction.
    for (config, pipeline) in [
        (tiny_for_megabytes(), Pipeline::mixed(8000, 320, 2, true)),
        (
            Config::default(),
            Pipeline::mixed(8, 1024 * 1024 + 300_000, 2000, true),
        ),
    ] {
        let server = TestServer::start(config).await;
        let mut stream = connect(server.addr).await;
        let replies = write_then_read(&mut stream, &pipeline.input, pipeline.expected.len()).await;
        assert_same(&replies, &pipeline.expected);
        // Every key was deleted with replies that read its value still waiting. Those have
        // gone out now, and nothing is left counted.
        eventually("the values are freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn pipelines_written_whole_get_redis_s_replies() {
    // Redis has no long values and no queue of readers: whatever those do in vapor, the
    // replies have to be the ones Redis gives, to the byte and in its order.
    for (config, pipeline) in [
        (Config::default(), Pipeline::small(150_000)),
        (tiny_for_megabytes(), Pipeline::mixed(3000, 320, 2, false)),
    ] {
        let mut d = differential!(config);
        let replies = d.same_raw(&pipeline.input, pipeline.replies).await;
        let raw: Vec<u8> = replies.into_iter().flat_map(|reply| reply.raw).collect();
        assert_same(&raw, &pipeline.expected);
    }
}

#[tokio::test]
async fn quit_and_protocol_errors_behind_unread_replies() {
    let server = TestServer::default().await;
    for (ending, last_word) in [
        (&b"*1\r\n$4\r\nQUIT\r\n"[..], &b"+OK\r\n"[..]),
        (
            b"*1\r\n$abc\r\n",
            b"-ERR Protocol error: invalid bulk length\r\n",
        ),
    ] {
        // 12 MB of replies nobody has read when the command that ends the connection arrives.
        // The server still sends them all, and its last word, before it closes.
        //
        // What follows the ending is never run, however much of it there is: the client is
        // still writing it, so the server has to take it off the client's hands, or the
        // client would never get to reading.
        //
        // With a few replies before the ending the server has sent its last word, as far as
        // it can tell, while the client still has megabytes to write. It goes on taking them
        // then too: to close with any of them unread would reset the connection, and the
        // replies would be lost on their way.
        for (before, after) in [(12_000, 0), (12_000, 12_000), (20, 12_000)] {
            let before = kilobytes(before);
            let input = [&before.input[..], ending, &kilobytes(after).input].concat();
            let mut stream = connect(server.addr).await;
            write_whole(&mut stream, &input).await;
            let mut replies = Vec::new();
            timeout(PATIENCE, stream.read_to_end(&mut replies))
                .await
                .expect("the server never closed the connection")
                .expect("the connection was reset before its replies were read");
            assert_same(&replies, &[&before.expected[..], last_word].concat());
        }
    }
}

#[tokio::test]
async fn quit_behind_unread_replies_closes_as_redis_closes() {
    let mut d = differential!();
    let before = kilobytes(12_000);
    let input = [&before.input[..], b"*1\r\n$4\r\nQUIT\r\n"].concat();
    let replies = d.same_until_closed(&input).await;
    assert_same(&replies, &[&before.expected[..], b"+OK\r\n"].concat());
}

/// Sends `input` and reads its replies with the two interleaved by `seed`'s dice: stretches
/// of writing with nothing read, stretches of reading with nothing written, and a few bytes of
/// each in turn, from one byte at a time to megabytes. Returns the first `len` bytes sent
/// back.
async fn interleaved(addr: SocketAddr, input: &[u8], len: usize, seed: u64) -> Vec<u8> {
    const SIZES: [usize; 7] = [1, 7, 100, 3000, 70_000, 1_000_000, 5_000_000];
    let mut dice = fastrand::Rng::with_seed(seed);
    let mut stream = connect(addr).await;
    let mut replies = vec![0; len];
    let mut received = 0;
    let mut rest = input;
    while received < len {
        let most = SIZES[dice.usize(0..SIZES.len())];
        if !rest.is_empty() && dice.bool() {
            let (piece, after) = rest.split_at(dice.usize(1..=most.min(rest.len())));
            write_whole(&mut stream, piece).await;
            rest = after;
        } else {
            let room = &mut replies[received..len.min(received + dice.usize(1..=most))];
            if rest.is_empty() {
                // With everything written there's nothing to do but wait for replies.
                let read = timeout(PATIENCE, stream.read(room)).await;
                let count = read.expect("the replies stopped coming").unwrap();
                assert!(count > 0, "the connection ended after {received} bytes");
                received += count;
            } else if let Ok(count) = stream.try_read(room) {
                // Only what has come by now. Waiting for a reply could be waiting for one to
                // a command that hasn't been written yet.
                assert!(count > 0, "the connection ended after {received} bytes");
                received += count;
            }
        }
        // The server's turn, which here is on the test's own thread.
        if dice.u8(0..4) == 0 {
            tokio::task::yield_now().await;
        }
    }
    replies
}

#[tokio::test]
async fn replies_are_the_same_however_reading_and_writing_are_interleaved() {
    for (config, pipeline) in [
        (tiny_for_megabytes(), Pipeline::mixed(6000, 320, 2, true)),
        (
            Config::default(),
            Pipeline::mixed(6, 1024 * 1024 + 300_000, 2000, true),
        ),
    ] {
        let server = TestServer::start(config).await;
        for seed in 0..3 {
            let replies =
                interleaved(server.addr, &pipeline.input, pipeline.expected.len(), seed).await;
            assert_same(&replies, &pipeline.expected);
        }
        eventually("the values are freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn a_pipeline_split_anywhere_behind_replies_nobody_has_read() {
    // The pipeline of every kind of request, cut where the dice say, arriving while the
    // server can't send: 12 MB of replies are ahead of its own, unread. However the pieces
    // fall, the replies are the ones it gets when it arrives whole with nothing in the way.
    //
    // With the sizes vapor runs with, and with ones that make the pipeline's long arguments
    // long values, which are then read into the store and thrown away with replies waiting.
    // The chunks stay big enough for the megabytes ahead to move quickly.
    let small_but_for_chunks = Config {
        tuning: Tuning {
            chunk_size: 64 * 1024,
            ..tiny()
        },
        ..Config::default()
    };
    for config in [Config::default(), small_but_for_chunks] {
        let server = TestServer::start(config).await;
        let input = every_kind_of_request().concat();
        let mut whole = server.connect().await;
        whole.send_raw(&input).await;
        let whole = without_id(&whole.rest().await);

        let mut ahead = Pipeline::default();
        let value = pattern(6 * 1024 * 1024);
        ahead.add(&[b"ECHO", &value], bulk(&value));
        ahead.add(&[b"ECHO", &value], bulk(&value));

        let mut dice = fastrand::Rng::with_seed(11);
        for _ in 0..25 {
            let mut pieces = Vec::new();
            let mut rest = &input[..];
            let most = [2, 40, input.len()][dice.usize(0..3)];
            while !rest.is_empty() {
                let (piece, after) = rest.split_at(dice.usize(1..=rest.len().min(most)));
                pieces.push(piece);
                rest = after;
            }
            let lengths: Vec<usize> = pieces.iter().map(|piece| piece.len()).collect();

            let mut stream = connect(server.addr).await;
            write_whole(&mut stream, &ahead.input).await;
            for piece in pieces {
                write_whole(&mut stream, piece).await;
                // Lets the server's task read what has arrived before more does.
                for _ in 0..4 {
                    tokio::task::yield_now().await;
                }
            }
            // The pipeline ends with QUIT, so the server closes when it has sent everything.
            let mut replies = Vec::new();
            timeout(PATIENCE, stream.read_to_end(&mut replies))
                .await
                .expect("the server never closed the connection")
                .expect("the connection was reset before its replies were read");
            let (first, last) = replies.split_at(ahead.expected.len().min(replies.len()));
            assert_same(first, &ahead.expected);
            assert!(
                without_id(last) == whole,
                "pieces of {lengths:?}:\n  got:      {}\n  expected: {}",
                escape(last),
                escape(&whole)
            );
        }
        eventually("the values are freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn a_client_that_never_reads_is_closed_at_the_hard_limit() {
    const LIMIT: u64 = 4 * 1024 * 1024;
    let server = TestServer::start(limited(LIMIT, 0, 0)).await;
    let mut watcher = server.connect().await;
    let mut hoarder = connect(server.addr).await;
    let id = id_of(&mut hoarder).await;

    // It asks for a kilobyte at a time and reads none of it, for as long as the server lets
    // it: a megabyte of commands a write, and a quarter of a gigabyte if nothing stops it.
    let batch = kilobytes(1000).input;
    let hoarding = async {
        let mut sent = 0;
        for _ in 0..256 {
            let write = timeout(PATIENCE, hoarder.write_all(&batch)).await;
            match write.expect("the server stopped reading, and didn't close the connection") {
                Ok(()) => sent += batch.len(),
                Err(_) => return sent,
            }
        }
        panic!("the server took {sent} bytes of commands and kept every reply");
    };
    // Meanwhile everyone else is answered as promptly as ever.
    let watching = async {
        let mut slowest = Duration::ZERO;
        while client_line(&mut watcher, id).await.is_some() {
            let start = Instant::now();
            assert_eq!(watcher.cmd("PING").await, "+PONG\r\n");
            slowest = slowest.max(start.elapsed());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        slowest
    };
    let (sent, slowest) = tokio::join!(hoarding, watching);

    // What the server took before it closed the connection is the limit and what the sockets
    // hold, not everything it was sent.
    assert!(
        sent < 40 * 1024 * 1024,
        "{sent} bytes of commands were taken"
    );
    assert!(slowest < Duration::from_secs(2), "a PING took {slowest:?}");
    assert_eq!(closed_at_the_limit(&mut watcher).await, "1");
    let info = watcher.cmd("INFO clients").await.text();
    assert_eq!(info_field(&info, "connected_clients").unwrap(), "1");
    // It was closed without a word, with replies unsent: what it can still read ends early.
    let mut received = Vec::new();
    let _ = timeout(PATIENCE, hoarder.read_to_end(&mut received))
        .await
        .expect("the connection wasn't closed");
    assert!(
        received.len() as u64 + LIMIT / 2 < sent as u64,
        "{} bytes of replies to {sent} bytes of commands",
        received.len()
    );
    // And the next client is as welcome as the first.
    let mut next = server.connect().await;
    assert_eq!(next.cmd("PING").await, "+PONG\r\n");
}

#[tokio::test]
async fn a_client_is_closed_at_the_hard_limit_as_redis_closes_one() {
    let mut d = differential!();
    d.same([
        "CONFIG",
        "SET",
        "client-output-buffer-limit",
        "normal 2mb 0 0",
    ])
    .await;
    let mut watchers = d.pair().await;
    let mut hoarders = d.pair().await;
    let batch = kilobytes(1000).input;
    for (watcher, hoarder) in [
        (&mut watchers.vapor, &mut hoarders.vapor),
        (&mut watchers.redis, &mut hoarders.redis),
    ] {
        let id = hoarder.cmd("CLIENT ID").await.int();
        // A quarter of a gigabyte of replies asked for and none read, unless the server ends
        // it. Whether a write fails when it does depends on what stands between the test and
        // the server: the oracle is reached through a proxy that may stop taking bytes and
        // say nothing. So it's the server's own list that says when the client has gone.
        let hoarding = async {
            for _ in 0..256 {
                if hoarder.stream().write_all(&batch).await.is_err() {
                    break;
                }
            }
            std::future::pending::<()>().await
        };
        let closed = client_line_when(watcher, id, "the server closes the connection", |line| {
            line.is_none()
        });
        tokio::select! {
            () = hoarding => unreachable!(),
            line = closed => assert!(line.is_none()),
        }
    }
    // Both say so in the same place, and neither holds it against anyone else.
    let count = |reply: &crate::support::Reply| {
        info_field(&reply.text(), "client_output_buffer_limit_disconnections")
    };
    let (vapor, _) = d.same_by("INFO stats", count).await;
    assert_eq!(count(&vapor).unwrap(), "1");
    assert_eq!(d.same("PING").await, "+PONG\r\n");
}

#[tokio::test]
async fn closing_a_client_at_the_limit_frees_the_values_its_replies_held() {
    // No limit to begin with.
    let server = TestServer::default().await;
    let mut watcher = server.connect().await;
    let value = pattern(4 * 1024 * 1024);
    let reply = watcher.cmd([b"SET".as_slice(), b"big", &value]).await;
    assert_eq!(reply, "+OK\r\n");
    let held = server.memory.used();

    // Eight replies of the value, none of them read.
    let mut hoarder = connect(server.addr).await;
    let id = id_of(&mut hoarder).await;
    write_whole(&mut hoarder, &b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n".repeat(8)).await;
    let line = client_line_when(&mut watcher, id, "the replies are queued", |line| {
        number(line.unwrap(), "omem") >= 16 * 1024 * 1024
    })
    .await
    .unwrap();
    // They count by their length, as the copies Redis would hold do, and show as waiting.
    assert_eq!(line["events"], "rw");
    assert!(number(&line, "oll") >= 8, "{line:?}");
    assert!(
        number(&line, "tot-mem") >= number(&line, "omem"),
        "{line:?}"
    );
    // But they're readers of the one value. Nothing was copied.
    assert_eq!(server.memory.used(), held);

    // With the key gone, the queue is all that holds the value.
    assert_eq!(watcher.cmd("DEL big").await, ":1\r\n");
    assert!(server.memory.used() >= value.len() as u64);

    // A limit set now reaches the connection where it waits. Closing it lets go of the value.
    let limit = [
        "CONFIG",
        "SET",
        "client-output-buffer-limit",
        "normal 1mb 0 0",
    ];
    assert_eq!(watcher.cmd(limit).await, "+OK\r\n");
    client_line_when(&mut watcher, id, "the connection is closed", |line| {
        line.is_none()
    })
    .await;
    eventually("the value is freed", || server.memory.used() == 0).await;
    assert_eq!(closed_at_the_limit(&mut watcher).await, "1");
}

#[tokio::test]
async fn the_soft_limit_closes_a_client_only_if_it_stays_over_it() {
    const SECONDS: u64 = 2;
    let server = TestServer::start(limited(0, 1024 * 1024, SECONDS as u32)).await;
    let mut watcher = server.connect().await;
    let mut reader = connect(server.addr).await;
    let mut hoarder = connect(server.addr).await;
    let (reader_id, hoarder_id) = (id_of(&mut reader).await, id_of(&mut hoarder).await);

    // Both go over the megabyte: 12 MB of replies each, and neither reads.
    let pipeline = kilobytes(12_000);
    let start = Instant::now();
    tokio::join!(
        write_whole(&mut reader, &pipeline.input),
        write_whole(&mut hoarder, &pipeline.input)
    );
    for id in [reader_id, hoarder_id] {
        client_line_when(&mut watcher, id, "it's over the soft limit", |line| {
            number(line.unwrap(), "omem") >= 1024 * 1024
        })
        .await;
    }
    let seen_over = Instant::now();

    // One of them then takes its replies, which puts it back under.
    let replies = read_exactly(&mut reader, pipeline.expected.len()).await;
    assert_same(&replies, &pipeline.expected);

    // The other stays over, and is closed once it has been for the two seconds: no sooner,
    // and not much later.
    client_line_when(&mut watcher, hoarder_id, "the hoarder is closed", |line| {
        line.is_none()
    })
    .await;
    assert!(
        start.elapsed() >= Duration::from_secs(SECONDS),
        "closed {:?} after it first sent anything",
        start.elapsed()
    );
    assert!(
        seen_over.elapsed() < Duration::from_secs(SECONDS + 2),
        "closed {:?} after it was seen over the limit",
        seen_over.elapsed()
    );
    assert_eq!(closed_at_the_limit(&mut watcher).await, "1");

    // The one that read is still there, and goes on being served.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        write_then_read(&mut reader, b"PING\r\n", 7).await,
        b"+PONG\r\n"
    );
    assert!(client_line(&mut watcher, reader_id).await.is_some());
    assert_eq!(closed_at_the_limit(&mut watcher).await, "1");
}

#[tokio::test]
async fn a_pipeline_that_never_runs_dry_lets_other_clients_in() {
    use std::io::{Read as _, Write as _};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    const WARM_UP: u64 = 2 * 1024 * 1024;
    const WATCHED: u64 = 16 * 1024 * 1024;

    // Everything the server does here is done by the one thread this test has. A connection
    // that never had to wait, and never gave way, would have that thread to itself.
    let server = TestServer::default().await;
    // A client on threads of its own, which need nothing from that one. It writes commands as
    // fast as the server takes them and throws the replies away as fast as they come, so its
    // connection always has input waiting and room to answer.
    let stream = std::net::TcpStream::connect(server.addr).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let writer = {
        let mut stream = stream.try_clone().unwrap();
        let (stop, written) = (Arc::clone(&stop), Arc::clone(&written));
        std::thread::spawn(move || {
            let batch = Pipeline::small(1000).input;
            while !stop.load(Ordering::Relaxed) && stream.write_all(&batch).is_ok() {
                written.fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
        })
    };
    let reader = {
        let mut stream = stream.try_clone().unwrap();
        std::thread::spawn(move || {
            let mut buf = vec![0; 64 * 1024];
            while matches!(stream.read(&mut buf), Ok(1..)) {}
        })
    };
    let deadline = Instant::now() + PATIENCE;
    while written.load(Ordering::Relaxed) < WARM_UP {
        assert!(Instant::now() < deadline, "the pipeline never got going");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // Another client is answered all the while, and often: the pipeline gives way every 256
    // commands, which in 16 MB of them is a thousand times, and this client gets hundreds of
    // answers in, as many as there's time for. Left to the runtime's own budget the pipeline
    // would give way once in 2 MiB, and this client would get five.
    let mut other = server.connect().await;
    let start = written.load(Ordering::Relaxed);
    let mut answered = 0;
    while written.load(Ordering::Relaxed) < start + WATCHED {
        assert_eq!(other.cmd("PING").await, "+PONG\r\n");
        answered += 1;
        assert!(
            Instant::now() < deadline,
            "the pipeline stopped moving, after {answered} PINGs"
        );
    }
    stop.store(true, Ordering::Relaxed);
    let _ = stream.shutdown(std::net::Shutdown::Both);
    writer.join().unwrap();
    reader.join().unwrap();
    assert!(
        answered >= 50,
        "{answered} PINGs were answered while 16 MB of pipeline went by"
    );
}

/// What `CLIENT LIST` shows of a connection's unsent replies, as far as two servers that keep
/// them differently can be compared: whether there are any, and whether the socket is being
/// watched for room.
fn waiting(line: &BTreeMap<String, String>) -> (bool, bool, String) {
    (
        number(line, "omem") > 0,
        number(line, "oll") > 0,
        line["events"].clone(),
    )
}

#[tokio::test]
async fn client_list_shows_replies_waiting_where_redis_shows_them() {
    let d = differential!();
    let mut watchers = d.pair().await;
    let mut clients = d.pair().await;
    // 40 MB of replies: more than the sockets hold, and than whatever stands between the
    // test and the oracle.
    let pipeline = kilobytes(40_000);
    let mut unread = Vec::new();
    let mut read = Vec::new();
    for (watcher, client) in [
        (&mut watchers.vapor, &mut clients.vapor),
        (&mut watchers.redis, &mut clients.redis),
    ] {
        let id = client.cmd("CLIENT ID").await.int();
        write_whole(client.stream(), &pipeline.input).await;
        let line = client_line_when(watcher, id, "replies are waiting", |line| {
            number(line.unwrap(), "omem") > 0 && line.unwrap()["cmd"] == "echo"
        })
        .await
        .unwrap();
        assert!(
            number(&line, "tot-mem") >= number(&line, "omem"),
            "{line:?}"
        );
        unread.push(waiting(&line));

        let replies = read_exactly(client.stream(), pipeline.expected.len()).await;
        assert_same(&replies, &pipeline.expected);
        let line = client_line_when(watcher, id, "nothing is waiting", |line| {
            number(line.unwrap(), "omem") == 0
        })
        .await
        .unwrap();
        assert_eq!(line["obl"], "0");
        read.push(waiting(&line));
    }
    assert_eq!(unread[0], (true, true, "rw".to_owned()));
    assert_eq!(unread[0], unread[1]);
    assert_eq!(read[0], (false, false, "r".to_owned()));
    assert_eq!(read[0], read[1]);
}

/// [`kilobytes`], and then a command that leaves a mark: a key called `done`. Commands run in
/// order, so once the key is there every command of the pipeline has been run.
fn kilobytes_and_a_mark(count: usize) -> Pipeline {
    let mut pipeline = kilobytes(count);
    pipeline.add(&[b"SET", b"done", b"yes"], "+OK\r\n");
    pipeline
}

/// Waits until the pipeline that ends with a mark has been run to its end.
async fn marked(watcher: &mut Client) {
    let deadline = Instant::now() + PATIENCE;
    while watcher.cmd("EXISTS done").await != ":1\r\n" {
        assert!(Instant::now() < deadline, "the pipeline was never run");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn stopping_sends_the_replies_that_were_waiting() {
    let mut server = TestServer::default().await;
    let mut watcher = server.connect().await;
    // Every command has been run when the server is told to stop, and most of the 12 MB of
    // replies have had nowhere to go.
    let pipeline = kilobytes_and_a_mark(12_000);
    let mut stream = connect(server.addr).await;
    write_whole(&mut stream, &pipeline.input).await;
    marked(&mut watcher).await;

    server.begin_stop();
    tokio::time::sleep(Duration::from_millis(100)).await;
    // They were in flight: a client that takes them gets them all, and then the connection
    // closes.
    let mut replies = Vec::new();
    timeout(PATIENCE, stream.read_to_end(&mut replies))
        .await
        .expect("the server never closed the connection")
        .expect("the connection was reset before its replies were read");
    assert_same(&replies, &pipeline.expected);
    watcher.expect_closed().await;
    server.stopped(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn stopping_does_not_wait_for_ever_for_replies_nobody_reads() {
    let mut server = TestServer::start(Config {
        tuning: Tuning {
            shutdown_grace: Duration::from_millis(300),
            ..Tuning::default()
        },
        ..Config::default()
    })
    .await;
    let mut watcher = server.connect().await;
    let pipeline = kilobytes_and_a_mark(12_000);
    let mut stream = connect(server.addr).await;
    write_whole(&mut stream, &pipeline.input).await;
    marked(&mut watcher).await;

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
    // What had been sent by then can still be read, and it's the start of the replies.
    let mut received = Vec::new();
    let _ = timeout(PATIENCE, stream.read_to_end(&mut received))
        .await
        .expect("the connection wasn't closed");
    assert!(received.len() < pipeline.expected.len());
    assert_same(&received, &pipeline.expected[..received.len()]);
}

#[tokio::test]
async fn a_client_that_stops_reading_is_idle_however_much_waits_for_it() {
    let server = TestServer::start(Config {
        timeout: 1,
        ..Config::default()
    })
    .await;
    let mut watcher = server.connect().await;
    let pipeline = kilobytes(12_000);
    let mut stream = connect(server.addr).await;
    let id = id_of(&mut stream).await;
    write_whole(&mut stream, &pipeline.input).await;
    let start = Instant::now();

    // Nothing moves either way from here, and a second of that is all the timeout allows:
    // the replies that wait are no reason to keep the connection.
    client_line_when(&mut watcher, id, "the connection is closed", |line| {
        line.is_none()
    })
    .await;
    let closed_after = start.elapsed();
    assert!(
        closed_after >= Duration::from_millis(900),
        "closed after {closed_after:?}"
    );
    assert!(
        closed_after < Duration::from_millis(2500),
        "closed after {closed_after:?}"
    );
    let mut received = Vec::new();
    let _ = timeout(PATIENCE, stream.read_to_end(&mut received))
        .await
        .expect("the connection wasn't closed");
    assert!(received.len() < pipeline.expected.len());
}

#[tokio::test]
async fn a_client_that_is_taking_its_replies_is_not_idle() {
    let server = TestServer::start(Config {
        timeout: 1,
        ..Config::default()
    })
    .await;
    let pipeline = kilobytes(12_000);
    let mut stream = connect_reading_through(server.addr, 256 * 1024).await;
    write_whole(&mut stream, &pipeline.input).await;

    // It sends nothing more, and takes two and a half seconds over its replies, half a
    // megabyte every tenth of one. Its receive buffer holds less than that, so something is
    // sent to it all the while, and it isn't idle.
    let start = Instant::now();
    let mut replies = vec![0; pipeline.expected.len()];
    for piece in replies.chunks_mut(512 * 1024) {
        timeout(PATIENCE, stream.read_exact(piece))
            .await
            .expect("the replies stopped coming")
            .expect("the connection was closed with replies still to come");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(start.elapsed() > Duration::from_secs(2));
    assert_same(&replies, &pipeline.expected);
    assert_eq!(
        write_then_read(&mut stream, b"PING\r\n", 7).await,
        b"+PONG\r\n"
    );
}
