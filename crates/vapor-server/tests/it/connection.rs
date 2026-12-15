//! The connection itself: pipelines however they're split, inline commands, protocol errors,
//! limits before authentication, and the read and write buffers.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::support::client::escape;
use crate::support::normalize::client_fields;
use crate::support::{
    Client, Config, PASSWORD, TestServer, Tuning, differential, pattern, tiny_config,
};

/// A pipeline of everything a connection reads: multibulk and inline commands, empty and long
/// arguments, errors in the middle, a blank line. In three parts: 13 commands, a `HELLO 3`
/// (whose reply names the connection, so it differs each time), and 2 more.
fn pipeline() -> [Vec<u8>; 3] {
    let long = "x".repeat(300);
    let mut before = Vec::new();
    before.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    before.extend_from_slice(b"PING\r\n");
    before.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
    before.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$0\r\n\r\n");
    before.extend_from_slice(b"ECHO \"a b\" \r\n");
    before.extend_from_slice(b"\r\n");
    before.extend_from_slice(b"*1\r\n$6\r\nNOSUCH\r\n");
    before.extend_from_slice(format!("*2\r\n$4\r\nECHO\r\n$300\r\n{long}\r\n").as_bytes());
    before.extend_from_slice(b"*3\r\n$4\r\nECHO\r\n$1\r\na\r\n$1\r\nb\r\n");
    before.extend_from_slice(format!("*2\r\n$6\r\nNOSUCH\r\n$300\r\n{long}\r\n").as_bytes());
    before.extend_from_slice(b"*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$2\r\nme\r\n");
    before.extend_from_slice(b"*2\r\n$6\r\nclient\r\n$7\r\ngetname\r\n");
    before.extend_from_slice(b"*2\r\n$4\r\nPING\r\n$4\r\n\r\n\r\n\r\n");
    before.extend_from_slice(b"PING\n");
    let hello = b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n".to_vec();
    let mut after = Vec::new();
    after.extend_from_slice(b"*2\r\n$6\r\nCLIENT\r\n$7\r\nGETNAME\r\n");
    after.extend_from_slice(b"*1\r\n$4\r\nQUIT\r\n");
    [before, hello, after]
}

/// Sends `input` in the pieces given, pausing between them so each arrives on its own, and
/// returns everything the server sends before it closes the connection.
async fn send_in_pieces(server: &TestServer, pieces: &[&[u8]]) -> Vec<u8> {
    let mut client = server.connect().await;
    for piece in pieces {
        client.send_raw(piece).await;
        // Lets the server's task read what has arrived before more does.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
    }
    client.rest().await
}

/// HELLO's reply holds the connection's id, which differs from one connection to the next.
fn without_id(replies: &[u8]) -> Vec<u8> {
    let text = replies.to_vec();
    let Some(at) = text.windows(8).position(|window| window == b"$2\r\nid\r\n") else {
        return text;
    };
    let end = at
        + 8
        + text[at + 8..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .unwrap();
    [&text[..at + 8], b":*", &text[end..]].concat()
}

#[tokio::test]
async fn a_pipeline_gets_the_same_replies_however_it_is_split() {
    // Once with the sizes vapor runs with, and once with sizes that make the long arguments
    // large ones, taken by the streaming path or thrown away by the discarding one.
    for config in [Config::default(), tiny_config()] {
        let server = TestServer::start(config).await;
        let input = pipeline().concat();
        let whole = without_id(&send_in_pieces(&server, &[&input]).await);
        assert!(whole.starts_with(b"+PONG\r\n+PONG\r\n$5\r\nhello\r\n$0\r\n\r\n$3\r\na b\r\n-ERR"));
        assert!(whole.ends_with(b"$2\r\nme\r\n+OK\r\n"));

        // In two pieces, split at every byte.
        for at in 1..input.len() {
            let split = send_in_pieces(&server, &[&input[..at], &input[at..]]).await;
            assert!(
                without_id(&split) == whole,
                "split at {at}:\n  got:      {}\n  expected: {}",
                escape(&split),
                escape(&whole)
            );
        }
        // A byte at a time.
        let bytes: Vec<&[u8]> = input.chunks(1).collect();
        assert!(without_id(&send_in_pieces(&server, &bytes).await) == whole);
        // In pieces of every small size, and of random ones.
        for size in 2..40 {
            let pieces: Vec<&[u8]> = input.chunks(size).collect();
            assert!(
                without_id(&send_in_pieces(&server, &pieces).await) == whole,
                "{size}"
            );
        }
        let mut random = fastrand::Rng::with_seed(7);
        for _ in 0..200 {
            let mut pieces = Vec::new();
            let mut rest = &input[..];
            while !rest.is_empty() {
                let (piece, after) = rest.split_at(random.usize(1..=rest.len().min(120)));
                pieces.push(piece);
                rest = after;
            }
            let lengths: Vec<usize> = pieces.iter().map(|piece| piece.len()).collect();
            let split = send_in_pieces(&server, &pieces).await;
            assert!(without_id(&split) == whole, "pieces of {lengths:?}");
        }
        assert_eq!(server.memory.used(), 0);
    }
}

#[tokio::test]
async fn a_pipeline_gets_redis_s_replies() {
    // With small sizes too: what the streaming and discarding paths answer has to be what
    // Redis answers, since Redis has no such paths.
    for config in [Config::default(), tiny_config()] {
        let mut d = differential!(config);
        let [before, _hello, after] = pipeline();
        d.same_raw(&before, 13).await;
        d.same_by("HELLO 3", |reply| reply.raw.len() > 40).await;
        assert_eq!(d.same_until_closed(&after).await, b"$2\r\nme\r\n+OK\r\n");
    }
}

#[tokio::test]
async fn replies_to_a_pipeline_come_in_order_and_all_of_them() {
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    let mut input = Vec::new();
    for i in 0..20_000 {
        let word = format!("word{i}");
        input.extend_from_slice(
            format!("*2\r\n$4\r\nECHO\r\n${}\r\n{word}\r\n", word.len()).as_bytes(),
        );
    }
    // Written by another task: nobody may wait for the whole pipeline before reading.
    let (mut read, mut write) = client.stream().split();
    let writing = async {
        write.write_all(&input).await.unwrap();
    };
    let reading = async {
        let mut expected = Vec::new();
        for i in 0..20_000 {
            let word = format!("word{i}");
            expected.extend_from_slice(format!("${}\r\n{word}\r\n", word.len()).as_bytes());
        }
        let mut replies = vec![0; expected.len()];
        read.read_exact(&mut replies).await.unwrap();
        assert!(replies == expected);
    };
    tokio::join!(writing, reading);
}

#[tokio::test]
async fn inline_commands() {
    let mut d = differential!();
    assert_eq!(d.same_raw("PING\r\n", 1).await[0], "+PONG\r\n");
    d.same_raw("ping\r\n", 1).await;
    d.same_raw("PING\n", 1).await;
    d.same_raw("ECHO hello\r\n", 1).await;
    d.same_raw("  ECHO   hello  \r\n", 1).await;
    d.same_raw("ECHO \"a b\"\r\n", 1).await;
    d.same_raw("ECHO 'a b'\r\n", 1).await;
    d.same_raw("ECHO \"a\\r\\n\\x41\\t\\\\\\\"\"\r\n", 1).await;
    d.same_raw("ECHO 'it\\'s'\r\n", 1).await;
    d.same_raw("ECHO \"\"\r\n", 1).await;
    d.same_raw("ECHO a b\r\n", 1).await;
    d.same_raw("NOSUCH a b\r\n", 1).await;
    d.same_raw("CLIENT SETNAME me\r\nCLIENT GETNAME\r\n", 2)
        .await;
    // Blank lines are skipped.
    d.same_raw("\r\n\r\n\nPING\r\n\r\n", 1).await;
    d.same_raw("   \r\nPING\r\n", 1).await;
    // Inline and multibulk commands mix.
    d.same_raw("PING\r\n*1\r\n$4\r\nPING\r\nPING\r\n", 3).await;
    // A line of 64 KB is still a command.
    let long = "x".repeat(60_000);
    d.same_raw(format!("ECHO {long}\r\n"), 1).await;
}

#[tokio::test]
async fn protocol_errors_close_the_connection_with_redis_s_reply() {
    let mut d = differential!();
    // Redis's limit on an argument's length. vapor has none unless it's given one.
    d.same("CONFIG SET proto-max-bulk-len 512mb").await;
    for input in [
        // Quotes that don't balance in an inline command.
        "ECHO \"abc\r\n",
        "ECHO 'abc\r\n",
        "ECHO \"a\"b\r\n",
        // Counts and lengths that aren't numbers, or are too big.
        "*abc\r\n",
        "*1x\r\n",
        "*\r\n",
        "*2147483648\r\n",
        "*99999999999999999999\r\n",
        "*1\r\n$abc\r\n",
        "*1\r\n$\r\n",
        "*1\r\n$-1\r\n",
        "*1\r\n$-5\r\n",
        "*2\r\n$4\r\nECHO\r\n$536870913\r\n",
        "*2\r\n$4\r\nECHO\r\n$99999999999999999999\r\n",
        // Something else where a bulk string should start.
        "*1\r\nPING\r\n",
        "*2\r\n$4\r\nECHO\r\n:5\r\n",
        "*1\r\n+PING\r\n",
        // The replies to what came before are sent first.
        "PING\r\n*abc\r\nPING\r\n",
        "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n*1\r\nxyz\r\n*1\r\n$4\r\nPING\r\n",
        "ECHO a\r\nECHO \"b\r\nECHO c\r\n",
    ] {
        let mut pair = d.pair().await;
        let sent = pair.same_until_closed(input).await;
        let text = String::from_utf8_lossy(&sent);
        let last = text.trim_end().lines().last().unwrap_or_default();
        assert!(
            last.starts_with("-ERR Protocol error: "),
            "{input:?}: {text:?}"
        );
    }
    // A request that isn't an error, as a check on the above.
    let mut pair = d.pair().await;
    assert_eq!(
        pair.same_until_closed("*0\r\n*-1\r\nPING\r\nQUIT\r\n")
            .await,
        b"+PONG\r\n+OK\r\n"
    );
}

#[tokio::test]
async fn a_line_that_never_ends_is_refused() {
    let d = differential!();
    let mut pair = d.pair().await;
    let sent = pair.same_until_closed(vec![b'x'; 70_000]).await;
    assert_eq!(sent, b"-ERR Protocol error: too big inline request\r\n");
    // And so is a count or a length that never ends.
    let mut pair = d.pair().await;
    let mut input = b"*".to_vec();
    input.resize(70_000, b'1');
    assert_eq!(
        pair.same_until_closed(input).await,
        b"-ERR Protocol error: too big mbulk count string\r\n"
    );
    let mut pair = d.pair().await;
    let mut input = b"*1\r\n$".to_vec();
    input.resize(70_000, b'1');
    assert_eq!(
        pair.same_until_closed(input).await,
        b"-ERR Protocol error: too big bulk count string\r\n"
    );
}

#[tokio::test]
async fn an_unauthenticated_connection_is_held_to_small_requests() {
    let config = Config {
        requirepass: Some(PASSWORD.to_owned()),
        ..Config::default()
    };
    let d = differential!(config);
    // No more than 10 arguments, and none longer than 16 KB, until it has authenticated.
    for input in [
        "*11\r\n".to_owned(),
        "*1000000\r\n".to_owned(),
        "*2\r\n$4\r\nECHO\r\n$16385\r\n".to_owned(),
        format!("*2\r\n$4\r\nAUTH\r\n$16385\r\n{}\r\n", "x".repeat(16385)),
    ] {
        let mut pair = d.pair().await;
        let sent = pair.same_until_closed(&input).await;
        assert!(
            sent.starts_with(b"-ERR Protocol error: unauthenticated "),
            "{input:?}"
        );
    }
    // Right at the limits is fine.
    let mut pair = d.pair().await;
    pair.same(["ECHO", "a", "b", "c", "d", "e", "f", "g", "h", "i"])
        .await;
    pair.same(["ECHO".to_owned(), "x".repeat(16384)]).await;
    pair.same(["AUTH".to_owned(), "x".repeat(16384)]).await;
    // And authenticating lifts them, for the commands that follow in the same write too.
    let eleven = "*11\r\n$4\r\nECHO\r\n".to_owned() + &"$1\r\na\r\n".repeat(10);
    let big = format!("*2\r\n$4\r\nECHO\r\n$20000\r\n{}\r\n", "x".repeat(20000));
    let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{PASSWORD}\r\n", PASSWORD.len());
    pair.same_raw(format!("{auth}{eleven}{big}"), 3).await;
    // RESET takes authentication away, and the limits are back.
    pair.same("RESET").await;
    assert!(
        pair.same_until_closed(&eleven)
            .await
            .starts_with(b"-ERR Protocol error: unauth")
    );
}

#[tokio::test]
async fn a_client_that_does_not_read_is_not_read_from() {
    // A megabyte of buffers at most between the two, so the test doesn't depend on how much the
    // system's sockets hold.
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    let value = pattern(16 * 1024);
    let mut command = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()).into_bytes();
    command.extend_from_slice(&value);
    command.extend_from_slice(b"\r\n");
    const COMMANDS: usize = 4000;

    let (mut read, mut write) = client.stream().split();
    let sent = std::sync::atomic::AtomicUsize::new(0);
    let writing = async {
        for _ in 0..COMMANDS {
            write.write_all(&command).await.unwrap();
            sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    };
    let reading = async {
        // Read nothing for a while. The server's replies fill the socket, and it stops taking
        // commands: most of the 64 MB hasn't been accepted, and hasn't been buffered anywhere.
        let mut stalled_at = 0;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let now = sent.load(std::sync::atomic::Ordering::Relaxed);
            if now == stalled_at && now > 0 {
                break;
            }
            stalled_at = now;
        }
        assert!(
            stalled_at < COMMANDS / 2,
            "the server took {stalled_at} commands unread"
        );
        // Nothing is counted for it either: these replies are held nowhere but the sockets.
        assert_eq!(server.memory.used(), 0);

        // Then read, and everything arrives, in order.
        let mut reply = vec![0; command.len() - 14];
        for i in 0..COMMANDS {
            read.read_exact(&mut reply).await.unwrap();
            assert!(
                reply.ends_with(b"\r\n")
                    && reply[reply.len() - 2 - value.len()..].starts_with(&value),
                "reply {i}"
            );
        }
    };
    tokio::join!(writing, reading);
}

/// What `CLIENT LIST` says of `id`'s read buffer: how much it holds and how much room it has.
async fn read_buffer(watcher: &mut Client, id: i64) -> (usize, usize) {
    let line = watcher.cmd(format!("CLIENT LIST ID {id}")).await.text();
    let fields = client_fields(&line);
    let field = |name: &str| -> usize {
        let found = fields.iter().find(|(field, _)| field == name).unwrap();
        found.1.parse().unwrap()
    };
    (field("qbuf"), field("qbuf-free"))
}

#[tokio::test]
async fn the_read_buffer_does_not_stay_huge_after_one_big_command() {
    let server = TestServer::default().await;
    let room = Tuning::default().read_buffer;
    let mut client = server.connect().await;
    let mut watcher = server.connect().await;
    let id = client.cmd("CLIENT ID").await.int();
    client.cmd("PING").await;
    assert_eq!(read_buffer(&mut watcher, id).await, (0, room));

    // An argument just under the large-argument threshold is buffered whole.
    let big = vec![b'x'; 1024 * 1024 - 1];
    client
        .send_raw(format!("*2\r\n$4\r\nECHO\r\n${}\r\n", big.len()))
        .await;
    client.send_raw(&big[..big.len() / 2]).await;
    let mut grown = (0, 0);
    for _ in 0..1000 {
        grown = read_buffer(&mut watcher, id).await;
        if grown.0 + grown.1 >= big.len() / 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        grown.0 + grown.1 >= big.len() / 4,
        "the buffer never grew: {grown:?}"
    );
    client.send_raw(&big[big.len() / 2..]).await;
    client.send_raw("\r\n").await;
    assert_eq!(client.reply().await.raw.len(), big.len() + 12);

    // Once the command is done the megabyte is given back, while the connection stays open.
    client.cmd("PING").await;
    let after = read_buffer(&mut watcher, id).await;
    assert_eq!(after.0, 0);
    assert!(
        after.1 <= 4 * room,
        "the read buffer still has {} bytes",
        after.1
    );
}
