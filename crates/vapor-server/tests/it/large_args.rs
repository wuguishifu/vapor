//! Arguments too long to buffer: streamed into the store where a command takes a value, and
//! read and thrown away everywhere else, with the connection in step either way.
//!
//! `ECHO` is the one command so far that takes a value. Most of these run with sizes small
//! enough that a few hundred bytes cross every boundary; the last runs with the real ones.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::support::{
    Client, Config, PASSWORD, TestServer, differential, eventually, pattern, pattern_byte, tiny,
    tiny_config,
};

/// `ECHO value` as the bytes of the request, and of the reply.
fn echo(value: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut request = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", value.len()).into_bytes();
    request.extend_from_slice(value);
    request.extend_from_slice(b"\r\n");
    let reply = request[14..].to_vec();
    (request, reply)
}

#[tokio::test]
async fn echo_round_trips_values_of_every_size() {
    let server = TestServer::start(tiny_config()).await;
    let mut client = server.connect().await;
    let tiny = tiny();
    let mut sizes: Vec<usize> = (0..=3 * tiny.chunk_size + 2).collect();
    sizes.extend([1000, 4095, 4096, 4097, 10_000, 100_000, 1_000_003]);
    for size in sizes {
        let value = pattern(size);
        let (request, reply) = echo(&value);
        client.send_raw(&request).await;
        let got = client.reply().await;
        assert!(
            got.raw == reply,
            "a value of {size} bytes came back different"
        );
        // Nothing is kept once the reply has gone.
        eventually("the value is freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn echo_round_trips_however_the_request_is_split() {
    let server = TestServer::start(tiny_config()).await;
    let value = pattern(300);
    let (request, reply) = echo(&value);
    // The value amid other commands, so that what follows it is read from the right place.
    let input = [
        b"PING\r\n",
        &request[..],
        &request[..],
        b"*1\r\n$4\r\nPING\r\n",
    ]
    .concat();
    let expected = [b"+PONG\r\n", &reply[..], &reply[..], b"+PONG\r\n"].concat();
    for at in 1..input.len() {
        let mut client = server.connect().await;
        client.send_raw(&input[..at]).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        client.send_raw(&input[at..]).await;
        let mut got = vec![0; expected.len()];
        client.stream().read_exact(&mut got).await.unwrap();
        assert!(got == expected, "split at {at}");
    }
    let mut client = server.connect().await;
    for byte in input.chunks(1) {
        client.send_raw(byte).await;
        tokio::task::yield_now().await;
    }
    let mut got = vec![0; expected.len()];
    client.stream().read_exact(&mut got).await.unwrap();
    assert!(got == expected);
    eventually("every value is freed", || server.memory.used() == 0).await;
}

#[tokio::test]
async fn replies_to_what_came_before_an_upload_do_not_wait_for_it() {
    let server = TestServer::start(tiny_config()).await;
    let value = pattern(1000);
    let (request, reply) = echo(&value);
    for (name, sent_first) in [
        ("accepted", 40),
        ("accepted, all but its end", request.len() - 1),
    ] {
        let mut client = server.connect().await;
        // One write: a command, and the start of a long one.
        client
            .send_raw(&[b"PING\r\n", &request[..sent_first]].concat())
            .await;
        assert_eq!(client.reply().await, "+PONG\r\n", "{name}");
        client.send_raw(&request[sent_first..]).await;
        assert!(client.reply().await.raw == reply, "{name}");
    }
    // The same when the argument is one the server reads and throws away.
    let mut client = server.connect().await;
    let refused = format!(
        "PING\r\n*3\r\n$4\r\nECHO\r\n$1\r\na\r\n${}\r\n",
        value.len()
    );
    client.send_raw(refused.as_bytes()).await;
    assert_eq!(client.reply().await, "+PONG\r\n");
    client.send_raw(&[&value[..], b"\r\n"].concat()).await;
    assert_eq!(
        client.reply().await,
        "-ERR wrong number of arguments for 'echo' command\r\n"
    );
}

#[tokio::test]
async fn a_large_value_is_counted_before_its_first_byte_and_freed_after_its_last() {
    let server = TestServer::start(tiny_config()).await;
    let mut client = server.connect().await;
    let value = pattern(50_000);
    let (request, reply) = echo(&value);
    let header = request.len() - value.len() - 2;

    // The header alone reserves the whole value.
    client.send_raw(&request[..header]).await;
    eventually("the value's room is reserved", || {
        server.memory.used() == 50_000
    })
    .await;
    // It stays counted, no more and no less, as the value arrives.
    for piece in request[header..].chunks(7919) {
        client.send_raw(piece).await;
        tokio::task::yield_now().await;
        assert!(server.memory.used() <= 50_000 + tiny().chunk_size as u64);
    }
    assert!(client.reply().await.raw == reply);
    eventually("the value is freed", || server.memory.used() == 0).await;
}

#[tokio::test]
async fn a_reply_is_freed_as_it_is_sent() {
    // A client that reads a large reply slowly holds only what it hasn't read yet. At the real
    // sizes, with a value far longer than any socket's buffers.
    const LEN: usize = 48 * 1024 * 1024;
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    let value = pattern(LEN);
    client
        .send_raw(format!("*2\r\n$4\r\nECHO\r\n${LEN}\r\n"))
        .await;
    client.send_raw(&value).await;
    client.send_raw("\r\n").await;

    let header = format!("${LEN}\r\n");
    let mut got = vec![0; header.len() + LEN + 2];
    let half = got.len() / 2;
    client.stream().read_exact(&mut got[..half]).await.unwrap();
    // Half has been read, so at least that much has been sent, and let go of.
    eventually("what was sent is freed", || {
        server.memory.used() <= (LEN as u64 / 4) * 3
    })
    .await;
    // The rest is still held: nobody has read it, and no socket holds that much.
    assert!(server.memory.used() >= LEN as u64 / 8);
    client.stream().read_exact(&mut got[half..]).await.unwrap();
    assert!(got.starts_with(header.as_bytes()) && got.ends_with(b"\r\n"));
    assert!(got[header.len()..header.len() + LEN] == value);
    eventually("the value is freed", || server.memory.used() == 0).await;
}

#[tokio::test]
async fn a_client_that_leaves_in_the_middle_of_an_upload_gives_its_room_back() {
    let server = TestServer::start(tiny_config()).await;
    for sent in [0, 1, 100, 49_999] {
        let mut client = server.connect().await;
        client.send_raw("*2\r\n$4\r\nECHO\r\n$50000\r\n").await;
        client.send_raw(&pattern(sent)).await;
        eventually("the value's room is reserved", || {
            server.memory.used() == 50_000
        })
        .await;
        drop(client);
        eventually("the room is given back", || server.memory.used() == 0).await;
    }
    // And one that leaves between the value and the line break after it.
    let mut client = server.connect().await;
    client.send_raw("*2\r\n$4\r\nECHO\r\n$50000\r\n").await;
    client.send_raw(&pattern(50_000)).await;
    client.send_raw("\r").await;
    eventually("the value's room is reserved", || {
        server.memory.used() >= 50_000
    })
    .await;
    drop(client);
    eventually("the room is given back", || server.memory.used() == 0).await;
}

/// Sends a command with a long argument a piece at a time, and asserts that nothing is counted
/// for it at any point: it was refused, so it was never taken into the store.
async fn send_watching_memory(server: &TestServer, client: &mut Client, request: &[u8]) {
    for piece in request.chunks(53) {
        client.send_raw(piece).await;
        tokio::task::yield_now().await;
        assert_eq!(server.memory.used(), 0, "a refused argument was counted");
    }
}

#[tokio::test]
async fn a_large_argument_where_no_value_goes_is_refused_and_thrown_away() {
    let server = TestServer::start(tiny_config()).await;
    let mut client = server.connect().await;
    let long = "k".repeat(5000);
    // Not where the command takes a value: PING takes none, and neither do these.
    for command in [
        vec!["PING", &long],
        vec!["CLIENT", "SETNAME", &long],
        vec!["SELECT", &long],
        vec!["AUTH", &long],
        vec!["AUTH", "default", &long],
        vec!["HELLO", "3", "SETNAME", &long],
        vec!["CONFIG", "GET", &long],
        vec!["CONFIG", "SET", "maxmemory", &long],
        vec!["INFO", &long],
        vec!["COMMAND", "INFO", &long],
        vec!["SHUTDOWN", &long],
        vec!["QUIT", &long],
    ] {
        let mut request = bytes::BytesMut::new();
        vapor_resp::encode_command(&command, &mut request);
        send_watching_memory(&server, &mut client, &request).await;
        let reply = client.reply().await;
        assert_eq!(
            reply, "-ERR Protocol error: argument too large\r\n",
            "{}",
            command[0]
        );
        // The connection is still open and still in step, and the command did nothing.
        assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    }
    assert_eq!(client.cmd("CLIENT GETNAME").await, "$-1\r\n");
    assert_eq!(
        client.cmd("CONFIG GET maxmemory").await.raw,
        b"*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
}

#[tokio::test]
async fn a_large_argument_to_a_command_that_fails_anyway_gets_redis_s_error() {
    // Redis takes these arguments whole and then refuses the command. vapor throws them away
    // as they arrive, and has to answer the same.
    let mut d = differential!(tiny_config());
    let long = "v".repeat(5000);
    let other = "w".repeat(700);
    for command in [
        // No such command, with the long argument as its name or after it.
        vec![&long[..]],
        vec![&long, "a"],
        vec!["NOSUCH", &long],
        vec!["NOSUCH", "a", &long, "b"],
        vec!["NOSUCH", &long, &other],
        vec!["NOSUCH", &other[..100], &long],
        vec!["CLIENT", "NOSUCH", &long],
        // The wrong number of arguments.
        vec!["ECHO", &long, "b"],
        vec!["ECHO", "a", &long],
        vec!["ECHO", &long, &other],
        vec!["CLIENT", "ID", &long],
        vec!["TIME", &long],
    ] {
        let mut request = bytes::BytesMut::new();
        vapor_resp::encode_command(&command, &mut request);
        let mut watched = d.server.connect().await;
        send_watching_memory(&d.server, &mut watched, &request).await;
        assert!(watched.reply().await.is_error());
        let reply = d.same(&command).await;
        assert!(reply.is_error());
        assert_eq!(d.same("PING").await, "+PONG\r\n");
        assert_eq!(d.server.memory.used(), 0);
    }
    // The subcommand's name is long: Redis looks it up and doesn't find it.
    d.same(["CLIENT", &long]).await;
    d.same(["CLIENT", &long, "x"]).await;
    // And the value where it does go is Redis's reply too.
    d.same(["ECHO", &long]).await;
}

#[tokio::test]
async fn a_large_argument_from_a_connection_that_has_not_authenticated_is_refused() {
    let config = Config {
        requirepass: Some(PASSWORD.to_owned()),
        ..tiny_config()
    };
    let mut d = differential!(config);
    // Under the limit on an unauthenticated connection's arguments, and over vapor's threshold
    // here: a value ECHO would take, from a connection that may not send one.
    let value = "v".repeat(5000);
    let (request, _) = echo(value.as_bytes());
    let mut vapor = d.server.connect().await;
    send_watching_memory(&d.server, &mut vapor, &request).await;
    assert_eq!(vapor.reply().await, "-NOAUTH Authentication required.\r\n");
    assert_eq!(
        d.same(["ECHO", &value]).await,
        "-NOAUTH Authentication required.\r\n"
    );
    d.same(["NOSUCH", &value]).await;
    d.same(["ECHO", &value, "b"]).await;
    // AUTH may run, but takes no value.
    assert_eq!(
        d.vapor.cmd(["AUTH", &value]).await,
        "-ERR Protocol error: argument too large\r\n"
    );
    // Still in step, and once authenticated the same value is taken.
    d.same(["AUTH", PASSWORD]).await;
    d.same(["ECHO", &value]).await;
}

#[tokio::test]
async fn a_large_value_that_does_not_fit_in_memory_is_refused_before_it_is_read() {
    let server = TestServer::start(Config {
        maxmemory: 10_000,
        ..tiny_config()
    })
    .await;
    let mut client = server.connect().await;
    let (request, _) = echo(&pattern(10_001));
    send_watching_memory(&server, &mut client, &request).await;
    let oom = "-OOM command not allowed when used memory > 'maxmemory'.\r\n";
    assert_eq!(client.reply().await, oom);
    // In step, and a value that fits is taken.
    assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    let (request, reply) = echo(&pattern(10_000));
    client.send_raw(&request).await;
    assert!(client.reply().await.raw == reply);
    eventually("the value is freed", || server.memory.used() == 0).await;

    // Room that another upload holds isn't there to give.
    let mut other = server.connect().await;
    other.send_raw("*2\r\n$4\r\nECHO\r\n$6000\r\n").await;
    eventually("the first upload is counted", || {
        server.memory.used() == 6000
    })
    .await;
    let (request, _) = echo(&pattern(4001));
    client.send_raw(&request).await;
    assert_eq!(client.reply().await, oom);
    let (request, reply) = echo(&pattern(4000));
    client.send_raw(&request).await;
    assert!(client.reply().await.raw == reply);
    // And it comes back when that upload is abandoned.
    drop(other);
    eventually("the room is given back", || server.memory.used() == 0).await;
    let (request, reply) = echo(&pattern(10_000));
    client.send_raw(&request).await;
    assert!(client.reply().await.raw == reply);

    // Raising the limit lets a longer one in.
    assert_eq!(client.cmd("CONFIG SET maxmemory 0").await, "+OK\r\n");
    let (request, reply) = echo(&pattern(50_000));
    client.send_raw(&request).await;
    assert!(client.reply().await.raw == reply);
}

#[tokio::test]
async fn a_refused_argument_of_any_length_keeps_the_connection_in_step() {
    let server = TestServer::start(tiny_config()).await;
    let threshold = tiny().large_arg_threshold;
    // Around the threshold, around what's kept of a refused argument for the error message,
    // and around the read buffer's size.
    for len in (threshold - 2..threshold + 70).chain([127, 128, 129, 130, 1000, 65_536, 300_000]) {
        let mut client = server.connect().await;
        let long = "z".repeat(len);
        let reply = client.cmd(["ECHO", "a", &long]).await;
        assert_eq!(
            reply, "-ERR wrong number of arguments for 'echo' command\r\n",
            "{len}"
        );
        let reply = client.cmd(["NOSUCH", &long]).await;
        let shown = &long[..len.min(128)];
        let expected =
            format!("-ERR unknown command 'NOSUCH', with args beginning with: '{shown}' \r\n");
        assert_eq!(reply, expected.as_str(), "{len}");
        let reply = client.cmd(["PING", &long]).await;
        if len > threshold {
            assert_eq!(
                reply, "-ERR Protocol error: argument too large\r\n",
                "{len}"
            );
        } else {
            assert_eq!(
                reply.raw.len(),
                len + format!("${len}\r\n\r\n").len(),
                "{len}"
            );
        }
        assert_eq!(client.cmd("PING").await, "+PONG\r\n", "{len}");
    }
    assert_eq!(server.memory.used(), 0);
}

/// Sends `ECHO` of `len` bytes of the pattern and checks the reply, holding neither whole.
async fn echo_streaming(client: &mut Client, len: usize) {
    let (mut read, mut write) = client.stream().split();
    let writing = async {
        write
            .write_all(format!("*2\r\n$4\r\nECHO\r\n${len}\r\n").as_bytes())
            .await
            .unwrap();
        let mut piece = vec![0; 256 * 1024];
        let mut sent = 0;
        while sent < len {
            let count = piece.len().min(len - sent);
            for (i, byte) in piece[..count].iter_mut().enumerate() {
                *byte = pattern_byte(sent + i);
            }
            write.write_all(&piece[..count]).await.unwrap();
            sent += count;
        }
        write.write_all(b"\r\n").await.unwrap();
    };
    let reading = async {
        let header = format!("${len}\r\n");
        let mut got = vec![0; header.len()];
        read.read_exact(&mut got).await.unwrap();
        assert_eq!(got, header.as_bytes());
        let mut piece = vec![0; 256 * 1024];
        let mut received = 0;
        while received < len {
            let count = piece.len().min(len - received);
            read.read_exact(&mut piece[..count]).await.unwrap();
            let intact = piece[..count]
                .iter()
                .enumerate()
                .all(|(i, byte)| *byte == pattern_byte(received + i));
            assert!(intact, "the value differs somewhere after byte {received}");
            received += count;
        }
        let mut end = [0; 2];
        read.read_exact(&mut end).await.unwrap();
        assert_eq!(&end, b"\r\n");
    };
    tokio::join!(writing, reading);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn echo_round_trips_a_value_of_many_chunks_at_the_real_sizes() {
    // The sizes vapor runs with: megabyte chunks, a megabyte threshold. 40 MB is enough to
    // cross every one of them many times, and quick.
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    echo_streaming(&mut client, 40 * 1024 * 1024 + 12_345).await;
    eventually("the value is freed", || server.memory.used() == 0).await;
}

/// Slow: about half a minute in a debug build. Run it with
/// `cargo test -p vapor-server --test it -- --ignored hundreds_of_megabytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "moves a gigabyte through the server"]
async fn hundreds_of_megabytes_round_trip_while_other_clients_are_served() {
    const LEN: usize = 512 * 1024 * 1024;
    let server = TestServer::default().await;
    let mut big = server.connect().await;
    let mut small = server.connect().await;

    // A second client pings for as long as the value is on its way in and back out.
    let (done, mut finished) = tokio::sync::oneshot::channel::<()>();
    let pinging = tokio::spawn(async move {
        let mut latencies = Vec::new();
        loop {
            let start = Instant::now();
            assert_eq!(small.cmd("PING").await, "+PONG\r\n");
            latencies.push(start.elapsed());
            tokio::select! {
                _ = &mut finished => return latencies,
                () = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
    });

    let start = Instant::now();
    let mut peak = 0;
    let transfer = echo_streaming(&mut big, LEN);
    tokio::pin!(transfer);
    loop {
        tokio::select! {
            () = &mut transfer => break,
            () = tokio::time::sleep(Duration::from_millis(5)) => {
                peak = peak.max(server.memory.used());
            }
        }
    }
    let took = start.elapsed();
    done.send(()).unwrap();
    let mut latencies = pinging.await.unwrap();
    latencies.sort();
    let worst = *latencies.last().unwrap();
    let median = latencies[latencies.len() / 2];
    let p99 = latencies[latencies.len() * 99 / 100];
    eprintln!(
        "512 MB in and back out in {took:?} ({:.0} MB/s). {} pings meanwhile: median \
         {median:?}, p99 {p99:?}, worst {worst:?}. Peak memory counted: {} MB.",
        2.0 * 512.0 / took.as_secs_f64(),
        latencies.len(),
        peak / (1024 * 1024),
    );

    // The value was counted once, whole, and never more than that and a chunk.
    assert!(peak >= LEN as u64 / 2, "the peak seen was {peak}");
    assert!(
        peak <= LEN as u64 + 2 * 1024 * 1024,
        "the peak seen was {peak}"
    );
    // Pings kept being answered promptly: nothing waits for a value to finish.
    assert!(
        latencies.len() > 100,
        "only {} pings got through",
        latencies.len()
    );
    assert!(p99 < Duration::from_millis(50), "p99 was {p99:?}");
    assert!(
        worst < Duration::from_millis(500),
        "the slowest ping took {worst:?}"
    );
    eventually("the value is freed", || server.memory.used() == 0).await;
}
