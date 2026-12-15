//! What the decoder does with each form of request, each error and each limit. The expected
//! results were checked against a real Redis 7.4 by sending it the same bytes.

use bytes::{Bytes, BytesMut};

use super::*;
use crate::testing::{Ev, drive, drive_whole};

fn ok(input: &[u8]) -> Vec<Ev> {
    let (events, error) = drive_whole(input, Limits::DEFAULT);
    assert_eq!(error, None, "input {input:?}");
    events
}

fn err(input: &[u8]) -> ProtocolError {
    err_with(input, Limits::DEFAULT)
}

fn err_with(input: &[u8], limits: Limits) -> ProtocolError {
    let (_, error) = drive_whole(input, limits);
    error.unwrap_or_else(|| panic!("no error for {input:?}"))
}

fn cmd(args: &[&[u8]]) -> Vec<Ev> {
    let mut events = vec![Ev::Start(args.len())];
    events.extend(args.iter().map(|arg| Ev::Arg(arg.to_vec())));
    events
}

/// The reply the server sends for an error.
fn reply(error: &ProtocolError) -> Vec<u8> {
    let mut out = BytesMut::new();
    error.write_reply(&mut out);
    out.to_vec()
}

#[test]
fn multibulk() {
    assert_eq!(ok(b"*1\r\n$4\r\nPING\r\n"), cmd(&[b"PING"]));
    assert_eq!(
        ok(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n*1\r\n$4\r\nPING\r\n"),
        [cmd(&[b"SET", b"k", b""]), cmd(&[b"PING"])].concat()
    );
    // Arguments are bytes, not text.
    assert_eq!(
        ok(b"*2\r\n$4\r\nECHO\r\n$4\r\n\0\r\n\xff\r\n"),
        cmd(&[b"ECHO", b"\0\r\n\xff"])
    );
}

#[test]
fn empty_commands_are_skipped() {
    let ping = cmd(&[b"PING"]);
    for prefix in [
        &b"*0\r\n"[..],
        b"*-1\r\n",
        b"*-5\r\n",
        b"\r\n",
        b"\n",
        b"  \t \r\n",
        b"\r\n\n  \r\n",
        b"*0\r\n\r\n*-1\r\n",
    ] {
        let input = [prefix, b"*1\r\n$4\r\nPING\r\n"].concat();
        assert_eq!(ok(&input), ping, "prefix {prefix:?}");
    }
    let mut decoder = RequestDecoder::new(Limits::DEFAULT);
    let mut buf = BytesMut::from(&b"*0\r\n\r\n"[..]);
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    assert!(buf.is_empty());
    assert!(decoder.is_idle());
}

#[test]
fn line_ends_like_redis() {
    // Redis ends a header line at `\r` and skips the next byte, whatever it is.
    assert_eq!(ok(b"*1\rX$4\r\nPING\r\n"), cmd(&[b"PING"]));
    assert_eq!(ok(b"*1\r\n$4\rXPING\r\n"), cmd(&[b"PING"]));
    // Nor does it check the two bytes after an argument.
    assert_eq!(
        ok(b"*1\r\n$4\r\nPINGxx*1\r\n$4\r\nPING\r\n"),
        [cmd(&[b"PING"]), cmd(&[b"PING"])].concat()
    );
}

#[test]
fn a_header_waits_for_the_byte_after_its_cr() {
    let mut decoder = RequestDecoder::new(Limits::DEFAULT);
    let mut buf = BytesMut::from(&b"*1\r"[..]);
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"*1\r");
    buf.extend_from_slice(b"\n$4\r");
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Start { argc: 1 }))
    );
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"$4\r", "an unfinished event's bytes stay put");
    buf.extend_from_slice(b"\nPING\r");
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"$4\r\nPING\r");
    buf.extend_from_slice(b"\n");
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(Bytes::from_static(b"PING"))))
    );
    assert!(buf.is_empty());
}

#[test]
fn inline() {
    assert_eq!(ok(b"PING\r\n"), cmd(&[b"PING"]));
    assert_eq!(ok(b"PING\n"), cmd(&[b"PING"]));
    assert_eq!(ok(b"SET  k\tv \r\n"), cmd(&[b"SET", b"k", b"v"]));
    // Only one `\r` before the `\n` belongs to the line end; another ends the word.
    assert_eq!(ok(b"PING\r\r\n"), cmd(&[b"PING"]));
    assert_eq!(ok(b"ECHO a\rb\r\n"), cmd(&[b"ECHO", b"a", b"b"]));
    // Any `isspace` byte is skipped before a word, but only space, tab, `\r` and `\n` end one.
    assert_eq!(ok(b"ECHO a\x0bb\r\n"), cmd(&[b"ECHO", b"a\x0bb"]));
    assert_eq!(ok(b"\x0bECHO\x0c x\r\n"), cmd(&[b"ECHO\x0c", b"x"]));
    // A `$` or `:` at the start of a line is just a word.
    assert_eq!(ok(b"$4\r\n"), cmd(&[b"$4"]));
}

#[test]
fn inline_quotes() {
    assert_eq!(
        ok(b"ECHO \"a\\x41\\x4g\\n\\q\"\r\n"),
        cmd(&[b"ECHO", b"aAx4g\nq"])
    );
    assert_eq!(
        ok(b"ECHO \"\\r\\t\\b\\a\\\\\\\"\\xfF\"\r\n"),
        cmd(&[b"ECHO", b"\r\t\x08\x07\\\"\xff"])
    );
    assert_eq!(ok(b"ECHO 'a\\'b\\n'\r\n"), cmd(&[b"ECHO", b"a'b\\n"]));
    assert_eq!(ok(b"ECHO \"\" ''\r\n"), cmd(&[b"ECHO", b"", b""]));
    assert_eq!(ok(b"ECHO \"a\rb\"\r\n"), cmd(&[b"ECHO", b"a\rb"]));
    // A quote can start partway through a word, and the word runs on inside it.
    assert_eq!(ok(b"ECHO a\"b c\"\r\n"), cmd(&[b"ECHO", b"ab c"]));
    // A closing quote may be followed by any `isspace` byte.
    assert_eq!(ok(b"ECHO \"a\"\x0b\r\n"), cmd(&[b"ECHO", b"a"]));
    assert_eq!(ok(b"ECHO 'a'\tb\r\n"), cmd(&[b"ECHO", b"a", b"b"]));
}

#[test]
fn inline_unbalanced_quotes() {
    for input in [
        &b"ECHO \"a\"b\r\n"[..],
        b"ECHO 'a'b\r\n",
        b"ECHO \"abc\r\n",
        b"ECHO 'abc\r\n",
        b"ECHO a\"b c\"d\r\n",
        b"ECHO \"\\\"\r\n",
        b"ECHO \"x\\\r\n",
        b"ECHO 'x\\'\r\n",
    ] {
        assert_eq!(err(input), ProtocolError::UnbalancedQuotes, "{input:?}");
    }
    assert_eq!(
        reply(&ProtocolError::UnbalancedQuotes),
        b"-ERR Protocol error: unbalanced quotes in request\r\n"
    );
}

#[test]
fn inline_errors_after_earlier_commands() {
    let (events, error) = drive_whole(b"PING\r\nECHO \"\r\n", Limits::DEFAULT);
    assert_eq!(events, cmd(&[b"PING"]));
    assert_eq!(error, Some(ProtocolError::UnbalancedQuotes));
}

#[test]
fn arguments_are_not_copied() {
    let mut decoder = RequestDecoder::new(Limits::DEFAULT);
    let mut buf =
        BytesMut::from(&b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\nECHO plain \"quoted\"\r\n"[..]);
    let range = buf.as_ptr_range();
    let mut args = Vec::new();
    while let Some(event) = decoder.decode(&mut buf).unwrap() {
        if let RequestEvent::Arg(arg) = event {
            args.push(arg);
        }
    }
    let inside = |arg: &Bytes| range.contains(&arg.as_ptr());
    assert_eq!(args.len(), 5);
    assert!(
        inside(&args[0]) && inside(&args[1]),
        "multibulk arguments are slices"
    );
    assert!(inside(&args[3]), "an unquoted inline word is a slice");
    assert_eq!(&args[4][..], b"quoted");
}

#[test]
fn invalid_multibulk_length() {
    for input in [
        &b"*-0\r\n"[..],
        b"*05\r\n",
        b"*+1\r\n",
        b"*\r\n",
        b"*abc\r\n",
        b"*1 \r\n",
        b"*2147483648\r\n",
        b"*99999999999999999999\r\n",
        b"*123456789012345678901\r\n",
    ] {
        assert_eq!(
            err(input),
            ProtocolError::InvalidMultibulkLength,
            "{input:?}"
        );
    }
    assert_eq!(ok(b"*2147483647\r\n"), vec![Ev::Start(2147483647)]);
    let limits = Limits {
        max_args: 3,
        ..Limits::DEFAULT
    };
    assert_eq!(drive_whole(b"*3\r\n", limits.clone()).0, vec![Ev::Start(3)]);
    assert_eq!(
        err_with(b"*4\r\n", limits),
        ProtocolError::InvalidMultibulkLength
    );
    let unlimited = Limits {
        max_args: usize::MAX,
        ..Limits::DEFAULT
    };
    assert_eq!(
        drive_whole(b"*3\r\n", unlimited.clone()).0,
        vec![Ev::Start(3)]
    );
    assert_eq!(
        err_with(b"*2147483648\r\n", unlimited),
        ProtocolError::InvalidMultibulkLength
    );
    assert_eq!(
        reply(&ProtocolError::InvalidMultibulkLength),
        b"-ERR Protocol error: invalid multibulk length\r\n"
    );
}

#[test]
fn invalid_bulk_length() {
    for header in [
        &b"$-1"[..],
        b"$-5",
        b"$abc",
        b"$",
        b"$01",
        b"$+1",
        b"$1 ",
        b"$9223372036854775808",
    ] {
        let input = [b"*1\r\n", header, b"\r\n"].concat();
        assert_eq!(err(&input), ProtocolError::InvalidBulkLength, "{header:?}");
    }
    let limits = Limits {
        max_bulk_len: 4,
        ..Limits::DEFAULT
    };
    assert_eq!(
        drive_whole(b"*1\r\n$4\r\nPING\r\n", limits.clone()).0,
        cmd(&[b"PING"])
    );
    assert_eq!(
        err_with(b"*1\r\n$5\r\n", limits),
        ProtocolError::InvalidBulkLength
    );
    assert_eq!(
        reply(&ProtocolError::InvalidBulkLength),
        b"-ERR Protocol error: invalid bulk length\r\n"
    );
}

#[test]
fn expected_dollar() {
    assert_eq!(err(b"*1\r\nX4\r\n"), ProtocolError::ExpectedDollar(b'X'));
    assert_eq!(err(b"*1\r\n:4\r\n"), ProtocolError::ExpectedDollar(b':'));
    assert_eq!(err(b"*1\r\n\r\n"), ProtocolError::ExpectedDollar(b'\r'));
    assert_eq!(err(b"*1\r\n\n\r\n"), ProtocolError::ExpectedDollar(b'\n'));
    assert_eq!(err(b"*1\r\n\xff4\r\n"), ProtocolError::ExpectedDollar(0xff));
    // Redis waits for the whole line before it looks at the first byte.
    assert_eq!(drive_whole(b"*1\r\nX", Limits::DEFAULT).1, None);

    assert_eq!(
        reply(&ProtocolError::ExpectedDollar(b':')),
        b"-ERR Protocol error: expected '$', got ':'\r\n"
    );
    // A line break can't go in an error, so it's a space; any other byte goes as it is.
    assert_eq!(
        reply(&ProtocolError::ExpectedDollar(b'\r')),
        b"-ERR Protocol error: expected '$', got ' '\r\n"
    );
    assert_eq!(
        reply(&ProtocolError::ExpectedDollar(b'\n')),
        b"-ERR Protocol error: expected '$', got ' '\r\n"
    );
    assert_eq!(
        reply(&ProtocolError::ExpectedDollar(0xff)),
        b"-ERR Protocol error: expected '$', got '\xff'\r\n"
    );
    assert_eq!(
        ProtocolError::ExpectedDollar(b'\n').to_string(),
        "expected '$', got ' '"
    );
}

#[test]
fn errors_come_after_earlier_commands() {
    let (events, error) = drive_whole(
        b"*1\r\n$4\r\nPING\r\n*1\r\nX\r\n*1\r\n$4\r\nPING\r\n",
        Limits::DEFAULT,
    );
    assert_eq!(events, [cmd(&[b"PING"]), vec![Ev::Start(1)]].concat());
    assert_eq!(error, Some(ProtocolError::ExpectedDollar(b'X')));
}

#[test]
fn lines_too_long() {
    let max = Limits::DEFAULT.max_inline_len;
    // Redis errs only once more than 64 KiB is waiting with no line end.
    let mut ones = vec![b'1'; max - 1];
    let mut count = [&b"*"[..], &ones].concat();
    assert_eq!(drive_whole(&count, Limits::DEFAULT).1, None);
    count.push(b'1');
    assert_eq!(
        drive_whole(&count, Limits::DEFAULT).1,
        Some(ProtocolError::TooBigMultibulkCount)
    );

    let mut bulk = [&b"*1\r\n$"[..], &ones].concat();
    assert_eq!(drive_whole(&bulk, Limits::DEFAULT).1, None);
    bulk.push(b'1');
    assert_eq!(
        drive_whole(&bulk, Limits::DEFAULT).1,
        Some(ProtocolError::TooBigBulkCount)
    );

    ones.push(b'P');
    assert_eq!(drive_whole(&ones, Limits::DEFAULT).1, None);
    ones.push(b'P');
    assert_eq!(
        drive_whole(&ones, Limits::DEFAULT).1,
        Some(ProtocolError::TooBigInlineRequest)
    );

    // A line that's whole when it's read isn't too long, however long it is: it just isn't a
    // number.
    let long = [&b"*1\r\n$"[..], &[b'1'; 30], b"\r\n"].concat();
    assert_eq!(err(&long), ProtocolError::InvalidBulkLength);

    let limits = Limits {
        max_inline_len: 8,
        ..Limits::DEFAULT
    };
    assert_eq!(
        err_with(b"PING 1234", limits.clone()),
        ProtocolError::TooBigInlineRequest
    );
    assert_eq!(drive_whole(b"PING 123", limits).1, None);

    for (error, text) in [
        (
            ProtocolError::TooBigMultibulkCount,
            "too big mbulk count string",
        ),
        (ProtocolError::TooBigBulkCount, "too big bulk count string"),
        (ProtocolError::TooBigInlineRequest, "too big inline request"),
    ] {
        assert_eq!(
            reply(&error),
            format!("-ERR Protocol error: {text}\r\n").as_bytes()
        );
    }
}

#[test]
fn a_nul_hides_the_line_end() {
    // Redis finds line ends with `strchr`, which stops at a NUL, so the line never ends and the
    // connection waits until it's too long.
    for input in [
        &b"*1\0\r\n$4\r\nPING\r\n"[..],
        b"PING\0\r\n",
        b"*1\r\n$4\0\r\nPING\r\n",
    ] {
        let (_, error) = drive_whole(input, Limits::DEFAULT);
        assert_eq!(error, None, "{input:?}");
        let long = [input, &vec![b'\n'; 70_000]].concat();
        assert!(drive_whole(&long, Limits::DEFAULT).1.is_some(), "{input:?}");
    }
    let mut decoder = RequestDecoder::new(Limits::DEFAULT);
    let mut buf = BytesMut::from(&b"PING\0\r\n"[..]);
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    buf.extend_from_slice(&[b'\n'; 65_530]);
    assert_eq!(
        decoder.decode(&mut buf),
        Err(ProtocolError::TooBigInlineRequest)
    );
}

#[test]
fn unauthenticated() {
    let limits = Limits::UNAUTHENTICATED;
    assert_eq!(drive_whole(b"*10\r\n", limits.clone()).1, None);
    assert_eq!(
        err_with(b"*11\r\n", limits.clone()),
        ProtocolError::UnauthenticatedMultibulkLength
    );
    assert_eq!(drive_whole(b"*1\r\n$16384\r\n", limits.clone()).1, None);
    assert_eq!(
        err_with(b"*1\r\n$16385\r\n", limits.clone()),
        ProtocolError::UnauthenticatedBulkLength
    );
    // The ordinary checks come first.
    assert_eq!(
        err_with(b"*2147483648\r\n", limits.clone()),
        ProtocolError::InvalidMultibulkLength
    );
    assert_eq!(
        err_with(b"*1\r\n$-1\r\n", limits.clone()),
        ProtocolError::InvalidBulkLength
    );
    // Inline commands aren't limited this way.
    let long = [
        &b"PING "[..],
        &[b'x'; 30_000],
        b" a b c d e f g h i j k\r\n",
    ]
    .concat();
    let (events, error) = drive_whole(&long, limits);
    assert_eq!(error, None);
    assert_eq!(events[0], Ev::Start(13));

    assert_eq!(
        reply(&ProtocolError::UnauthenticatedMultibulkLength),
        b"-ERR Protocol error: unauthenticated multibulk length\r\n"
    );
    assert_eq!(
        reply(&ProtocolError::UnauthenticatedBulkLength),
        b"-ERR Protocol error: unauthenticated bulk length\r\n"
    );
}

#[test]
fn set_limits_between_commands() {
    let mut decoder = RequestDecoder::new(Limits::UNAUTHENTICATED);
    let mut buf = BytesMut::from(&b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n*11\r\n"[..]);
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Start { argc: 2 }))
    );
    assert!(!decoder.is_idle());
    assert!(matches!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(_)))
    ));
    assert!(matches!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(_)))
    ));
    assert!(decoder.is_idle());
    decoder.set_limits(Limits::DEFAULT);
    assert_eq!(decoder.limits(), &Limits::DEFAULT);
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Start { argc: 11 }))
    );
}

#[test]
fn large_arguments() {
    let limits = Limits {
        large_arg_threshold: 4,
        ..Limits::DEFAULT
    };
    let mut decoder = RequestDecoder::new(limits);
    let mut buf = BytesMut::from(&b"*3\r\n$3\r\nSET\r\n$4\r\nfour\r\n$10\r\n0123"[..]);
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Start { argc: 3 }))
    );
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(Bytes::from_static(b"SET"))))
    );
    // At the threshold an argument is still an ordinary one.
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(Bytes::from_static(b"four"))))
    );
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::LargeArg { len: 10 }))
    );
    // The header is consumed and the payload left for the caller.
    assert_eq!(&buf[..], b"0123");
    assert!(!decoder.is_idle());
    buf.clear();
    // The caller reads the other 6 bytes from the socket; the next read brings the CRLF and the
    // next command. Like Redis, the decoder takes the two bytes after the payload on trust.
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    buf.extend_from_slice(b"X");
    assert_eq!(decoder.decode(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"X");
    buf.extend_from_slice(b"Y*1\r\n$4\r\nPING\r\n");
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Start { argc: 1 }))
    );
    assert_eq!(
        decoder.decode(&mut buf),
        Ok(Some(RequestEvent::Arg(Bytes::from_static(b"PING"))))
    );
    assert!(decoder.is_idle());
}

#[test]
fn a_large_argument_in_the_middle() {
    let limits = Limits {
        large_arg_threshold: 2,
        ..Limits::DEFAULT
    };
    let input = b"*3\r\n$3\r\nSET\r\n$5\r\nvalue\r\n$2\r\nEX\r\n";
    let (events, error) = drive_whole(input, limits);
    assert_eq!(error, None);
    assert_eq!(
        events,
        [
            Ev::Start(3),
            Ev::Large(b"SET".to_vec()),
            Ev::Large(b"value".to_vec()),
            Ev::Arg(b"EX".to_vec()),
        ]
    );
}

#[test]
fn inline_arguments_are_never_large() {
    let limits = Limits {
        large_arg_threshold: 2,
        ..Limits::DEFAULT
    };
    assert_eq!(
        drive_whole(b"ECHO hello\r\n", limits).0,
        cmd(&[b"ECHO", b"hello"])
    );
}

#[test]
fn split_anywhere() {
    let limits = Limits {
        large_arg_threshold: 3,
        ..Limits::DEFAULT
    };
    let input: &[u8] =
        b"*0\r\n*2\r\n$4\r\nECHO\r\n$6\r\nhello!\r\n\r\nECHO \"a b\" c\r\n*1\r\n$2\r\nhi\r\n";
    let whole = drive_whole(input, limits.clone());
    assert_eq!(whole.1, None);
    for i in 0..=input.len() {
        for j in i..=input.len() {
            let chunks = [&input[..i], &input[i..j], &input[j..]];
            assert_eq!(
                drive(&chunks, limits.clone()),
                whole,
                "split at {i} and {j}"
            );
        }
    }
}

#[test]
fn not_quadratic() {
    // Fed a byte at a time, a long argument and a long inline line each cost time in proportion
    // to their length. Were each call to rescan from the start, these would take minutes.
    let big = vec![b'x'; 1 << 20];
    let mut multibulk = b"*2\r\n$4\r\nECHO\r\n$1048576\r\n".to_vec();
    multibulk.extend_from_slice(&big);
    multibulk.extend_from_slice(b"\r\n");
    let limits = Limits {
        large_arg_threshold: 2 << 20,
        ..Limits::DEFAULT
    };
    let chunks: Vec<&[u8]> = multibulk.chunks(1).collect();
    let (events, error) = drive(&chunks, limits);
    assert_eq!(error, None);
    assert_eq!(
        events,
        [Ev::Start(2), Ev::Arg(b"ECHO".to_vec()), Ev::Arg(big)]
    );

    let mut inline = b"ECHO ".to_vec();
    inline.extend_from_slice(&[b'y'; 60_000]);
    inline.extend_from_slice(b"\r\n");
    let chunks: Vec<&[u8]> = inline.chunks(1).collect();
    let (events, error) = drive(&chunks, Limits::DEFAULT);
    assert_eq!(error, None);
    assert_eq!(events.len(), 3);
}

#[test]
fn string2ll_matches_redis() {
    for (text, value) in [
        (&b"0"[..], Some(0)),
        (b"1", Some(1)),
        (b"-1", Some(-1)),
        (b"9223372036854775807", Some(i64::MAX)),
        (b"-9223372036854775808", Some(i64::MIN)),
        (b"9223372036854775808", None),
        (b"-9223372036854775809", None),
        (b"18446744073709551616", None),
        (b"", None),
        (b"-", None),
        (b"-0", None),
        (b"00", None),
        (b"01", None),
        (b"+1", None),
        (b" 1", None),
        (b"1 ", None),
        (b"1a", None),
        (b"000000000000000000001", None),
    ] {
        assert_eq!(string2ll(text), value, "{text:?}");
    }
}
