//! Property tests across the crate: splitting input, hostile input, and round trips between the
//! encoder and the client-side decoder.

use bytes::BytesMut;
use proptest::prelude::*;

use crate::testing::{Ev, drive, drive_whole};
use crate::{Limits, Protocol, RequestDecoder, Value, decode_value, encode, encode_command};

/// One command as written on the wire, and the events it should come out as.
#[derive(Clone, Debug)]
struct Written {
    bytes: Vec<u8>,
    args: Vec<Vec<u8>>,
    /// Whether it's a RESP array (whose long arguments are large) or an inline command (whose
    /// arguments never are).
    multibulk: bool,
}

fn multibulk_command() -> impl Strategy<Value = Written> {
    prop::collection::vec(prop::collection::vec(any::<u8>(), 0..24), 1..5).prop_map(|args| {
        let mut out = BytesMut::new();
        encode_command(&args, &mut out);
        Written {
            bytes: out.to_vec(),
            args,
            multibulk: true,
        }
    })
}

/// An inline word: how it's written, and the argument it stands for.
fn inline_word() -> impl Strategy<Value = (Vec<u8>, Vec<u8>)> {
    prop_oneof![
        "[a-zA-Z0-9$*:_.-]{1,8}".prop_map(|w| (w.clone().into_bytes(), w.into_bytes())),
        // Any bytes at all, each written as an escape.
        prop::collection::vec(any::<u8>(), 0..8).prop_map(|arg| {
            let mut word = b"\"".to_vec();
            for byte in &arg {
                word.extend_from_slice(format!("\\x{byte:02x}").as_bytes());
            }
            word.push(b'"');
            (word, arg)
        }),
        // In single quotes only `\'` is an escape.
        "[a-z \t\"']{0,8}".prop_map(|text| {
            let mut word = b"'".to_vec();
            for &byte in text.as_bytes() {
                if byte == b'\'' {
                    word.push(b'\\');
                }
                word.push(byte);
            }
            word.push(b'\'');
            (word, text.into_bytes())
        }),
        "[a-z \t'\r\n]{0,8}".prop_map(|text| {
            let mut word = b"\"".to_vec();
            for &byte in text.as_bytes() {
                match byte {
                    b'\r' => word.extend_from_slice(b"\\r"),
                    b'\n' => word.extend_from_slice(b"\\n"),
                    other => word.push(other),
                }
            }
            word.push(b'"');
            (word, text.into_bytes())
        }),
    ]
}

fn inline_command() -> impl Strategy<Value = Written> {
    (
        prop::collection::vec((inline_word(), "[ \t]{1,3}"), 1..5),
        "[ \t]{0,2}",
        prop_oneof![Just("\r\n"), Just("\n")],
    )
        .prop_filter("a line can't start with *", |(words, lead, _)| {
            !lead.is_empty() || words[0].0.0.first() != Some(&b'*')
        })
        .prop_map(|(words, lead, end)| {
            let mut bytes = lead.into_bytes();
            let mut args = Vec::new();
            for (i, ((word, arg), gap)) in words.into_iter().enumerate() {
                if i > 0 {
                    bytes.extend_from_slice(gap.as_bytes());
                }
                bytes.extend_from_slice(&word);
                args.push(arg);
            }
            bytes.extend_from_slice(end.as_bytes());
            Written {
                bytes,
                args,
                multibulk: false,
            }
        })
}

fn empty_command() -> impl Strategy<Value = Written> {
    prop_oneof![
        Just(&b"*0\r\n"[..]),
        Just(&b"*-1\r\n"[..]),
        Just(&b"\r\n"[..]),
        Just(&b"\n"[..]),
        Just(&b" \t \r\n"[..]),
    ]
    .prop_map(|bytes| Written {
        bytes: bytes.to_vec(),
        args: vec![],
        multibulk: true,
    })
}

fn stream() -> impl Strategy<Value = Vec<Written>> {
    prop::collection::vec(
        prop_oneof![
            4 => multibulk_command(),
            3 => inline_command(),
            1 => empty_command(),
        ],
        0..8,
    )
}

fn expected(commands: &[Written], threshold: usize) -> Vec<Ev> {
    let mut events = Vec::new();
    for command in commands {
        if command.args.is_empty() {
            continue;
        }
        events.push(Ev::Start(command.args.len()));
        for arg in &command.args {
            events.push(if command.multibulk && arg.len() > threshold {
                Ev::Large(arg.clone())
            } else {
                Ev::Arg(arg.clone())
            });
        }
    }
    events
}

/// Cuts `input` at the given points (each taken modulo its length).
fn split<'a>(input: &'a [u8], cuts: &[usize]) -> Vec<&'a [u8]> {
    let mut cuts: Vec<usize> = cuts.iter().map(|c| c % (input.len() + 1)).collect();
    cuts.sort_unstable();
    let mut chunks = Vec::new();
    let mut start = 0;
    for cut in cuts {
        chunks.push(&input[start..cut]);
        start = cut;
    }
    chunks.push(&input[start..]);
    chunks
}

/// Bytes that look enough like requests and replies to get past the first check.
fn hostile_bytes() -> impl Strategy<Value = Vec<u8>> {
    let token = prop_oneof![
        Just(b"*".to_vec()),
        Just(b"$".to_vec()),
        Just(b"\r\n".to_vec()),
        Just(b"\r".to_vec()),
        Just(b"\n".to_vec()),
        Just(b"\0".to_vec()),
        Just(b"-1".to_vec()),
        Just(b"?".to_vec()),
        Just(b"\"".to_vec()),
        Just(b"'".to_vec()),
        Just(b"\\x".to_vec()),
        Just(b" ".to_vec()),
        Just(b";".to_vec()),
        Just(b".".to_vec()),
        "[0-9]{1,3}".prop_map(String::into_bytes),
        prop::sample::select(&b"+-:$*_,#(!=%~>|"[..]).prop_map(|b| vec![b]),
        prop::collection::vec(any::<u8>(), 1..4),
    ];
    prop::collection::vec(token, 0..64).prop_map(|tokens| tokens.concat())
}

fn any_limits() -> impl Strategy<Value = Limits> {
    (0usize..16, 0u64..64, 0usize..8, 1usize..48, any::<bool>()).prop_map(
        |(large_arg_threshold, max_bulk_len, max_args, max_inline_len, unauthenticated)| Limits {
            large_arg_threshold,
            max_bulk_len,
            max_args,
            max_inline_len,
            unauthenticated,
        },
    )
}

/// A reply as a server writes it, with the `encode` functions.
#[derive(Clone, Debug)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    NullArray,
    Double(f64),
    Boolean(bool),
    Verbatim([u8; 3], Vec<u8>),
    BigNumber(String),
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    Push(Vec<Reply>),
}

fn reply() -> impl Strategy<Value = Reply> {
    let leaf = prop_oneof![
        "[^\r\n]{0,12}".prop_map(Reply::Simple),
        "[^\r\n]{0,12}".prop_map(Reply::Error),
        any::<i64>().prop_map(Reply::Integer),
        prop::collection::vec(any::<u8>(), 0..24).prop_map(Reply::Bulk),
        Just(Reply::Null),
        Just(Reply::NullArray),
        prop_oneof![
            any::<f64>(),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(-0.0)
        ]
        .prop_map(Reply::Double),
        any::<bool>().prop_map(Reply::Boolean),
        ("[a-z]{3}", prop::collection::vec(any::<u8>(), 0..24)).prop_map(|(format, text)| {
            let format = format.as_bytes();
            Reply::Verbatim([format[0], format[1], format[2]], text)
        }),
        "-?[0-9]{1,40}".prop_map(Reply::BigNumber),
    ];
    leaf.prop_recursive(4, 32, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(Reply::Array),
            prop::collection::vec((inner.clone(), inner.clone()), 0..4).prop_map(Reply::Map),
            prop::collection::vec(inner.clone(), 0..6).prop_map(Reply::Set),
            prop::collection::vec(inner, 0..6).prop_map(Reply::Push),
        ]
    })
}

fn write(reply: &Reply, out: &mut BytesMut, protocol: Protocol) {
    match reply {
        Reply::Simple(text) => encode::simple_string(out, text),
        Reply::Error(text) => encode::error(out, text),
        Reply::Integer(n) => encode::integer(out, *n),
        Reply::Bulk(data) => encode::bulk_string(out, data),
        Reply::Null => encode::null(out, protocol),
        Reply::NullArray => encode::null_array(out, protocol),
        Reply::Double(d) => encode::double(out, *d, protocol),
        Reply::Boolean(b) => encode::boolean(out, *b, protocol),
        Reply::Verbatim(format, text) => encode::verbatim_string(out, *format, text, protocol),
        Reply::BigNumber(digits) => encode::big_number(out, digits, protocol),
        Reply::Array(items) => {
            encode::array_header(out, items.len());
            items.iter().for_each(|item| write(item, out, protocol));
        }
        Reply::Map(pairs) => {
            encode::map_header(out, pairs.len(), protocol);
            for (key, value) in pairs {
                write(key, out, protocol);
                write(value, out, protocol);
            }
        }
        Reply::Set(items) => {
            encode::set_header(out, items.len(), protocol);
            items.iter().for_each(|item| write(item, out, protocol));
        }
        Reply::Push(items) => {
            // RESP2 has no push type; Redis sends an array in its place.
            match protocol {
                Protocol::Resp2 => encode::array_header(out, items.len()),
                Protocol::Resp3 => encode::push_header(out, items.len()),
            }
            items.iter().for_each(|item| write(item, out, protocol));
        }
    }
}

/// Checks that `value` is what a client should read for `reply` in `protocol`.
fn check(reply: &Reply, value: &Value, protocol: Protocol) {
    let resp3 = protocol == Protocol::Resp3;
    let items = |items: &[Reply], got: &[Value]| {
        assert_eq!(items.len(), got.len());
        for (item, got) in items.iter().zip(got) {
            check(item, got, protocol);
        }
    };
    match (reply, value) {
        (Reply::Simple(text), Value::SimpleString(got)) => assert_eq!(text.as_bytes(), &got[..]),
        (Reply::Error(text), Value::Error(got)) => assert_eq!(text.as_bytes(), &got[..]),
        (Reply::Integer(n), Value::Integer(got)) => assert_eq!(n, got),
        (Reply::Bulk(data), Value::BulkString(got)) => assert_eq!(&data[..], &got[..]),
        (Reply::Null | Reply::NullArray, Value::Null) => {}
        (Reply::Double(d), Value::Double(got)) if resp3 => {
            assert!(d.to_bits() == got.to_bits() || d.is_nan() && got.is_nan());
        }
        (Reply::Double(d), Value::BulkString(text)) if !resp3 => {
            let got: f64 = std::str::from_utf8(text).unwrap().parse().unwrap();
            assert!(d.to_bits() == got.to_bits() || d.is_nan() && got.is_nan());
        }
        (Reply::Boolean(b), Value::Boolean(got)) if resp3 => assert_eq!(b, got),
        (Reply::Boolean(b), Value::Integer(got)) if !resp3 => assert_eq!(i64::from(*b), *got),
        (Reply::Verbatim(format, text), Value::VerbatimString { format: f, text: t }) if resp3 => {
            assert_eq!(format, f);
            assert_eq!(&text[..], &t[..]);
        }
        (Reply::Verbatim(_, text), Value::BulkString(got)) if !resp3 => {
            assert_eq!(&text[..], &got[..])
        }
        (Reply::BigNumber(digits), Value::BigNumber(got)) if resp3 => {
            assert_eq!(digits.as_bytes(), &got[..])
        }
        (Reply::BigNumber(digits), Value::BulkString(got)) if !resp3 => {
            assert_eq!(digits.as_bytes(), &got[..])
        }
        (Reply::Array(expected), Value::Array(got)) => items(expected, got),
        (Reply::Set(expected), Value::Set(got)) if resp3 => items(expected, got),
        (Reply::Push(expected), Value::Push(got)) if resp3 => items(expected, got),
        (Reply::Set(expected) | Reply::Push(expected), Value::Array(got)) if !resp3 => {
            items(expected, got)
        }
        (Reply::Map(pairs), Value::Map(got)) if resp3 => {
            assert_eq!(pairs.len(), got.len());
            for ((key, value), (k, v)) in pairs.iter().zip(got) {
                check(key, k, protocol);
                check(value, v, protocol);
            }
        }
        (Reply::Map(pairs), Value::Array(got)) if !resp3 => {
            assert_eq!(pairs.len() * 2, got.len());
            for ((key, value), kv) in pairs.iter().zip(got.chunks(2)) {
                check(key, &kv[0], protocol);
                check(value, &kv[1], protocol);
            }
        }
        _ => panic!("{reply:?} read back as {value:?} in {protocol:?}"),
    }
}

proptest! {
    #[test]
    fn any_split_gives_the_same_events(
        commands in stream(),
        threshold in 0usize..12,
        cuts in prop::collection::vec(any::<usize>(), 0..6),
    ) {
        let input: Vec<u8> = commands.iter().flat_map(|c| c.bytes.clone()).collect();
        let limits = Limits { large_arg_threshold: threshold, ..Limits::DEFAULT };
        let expected = expected(&commands, threshold);
        prop_assert_eq!(drive_whole(&input, limits.clone()), (expected.clone(), None));
        prop_assert_eq!(drive(&split(&input, &cuts), limits), (expected, None));
    }

    #[test]
    fn byte_at_a_time_gives_the_same_events(commands in stream(), threshold in 0usize..12) {
        let input: Vec<u8> = commands.iter().flat_map(|c| c.bytes.clone()).collect();
        let limits = Limits { large_arg_threshold: threshold, ..Limits::DEFAULT };
        let chunks: Vec<&[u8]> = input.chunks(1).collect();
        prop_assert_eq!(drive(&chunks, limits), (expected(&commands, threshold), None));
    }

    #[test]
    fn hostile_requests_never_panic(
        input in prop_oneof![hostile_bytes(), prop::collection::vec(any::<u8>(), 0..256)],
        limits in any_limits(),
        cuts in prop::collection::vec(any::<usize>(), 0..4),
    ) {
        drive(&split(&input, &cuts), limits.clone());
        drive_whole(&input, Limits::DEFAULT);
        drive_whole(&input, limits);
    }

    #[test]
    fn hostile_replies_never_panic(
        input in prop_oneof![hostile_bytes(), prop::collection::vec(any::<u8>(), 0..256)],
    ) {
        let mut buf = BytesMut::from(&input[..]);
        loop {
            let before = buf.clone();
            match decode_value(&mut buf) {
                Ok(Some(_)) => prop_assert!(buf.len() < before.len()),
                Ok(None) => {
                    prop_assert_eq!(&buf[..], &before[..]);
                    break;
                }
                Err(_) => break,
            }
        }
    }

    #[test]
    fn commands_decode_to_their_arguments(
        args in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..8),
    ) {
        let mut out = BytesMut::new();
        encode_command(&args, &mut out);
        let mut decoder = RequestDecoder::new(Limits::DEFAULT);
        let mut events = Vec::new();
        while let Some(event) = decoder.decode(&mut out).unwrap() {
            events.push(event);
        }
        prop_assert!(out.is_empty());
        prop_assert!(decoder.is_idle());
        let mut want = vec![crate::RequestEvent::Start { argc: args.len() }];
        want.extend(args.into_iter().map(|arg| crate::RequestEvent::Arg(arg.into())));
        prop_assert_eq!(events, want);
    }

    #[test]
    fn replies_read_back(reply in reply(), resp3 in any::<bool>(), cut in any::<usize>()) {
        let protocol = if resp3 { Protocol::Resp3 } else { Protocol::Resp2 };
        let mut out = BytesMut::new();
        write(&reply, &mut out, protocol);
        let whole = out.clone();

        // Any strict prefix is incomplete, and nothing of it is consumed.
        let cut = cut % whole.len();
        let mut prefix = BytesMut::from(&whole[..cut]);
        prop_assert_eq!(decode_value(&mut prefix), Ok(None));
        prop_assert_eq!(&prefix[..], &whole[..cut]);

        let value = decode_value(&mut out).unwrap().expect("a whole reply");
        prop_assert!(out.is_empty());
        check(&reply, &value, protocol);
    }
}
