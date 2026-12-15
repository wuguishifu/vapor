//! What each function writes, in each protocol. Expected bytes are what Redis 7.4 sends.

use bytes::BytesMut;

use super::*;
use crate::Protocol::{Resp2, Resp3};

fn written(f: impl FnOnce(&mut BytesMut)) -> Vec<u8> {
    let mut out = BytesMut::new();
    // Appends, never overwrites.
    out.extend_from_slice(b"before");
    f(&mut out);
    assert_eq!(&out[..6], b"before");
    out[6..].to_vec()
}

fn both(f: impl Fn(&mut BytesMut, Protocol)) -> (Vec<u8>, Vec<u8>) {
    (written(|out| f(out, Resp2)), written(|out| f(out, Resp3)))
}

#[test]
fn simple_strings() {
    assert_eq!(written(|out| simple_string(out, "OK")), b"+OK\r\n");
    assert_eq!(written(|out| simple_string(out, "")), b"+\r\n");
}

#[test]
fn errors() {
    assert_eq!(
        written(|out| error(out, "ERR unknown command")),
        b"-ERR unknown command\r\n"
    );
    assert_eq!(
        written(|out| error(out, "ERR unknown command 'a\r\nb\n'")),
        b"-ERR unknown command 'a  b '\r\n"
    );
}

#[test]
fn integers() {
    for (n, text) in [
        (0, &b":0\r\n"[..]),
        (1, b":1\r\n"),
        (-1, b":-1\r\n"),
        (9, b":9\r\n"),
        (10, b":10\r\n"),
        (99, b":99\r\n"),
        (100, b":100\r\n"),
        (-1234567, b":-1234567\r\n"),
        (i64::MAX, b":9223372036854775807\r\n"),
        (i64::MIN, b":-9223372036854775808\r\n"),
    ] {
        assert_eq!(written(|out| integer(out, n)), text);
    }
}

#[test]
fn bulk_strings() {
    assert_eq!(written(|out| bulk_string(out, b"foo")), b"$3\r\nfoo\r\n");
    assert_eq!(written(|out| bulk_string(out, b"")), b"$0\r\n\r\n");
    assert_eq!(
        written(|out| bulk_string(out, b"a\r\nb")),
        b"$4\r\na\r\nb\r\n"
    );
    assert_eq!(written(|out| bulk_header(out, 0)), b"$0\r\n");
    assert_eq!(
        written(|out| bulk_header(out, u64::MAX)),
        b"$18446744073709551615\r\n"
    );
    let big = vec![7u8; 12345];
    let out = written(|out| bulk_string(out, &big));
    assert_eq!(&out[..8], b"$12345\r\n");
    assert_eq!(&out[8..8 + 12345], &big[..]);
    assert_eq!(&out[8 + 12345..], b"\r\n");
}

#[test]
fn nulls() {
    assert_eq!(both(null), (b"$-1\r\n".to_vec(), b"_\r\n".to_vec()));
    assert_eq!(both(null_array), (b"*-1\r\n".to_vec(), b"_\r\n".to_vec()));
}

#[test]
fn aggregate_headers() {
    assert_eq!(written(|out| array_header(out, 0)), b"*0\r\n");
    assert_eq!(written(|out| array_header(out, 3)), b"*3\r\n");
    assert_eq!(
        both(|out, p| map_header(out, 3, p)),
        (b"*6\r\n".to_vec(), b"%3\r\n".to_vec())
    );
    assert_eq!(
        both(|out, p| map_header(out, 0, p)),
        (b"*0\r\n".to_vec(), b"%0\r\n".to_vec())
    );
    assert_eq!(
        both(|out, p| set_header(out, 2, p)),
        (b"*2\r\n".to_vec(), b"~2\r\n".to_vec())
    );
    assert_eq!(written(|out| push_header(out, 3)), b">3\r\n");
}

#[test]
fn booleans() {
    assert_eq!(
        both(|out, p| boolean(out, true, p)),
        (b":1\r\n".to_vec(), b"#t\r\n".to_vec())
    );
    assert_eq!(
        both(|out, p| boolean(out, false, p)),
        (b":0\r\n".to_vec(), b"#f\r\n".to_vec())
    );
}

#[test]
fn verbatim_strings() {
    assert_eq!(
        both(|out, p| verbatim_string(out, *b"txt", b"Some string", p)),
        (
            b"$11\r\nSome string\r\n".to_vec(),
            b"=15\r\ntxt:Some string\r\n".to_vec()
        )
    );
    assert_eq!(
        both(|out, p| verbatim_string(out, *b"mkd", b"", p)),
        (b"$0\r\n\r\n".to_vec(), b"=4\r\nmkd:\r\n".to_vec())
    );
}

#[test]
fn big_numbers() {
    assert_eq!(
        both(|out, p| big_number(out, "3492890328409238509324850943850943825024385", p)),
        (
            b"$43\r\n3492890328409238509324850943850943825024385\r\n".to_vec(),
            b"(3492890328409238509324850943850943825024385\r\n".to_vec()
        )
    );
    assert_eq!(
        both(|out, p| big_number(out, "-1", p)),
        (b"$2\r\n-1\r\n".to_vec(), b"(-1\r\n".to_vec())
    );
}

/// Doubles and what Redis 7.4 sent for them (as a `ZSCORE`), in both protocols.
const DOUBLES: &[(f64, &str)] = &[
    (1.5, "1.5"),
    (0.1, "0.1"),
    (3.0, "3"),
    (-2.0, "-2"),
    (123.456, "123.456"),
    (0.0001, "0.0001"),
    (0.00001, "0.00001"),
    (0.000001, "0.000001"),
    (1e-7, "1e-7"),
    (1e16, "10000000000000000"),
    (1e17, "100000000000000000"),
    (1e20, "1e+20"),
    (1e21, "1e+21"),
    (1e300, "1e+300"),
    (5e-324, "5e-324"),
    (123456789.123, "123456789.123"),
    (1234567.0000001, "1.2345670000001e+6"),
    (37283.16, "37283.16"),
    (4611686018427387904.0, "4611686018427387904"),
    (9223372036854775808.0, "9223372036854776000"),
    (-4611686018427389952.0, "-4611686018427390000"),
    (12345678901234567890123.0, "12345678901234568000000"),
    (f64::INFINITY, "inf"),
    (f64::NEG_INFINITY, "-inf"),
    (0.0, "0"),
];

/// Doubles where Redis's Grisu2 doesn't give the shortest form (about one in a thousand), as
/// Redis 7.4 sent them, and the shortest form Rust would write instead.
const GRISU2_QUIRKS: &[(u64, &str, &str)] = &[
    (
        0x40bf9de666666667,
        "8093.9000000000005",
        "8093.900000000001",
    ),
    (
        0x7953a0dc0d3db461,
        "2.7183163742986588e+276",
        "2.718316374298659e+276",
    ),
    (
        0xeb2c8214b71d9be1,
        "-1.8305252769034021e+208",
        "-1.830525276903402e+208",
    ),
    (
        0x10e3e24c62eabce7,
        "2.6229895340205036e-227",
        "2.6229895340205037e-227",
    ),
    (
        0x431cc0e504921fcd,
        "2023347301156851.3",
        "2023347301156851.2",
    ),
];

fn double_text(d: f64) -> String {
    let resp3 = written(|out| double(out, d, Resp3));
    let text = String::from_utf8(resp3[1..resp3.len() - 2].to_vec()).unwrap();
    assert_eq!(
        written(|out| double(out, d, Resp2)),
        format!("${}\r\n{text}\r\n", text.len()).as_bytes(),
        "RESP2 sends the same text as a bulk string"
    );
    text
}

#[test]
fn doubles() {
    for &(d, text) in DOUBLES {
        assert_eq!(double_text(d), text, "{d:?}");
    }
    assert_eq!(written(|out| double(out, 1.5, Resp3)), b",1.5\r\n");
    assert_eq!(written(|out| double(out, 1.5, Resp2)), b"$3\r\n1.5\r\n");
    assert_eq!(double_text(f64::NAN), "nan");
    assert_eq!(double_text(-0.0), "-0");
}

#[test]
fn doubles_keep_grisu2_quirks() {
    for &(bits, redis, shortest) in GRISU2_QUIRKS {
        let d = f64::from_bits(bits);
        assert_eq!(double_text(d), redis);
        assert_eq!(
            redis.parse::<f64>().unwrap(),
            d,
            "still reads back the same"
        );
        assert_eq!(shortest.parse::<f64>().unwrap(), d);
    }
}

#[test]
fn doubles_read_back() {
    // Every form Redis writes parses back to the same double.
    let mut state = 0x2545_f491_4f6c_dd1du64;
    for _ in 0..20_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let d = f64::from_bits(state);
        if d.is_nan() {
            continue;
        }
        let text = double_text(d);
        assert_eq!(text.parse::<f64>().unwrap(), d, "{text}");
    }
}
