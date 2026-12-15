use bytes::{Bytes, BytesMut};

use super::*;

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn one(input: &[u8]) -> Value {
    let mut buf = BytesMut::from(input);
    let value = decode_value(&mut buf)
        .unwrap_or_else(|e| panic!("{input:?}: {e}"))
        .unwrap_or_else(|| panic!("{input:?}: incomplete"));
    assert!(buf.is_empty(), "{input:?} left {:?}", &buf[..]);
    value
}

fn bad(input: &[u8]) {
    let mut buf = BytesMut::from(input);
    assert!(
        matches!(decode_value(&mut buf), Err(ProtocolError::InvalidReply(_))),
        "{input:?}"
    );
}

#[test]
fn resp2_types() {
    assert_eq!(one(b"+OK\r\n"), Value::SimpleString(b("OK")));
    assert_eq!(one(b"+\r\n"), Value::SimpleString(b("")));
    assert_eq!(
        one(b"-ERR unknown command\r\n"),
        Value::Error(b("ERR unknown command"))
    );
    assert_eq!(one(b":0\r\n"), Value::Integer(0));
    assert_eq!(one(b":-42\r\n"), Value::Integer(-42));
    assert_eq!(one(b":-9223372036854775808\r\n"), Value::Integer(i64::MIN));
    assert_eq!(one(b"$3\r\nfoo\r\n"), Value::BulkString(b("foo")));
    assert_eq!(one(b"$0\r\n\r\n"), Value::BulkString(b("")));
    assert_eq!(one(b"$4\r\na\r\nb\r\n"), Value::BulkString(b("a\r\nb")));
    assert_eq!(one(b"$-1\r\n"), Value::Null);
    assert_eq!(one(b"*-1\r\n"), Value::Null);
    assert_eq!(one(b"*0\r\n"), Value::Array(vec![]));
    assert_eq!(
        one(b"*3\r\n:1\r\n$1\r\na\r\n*1\r\n$-1\r\n"),
        Value::Array(vec![
            Value::Integer(1),
            Value::BulkString(b("a")),
            Value::Array(vec![Value::Null]),
        ])
    );
}

#[test]
fn resp3_types() {
    assert_eq!(one(b"_\r\n"), Value::Null);
    assert_eq!(one(b",1.5\r\n"), Value::Double(1.5));
    assert_eq!(one(b",1e+20\r\n"), Value::Double(1e20));
    assert_eq!(one(b",-0\r\n"), Value::Double(-0.0));
    assert_eq!(one(b",inf\r\n"), Value::Double(f64::INFINITY));
    assert_eq!(one(b",-inf\r\n"), Value::Double(f64::NEG_INFINITY));
    assert!(matches!(one(b",nan\r\n"), Value::Double(d) if d.is_nan()));
    assert_eq!(one(b"#t\r\n"), Value::Boolean(true));
    assert_eq!(one(b"#f\r\n"), Value::Boolean(false));
    assert_eq!(
        one(b"(3492890328409238509324850943850943825024385\r\n"),
        Value::BigNumber(b("3492890328409238509324850943850943825024385"))
    );
    assert_eq!(one(b"(-1\r\n"), Value::BigNumber(b("-1")));
    assert_eq!(
        one(b"!21\r\nSYNTAX invalid syntax\r\n"),
        Value::BulkError(b("SYNTAX invalid syntax"))
    );
    assert_eq!(
        one(b"=15\r\ntxt:Some string\r\n"),
        Value::VerbatimString {
            format: *b"txt",
            text: b("Some string"),
        }
    );
    assert_eq!(
        one(b"%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n"),
        Value::Map(vec![
            (Value::SimpleString(b("first")), Value::Integer(1)),
            (Value::SimpleString(b("second")), Value::Integer(2)),
        ])
    );
    assert_eq!(
        one(b"~2\r\n+a\r\n+b\r\n"),
        Value::Set(vec![
            Value::SimpleString(b("a")),
            Value::SimpleString(b("b"))
        ])
    );
    assert_eq!(
        one(b">2\r\n+message\r\n$2\r\nhi\r\n"),
        Value::Push(vec![
            Value::SimpleString(b("message")),
            Value::BulkString(b("hi")),
        ])
    );
    assert_eq!(
        one(b"|1\r\n+key-popularity\r\n%1\r\n$1\r\na\r\n,0.1923\r\n*1\r\n:2039123\r\n"),
        Value::Attribute {
            attributes: vec![(
                Value::SimpleString(b("key-popularity")),
                Value::Map(vec![(Value::BulkString(b("a")), Value::Double(0.1923))]),
            )],
            value: Box::new(Value::Array(vec![Value::Integer(2039123)])),
        }
    );
}

#[test]
fn streamed() {
    assert_eq!(
        one(b"$?\r\n;4\r\nHell\r\n;5\r\no wor\r\n;1\r\nd\r\n;0\r\n"),
        Value::BulkString(b("Hello word"))
    );
    assert_eq!(one(b"$?\r\n;0\r\n"), Value::BulkString(b("")));
    assert_eq!(
        one(b"*?\r\n:1\r\n:2\r\n.\r\n"),
        Value::Array(vec![Value::Integer(1), Value::Integer(2)])
    );
    assert_eq!(one(b"~?\r\n.\r\n"), Value::Set(vec![]));
    assert_eq!(
        one(b"%?\r\n+a\r\n:1\r\n.\r\n"),
        Value::Map(vec![(Value::SimpleString(b("a")), Value::Integer(1))])
    );
}

#[test]
fn partial_replies_consume_nothing() {
    for input in [
        &b"+OK\r\n"[..],
        b"$3\r\nfoo\r\n",
        b"*2\r\n$1\r\na\r\n:1\r\n",
        b"%1\r\n+a\r\n#t\r\n",
        b"|1\r\n+a\r\n+b\r\n:1\r\n",
        b"$?\r\n;2\r\nab\r\n;0\r\n",
        b"*?\r\n:1\r\n.\r\n",
        b"=7\r\ntxt:abc\r\n",
    ] {
        for cut in 0..input.len() {
            let mut buf = BytesMut::from(&input[..cut]);
            assert_eq!(decode_value(&mut buf), Ok(None), "{input:?} cut at {cut}");
            assert_eq!(&buf[..], &input[..cut]);
        }
    }
}

#[test]
fn one_reply_at_a_time() {
    let mut buf = BytesMut::from(&b"+OK\r\n:1\r\n$1\r\n"[..]);
    assert_eq!(
        decode_value(&mut buf),
        Ok(Some(Value::SimpleString(b("OK"))))
    );
    assert_eq!(decode_value(&mut buf), Ok(Some(Value::Integer(1))));
    assert_eq!(decode_value(&mut buf), Ok(None));
    assert_eq!(&buf[..], b"$1\r\n");
}

#[test]
fn strings_are_not_copied() {
    let mut buf = BytesMut::from(&b"*2\r\n$5\r\nhello\r\n+world\r\n"[..]);
    let range = buf.as_ptr_range();
    let Some(Value::Array(items)) = decode_value(&mut buf).unwrap() else {
        panic!("not an array");
    };
    for item in items {
        let (Value::BulkString(s) | Value::SimpleString(s)) = item else {
            panic!("not a string");
        };
        assert!(range.contains(&s.as_ptr()));
    }
}

#[test]
fn invalid_replies() {
    for input in [
        &b"@\r\n"[..],
        b"+OK\rX",
        b"$3\r\nfooXX",
        b"$-2\r\n",
        b"$abc\r\n",
        b"*-2\r\n",
        b":abc\r\n",
        b":\r\n",
        b",abc\r\n",
        b"#x\r\n",
        b"_x\r\n",
        b"(12a\r\n",
        b"(\r\n",
        b"=3\r\nabc\r\n",
        b"=-1\r\n",
        b"%-1\r\n",
        b"~-1\r\n",
        b"$?\r\n:1\r\n",
        b"*?\r\n.x\r\n",
    ] {
        bad(input);
    }
    assert_eq!(
        ProtocolError::InvalidReply("x".into()).to_string(),
        "invalid reply: x"
    );
}

#[test]
fn deep_nesting_is_refused() {
    let input = b"*1\r\n".repeat(100_000);
    bad(&input);
    // Within the limit is fine.
    let mut ok = b"*1\r\n".repeat(200);
    ok.extend_from_slice(b":1\r\n");
    one(&ok);
}

#[test]
fn a_huge_count_doesnt_allocate() {
    let mut buf = BytesMut::from(&b"*9223372036854775807\r\n:1\r\n"[..]);
    assert_eq!(decode_value(&mut buf), Ok(None));
}

#[test]
fn commands() {
    let mut out = BytesMut::new();
    encode_command(&["SET", "key", ""], &mut out);
    assert_eq!(&out[..], b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n");
    out.clear();
    encode_command(&[&b"ECHO"[..], b"\r\n"], &mut out);
    assert_eq!(&out[..], b"*2\r\n$4\r\nECHO\r\n$2\r\n\r\n\r\n");
}
