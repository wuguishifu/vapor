//! Views of replies for comparing vapor's with Redis's where the bytes legitimately differ:
//! ids, addresses and times, and orders Redis doesn't promise.

use std::collections::BTreeMap;

use vapor_resp::Value;

use super::Reply;

/// A string of any kind as text.
pub fn text(value: &Value) -> String {
    match value {
        Value::SimpleString(text)
        | Value::BulkString(text)
        | Value::Error(text)
        | Value::VerbatimString { text, .. } => String::from_utf8_lossy(text).into_owned(),
        other => panic!("not a string: {other:?}"),
    }
}

/// The entries of a map: a RESP3 map, or the flat array of names and values that RESP2 has in
/// its place.
pub fn entries(value: &Value) -> Vec<(Value, Value)> {
    match value {
        Value::Map(entries) => entries.clone(),
        Value::Array(flat) => {
            assert!(flat.len().is_multiple_of(2), "not pairs: {flat:?}");
            flat.chunks_exact(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect()
        }
        other => panic!("not a map: {other:?}"),
    }
}

/// A map's entries by name, for maps whose names are strings.
pub fn fields(value: &Value) -> BTreeMap<String, Value> {
    entries(value)
        .into_iter()
        .map(|(name, value)| (text(&name), value))
        .collect()
}

/// The items of an array, a set or a push.
pub fn items(value: &Value) -> &[Value] {
    match value {
        Value::Array(items) | Value::Set(items) | Value::Push(items) => items,
        other => panic!("not a list: {other:?}"),
    }
}

/// A list of strings, sorted: for lists whose order Redis doesn't promise.
pub fn sorted_strings(value: &Value) -> Vec<String> {
    let mut strings: Vec<String> = items(value).iter().map(text).collect();
    strings.sort();
    strings
}

/// The kind of reply and nothing of its contents: `:` for an integer, `$` for a bulk string
/// and so on. For replies where only the type can match, such as an id.
pub fn kind(reply: &Reply) -> char {
    char::from(reply.raw[0])
}

/// `INFO`'s text as its sections, each with its fields, in order.
pub fn info(text: &str) -> Vec<(String, Vec<(String, String)>)> {
    let mut sections: Vec<(String, Vec<(String, String)>)> = Vec::new();
    for line in text.split("\r\n").filter(|line| !line.is_empty()) {
        if let Some(name) = line.strip_prefix("# ") {
            sections.push((name.to_owned(), Vec::new()));
        } else {
            let (name, value) = line.split_once(':').expect("a field is name:value");
            let (_, fields) = sections.last_mut().expect("a field before any section");
            fields.push((name.to_owned(), value.to_owned()));
        }
    }
    sections
}

/// One field of `INFO`'s text.
pub fn info_field(text: &str, name: &str) -> Option<String> {
    text.split("\r\n")
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .map(str::to_owned)
}

/// A line of `CLIENT LIST` as its fields, in order.
pub fn client_fields(line: &str) -> Vec<(String, String)> {
    line.trim_end_matches('\n')
        .split(' ')
        .map(|field| {
            let (name, value) = field.split_once('=').expect("a field is name=value");
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

/// A line of `CLIENT LIST` with the fields that differ from one server to the next blanked:
/// ids, addresses, ages and what Redis reports about its own buffers.
pub fn client_line(line: &str) -> Vec<(String, String)> {
    const VARIES: &[&str] = &[
        "id",
        "addr",
        "laddr",
        "fd",
        "age",
        "idle",
        "qbuf",
        "qbuf-free",
        "argv-mem",
        "multi-mem",
        "rbs",
        "rbp",
        "obl",
        "oll",
        "omem",
        "tot-mem",
        "events",
    ];
    client_fields(line)
        .into_iter()
        .map(|(name, value)| {
            let value = if VARIES.contains(&name.as_str()) {
                "*".to_owned()
            } else {
                value
            };
            (name, value)
        })
        .collect()
}

/// `HELLO`'s reply without the two fields that differ: the oracle's exact version (vapor
/// answers 7.4.0) and the connection's id. An error is compared whole.
pub fn hello(reply: &Reply) -> Vec<(String, Value)> {
    if reply.is_error() {
        return vec![("error".to_owned(), reply.value.clone())];
    }
    let fields = fields(&reply.value);
    let (Value::BulkString(_), Value::Integer(_)) = (&fields["version"], &fields["id"]) else {
        panic!("the version is a string and the id is an integer: {reply:?}");
    };
    // Whether it's a map or a flat array shows in the first byte.
    let kind = ("kind".to_owned(), Value::Integer(i64::from(reply.raw[0])));
    let rest = fields
        .into_iter()
        .filter(|(name, _)| name != "version" && name != "id");
    std::iter::once(kind).chain(rest).collect()
}
