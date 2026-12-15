//! `CLIENT` and its subcommands.

use crate::support::normalize::{client_fields, client_line, kind};
use crate::support::{Pair, Reply, differential};

#[tokio::test]
async fn client_needs_a_subcommand_it_has() {
    let mut d = differential!();
    d.same("CLIENT").await;
    d.same("CLIENT NOSUCH").await;
    d.same("client nosuch a b").await;
    d.same("CLIENT \"\"").await;
    d.same("CLIENT \"a\\r\\nb\"").await;
    d.same(["CLIENT", &"x".repeat(300)]).await;
    // Each subcommand's arity error names it in full.
    for wrong in [
        "CLIENT ID extra",
        "CLIENT GETNAME extra",
        "CLIENT SETNAME",
        "CLIENT SETNAME a b",
        "CLIENT SETINFO",
        "CLIENT SETINFO lib-name",
        "CLIENT SETINFO lib-name a b",
        "CLIENT INFO extra",
        "CLIENT NO-EVICT",
        "CLIENT NO-EVICT on off",
        "CLIENT NO-TOUCH",
        "CLIENT NO-TOUCH on off",
    ] {
        let reply = d.same(wrong).await;
        assert!(
            reply
                .text()
                .starts_with("ERR wrong number of arguments for 'client|"),
            "{wrong}"
        );
    }
}

#[tokio::test]
async fn client_id() {
    let mut d = differential!();
    // The ids themselves are each server's own.
    let (first, _) = d.same_by("CLIENT ID", kind).await;
    let (again, _) = d.same_by("client id", kind).await;
    assert_eq!(first.int(), again.int());
    let mut second = d.pair().await;
    let (other, _) = second.same_by("CLIENT ID", kind).await;
    assert!(other.int() > first.int());
    d.resp3().await;
    d.same_by("CLIENT ID", kind).await;
}

#[tokio::test]
async fn client_setname_and_getname() {
    let mut d = differential!();
    assert_eq!(d.same("CLIENT GETNAME").await, "$-1\r\n");
    assert_eq!(d.same("CLIENT SETNAME me").await, "+OK\r\n");
    assert_eq!(d.same("CLIENT GETNAME").await, "$2\r\nme\r\n");
    d.same("client setname Other-Name_1.2:3").await;
    d.same("client getname").await;
    // Anything printable but a space.
    d.same("CLIENT SETNAME \"!\\\"#$%&'()*+,-./:;<=>?@[\\\\]^_`{|}~\"")
        .await;
    d.same("CLIENT GETNAME").await;
    for refused in [
        "\"a b\"",
        "\"a\\nb\"",
        "\"a\\tb\"",
        "\" \"",
        "\"\\x7f\"",
        "\"\\xc3\\xa9\"",
    ] {
        let reply = d.same(format!("CLIENT SETNAME {refused}")).await;
        assert!(reply.is_error(), "{refused}");
    }
    // A refused name leaves the old one.
    d.same("CLIENT GETNAME").await;
    // Redis checks the name as a C string, so what follows a zero byte isn't looked at.
    d.same("CLIENT SETNAME \"a\\0b c\"").await;
    d.same("CLIENT GETNAME").await;
    // The empty name is no name.
    d.same("CLIENT SETNAME \"\"").await;
    assert_eq!(d.same("CLIENT GETNAME").await, "$-1\r\n");
    d.resp3().await;
    assert_eq!(d.same("CLIENT GETNAME").await, "_\r\n");
    d.same("CLIENT SETNAME me").await;
    d.same("CLIENT GETNAME").await;
}

/// `CLIENT INFO`, compared but for the fields that differ from server to server.
async fn same_client_info(pair: &mut Pair) -> String {
    let view = |reply: &Reply| (kind(reply), client_line(&reply.text()));
    pair.same_by("CLIENT INFO", view).await.0.text()
}

fn field(line: &str, name: &str) -> String {
    let fields = client_fields(line);
    let found = fields.into_iter().find(|(field, _)| field == name);
    found.unwrap_or_else(|| panic!("no {name} in {line}")).1
}

#[tokio::test]
async fn client_info_describes_the_connection() {
    let mut d = differential!();
    let line = same_client_info(&mut d).await;
    assert!(line.ends_with('\n'));
    assert_eq!(field(&line, "cmd"), "client|info");
    assert_eq!(field(&line, "flags"), "N");
    assert_eq!(field(&line, "user"), "default");
    // The connection's own id and addresses.
    let id = d.vapor.cmd("CLIENT ID").await.int();
    assert_eq!(field(&line, "id"), id.to_string());
    assert_eq!(field(&line, "laddr"), d.server.addr.to_string());
    assert_eq!(
        field(&line, "addr"),
        d.vapor.stream().local_addr().unwrap().to_string()
    );

    d.same("CLIENT SETNAME me").await;
    d.same("SELECT 7").await;
    let line = same_client_info(&mut d).await;
    assert_eq!(
        (field(&line, "name"), field(&line, "db")),
        ("me".to_owned(), "7".to_owned())
    );

    // A verbatim string in RESP3.
    d.resp3().await;
    let line = same_client_info(&mut d).await;
    assert_eq!(field(&line, "resp"), "3");
    assert!(d.vapor.cmd("CLIENT INFO").await.raw.starts_with(b"="));
    assert!(d.vapor.cmd("CLIENT INFO").await.raw[..13].ends_with(b"\r\ntxt:id="));
}

#[tokio::test]
async fn client_setinfo() {
    let mut d = differential!();
    assert_eq!(d.same("CLIENT SETINFO lib-name redis-py").await, "+OK\r\n");
    assert_eq!(d.same("CLIENT SETINFO LIB-VER 5.0.1").await, "+OK\r\n");
    let line = same_client_info(&mut d).await;
    assert_eq!(field(&line, "lib-name"), "redis-py");
    assert_eq!(field(&line, "lib-ver"), "5.0.1");
    // What client libraries really send, parentheses and all.
    d.same("CLIENT SETINFO lib-name \"go-redis(,go1.22.0)\"")
        .await;
    d.same("client setinfo Lib-Name ioredis").await;
    same_client_info(&mut d).await;
    for refused in [
        "CLIENT SETINFO lib-name \"a b\"",
        "CLIENT SETINFO lib-ver \"a\\nb\"",
        "CLIENT SETINFO LIB-NAME \"a b\"",
        "CLIENT SETINFO lib-foo x",
        "CLIENT SETINFO \"\" x",
        "CLIENT SETINFO \"lib-name \" x",
    ] {
        assert!(d.same(refused).await.is_error(), "{refused}");
    }
    same_client_info(&mut d).await;
    // Emptied, like a name.
    d.same("CLIENT SETINFO lib-name \"\"").await;
    d.same("CLIENT SETINFO lib-ver \"\"").await;
    let line = same_client_info(&mut d).await;
    assert_eq!(field(&line, "lib-name"), "");
}

#[tokio::test]
async fn client_no_evict_and_no_touch() {
    let mut d = differential!();
    assert_eq!(d.same("CLIENT NO-EVICT on").await, "+OK\r\n");
    assert_eq!(field(&same_client_info(&mut d).await, "flags"), "e");
    d.same("CLIENT NO-TOUCH ON").await;
    assert_eq!(field(&same_client_info(&mut d).await, "flags"), "eT");
    d.same("client no-evict Off").await;
    assert_eq!(field(&same_client_info(&mut d).await, "flags"), "T");
    d.same("CLIENT NO-TOUCH off").await;
    assert_eq!(field(&same_client_info(&mut d).await, "flags"), "N");
    for refused in [
        "CLIENT NO-EVICT yes",
        "CLIENT NO-EVICT 1",
        "CLIENT NO-EVICT \"\"",
        "CLIENT NO-TOUCH maybe",
        "CLIENT NO-TOUCH onn",
    ] {
        assert_eq!(d.same(refused).await, "-ERR syntax error\r\n", "{refused}");
    }
}

/// `CLIENT LIST ID` for the given connections of each server, compared line by line but for
/// the fields that differ from server to server.
async fn same_client_list(pair: &mut Pair, vapor_ids: &[i64], redis_ids: &[i64]) -> Vec<String> {
    let command = |ids: &[i64]| {
        let ids: Vec<String> = ids.iter().map(i64::to_string).collect();
        format!("CLIENT LIST ID {}", ids.join(" "))
    };
    let vapor = pair.vapor.cmd(command(vapor_ids)).await;
    let redis = pair.redis.cmd(command(redis_ids)).await;
    let view = |reply: &Reply| -> Vec<_> { reply.text().lines().map(client_line).collect() };
    assert_eq!(kind(&vapor), kind(&redis));
    assert_eq!(
        view(&vapor),
        view(&redis),
        "\n  vapor: {vapor:?}\n  redis: {redis:?}"
    );
    vapor.text().lines().map(str::to_owned).collect()
}

#[tokio::test]
async fn client_list() {
    let mut d = differential!();
    let mut second = d.pair().await;
    let mut third = d.pair().await;
    d.same("CLIENT SETNAME first").await;
    second
        .same_by("HELLO 3 SETNAME second", crate::support::normalize::hello)
        .await;
    second.same("SELECT 3").await;
    third.same("CLIENT NO-TOUCH on").await;
    third.same("PING").await;

    let mut vapor_ids = Vec::new();
    let mut redis_ids = Vec::new();
    for pair in [&mut *d, &mut second, &mut third] {
        vapor_ids.push(pair.vapor.cmd("CLIENT ID").await.int());
        redis_ids.push(pair.redis.cmd("CLIENT ID").await.int());
    }

    // All three, in the order asked for, and twice if asked twice. Ids nobody has are skipped.
    let lines = same_client_list(&mut d, &vapor_ids, &redis_ids).await;
    assert_eq!(lines.len(), 3);
    assert_eq!(field(&lines[0], "name"), "first");
    assert_eq!(field(&lines[0], "cmd"), "client|list");
    assert_eq!(field(&lines[1], "name"), "second");
    assert_eq!(
        (field(&lines[1], "db"), field(&lines[1], "resp")),
        ("3".into(), "3".into())
    );
    assert_eq!(field(&lines[1], "cmd"), "client|id");
    assert_eq!(field(&lines[2], "flags"), "T");
    let reorder = |ids: &[i64]| vec![ids[2], ids[0], ids[2], 0, -5, i64::MAX];
    let lines = same_client_list(&mut d, &reorder(&vapor_ids), &reorder(&redis_ids)).await;
    assert_eq!(lines.len(), 3);
    assert_eq!(
        same_client_list(&mut d, &[i64::MAX], &[i64::MAX])
            .await
            .len(),
        0
    );

    // The whole list holds them all, oldest first. The oracle may have other connections.
    let all = d.vapor.cmd("CLIENT LIST").await.text();
    let listed: Vec<i64> = all
        .lines()
        .map(|line| field(line, "id").parse().unwrap())
        .collect();
    assert_eq!(listed, vapor_ids);
    let all = d.redis.cmd("CLIENT LIST").await.text();
    let listed: Vec<i64> = all
        .lines()
        .map(|line| field(line, "id").parse().unwrap())
        .collect();
    assert!(listed.is_sorted());
    assert!(redis_ids.iter().all(|id| listed.contains(id)));

    // A connection that's gone leaves the list.
    drop(third);
    let server = &d.server;
    let gone = vapor_ids[2].to_string();
    let mut watcher = server.connect().await;
    let mut still_listed = true;
    for _ in 0..500 {
        let list = watcher.cmd(format!("CLIENT LIST ID {gone}")).await;
        still_listed = !list.text().is_empty();
        if !still_listed {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert!(!still_listed);
}

#[tokio::test]
async fn client_list_by_type() {
    let mut d = differential!();
    // Every connection is a normal one, so the others list nothing.
    for empty in ["master", "replica", "slave", "pubsub", "PUBSUB"] {
        let reply = d.same(format!("CLIENT LIST TYPE {empty}")).await;
        assert_eq!(reply, "$0\r\n\r\n", "{empty}");
    }
    let id = d.vapor.cmd("CLIENT ID").await.int().to_string();
    let normal = d.vapor.cmd("CLIENT LIST type NORMAL").await.text();
    assert_eq!(field(normal.lines().next().unwrap(), "id"), id);
    assert!(
        !d.redis
            .cmd("CLIENT LIST type NORMAL")
            .await
            .text()
            .is_empty()
    );

    for refused in [
        "CLIENT LIST TYPE",
        "CLIENT LIST TYPE nosuch",
        "CLIENT LIST TYPE \"\"",
        "CLIENT LIST TYPE normal extra",
        "CLIENT LIST ID",
        "CLIENT LIST ID abc",
        "CLIENT LIST ID 1 abc",
        "CLIENT LIST ID 1.5",
        "CLIENT LIST ID 99999999999999999999",
        "CLIENT LIST FOO",
        "CLIENT LIST FOO bar",
        "CLIENT LIST TYPE normal ID 1",
    ] {
        assert!(d.same(refused).await.is_error(), "{refused}");
    }
    // A verbatim string in RESP3, and still one when it's empty.
    d.resp3().await;
    assert_eq!(d.same("CLIENT LIST TYPE pubsub").await, "=4\r\ntxt:\r\n");
    assert!(d.vapor.cmd("CLIENT LIST").await.raw.starts_with(b"="));
}
