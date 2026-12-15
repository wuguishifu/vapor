//! `PING`, `ECHO`, `HELLO`, `AUTH`, `SELECT`, `QUIT` and `RESET`: what a client sends first.

use crate::support::normalize::{client_fields, fields, hello};
use crate::support::{Config, PASSWORD, Pair, Reply, Value, differential};

fn with_password() -> Config {
    Config {
        requirepass: Some(PASSWORD.to_owned()),
        ..Config::default()
    }
}

#[tokio::test]
async fn ping() {
    let mut d = differential!();
    assert_eq!(d.same("PING").await, "+PONG\r\n");
    assert_eq!(d.same("PING hello").await, "$5\r\nhello\r\n");
    d.same("ping").await;
    d.same("PiNg \"\"").await;
    d.same("PING \"a\\r\\nb\\x00\\xff\"").await;
    d.same("PING a b").await;
    d.resp3().await;
    d.same("PING").await;
    d.same("PING hello").await;
    d.same("PING a b").await;
}

#[tokio::test]
async fn echo() {
    let mut d = differential!();
    assert_eq!(d.same("ECHO hello").await, "$5\r\nhello\r\n");
    d.same("ECHO \"\"").await;
    d.same("echo \"a b\\r\\n\\x00\\xff\"").await;
    d.same(["ECHO".as_bytes(), &[b'x'; 100_000]]).await;
    d.same("ECHO").await;
    d.same("ECHO a b").await;
    d.resp3().await;
    d.same("ECHO hello").await;
    d.same("ECHO").await;
}

#[tokio::test]
async fn hello_reports_the_server_and_switches_protocol() {
    let mut d = differential!();
    // RESP2 to start with, and a bare HELLO keeps whatever it is.
    let (vapor, _) = d.same_by("HELLO", hello).await;
    assert!(
        vapor
            .raw
            .starts_with(b"*14\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n")
    );
    assert_eq!(
        fields(&vapor.value)["version"],
        Value::BulkString("7.4.0".into())
    );
    d.same_by("HELLO 2", hello).await;
    d.same("CLIENT GETNAME").await;
    // The reply to the HELLO that switches is already in the new protocol.
    let (vapor, _) = d.same_by("HELLO 3", hello).await;
    assert!(vapor.raw.starts_with(b"%7\r\n"));
    assert_eq!(d.same("CLIENT GETNAME").await, "_\r\n");
    d.same_by("HELLO", hello).await;
    d.same_by("hello 2", hello).await;
    assert_eq!(d.same("CLIENT GETNAME").await, "$-1\r\n");
}

#[tokio::test]
async fn hello_reports_this_connection_s_id() {
    let mut d = differential!();
    let Pair { vapor, redis } = &mut *d;
    for client in [vapor, redis] {
        let id = client.cmd("CLIENT ID").await.int();
        assert_eq!(
            fields(&client.cmd("HELLO").await.value)["id"],
            Value::Integer(id)
        );
        assert_eq!(
            fields(&client.cmd("HELLO 3").await.value)["id"],
            Value::Integer(id)
        );
    }
}

#[tokio::test]
async fn hello_refuses_what_it_cannot_do() {
    let mut d = differential!();
    d.same("HELLO 1").await;
    d.same("HELLO 4").await;
    d.same("HELLO 0").await;
    d.same("HELLO -1").await;
    d.same("HELLO abc").await;
    d.same("HELLO 3.0").await;
    d.same("HELLO \"\"").await;
    d.same("HELLO 99999999999999999999").await;
    d.same("HELLO 3 FOO").await;
    d.same("HELLO 3 AUTH").await;
    d.same("HELLO 3 AUTH default").await;
    d.same("HELLO 3 SETNAME").await;
    d.same("HELLO 3 SETNAME \"a b\"").await;
    d.same("HELLO 3 SETNAME ok FOO").await;
    d.same("HELLO 3 AUTH nobody x").await;
    d.same("HELLO 3 AUTH DEFAULT x").await;
    // The version is checked before anything else, and nothing above took effect.
    d.same("HELLO 9 FOO").await;
    assert_eq!(d.same("CLIENT GETNAME").await, "$-1\r\n");
}

#[tokio::test]
async fn hello_sets_the_name_and_authenticates() {
    let mut d = differential!();
    d.same_by("HELLO 3 SETNAME first", hello).await;
    d.same("CLIENT GETNAME").await;
    // Options in either order, in any case, and any password does without one set.
    d.same_by("HELLO 2 setname second auth default anything", hello)
        .await;
    d.same("CLIENT GETNAME").await;
    d.same_by("HELLO 3 AUTH default x SETNAME \"\"", hello)
        .await;
    d.same("CLIENT GETNAME").await;
    // A name that's refused leaves the protocol as it was.
    d.same("HELLO 2 SETNAME \"a b\"").await;
    assert_eq!(d.same("CLIENT GETNAME").await, "_\r\n");
}

#[tokio::test]
async fn hello_with_a_password_set() {
    let mut d = differential!(with_password());
    d.same("HELLO").await;
    d.same("HELLO 3").await;
    d.same("HELLO 3 SETNAME x").await;
    d.same("HELLO 3 AUTH default wrong").await;
    d.same(format!("HELLO 3 AUTH nobody {PASSWORD}")).await;
    // Still RESP2 and unauthenticated after all of those.
    d.same("PING").await;
    // The options are checked before the password is.
    d.same(format!("HELLO 3 AUTH default {PASSWORD} SETNAME \"a b\""))
        .await;
    d.same(format!("HELLO 3 AUTH default {PASSWORD} FOO")).await;
    d.same("PING").await;
    d.same_by(format!("HELLO 3 AUTH default {PASSWORD} SETNAME me"), hello)
        .await;
    d.same("PING").await;
    d.same("CLIENT GETNAME").await;
    // A wrong password once authenticated fails, and changes nothing.
    d.same("HELLO 2 AUTH default wrong").await;
    assert_eq!(d.same("PING").await, "+PONG\r\n");
    assert_eq!(d.same("CLIENT GETNAME").await, "$2\r\nme\r\n");
}

#[tokio::test]
async fn auth_without_a_password_set() {
    let mut d = differential!();
    d.same("AUTH x").await;
    d.same("AUTH default x").await;
    d.same("AUTH default \"\"").await;
    d.same("AUTH nobody x").await;
    d.same("AUTH DEFAULT x").await;
    d.same("AUTH").await;
    d.same("AUTH a b c").await;
    d.same("AUTH a b c d").await;
    d.resp3().await;
    d.same("AUTH x").await;
    d.same("AUTH default x").await;
}

#[tokio::test]
async fn auth_with_a_password_set() {
    let mut d = differential!(with_password());
    assert_eq!(d.same("PING").await, "-NOAUTH Authentication required.\r\n");
    d.same("AUTH wrong").await;
    d.same("AUTH \"\"").await;
    d.same("AUTH default wrong").await;
    d.same(format!("AUTH nobody {PASSWORD}")).await;
    d.same(format!("AUTH DEFAULT {PASSWORD}")).await;
    d.same(format!("AUTH {PASSWORD}x")).await;
    d.same(format!("AUTH {}", &PASSWORD[..PASSWORD.len() - 1]))
        .await;
    d.same("AUTH").await;
    d.same("AUTH a b c").await;
    d.same("PING").await;
    assert_eq!(d.same(format!("AUTH {PASSWORD}")).await, "+OK\r\n");
    assert_eq!(d.same("PING").await, "+PONG\r\n");
    // A wrong password afterwards fails without undoing that.
    d.same("AUTH wrong").await;
    d.same("PING").await;

    let mut second = d.pair().await;
    second.same(format!("AUTH default {PASSWORD}")).await;
    second.same("PING").await;
}

#[tokio::test]
async fn what_an_unauthenticated_connection_may_do() {
    let mut d = differential!(with_password());
    // A command that doesn't exist or has the wrong number of arguments says so first.
    d.same("NOSUCH").await;
    d.same("NOSUCH a b").await;
    d.same("ECHO").await;
    d.same("CLIENT").await;
    d.same("CLIENT NOSUCH").await;
    d.same("CLIENT ID extra").await;
    for refused in [
        "PING",
        "ECHO a",
        "SELECT 1",
        "CLIENT ID",
        "CLIENT SETNAME x",
        "COMMAND",
        "COMMAND COUNT",
        "INFO",
        "CONFIG GET maxmemory",
        "TIME",
        "SHUTDOWN",
    ] {
        let reply = d.same(refused).await;
        assert_eq!(reply, "-NOAUTH Authentication required.\r\n", "{refused}");
    }
    // What's allowed: AUTH and HELLO (above), and these.
    assert_eq!(d.same("RESET").await, "+RESET\r\n");
    d.same("RESET extra").await;
    assert_eq!(d.same_until_closed("QUIT\r\n").await, b"+OK\r\n");
}

#[tokio::test]
async fn a_password_set_later_spares_the_connections_already_open() {
    let mut d = differential!();
    d.same(format!("CONFIG SET requirepass {PASSWORD}")).await;
    // This one connected while there was none.
    assert_eq!(d.same("PING").await, "+PONG\r\n");
    let mut later = d.pair().await;
    assert_eq!(
        later.same("PING").await,
        "-NOAUTH Authentication required.\r\n"
    );
    later.same(format!("AUTH {PASSWORD}")).await;
    later.same("PING").await;
    // And taking it away again lets everyone in.
    d.same("CONFIG SET requirepass \"\"").await;
    let mut last = d.pair().await;
    assert_eq!(last.same("PING").await, "+PONG\r\n");
    last.same("AUTH anything").await;
}

/// The database `CLIENT INFO` says the connection is on.
async fn same_db(pair: &mut Pair) -> String {
    let db = |reply: &Reply| {
        let fields = client_fields(&reply.text());
        fields.into_iter().find(|(name, _)| name == "db").unwrap().1
    };
    let (vapor, _) = pair.same_by("CLIENT INFO", db).await;
    db(&vapor)
}

#[tokio::test]
async fn select() {
    let mut d = differential!();
    assert_eq!(same_db(&mut d).await, "0");
    assert_eq!(d.same("SELECT 1").await, "+OK\r\n");
    assert_eq!(same_db(&mut d).await, "1");
    d.same("SELECT 15").await;
    assert_eq!(same_db(&mut d).await, "15");
    for refused in [
        "SELECT 16",
        "SELECT -1",
        "SELECT 2147483647",
        "SELECT 2147483648",
        "SELECT -2147483649",
        "SELECT 99999999999999999999",
        "SELECT abc",
        "SELECT 1.0",
        "SELECT \" 1\"",
        "SELECT \"\"",
        "SELECT",
        "SELECT 1 2",
    ] {
        assert!(d.same(refused).await.is_error(), "{refused}");
    }
    // None of those moved it.
    assert_eq!(same_db(&mut d).await, "15");
    d.same("SELECT 0").await;
    d.same("SELECT +3").await;
    d.same("SELECT 03").await;
    d.same("SELECT -0").await;
    same_db(&mut d).await;
    // Each connection has its own.
    let mut second = d.pair().await;
    assert_eq!(same_db(&mut second).await, "0");
}

#[tokio::test]
async fn select_reaches_as_many_databases_as_are_configured() {
    // Redis's count can't be changed while it runs, so this is vapor alone.
    let server = crate::support::TestServer::start(Config {
        databases: 2,
        ..Config::default()
    })
    .await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("SELECT 1").await, "+OK\r\n");
    assert_eq!(
        client.cmd("SELECT 2").await,
        "-ERR DB index is out of range\r\n"
    );
}

#[tokio::test]
async fn quit() {
    let mut d = differential!();
    assert_eq!(d.same_until_closed("QUIT\r\n").await, b"+OK\r\n");

    // Nothing after it is answered, even in the same write.
    let mut pair = d.pair().await;
    let sent = pair
        .same_until_closed("PING\r\nQUIT\r\nPING\r\nECHO late\r\n")
        .await;
    assert_eq!(sent, b"+PONG\r\n+OK\r\n");

    // It takes any arguments, and answers in the connection's protocol.
    let mut pair = d.pair().await;
    pair.resp3().await;
    pair.same_until_closed("*3\r\n$4\r\nquit\r\n$1\r\na\r\n$1\r\nb\r\n")
        .await;
}

#[tokio::test]
async fn reset() {
    let mut d = differential!();
    d.same_by("HELLO 3 SETNAME me", hello).await;
    d.same("SELECT 5").await;
    d.same("CLIENT NO-EVICT on").await;
    d.same("CLIENT NO-TOUCH on").await;
    d.same("CLIENT SETINFO lib-name mylib").await;
    d.same("CLIENT SETINFO lib-ver 1.2.3").await;
    assert_eq!(d.same("RESET").await, "+RESET\r\n");
    // Back to RESP2 (a null is `$-1` again), database 0, no name and no flags. The library's
    // name and version are kept, as Redis keeps them.
    assert_eq!(d.same("CLIENT GETNAME").await, "$-1\r\n");
    let (vapor, _) = d
        .same_by("CLIENT INFO", |reply| {
            crate::support::normalize::client_line(&reply.text())
        })
        .await;
    let line = vapor.text();
    for expected in [
        "name= ",
        "flags=N ",
        "db=0 ",
        "resp=2 ",
        "lib-name=mylib ",
        "lib-ver=1.2.3\n",
    ] {
        assert!(line.contains(expected), "{expected:?} in {line:?}");
    }
    d.same("RESET extra").await;
    d.same("reset").await;
}

#[tokio::test]
async fn reset_takes_authentication_away() {
    let mut d = differential!(with_password());
    d.same(format!("AUTH {PASSWORD}")).await;
    assert_eq!(d.same("PING").await, "+PONG\r\n");
    d.same("RESET").await;
    assert_eq!(d.same("PING").await, "-NOAUTH Authentication required.\r\n");
    d.same(format!("AUTH {PASSWORD}")).await;
    d.same("PING").await;
}

#[tokio::test]
async fn commands_that_do_not_exist() {
    let mut d = differential!();
    d.same("NOSUCH").await;
    d.same("nosuch a").await;
    d.same("NOSUCH a \"b c\" \"\"").await;
    d.same("\"\"").await;
    d.same("\"\" \"\"").await;
    d.same("\"a b\" c").await;
    // Line breaks become spaces, and whatever isn't text goes out as it came in.
    d.same("\"NO\\r\\nSUCH\" \"a\\r\\nb\"").await;
    d.same("\"\\xff\\xfe\" \"\\x80\"").await;
    // Redis prints these as C strings, which end at a zero byte.
    d.same("\"NO\\0SUCH\" \"a\\0b\" c").await;
    // The name is cut at 128 bytes, and the arguments once 128 bytes of them have been shown.
    let long = "x".repeat(300);
    d.same([&long, "a"]).await;
    d.same(["NOSUCH", &long, "a"]).await;
    d.same(["NOSUCH", &"a".repeat(100), &"b".repeat(100), "c"])
        .await;
    d.same(["NOSUCH", &"a".repeat(127), "b", "c"]).await;
    d.same(["NOSUCH", &"a".repeat(128), "b"]).await;
    d.same(["NOSUCH", &"a".repeat(125), "b", "c"]).await;
    let many: Vec<String> = std::iter::once("NOSUCH".to_owned())
        .chain((0..100).map(|i| format!("arg{i}")))
        .collect();
    d.same(&many).await;
    // The same in RESP3.
    d.resp3().await;
    d.same("NOSUCH a").await;
}
