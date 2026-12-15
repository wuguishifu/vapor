//! `TIME` and `SHUTDOWN`'s refusals. A `SHUTDOWN` that goes through is in `lifecycle.rs`, since
//! the oracle has to outlive the tests.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::support::normalize::{items, text};
use crate::support::{Reply, differential};

#[tokio::test]
async fn time() {
    let mut d = differential!();
    // Two bulk strings of digits: seconds, and the microseconds within the second.
    let shape = |reply: &Reply| -> Vec<bool> {
        assert!(reply.raw.starts_with(b"*2\r\n$10\r\n"), "{reply:?}");
        let digits = |value| text(value).bytes().all(|byte| byte.is_ascii_digit());
        items(&reply.value).iter().map(digits).collect()
    };
    let (vapor, _) = d.same_by("TIME", shape).await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let seconds: u64 = text(&items(&vapor.value)[0]).parse().unwrap();
    let micros: u64 = text(&items(&vapor.value)[1]).parse().unwrap();
    assert!(seconds.abs_diff(now) <= 2, "{seconds} is not about {now}");
    assert!(micros < 1_000_000);
    d.same("TIME extra").await;
    d.resp3().await;
    d.same_by("time", shape).await;
}

#[tokio::test]
async fn shutdown_refuses_options_it_does_not_have() {
    let mut d = differential!();
    for refused in [
        "SHUTDOWN FOO",
        "SHUTDOWN NOSAVE SAVE",
        "SHUTDOWN save nosave",
        "SHUTDOWN NOSAVE FOO",
        "SHUTDOWN \"\"",
        "SHUTDOWN ABORT NOW",
        "SHUTDOWN NOSAVE ABORT",
        "SHUTDOWN NOW FORCE NOSAVE EXTRA",
    ] {
        assert_eq!(d.same(refused).await, "-ERR syntax error\r\n", "{refused}");
    }
    // Nothing to call off.
    assert_eq!(
        d.same("SHUTDOWN ABORT").await,
        "-ERR No shutdown in progress.\r\n"
    );
    d.same("shutdown abort").await;
    d.same("SHUTDOWN ABORT ABORT").await;
    // And both are still there.
    assert_eq!(d.same("PING").await, "+PONG\r\n");
}
