//! Each scenario, run briefly against a vapor server in this process, so that the tool can't
//! rot between the times someone runs it for real.

use std::time::Duration;

use tokio::sync::oneshot;
use vapor_bench::cli::{self, SuiteArgs};
use vapor_bench::client::{Download, Target};
use vapor_bench::{blobs, large, latency, small};
use vapor_server::{Config, Server};

/// A server on a free port, stopped when the returned sender is dropped.
async fn server() -> (Target, oneshot::Sender<()>) {
    let server = Server::bind(Config {
        port: 0,
        ..Config::default()
    })
    .await
    .unwrap();
    let addr = server.local_addr().to_string();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.run(async {
        let _ = stopped.await;
    }));
    let target = Target {
        addr,
        password: None,
    };
    (target, stop)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_values_are_counted() {
    let (target, _stop) = server().await;
    small::fill(&target, 100, 16).await.unwrap();
    for op in [
        small::Op::Set,
        small::Op::Get,
        small::Op::Mixed,
        small::Op::Ping,
    ] {
        let outcome = small::run(
            &target,
            &small::Config {
                op,
                conns: 4,
                pipeline: 8,
                keys: 100,
                size: 16,
                warmup: Duration::from_millis(20),
                duration: Duration::from_millis(100),
            },
        )
        .await
        .unwrap();
        assert!(outcome.ops > 0, "{op:?}: nothing was counted");
        assert_eq!(outcome.ops % 8, 0, "{op:?}: whole batches are counted");
        assert!(outcome.latency.count() >= outcome.ops);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_values_go_up_and_come_back_whole() {
    let (target, _stop) = server().await;
    let config = large::Config {
        size: 3 << 20,
        concurrency: 2,
        rounds: 2,
    };
    let outcome = large::run(&target, &config).await.unwrap();
    assert_eq!(outcome.upload.bytes, 12 << 20);
    assert_eq!(outcome.download.bytes, 12 << 20);
    assert_eq!(outcome.upload.each.count(), 4);
    assert_eq!(outcome.download.each.count(), 4);
    // And the keys are gone again.
    let mut conn = target.connect().await.unwrap();
    assert_eq!(
        conn.download(&["GET", "bench:large:0"]).await.unwrap(),
        Download::Other(vapor_resp::Value::Null)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probes_are_timed_during_transfers() {
    let (target, _stop) = server().await;
    for mode in [
        latency::Mode::Upload,
        latency::Mode::Download,
        latency::Mode::Both,
    ] {
        let outcome = latency::run(
            &target,
            &latency::Config {
                size: 2 << 20,
                transfers: 1,
                mode,
                transaction_len: 0,
                probes: 2,
                interval: Duration::from_millis(2),
                duration: Duration::from_millis(200),
                control: None,
            },
        )
        .await
        .unwrap();
        for probe in [&outcome.ping, &outcome.get] {
            assert!(probe.sent.count() > 10, "{mode:?}: {probe:?}");
            assert_eq!(probe.sent.count(), probe.due.count());
            assert!(probe.due.max() >= probe.sent.max());
        }
        assert!(outcome.transferred >= 2 << 20, "{mode:?}");
        assert!(outcome.control.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probes_are_timed_during_transactions() {
    let (target, _stop) = server().await;
    let outcome = latency::run(
        &target,
        &latency::Config {
            size: 0,
            transfers: 2,
            mode: latency::Mode::Transactions,
            transaction_len: 10,
            probes: 2,
            interval: Duration::from_millis(2),
            duration: Duration::from_millis(200),
            control: None,
        },
    )
    .await
    .unwrap();
    assert!(outcome.ping.sent.count() > 10);
    assert!(
        outcome.transferred > 10,
        "{} transactions",
        outcome.transferred
    );
    let mut conn = target.connect().await.unwrap();
    assert_eq!(
        conn.command(&["DBSIZE"]).await.unwrap(),
        vapor_resp::Value::Integer(0),
        "the transactions' keys are gone again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_control_server_is_probed_alongside() {
    let (target, _stop) = server().await;
    let (control, _stop_control) = server().await;
    let outcome = latency::run(
        &target,
        &latency::Config {
            size: 2 << 20,
            transfers: 1,
            mode: latency::Mode::Both,
            transaction_len: 0,
            probes: 2,
            interval: Duration::from_millis(2),
            duration: Duration::from_millis(200),
            control: Some(control.clone()),
        },
    )
    .await
    .unwrap();
    let (ping, get) = outcome.control.expect("the control was probed");
    assert!(ping.sent.count() > 10 && get.sent.count() > 10);
    // And its probe key is gone again.
    let mut conn = control.connect().await.unwrap();
    assert_eq!(
        conn.command(&["EXISTS", "bench:probe"]).await.unwrap(),
        vapor_resp::Value::Integer(0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blobs_expire_and_their_memory_is_seen_to_go() {
    let (target, _stop) = server().await;
    let outcome = blobs::run(
        &target,
        &blobs::Config {
            size: 1 << 20,
            rate: 50.0,
            ttl: Duration::from_millis(200),
            duration: Duration::from_millis(400),
            sample_every: Duration::from_millis(100),
            writers: 2,
            pid: None,
        },
    )
    .await
    .unwrap();
    assert!(outcome.written >= 15, "{} written", outcome.written);
    assert_eq!(outcome.latency.count(), outcome.written);
    let peak = outcome
        .samples
        .iter()
        .filter_map(|sample| sample.used_memory)
        .max()
        .unwrap();
    assert!(peak > 2 << 20, "the blobs never showed: {peak}");
    // By the last sample every blob has expired and been swept.
    let last = outcome.samples.last().unwrap();
    assert_eq!(last.keys, 0, "{:?}", outcome.samples);
    assert!(last.used_memory.unwrap() < 1 << 20, "{last:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_quick_suite_writes_every_report() {
    let (target, _stop) = server().await;
    let (small, large, latency, transactions, blobs) = cli::suite(&SuiteArgs {
        quick: true,
        sizes: None,
        repeat: None,
        pid: None,
        control: None,
        only: Vec::new(),
    });
    let reports = [
        cli::run_small(&target, &small, "vapor").await.unwrap(),
        cli::run_large(&target, &large, "vapor").await.unwrap(),
        cli::run_latency(&target, &latency, "vapor").await.unwrap(),
        cli::run_transactions(&target, &transactions, "vapor")
            .await
            .unwrap(),
        cli::run_blobs(&target, &blobs, "vapor").await.unwrap(),
    ];
    for (report, heading) in reports.iter().zip([
        "### Small values: vapor",
        "### Large values: vapor",
        "### Small commands during large transfers: vapor",
        "### Small commands during transactions: vapor",
        "### Blobs with an expiry: vapor",
    ]) {
        assert!(report.starts_with(heading), "{report}");
        assert!(report.contains("| ---"), "no table in {report}");
    }
}
