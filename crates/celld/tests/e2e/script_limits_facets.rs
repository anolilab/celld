//! Durable Objects that run as facets of a loaded Worker share its isolate. A
//! script of one that is stopped for a limit does not harm the others: the CPU
//! limit leaves their isolate alone, and the heap limit resets it and restarts
//! all of them, with nothing half done.

#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

use super::harness::Server;
use super::script_limits::{ask, rows_of, wait_for_text};

const SMALL_HEAP: &[(&str, &str)] = &[("CELLD_V8_HEAP_LIMIT_MB", "32")];

/// Which limit stops the script, as the fixture's `mode` and `cpu` say it.
#[derive(Clone, Copy)]
enum Stop {
    Heap,
    Cpu,
}

impl Stop {
    /// The mode of the overrun and the flag that loads the Worker with a CPU
    /// limit when that is the one that should stop it.
    fn query(self) -> &'static str {
        match self {
            Stop::Heap => "mode=garbage",
            Stop::Cpu => "mode=cpu&cpu=1",
        }
    }

    /// What the caller of the stopped script is told.
    fn error_text(self) -> &'static str {
        match self {
            Stop::Heap => "memory limit",
            Stop::Cpu => "CPU limit",
        }
    }

    fn cpu(self) -> &'static str {
        match self {
            Stop::Heap => "",
            Stop::Cpu => "&cpu=1",
        }
    }
}

async fn start() -> Server {
    Server::start("script-limits-facets", SMALL_HEAP).await
}

async fn rows(server: &Server, object: &str, cpu: &str) -> Vec<String> {
    rows_of(&wait_for_text(server, &format!("/do/{object}/rows?x=1{cpu}")).await)
}

/// A neighbour holds a transaction open while another object of its isolate is
/// stopped. After a CPU stop it commits as if nothing had happened. After a
/// heap stop the isolate is reset and the transaction rolls back whole: never
/// the half that was written, not before and not after the node is killed.
async fn assert_neighbour_transaction(stop: Stop) {
    let mut server = start().await;
    let cpu = stop.cpu();
    for object in ["t", "a"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=base{cpu}")).await;
        assert_eq!(status, 200);
    }
    let neighbour = {
        let url = server.url(&format!("/do/t/txslow?v=T&ms=3000{cpu}"));
        tokio::spawn(async move {
            let response = super::harness::client()
                .get(url)
                .send()
                .await
                .expect("request");
            (
                response.status().as_u16(),
                response.text().await.unwrap_or_default(),
            )
        })
    };
    tokio::time::sleep(Duration::from_millis(700)).await;
    let (status, body) = ask(&server, &format!("/do/a/over?{}", stop.query())).await;
    assert!(status >= 500, "the overrun answered {status}: {body}");
    assert!(
        body.contains(stop.error_text()),
        "the overrun answered {status}: {body}"
    );
    let (answered, answer) = neighbour.await.expect("the neighbour's request");

    let expected: Vec<&str> = match stop {
        Stop::Cpu => {
            assert_eq!((answered, answer.as_str()), (200, "committed T"));
            vec!["base", "T-1", "T-2"]
        }
        Stop::Heap => {
            assert!(
                answered >= 500,
                "the transaction was answered {answered}: {answer}"
            );
            vec!["base"]
        }
    };
    assert_eq!(rows(&server, "t", cpu).await, expected);
    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "t", cpu).await, expected);
}

#[tokio::test]
async fn a_cpu_stop_leaves_the_transaction_of_a_neighbour_alone() {
    assert_neighbour_transaction(Stop::Cpu).await;
}

#[tokio::test]
async fn a_heap_stop_never_commits_half_of_the_transaction_of_a_neighbour() {
    assert_neighbour_transaction(Stop::Heap).await;
}

/// An overrun inside `blockConcurrencyWhile` of a loaded object leaves the next
/// event of it an answer, every time.
#[tokio::test]
async fn an_overrun_in_a_block_of_a_loaded_object_does_not_hang_it() {
    let server = start().await;
    for object in ["x0", "x1", "x2", "x3"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=1")).await;
        assert_eq!(status, 200);
        let (status, body) = ask(&server, &format!("/do/{object}/bcw?mode=garbage")).await;
        assert!(status >= 500, "{object}: status {status}: {body}");
        wait_for_text(&server, &format!("/do/{object}/mem")).await;
    }
}

/// A loaded Worker whose own state keeps the heap full is replaced: its
/// objects work again, with what they had stored.
#[tokio::test]
async fn a_loaded_worker_that_keeps_its_heap_full_serves_again() {
    let server = start().await;
    for object in ["a", "b", "c"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=1")).await;
        assert_eq!(status, 200);
    }
    let (status, body) = ask(&server, "/do/a/over?mode=retained").await;
    assert!(status >= 500, "status {status}: {body}");
    for object in ["a", "b", "c"] {
        assert_eq!(rows(&server, object, "").await, ["1"], "{object}");
    }
}

/// A stop in the turn of one object can fall in the code of another, whose
/// promise it resolved. The transaction that code held is not the stopped
/// event's own, and it still rolls back: a write acknowledged afterwards stays,
/// and the stopped half does not come back after a kill.
#[tokio::test]
async fn a_cpu_stop_in_the_code_of_another_object_leaves_no_open_transaction() {
    let mut server = start().await;
    let (status, _) = ask(&server, "/do/b/insert?v=base&cpu=1").await;
    assert_eq!(status, 200);
    let parked = {
        let url = server.url("/do/b/park?cpu=1");
        tokio::spawn(async move {
            let response = super::harness::client()
                .get(url)
                .send()
                .await
                .expect("request");
            response.status().as_u16()
        })
    };
    tokio::time::sleep(Duration::from_millis(700)).await;
    let (status, body) = ask(&server, "/do/a/release?cpu=1").await;
    assert!(status >= 500, "the release answered {status}: {body}");
    assert!(parked.await.expect("the parked request") >= 500);
    super::harness::wait_until(
        "a write the object acknowledges after the stop",
        Duration::from_secs(30),
        || async {
            let (status, _) = ask(&server, "/do/b/insert?v=after&cpu=1").await;
            (status == 200).then_some(())
        },
    )
    .await;
    assert_eq!(rows(&server, "b", "&cpu=1").await, ["base", "after"]);
    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "b", "&cpu=1").await, ["base", "after"]);
}

/// The concurrency blocks that neighbours hold are theirs: a CPU stop of
/// another object does not end them, nor the events that wait behind them.
#[tokio::test]
async fn a_cpu_stop_does_not_end_the_blocks_of_neighbours() {
    let server = start().await;
    let request = |path: String| {
        let url = server.url(&path);
        tokio::spawn(async move {
            let response = super::harness::client()
                .get(url)
                .send()
                .await
                .expect("request");
            (
                response.status().as_u16(),
                response.text().await.unwrap_or_default(),
            )
        })
    };
    let blocks: Vec<_> = (0..10)
        .map(|n| request(format!("/do/n{n}/bcwslow?ms=2000&cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Each of these waits for its object's block to end.
    let waiting: Vec<_> = (0..10)
        .map(|n| request(format!("/do/n{n}/mem?cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (status, _) = ask(&server, "/do/a/over?mode=cpu&cpu=1").await;
    assert!(status >= 500);
    for (n, block) in blocks.into_iter().enumerate() {
        let (status, body) = block.await.expect("a block");
        assert_eq!((status, body.as_str()), (200, "block ok"), "block {n}");
    }
    for (n, wait) in waiting.into_iter().enumerate() {
        let (status, body) = wait.await.expect("an event behind a block");
        assert_eq!(status, 200, "event {n} behind a block: {body}");
    }
}

/// An object overruns every second for twenty seconds while its neighbours
/// work: none of their requests waits for ever, and each of them is served
/// when it is over.
#[tokio::test]
async fn neighbours_work_through_twenty_overruns_a_second_apart() {
    let server = start().await;
    let neighbours = ["n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"];
    for object in neighbours {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=base")).await;
        assert_eq!(status, 200);
    }
    let polling = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let pollers: Vec<_> = neighbours
        .into_iter()
        .map(|object| {
            let (url, polling) = (server.url(&format!("/do/{object}/mem")), polling.clone());
            tokio::spawn(async move {
                let mut served = 0_usize;
                while polling.load(std::sync::atomic::Ordering::Relaxed) {
                    let response = super::harness::client().get(&url).send().await;
                    served += usize::from(response.is_ok_and(|r| r.status().as_u16() == 200));
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                served
            })
        })
        .collect();
    for _ in 0..20 {
        let (status, _) = ask(&server, "/do/a/over?mode=garbage").await;
        assert!(status >= 500);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    polling.store(false, std::sync::atomic::Ordering::Relaxed);
    for poller in pollers {
        assert!(
            poller.await.expect("a poller") > 0,
            "a neighbour was never served"
        );
    }
    for object in neighbours {
        assert_eq!(rows(&server, object, "").await, ["base"], "{object}");
    }
}

/// Two objects of one loaded Worker, `n` and `a`, that each hold a row.
async fn seed_neighbours(server: &Server) {
    for object in ["n", "a"] {
        let (status, _) = ask(server, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
}

/// After the stop of `a`, its neighbour is served at once and both keep what
/// they stored.
async fn assert_both_serve_again(server: &Server) {
    let stopped = Instant::now();
    assert_eq!(rows(server, "n", "&cpu=1").await, ["base"]);
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the neighbour waited {:?}",
        stopped.elapsed()
    );
    assert_eq!(rows(server, "a", "&cpu=1").await, ["base"]);
}

/// The cleanup after a stop is bounded and stays in the host's hands: a script
/// that has made a field the harness reads into a loop cannot hold the isolate
/// with it. The caller keeps the error of the limit, the object restarts with
/// nothing half done, and the neighbours are served at once.
async fn assert_cleanup_is_bounded(sabotage: &str) {
    let server = start().await;
    seed_neighbours(&server).await;
    let (status, _) = ask(&server, &format!("/do/a/sabotage?how={sabotage}&cpu=1")).await;
    assert_eq!(status, 200);
    let how = if sabotage == "state" {
        "&how=state"
    } else {
        ""
    };
    let (status, body) = ask(&server, &format!("/do/a/txover?mode=cpu&cpu=1{how}")).await;
    assert!(
        status >= 500,
        "the stopped script answered {status}: {body}"
    );
    assert!(
        body.contains("CPU limit"),
        "the stopped script answered {status}: {body}"
    );
    let stopped = Instant::now();
    assert_eq!(rows(&server, "n", "&cpu=1").await, ["base"]);
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the neighbour waited {:?}",
        stopped.elapsed()
    );
    assert_eq!(rows(&server, "a", "&cpu=1").await, ["base"]);
}

#[tokio::test]
async fn a_script_that_replaces_the_discard_of_its_object_cannot_hold_the_isolate() {
    assert_cleanup_is_bounded("discard").await;
}

#[tokio::test]
async fn a_script_that_puts_a_loop_in_the_storage_of_its_object_cannot_hold_the_isolate() {
    assert_cleanup_is_bounded("storage").await;
}

#[tokio::test]
async fn a_script_that_replaces_the_methods_of_arrays_cannot_hold_the_isolate() {
    assert_cleanup_is_bounded("arrays").await;
}

#[tokio::test]
async fn a_script_that_puts_a_loop_in_a_field_of_its_transaction_cannot_hold_the_isolate() {
    assert_cleanup_is_bounded("state").await;
}

/// The calls the harness makes to end a block that a stop interrupted, and the
/// microtasks they let in, run code of the object: a loop there cannot hold the
/// isolate. The caller keeps the error of the limit and the object restarts.
async fn assert_block_cleanup_is_bounded(op: &str) {
    let server = start().await;
    seed_neighbours(&server).await;
    let (status, body) = ask(&server, &format!("/do/a/{op}?cpu=1")).await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "{op} answered {status}: {body}"
    );
    assert_both_serve_again(&server).await;
}

#[tokio::test]
async fn a_script_that_puts_a_loop_in_what_ending_its_block_reads_cannot_hold_the_isolate() {
    assert_block_cleanup_is_bounded("blockloop").await;
}

#[tokio::test]
async fn a_script_that_runs_a_loop_when_the_gate_of_its_block_settles_cannot_hold_the_isolate() {
    assert_block_cleanup_is_bounded("blockgate").await;
}

/// The same when it is the budget of the handler that ends the block.
#[tokio::test]
async fn a_block_the_handler_budget_ends_cannot_be_held_by_a_loop_in_its_cleanup() {
    let server = Server::start(
        "script-limits-facets",
        &[
            ("CELLD_V8_HEAP_LIMIT_MB", "32"),
            ("CELLD_HANDLER_BUDGET_S", "8"),
        ],
    )
    .await;
    seed_neighbours(&server).await;
    let (status, body) = ask(&server, "/do/a/hangblock?cpu=1").await;
    assert!(
        status >= 500 && body.contains("budget"),
        "answered {status}: {body}"
    );
    assert_both_serve_again(&server).await;
}

/// A constructor that overruns inside its own block, in an object that was
/// aborted and built again, is ended like any other block.
#[tokio::test]
async fn a_constructor_that_overruns_in_its_block_after_an_abort_cannot_hold_the_isolate() {
    let server = start().await;
    seed_neighbours(&server).await;
    assert_eq!(ask(&server, "/do/a/arm?cpu=1").await.0, 200);
    assert_eq!(ask(&server, "/do/a/abortfacet?cpu=1").await.0, 200);
    let (status, body) = ask(&server, "/do/a/late?cpu=1").await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "answered {status}: {body}"
    );
    assert_both_serve_again(&server).await;
}

/// What the harness keeps for an object rides on frames that code can reach
/// through the methods of the collections. It names a cell, and never hands out
/// the storage that could end another object.
#[tokio::test]
async fn code_cannot_reach_the_storage_of_another_object_through_the_harness_records() {
    let server = start().await;
    seed_neighbours(&server).await;
    assert_eq!(ask(&server, "/do/a/collect?cpu=1").await.0, 200);
    assert_eq!(ask(&server, "/do/n/touch?cpu=1").await.0, 200);
    let (status, body) = ask(&server, "/do/a/look?cpu=1").await;
    assert_eq!(status, 200, "{body}");
    let seen: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        seen["seen"].as_u64() > Some(0),
        "no record was collected: {body}"
    );
    assert_eq!(seen["reached"], 0, "a record handed out a storage: {body}");
}

/// The events that wait behind a block that a stop ends are honest ones, of its
/// object and of its neighbour, and they run to the end.
#[tokio::test]
async fn honest_events_queued_behind_a_stopped_block_run_to_the_end() {
    let server = std::sync::Arc::new(start().await);
    seed_neighbours(&server).await;
    let queued: Vec<_> = ["a", "n"]
        .into_iter()
        .map(|object| {
            let server = server.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                ask(&server, &format!("/do/{object}/busy?cpu=1&units=40")).await
            })
        })
        .collect();
    let (status, body) = ask(&server, "/do/a/bcw?mode=cpu&cpu=1").await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "answered {status}: {body}"
    );
    for event in queued {
        let (status, body) = event.await.unwrap();
        assert_eq!((status, body.as_str()), (200, "busy done"));
    }
}

/// The cleanup after the stop of an event settles promises, and code of
/// another object runs in them. Whatever that code does inside a transaction of
/// its object, the cleanup does not leave open: the object answers its next
/// event, and what it acknowledges then is what survives a restart.
async fn assert_cleanup_leaves_no_open_transaction_of_another_object(mode: &str) {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a", "b"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    let stopped = {
        let server = shared.clone();
        tokio::spawn(async move { ask(&server, "/do/a/gateblock?cpu=1").await })
    };
    let other = {
        let server = shared.clone();
        let path = format!("/do/b/aftergate?cpu=1&mode={mode}");
        tokio::spawn(async move { ask(&server, &path).await })
    };
    let (status, body) = stopped.await.unwrap();
    assert!(status >= 500, "the stopped block answered {status}: {body}");
    let (status, body) = other.await.unwrap();
    assert!(
        status >= 500,
        "the object of the cut code answered {status}: {body}"
    );
    let mut server = std::sync::Arc::try_unwrap(shared)
        .ok()
        .expect("no request is running");

    let acknowledged = super::harness::wait_until(
        "a write the object acknowledges after the cleanup",
        Duration::from_secs(30),
        || async {
            let (status, body) = ask(&server, "/do/b/insert?v=after&cpu=1").await;
            (status == 200).then_some(body)
        },
    )
    .await;
    assert_eq!(acknowledged, "inserted");
    assert_eq!(rows(&server, "b", "&cpu=1").await, ["base", "after"]);
    assert_eq!(rows(&server, "n", "&cpu=1").await, ["base"]);

    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "b", "&cpu=1").await, ["base", "after"]);
}

#[tokio::test]
async fn code_of_another_object_cut_off_in_a_transaction_by_the_cleanup_leaves_none_open() {
    assert_cleanup_leaves_no_open_transaction_of_another_object("cpu").await;
}

#[tokio::test]
async fn code_of_another_object_that_fills_the_heap_in_the_cleanup_resets_the_isolate() {
    assert_cleanup_leaves_no_open_transaction_of_another_object("garbage").await;
}

#[tokio::test]
async fn code_of_another_object_that_aborts_in_the_cleanup_leaves_none_open() {
    assert_cleanup_leaves_no_open_transaction_of_another_object("abort").await;
}
