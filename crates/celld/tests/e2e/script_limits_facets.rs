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
/// stopped. A stop for the CPU limit, like one for the heap, resets the isolate,
/// and the transaction rolls back whole: never the half that was written, not
/// before and not after the node is killed.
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

    assert!(
        answered >= 500,
        "the transaction was answered {answered}: {answer}"
    );
    let expected = vec!["base"];
    assert_eq!(rows(&server, "t", cpu).await, expected);
    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "t", cpu).await, expected);
}

#[tokio::test]
async fn a_cpu_stop_never_commits_half_of_the_transaction_of_a_neighbour() {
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
/// The blocks that neighbours hold, and the events that wait behind them, end at
/// once when a stop for the CPU limit resets the isolate: told why, not left to
/// wait for the 30 s limit of a block. The objects serve again with their data.
#[tokio::test]
async fn a_cpu_stop_ends_the_blocks_of_neighbours_at_once() {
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
    for n in 0..10 {
        assert_eq!(
            ask(&server, &format!("/do/n{n}/insert?v=base&cpu=1"))
                .await
                .0,
            200
        );
    }
    let blocks: Vec<_> = (0..10)
        .map(|n| request(format!("/do/n{n}/bcwslow?ms=20000&cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Each of these waits for its object's block to end.
    let waiting: Vec<_> = (0..10)
        .map(|n| request(format!("/do/n{n}/mem?cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (status, _) = ask(&server, "/do/a/over?mode=cpu&cpu=1").await;
    assert!(status >= 500);
    let stopped = Instant::now();
    for (n, block) in blocks.into_iter().enumerate() {
        let (status, body) = block.await.expect("a block");
        assert!(
            status >= 500 && body.contains("isolate was reset"),
            "block {n} answered {status}: {body}"
        );
    }
    for (n, wait) in waiting.into_iter().enumerate() {
        let (status, body) = wait.await.expect("an event behind a block");
        assert!(
            status >= 500,
            "event {n} behind a block answered {status}: {body}"
        );
    }
    assert!(
        stopped.elapsed() < Duration::from_secs(5),
        "the events waited {:?}",
        stopped.elapsed()
    );
    for n in 0..10 {
        assert_eq!(rows(&server, &format!("n{n}"), "&cpu=1").await, ["base"]);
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

/// The events that wait behind a block that a stop ends, of its object and of a
/// neighbour, are told at once, and both objects keep what they stored.
#[tokio::test]
async fn events_queued_behind_a_stopped_block_are_told_at_once() {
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
        assert!(status >= 500, "answered {status}: {body}");
    }
    assert_both_serve_again(&server).await;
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

/// Every object of the isolate answers its next event and keeps what it
/// committed, and what it acknowledges after the stop survives a restart of the
/// node. `idle` holds a promise chain in a field, which a stop that dropped the
/// queue of promise jobs can have cut.
async fn assert_every_object_serves_again(server: &mut Server, objects: &[&str], idle: &str) {
    let stopped = Instant::now();
    let ready = wait_for_text(server, &format!("/do/{idle}/useready?cpu=1")).await;
    assert!(
        ready == "fresh" || ready == "resolved",
        "the idle object answered {ready:?}"
    );
    assert!(
        stopped.elapsed() < Duration::from_secs(5),
        "the idle object waited {:?}",
        stopped.elapsed()
    );
    for object in objects {
        assert_eq!(rows(server, object, "&cpu=1").await, ["base"], "{object}");
        let acknowledged = super::harness::wait_until(
            "a write the object acknowledges after the stop",
            Duration::from_secs(30),
            || async {
                let (status, body) =
                    ask(server, &format!("/do/{object}/insert?v=after&cpu=1")).await;
                (status == 200).then_some(body)
            },
        )
        .await;
        assert_eq!(acknowledged, "inserted");
    }
    server.kill9();
    server.restart().await;
    for object in objects {
        assert_eq!(
            rows(server, object, "&cpu=1").await,
            ["base", "after"],
            "{object}"
        );
    }
}

/// A stop for the CPU limit, in the code of one object, while another waits for
/// a promise it settles and an idle one keeps a chain on that promise. V8 drops
/// the queue of promise jobs when a termination lands in them, and nobody can
/// say whose continuations it held, so the waiter must be told or served within
/// seconds, never left to wait for its budget.
async fn assert_stop_leaves_nobody_waiting(stopper: &str) {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a", "x", "f"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    assert_eq!(ask(&shared, "/do/f/armfield?cpu=1").await.0, 200);
    let waiter = {
        let server = shared.clone();
        tokio::spawn(async move { ask(&server, "/do/x/waitshared?cpu=1").await })
    };
    loop {
        let (_, count) = ask(&shared, "/do/x/waiters?cpu=1").await;
        if count != "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (status, body) = ask(&shared, &format!("/do/a/{stopper}&cpu=1")).await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "the stopped event answered {status}: {body}"
    );
    let stopped = Instant::now();
    let (status, body) = tokio::time::timeout(Duration::from_secs(6), waiter)
        .await
        .expect("the event that waited for the promise was never answered")
        .unwrap();
    assert!(
        (status, body.as_str()) == (200, "waiter done")
            || (status >= 500 && body.contains("was reset")),
        "the event that waited answered {status}: {body}"
    );
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the event that waited was answered after {:?}",
        stopped.elapsed()
    );
    let mut server = std::sync::Arc::try_unwrap(shared)
        .ok()
        .expect("no request is running");
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f").await;
}

#[tokio::test]
async fn a_cpu_stop_after_an_await_leaves_no_event_and_no_object_waiting_for_lost_work() {
    assert_stop_leaves_nobody_waiting("resolveloop?after=1").await;
}

#[tokio::test]
async fn a_cpu_stop_before_the_first_await_leaves_no_event_and_no_object_waiting_for_lost_work() {
    assert_stop_leaves_nobody_waiting("resolveloop?").await;
}

/// The code that overruns is the continuation of a promise that another object
/// settled; the object that settled it, and the others, serve again.
#[tokio::test]
async fn a_cpu_stop_in_the_continuation_of_another_objects_promise_leaves_nobody_waiting() {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a", "x", "f"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    assert_eq!(ask(&shared, "/do/f/armfield?cpu=1").await.0, 200);
    let overrunning = {
        let server = shared.clone();
        tokio::spawn(async move { ask(&server, "/do/x/overrunafter?cpu=1").await })
    };
    loop {
        let (_, count) = ask(&shared, "/do/x/waiters?cpu=1").await;
        if count != "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The turn that settled the promise ran the continuation, so it is the one
    // that is ended for the overrun.
    let (status, body) = ask(&shared, "/do/a/resolve?cpu=1").await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "the event that settled the promise answered {status}: {body}"
    );
    let (status, body) = tokio::time::timeout(Duration::from_secs(6), overrunning)
        .await
        .expect("the continuation that overran was never answered")
        .unwrap();
    assert!(status >= 500, "answered {status}: {body}");
    let mut server = std::sync::Arc::try_unwrap(shared)
        .ok()
        .expect("no request is running");
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f").await;
}

/// The code that overruns is the callback of a timer.
#[tokio::test]
async fn a_cpu_stop_in_a_timer_callback_leaves_nobody_waiting() {
    let mut server = start().await;
    for object in ["n", "a", "x", "f"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    assert_eq!(ask(&server, "/do/f/armfield?cpu=1").await.0, 200);
    let (status, body) = ask(&server, "/do/a/timerloop?cpu=1").await;
    assert!(status >= 500, "answered {status}: {body}");
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f").await;
}

/// Requests that share the isolate of one loaded Worker: when one of them is
/// stopped, the others are answered or told within seconds, and the Worker is
/// built again for the next request.
async fn assert_requests_in_flight_are_told(stopper: &str) {
    let shared = std::sync::Arc::new(start().await);
    let sleeper = {
        let server = shared.clone();
        tokio::spawn(async move { ask(&server, "/loops?kind=sleep").await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, body) = ask(&shared, &format!("/loops?kind={stopper}")).await;
    assert!(
        status >= 500 && body.contains("CPU limit"),
        "the stopped request answered {status}: {body}"
    );
    let stopped = Instant::now();
    let (status, body) = tokio::time::timeout(Duration::from_secs(6), sleeper)
        .await
        .expect("the request in flight was never answered")
        .unwrap();
    assert!(
        (status, body.as_str()) == (200, "slept") || (status >= 500 && body.contains("was reset")),
        "the request in flight answered {status}: {body}"
    );
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the request in flight was answered after {:?}",
        stopped.elapsed()
    );
    assert_eq!(wait_for_text(&shared, "/loops?kind=sleep").await, "slept");
}

#[tokio::test]
async fn a_request_in_flight_is_told_when_another_in_a_loaded_worker_is_stopped_after_an_await() {
    assert_requests_in_flight_are_told("awaitloop").await;
}

#[tokio::test]
async fn a_request_in_flight_is_told_when_another_in_a_loaded_worker_is_stopped_before_an_await() {
    assert_requests_in_flight_are_told("spin").await;
}

/// The release of a facet that its root aborts rejects what that facet had
/// queued, and the code of another object that waits for it runs in the same
/// call. Whatever that code does, the object answers its next request, and a
/// write it acknowledges survives a kill of the node. `rows_after_first` is
/// what the code itself committed.
async fn assert_release_of_a_facet_leaves_nothing(
    second: &'static str,
    answer: Option<&str>,
    committed: &[&str],
) {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a", "b"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    let queued = {
        let server = shared.clone();
        tokio::spawn(async move { ask(&server, "/do/a/queuetx?cpu=1").await })
    };
    let waiting = {
        let server = shared.clone();
        tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(15), ask(&server, second)).await
        })
    };
    loop {
        let (_, count) = ask(&shared, "/do/n/waiting?cpu=1").await;
        if count != "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    // A release that its watch cuts off resets the isolate, and the request
    // that asked for it is told, so its status is not asserted.
    let _ = ask(&shared, "/do/a/abortfacet?cpu=1").await;
    let (status, body) = waiting
        .await
        .unwrap()
        .expect("the object whose code ran in the release was never answered");
    match answer {
        Some(expected) => assert_eq!((status, body.as_str()), (200, expected)),
        None => assert!(status >= 500, "answered {status}: {body}"),
    }
    let _ = queued.await;
    let mut server = std::sync::Arc::try_unwrap(shared)
        .ok()
        .expect("no request is running");
    let acknowledged = super::harness::wait_until(
        "a write the object acknowledges after the release",
        Duration::from_secs(30),
        || async {
            let (status, body) = ask(&server, "/do/b/insert?v=after&cpu=1").await;
            (status == 200).then_some(body)
        },
    )
    .await;
    assert_eq!(acknowledged, "inserted");
    let expected: Vec<&str> = std::iter::once("base")
        .chain(committed.iter().copied())
        .chain(["after"])
        .collect();
    assert_eq!(rows(&server, "b", "&cpu=1").await, expected);
    assert_eq!(rows(&server, "n", "&cpu=1").await, ["base"]);
    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "b", "&cpu=1").await, expected);
}

#[tokio::test]
async fn code_cut_off_in_a_transaction_by_the_release_of_a_facet_loses_no_acknowledged_write() {
    assert_release_of_a_facet_leaves_nothing("/do/b/aftergate?cpu=1&mode=cpu", None, &[]).await;
}

#[tokio::test]
async fn code_cut_off_in_an_async_transaction_by_the_release_of_a_facet_loses_no_acknowledged_write(
) {
    assert_release_of_a_facet_leaves_nothing("/do/b/aftergateasync?cpu=1", None, &[]).await;
}

#[tokio::test]
async fn an_object_that_runs_a_transaction_in_the_release_of_a_facet_is_answered() {
    assert_release_of_a_facet_leaves_nothing(
        "/do/b/aftergatetx?cpu=1",
        Some("honest done"),
        &["honest"],
    )
    .await;
}
