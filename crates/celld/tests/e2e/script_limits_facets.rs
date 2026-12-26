//! Durable Objects that run as facets of a loaded Worker share its isolate. A
//! script of one that is stopped for a limit does not harm the others when the
//! stop fell in synchronous code, where the queue of promise jobs is as it was.
//! A stop for the heap, or for the CPU limit inside the promise jobs, resets the
//! isolate and restarts all of them, with nothing half done.

#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

use super::harness::Server;
use super::script_limits::{ask, rows_of, wait_for_text};

const SMALL_HEAP: &[(&str, &str)] = &[("CELLD_V8_HEAP_LIMIT_MB", "32")];

/// Which limit stops the script, and where.
#[derive(Clone, Copy)]
enum Stop {
    Heap,
    /// The CPU limit, in the constructor of an object that was aborted: nothing
    /// runs before it, so the stop is in synchronous code, the queue of promise
    /// jobs is as it was, and the neighbours go on.
    Cpu,
    /// The CPU limit, in the code of a handler, which V8 runs inside its loop of
    /// promise jobs: it drops its queue, so the isolate is reset.
    CpuInHandler,
}

impl Stop {
    /// Make the object `a` overrun, and answer what the request that did got.
    async fn trigger(self, server: &Server) -> (u16, String) {
        match self {
            Stop::Heap => ask(server, "/do/a/over?mode=garbage").await,
            Stop::CpuInHandler => ask(server, "/do/a/bcw?mode=cpu&cpu=1").await,
            Stop::Cpu => {
                assert_eq!(ask(server, "/do/a/armctor?cpu=1").await.0, 200);
                assert_eq!(ask(server, "/do/a/abortfacet?cpu=1").await.0, 200);
                ask(server, "/do/a/rows?cpu=1").await
            }
        }
    }

    /// What the caller of the stopped script is told.
    fn error_text(self) -> &'static str {
        match self {
            Stop::Heap => "memory limit",
            Stop::Cpu | Stop::CpuInHandler => "CPU limit",
        }
    }

    fn cpu(self) -> &'static str {
        match self {
            Stop::Heap => "",
            Stop::Cpu | Stop::CpuInHandler => "&cpu=1",
        }
    }

    /// Whether the isolate is reset.
    fn resets(self) -> bool {
        !matches!(self, Stop::Cpu)
    }
}

/// Whether the node logged a reset of an isolate.
fn logged_a_reset(server: &Server) -> bool {
    server.log_text().contains("isolate_reset")
}

async fn start() -> Server {
    Server::start("script-limits-facets", SMALL_HEAP).await
}

async fn rows(server: &Server, object: &str, cpu: &str) -> Vec<String> {
    rows_of(&wait_for_text(server, &format!("/do/{object}/rows?x=1{cpu}")).await)
}

/// A neighbour holds a transaction open while another object of its isolate is
/// stopped. After a stop in synchronous code (a constructor) it commits as if
/// nothing had happened. After a stop that resets the isolate it rolls back whole: never the
/// half that was written, not before and not after the node is killed.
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
    let (status, body) = stop.trigger(&server).await;
    assert!(status >= 500, "the overrun answered {status}: {body}");
    assert!(
        body.contains(stop.error_text()),
        "the overrun answered {status}: {body}"
    );
    let (answered, answer) = neighbour.await.expect("the neighbour's request");
    assert_eq!(logged_a_reset(&server), stop.resets());

    let expected: Vec<&str> = if stop.resets() {
        assert!(
            answered >= 500,
            "the transaction was answered {answered}: {answer}"
        );
        vec!["base"]
    } else {
        assert_eq!((answered, answer.as_str()), (200, "committed T"));
        vec!["base", "T-1", "T-2"]
    };
    assert_eq!(rows(&server, "t", cpu).await, expected);
    server.kill9();
    server.restart().await;
    assert_eq!(rows(&server, "t", cpu).await, expected);
}

#[tokio::test]
async fn a_cpu_stop_in_a_constructor_leaves_the_transaction_of_a_neighbour_alone() {
    assert_neighbour_transaction(Stop::Cpu).await;
}

#[tokio::test]
async fn a_cpu_stop_in_a_handler_never_commits_half_of_the_transaction_of_a_neighbour() {
    assert_neighbour_transaction(Stop::CpuInHandler).await;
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

/// Neighbours each hold a concurrency block, with an event waiting behind it.
/// After a stop in synchronous code the blocks are theirs, and they and the
/// events behind them end as they would have. After a stop that resets the
/// isolate they end at once, told why, not left to wait for the 30 s limit of a
/// block; and the objects serve again with their data.
async fn assert_blocks_of_neighbours(stop: Stop) {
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
        .map(|n| request(format!("/do/n{n}/bcwslow?ms=2000&cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Each of these waits for its object's block to end.
    let waiting: Vec<_> = (0..10)
        .map(|n| request(format!("/do/n{n}/mem?cpu=1")))
        .collect();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (status, _) = stop.trigger(&server).await;
    assert!(status >= 500);
    let stopped = Instant::now();
    for (n, block) in blocks.into_iter().enumerate() {
        let (status, body) = block.await.expect("a block");
        if stop.resets() {
            assert!(
                status >= 500 && body.contains("isolate was reset"),
                "block {n} answered {status}: {body}"
            );
        } else {
            assert_eq!((status, body.as_str()), (200, "block ok"), "block {n}");
        }
    }
    for (n, wait) in waiting.into_iter().enumerate() {
        let (status, body) = wait.await.expect("an event behind a block");
        if stop.resets() {
            assert!(
                status >= 500,
                "event {n} behind a block answered {status}: {body}"
            );
        } else {
            assert_eq!(status, 200, "event {n} behind a block: {body}");
        }
    }
    assert_eq!(logged_a_reset(&server), stop.resets());
    if stop.resets() {
        assert!(
            stopped.elapsed() < Duration::from_secs(2),
            "the events waited {:?}",
            stopped.elapsed()
        );
    }
    for n in 0..10 {
        assert_eq!(rows(&server, &format!("n{n}"), "&cpu=1").await, ["base"]);
    }
}

#[tokio::test]
async fn a_cpu_stop_in_a_constructor_does_not_end_the_blocks_of_neighbours() {
    assert_blocks_of_neighbours(Stop::Cpu).await;
}

#[tokio::test]
async fn a_cpu_stop_in_a_handler_ends_the_blocks_of_neighbours_at_once() {
    assert_blocks_of_neighbours(Stop::CpuInHandler).await;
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
/// node. `idle` holds a promise chain in a field: when the stop reset the
/// isolate the chain is gone and the object starts a new one; when it did not,
/// the chain went on and is settled.
async fn assert_every_object_serves_again(
    server: &mut Server,
    objects: &[&str],
    idle: &str,
    resets: bool,
) {
    let stopped = Instant::now();
    let ready = wait_for_text(server, &format!("/do/{idle}/useready?cpu=1")).await;
    assert_eq!(ready, if resets { "fresh" } else { "resolved" });
    assert!(
        stopped.elapsed() < Duration::from_secs(5),
        "the idle object waited {:?}",
        stopped.elapsed()
    );
    assert_eq!(logged_a_reset(server), resets);
    for object in objects {
        // The waiter that went on committed its row.
        let kept: Vec<&str> = if !resets && *object == "x" {
            vec!["base", "waiter"]
        } else {
            vec!["base"]
        };
        assert_eq!(rows(server, object, "&cpu=1").await, kept, "{object}");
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
        let mut expected: Vec<&str> = if !resets && *object == "x" {
            vec!["base", "waiter"]
        } else {
            vec!["base"]
        };
        expected.push("after");
        assert_eq!(rows(server, object, "&cpu=1").await, expected, "{object}");
    }
}

/// A stop for the CPU limit, in the code of one object, while another waits for
/// a promise it settles and an idle one keeps a chain on that promise. V8 drops
/// the queue of promise jobs when a termination lands in them and keeps it when
/// one lands in synchronous code. After the first the isolate is reset, and the
/// waiter is told within seconds, never left to wait for its budget; a neighbour
/// loses its memory state but not what it committed. After the second the
/// waiter's continuation runs, and the neighbours are as they were. `stoppers`
/// are the requests to the object that overruns, the last of which does.
async fn assert_stop_leaves_nobody_waiting(stoppers: &[&str], resets: bool) {
    assert_stop_by_leaves_nobody_waiting(stoppers, resets, "CPU limit").await;
}

/// The same for any stop, with the text the stopped event is told.
async fn assert_stop_by_leaves_nobody_waiting(stoppers: &[&str], resets: bool, text: &str) {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a", "x", "f"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    assert_eq!(ask(&shared, "/do/f/armfield?cpu=1").await.0, 200);
    assert_eq!(ask(&shared, "/do/n/mem?cpu=1").await.1, "{\"mem\":1}");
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
    let (last, before) = stoppers.split_last().expect("a request that overruns");
    for request in before {
        assert_eq!(ask(&shared, &format!("/do/a/{request}")).await.0, 200);
    }
    let (status, body) = ask(&shared, &format!("/do/a/{last}")).await;
    assert!(
        status >= 500 && body.contains(text),
        "the stopped event answered {status}: {body}"
    );
    let stopped = Instant::now();
    let (status, body) = tokio::time::timeout(Duration::from_secs(6), waiter)
        .await
        .expect("the event that waited for the promise was never answered")
        .unwrap();
    if resets {
        assert!(
            status >= 500 && body.contains("was reset"),
            "the event that waited answered {status}: {body}"
        );
    } else {
        assert_eq!((status, body.as_str()), (200, "waiter done"));
    }
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the event that waited was answered after {:?}",
        stopped.elapsed()
    );
    let expected = if resets { "{\"mem\":1}" } else { "{\"mem\":2}" };
    assert_eq!(wait_for_text(&shared, "/do/n/mem?cpu=1").await, expected);
    let mut server = std::sync::Arc::try_unwrap(shared)
        .ok()
        .expect("no request is running");
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f", resets).await;
}

#[tokio::test]
async fn a_cpu_stop_after_an_await_resets_the_isolate_and_leaves_nobody_waiting() {
    assert_stop_leaves_nobody_waiting(&["resolveloop?cpu=1&after=1"], true).await;
}

#[tokio::test]
async fn a_cpu_stop_after_a_timer_resets_the_isolate_and_leaves_nobody_waiting() {
    assert_stop_leaves_nobody_waiting(&["laterloop?cpu=1"], true).await;
}

/// The code of a handler is run by V8 inside its loop of promise jobs, so a stop
/// at the start of one is not a stop in synchronous code.
#[tokio::test]
async fn a_cpu_stop_at_the_start_of_a_handler_resets_the_isolate_and_leaves_nobody_waiting() {
    assert_stop_leaves_nobody_waiting(&["resolveloop?cpu=1"], true).await;
}

/// The constructor of an object that was aborted overruns: nothing has run
/// before it, so the stop is in synchronous code.
#[tokio::test]
async fn a_cpu_stop_in_a_constructor_leaves_the_neighbours_as_they_are() {
    assert_stop_leaves_nobody_waiting(&["armctor?cpu=1", "abortfacet?cpu=1", "rows?cpu=1"], false)
        .await;
}

/// The code that overruns is the continuation of a promise that another object
/// settled: the isolate is reset, and the object that settled it, and the others,
/// serve again.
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
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f", true).await;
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
    assert_every_object_serves_again(&mut server, &["n", "a", "x", "f"], "f", true).await;
}

/// Requests that share the isolate of one loaded Worker: when one of them is
/// stopped, the others are answered or told within seconds, and the Worker is
/// built again for the next request.
async fn assert_requests_in_flight_are_told(stopper: &str, resets: bool) {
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
    if resets {
        assert!(
            status >= 500 && body.contains("was reset"),
            "the request in flight answered {status}: {body}"
        );
    } else {
        assert_eq!((status, body.as_str()), (200, "slept"));
    }
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the request in flight was answered after {:?}",
        stopped.elapsed()
    );
    assert_eq!(logged_a_reset(&shared), resets);
    assert_eq!(wait_for_text(&shared, "/loops?kind=sleep").await, "slept");
}

/// The entrypoint of a stateless loaded Worker is called straight from the host,
/// so a stop in its synchronous part leaves the queue as it was: the request in
/// flight in the same isolate goes on.
#[tokio::test]
async fn a_request_in_flight_goes_on_when_another_in_a_loaded_worker_is_stopped_before_an_await() {
    assert_requests_in_flight_are_told("spin", false).await;
}

#[tokio::test]
async fn a_request_in_flight_is_told_when_another_in_a_loaded_worker_is_stopped_after_an_await() {
    assert_requests_in_flight_are_told("awaitloop", true).await;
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

/// What an object that overruns again and again costs its neighbour. Every
/// overrun after an await resets the isolate, so without a hold the object would
/// reset it as fast as its requests come, and the neighbour would answer little
/// but errors. The facets of a root stay closed for five seconds after a second
/// overrun within five, as the root of a Durable Object does for its own restart.
/// Returns what the neighbour was answered, the resets, and the overruns tried.
async fn storm(seconds: u64) -> (u32, u32, usize, u32) {
    let shared = std::sync::Arc::new(start().await);
    for object in ["n", "a"] {
        let (status, _) = ask(&shared, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    let end = Instant::now() + Duration::from_secs(seconds);
    let looping = {
        let server = shared.clone();
        tokio::spawn(async move {
            let mut tried = 0;
            while Instant::now() < end {
                let _ = ask(&server, "/do/a/bcw?mode=cpu&cpu=1").await;
                tried += 1;
            }
            tried
        })
    };
    let (mut good, mut bad) = (0, 0);
    while Instant::now() < end {
        if ask(&shared, "/do/n/rows?cpu=1").await.0 == 200 {
            good += 1;
        } else {
            bad += 1;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let tried = looping.await.unwrap();
    let resets = shared.log_text().matches("isolate_reset").count();
    eprintln!("STORM overruns tried={tried} neighbour good={good} bad={bad} resets={resets}");
    (good, bad, resets, tried)
}

#[tokio::test]
async fn an_object_that_overruns_for_twenty_seconds_resets_the_isolate_a_bounded_number_of_times() {
    let (good, bad, resets, _) = storm(20).await;
    assert!(resets <= 14, "the isolate was reset {resets} times");
    assert!(bad <= 14, "the neighbour got {bad} errors");
    assert!(good >= 100, "the neighbour got {good} answers");
}

/// An event answers and leaves a continuation that waits for a promise another
/// event settles; when it runs, it starts an operation that is refused, because
/// the event that started it is gone, and handles the refusal. `query` is what
/// the handler does, and `resolver` the request that settles the promise.
async fn assert_left_continuation(query: &str, resolver: &str, resets: bool) {
    let server = start().await;
    for object in ["n", "a", "b"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    let (status, body) = ask(&server, &format!("/do/b/leave?cpu=1&{query}")).await;
    assert_eq!((status, body.as_str()), (200, "left"));
    // The loop runs in a turn of its own, so the event that settled the promise
    // may have answered by then; it is the isolate that is reset.
    let (status, body) = ask(&server, &format!("/do/a/{resolver}?cpu=1")).await;
    if !resets {
        assert_eq!(status, 200, "the event that settled it answered: {body}");
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(logged_a_reset(&server), resets);
    assert_eq!(rows(&server, "n", "&cpu=1").await, ["base"]);
    assert_eq!(rows(&server, "a", "&cpu=1").await, ["base"]);
}

/// Honest work in the handler of a refusal, longer than a cleanup is given, is
/// the script's own, on the clock of the event whose turn runs it: it is not a
/// cleanup that ran too long, and no object is reset.
#[tokio::test]
async fn honest_work_in_what_catches_a_refused_operation_resets_nothing() {
    assert_left_continuation("honest=800", "resolve", false).await;
}

#[tokio::test]
async fn honest_work_in_what_catches_a_refused_operation_in_a_later_turn_resets_nothing() {
    assert_left_continuation("honest=800", "resolvelater", false).await;
}

/// A loop there is stopped by the CPU limit of the event whose turn runs it, in
/// a later turn too, and the isolate is reset.
#[tokio::test]
async fn a_loop_in_what_catches_a_refused_operation_is_stopped_and_resets_the_isolate() {
    assert_left_continuation("loop=1", "resolvelater", true).await;
}

/// An object that aborts, or whose code calls `process.exit()`, ends its own
/// event and nothing else: the event that waited for a promise it settled goes
/// on, the neighbours keep their memory, and no isolate is reset. V8 is not
/// stopped, because that drops the continuations of every other event.
#[tokio::test]
async fn an_abort_in_a_handler_leaves_the_neighbours_as_they_are() {
    assert_stop_by_leaves_nobody_waiting(&["abort?cpu=1"], false, "by the object").await;
}

#[tokio::test]
async fn an_abort_after_an_await_leaves_the_neighbours_as_they_are() {
    assert_stop_by_leaves_nobody_waiting(&["abortafter?cpu=1"], false, "by the object").await;
}

#[tokio::test]
async fn an_abort_in_a_timer_leaves_the_neighbours_as_they_are() {
    assert_stop_by_leaves_nobody_waiting(&["aborttimer?cpu=1"], false, "by the object").await;
}

#[tokio::test]
async fn process_exit_after_an_await_leaves_the_neighbours_as_they_are() {
    assert_stop_by_leaves_nobody_waiting(&["exitafter?cpu=1"], false, "process.exit(3)").await;
}

/// The abort comes in a call from another object, through a stub.
#[tokio::test]
async fn an_abort_in_a_call_from_another_object_leaves_the_neighbours_as_they_are() {
    // The root of `a` makes the call: the request goes to the root's own path.
    assert_stop_by_leaves_nobody_waiting(&["abort-by-call?cpu=1"], false, "by the object").await;
}

/// What code does after it caught the error of its own abort: nothing that
/// counts. The event fails, the object refuses what the code asks of it, and no
/// other event or object of the isolate is held or told.
async fn assert_an_aborted_object_is_dead(op: &str, may_reset: bool) -> Server {
    let server = start().await;
    for object in ["n", "a"] {
        let (status, _) = ask(&server, &format!("/do/{object}/insert?v=base&cpu=1")).await;
        assert_eq!(status, 200);
    }
    assert_eq!(ask(&server, "/do/n/mem?cpu=1").await.1, "{\"mem\":1}");
    let (status, body) = ask(&server, &format!("/do/a/{op}?cpu=1")).await;
    // A loop that retries refused calls is cut off after its 100 ms, and told
    // that; any other code is told the abort.
    assert!(
        status >= 500 && (may_reset || body.contains("by the object")),
        "{op}: the aborted event answered {status}: {body}"
    );
    let stopped = Instant::now();
    let expected = if may_reset {
        "{\"mem\":1}"
    } else {
        "{\"mem\":2}"
    };
    let mem = wait_for_text(&server, "/do/n/mem?cpu=1").await;
    assert!(
        mem == expected || (may_reset && mem == "{\"mem\":2}"),
        "{op}: the neighbour answered {mem}"
    );
    assert!(
        stopped.elapsed() < Duration::from_secs(5),
        "{op}: the neighbour waited {:?}",
        stopped.elapsed()
    );
    assert_eq!(
        wait_for_text(&server, "/do/a/rows?cpu=1").await,
        "[\"base\"]",
        "{op}"
    );
    server
}

#[tokio::test]
async fn code_that_catches_an_abort_does_not_survive_it() {
    let server = assert_an_aborted_object_is_dead("abortcatch", false).await;
    // What the script caught is its error, with the reason and nothing internal.
    let caught = wait_for_text(&server, "/do/n/caught?cpu=1").await;
    let caught: serde_json::Value = serde_json::from_str(&caught).unwrap();
    assert_eq!(caught["message"], "by the object", "{caught}");
    assert!(
        !caught["stack"].as_str().unwrap().contains("__CELLD"),
        "{caught}"
    );
}

#[tokio::test]
async fn a_block_started_after_an_abort_does_not_hold_the_object() {
    assert_an_aborted_object_is_dead("abortblock", false).await;
}

#[tokio::test]
async fn a_loop_that_retries_refused_calls_after_an_abort_cannot_hold_the_isolate() {
    assert_an_aborted_object_is_dead("abortspin", true).await;
}

#[tokio::test]
async fn an_aborted_object_refuses_its_storage_though_the_script_clears_its_flag() {
    assert_an_aborted_object_is_dead("abortunlock", false).await;
}

#[tokio::test]
async fn a_retried_call_after_an_abort_leaves_nothing_for_the_next_turn() {
    assert_an_aborted_object_is_dead("abortretry", false).await;
}
