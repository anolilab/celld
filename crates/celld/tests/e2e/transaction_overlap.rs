// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

// A black-box test bounding a wait from the outside is not inside the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

//! Overlapping `storage.transaction()` calls from one event all run and
//! commit. They used to wait on each other until the 30 s
//! `blockConcurrencyWhile` limit reset the object.

use std::time::Duration;

use serde_json::Value;

use super::harness::{wait_until, Server, ONE_ISOLATE};

/// Run one mode and check every transaction ran once and committed.
async fn assert_all_commit(mode: &str, labels: &[&str]) {
    let server = Server::start("transaction-overlap", &[]).await;
    // Well under the 30 s limit that used to end the stall, so a regression
    // fails here and not after it.
    let response = tokio::time::timeout(
        Duration::from_secs(15),
        reqwest::get(server.url(&format!("/?mode={mode}"))),
    )
    .await
    .unwrap_or_else(|_| panic!("{mode}: the transactions stalled"))
    .expect("request");
    let body: Value = response.json().await.expect("json body");
    let log: Vec<&str> = body["log"]
        .as_array()
        .expect("log")
        .iter()
        .map(|entry| entry.as_str().expect("log line"))
        .collect();
    for label in labels {
        assert_eq!(
            log.iter()
                .filter(|entry| entry.ends_with("callback ran"))
                .count(),
            labels.len(),
            "{mode}: every callback ran once: {log:?}"
        );
        assert!(
            log.contains(&format!("{label} ok").as_str()),
            "{mode}: {label} committed: {log:?}"
        );
        assert_eq!(
            body["stored"][*label],
            format!("{label}-committed"),
            "{mode}: {body}"
        );
    }
}

#[tokio::test]
async fn a_transaction_started_after_an_await_on_another_commits() {
    assert_all_commit("overlap-then-third", &["a", "b", "c"]).await;
}

#[tokio::test]
async fn a_background_transaction_and_the_handlers_all_commit() {
    assert_all_commit(
        "background-settle",
        &["stage", "claim-next", "settle", "rearm"],
    )
    .await;
}

/// A transaction queued behind one whose callback never settles waits for the
/// object's reset at the block limit, which rejects it.
#[tokio::test]
async fn a_transaction_queued_behind_a_stalled_one_is_rejected_when_the_object_resets() {
    // The fixture keeps the outcome in a module global, so every request must
    // run in the one isolate.
    let server = Server::start("transaction-overlap", ONE_ISOLATE).await;
    assert_eq!(server.get_text("/?mode=stall-start").await, "started");
    // The block limit is 30 s; the reset then rejects what is queued.
    let outcome = wait_until(
        "the queued transaction to settle",
        Duration::from_secs(60),
        || async {
            let outcome = server.get_text("/?mode=stall-outcome").await;
            (outcome != "pending").then_some(outcome)
        },
    )
    .await;
    assert!(
        outcome.starts_with("rejected: "),
        "the queued transaction ended as {outcome:?}"
    );
}

/// A `blockConcurrencyWhile` called after a transaction that still waits for
/// its place waits for that transaction and does not take the gate ahead of
/// it. Its body awaits the transaction, which would otherwise wait for the
/// gate the body holds, until the reset 30 s later.
#[tokio::test]
async fn a_block_that_awaits_a_queued_transaction_completes() {
    assert_all_commit("block-after-queued", &["first", "second"]).await;
}

/// A constructor that starts a transaction and then takes a block holds the
/// first event back until the block is done, though the block waits for the
/// transaction ahead of it before it takes the gate.
#[tokio::test]
async fn a_constructor_block_queued_behind_a_transaction_still_holds_the_first_event() {
    let server = Server::start("transaction-overlap", &[]).await;
    let order: Value = server.get_json("/starter").await;
    assert_eq!(
        order,
        serde_json::json!(["block done", "event ran"]),
        "{order}"
    );
}

/// Parks event B inside the object `prefix` names, waits until it is parked,
/// then runs event A and reports how both ended, bounded from the outside well
/// under the 30 s block limit that used to end a stall.
async fn run_parked_and_second(prefix: &str, parked: &str, second: &str) -> (String, String) {
    let server = Server::start("transaction-overlap", &[]).await;
    let parked = {
        let (client, url) = (
            reqwest::Client::new(),
            server.url(&format!("/{prefix}/{parked}")),
        );
        tokio::spawn(async move { client.get(url).send().await.expect("b").text().await })
    };
    wait_until("event B to park", Duration::from_secs(10), || async {
        (server.get_text(&format!("/{prefix}/parked")).await == "true").then_some(())
    })
    .await;
    let second = tokio::time::timeout(
        Duration::from_secs(15),
        server.get_text(&format!("/{prefix}/{second}")),
    )
    .await
    .unwrap_or_else(|_| panic!("{prefix}: the second event stalled"));
    let parked = tokio::time::timeout(Duration::from_secs(15), parked)
        .await
        .unwrap_or_else(|_| panic!("{prefix}: event B stalled"))
        .expect("join")
        .expect("b body");
    (parked, second)
}

/// A transaction that took its slot behind another event's does not run under
/// that event's gate when the slot frees: it waits for the gate like any other
/// caller, so the first event's block ends without waiting for it.
#[tokio::test]
async fn a_transaction_queued_behind_another_events_does_not_ride_its_gate() {
    let (b, a) = run_parked_and_second("rider", "b", "a").await;
    assert_eq!((b.as_str(), a.as_str()), ("b ok", "a ok"));
}

/// An event that holds the gate by a plain block runs its own transaction ahead
/// of one another event queued for the gate.
#[tokio::test]
async fn a_gate_holders_transaction_does_not_wait_for_one_queued_behind_its_gate() {
    let (b, held) = run_parked_and_second("holder", "b", "held").await;
    assert_eq!((b.as_str(), held.as_str()), ("b ok", "held ok"));
}

/// A block taken by an event that is not the holder is queued like a
/// transaction: B holds the gate by a block, and A's block, which awaits a
/// transaction, does not wait for B's block to drain.
#[tokio::test]
async fn a_block_from_another_event_does_not_deadlock_with_the_holders_drain() {
    let (a, b) = run_parked_and_second("pair", "a", "b").await;
    assert_eq!((a.as_str(), b.as_str()), ("a ok", "b ok"));
}

/// A transaction a constructor starts and does not await holds the first event
/// back until it has committed, without a block of its own.
#[tokio::test]
async fn a_constructor_transaction_without_a_block_holds_the_first_event() {
    let server = Server::start("transaction-overlap", &[]).await;
    let order: Value = server.get_json("/mig").await;
    assert_eq!(
        order,
        serde_json::json!(["migration done", "event ran"]),
        "{order}"
    );
}

/// A transaction queued behind another event's is not lost when the event that
/// queued it answers first, over HTTP or RPC, with or without `waitUntil`.
#[tokio::test]
async fn a_queued_transaction_is_not_lost_when_its_event_answers_first() {
    let server = Server::start("transaction-overlap", &[]).await;
    for (how, wu) in [("fetch", 0), ("fetch", 1), ("rpc", 0), ("rpc", 1)] {
        let name = format!("{how}-{wu}");
        let (park, hold) = if how == "rpc" {
            ("/late/rpc-park", "/late/rpc-hold")
        } else {
            ("/late/park", "/late/hold")
        };
        let parked = {
            let (client, url) = (
                reqwest::Client::new(),
                server.url(&format!("{park}?wu={wu}&name={name}")),
            );
            tokio::spawn(async move { client.get(url).send().await.expect("park").text().await })
        };
        wait_until("the event to park", Duration::from_secs(10), || async {
            (server.get_text(&format!("/late/parked?name={name}")).await == "true").then_some(())
        })
        .await;
        assert_eq!(
            server.get_text(&format!("{hold}?name={name}")).await,
            "held"
        );
        let answer = tokio::time::timeout(Duration::from_secs(15), parked)
            .await
            .unwrap_or_else(|_| panic!("{how} wu={wu}: the parked event stalled"))
            .expect("join")
            .expect("body");
        assert_eq!(answer, "answered", "{how} wu={wu}");
        let stored = wait_until(
            &format!("{how} wu={wu}: the queued transaction to commit"),
            Duration::from_secs(15),
            || async {
                let body: Value = server.get_json(&format!("/late/get?name={name}")).await;
                (body["late"] == 1).then_some(body)
            },
        )
        .await;
        assert_eq!(stored["first"], 1, "{how} wu={wu}: {stored}");
    }
}

/// Calls run in the order they were made: a transaction made after a block
/// starts after it, so its rollback cannot take the block's writes with it.
#[tokio::test]
async fn a_transaction_called_after_a_block_runs_after_it() {
    let server = Server::start("transaction-overlap", &[]).await;
    let body: Value = server.get_json("/order").await;
    let log: Vec<&str> = body["log"]
        .as_array()
        .expect("log")
        .iter()
        .map(|entry| entry.as_str().expect("entry"))
        .collect();
    assert_eq!(
        log,
        ["A", "B", "C start", "C end", "D", "D rejected"],
        "{body}"
    );
    assert_eq!(
        body["c"], 1,
        "the block's write survives D's rollback: {body}"
    );
}

/// A server whose one isolate runs every request, with a handler budget short
/// enough for a test to wait out and long enough to leave room either side of it. The `Line` object keeps its log in a module
/// global, and a Durable Object event's `waitUntil` limit is the handler budget.
async fn start_line(budget: &str) -> Server {
    Server::start(
        "transaction-overlap",
        &[
            ("CELLD_MAX_STATELESS_ISOLATES", "1"),
            ("CELLD_HANDLER_BUDGET_S", budget),
        ],
    )
    .await
}

/// Sends a request in the background and returns what it answered, which a
/// test of the line does not read: it reads the log.
fn send(server: &Server, path: &str) -> tokio::task::JoinHandle<()> {
    let (client, url) = (reqwest::Client::new(), server.url(path));
    tokio::spawn(async move {
        let _ = client.get(url).send().await;
    })
}

async fn line_state(server: &Server) -> Value {
    server.get_json("/line/state").await
}

async fn line_log(server: &Server) -> Vec<String> {
    log_lines(&line_state(server).await)
}

fn log_lines(state: &Value) -> Vec<String> {
    state["log"]
        .as_array()
        .expect("log")
        .iter()
        .map(|line| line.as_str().expect("line").to_owned())
        .collect()
}

/// The log, or nothing while the gate is shut: a request waits for it, and one
/// that waits out the handler budget is answered with an error.
async fn line_log_when_open(server: &Server) -> Option<Vec<String>> {
    let response = reqwest::get(server.url("/line/state")).await.ok()?;
    let state: Value = response.json().await.ok()?;
    Some(log_lines(&state))
}

async fn wait_for_parked(server: &Server, count: u64) {
    wait_until("the events to park", Duration::from_secs(10), || async {
        (line_state(server).await["parked"] == count).then_some(())
    })
    .await;
}

/// Three events queue behind a block that holds the gate for 5.5 s, each
/// answering at once with its transaction queued: `a` at 0.2 s, `b` at 3.0 s
/// and `c` at 3.3 s. The handler budget is 4 s from an answer, so `a` ends at
/// 4.2 s while its call waits for the block, and the others end after it. The
/// call of `a` is refused then, and its place is given up: `b` and `c` still
/// run in order once the block ends, and `a`'s callback never runs.
async fn assert_a_queued_event_ends_at_its_budget(mode: &str, resumed_by_holder: bool) {
    let server = start_line("4").await;
    let parked = [
        send(&server, "/line/park?name=b&after=3000&mode=wait-until"),
        send(
            &server,
            &if resumed_by_holder {
                format!("/line/park?name=a&resume=1&mode={mode}")
            } else {
                format!("/line/park?name=a&after=200&mode={mode}")
            },
        ),
        send(&server, "/line/park?name=c&after=3300&mode=wait-until"),
    ];
    wait_for_parked(&server, 3).await;
    assert_eq!(server.get_text("/line/hold?ms=5500").await, "held");
    wait_until("c to commit", Duration::from_secs(30), || async {
        line_log_when_open(&server)
            .await
            .is_some_and(|log| log.contains(&"c ok".to_owned()))
            .then_some(())
    })
    .await;
    assert_eq!(
        line_log(&server).await,
        [
            "hold start",
            "a rejected",
            "hold end",
            "b ran",
            "b ok",
            "c ran",
            "c ok"
        ],
        "{mode}: the ended event's call is refused at its budget, while the block \
         still holds the gate, and its callback never runs; the others run in order"
    );
    // The object still serves, and its readiness gate was not left rejected.
    let after = tokio::time::timeout(
        Duration::from_secs(10),
        server.get_text("/line/tx?name=after"),
    )
    .await
    .unwrap_or_else(|_| panic!("{mode}: the object stalled after the event ended"));
    assert_eq!(after, "after done", "{mode}");
    for request in parked {
        let _ = request.await;
    }
}

#[tokio::test]
async fn an_answered_event_queued_for_its_place_ends_at_its_budget() {
    assert_a_queued_event_ends_at_its_budget("", false).await;
}

/// The event is resumed in the holder's own turn, which makes its call there.
/// The call is counted on the event that made it, so that event ends at its
/// budget and the holder, whose turn drives the call, does not.
#[tokio::test]
async fn an_event_resumed_by_the_holder_and_queued_for_its_place_ends_at_its_budget() {
    assert_a_queued_event_ends_at_its_budget("", true).await;
}

#[tokio::test]
async fn a_wait_until_event_queued_for_its_place_ends_at_its_budget() {
    assert_a_queued_event_ends_at_its_budget("wait-until", false).await;
}

/// The event that holds the gate by a block ends at its budget while `c` is
/// queued behind it. The object resets: `c`, which was sent to the old object,
/// is refused and never runs, and an event that arrives afterwards runs on the
/// fresh one at once, not when the block's own limit would have ended it.
#[tokio::test]
async fn an_event_that_ends_while_it_holds_the_gate_leaves_the_line_open() {
    let server = start_line("4").await;
    let parked = send(&server, "/line/park?name=c&after=100&mode=await");
    wait_for_parked(&server, 1).await;
    assert_eq!(
        server.get_text("/line/hold?ms=20000&mode=wait-until").await,
        "held"
    );
    // A request that waits for the shut gate past the handler budget is
    // answered with an error, so it is asked again until the gate is open.
    wait_until(
        "the object to serve after the holder ended",
        Duration::from_secs(15),
        || async {
            let response = reqwest::get(server.url("/line/tx?name=after")).await.ok()?;
            (response.status().is_success() && response.text().await.ok()? == "after done")
                .then_some(())
        },
    )
    .await;
    let log = line_log(&server).await;
    assert!(
        !log.contains(&"c ran".to_owned()) && log.contains(&"after ok".to_owned()),
        "{log:?}"
    );
    let _ = parked.await;
}

/// A transaction whose callback throws gives its place to the next.
#[tokio::test]
async fn a_transaction_that_throws_gives_up_its_place() {
    let server = start_line("4").await;
    let log: Vec<String> = server.get_json("/line/throw").await;
    assert!(log.contains(&"first rejected".to_owned()), "{log:?}");
    assert!(log.contains(&"second ok".to_owned()), "{log:?}");
}

/// One isolate, so the `Nest` object's log is read from the one it was written in.
async fn start_nest() -> Server {
    Server::start("transaction-overlap", ONE_ISOLATE).await
}

async fn nest_log(server: &Server) -> Vec<String> {
    let state: Value = server.get_json("/nest/log").await;
    log_lines(&state)
}

/// Sends a request in the background and returns its answer.
fn fetch_text(server: &Server, path: &str) -> tokio::task::JoinHandle<String> {
    let (client, url) = (reqwest::Client::new(), server.url(path));
    tokio::spawn(async move {
        match client.get(url).send().await {
            Ok(response) => response.text().await.unwrap_or_default(),
            Err(error) => format!("request failed: {error}"),
        }
    })
}

async fn nest_parked(server: &Server, count: u64) {
    wait_until("the events to park", Duration::from_secs(10), || async {
        (server.get_json::<Value>("/nest/log").await["parked"] == count).then_some(())
    })
    .await;
}

async fn within(
    seconds: u64,
    what: &str,
    answer: impl std::future::Future<Output = String>,
) -> String {
    tokio::time::timeout(Duration::from_secs(seconds), answer)
        .await
        .unwrap_or_else(|_| panic!("{what} did not answer in {seconds} s"))
}

/// Event B resumes event A from its own turn, and A opens a transaction that
/// takes 400 ms. B, which is not the holder of the gate, asks for one 100 ms
/// later: it waits for A's, and is not told it started a transaction within one.
#[tokio::test]
async fn an_event_that_resumed_another_waits_for_the_transaction_it_opened() {
    let server = start_nest().await;
    let a = fetch_text(&server, "/nest/a-tx");
    nest_parked(&server, 1).await;
    let b = within(15, "b", async { server.get_text("/nest/b-tx").await }).await;
    assert_eq!(b, "b ok");
    assert_eq!(within(15, "a", async { a.await.expect("a") }).await, "a ok");
    assert_eq!(
        nest_log(&server).await,
        ["a ran", "a end", "b ran", "b end"]
    );
}

/// A, resumed by B, starts a job that sleeps and then opens a transaction, and
/// waits for the job inside its block. The job is A's own work and nests under
/// A's block: it does not wait for the block it is part of.
#[tokio::test]
async fn a_job_of_a_resumed_event_nests_under_the_block_that_awaits_it() {
    let server = start_nest().await;
    let a = fetch_text(&server, "/nest/a-job");
    nest_parked(&server, 1).await;
    let b = fetch_text(&server, "/nest/resume?stay=2000");
    assert_eq!(within(10, "a", async { a.await.expect("a") }).await, "a ok");
    assert_eq!(b.await.expect("b"), "resumed");
}

/// A block hands a callback to another object, which calls it back. The callback
/// opens a transaction on the object whose block is running, and nests under
/// that block, which waits for the call that carries it.
#[tokio::test]
async fn a_callback_a_block_hands_out_nests_under_the_block() {
    let server = start_nest().await;
    let answer = within(10, "the block", async {
        server.get_text("/nest/callback").await
    })
    .await;
    assert_eq!(answer, "ok");
}

/// What nests under a block or a transaction, and does not wait for it.
#[tokio::test]
async fn calls_that_belong_to_a_block_nest_under_it() {
    let server = start_nest().await;
    for path in ["/nest/method", "/nest/far", "/nest/wait-until"] {
        let answer = within(10, path, async { server.get_text(path).await }).await;
        assert_eq!(answer, "ok", "{path}");
    }
    let a = fetch_text(&server, "/nest/a-wait-until");
    nest_parked(&server, 1).await;
    assert_eq!(server.get_text("/nest/resume").await, "resumed");
    assert_eq!(
        within(10, "a", async { a.await.expect("a") }).await,
        "a ok",
        "the holder waits for its own waitUntil transaction, resumed by another event"
    );
}

/// A waiter queued behind the gate is refused as soon as the object is aborted,
/// by the event that holds the gate or by a third event, and does not wait for
/// its own handler budget.
async fn assert_a_waiter_is_released_by_an_abort(holder: &str, aborter: Option<&str>) {
    let server = start_nest().await;
    let waiter = fetch_text(&server, "/nest/waiter");
    let aborting = aborter.map(|path| fetch_text(&server, path));
    nest_parked(&server, 1 + u64::from(aborter.is_some())).await;
    let held = server.get_text(holder).await;
    let answer = within(10, "the waiter", async { waiter.await.expect("waiter") }).await;
    assert!(
        !answer.contains("waiter ok"),
        "the transaction ran on the object that was aborted: {answer} ({held})"
    );
    if let Some(aborting) = aborting {
        let _ = aborting.await;
    }
}

#[tokio::test]
async fn an_abort_by_the_holder_releases_a_waiting_event() {
    assert_a_waiter_is_released_by_an_abort("/nest/hold-then-abort", None).await;
}

#[tokio::test]
async fn an_abort_by_a_third_event_releases_a_waiting_event() {
    assert_a_waiter_is_released_by_an_abort("/nest/hold", Some("/nest/aborter")).await;
}

/// A block that waits for a transaction another event starts after the block
/// began does not see it run: the transaction is a block of its own, and takes
/// its place behind the one that waits for it. The block ends at its 30 s limit
/// and the object is reset, as in workerd, where `transaction()` is
/// `blockConcurrencyWhile` and a critical section waits for the gate.
#[tokio::test]
async fn a_block_that_waits_for_a_transaction_queued_behind_it_ends_at_its_limit() {
    let server = start_nest().await;
    let other = fetch_text(&server, "/nest/other-tx");
    nest_parked(&server, 1).await;
    let block = fetch_text(&server, "/nest/block-awaits-other");
    let answer = within(60, "the block", async { block.await.expect("block") }).await;
    assert!(
        answer.starts_with("block failed: ") && answer.contains("waited for too long"),
        "{answer}"
    );
    let _ = other.await;
}

/// A client that has gone from an event that has not answered, for the budget
/// of the request that carried it or a hang-up, leaves a call of the event that
/// has not started refused, so a client that retries does not write twice. A
/// call given to `waitUntil` is work the event was asked to finish: it runs, and
/// is bounded by that budget again from the disconnect, 3 s, which the block
/// that holds the gate for 4.5 s ends first.
async fn assert_a_queued_call_of_a_disconnected_event(mode: &str, runs: bool) {
    let server = start_line("3").await;
    let waiting = fetch_text(&server, &format!("/line/park?name=late&mode={mode}"));
    wait_for_parked(&server, 1).await;
    assert_eq!(server.get_text("/line/hold?ms=4500").await, "held");
    // The request that carried the event ends at the budget of 3 s.
    let answer = within(10, "the waiting event", async {
        waiting.await.expect("waiting")
    })
    .await;
    assert!(answer.contains("budget"), "{answer}");
    wait_until("the block to end", Duration::from_secs(20), || async {
        line_log_when_open(&server)
            .await
            .is_some_and(|log| log.contains(&"hold end".to_owned()))
            .then_some(())
    })
    .await;
    // Let a call that was going to run take its turn.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let log = line_log(&server).await;
    assert_eq!(
        log.contains(&"late ran".to_owned()),
        runs,
        "{mode}: {log:?}"
    );
}

#[tokio::test]
async fn a_queued_call_of_an_event_that_outlasts_its_budget_is_refused() {
    assert_a_queued_call_of_a_disconnected_event("await", false).await;
}

#[tokio::test]
async fn a_queued_call_given_to_wait_until_runs_though_its_client_has_gone() {
    assert_a_queued_call_of_a_disconnected_event("await-wait-until", true).await;
}

/// A stub another event mints while a block runs does not belong to that block:
/// what its target starts takes its place behind the block, and does not run
/// inside it.
#[tokio::test]
async fn a_stub_another_event_minted_during_a_block_queues_behind_it() {
    let server = start_nest().await;
    let y = fetch_text(&server, "/nest/y-callback");
    nest_parked(&server, 1).await;
    assert_eq!(server.get_text("/nest/x-hold").await, "x ok");
    assert_eq!(within(15, "y", async { y.await.expect("y") }).await, "y ok");
    assert_eq!(
        nest_log(&server).await,
        ["x start", "x end", "callback ran"]
    );
}

/// The event that builds the object goes away while its first block runs and
/// its second waits for its place. Nothing of the object is dropped under the
/// block that runs: it is built once, and each block runs once.
#[tokio::test]
async fn a_client_that_goes_while_an_object_initialises_does_not_rebuild_it() {
    let server = start_nest().await;
    let first = tokio::spawn({
        let url = server.url("/slow/first");
        async move {
            let _ = reqwest::Client::new().get(url).send().await;
        }
    });
    tokio::time::sleep(Duration::from_millis(700)).await;
    first.abort();
    let state = within(30, "the next event", async {
        server.get_text("/slow/state").await
    })
    .await;
    let state: Value = serde_json::from_str(&state).expect("state");
    assert_eq!(
        state,
        serde_json::json!({"builds": 1, "count": 1, "second": 1})
    );
}

/// A transaction hands out a callback that opens a transaction: it is part of the
/// transaction, which then goes on to open the next one.
#[tokio::test]
async fn a_callback_a_transaction_hands_out_joins_it() {
    let server = start_nest().await;
    let answer = within(15, "the transaction", async {
        server.get_text("/nest/tx-callback").await
    })
    .await;
    let stored: Value = serde_json::from_str(&answer).unwrap_or_else(|_| panic!("{answer}"));
    assert_eq!(
        stored,
        serde_json::json!({"after": 1, "callback": 1, "outer": 1})
    );
}

/// What a callback of an object that was reset writes, or reads, does not reach
/// the object that replaced it: every call is refused before it queues anything.
#[tokio::test]
async fn a_write_of_a_reset_object_does_not_reach_its_replacement() {
    let server = start_nest().await;
    let _ = fetch_text(&server, "/stale/abort").await;
    let state: Value = within(15, "the replacement", async {
        server.get_text("/stale/write").await
    })
    .await
    .parse::<serde_json::Value>()
    .expect("state");
    assert_eq!(state["same"], false, "{state}");
    assert_eq!(state["stale"], Value::Null, "{state}");
    assert_eq!(state["staleKv"], Value::Null, "{state}");
    for call in ["put", "kv", "get", "sql"] {
        assert!(
            state["outcomes"][call]
                .as_str()
                .is_some_and(|text| text.contains("storage is closed")),
            "{call}: {state}"
        );
    }
}

/// An abort inside a transaction rolls it back: the object that replaces it does
/// not read what the transaction wrote and did not commit.
#[tokio::test]
async fn an_abort_inside_a_transaction_leaves_nothing_uncommitted_to_the_replacement() {
    let server = start_nest().await;
    let _ = fetch_text(&server, "/stale/abort-in-transaction").await;
    let state: Value = server.get_json("/stale/read").await;
    assert_eq!(state["uncommitted"], Value::Null, "{state}");
}

/// The same inside a nested transaction: the outermost one is rolled back, not
/// only the layer the abort came from.
#[tokio::test]
async fn an_abort_inside_a_nested_transaction_rolls_back_every_layer() {
    let server = start_nest().await;
    let _ = fetch_text(&server, "/stale/abort-in-nested-transaction").await;
    let state: Value = server.get_json("/stale/read").await;
    assert_eq!(state["uncommitted"], Value::Null, "{state}");
    assert_eq!(state["outer"], Value::Null, "{state}");
}

/// A server whose requests may wait for a gate longer than the usual budget, and
/// whose `Reset` object keeps its log in the one isolate.
async fn start_reset(budget: &str) -> Server {
    Server::start(
        "transaction-overlap",
        &[
            ("CELLD_MAX_STATELESS_ISOLATES", "1"),
            ("CELLD_HANDLER_BUDGET_S", budget),
        ],
    )
    .await
}

/// The next event of the object after a reset: it does not see what the old
/// transaction wrote and never committed, nothing the old callback does later
/// reaches it, and its own transaction commits.
async fn assert_the_replacement_is_clean(server: &Server, uncommitted: &[&str]) {
    // A request that waits for a shut gate past the budget is answered with an
    // error, so it is asked again until the gate is open.
    let state: Value = wait_until("the object to serve", Duration::from_secs(60), || async {
        let response = reqwest::get(server.url("/reset/state")).await.ok()?;
        response
            .status()
            .is_success()
            .then_some(response)?
            .json::<Value>()
            .await
            .ok()
    })
    .await;
    for key in uncommitted {
        assert_eq!(state["values"][*key], Value::Null, "{key}: {state}");
    }
    let committed = within(15, "the next transaction", async {
        server.get_text("/reset/commit").await
    })
    .await;
    assert_eq!(committed, "ok");
    let state: Value = server.get_json("/reset/state").await;
    assert_eq!(state["values"]["next"], 1, "{state}");
    for key in uncommitted {
        assert_eq!(state["values"][*key], Value::Null, "{key}: {state}");
    }
}

/// A transaction that writes and outlasts the 30 s limit: the object resets at
/// the limit. The next event starts a transaction of its own, and the old
/// callback settles in the middle of it at 31 s: neither its commit nor its
/// rollback may take the replacement's transaction with it.
#[tokio::test]
async fn a_transaction_past_the_block_limit_leaves_nothing_to_its_replacement() {
    let server = start_reset("120").await;
    assert_eq!(
        fetch_text(&server, "/reset/limit").await.expect("limit"),
        "started"
    );
    // The requests that wait for the gate are refused when the object resets at
    // the limit, so ask until one is served: that is the next event.
    wait_until("the object to reset", Duration::from_secs(60), || async {
        let response = reqwest::get(server.url("/reset/state")).await.ok()?;
        response.status().is_success().then_some(())
    })
    .await;
    // The old callback settles at 31 s, in the middle of this transaction.
    assert_eq!(
        within(30, "the replacement", async {
            fetch_text(&server, "/reset/replacement?ms=2000")
                .await
                .expect("replacement")
        })
        .await,
        "done"
    );
    assert_the_replacement_is_clean(&server, &["limit", "n1"]).await;
}

/// The event that holds the gate by a transaction is retired at its budget: the
/// next event does not read the transaction's writes.
#[tokio::test]
async fn a_holder_retired_in_a_transaction_leaves_nothing_to_its_replacement() {
    let server = start_reset("3").await;
    assert_eq!(server.get_text("/reset/held").await, "held");
    assert_the_replacement_is_clean(&server, &["held"]).await;
}

/// A block fails after it started a transaction it does not await: the object
/// resets, and the transaction that settles later changes nothing in the one that
/// replaces it.
#[tokio::test]
async fn a_failed_block_with_a_transaction_in_it_leaves_nothing_to_its_replacement() {
    let server = start_reset("120").await;
    assert_eq!(server.get_text("/reset/failed-block").await, "started");
    let replacement = fetch_text(&server, "/reset/replacement?ms=1500");
    assert_eq!(
        within(30, "the replacement", async {
            replacement.await.expect("replacement")
        })
        .await,
        "done"
    );
    assert_the_replacement_is_clean(&server, &["inner", "n1"]).await;
}

/// Another object calls back into the object, and that callback leaves a
/// transaction open past the 30 s limit. The event that drives the reset is not
/// the object's own, and the transaction is rolled back all the same.
///
/// The callback has answered, but the event that waits for its answer belongs to
/// the object and not to the transaction, so it does not resume while the
/// transaction is open. The reset at the limit ends it.
#[tokio::test]
async fn a_transaction_a_callback_left_open_leaves_nothing_to_its_replacement() {
    let server = start_reset("120").await;
    let caller = fetch_text(&server, "/reset/callback");
    let answer = within(60, "the caller", async { caller.await.expect("caller") }).await;
    assert!(answer.contains("waited for too long"), "{answer}");
    assert_the_replacement_is_clean(&server, &["opened"]).await;
}

/// `process.exit` inside a transaction ends the object, and the transaction with
/// it.
#[tokio::test]
async fn process_exit_in_a_transaction_leaves_nothing_to_its_replacement() {
    let server = start_reset("120").await;
    let _ = fetch_text(&server, "/reset/exit").await;
    assert_the_replacement_is_clean(&server, &["exit"]).await;
}

/// A constructor throws after it asked for a put and two transactions. The object
/// it was building is gone: the put is dropped and neither transaction starts, so
/// the instance that replaces it finds none of them.
#[tokio::test]
async fn a_constructor_that_threw_leaves_no_transaction_to_its_replacement() {
    let server = Server::start("transaction-overlap", &[]).await;
    let first = reqwest::get(server.url("/thrown")).await.expect("request");
    assert_eq!(first.status(), 500);
    let state = within(30, "the replacement", server.get_text("/thrown")).await;
    let state: Value = serde_json::from_str(&state).expect("json body");
    assert_eq!(
        state,
        serde_json::json!({
            "values": { "next": 1 },
            "log": ["built", "built"],
        }),
        "{state}"
    );
}

/// A constructor throws after it asked for a block that takes long. The block
/// never starts, so the next event does not wait for its gate.
#[tokio::test]
async fn a_block_of_a_constructor_that_threw_never_runs_and_holds_nothing() {
    let server = Server::start("transaction-overlap", &[]).await;
    let first = reqwest::get(server.url("/thrown-block"))
        .await
        .expect("request");
    assert_eq!(first.status(), 500);
    let log = within(10, "the replacement", server.get_text("/thrown-block")).await;
    assert_eq!(log, r#"["built","built"]"#);
}
