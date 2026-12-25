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
/// object's reset at the block limit, which rejects it. It used to wait for
/// ever, with no timeout of its own and a slot nobody released.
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
