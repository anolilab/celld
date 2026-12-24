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
async fn run_parked_and_second(prefix: &str, second: &str) -> (String, String) {
    let server = Server::start("transaction-overlap", &[]).await;
    let parked = {
        let (client, url) = (reqwest::Client::new(), server.url(&format!("/{prefix}/b")));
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
    let (b, a) = run_parked_and_second("rider", "a").await;
    assert_eq!((b.as_str(), a.as_str()), ("b ok", "a ok"));
}

/// An event that holds the gate by a plain block runs its own transaction ahead
/// of one another event queued for the gate.
#[tokio::test]
async fn a_gate_holders_transaction_does_not_wait_for_one_queued_behind_its_gate() {
    let (b, held) = run_parked_and_second("holder", "held").await;
    assert_eq!((b.as_str(), held.as_str()), ("b ok", "held ok"));
}

/// Callers queued for a transaction are rejected when the event that holds the
/// block is retired, and do not wait for the 30 s block limit. B is parked
/// inside the object; A's transaction never settles and B's queues behind it.
#[tokio::test]
async fn a_transaction_queued_when_the_holder_event_is_retired_is_rejected_at_once() {
    let server = Server::start("transaction-overlap", &[]).await;
    let client = reqwest::Client::new();
    let b = {
        let (client, url) = (client.clone(), server.url("/retiree/b"));
        tokio::spawn(async move { client.get(url).send().await.expect("b").text().await })
    };
    // Let B reach the object and park before A starts its block: B's request
    // is not delivered once the gate is shut.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let a = {
        let (client, url) = (client.clone(), server.url("/retiree/a"));
        tokio::spawn(async move { client.get(url).send().await })
    };
    // A has shut the gate and B has queued behind it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    a.abort();
    let body = tokio::time::timeout(Duration::from_secs(10), b)
        .await
        .expect("the queued transaction waited for the block limit")
        .expect("join")
        .expect("b body");
    assert!(body.starts_with("rejected: "), "{body}");
}
