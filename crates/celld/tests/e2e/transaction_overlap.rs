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
