// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Overlapping `storage.transaction()` calls from one event run one after
//! another in call order. They used to wait on each other until the 30 s
//! `blockConcurrencyWhile` limit reset the object.

use std::time::Duration;

use serde_json::Value;

use super::harness::Server;

/// Run one mode and check every transaction ran once, committed, and settled
/// in `labels` order.
async fn assert_serializes(mode: &str, labels: &[&str]) {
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
    let settled: Vec<&str> = log
        .iter()
        .filter(|entry| !entry.ends_with("callback ran"))
        .map(|entry| entry.split_whitespace().next().expect("label"))
        .collect();
    assert_eq!(settled, labels, "{mode}: settled in call order: {log:?}");
    for label in labels {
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
async fn a_transaction_started_after_an_await_queues_behind_the_one_before_it() {
    assert_serializes("overlap-then-third", &["a", "b", "c"]).await;
}

#[tokio::test]
async fn a_background_transaction_and_the_handlers_serialize() {
    assert_serializes(
        "background-settle",
        &["stage", "claim-next", "settle", "rearm"],
    )
    .await;
}
