// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

// The test measures wall-clock time from outside the server.
#![allow(clippy::disallowed_methods)]

//! A call to another object from inside `storage.transaction()` leaves once
//! the writes that are committed are proven. The writes of the open transaction
//! are visible to nobody before it commits, and it cannot commit before the
//! call returns, so the call does not wait for them.

use std::time::{Duration, Instant};

use serde_json::Value;

use super::harness::Server;

async fn call(server: &Server, path: &str) -> (Result<Value, String>, Duration) {
    let started = Instant::now();
    let answer = reqwest::Client::new()
        .get(server.url(path))
        .timeout(Duration::from_secs(60))
        .send()
        .await
        .map_err(|error| error.to_string());
    let result = match answer {
        Ok(response) => {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            if status.is_success() {
                serde_json::from_str(&body).map_err(|error| format!("{error}: {body}"))
            } else {
                Err(format!("{status} {body}"))
            }
        }
        Err(error) => Err(error),
    };
    (result, started.elapsed())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_inside_a_transaction_does_not_wait_for_the_transaction_itself() {
    let server = Server::start("transaction-call", &[]).await;
    let mut slow = Vec::new();
    for path in [
        "/neither",
        "/before",
        "/inside",
        "/put-inside",
        "/both",
        "/outside",
        "/par",
        "/race-read",
        "/race-write",
        "/block",
        "/late",
    ] {
        let (result, took) = call(&server, path).await;
        eprintln!("{path}: {result:?} in {took:?}");
        if result.is_err() || took > Duration::from_secs(5) {
            slow.push(format!("{path}: {result:?} in {took:?}"));
        }
    }
    // Several events at once: each holds the transaction in turn.
    let started = Instant::now();
    let results = futures_util::future::join_all(
        [
            "/inside",
            "/inside",
            "/before",
            "/outside",
            "/both",
            "/par",
            "/race-read",
            "/race-write",
        ]
        .iter()
        .map(|path| call(&server, path)),
    )
    .await;
    eprintln!("together in {:?}", started.elapsed());
    for (result, took) in results {
        eprintln!("together: {result:?} in {took:?}");
        if result.is_err() || took > Duration::from_secs(5) {
            slow.push(format!("together: {result:?} in {took:?}"));
        }
    }
    assert!(slow.is_empty(), "{slow:#?}");
}

/// Two requests: one holds a transaction with a write open and then calls; the
/// other calls (with a write of its own, or none) while that transaction is open.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_beside_an_open_transaction_does_not_wait_for_it() {
    let server = Server::start("transaction-call", &[]).await;
    let mut slow = Vec::new();
    for beside in ["/beside?after=100&write=1", "/beside?after=100&write=0"] {
        let started = Instant::now();
        let (held, other) = tokio::join!(call(&server, "/hold?ms=300"), call(&server, beside));
        eprintln!(
            "{beside}: hold {:?} in {:?}; beside {:?} in {:?}",
            held.0, held.1, other.0, other.1
        );
        if held.0.is_err() || other.0.is_err() || started.elapsed() > Duration::from_secs(5) {
            slow.push(format!(
                "{beside}: {:?} / {:?} in {:?}",
                held.0,
                other.0,
                started.elapsed()
            ));
        }
    }
    assert!(slow.is_empty(), "{slow:#?}");
}
