// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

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
    ] {
        let (result, took) = call(&server, path).await;
        eprintln!("{path}: {result:?} in {took:?}");
        if result.is_err() || took > Duration::from_secs(5) {
            slow.push(format!("{path}: {result:?} in {took:?}"));
        }
    }
    assert!(slow.is_empty(), "{slow:#?}");

    // What was written is there, and acknowledged once the request returned.
    let (rows, _) = call(&server, "/rows").await;
    let rows = rows.unwrap();
    assert_eq!(
        rows,
        serde_json::json!([
            "before",
            "inside",
            "before",
            "inside",
            "after the call",
            "outside"
        ])
    );
}
