// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

// A black-box test timing a request from the outside is not inside the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

//! Two stateless requests share a promise. The second awaits it and then
//! starts a timer of its own. When the shared timer fires, one checkpoint
//! resumes both, so the waiter's timer is raised during the starter's turn and
//! the starter adopts it. It is dropped when the starter answers, and the
//! waiter fails with "handler is waiting on nothing" at its handler budget.

use super::harness::{Server, ONE_ISOLATE};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails: a stateless entry's ops are not attributed to it unless the Worker imports node:fs"]
async fn a_waiter_of_a_shared_promise_answers_after_its_next_timer() {
    let mut vars = vec![("CELLD_HANDLER_BUDGET_S", "4")];
    vars.extend_from_slice(ONE_ISOLATE);
    let server = Server::start("shared-waiter", &vars).await;
    let url = server.url("/start");
    let starter =
        tokio::spawn(async move { reqwest::get(url).await.unwrap().text().await.unwrap() });
    // Let the starter publish its promise first.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let body = reqwest::get(server.url("/join"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(starter.await.unwrap(), "started");
    assert_eq!(body, "joined");
}
