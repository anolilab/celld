//! HTMLRewriter parser threads are bounded per script, and ordinary traffic
//! stays inside the bound.

#![allow(clippy::disallowed_methods)]

use super::harness::{client, Server};

/// Requests that each hold a rewriter for as long as its handler takes.
async fn concurrent_rewrites(server: &Server, requests: usize) -> Vec<(u16, String)> {
    let client = client();
    let mut pending = tokio::task::JoinSet::new();
    for _ in 0..requests {
        let (client, url) = (client.clone(), server.url("/rewrite"));
        pending.spawn(async move {
            let response = client.get(url).send().await.expect("request");
            (
                response.status().as_u16(),
                response.text().await.expect("body"),
            )
        });
    }
    let mut answers = Vec::new();
    while let Some(answer) = pending.join_next().await {
        answers.push(answer.expect("request task"));
    }
    answers
}

fn assert_all_rewritten(answers: &[(u16, String)]) {
    let bad: Vec<_> = answers
        .iter()
        .filter(|(status, body)| *status != 200 || body != "<p seen=\"1\">hi</p>")
        .take(3)
        .collect();
    assert!(
        bad.is_empty(),
        "{} of {} failed, for example {bad:?}",
        bad.len(),
        answers.len()
    );
}

#[tokio::test]
async fn a_hundred_concurrent_transforms_all_finish() {
    let server = Server::start("rewriter-limits", &[]).await;
    assert_all_rewritten(&concurrent_rewrites(&server, 100).await);
}

#[tokio::test]
async fn a_hundred_concurrent_transforms_finish_on_one_isolate() {
    let server = Server::start("rewriter-limits", &[("CELLD_MAX_STATELESS_ISOLATES", "1")]).await;
    assert_all_rewritten(&concurrent_rewrites(&server, 100).await);
}

#[derive(serde::Deserialize)]
struct Held {
    opened: usize,
    refused: usize,
    reason: String,
}

#[tokio::test]
async fn loaded_workers_share_the_allowance_of_the_script_that_loaded_them() {
    let server = Server::start("rewriter-limits", &[]).await;
    // 18 children asking for 32 each is 576 threads, more than the node's limit.
    let held: Vec<Held> = server.get_json("/hold?children=18&each=32").await;
    let opened: usize = held.iter().map(|child| child.opened).sum();
    let refused: usize = held.iter().map(|child| child.refused).sum();
    assert!(
        (1..=256).contains(&opened) && opened + refused == 18 * 32,
        "the children opened {opened} and were refused {refused}"
    );
    assert!(
        refused > 0,
        "the allowance never refused anything: {opened}"
    );
    let reason = held
        .iter()
        .map(|child| child.reason.as_str())
        .find(|r| !r.is_empty());
    assert!(
        reason.is_some_and(|r| r.starts_with("RangeError: Too many HTMLRewriters")),
        "{reason:?}"
    );
    // Once that request has ended its threads are free again.
    assert_all_rewritten(&concurrent_rewrites(&server, 20).await);
}
