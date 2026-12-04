//! Tee of a platform body (a request body here; the same seam carries `fetch`,
//! RPC, Durable Object and R2 bodies). The branches are independent: a Worker
//! may read one to the end before it touches the other.

use std::time::Duration;

use serde_json::{json, Value};

use super::harness::Server;

const MESSAGE: &str =
    "tee branch fell more than 32 MiB behind its sibling; read both branches concurrently";

/// The size of each piece the client sends. Small pieces make the Worker see
/// many chunks, which is what a tee's per-branch queue is counted in.
const PIECE: usize = 16 << 10;

async fn post(server: &Server, path: &str, bytes: usize) -> Value {
    let pieces = (0..bytes / PIECE).map(|_| Ok::<_, std::io::Error>(vec![7_u8; PIECE]));
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("client")
        .post(server.url(path))
        .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
            pieces,
        )))
        .send()
        .await
        .unwrap_or_else(|error| panic!("POST {path}: {error}"));
    let status = response.status();
    let text = response.text().await.expect("read body");
    assert!(status.is_success(), "{path}: {status}: {text}");
    serde_json::from_str(&text).expect("json")
}

/// Reading one branch whole before the other used to stall after 16 chunks:
/// the pump waited for room in the branch nobody was reading. 24 MiB is more
/// than both branches may hold at once (the budget counts both), so the pump
/// has to wait for the reader and not fail the other branch.
#[tokio::test]
async fn a_body_tee_read_one_branch_at_a_time_does_not_stall() {
    let server = Server::start("host-tee", &[]).await;
    let size = 24 << 20;
    assert_eq!(
        post(&server, "/sequential", size).await,
        json!({ "a": size, "b": size })
    );
}

#[tokio::test]
async fn a_body_tee_read_concurrently_delivers_both_branches() {
    let server = Server::start("host-tee", &[]).await;
    let size = 4 << 20;
    assert_eq!(
        post(&server, "/concurrent", size).await,
        json!({ "a": size, "b": size })
    );
}

/// A body far larger than the budget, read by both branches at once: neither
/// may fail, because the pump waits for room instead of failing a branch that
/// is being read. Main passes this; a budget that failed a branch here would
/// break a large `clone()` that both copies consume.
#[tokio::test]
async fn a_body_tee_read_concurrently_passes_a_body_far_past_the_budget() {
    let server = Server::start("host-tee", &[]).await;
    let size = 128 << 20;
    assert_eq!(
        post(&server, "/concurrent", size).await,
        json!({ "a": size, "b": size })
    );
}

/// The same body read in turn, branch by branch, in 8 MiB steps: the leader
/// never runs more than the budget ahead of the other.
#[tokio::test]
async fn a_body_tee_read_in_lockstep_passes_a_body_far_past_the_budget() {
    let server = Server::start("host-tee", &[]).await;
    let size = 128 << 20;
    assert_eq!(
        post(&server, "/lockstep", size).await,
        json!({ "a": size, "b": size })
    );
}

/// Each request has its own budget. The budget counts the bytes both branches
/// hold, so one request teeing 12 MiB holds up to 24 MiB at once; two of them
/// would pass 32 MiB between them if they shared a budget, and neither may
/// fail for the other's bytes.
#[tokio::test]
async fn two_requests_do_not_share_a_tee_budget() {
    let server = Server::start("host-tee", &[]).await;
    let size = 12 << 20;
    let (first, second) = tokio::join!(
        post(&server, "/sequential", size),
        post(&server, "/sequential", size)
    );
    assert_eq!(first, json!({ "a": size, "b": size }));
    assert_eq!(second, json!({ "a": size, "b": size }));
}

/// The branch nobody read fails with the budget message once it is 32 MiB
/// behind; the branch that was read still sees every byte.
#[tokio::test]
async fn a_body_tee_branch_that_falls_32_mib_behind_fails_loudly() {
    let server = Server::start("host-tee", &[]).await;
    let size = 40 << 20;
    assert_eq!(
        post(&server, "/skew", size).await,
        json!({ "a": size, "b": MESSAGE })
    );
}

/// A tee of a tee draws on one budget, so the copies together stay inside it:
/// two unread copies of 24 MiB would hold 48 MiB, so an unread copy fails
/// loudly instead of the request holding more than the cap, and the branch
/// that was read still sees every byte.
#[tokio::test]
async fn tees_of_one_request_share_one_budget() {
    let server = Server::start("host-tee", &[]).await;
    let size = 24 << 20;
    let result = post(&server, "/chain", size).await;
    assert_eq!(result["a"], json!(size), "{result}");
    // A copy either arrives whole or fails loudly; one never ends short as if
    // it had finished.
    for copy in [&result["b"], &result["c"]] {
        assert!(
            *copy == json!(size) || *copy == json!(MESSAGE),
            "a copy ended short: {result}"
        );
    }
    let failed = [&result["b"], &result["c"]]
        .into_iter()
        .filter(|copy| **copy == json!(MESSAGE))
        .count();
    assert!(failed >= 1, "no unread copy failed: {result}");
}

/// A fetch response is teed inside a reaction, after the request's turn: the
/// tee must work, as it does on main, drawing on the request that fetched.
#[tokio::test]
async fn a_fetch_response_can_be_teed_in_a_reaction() {
    let server = Server::start("host-tee", &[]).await;
    let size: u64 = 1 << 20;
    assert_eq!(
        server.get_json::<Value>("/fetch-tee").await,
        json!({ "a": size, "b": size })
    );
}
