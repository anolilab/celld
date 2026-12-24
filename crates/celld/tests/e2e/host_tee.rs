//! Tee of a platform body (a request body here; the same seam carries `fetch`,
//! RPC, Durable Object and R2 bodies). The branches are independent: a Worker
//! may read one to the end before it touches the other.

// The tests drive a child process and local TCP peers from the outside, so
// they are not part of the execution boundary that the policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::{json, Value};

use super::harness::{Server, ONE_ISOLATE};

const MESSAGE: &str =
    "tee branch failed: its copy went unread for the stall window while tee buffers were over budget (32 MiB per tee, 64 MiB per isolate); read both branches concurrently";

/// The size of each piece the client sends. Small pieces make the Worker see
/// many chunks, which is what a tee's per-branch queue is counted in.
const PIECE: usize = 16 << 10;

/// The window after which a copy nobody reads is failed, short for the tests
/// that want to see it.
const SHORT_STALL: &[(&str, &str)] = &[("CELLD_TEE_STALL_MS", "500")];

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

/// Requests in one isolate share the isolate's 64 MiB budget: two requests that
/// read one branch first each hold 30 MiB unread, 60 of the isolate's 64 MiB
/// with what is in flight, so the pumps run against the shared total and both
/// bodies still arrive whole. (Any more and every pump would wait for a reader
/// that waits for a pump, which only the stall window ends.)
#[tokio::test]
async fn two_requests_in_one_isolate_share_the_budget_and_both_finish() {
    let server = Server::start("host-tee", &[("CELLD_MAX_STATELESS_ISOLATES", "1")]).await;
    let size = 30 << 20;
    let (first, second) = tokio::join!(
        post(&server, "/sequential", size),
        post(&server, "/sequential", size)
    );
    assert_eq!(first, json!({ "a": size, "b": size }));
    assert_eq!(second, json!({ "a": size, "b": size }));
}

/// A fetch response is cloned and the copy dropped unread. Each such request
/// leaves 8 MiB charged to the isolate's budget unless its end releases the
/// copy; twelve of them would fill the 64 MiB isolate, and the tee after them
/// would wait out the stall window (30 s here) instead of finishing.
#[tokio::test]
async fn abandoned_clones_of_fetch_responses_do_not_fill_the_isolate() {
    let server = Server::start("host-tee", &[("CELLD_MAX_STATELESS_ISOLATES", "1")]).await;
    for _ in 0..12 {
        let started = std::time::Instant::now();
        assert_eq!(
            server.get_json::<Value>("/abandon").await,
            json!({ "a": 8 << 20 })
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "an abandon request stalled"
        );
    }
    let started = std::time::Instant::now();
    let size = 8 << 20;
    assert_eq!(
        post(&server, "/concurrent", size).await,
        json!({ "a": size, "b": size })
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "a tee was held up by copies of finished requests"
    );
}

/// Owning the copies of a fetch response must not stop them being handed on: one
/// as the answer with the other drained in `waitUntil`, one to another request.
#[tokio::test]
async fn copies_of_a_fetch_response_can_still_be_handed_on() {
    let server = Server::start("host-tee", &[("CELLD_MAX_STATELESS_ISOLATES", "1")]).await;
    let size = 8 << 20;
    let body = reqwest::get(server.url("/handback"))
        .await
        .expect("GET /handback")
        .bytes()
        .await
        .expect("read body");
    assert_eq!(body.len(), size);
    assert_eq!(
        server.get_json::<Value>("/relay").await,
        json!({ "a": size, "b": size })
    );
}

/// The branch nobody read fails with the budget message once it is 32 MiB
/// behind; the branch that was read still sees every byte.
#[tokio::test]
async fn a_body_tee_branch_that_falls_32_mib_behind_fails_loudly() {
    let server = Server::start("host-tee", SHORT_STALL).await;
    let size = 40 << 20;
    assert_eq!(
        post(&server, "/skew", size).await,
        json!({ "a": size, "b": MESSAGE })
    );
}

/// A tee of a tee that fits in the budget passes whole: 24 MiB, with three
/// copies unread until the first is done, is held without failing anything.
#[tokio::test]
async fn a_tee_of_a_tee_that_fits_arrives_whole() {
    let server = Server::start("host-tee", SHORT_STALL).await;
    let size = 24 << 20;
    assert_eq!(
        post(&server, "/chain", size).await,
        json!({ "a": size, "b": size, "c": size })
    );
}

/// A tee of a tee that does not fit: the two unread copies of 64 MiB would hold
/// more than a tee may, so the pump waits and then, with the first reader
/// starved and nothing taken for the stall window, fails the copy that holds
/// the budget loudly. The branch that was read still sees every byte and no copy
/// ends short as if it had finished.
#[tokio::test]
async fn a_tee_of_a_tee_that_does_not_fit_fails_a_copy_loudly() {
    let server = Server::start("host-tee", SHORT_STALL).await;
    let size = 64 << 20;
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

/// A client that stops reading for 5 s and then goes on receives the whole
/// body: while the budget is full the pump waits, and the faster copy waits
/// with it, instead of failing the client's copy after a short stall.
#[tokio::test]
async fn a_client_that_pauses_for_five_seconds_receives_the_whole_body() {
    let server = Server::start("host-tee", &[]).await;
    let size = 96 << 20;
    let pieces = (0..size / PIECE).map(|_| Ok::<_, std::io::Error>(vec![7_u8; PIECE]));
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .expect("client")
        .post(server.url("/pause"))
        .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
            pieces,
        )))
        .send()
        .await
        .expect("read the response head");
    assert!(response.status().is_success());
    tokio::time::sleep(Duration::from_secs(5)).await;
    let body = response.bytes().await.expect("read the whole body");
    assert_eq!(body.len(), size);
}

/// A body that went through a Durable Object (a stream no request of this
/// isolate registered) can be teed here.
#[tokio::test]
async fn a_body_that_came_back_from_a_durable_object_can_be_teed() {
    let server = Server::start("host-tee", &[]).await;
    let size = 4 << 20;
    assert_eq!(
        post(&server, "/do-tee", size).await,
        json!({ "a": size, "b": size })
    );
}

/// Request A parks on a gate that request B opens, so A's code (here: the tee of
/// its fetch response) runs inside B's microtask checkpoint, then B goes on.
/// Returns A's answer and B's.
// Drives a server from the outside, like the harness; the boundary policy on
// `tokio::spawn` is for code inside celld.
#[allow(clippy::disallowed_methods)]
async fn interleave(mode: &str, after: &str) -> (Value, Value) {
    let server = std::sync::Arc::new(Server::start("host-tee", ONE_ISOLATE).await);
    let parking = tokio::spawn({
        let server = server.clone();
        let path = format!("/x/park?name=n&mode={mode}");
        async move { server.get_json::<Value>(&path).await }
    });
    super::harness::wait_until("request a parks", Duration::from_secs(10), || async {
        (server.get_text("/x/parked?name=n").await == "true").then_some(())
    })
    .await;
    let released = server
        .get_json::<Value>(&format!("/x/release?name=n&after={after}"))
        .await;
    if mode == "read" {
        // B has ended; A still has a copy to read.
        server.get_json::<Value>("/x/second?name=n").await;
    }
    let parked = tokio::time::timeout(Duration::from_secs(20), parking)
        .await
        .expect("the parked request never answered")
        .expect("the request task panicked");
    if mode == "retire" {
        let late = server.get_json::<Value>("/x/stash?name=n").await;
        return (parked, late);
    }
    (parked, released)
}

/// A tees a fetch response inside B's turn. The copies are A's: B ending must
/// not cut A's reads of them.
#[tokio::test]
async fn a_tee_made_in_another_requests_turn_belongs_to_its_own_request() {
    let (a, _) = interleave("read", "none").await;
    let size: u64 = 8 << 20;
    assert_eq!(a, json!({ "a": size, "b": size }));
}

/// The mirror: A ends (answering at once) while B still runs; A's unread copy
/// is released with A, not kept alive by B.
#[tokio::test]
async fn a_copy_teed_in_another_requests_turn_is_released_when_its_own_request_ends() {
    let (_, b) = interleave("stash", "stash").await;
    assert!(
        b["read"].is_string(),
        "the copy of an ended request was still readable from another request: {b}"
    );
}

/// A reaction of a request that has already ended tees: nobody owns the copies
/// (as on a fetch response in general), so the request that runs the checkpoint
/// ending does not release them, and a later request reads both whole.
#[tokio::test]
async fn a_tee_made_by_a_retired_request_is_left_unowned() {
    let (_, late) = interleave("retire", "none").await;
    let size: u64 = 8 << 20;
    assert_eq!(late, json!({ "a": size, "b": size }));
}
