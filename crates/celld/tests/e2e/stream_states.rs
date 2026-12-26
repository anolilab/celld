//! The refusals, reasons and settlement order of streams in the states where a
//! write, a cancel and an abort meet. Each case runs a route of a conformance
//! fixture and compares what the Worker reported with the transcript the pinned
//! workerd gave for it (`fixtures/stream-golden`). The conformance run checks
//! the same routes against a live workerd.

#![allow(clippy::disallowed_methods)]

use serde_json::Value;

use super::harness::{fixture_dir, Server};

/// The request paths of a conformance fixture, by request name.
fn path_of(fixture: &str, request: &str) -> String {
    let script =
        std::fs::read_to_string(fixture_dir(&format!("conformance/{fixture}")).join("script.json"))
            .expect("read the request script");
    let script: Value = serde_json::from_str(&script).expect("parse the request script");
    script["requests"]
        .as_array()
        .expect("the script lists requests")
        .iter()
        .find(|r| r["name"] == request)
        .unwrap_or_else(|| panic!("the script has no request {request}"))["path"]
        .as_str()
        .expect("a request has a path")
        .to_string()
}

/// Runs each named request of the fixture and returns the names whose answer
/// differs from the recorded transcript, with both sides.
async fn differences(fixture: &str, requests: &[&str]) -> Vec<String> {
    let server = Server::start(&format!("conformance/{fixture}"), &[]).await;
    let mut wrong = Vec::new();
    for request in requests {
        let golden =
            std::fs::read_to_string(fixture_dir("stream-golden").join(format!("{request}.json")))
                .expect("read the recorded transcript");
        let expected: Value = serde_json::from_str(&golden).expect("parse the recorded transcript");
        let text = server.get_text(&path_of(fixture, request)).await;
        let actual: Value = serde_json::from_str(&text).unwrap_or(Value::String(text));
        if actual != expected {
            wrong.push(format!(
                "{request}\n  expected {}\n  actual   {}",
                serde_json::to_string(&expected).unwrap(),
                serde_json::to_string(&actual).unwrap()
            ));
        }
    }
    wrong
}

async fn agrees(fixture: &str, requests: &[&str]) {
    let wrong = differences(fixture, requests).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Cancelling the readable of a TransformStream errors its writable with the
/// reason, so `close()` rejects with it, as `writer.closed` does.
#[tokio::test]
async fn close_after_the_readable_was_cancelled_rejects_with_the_reason() {
    agrees("stream-states", &["close-after-cancel"]).await;
}

/// A refused `close()` or `write()` names the state of the stream.
#[tokio::test]
async fn a_refused_close_or_write_names_the_state_of_the_stream() {
    agrees(
        "stream-states",
        &["writable-close-states", "writable-write-states"],
    )
    .await;
}

/// `abort()` on an errored stream resolves, and each call has its own promise.
#[tokio::test]
async fn abort_on_an_errored_stream_resolves_with_a_fresh_promise_per_call() {
    agrees("stream-states", &["writable-abort-states"]).await;
}

/// The source of a tee is cancelled with the reason of the last branch.
#[tokio::test]
async fn a_tee_cancels_its_source_with_the_reason_of_the_last_branch() {
    agrees("stream-states", &["tee-cancel-reason"]).await;
}

/// A cancel on a stream that has ended does not run the source again, and the
/// stream is a used body afterwards.
#[tokio::test]
async fn a_second_cancel_on_an_ended_stream_leaves_the_source_alone() {
    agrees(
        "stream-states",
        &["readable-cancel-states", "disturbed-body"],
    )
    .await;
}

/// `AbortSignal.abort()` and `node:events` carry the same default text.
#[tokio::test]
async fn the_default_abort_text_is_the_same_everywhere() {
    agrees(
        "stream-states",
        &["default-abort-text", "events-abort-text"],
    )
    .await;
}

/// `writer.closed` of a plain stream rejects before its abort resolves.
#[tokio::test]
async fn a_plain_stream_rejects_closed_before_its_abort_settles() {
    agrees(
        "stream-states",
        &["abort-order-plain", "abort-order-builtin"],
    )
    .await;
    agrees("stream-internal", &["transform-abort-order"]).await;
}

/// A write and a readable cancel in one turn, and writes issued while an
/// abort settles, follow workerd's order.
#[tokio::test]
async fn a_write_beside_a_cancel_or_an_abort_settles_in_workerds_order() {
    agrees(
        "stream-internal",
        &[
            "transform-same-turn-cancel",
            "identity-write-during-abort",
            "fixed-write-during-abort",
        ],
    )
    .await;
    agrees("stream-states", &["parked-write-cancel"]).await;
}

/// A chunk that is not a BufferSource rejects only its own write on the
/// streams the runtime builds, and both sides stay usable.
#[tokio::test]
async fn an_invalid_chunk_rejects_only_its_own_write_on_a_byte_stream() {
    agrees(
        "stream-internal",
        &[
            "compression-invalid-chunk",
            "decompression-invalid-chunk",
            "identity-invalid-chunk",
            "fixed-length-invalid-chunk",
        ],
    )
    .await;
}
