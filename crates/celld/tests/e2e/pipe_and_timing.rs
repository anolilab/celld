//! A pipe whose destination fails, a write parked on a TransformStream whose
//! readable was cancelled, and User Timing. Each case runs a route of a
//! conformance fixture and compares what the Worker reported with the transcript
//! recorded from the workerd the corpus is checked against
//! (`fixtures/stream-golden/<fixture>/<request>.json`). The conformance run
//! checks the same routes against a live workerd.

#![allow(clippy::disallowed_methods)]

use serde_json::Value;

use super::harness::{fixture_dir, Server};

/// The request path of a fixture's script, by request name.
fn path_of(corpus: &str, fixture: &str, request: &str) -> String {
    let script =
        std::fs::read_to_string(fixture_dir(&format!("{corpus}/{fixture}")).join("script.json"))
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

/// Runs each request of the fixture and fails with every one whose answer
/// differs from the recorded transcript.
async fn agrees(corpus: &str, fixture: &str, requests: &[&str]) {
    let server = Server::start(&format!("{corpus}/{fixture}"), &[]).await;
    let mut wrong = Vec::new();
    for request in requests {
        let golden = std::fs::read_to_string(
            fixture_dir("stream-golden")
                .join(fixture)
                .join(format!("{request}.json")),
        )
        .expect("read the recorded transcript");
        let expected: Value = serde_json::from_str(&golden).expect("parse the transcript");
        let text = server.get_text(&path_of(corpus, fixture, request)).await;
        let actual: Value = serde_json::from_str(&text).unwrap_or(Value::String(text));
        if actual != expected {
            wrong.push(format!(
                "{request}\n  expected {}\n  actual   {}",
                serde_json::to_string(&expected).unwrap(),
                serde_json::to_string(&actual).unwrap()
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const PIPES: &[&str] = &[
    "dest-error-completing",
    "dest-error-cancel-fails",
    "dest-error-prevent-cancel",
    "dest-write-fails",
    "dest-already-errored",
    "source-error",
    "dest-error-idle",
    "dest-closing-idle",
    "dest-closing-write",
    "feeder-cancel-idle",
];

/// From compatibility date 2026-11-17 a destination that fails is passed back
/// to the source, and the pipe rejects with it, or with the failure of the
/// source's cancel.
#[tokio::test]
async fn a_destination_failure_rejects_the_pipe_from_the_flag_date() {
    agrees("conformance", "pipe-backward", PIPES).await;
}

/// Before that date the pipe cancels the source and resolves, unless a write
/// of the pipe was refused or the destination had failed before the pipe began.
#[tokio::test]
async fn a_destination_failure_resolves_the_pipe_before_the_flag_date() {
    agrees("conformance", "pipe-backward-old", PIPES).await;
}

/// A write, a queued write and ready of a TransformStream whose readable is
/// cancelled fail with workerd's own message, and closed with the reason.
#[tokio::test]
async fn a_write_parked_on_a_cancelled_readable_fails_with_workerds_message() {
    agrees(
        "conformance",
        "stream-states",
        &["parked-write-cancel-shapes"],
    )
    .await;
}

/// The entry list, what a clear removes, and what an observer does.
#[tokio::test]
async fn user_timing_entries_and_observers_follow_workerd() {
    agrees(
        "conformance",
        "user-timing",
        &["surface", "entries", "clear", "observer", "observer-order"],
    )
    .await;
}

/// Validation and recording of marks and measures, as in a workerd that
/// is newer than the one the corpus is pinned to.
#[tokio::test]
async fn user_timing_marks_and_measures_follow_the_newer_workerd() {
    agrees(
        "conformance-next",
        "user-timing-next",
        &["mark", "measure", "supported-entry-types"],
    )
    .await;
}
