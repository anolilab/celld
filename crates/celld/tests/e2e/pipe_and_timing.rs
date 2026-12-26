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
        &[
            "surface",
            "entries",
            "clear",
            "observer",
            "observer-order",
            "mark",
            "measure",
            "supported-entry-types",
        ],
    )
    .await;
}

/// How a pipe into the stream of an answer ended once the client of the answer
/// had gone: the client reads a first chunk and drops the connection.
async fn after_the_client_left(server: &Server, kind: &str) -> String {
    let client = super::harness::client();
    let mut response = client
        .get(server.url(&format!("/?kind={kind}")))
        .send()
        .await
        .expect("start the answer");
    // Read for a moment, then go away in the middle of the answer.
    let reading = tokio::time::timeout(std::time::Duration::from_millis(300), async {
        while response.chunk().await.expect("read a chunk").is_some() {}
    });
    let _ = reading.await;
    drop(response);
    // The pipe settles within moments of the connection going; one that has not
    // after a few seconds is pending for good.
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let last = server.get_text("/last").await;
        if last != "pending" {
            return last;
        }
    }
    "pending".to_string()
}

/// Whatever the date, a pipe whose destination is a stream the runtime builds
/// does not report success when its client is gone: it rejects, or stays
/// pending. A stream a script builds ends it with a success before
/// `pipe_to_backward_propagation` and with a failure from it.
#[tokio::test]
async fn a_pipe_that_lost_its_client_does_not_report_success_for_a_byte_stream() {
    for (fixture, resolves_for_a_script_stream) in
        [("pipe-disconnect-old", true), ("pipe-disconnect", false)]
    {
        let server = Server::start(fixture, &[]).await;
        for kind in ["identity", "gzip"] {
            let last = after_the_client_left(&server, kind).await;
            assert!(!last.starts_with("RESOLVED"), "{fixture} {kind}: {last}");
        }
        let last = after_the_client_left(&server, "transform").await;
        assert_eq!(
            last.starts_with("RESOLVED"),
            resolves_for_a_script_stream,
            "{fixture} transform: {last}"
        );
    }
}

/// A pipe into a stream that was closed before it began rejects on both sides
/// of the date, whether the source is an answer or the body of the request.
#[tokio::test]
async fn a_pipe_into_a_stream_closed_before_it_began_rejects_on_both_sides_of_the_date() {
    for fixture in ["pipe-disconnect-old", "pipe-disconnect"] {
        let server = Server::start(fixture, &[]).await;
        let client = super::harness::client();
        let own = server.get_text("/closed").await;
        let posted = client
            .post(server.url("/closed"))
            .body("hello")
            .send()
            .await
            .expect("post a body")
            .text()
            .await
            .expect("read the answer");
        for answer in [own, posted] {
            assert_eq!(
                answer, "rejected This destination writable stream is closed.",
                "{fixture}"
            );
        }
    }
}

/// The marks of a Worker that never clears them are bounded: a request that makes
/// a million of them neither fails nor resets the isolate, and the entries that
/// are kept are the newest.
#[tokio::test]
async fn marks_past_the_bound_neither_fail_a_request_nor_reset_the_isolate() {
    let server = Server::start("mark-storm", &[]).await;
    let first: Value = server.get_json("/storm?n=1000000").await;
    assert_eq!(first["counter"], 1, "{first}");
    assert!(first["entries"].as_u64().unwrap() <= 10_000, "{first}");
    let second: Value = server.get_json("/storm?n=10").await;
    assert_eq!(
        second["counter"], 2,
        "the isolate kept its memory: {second}"
    );
    let state: Value = server.get_json("/state").await;
    assert_eq!(state["counter"], 2, "{state}");
    assert_eq!(state["newest"], "m9", "{state}");
    assert_ne!(state["oldest"], "m0", "the oldest go first: {state}");
}

/// Before `pipe_to_backward_propagation` a pipe into a destination that never had
/// room, or that was closing when it began and whose close fails, is not a
/// success with nothing delivered, whatever the source.
#[tokio::test]
async fn a_pipe_into_a_destination_that_never_had_room_does_not_report_success() {
    let server = Server::start("pipe-never-room", &[]).await;
    let outcomes: serde_json::Map<String, Value> = server.get_json("/never-room").await;
    assert_eq!(outcomes.len(), 20, "{outcomes:#?}");
    let lost: Vec<_> = outcomes
        .iter()
        .filter(|(_, outcome)| {
            outcome
                .as_str()
                .is_some_and(|text| text.starts_with("ok got=0"))
        })
        .collect();
    assert!(lost.is_empty(), "{lost:#?}");
}
