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
        &[
            "readable-cancel-states",
            "disturbed-body",
            "cancel-errored-kinds",
        ],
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
    agrees(
        "stream-states",
        &["parked-write-cancel", "cancel-then-close"],
    )
    .await;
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

/// A pipe takes a string as its UTF-8 bytes, and ends with an error on a chunk
/// that is not bytes, instead of losing it.
#[tokio::test]
async fn a_pipe_into_a_byte_stream_fails_on_an_object_and_takes_a_string() {
    agrees(
        "stream-internal",
        &[
            "identity-pipe-string",
            "identity-pipe-object",
            "compression-pipe-string",
            "compression-pipe-object",
            "fixed-pipe-string",
            "fixed-pipe-object",
        ],
    )
    .await;
}

/// A label without the id of the chunk the worker adds to it (`write<c4>`), so a
/// recording made with or without the ids reads the same.
fn plain(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("<c") {
        out.push_str(&rest[..at]);
        match rest[at..].find('>') {
            Some(end) => rest = &rest[at + end + 1..],
            None => {
                rest = &rest[at..];
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

/// How each operation of a sequence settled, by operation, with the ones still
/// pending marked as such.
fn outcomes(result: &Value) -> std::collections::BTreeMap<String, String> {
    let mut map = std::collections::BTreeMap::new();
    for line in result["log"].as_array().into_iter().flatten() {
        let line = line.as_str().unwrap_or_default();
        let Some((key, rest)) = line.split_once(' ') else {
            continue;
        };
        let numbered = key
            .split_once(':')
            .is_some_and(|(number, _)| number.parse::<u32>().is_ok());
        if numbered {
            map.insert(plain(key), plain(rest));
        }
    }
    for key in result["pending"].as_array().into_iter().flatten() {
        map.insert(
            plain(key.as_str().unwrap_or_default()),
            "PENDING".to_string(),
        );
    }
    map
}

/// Random sequences of operations, a fixed list of seeds, each with the
/// operations whose outcome the pinned workerd gave and an earlier runtime did
/// not: a write, a cancel and a close in one turn, a cancel after an abort, a
/// write that a failing start held back, and the sequences on a compression
/// stream that a write meets before anyone reads.
#[tokio::test]
async fn sequences_of_operations_settle_as_they_do_on_workerd() {
    let mut golden: Vec<Value> = Vec::new();
    for file in ["sequences.json", "sequences-compression.json"] {
        let text = std::fs::read_to_string(fixture_dir("stream-golden").join(file))
            .expect("read the recorded sequences");
        golden.extend(
            serde_json::from_str::<Vec<Value>>(&text).expect("parse the recorded sequences"),
        );
    }
    let server = Server::start("stream-sequences", &[]).await;
    let client = super::harness::client();
    let mut wrong = Vec::new();
    for entries in golden.chunks(20) {
        let cases: Vec<&Value> = entries.iter().map(|entry| &entry["case"]).collect();
        let results: Vec<Value> = client
            .post(server.url("/"))
            .body(serde_json::to_string(&cases).unwrap())
            .send()
            .await
            .expect("post the sequences")
            .json()
            .await
            .expect("read the results");
        for (result, entry) in results.iter().zip(entries) {
            let got = outcomes(result);
            for (key, want) in entry["keys"].as_object().unwrap() {
                let (key, want) = (plain(key), plain(want.as_str().unwrap()));
                let want = want.as_str();
                if got.get(&key).map(String::as_str) != Some(want) {
                    wrong.push(format!(
                        "seed {} {}: {key} expected `{want}`, got `{}`",
                        entry["seed"],
                        entry["case"]["ops"],
                        got.get(&key).map_or("nothing", String::as_str)
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An answer that is the readable of a byte stream, fed by a pipe that keeps its
/// destination open (`preventAbort`) and meets a chunk the stream refuses, ends
/// in an error at once instead of waiting for ever.
#[tokio::test]
async fn an_answer_fed_by_a_pipe_that_meets_a_refused_chunk_ends_in_an_error() {
    let server = Server::start("stream-answer", &[]).await;
    let client = super::harness::client();
    for kind in ["identity", "gzip"] {
        let sent = client
            .get(server.url(&format!("/?kind={kind}")))
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await;
        let ended = match sent {
            Err(error) => !error.is_timeout(),
            Ok(response) => match response.bytes().await {
                Err(error) => !error.is_timeout(),
                Ok(_) => false,
            },
        };
        assert!(ended, "the {kind} answer did not end in an error");
    }
}

/// `pipeline()` of `node:stream` takes a web `WritableStream`, a `TransformStream`
/// and a `ReadableStream`, and reports the failure of any of them.
#[tokio::test]
async fn pipeline_takes_web_streams_as_node_does() {
    agrees(
        "node-stream-pipeline",
        &[
            "pipeline-to-web-writable",
            "pipeline-through-transform",
            "pipeline-into-transform-writable",
            "pipeline-web-to-web",
            "pipeline-function-and-locked",
            "pipeline-abort-idle-source",
            "pipeline-arguments",
        ],
    )
    .await;
}

/// A locked stream says to each way of using it what workerd says.
#[tokio::test]
async fn a_locked_stream_says_what_workerd_says() {
    agrees("stream-states", &["locked-messages"]).await;
}

/// Compressed input that ends before its stream does is an error, for a
/// `DecompressionStream` and for the synchronous functions of `node:zlib`, in
/// gzip, deflate and raw deflate, and bytes after the end are refused as
/// workerd refuses them.
#[tokio::test]
async fn a_cut_off_compressed_input_is_an_error_where_workerd_says_so() {
    agrees(
        "zlib-truncated",
        &[
            "zlib-truncated-gzip",
            "zlib-truncated-deflate",
            "zlib-truncated-deflate-raw",
        ],
    )
    .await;
}

/// Valid compressed streams that arrive in pieces, one byte at a time among them,
/// decode to the bytes they were made from, and every cut of a stream is an error.
#[tokio::test]
async fn compressed_streams_that_arrive_in_pieces_decode_whole() {
    agrees(
        "zlib-pieces",
        &[
            "zlib-pieces-gzip",
            "zlib-pieces-deflate",
            "zlib-pieces-deflate-raw",
        ],
    )
    .await;
}
