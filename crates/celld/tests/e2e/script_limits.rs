//! A script that asks for more than the node allows gets an error, and the
//! node keeps serving everyone else.

#![allow(clippy::disallowed_methods)]

use super::harness::Server;
use serde_json::Value;

/// A small V8 heap, so a script reaches its limit in well under a second.
const SMALL_HEAP: &[(&str, &str)] = &[("CELLD_V8_HEAP_LIMIT_MB", "32")];

async fn start(env: &[(&str, &str)]) -> Server {
    Server::start("script-limits", env).await
}

/// The same server still answers an ordinary request.
async fn assert_serving(server: &Server, after: &str) {
    let answer = server.get_text("/ping").await;
    assert_eq!(
        answer,
        "pong",
        "the server did not answer after {after}; its log ends:\n{}",
        tail(&server.log_text())
    );
}

fn tail(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(25)..].join("\n")
}

/// The status and body of a request the server may have refused.
async fn ask(server: &Server, path: &str) -> (u16, String) {
    let response = super::harness::client()
        .get(server.url(path))
        .send()
        .await
        .unwrap_or_else(|error| {
            panic!(
                "GET {path} got no answer: {error}; the log ends:\n{}",
                tail(&server.log_text())
            )
        });
    let status = response.status().as_u16();
    (status, response.text().await.unwrap_or_default())
}

async fn probe(server: &Server, query: &str) -> Value {
    let (status, body) = ask(server, &format!("/probe?{query}")).await;
    assert_eq!(status, 200, "probe {query}: {body}");
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("probe {query}: {error}: {body}"))
}

fn error_of(answer: &Value) -> (&str, &str) {
    let error = &answer["error"];
    (
        error["name"].as_str().unwrap_or(""),
        error["message"].as_str().unwrap_or(""),
    )
}

#[tokio::test]
async fn a_script_that_fills_the_heap_gets_an_error_and_the_server_goes_on() {
    let server = start(SMALL_HEAP).await;
    let (status, body) = ask(&server, "/grow?kind=objects").await;
    assert!(status >= 500, "status {status}: {body}");
    assert!(body.contains("memory limit"), "body: {body}");
    assert_serving(&server, "a script filled the heap").await;
    // Again, on the isolate that has just recovered.
    let (status, _) = ask(&server, "/grow?kind=objects").await;
    assert!(status >= 500);
    assert_serving(&server, "a second script filled the heap").await;
}

#[tokio::test]
async fn a_script_that_keeps_its_memory_is_stopped_each_time_and_others_are_served() {
    let server = start(SMALL_HEAP).await;
    for _ in 0..3 {
        let (status, body) = ask(&server, "/grow?kind=retained").await;
        assert!(status >= 500, "status {status}: {body}");
        assert_serving(&server, "a script kept what it allocated").await;
    }
}

#[tokio::test]
async fn a_durable_object_that_fills_the_heap_keeps_what_it_stored() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/a/put?v=kept").await, "stored");
    assert_eq!(server.get_text("/do/b/put?v=other").await, "stored");
    let (status, body) = ask(&server, "/do/a/grow?kind=objects").await;
    assert!(status >= 500, "status {status}: {body}");
    assert_serving(&server, "a Durable Object filled the heap").await;
    assert_eq!(server.get_text("/do/a/get").await, "kept");
    assert_eq!(server.get_text("/do/b/get").await, "other");
    // And the object that failed takes a write afterwards.
    assert_eq!(server.get_text("/do/a/put?v=again").await, "stored");
    assert_eq!(server.get_text("/do/a/get").await, "again");
}

#[tokio::test]
async fn a_loaded_worker_that_fills_the_heap_gets_an_error_and_the_server_goes_on() {
    let server = start(SMALL_HEAP).await;
    for kind in ["objects", "retained"] {
        let (status, body) = ask(&server, &format!("/loaded/grow?kind={kind}")).await;
        assert!(status >= 500, "{kind}: status {status}: {body}");
        assert_serving(&server, "a loaded Worker filled the heap").await;
    }
}

#[tokio::test]
async fn a_decoder_label_that_is_not_an_encoding_throws_a_range_error() {
    let server = start(&[]).await;
    for label in ["constructor", "__proto__", "toString", "hasOwnProperty"] {
        let answer = probe(&server, &format!("name=decoder&label={label}")).await;
        let (name, message) = error_of(&answer);
        assert_eq!(name, "RangeError", "{label}: {answer}");
        assert!(message.contains("invalid"), "{label}: {answer}");
        let answer = probe(&server, &format!("name=decoderStream&label={label}")).await;
        assert_eq!(
            error_of(&answer).0,
            "RangeError",
            "{label} (stream): {answer}"
        );
    }
    assert_serving(&server, "unknown decoder labels").await;
    // A real label still resolves.
    let answer = probe(&server, "name=decoder&label=latin1").await;
    assert_eq!(answer["result"], serde_json::json!(["windows-1252", "a"]));
}

#[tokio::test]
async fn a_url_pattern_ignores_what_a_script_did_to_json() {
    let server = start(&[]).await;
    let answer = probe(&server, "name=patternPolluted").await;
    assert_eq!(
        answer["result"],
        serde_json::json!({ "pathname": "/a/:id", "test": true, "id": "1" }),
        "{answer}"
    );
    let answer = probe(&server, "name=patternReplacedStringify").await;
    assert_eq!(
        answer["result"],
        serde_json::json!({ "pathname": "/b", "test": true }),
        "{answer}"
    );
    assert_serving(&server, "a script changed JSON").await;
}

/// Each of these builds a string that no V8 string can hold, so each needs a
/// few hundred megabytes of the node's memory and, in a debug build, a while.
async fn assert_too_long(name: &str) {
    // A heap that is allowed to hold the source strings of the probes.
    let server = start(&[("CELLD_V8_HEAP_LIMIT_MB", "2048")]).await;
    let response = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()
        .expect("client")
        .get(server.url(&format!("/probe?name={name}")))
        .send()
        .await
        .unwrap_or_else(|error| {
            panic!(
                "{name} got no answer: {error}; the log ends:\n{}",
                tail(&server.log_text())
            )
        });
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(status, 200, "{name}: {body}");
    let answer: Value =
        serde_json::from_str(&body).unwrap_or_else(|error| panic!("{name}: {error}: {body}"));
    let (error, message) = error_of(&answer);
    assert_eq!(error, "RangeError", "{name}: {answer}");
    assert!(
        message.contains("length") || message.contains("memory"),
        "{name}: {answer}"
    );
    assert_serving(&server, name).await;
}

#[tokio::test]
#[ignore = "builds a string of over 500 MB; run with --ignored"]
async fn decoding_more_text_than_a_string_holds_throws_a_range_error() {
    assert_too_long("decoderLatin1Huge").await;
}

#[tokio::test]
#[ignore = "builds a string of over 500 MB; run with --ignored"]
async fn a_url_longer_than_a_string_holds_throws_a_range_error() {
    assert_too_long("urlHuge").await;
}

#[tokio::test]
#[ignore = "builds a string of over 500 MB; run with --ignored"]
async fn base64_of_more_bytes_than_a_string_holds_throws_a_range_error() {
    assert_too_long("base64Huge").await;
}

#[tokio::test]
#[ignore = "builds a string of over 500 MB; run with --ignored"]
async fn a_pattern_longer_than_a_string_holds_throws_a_range_error() {
    assert_too_long("patternHuge").await;
}

#[tokio::test]
async fn a_buffer_far_over_the_budget_throws_a_range_error_the_script_can_catch() {
    let server = start(SMALL_HEAP).await;
    let (status, body) = ask(&server, "/grow?kind=buffer&n=800000000").await;
    assert_eq!(status, 200, "{body}");
    let answer: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(error_of(&answer).0, "RangeError", "{body}");
    assert_serving(&server, "an oversized buffer").await;
}

/// Resident memory of `celld dev` and the node it runs, in KiB.
fn resident_kib(pid: u32) -> u64 {
    let mut total = 0;
    let mut pending = vec![pid];
    while let Some(pid) = pending.pop() {
        if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) {
            total += status
                .lines()
                .find(|line| line.starts_with("VmRSS:"))
                .and_then(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
                .unwrap_or(0);
        }
        if let Ok(children) = std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children")) {
            pending.extend(
                children
                    .split_whitespace()
                    .filter_map(|child| child.parse::<u32>().ok()),
            );
        }
    }
    total
}

/// An isolate whose heap the script keeps full is not given room again each
/// time a request overruns it.
async fn assert_memory_stays_bounded(server: &Server, path: &str) {
    for _ in 0..3 {
        ask(server, path).await;
    }
    let settled = resident_kib(server.pid());
    for _ in 0..15 {
        let (status, body) = ask(server, path).await;
        assert!(status >= 500, "{path}: status {status}: {body}");
    }
    let grown = resident_kib(server.pid()).saturating_sub(settled) / 1024;
    assert!(
        grown < 100,
        "fifteen more overruns of {path} grew the node by {grown} MiB"
    );
    assert_serving(server, path).await;
}

#[tokio::test]
async fn a_durable_object_that_keeps_its_heap_full_does_not_grow_the_node() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/a/put?v=kept").await, "stored");
    assert_memory_stays_bounded(&server, "/do/a/grow?kind=retained").await;
    // An object that has not been touched is served from a fresh isolate.
    assert_eq!(server.get_text("/do/fresh/put?v=new").await, "stored");
    assert_eq!(server.get_text("/do/fresh/get").await, "new");
}

#[tokio::test]
async fn a_loaded_worker_that_keeps_its_heap_full_does_not_grow_the_node() {
    let server = start(SMALL_HEAP).await;
    assert_memory_stays_bounded(&server, "/loaded/grow?kind=retained").await;
}
