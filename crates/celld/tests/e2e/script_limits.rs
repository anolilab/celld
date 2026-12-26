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
pub(super) async fn ask(server: &Server, path: &str) -> (u16, String) {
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
    assert_eq!(wait_for_text(&server, "/do/a/get").await, "kept");
    assert_eq!(wait_for_text(&server, "/do/b/get").await, "other");
    // And the object that failed takes a write afterwards.
    assert_eq!(wait_for_text(&server, "/do/a/put?v=again").await, "stored");
    assert_eq!(wait_for_text(&server, "/do/a/get").await, "again");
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

/// Resident memory growth over `overruns` more overruns of `path`, after three
/// that settle the node. A reset isolate is replaced and freed, so the node
/// does not grow with the number of overruns.
async fn assert_memory_stays_bounded(server: &Server, path: &str, overruns: usize) {
    for _ in 0..3 {
        ask(server, path).await;
    }
    let settled = resident_kib(server.pid());
    for _ in 0..overruns {
        let (status, body) = ask(server, path).await;
        assert!(status >= 500, "{path}: status {status}: {body}");
    }
    let grown = resident_kib(server.pid()).saturating_sub(settled) / 1024;
    assert!(
        grown < 250,
        "{overruns} more overruns of {path} grew the node by {grown} MiB"
    );
    assert_serving(server, path).await;
}

#[tokio::test]
async fn a_durable_object_that_keeps_its_heap_full_is_restarted_and_serves_again() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/a/put?v=kept").await, "stored");
    assert_memory_stays_bounded(&server, "/do/a/grow?kind=retained", 15).await;
    let kept = wait_for_text(&server, "/do/a/get").await;
    assert_eq!(kept, "kept", "the object lost what it had stored");
}

#[tokio::test]
async fn fifty_overruns_leave_the_memory_of_the_node_bounded() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/a/put?v=kept").await, "stored");
    assert_memory_stays_bounded(&server, "/do/a/grow?kind=objects", 50).await;
    assert_eq!(wait_for_text(&server, "/do/a/get").await, "kept");
}

#[tokio::test]
async fn a_loaded_worker_that_keeps_its_heap_full_does_not_grow_the_node() {
    let server = start(SMALL_HEAP).await;
    assert_memory_stays_bounded(&server, "/loaded/grow?kind=retained", 15).await;
}

/// A loaded Worker whose heap a collection frees serves again.
#[tokio::test]
async fn a_loaded_worker_serves_again_after_an_overrun_that_a_collection_cured() {
    let server = start(SMALL_HEAP).await;
    let (status, _) = ask(&server, "/loaded/grow?kind=objects").await;
    assert!(status >= 500);
    let answer = wait_for_text(&server, "/loaded/grow?kind=ok").await;
    assert_eq!(answer, "ok");
}

/// The body of a GET that answers 200, waited for while an object restarts.
pub(super) async fn wait_for_text(server: &Server, path: &str) -> String {
    super::harness::wait_until(path, std::time::Duration::from_secs(30), || async {
        let (status, body) = ask(server, path).await;
        (status == 200).then_some(body)
    })
    .await
}

pub(super) fn rows_of(body: &str) -> Vec<String> {
    serde_json::from_str(body).unwrap_or_else(|error| panic!("rows: {error}: {body}"))
}

/// An overrun in the middle of a transaction or a concurrency block ends the
/// object, and what a transaction had written and not committed is gone for good: a write acknowledged afterwards stays, the unfinished one
/// does not return after the node is killed and started again, and an object
/// that shared the isolate goes on with its data.
async fn assert_overrun_in_write_loses_nothing_acknowledged(op: &str, committed: &[&str]) {
    let mut server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/a/insert?v=before").await, "inserted");
    assert_eq!(server.get_text("/do/other/put?v=theirs").await, "stored");

    let (status, body) = ask(&server, &format!("/do/a/{op}")).await;
    assert!(status >= 500, "{op}: status {status}: {body}");

    // The object restarts on its own isolate; its next write is acknowledged.
    let acknowledged = super::harness::wait_until(
        "a write the object acknowledges after the overrun",
        std::time::Duration::from_secs(30),
        || async {
            let (status, body) = ask(&server, "/do/a/insert?v=after").await;
            (status == 200).then_some(body)
        },
    )
    .await;
    assert_eq!(acknowledged, "inserted");
    let expected: Vec<&str> = ["before"]
        .into_iter()
        .chain(committed.iter().copied())
        .chain(["after"])
        .collect();
    assert_eq!(
        rows_of(&wait_for_text(&server, "/do/a/rows").await),
        expected
    );
    assert_eq!(wait_for_text(&server, "/do/other/get").await, "theirs");

    server.kill9();
    server.restart().await;
    let expected: Vec<&str> = ["before"]
        .into_iter()
        .chain(committed.iter().copied())
        .chain(["after"])
        .collect();
    assert_eq!(
        rows_of(&wait_for_text(&server, "/do/a/rows").await),
        expected
    );
    assert_eq!(wait_for_text(&server, "/do/other/get").await, "theirs");
}

#[tokio::test]
async fn an_overrun_inside_a_synchronous_transaction_leaves_no_open_transaction() {
    assert_overrun_in_write_loses_nothing_acknowledged("tx-sync", &[]).await;
}

#[tokio::test]
async fn an_overrun_inside_an_asynchronous_transaction_leaves_no_open_transaction() {
    assert_overrun_in_write_loses_nothing_acknowledged("tx", &[]).await;
}

#[tokio::test]
async fn an_overrun_inside_a_concurrency_block_does_not_hold_the_object_shut() {
    // The block's write was not in a transaction, so it was committed as it was made.
    assert_overrun_in_write_loses_nothing_acknowledged("block", &["in-block"]).await;
}

/// An object that shares the isolate with the one that overran is told its
/// isolate was reset, and works again on a fresh one within seconds.
#[tokio::test]
async fn an_object_that_shared_the_isolate_goes_on_with_its_data() {
    let server = start(SMALL_HEAP).await;
    for name in ["x", "y", "z"] {
        assert_eq!(
            server
                .get_text(&format!("/do/{name}/put?v={name}-data"))
                .await,
            "stored"
        );
    }
    let (status, body) = ask(&server, "/do/a/grow?kind=retained").await;
    assert!(status >= 500, "status {status}: {body}");
    for name in ["x", "y", "z"] {
        let data = wait_for_text(&server, &format!("/do/{name}/get")).await;
        assert_eq!(data, format!("{name}-data"));
    }
}

/// A co-tenant's alarm that came due while its isolate was reset runs on the
/// fresh isolate.
#[tokio::test]
async fn an_alarm_of_an_object_that_shared_the_isolate_still_runs() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(
        server.get_text("/do/other/set-alarm?ms=2000").await,
        "armed"
    );
    let (status, _) = ask(&server, "/do/a/grow?kind=retained").await;
    assert!(status >= 500);
    let ran = super::harness::wait_until(
        "the alarm of the other object",
        std::time::Duration::from_secs(40),
        || async {
            let (status, body) = ask(&server, "/do/other/alarms").await;
            (status == 200 && body == "1").then_some(body)
        },
    )
    .await;
    assert_eq!(ran, "1");
}

/// A script stopped for its CPU limit does not run its `finally` either, so the
/// transaction it held is rolled back by the host.
#[tokio::test]
async fn a_cpu_stop_inside_a_transaction_leaves_no_open_transaction() {
    let mut server = Server::start("script-limits-facet-cpu", &[]).await;
    let (status, _) = ask(&server, "/insert?v=before").await;
    assert_eq!(status, 200);
    let (status, body) = ask(&server, "/spin-tx").await;
    assert!(status >= 500, "status {status}: {body}");
    super::harness::wait_until(
        "a write acknowledged after the stop",
        std::time::Duration::from_secs(30),
        || async {
            let (status, _) = ask(&server, "/insert?v=after").await;
            (status == 200).then_some(())
        },
    )
    .await;
    let left_open = |body: String| rows_of(&body).contains(&"IN_TX".to_string());
    assert!(!left_open(wait_for_text(&server, "/rows").await));
    server.kill9();
    server.restart().await;
    assert!(!left_open(wait_for_text(&server, "/rows").await));
}

/// An alarm that fills the heap each time it runs counts each attempt against
/// its retry limit, as one that throws does, so it is given up after the limit
/// instead of being retried for ever. The backoff doubles from two seconds, so
/// this takes about two minutes.
#[tokio::test]
async fn an_alarm_that_overruns_the_heap_is_given_up_after_the_retry_limit() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/n/overrun-alarm").await, "armed");
    // The alarm is unset while an attempt runs, so wait for the last attempt
    // the limit allows (the first and six retries) and then for no alarm.
    super::harness::wait_until(
        "the alarm to be given up",
        std::time::Duration::from_secs(300),
        || async {
            let (status, body) = ask(&server, "/do/n/attempts").await;
            let attempts: Vec<i64> = serde_json::from_str(&body).ok()?;
            let (_, next) = ask(&server, "/do/n/next-alarm").await;
            let next: Value = serde_json::from_str(&next).ok()?;
            (status == 200 && attempts.len() >= 7 && next["at"].is_null()).then_some(())
        },
    )
    .await;
    // Given up: nothing runs it again.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let attempts = wait_for_text(&server, "/do/n/attempts").await;
    let attempts: Vec<i64> = serde_json::from_str(&attempts).expect("attempts");
    assert_eq!(attempts.len(), 7, "{attempts:?}");
    let (_, next) = ask(&server, "/do/n/next-alarm").await;
    assert!(serde_json::from_str::<Value>(&next).expect("json")["at"].is_null());
}

/// An object that is restarted because another one overran does not wait for
/// the back-off that the one that overran keeps: overruns a moment apart do not
/// cost the neighbour the seconds of the back-off.
#[tokio::test]
async fn a_neighbour_of_an_object_that_overran_twice_goes_on_without_waiting() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/n/put?v=kept").await, "stored");
    for _ in 0..2 {
        let (status, _) = ask(&server, "/do/a/grow?kind=objects").await;
        assert!(status >= 500);
        let stopped = std::time::Instant::now();
        assert_eq!(wait_for_text(&server, "/do/n/get").await, "kept");
        assert!(
            stopped.elapsed() < std::time::Duration::from_millis(2500),
            "the neighbour waited {:?} for its restart",
            stopped.elapsed()
        );
    }
}

/// A heap that is full of garbage when V8 asks for room, and is not stopped,
/// is collected before anything is reset: the isolate and the objects in it go on.
#[tokio::test]
async fn an_isolate_whose_garbage_a_collection_frees_is_not_reset() {
    let server = start(SMALL_HEAP).await;
    assert_eq!(server.get_text("/do/n/put?v=kept").await, "stored");
    let n = std::env::var("GARBAGE_N").unwrap_or_else(|_| "1100000".into());
    let (status, body) = ask(&server, &format!("/do/a/garbage?n={n}")).await;
    assert_eq!((status, body.as_str()), (200, "RangeError"));
    // The next turn finds the flag the request set and the garbage still there.
    assert_eq!(server.get_text("/do/n/get").await, "kept");
    assert_eq!(server.get_text("/do/a/garbage?n=10").await, "RangeError");
    let log = server.log_text();
    assert!(
        log.contains("isolate_heap_recovered"),
        "the callback never fired, so this tests nothing:\n{}",
        tail(&log)
    );
    assert!(
        !log.contains("isolate_reset"),
        "the isolate was reset:\n{}",
        tail(&log)
    );
}

/// The answer to `path`, or `None` when the script was not ended in time. Each
/// loop gets a server of its own, so one that is not ended cannot hide another.
async fn answer_within_seconds(path: &str, seconds: u64) -> Option<(u16, String)> {
    let server = start(SMALL_HEAP).await;
    tokio::time::timeout(std::time::Duration::from_secs(seconds), ask(&server, path))
        .await
        .ok()
}

/// A loop is ended by the limits however it spends its time: the one that keeps
/// what it allocates by the memory limit, the others by the CPU limit. The
/// optimised code of a loop checks for the end as the interpreter does.
async fn assert_loops_are_ended(route: &str, kinds: &[&str], text: &str) {
    let mut escaped = Vec::new();
    for kind in kinds {
        match answer_within_seconds(&format!("/{route}?kind={kind}&n=1"), 15).await {
            Some((status, body)) if status >= 500 && body.contains(text) => {}
            other => escaped.push(format!("{kind}: {other:?}")),
        }
    }
    assert!(
        escaped.is_empty(),
        "loops the limit did not end with {text:?}:\n{}",
        escaped.join("\n")
    );
}

#[tokio::test]
async fn a_loop_that_fills_arrays_is_ended_by_the_memory_limit() {
    assert_loops_are_ended(
        "grow",
        &["fill", "fillobj", "arr", "str", "map", "warm", "inner"],
        "memory limit",
    )
    .await;
}

#[tokio::test]
async fn a_loop_that_allocates_what_it_drops_is_ended_by_the_cpu_limit() {
    assert_loops_are_ended(
        "cpu",
        &[
            "spin",
            "sum",
            "call",
            "random",
            "fillcpu",
            "fillstore",
            "warmcpu",
            "newarr",
            "obj",
            "json",
            "str",
            "wasm",
            "regex",
            "sort",
            "gen",
        ],
        "CPU limit",
    )
    .await;
}

/// `Atomics.wait` would block the isolate with no CPU for any limit to see, so
/// it is disabled and throws, as on workerd's main thread.
#[tokio::test]
async fn atomics_wait_is_disabled() {
    let server = start(&[]).await;
    let answer = probe(&server, "name=atomicsWait").await;
    assert_eq!(error_of(&answer).0, "TypeError", "{answer}");
    assert_serving(&server, "Atomics.wait").await;
}

/// A script that asks for more typed-array memory than it may is refused the
/// allocation, and the loop that asked ends with the error.
#[tokio::test]
async fn a_loop_of_typed_arrays_is_refused_at_the_budget() {
    let (status, body) = answer_within_seconds("/grow?kind=typed&n=1", 15)
        .await
        .expect("the loop of typed arrays was not ended");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("RangeError"), "{body}");
}
