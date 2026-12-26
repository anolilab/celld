//! A Worker that another loads: the abort of the call that reached it is
//! published as soon as its caller cancels, even when the caller's own request
//! ends with the cancel, and `process.env` holds its text bindings when the
//! compatibility settings ask for it.

use std::time::Duration;

use serde_json::{json, Value};

use super::harness::{observe_for, wait_until, Server};

#[tokio::test]
async fn the_abort_of_a_cancelled_call_reaches_the_loaded_worker() {
    let server = Server::start("loader-abort-env", &[]).await;
    assert_eq!(server.get_text("/start").await, "cancelled");
    let state = wait_until(
        "the loaded Worker to see the abort",
        Duration::from_secs(5),
        || async {
            let state = server.get_text("/state").await;
            (state != "running").then_some(state)
        },
    )
    .await;
    assert_eq!(state, "aborted");
}

#[tokio::test]
async fn the_abort_of_a_call_its_caller_waits_on_reaches_the_loaded_worker() {
    let server = Server::start("loader-abort-env", &[]).await;
    assert_eq!(server.get_text("/await-abort").await, "caller:AbortError");
    let state = wait_until(
        "the loaded Worker to see the abort",
        Duration::from_secs(5),
        || async {
            let state = server.get_text("/state-awaited").await;
            (state != "running").then_some(state)
        },
    )
    .await;
    assert_eq!(state, "aborted");
}

#[tokio::test]
async fn the_abort_of_a_call_that_outlives_the_answer_reaches_the_loaded_worker() {
    let server = Server::start("loader-abort-env", &[]).await;
    assert_eq!(server.get_text("/late-abort").await, "answered");
    let state = wait_until(
        "the loaded Worker to see the abort",
        Duration::from_secs(5),
        || async {
            let state = server.get_text("/state-late").await;
            (state == "aborted").then_some(state)
        },
    )
    .await;
    assert_eq!(state, "aborted");
}

#[tokio::test]
async fn a_call_cancelled_before_the_loaded_worker_holds_it_never_runs_on() {
    let server = Server::start("loader-abort-env", &[]).await;
    assert_eq!(server.get_text("/start-cold").await, "cancelled");
    // The call either never reached the loaded Worker, or reached it and was
    // aborted; it is never left running.
    observe_for(Duration::from_secs(3)).await;
    let state = server.get_text("/state-cold").await;
    assert_ne!(state, "running", "the cancelled call is still running");
}

#[tokio::test]
async fn a_loaded_worker_reads_its_text_bindings_from_process_env() {
    let server = Server::start("loader-abort-env", &[]).await;
    let out: Value = server.get_json("/process-env?mode=on").await;
    assert_eq!(out["atLoad"]["atLoad"], "hi", "{out:#}");
    assert_eq!(
        out["now"]["keys"],
        json!(["GREETING", "NUMBER", "OBJECT"]),
        "{out:#}"
    );
    assert_eq!(out["now"]["now"], "hi", "{out:#}");
    // The binding itself is as it was.
    assert_eq!(out["envGreeting"], "hi", "{out:#}");
    assert_eq!(out["envNumber"], 7, "{out:#}");
    // A number and a plain object are there as their JSON.
    assert_eq!(out["now"]["number"], "7", "{out:#}");
    assert_eq!(out["now"]["object"], r#"{"a":1}"#, "{out:#}");
}

#[tokio::test]
async fn process_env_stays_empty_when_the_flags_do_not_ask_for_it() {
    let server = Server::start("loader-abort-env", &[]).await;
    for mode in ["off", "no-populate"] {
        let out: Value = server.get_json(&format!("/process-env?mode={mode}")).await;
        assert_eq!(out["now"]["keys"], json!([]), "{mode}: {out:#}");
        assert_eq!(out["envGreeting"], "hi", "{mode}: {out:#}");
    }
}
