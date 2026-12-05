// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Which stateless entry owns an op that a shared promise's continuation
//! starts in another entry's turn.
//!
//! A white-box driver, not a node: it builds a Worker in-process and runs the
//! turns a driver would run, so two entries of one isolate can share a promise
//! and one turn's microtask checkpoint can resume both.

use super::*;
use crate::js::{Compat, RequestBody, Worker, WorkerConfig, WorkerConfigOptions};
use std::time::Instant;

/// Runs `test` on a thread created after V8 initialised: the protection-key
/// access an isolate needs is inherited at thread creation.
fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(test).join().expect("engine thread");
}

fn load(script: &str, name: &str) -> Worker {
    let config = WorkerConfig::new(WorkerConfigOptions {
        src: script.to_string(),
        script_name: name.to_string(),
        compat: Compat::default(),
        ..Default::default()
    });
    Worker::load_config(Arc::new(config)).expect("load worker")
}

type Reply = tokio::sync::oneshot::Receiver<Result<HttpResponse, anyhow::Error>>;

fn begin(worker: &mut Worker, url: &str, request_id: u128) -> (InFlight, Reply, Vec<Op>) {
    let (reply, receive) = tokio::sync::oneshot::channel();
    let job = crate::WorkerJob::Fetch {
        queued_at: Instant::now(),
        entrypoint: None,
        invocation_limits: None,
        url: url.to_string(),
        method: "GET".to_string(),
        body: RequestBody::Bytes(bytes::Bytes::new()),
        headers: Vec::new(),
        request_id: Some(request_id),
        tail_report: None,
        reply,
    };
    let (entry, started) = worker.turn_begin(job, None);
    (entry.expect("request starts"), receive, started)
}

const SHARED_THEN_TIMER: &str = r#"
const flights = new Map();
export default {
  async fetch(request) {
    const url = new URL(request.url);
    const key = url.searchParams.get("key");
    if (url.pathname === "/start") {
      const flight = new Promise((resolve) => setTimeout(() => resolve("v"), 20));
      flights.set(key, flight);
      const value = await flight;
      return Response.json({ value });
    }
    if (url.pathname === "/join") {
      const flight = flights.get(key);
      if (!flight) return Response.json({ error: "no-flight" });
      const value = await flight;
      // The waiter's own next op, started after the shared work settled.
      await new Promise((resolve) => setTimeout(resolve, 20));
      return Response.json({ value });
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

/// After awaiting a promise another request settled, a request's next timer
/// belongs to that request. One checkpoint resumes both entries, and the timer
/// the waiter starts there is raised during the starter's turn. Adopted by the
/// starter, it is dropped when the starter answers and the waiter never wakes.
#[test]
#[ignore = "fails: a stateless entry gets a continuation token only when the Worker imports node:fs, so an op raised in another entry's checkpoint is adopted by that entry"]
fn a_waiter_of_a_shared_promise_owns_the_next_op_it_starts() {
    on_engine_thread(|| {
        let mut worker = load(SHARED_THEN_TIMER, "shared-then-timer");
        let (mut starter, mut starter_reply, started) =
            begin(&mut worker, "http://test/start?key=x", 7301);
        assert_eq!(started.len(), 1, "the starter waits on its timer");
        let (waiter, _waiter_reply, waiter_started) =
            begin(&mut worker, "http://test/join?key=x", 7302);
        assert!(waiter_started.is_empty(), "the waiter holds no op yet");

        // The shared timer fires; one checkpoint resumes the starter, which
        // answers, and the waiter, which starts its own timer.
        let (id, future) = started.into_iter().next().unwrap();
        let settled = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("settle runtime")
            .block_on(future);
        let adopted = worker.turn_deliver(&mut starter, id, settled);
        drop(starter);
        drop(waiter);

        assert!(
            adopted.is_empty(),
            "the starter adopted {} op(s) the waiter started",
            adopted.len()
        );
        let response = starter_reply
            .try_recv()
            .expect("the starter answered")
            .expect("ok answer");
        assert_eq!(response.status, 200);
    });
}
