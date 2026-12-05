// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What an ended event's pending work does to a promise another event holds.
//!
//! A white-box driver, not a node: it builds a Worker in-process and runs the
//! turns a driver would, so two entries of one isolate can share a promise and
//! one of them can be ended while the other waits.

use super::*;
use crate::js::{Compat, RequestBody, Worker, WorkerConfig, WorkerConfigOptions};
use std::time::Instant;

type Reply = tokio::sync::oneshot::Receiver<Result<HttpResponse, anyhow::Error>>;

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

/// Start one request that suspends, keeping its entry and reply channel so the
/// test can end or poll it the way a driver would.
fn begin(worker: &mut Worker, url: &str, request_id: u128) -> (InFlight, Reply, usize) {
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
    let started = started.len();
    (entry.expect("request starts"), receive, started)
}

/// One request that answers in its first turn.
fn fetch(worker: &mut Worker, path: &str) -> serde_json::Value {
    let (mut entry, mut reply, _) = begin(worker, &format!("http://test{path}"), 0);
    entry.abandon();
    drop(entry);
    let response = reply
        .try_recv()
        .expect("answered in one turn")
        .expect("ok answer");
    serde_json::from_slice(&response.body).expect("json body")
}

/// End `entry` as a client hang-up does.
fn hang_up(worker: &mut Worker, entry: &mut InFlight) {
    drop(worker.turn_cancel_for(entry, CancelCause::Client));
}

const SHARED_TIMER: &str = r#"
const flights = new Map();
let outcomeA = "unset";
let outcomeB = "unset";

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/start") {
      // Shared work: a timer this driver never lets fire, like an outbound
      // fetch whose response never arrives.
      const flight = new Promise((resolve) => setTimeout(resolve, 60000));
      flights.set("k", flight);
      try {
        await flight;
        outcomeA = "resolved";
      } catch (error) {
        outcomeA = "rejected";
      }
      return Response.json({ outcomeA });
    }
    if (url.pathname === "/join") {
      const flight = flights.get("k");
      if (!flight) return Response.json({ error: "no-flight" });
      await flight;
      // The waiter's own next timer, armed in the checkpoint that resumes it.
      await new Promise((resolve) => setTimeout(resolve, 10));
      outcomeB = "resolved";
      return Response.json({ outcomeB });
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

/// A request that hangs up must settle the timer it armed, so a request that
/// awaits a promise built on it answers instead of waiting for its budget.
/// The timer's rejection once had no handler: the callback never ran and the
/// promise stayed pending for ever.
#[test]
fn a_hang_up_settles_the_timer_another_request_awaits() {
    on_engine_thread(|| {
        let mut worker = load(SHARED_TIMER, "settle-shared-timer");
        let (mut a, _reply_a, started) = begin(&mut worker, "http://test/start", 7101);
        assert_eq!(started, 1, "A waits on its timer op");
        let (mut b, mut reply_b, started) = begin(&mut worker, "http://test/join", 7102);
        assert_eq!(started, 0, "B waits on A's promise and holds no op");
        assert!(reply_b.try_recv().is_err(), "B is still suspended");

        hang_up(&mut worker, &mut a);
        drop(a);

        drop(worker.turn_poll(&mut b));
        let response = reply_b
            .try_recv()
            .expect("B answered once A was ended")
            .unwrap_or_else(|error| panic!("B must answer, not fail: {error:#}"));
        let body: serde_json::Value = serde_json::from_slice(&response.body).expect("json");
        assert_eq!(body["outcomeB"], "resolved", "{body}");
    });
}

const RESCHEDULING_TIMER: &str = r#"
let ticks = 0;
let stopped = false;
const nap = () => new Promise((resolve) => setTimeout(resolve, 10));

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/loop") {
      while (!stopped) {
        await nap();
        ticks++;
      }
      return new Response("stopped");
    }
    if (url.pathname === "/ticks") return Response.json({ ticks });
    return new Response("not found", { status: 404 });
  },
};
"#;

/// A loop that sleeps on a timer ends with its event. Firing the timer of an
/// ended event would let each wake arm the next one, and the loop would run on
/// for as long as the isolate lives.
#[test]
fn a_loop_that_sleeps_on_a_timer_ends_with_its_event() {
    on_engine_thread(|| {
        let mut worker = load(RESCHEDULING_TIMER, "ended-timer-loop");
        let (mut entry, _reply, _) = begin(&mut worker, "http://test/loop", 7111);
        hang_up(&mut worker, &mut entry);
        drop(entry);
        let after_end = fetch(&mut worker, "/ticks")["ticks"].as_u64().unwrap();
        // Later turns of the isolate must not advance the dead loop.
        for _ in 0..5 {
            fetch(&mut worker, "/ticks");
        }
        let later = fetch(&mut worker, "/ticks")["ticks"].as_u64().unwrap();
        assert_eq!(later, after_end, "the ended loop kept running");
    });
}
