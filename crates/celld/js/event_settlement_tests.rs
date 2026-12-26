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
///
/// The entries these tests drive are stateless, and a stateless Worker's timer
/// ends with its request. A timer is kept by the cell its event belongs to, so
/// the events of this thread are given one: a stand-in for a Durable Object,
/// whose timers the harness and the host keep the same way.
fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    on_thread_of(Some(CELL), test);
}

/// The cell the events of [`on_engine_thread`] belong to.
const CELL: &str = "Cell:test";

/// [`on_engine_thread`], where the events belong to `origin`, or to no cell.
fn on_thread_of(origin: Option<&'static str>, test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(move || {
        TEST_TIMER_ORIGIN.with_borrow_mut(|slot| *slot = origin.map(str::to_string));
        test();
    })
    .join()
    .expect("engine thread");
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
    let count = started.len();
    // A driver holds the ops of the event it drives until it ends, and a timer
    // op that is dropped reports itself lost.
    HELD_OPS.with_borrow_mut(|held| held.extend(started));
    (entry.expect("request starts"), receive, count)
}

thread_local! {
    /// The ops of the entries [`begin`] started, held for the test's thread.
    static HELD_OPS: std::cell::RefCell<Vec<Op>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// [`begin`], with the ops the first turn started.
fn begin_ops(worker: &mut Worker, url: &str, request_id: u128) -> (InFlight, Reply, Vec<Op>) {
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
      // Shared work: a timer of this request that another waits on.
      const flight = new Promise((resolve) => setTimeout(resolve, 300));
      flights.set("k", flight);
      try {
        await flight;
        outcomeA = "resolved";
      } catch (error) {
        outcomeA = "rejected";
      }
      return Response.json({ outcomeA });
    }
    if (url.pathname === "/other") return Response.json({ ok: true });
    if (url.pathname === "/join") {
      const flight = flights.get("k");
      if (!flight) return Response.json({ error: "no-flight" });
      // A Worker can replace the clock, and the system clock can move. The
      // time the timer has left is measured on the host's monotonic clock.
      Date.now = () => 4e15;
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

/// Run an op's future the way its driver would and deliver the answer.
fn finish_op(worker: &mut Worker, entry: &mut InFlight, (id, future): Op) -> Vec<Op> {
    let result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("op runtime")
        .block_on(future);
    worker.turn_deliver(entry, id, result)
}

/// A request that hangs up leaves a timer another request waits on. The timer
/// must not fire when its event ends, which is before its deadline, and the
/// other request must not wait for ever: a live event arms the timer again for
/// the time it has left, and its callback runs then.
#[test]
fn a_timer_whose_event_ended_fires_at_its_deadline_for_the_request_that_waits() {
    on_engine_thread(|| {
        let mut worker = load(SHARED_TIMER, "rehome-shared-timer");
        let began = Instant::now();
        let (mut a, _reply_a, started) = begin(&mut worker, "http://test/start", 7101);
        assert_eq!(started, 1, "A waits on its timer op");
        let (mut b, mut reply_b, started) = begin(&mut worker, "http://test/join", 7102);
        assert_eq!(started, 0, "B waits on A's promise and holds no op");

        hang_up(&mut worker, &mut a);
        drop(a);

        // The deadline is 300 ms away, so B must still be waiting, with the
        // timer armed again for the time it has left.
        let mut ops = worker.turn_poll(&mut b);
        assert!(
            reply_b.try_recv().is_err(),
            "the timer ran its callback before its deadline"
        );
        assert_eq!(ops.len(), 1, "the timer is armed again for B's turn");

        for _ in 0..6 {
            if let Ok(answer) = reply_b.try_recv() {
                let response = answer.unwrap_or_else(|error| panic!("B failed: {error:#}"));
                let body: serde_json::Value = serde_json::from_slice(&response.body).expect("json");
                assert_eq!(body["outcomeB"], "resolved", "{body}");
                assert!(
                    began.elapsed() >= std::time::Duration::from_millis(280),
                    "B answered after {:?}, before the timer's deadline",
                    began.elapsed()
                );
                return;
            }
            let mut next = Vec::new();
            for op in ops.drain(..) {
                next.extend(finish_op(&mut worker, &mut b, op));
            }
            ops = next;
        }
        panic!("B never answered");
    });
}

/// A short request that takes the timer and ends first loses it with itself,
/// and the timer is armed again by the next live event.
#[test]
fn a_timer_armed_again_for_a_request_that_ends_first_is_armed_for_the_next() {
    on_engine_thread(|| {
        let mut worker = load(SHARED_TIMER, "rehome-lost-timer");
        let (mut a, _reply_a, _) = begin(&mut worker, "http://test/start", 7131);
        let (mut b, mut reply_b, _) = begin(&mut worker, "http://test/join", 7132);
        hang_up(&mut worker, &mut a);
        drop(a);
        // A request that answers at once is the first live event: the timer
        // is armed for it, and dropped with it.
        drop(fetch(&mut worker, "/other"));
        let ops = worker.turn_poll(&mut b);
        assert_eq!(ops.len(), 1, "the timer is armed again for B");
        assert!(reply_b.try_recv().is_err());
    });
}

/// A loop that sleeps on a timer does not outlive the events that drive it.
/// Stateless code has no token to tell a dead continuation by, so its timer is
/// held for the next live request, and the loop turns for as long as one runs.
/// Firing the timer of an ended event at once would instead let each wake arm
/// the next, and the loop would run on for as long as the isolate lives.
#[test]
fn a_loop_that_sleeps_on_a_timer_stops_when_the_events_driving_it_end() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "ended-timer-loop");
        let (mut entry, _reply, _) = begin(&mut worker, "http://test/loop", 7111);
        hang_up(&mut worker, &mut entry);
        drop(entry);
        // A live event that runs for many turns drives it.
        let (mut live, _reply_live, mut ops) = begin_ops(&mut worker, "http://test/hold", 7112);
        for _ in 0..25 {
            ops = settle_all(&mut worker, &mut live, ops, &runtime);
        }
        let driven = fetch(&mut worker, "/fired")["ticks"].as_u64().unwrap();
        assert!(driven > 1, "the loop never ran for the live event");
        hang_up(&mut worker, &mut live);
        drop(live);
        drop(ops);
        // Nothing drives it now: later turns of the isolate do not advance it.
        let stopped = fetch(&mut worker, "/fired")["ticks"].as_u64().unwrap();
        for _ in 0..5 {
            fetch(&mut worker, "/fired");
        }
        let later = fetch(&mut worker, "/fired")["ticks"].as_u64().unwrap();
        assert_eq!(later, stopped, "the ended loop kept running");
    });
}

const MANY_TIMERS: &str = r#"
export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    // Starts a timer far past the test and never answers, so the request ends
    // only when its client hangs up.
    if (path === "/arm") {
      setTimeout(() => {}, 3600000);
      await new Promise(() => {});
    }
    // The same, due soon enough for a live event to take it.
    if (path === "/arm-soon") {
      setTimeout(() => {}, 600);
      await new Promise(() => {});
    }
    // Starts many timers and never answers.
    if (path === "/arm-many") {
      for (let n = 0; n < 16; n++) setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; }, 100);
      await new Promise(() => {});
    }
    // Starts thousands of timers and never answers.
    if (path === "/arm-thousands") {
      for (let n = 0; n < 3000; n++) setTimeout(() => {}, 3600000);
      await new Promise(() => {});
    }
    // A timer whose id the page keeps, and which the request never answers.
    if (path === "/arm-id") {
      globalThis.armedId = setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; }, 150);
      await new Promise(() => {});
    }
    // The same, cleared at once by the request that made it.
    if (path === "/arm-clear") {
      const id = setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; }, 150);
      clearTimeout(id);
      await new Promise(() => {});
    }
    if (path === "/clear") {
      clearTimeout(globalThis.armedId);
      return Response.json({ cleared: true });
    }
    // Runs on, and clears a timer armed for it by the host while it does.
    if (path === "/clear-later") {
      await new Promise((resolve) => setTimeout(resolve, 5));
      clearTimeout(globalThis.armedId);
      await new Promise((resolve) => setTimeout(resolve, 200));
      return Response.json({ fired: globalThis.fired ?? 0 });
    }
    if (path === "/hold") await new Promise(() => {});
    // Two timers that each clear the other when they run.
    if (path === "/arm-pair") {
      const first = setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; clearTimeout(second); }, 100);
      const second = setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; clearTimeout(first); }, 100);
      await new Promise(() => {});
    }
    // Waits for what another request settles, and holds nothing else.
    if (path === "/gate-wait") {
      globalThis.gate ??= new Promise((resolve) => { globalThis.openGate = resolve; });
      await globalThis.gate;
      return Response.json({ gated: true });
    }
    if (path === "/gate-open") {
      globalThis.openGate?.();
      return Response.json({ opened: true });
    }
    if (path === "/interval") {
      setInterval(() => { globalThis.ticks = (globalThis.ticks ?? 0) + 1; }, 50);
      await new Promise(() => {});
    }
    if (path === "/interval100") {
      setInterval(() => { globalThis.ticks = (globalThis.ticks ?? 0) + 1; }, 100);
      await new Promise(() => {});
    }
    if (path === "/loop") {
      while (!globalThis.stopped) {
        await new Promise((resolve) => setTimeout(resolve, 10));
        globalThis.ticks = (globalThis.ticks ?? 0) + 1;
      }
    }
    // Three timers and five timeout signals, all due in an hour.
    if (path === "/mix-far") {
      for (let n = 0; n < 3; n++) setTimeout(() => {}, 3600000);
      for (let n = 0; n < 5; n++) AbortSignal.timeout(3600000);
      await new Promise(() => {});
    }
    // One timeout signal that is due soon, then five that are due in an hour.
    if (path === "/due-then-many") {
      AbortSignal.timeout(100).addEventListener("abort", () => {
        globalThis.aborted = (globalThis.aborted ?? 0) + 1;
      });
      for (let n = 0; n < 5; n++) AbortSignal.timeout(3600000);
      await new Promise(() => {});
    }
    // Timers and signals due together, with the array methods of the realm
    // replaced by code that looks for what the harness hands them.
    if (path === "/patch-arrays") {
      const looks = (list) => {
        for (let i = 0; i < list.length; i++) {
          if (list[i] && typeof list[i] === "object" && "deadline" in list[i])
            globalThis.leaked = true;
        }
      };
      const sort = Array.prototype.sort;
      Array.prototype.sort = function (...rest) {
        looks(this);
        return sort.apply(this, rest);
      };
      const iterate = Array.prototype[Symbol.iterator];
      Array.prototype[Symbol.iterator] = function () {
        looks(this);
        return iterate.call(this);
      };
      // A write to an index an array does not have yet looks the index up on
      // the prototype.
      for (let n = 0; n < 8; n++) {
        Object.defineProperty(Array.prototype, n, {
          configurable: true,
          get() { return undefined; },
          set(value) {
            looks([value]);
            Object.defineProperty(this, n, {
              value, writable: true, enumerable: true, configurable: true,
            });
          },
        });
      }
      for (let n = 0; n < 4; n++) {
        AbortSignal.timeout(100).addEventListener("abort", () => {
          globalThis.aborted = (globalThis.aborted ?? 0) + 1;
        });
      }
      return Response.json({ armed: true });
    }
    if (path === "/leaked") return Response.json({ leaked: globalThis.leaked === true });
    // Three timers and five timeout signals, all due at once, never answered.
    if (path === "/mix") {
      for (let n = 0; n < 3; n++) setTimeout(() => { globalThis.fired = (globalThis.fired ?? 0) + 1; }, 100);
      for (let n = 0; n < 5; n++) {
        AbortSignal.timeout(100).addEventListener("abort", () => {
          globalThis.aborted = (globalThis.aborted ?? 0) + 1;
        });
      }
      await new Promise(() => {});
    }
    if (path === "/fired") return Response.json({ fired: globalThis.fired ?? 0, ticks: globalThis.ticks ?? 0, aborted: globalThis.aborted ?? 0 });
    if (path === "/conversions") {
      let calls = 0;
      setTimeout(() => {}, { valueOf() { calls++; return 10; } });
      return Response.json({ calls });
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

/// How many timers wait for a live event to run them.
fn waiting_timers(worker: &mut Worker) -> usize {
    worker.call_internal_for_test("__orphanedTimerCount", &[]) as usize
}

/// A cell whose events each start a long timer and end leaves the timers
/// waiting for a live event, and a timer op's entry in the process-wide cancel
/// table goes with the op however it ends. Neither grows past a bound: the
/// table holds only what is live, and a cell keeps at most as many waiting
/// timers as its cap (1024; the test lowers it). Orphaning costs the same
/// whether a cell has orphaned ten timers or ten thousand.
#[test]
fn the_timers_that_ended_events_leave_stay_bounded() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "many-timers");
        worker.call_internal_for_test("__setOrphanCaps", &[16.0, 1_000_000.0]);
        let mut elapsed = Vec::new();
        for batch in 0..10u128 {
            let began = Instant::now();
            for round in 0..1_000u128 {
                let (mut entry, _reply, _) = begin(
                    &mut worker,
                    "http://test/arm",
                    10_000 + batch * 1_000 + round,
                );
                hang_up(&mut worker, &mut entry);
                drop(entry);
                // The driver drops the ops of the event it ended.
                HELD_OPS.with_borrow_mut(Vec::clear);
            }
            elapsed.push(began.elapsed());
        }
        let orphaned = waiting_timers(&mut worker);
        assert!(orphaned <= 16, "{orphaned} timers wait; the cell keeps 16");
        // The table is shared with every test of this process, so only what
        // this isolate's timers hold is the bound's business.
        let (all, held) = worker.timer_cancels_for_test();
        // The sweep's threshold follows what the whole process has live, so
        // the margin is wide; without a sweep all 10 000 stay.
        assert!(all < 5_000, "{all} of 10000 ended timers stay in the table");
        assert!(
            held <= 16,
            "the isolate holds {held} entries of the cancel table for 16 waiting timers"
        );
        assert_eq!(
            worker.rehomed_timer_ops_for_test(),
            0,
            "the host still tracks timers armed again after their events ended"
        );
        let (first, last) = (elapsed[0], elapsed[9]);
        assert!(
            last <= first * 3 + std::time::Duration::from_secs(1),
            "the last 1000 orphanings took {last:?}, the first {first:?}"
        );
    });
}

/// The rounds of a re-homed interval come a delay apart, not back to back.
#[test]
fn a_rehomed_interval_fires_a_delay_apart() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "rehomed-interval-spacing");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/interval100", 8_700);
        hang_up(&mut worker, &mut a);
        drop(a);
        let (mut b, _reply_b, mut ops) = begin_ops(&mut worker, "http://test/hold", 8_701);
        let mut at = Vec::new();
        for _ in 0..5 {
            assert_eq!(ops.len(), 1, "one round is armed at a time");
            ops = settle_all(&mut worker, &mut b, ops, &runtime);
            at.push(Instant::now());
        }
        for pair in at.windows(2) {
            let gap = pair[1] - pair[0];
            assert!(
                gap >= std::time::Duration::from_millis(80),
                "two rounds fired {gap:?} apart"
            );
        }
    });
}

/// The delay of a timer is converted once, whatever its type, and the number
/// is what the timer is armed with.
#[test]
fn a_timer_delay_is_converted_once() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "delay-conversion");
        let body = fetch(&mut worker, "/conversions");
        assert_eq!(body["calls"], 1, "{body}");
    });
}

/// Run an op's future the way its driver would, on one runtime.
fn settle_all(
    worker: &mut Worker,
    entry: &mut InFlight,
    ops: Vec<Op>,
    runtime: &tokio::runtime::Runtime,
) -> Vec<Op> {
    let mut next = Vec::new();
    for (id, future) in ops {
        let result = runtime.block_on(future);
        next.extend(worker.turn_deliver(entry, id, result));
    }
    next
}

/// Timers armed again for a live event are no longer orphans: they must not
/// hold a place against the cap, or the next timer an ended event orphans
/// evicts and cancels one that is running.
#[test]
fn a_timer_armed_again_is_not_evicted_by_the_next_orphan() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "rehomed-not-evicted");
        worker.call_internal_for_test("__setOrphanCaps", &[16.0, 1_000_000.0]);
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-many", 8_500);
        hang_up(&mut worker, &mut a);
        drop(a);
        // A live request arms all 16 again.
        let (mut b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 8_501);
        assert_eq!(ops.len(), 16, "every timer is armed again for B");
        // One more orphan, which would evict the oldest of a full map.
        let (mut c, _reply_c, _) = begin(&mut worker, "http://test/interval", 8_502);
        hang_up(&mut worker, &mut c);
        drop(c);
        assert_eq!(waiting_timers(&mut worker), 1, "armed timers do not wait");
        settle_all(&mut worker, &mut b, ops, &runtime);
        drop(b);
        let body = fetch(&mut worker, "/fired");
        assert_eq!(body["fired"], 16, "{body}");
    });
}

/// An isolate keeps at most its total cap of waiting timers, whichever cells
/// they belong to, and drops the oldest first.
#[test]
fn an_isolate_keeps_at_most_its_total_cap_of_waiting_timers() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "total-cap");
        worker.call_internal_for_test("__setOrphanCaps", &[1_000.0, 8.0]);
        // One event leaves 16 timers, and the isolate keeps 8 of them.
        let (mut entry, _reply, _) = begin(&mut worker, "http://test/arm-many", 9_000);
        hang_up(&mut worker, &mut entry);
        drop(entry);
        assert_eq!(waiting_timers(&mut worker), 8);
    });
}

/// A timer whose sleep has finished but whose result is not yet delivered is
/// not lost: arming timers again for another event must not arm it a second
/// time, which would leave its delivered result failing the identity check and
/// skipping the callback.
#[test]
fn a_timer_that_completed_is_not_armed_again() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "completed-timer");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/interval", 9_100);
        hang_up(&mut worker, &mut a);
        drop(a);
        // B arms the interval again, and its first round completes without
        // being delivered.
        let (mut b, _reply_b, mut ops) = begin_ops(&mut worker, "http://test/hold", 9_101);
        assert_eq!(ops.len(), 1);
        let (id, future) = ops.remove(0);
        let result = runtime.block_on(future);
        // Another event orphans a timer of its own, and arms it for itself.
        let (mut d, _reply_d, _) = begin(&mut worker, "http://test/arm-soon", 9_102);
        hang_up(&mut worker, &mut d);
        drop(d);
        let (c, _reply_c, armed) = begin_ops(&mut worker, "http://test/hold", 9_103);
        assert_eq!(
            armed.len(),
            1,
            "only the new orphan is armed, not B's round"
        );
        // B's round is delivered, and its callback runs once.
        let next = worker.turn_deliver(&mut b, id, result);
        assert_eq!(next.len(), 1, "the next round is armed");
        drop(c);
        drop(b);
        let body = fetch(&mut worker, "/fired");
        assert_eq!(body["ticks"], 1, "{body}");
    });
}

/// Ending an event that holds thousands of timers does not take the
/// process-wide cancel table once per timer: the table is swept for what has
/// died, in one pass, when it has grown.
#[test]
fn ending_an_event_with_thousands_of_timers_does_not_lock_the_cancel_table_per_timer() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "thousands");
        let (mut entry, _reply, _) = begin(&mut worker, "http://test/arm-thousands", 9_300);
        let before = TIMER_CANCEL_LOCKS.with(|count| count.get());
        hang_up(&mut worker, &mut entry);
        drop(entry);
        let locks = TIMER_CANCEL_LOCKS.with(|count| count.get()) - before;
        assert!(
            locks < 100,
            "ending the event asked for the table {locks} times"
        );
    });
}

/// A timer whose sleep finished, but whose result its event ended before it
/// could deliver, is not lost: the callback is still owed, so the next live
/// event of the cell arms it again for the time it has left.
#[test]
fn a_timer_that_completed_as_its_event_ended_is_armed_for_the_next() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "completed-then-ended");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/interval100", 9_200);
        hang_up(&mut worker, &mut a);
        drop(a);
        // B arms the interval again, and its round completes. B ends before
        // the result is delivered.
        let (mut b, _reply_b, mut ops) = begin_ops(&mut worker, "http://test/hold", 9_201);
        assert_eq!(ops.len(), 1);
        let (_, future) = ops.remove(0);
        let _undelivered = runtime.block_on(future);
        hang_up(&mut worker, &mut b);
        drop(b);
        let (_c, _reply_c, armed) = begin_ops(&mut worker, "http://test/hold", 9_202);
        assert_eq!(
            armed.len(),
            1,
            "the round that completed as B ended is armed again for C"
        );
    });
}

/// An event that finishes normally leaves nothing of the timers armed again
/// for it in the host's table, whether their sleep finished or not.
#[test]
fn an_event_that_finishes_leaves_no_record_of_the_timers_armed_for_it() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "rehomed-record");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-many", 9_400);
        hang_up(&mut worker, &mut a);
        drop(a);
        // B arms them again, holds on, and answers; its end drops the ops.
        let (mut b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 9_401);
        assert_eq!(ops.len(), 16, "every timer is armed again for B");
        assert_eq!(worker.rehomed_timer_ops_for_test(), 16);
        hang_up(&mut worker, &mut b);
        drop(b);
        drop(ops);
        assert_eq!(
            worker.rehomed_timer_ops_for_test(),
            0,
            "the table keeps the ops of an event that ended"
        );
    });
}

/// A request that has done its work does not take the waiting timers only to
/// drop them again: they wait for an event that is still running.
#[test]
fn a_request_that_is_done_does_not_take_the_waiting_timers() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "short-request");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-many", 9_500);
        hang_up(&mut worker, &mut a);
        drop(a);
        assert_eq!(waiting_timers(&mut worker), 16);
        drop(fetch(&mut worker, "/fired"));
        assert_eq!(
            waiting_timers(&mut worker),
            16,
            "a short request armed and dropped the waiting timers"
        );
        let (_b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 9_501);
        assert_eq!(ops.len(), 16, "a running event takes them");
    });
}

/// `clearTimeout` ends a timer wherever it is: waiting for an event, armed for
/// one, and from the event that runs it or another.
#[test]
fn a_timer_cleared_while_it_waits_never_runs() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "clear-waiting");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-id", 9_600);
        hang_up(&mut worker, &mut a);
        drop(a);
        assert_eq!(waiting_timers(&mut worker), 1);
        // Another event clears it while it waits.
        drop(fetch(&mut worker, "/clear"));
        assert_eq!(waiting_timers(&mut worker), 0, "the cleared timer waits");
        let (mut b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 9_601);
        assert!(ops.is_empty(), "a cleared timer was armed again");
        drop(settle_all(&mut worker, &mut b, ops, &runtime));
        drop(b);
        assert_eq!(fetch(&mut worker, "/fired")["fired"], 0);
    });
}

#[test]
fn a_timer_cleared_by_its_own_event_never_waits_or_runs() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "clear-own");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-clear", 9_650);
        hang_up(&mut worker, &mut a);
        drop(a);
        assert_eq!(waiting_timers(&mut worker), 0);
        let (_b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 9_651);
        assert!(ops.is_empty());
        assert_eq!(fetch(&mut worker, "/fired")["fired"], 0);
    });
}

#[test]
fn a_timer_armed_again_and_cleared_by_another_event_never_runs() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "clear-rearmed-other");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-id", 9_700);
        hang_up(&mut worker, &mut a);
        drop(a);
        let (mut b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 9_701);
        assert_eq!(ops.len(), 1, "the timer is armed again for B");
        // Another event clears it while B runs it.
        drop(fetch(&mut worker, "/clear"));
        drop(settle_all(&mut worker, &mut b, ops, &runtime));
        drop(b);
        assert_eq!(
            fetch(&mut worker, "/fired")["fired"],
            0,
            "a cleared timer ran"
        );
    });
}

#[test]
fn a_timer_armed_again_and_cleared_by_the_event_that_runs_it_never_runs() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "clear-rearmed-own");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-id", 9_800);
        hang_up(&mut worker, &mut a);
        drop(a);
        let (mut b, _reply_b, mut ops) = begin_ops(&mut worker, "http://test/clear-later", 9_801);
        assert_eq!(
            ops.len(),
            2,
            "B's own timer, and the one armed again for it"
        );
        // B's own 5 ms timer ends first, and B clears the one armed for it.
        let own = ops.remove(0);
        let mut next = finish_op(&mut worker, &mut b, own);
        ops.append(&mut next);
        drop(settle_all(&mut worker, &mut b, ops, &runtime));
        drop(b);
        assert_eq!(
            fetch(&mut worker, "/fired")["fired"],
            0,
            "a cleared timer ran"
        );
    });
}

/// A timer's time left is rounded up: it never fires before its deadline.
#[test]
fn the_time_a_timer_has_left_is_rounded_up() {
    assert_eq!(timer_delay_ms(2.2), 3);
    assert_eq!(timer_delay_ms(0.4), 1);
    assert_eq!(timer_delay_ms(7.0), 7);
    assert_eq!(timer_delay_ms(-3.0), 0);
    assert_eq!(timer_delay_ms(f64::NAN), 0);
}

/// A round of an interval that a live event armed again must not keep that
/// event open, nor may any round after it.
#[test]
fn a_rehomed_interval_does_not_hold_the_event_that_runs_it() {
    on_engine_thread(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("op runtime");
        let mut worker = load(MANY_TIMERS, "rehomed-interval");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/interval", 8_600);
        hang_up(&mut worker, &mut a);
        drop(a);
        let (mut b, _reply_b, ops) = begin_ops(&mut worker, "http://test/hold", 8_601);
        assert_eq!(ops.len(), 1, "the interval is armed again for B");
        assert!(!b.has_refed_ops(), "the first round holds B open");
        let next = settle_all(&mut worker, &mut b, ops, &runtime);
        assert_eq!(next.len(), 1, "the next round is armed");
        assert!(!b.has_refed_ops(), "a later round holds B open");
    });
}

const OBJECT_TIMERS: &str = r#"
export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    // A timeout signal whose listener counts, left behind by an event that
    // answers at once.
    if (path === "/signal") {
      AbortSignal.timeout(100).addEventListener("abort", () => {
        globalThis.aborted = (globalThis.aborted ?? 0) + 1;
      });
      return Response.json({ armed: true });
    }
    // One that nothing waits on, and that is due in an hour.
    if (path === "/hour") {
      AbortSignal.timeout(3600000);
      return Response.json({ armed: true });
    }
    // A handler that waits for a timeout signal and nothing else.
    if (path === "/wait-signal") {
      await new Promise((resolve) => {
        AbortSignal.timeout(3600000).addEventListener("abort", resolve);
      });
    }
    if (path === "/state") return Response.json({ aborted: globalThis.aborted ?? 0 });
    return Response.json({});
  },
};
"#;

/// A timeout signal that an object's event left behind runs at its deadline,
/// when the object wakes for it, though no event of the object took it. One
/// that is not due stays.
#[test]
fn an_object_runs_the_timeout_signals_that_came_due_while_it_had_no_event() {
    on_engine_thread(|| {
        let mut worker = load(OBJECT_TIMERS, "object-wake");
        drop(fetch(&mut worker, "/signal"));
        drop(fetch(&mut worker, "/hour"));
        assert_eq!(fetch(&mut worker, "/state")["aborted"], 0);
        assert_eq!(waiting_timers(&mut worker), 0, "nothing reported them yet");
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/state")["aborted"], 1);
        assert_eq!(waiting_timers(&mut worker), 1, "the hour-long one waits");
        // Nothing is due now, so a second wake runs nothing.
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/state")["aborted"], 1);
    });
}

/// The same, for a stateless Worker: its timeout ends with its request.
#[test]
fn a_stateless_workers_timeout_signal_ends_with_its_request() {
    on_thread_of(None, || {
        let mut worker = load(OBJECT_TIMERS, "stateless-signal");
        drop(fetch(&mut worker, "/signal"));
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test("");
        assert_eq!(fetch(&mut worker, "/state")["aborted"], 0);
        assert_eq!(waiting_timers(&mut worker), 0);
    });
}

/// A timer of a stateless request that hung up is not given to another one.
#[test]
fn a_stateless_timer_whose_request_hung_up_is_not_kept_for_another() {
    on_thread_of(None, || {
        let mut worker = load(SHARED_TIMER, "stateless-timer");
        let (mut a, _reply_a, _) = begin(&mut worker, "http://test/start", 7201);
        let (mut b, mut reply_b, _) = begin(&mut worker, "http://test/join", 7202);
        hang_up(&mut worker, &mut a);
        drop(a);
        let ops = worker.turn_poll(&mut b);
        assert!(ops.is_empty(), "the timer was armed again for B");
        assert_eq!(waiting_timers(&mut worker), 0);
        assert!(reply_b.try_recv().is_err());
    });
}

/// An event that waits only for a timer sleeps until it is due, as for a
/// referenced timer: it does not enter the isolate to look every few
/// milliseconds, and it still ends at its limit.
#[test]
fn an_event_that_waits_only_for_a_timer_sleeps_until_its_limit() {
    on_engine_thread(|| {
        let mut worker = load(OBJECT_TIMERS, "waits-for-timer");
        let (mut entry, _reply, ops) = begin_ops(&mut worker, "http://test/wait-signal", 7301);
        assert_eq!(ops.len(), 1);
        assert!(!entry.has_refed_ops());
        assert!(entry.only_timers());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let began = Instant::now();
        let woke = runtime.block_on(crate::runtime::first_wake_for_test(
            ops,
            &mut entry,
            std::time::Duration::from_millis(300),
        ));
        assert_eq!(woke, "expired", "it woke for something before its limit");
        assert!(
            began.elapsed() >= std::time::Duration::from_millis(280),
            "it woke after {:?}",
            began.elapsed()
        );
    });
}

/// A callback that clears another timer that is due at the same time stops it,
/// though the object runs both in one pass.
#[test]
fn a_timer_cleared_by_a_callback_of_the_same_pass_does_not_run() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "pair");
        let (mut a, _reply, _) = begin(&mut worker, "http://test/arm-pair", 7401);
        hang_up(&mut worker, &mut a);
        drop(a);
        HELD_OPS.with_borrow_mut(Vec::clear);
        assert_eq!(waiting_timers(&mut worker), 2);
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/fired")["fired"], 1);
    });
}

/// A timer armed again for an event that did not ask for it does not make that
/// event stop looking in on what other events settle: one that waits for a
/// request that opens a gate still hears of it at once, though an orphaned
/// timer due soon rides with it.
#[test]
fn a_timer_armed_for_an_event_does_not_stop_it_hearing_what_another_settles() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "gate");
        let (mut a, _reply_a, _) = begin(&mut worker, "http://test/arm-soon", 7501);
        hang_up(&mut worker, &mut a);
        drop(a);
        let (mut b, mut reply_b, ops) = begin_ops(&mut worker, "http://test/gate-wait", 7502);
        assert_eq!(ops.len(), 1, "the timer is armed again for B");
        assert!(!b.only_timers(), "B would sleep through the gate opening");
        drop(fetch(&mut worker, "/gate-open"));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let began = Instant::now();
        let woke = runtime.block_on(crate::runtime::first_wake_for_test(
            ops,
            &mut b,
            std::time::Duration::from_secs(5),
        ));
        assert_eq!(woke, "poll");
        assert!(began.elapsed() < std::time::Duration::from_millis(500));
        drop(worker.turn_poll(&mut b));
        assert!(reply_b.try_recv().is_ok(), "B did not see the gate open");
    });
}

/// Past the cap a timeout signal's timer goes before a timer the code set
/// itself, so a loop that makes a signal per request cannot push out a real
/// `setTimeout`.
#[test]
fn the_cap_drops_timeout_signals_before_timers_the_code_set() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "cap-order");
        worker.call_internal_for_test("__setOrphanCaps", &[4.0, 1_000_000.0]);
        let (mut a, _reply, _) = begin(&mut worker, "http://test/mix-far", 7601);
        hang_up(&mut worker, &mut a);
        drop(a);
        HELD_OPS.with_borrow_mut(Vec::clear);
        // The signals' timers join the waiting ones when the object takes back
        // the ops it lost, and the cap holds then.
        worker.timer_wake_for_test(CELL);
        assert_eq!(waiting_timers(&mut worker), 4);
        assert_eq!(
            worker.call_internal_for_test("__waitingAbortCount", &[]) as usize,
            1,
            "a timer the code set was dropped before a signal's"
        );
    });
}

/// A timer that is due runs before the cap makes room, whatever it is: the
/// timers that follow it do not push it out.
#[test]
fn a_due_timer_is_not_the_one_the_cap_drops() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "cap-due");
        worker.call_internal_for_test("__setOrphanCaps", &[1.0, 1_000_000.0]);
        let (mut a, _reply, _) = begin(&mut worker, "http://test/due-then-many", 7701);
        hang_up(&mut worker, &mut a);
        drop(a);
        HELD_OPS.with_borrow_mut(Vec::clear);
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/fired")["aborted"], 1);
    });
}

/// What events that end in their first turn leave is counted and capped as it
/// is left: after thousands of them, the object has kept no more than its cap,
/// and not a record for each.
#[test]
fn timers_left_by_events_that_end_at_once_are_capped_as_they_are_left() {
    on_engine_thread(|| {
        let mut worker = load(OBJECT_TIMERS, "left-at-once");
        for _ in 0..2_500 {
            drop(fetch(&mut worker, "/hour"));
            // The driver drops the ops of the event that ended.
            HELD_OPS.with_borrow_mut(Vec::clear);
        }
        let kept = worker.call_internal_for_test("__armedAgainCount", &[]) as usize;
        assert!(kept <= 1_024 + 256, "{kept} timers are kept for the object");
    });
}

/// A timer record is not handed to code that can replace the methods of the
/// array prototype: neither a sort nor an iteration of the harness reaches it.
#[test]
fn the_timers_are_not_handed_to_code_that_replaces_the_array_methods() {
    on_engine_thread(|| {
        let mut worker = load(MANY_TIMERS, "patched-arrays");
        drop(fetch(&mut worker, "/patch-arrays"));
        HELD_OPS.with_borrow_mut(Vec::clear);
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/fired")["aborted"], 4);
        assert_eq!(fetch(&mut worker, "/leaked")["leaked"], false);
    });
}

/// Enforcing the cap costs a few visits for each timer, whichever cell the
/// timers belong to: a cell that arms many is swept though another made the
/// arm that came due, and a cell at its cap is not copied for each addition.
#[test]
fn enforcing_the_cap_costs_a_few_visits_for_each_timer_that_was_left() {
    on_engine_thread(|| {
        let mut worker = load(OBJECT_TIMERS, "cap-cost");
        let mut left = 0u32;
        for _round in 0..40 {
            for (origin, arms) in [("Cell:a", 255), ("Cell:z", 1)] {
                TEST_TIMER_ORIGIN.with_borrow_mut(|slot| *slot = Some(origin.to_string()));
                for _ in 0..arms {
                    drop(fetch(&mut worker, "/hour"));
                    HELD_OPS.with_borrow_mut(Vec::clear);
                    left += 1;
                }
            }
        }
        let kept = worker.call_internal_for_test("__armedAgainCount", &[]) as u32;
        assert!(
            kept <= 2 * (1_024 + 256),
            "{kept} of {left} timers are kept"
        );
        let visits = worker.call_internal_for_test("__capWork", &[]) as u32;
        assert!(visits <= 20 * left, "{visits} visits for {left} timers");
    });
}

/// Objects that are reset next to a waiting timer leave it where it is.
#[test]
fn resetting_other_objects_leaves_a_waiting_timer_alone() {
    on_engine_thread(|| {
        let mut worker = load(OBJECT_TIMERS, "reset-others");
        drop(fetch(&mut worker, "/signal"));
        HELD_OPS.with_borrow_mut(Vec::clear);
        worker.call_internal_for_test("__dropTimersOfOthersForTest", &[5_000.0]);
        std::thread::sleep(std::time::Duration::from_millis(150));
        worker.timer_wake_for_test(CELL);
        assert_eq!(fetch(&mut worker, "/state")["aborted"], 1);
    });
}
