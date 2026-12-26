//! What V8 does with the queue of promise jobs when a termination lands: the
//! host resets an isolate in one case and not in the other, so a V8 that
//! changes either fails here.

use std::time::Duration;

/// Run `source`, terminate it after a moment, and read what the jobs that were
/// queued had logged once the termination is cancelled and the queue is run.
fn log_after_termination(source: &str) -> String {
    crate::js::Engine::init();
    let mut isolate = v8::Isolate::new(v8::CreateParams::default());
    let handle = isolate.thread_safe_handle();
    v8::scope!(let hs, &mut isolate);
    let context = v8::Context::new(hs, Default::default());
    let scope = &mut v8::ContextScope::new(hs, context);
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        handle.terminate_execution();
    });
    let code = v8::String::new(tc, source).unwrap();
    let script = v8::Script::compile(tc, code, None).unwrap();
    let _ = script.run(tc);
    stopper.join().unwrap();
    assert!(tc.is_execution_terminating());
    tc.cancel_terminate_execution();
    tc.perform_microtask_checkpoint();
    let read = v8::String::new(tc, "globalThis.log.join(',')").unwrap();
    let read = v8::Script::compile(tc, read, None).unwrap();
    read.run(tc).unwrap().to_rust_string_lossy(tc)
}

#[test]
fn a_termination_in_synchronous_code_leaves_the_queue_of_promise_jobs() {
    let log = log_after_termination(
        r#"globalThis.log = [];
        let resolve; const promise = new Promise((r) => (resolve = r));
        promise.then(() => log.push("continuation"));
        Promise.resolve().then(() => log.push("before"));
        resolve();
        Promise.resolve().then(() => log.push("after"));
        for (;;);"#,
    );
    assert_eq!(log, "before,continuation,after");
}

#[test]
fn a_termination_in_a_promise_job_drops_the_queue_of_promise_jobs() {
    let log = log_after_termination(
        r#"globalThis.log = [];
        let resolve; const promise = new Promise((r) => (resolve = r));
        promise.then(() => log.push("continuation"));
        Promise.resolve().then(() => log.push("ran first"));
        (async () => {
          await 0;
          Promise.resolve().then(() => log.push("queued by the loop"));
          resolve();
          for (;;);
        })();
        Promise.resolve().then(() => log.push("queued after the loop began"));"#,
    );
    // Only the job that ran before the stopped one is left of the log: the
    // continuation of the promise, and every job queued behind it, are gone.
    assert_eq!(log, "ran first");
}
