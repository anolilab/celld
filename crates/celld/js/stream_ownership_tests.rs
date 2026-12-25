//! A stream belongs to the isolate that made it, and the id of a stream, a
//! signal or a process names nothing a caller did not make or was not sent.

use super::*;
use crate::js::{Compat, CurrentGuard, IoContext, Worker, WorkerConfig, WorkerConfigOptions};

fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(test).join().expect("engine thread");
}

fn load(script: &str) -> Worker {
    let config = WorkerConfig::new(WorkerConfigOptions {
        src: "export default { fetch() { return new Response('ok'); } };".to_string(),
        script_name: script.to_string(),
        compat: Compat::default(),
        ..Default::default()
    });
    Worker::load_config(Arc::new(config)).expect("load worker")
}

/// The id of a response stream the isolate of `worker` made.
fn make_stream(worker: &mut Worker) -> u64 {
    worker
        .eval_internal_for_test("return String(__celld.__response_stream_create());")
        .parse()
        .expect("a stream id")
}

fn registered(id: u64) -> bool {
    http_stream_service()
        .state
        .lock()
        .unwrap()
        .sources
        .contains_key(&id)
}

const TRY: &str = r#"
    const out = [];
    const attempt = (name, run) => {
      try { run(); out.push(name + ": reached"); }
      catch (error) { out.push(name + ": " + String(error.message ?? error)); }
    };
"#;

#[test]
fn another_isolate_cannot_use_or_end_a_stream() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("streams-mine"), load("streams-other"));
        let id = make_stream(&mut mine);
        let out = other.eval_internal_for_test(&format!(
            r#"{TRY}
            attempt("tee", () => __celld.__http_stream_tee({id}));
            attempt("cancel", () => __celld.__http_stream_cancel({id}));
            return out.join("\n");"#
        ));
        assert!(
            out.contains("tee: response stream is no longer available"),
            "{out}"
        );
        assert!(registered(id), "another isolate ended the stream: {out}");
        // The isolate that made it still can.
        mine.eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
        assert!(!registered(id), "the owner could not end its stream");
    });
}

#[test]
fn another_isolate_gets_nothing_from_a_stream_it_does_not_own() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("streams-read-mine"), load("streams-read-other"));
        let id = make_stream(&mut mine);
        let out = other.eval_internal_for_test(&format!(
            r#"let reads = [];
            for (const op of ["__http_stream_read", "__response_stream_close"]) {{
              try {{
                const promise = __celld[op]({id}, "");
                promise.then(() => reads.push(op + ": answered"),
                             (error) => reads.push(op + ": " + error.message));
              }} catch (error) {{ reads.push(op + ": threw " + error.message); }}
            }}
            return "started";"#
        ));
        assert_eq!(out, "started");
        assert!(registered(id), "another isolate ended the stream");
        let ok = mine.eval_internal_for_test(&format!(
            "return typeof __celld.__http_stream_read({id}) === 'object' ? 'promise' : 'no';"
        ));
        assert_eq!(ok, "promise");
        mine.eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
    });
}

#[test]
fn a_body_claimed_by_a_request_is_not_another_requests() {
    on_engine_thread(|| {
        let mut worker = load("streams-requests");
        let id = make_stream(&mut worker);
        let (first, second) = (IoContext::new(), IoContext::new());
        http_stream_service().bind_request(id, first.owner_id());
        let probe = format!(
            r#"{TRY}
            attempt("tee", () => __celld.__http_stream_tee({id}));
            return out.join("\n");"#
        );
        let out = {
            let _request = CurrentGuard::enter(second);
            worker.eval_internal_for_test(&probe)
        };
        assert!(
            out.contains("tee: response stream is no longer available"),
            "{out}"
        );
        assert!(registered(id));
        let _request = CurrentGuard::enter(first);
        let out = worker.eval_internal_for_test(&probe);
        assert!(!out.contains("no longer available"), "{out}");
    });
}

/// A copy of a source that no request owned (a fetch response, a body kept in a
/// global) stays usable by the later requests of the isolate that made it.
#[test]
fn a_stream_no_request_claimed_stays_usable_by_later_requests_of_its_isolate() {
    on_engine_thread(|| {
        let mut worker = load("streams-later");
        let id = make_stream(&mut worker);
        {
            let _later = CurrentGuard::enter(IoContext::new());
            worker
                .eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
        }
        assert!(!registered(id), "a later request could not use the stream");
    });
}

#[test]
fn a_body_stream_keeps_its_id_where_a_script_cannot_write_it() {
    on_engine_thread(|| {
        let mut worker = load("streams-private");
        let out = worker.eval_internal_for_test(
            r#"
            const request = __celld.__makeIncomingRequest(
              "http://x/", "POST", undefined, "[]", 424242);
            const body = request.body;
            const named = "__celldStreamId" in body ? "named" : "unnamed";
            const before = String(__celld.__hostStreamId(body));
            body.__celldStreamId = 7;
            Object.defineProperty(body, "__celldStreamId", { value: 8 });
            return [
              named,
              before,
              String(__celld.__hostStreamId(body)),
              String(__celld.__hostStreamId({ __celldStreamId: 9 })),
            ].join("|");
            "#,
        );
        // The stream names no id a script could write, and an id a script writes is
        // not the one the host reads.
        assert_eq!(out, "unnamed|424242|424242|undefined", "{out}");
    });
}

#[test]
fn stream_ids_are_random_unique_and_exact_as_numbers() {
    let ids: Vec<u64> = (0..2048)
        .map(|_| crate::http_streams::mint_stream_id())
        .collect();
    let distinct: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), ids.len(), "ids collided");
    assert!(ids.iter().all(|id| *id != 0 && *id < 1 << 53));
    assert!(
        ids.windows(2)
            .all(|pair| pair[1] != pair[0].wrapping_add(1)),
        "ids count up"
    );
}

#[test]
fn a_signal_is_aborted_only_by_the_isolate_that_made_it() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("signals-mine"), load("signals-other"));
        let id = mine.eval_internal_for_test("return __celld.__rpc_signal_new();");
        assert_eq!(id.len(), 32, "{id}");
        let parsed = parse_request_id(&id).expect("a signal id");
        assert!(
            parsed > u128::from(u64::MAX),
            "an id that fits 64 bits is not 128 random bits"
        );
        let abort = format!(
            "__celld.__rpc_signal_abort('{id}', new Uint8Array([1])); \
             __celld.__rpc_signal_release('{id}'); return '';"
        );
        other.eval_internal_for_test(&abort);
        assert!(
            matches!(
                rpc_signals().lock().unwrap().get(&parsed),
                Some(RpcSignalState::Live(_))
            ),
            "another isolate aborted or released the signal"
        );
        mine.eval_internal_for_test(&abort);
        assert!(rpc_signals().lock().unwrap().get(&parsed).is_none());
    });
}

#[test]
fn two_signals_do_not_name_each_other() {
    on_engine_thread(|| {
        let mut worker = load("signals-random");
        let ids: Vec<u128> = (0..64)
            .map(|_| {
                let id = worker.eval_internal_for_test("return __celld.__rpc_signal_new();");
                parse_request_id(&id).expect("a signal id")
            })
            .collect();
        let distinct: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(distinct.len(), ids.len());
        assert!(ids
            .windows(2)
            .all(|pair| pair[1] != pair[0].wrapping_add(1)));
    });
}
