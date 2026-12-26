//! A stream belongs to the isolate that made it, and the id of a stream, a
//! signal or a process names nothing a caller did not make or was not sent.

use super::*;
use crate::js::{Compat, CurrentGuard, IoContext, Worker, WorkerConfig, WorkerConfigOptions};

fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(test).join().expect("engine thread");
}

/// Run the operations the last snippet started, which the host would run.
fn settle() {
    let rt = crate::asyncrt::install_test_host_runtime();
    for (_, future, ..) in crate::asyncrt::drain_spawns() {
        let _ = rt.block_on(async {
            tokio::time::timeout(std::time::Duration::from_millis(500), future).await
        });
    }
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
fn a_body_claimed_by_a_request_is_not_another_requests() {
    on_engine_thread(|| {
        let mut worker = load("streams-requests");
        let id = make_stream(&mut worker);
        let owner = worker.with_scope_for_test(isolate_owner);
        let (first, second) = (IoContext::new().owner_id(), IoContext::new().owner_id());
        let service = http_stream_service();
        assert!(
            service.owned_by(id, owner, Some(second)),
            "unclaimed: any request"
        );
        service.bind_request(id, first);
        assert!(service.owned_by(id, owner, Some(first)));
        assert!(
            !service.owned_by(id, owner, Some(second)),
            "another request's body"
        );
        assert!(
            service.owned_by(id, owner, None),
            "code that does not know its request is held to its isolate"
        );
        assert!(
            !service.owned_by(id, owner + 1, Some(first)),
            "another isolate's body"
        );
        assert_eq!(service.request_of(id), Some(first));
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

/// A request takes a stream as its body only when the isolate it runs in owns
/// it, and the stream it opens for an upload belongs to that isolate alone.
#[test]
fn a_request_adopts_only_a_stream_its_isolate_owns() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("adopt-mine"), load("adopt-other"));
        let id = make_stream(&mut mine);
        let context = IoContext::new();
        let _guard = CurrentGuard::enter(context.clone());
        other.eval_internal_for_test(&format!("__celld.__request_stream_own({id}); return '';"));
        assert!(
            !context.owns_body_stream(id),
            "a request adopted a stream of another isolate"
        );
        mine.eval_internal_for_test(&format!("__celld.__request_stream_own({id}); return '';"));
        assert!(context.owns_body_stream(id), "the owner could not adopt it");
        assert_eq!(
            http_stream_service().request_of(id),
            Some(context.owner_id())
        );
    });
}

#[test]
fn an_upload_stream_is_written_and_ended_by_its_isolate_alone() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("upload-mine"), load("upload-other"));
        let context = IoContext::new();
        let _guard = CurrentGuard::enter(context.clone());
        let id: u64 = mine
            .eval_internal_for_test("return String(__celld.__request_stream_create());")
            .parse()
            .expect("a stream id");
        assert!(
            context.owns_body_stream(id),
            "the request does not hold its upload"
        );
        assert!(registered(id));
        // Another isolate's write and close answer as for a stream that is gone,
        // and leave it as it was.
        other.eval_internal_for_test(&format!(
            "__celld.__request_stream_write({id}, new Uint8Array([1])); \
             __celld.__response_stream_close({id}, ''); \
             __celld.__http_stream_cancel({id}); return '';"
        ));
        settle();
        assert!(
            registered(id),
            "another isolate wrote to or ended the upload"
        );
        mine.eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
        assert!(!registered(id), "the owner could not end its upload");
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

/// What an isolate got from `op` on the stream `id`, once the promise settled.
fn outcome_of(worker: &mut Worker, op: &str, id: u64) -> String {
    worker.eval_internal_for_test(&format!(
        r#"globalThis.__outcome = "pending";
        try {{
          __celld.{op}({id}, new Uint8Array([1])).then(
            () => {{ globalThis.__outcome = "answered"; }},
            (error) => {{ globalThis.__outcome = "refused: " + error.message; }});
        }} catch (error) {{ globalThis.__outcome = "threw: " + error.message; }}
        return "";"#
    ));
    worker.eval_internal_for_test("return globalThis.__outcome;")
}

#[test]
fn a_read_of_another_isolates_stream_is_refused_at_once() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("reads-mine"), load("reads-other"));
        let id = make_stream(&mut mine);
        let out = outcome_of(&mut other, "__http_stream_read", id);
        assert!(out.starts_with("refused: HTTP stream"), "{out}");
        assert_eq!(outcome_of(&mut mine, "__http_stream_read", id), "pending");
        mine.eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
    });
}

#[test]
fn a_write_to_another_isolates_stream_delivers_nothing() {
    on_engine_thread(|| {
        let rt = crate::asyncrt::install_test_host_runtime();
        let (mut mine, mut other) = (load("writes-mine"), load("writes-other"));
        let read = |id: u64, wait_ms: u64| {
            rt.block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_millis(wait_ms),
                    http_stream_read(http_stream_service(), id),
                )
                .await
            })
        };
        let write = "__celld.__response_stream_write(ID, new Uint8Array([7, 7])).catch(() => {}); return '';";
        let foreign = make_stream(&mut mine);
        other.eval_internal_for_test(&write.replace("ID", &foreign.to_string()));
        settle();
        assert!(
            read(foreign, 500).is_err(),
            "another isolate's write reached the stream"
        );
        // The owner's write does, which is what makes the check above mean something.
        let own = make_stream(&mut mine);
        mine.eval_internal_for_test(&write.replace("ID", &own.to_string()));
        settle();
        let delivered = read(own, 3000)
            .expect("the owner's write arrives")
            .expect("read");
        assert_eq!(delivered, Some(vec![7, 7]));
    });
}

#[test]
fn another_isolate_cannot_close_or_watch_a_response_stream() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("closes-mine"), load("closes-other"));
        let id = make_stream(&mut mine);
        assert_eq!(http_stream_service().writer_handles(id), Some(1));
        other.eval_internal_for_test(&format!(
            "__celld.__response_stream_closed({id}).catch(() => {{}}); \
             __celld.__response_stream_close({id}, '').catch(() => {{}}); return '';"
        ));
        // Watching the stream takes a handle on its writer until the answer
        // comes, so another isolate's watch would show here before it is run.
        assert_eq!(
            http_stream_service().writer_handles(id),
            Some(1),
            "another isolate is watching the stream"
        );
        settle();
        assert!(registered(id), "another isolate closed the stream");
        // The owner can watch it.
        mine.eval_internal_for_test(&format!(
            "__celld.__response_stream_closed({id}).catch(() => {{}}); return '';"
        ));
        assert_eq!(http_stream_service().writer_handles(id), Some(2));
        mine.eval_internal_for_test(&format!("__celld.__http_stream_cancel({id}); return '';"));
    });
}

/// What the host takes as the body of an answer: only a stream of the isolate
/// that answers.
fn hand_back(worker: &mut Worker, id: u64) -> Result<bool, String> {
    worker.with_scope_for_test(|scope| {
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tc = &mut tc.init();
        let value = run_internal_snippet(
            tc,
            &format!(
                r#"const request = __celld.__makeIncomingRequest(
                  "http://x/", "POST", undefined, "[]", {id});
                return new Response(request.body);"#
            ),
        )
        .expect("a response");
        read_response(tc, value)
            .map(|response| response.stream.is_some())
            .map_err(|error| error.to_string())
    })
}

#[test]
fn an_answer_takes_only_a_stream_of_the_isolate_that_gives_it() {
    on_engine_thread(|| {
        let (mut mine, mut other) = (load("answers-mine"), load("answers-other"));
        let id = make_stream(&mut mine);
        let refused = hand_back(&mut other, id).expect_err("another isolate's stream");
        assert!(refused.contains("no longer available"), "{refused}");
        assert!(registered(id), "the stream was taken");
        assert_eq!(hand_back(&mut mine, id), Ok(true));
    });
}

#[test]
fn a_process_answers_only_the_isolate_that_started_it() {
    on_engine_thread(|| {
        let mut worker = load("process-owner");
        let id = 999_000_111_u64;
        crate::container::bind_process(id, u64::MAX);
        worker.eval_internal_for_test(&format!("__celld.__container_exec_drop({id}); return '';"));
        assert!(
            crate::container::process_owned_by(id, u64::MAX),
            "another isolate dropped the process"
        );
        crate::container::drop_process(id);
        assert!(
            !crate::container::process_owned_by(id, u64::MAX),
            "the owner of a process that ended stays behind"
        );
    });
}

#[test]
fn an_isolate_that_goes_takes_its_signals_with_it() {
    on_engine_thread(|| {
        let mut worker = load("signals-gone");
        let id = worker.eval_internal_for_test("return __celld.__rpc_signal_new();");
        let signal = parse_request_id(&id).expect("a signal id");
        assert!(rpc_signal_owners().lock().unwrap().contains_key(&signal));
        drop(worker);
        assert!(!rpc_signal_owners().lock().unwrap().contains_key(&signal));
        assert!(rpc_signals().lock().unwrap().get(&signal).is_none());
    });
}

/// A request that starts with a streamed body: the body is the isolate's, and
/// the request's.
#[test]
fn a_body_that_comes_with_a_request_is_bound_to_its_isolate_and_its_request() {
    on_engine_thread(|| {
        let mut worker = load("body-binding");
        let id = register_body_stream(Box::pin(futures_util::stream::pending()))
            .expect("a registered body");
        let owner = worker.with_scope_for_test(isolate_owner);
        assert!(
            !http_stream_service().owned_by(id, owner, None),
            "owned before it arrived"
        );
        let (reply, _receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: std::time::Instant::now(),
            entrypoint: None,
            invocation_limits: None,
            url: "http://test/".to_string(),
            method: "POST".to_string(),
            body: RequestBody::Stream(id),
            headers: Vec::new(),
            request_id: None,
            tail_report: None,
            reply,
        };
        let (entry, started) = worker.turn_begin(job, None);
        drop(started);
        assert!(
            http_stream_service().owned_by(id, owner, None),
            "not the isolate's"
        );
        assert!(
            http_stream_service().request_of(id).is_some(),
            "not the request's"
        );
        assert!(!http_stream_service().owned_by(id, owner + 1, None));
        drop(entry);
    });
}
