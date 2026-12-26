//! What a script may address, decided by the host.
//!
//! A cell's scope, a namespace key and a Durable Object id are all strings the
//! script can write down: the id key is a hash of the namespace key, so any
//! script can compute a valid id for any namespace. Nothing the script holds
//! therefore proves it may reach a cell. Two host-side rules replace that
//! proof:
//!
//! - an op that acts on "the cell" takes that cell from the running event, and
//!   refuses a scope argument that names another cell ([`own_cell_arg`]);
//! - an op that routes to another cell refuses a target the script never
//!   declared ([`Declared::allows`]);
//! - an op that names a service or an R2 bucket refuses one the script never
//!   declared ([`Declared::allows_service`], [`Declared::allows_bucket`]). The
//!   binding the harness mints carries that name, but a script can write the
//!   name itself, so the host checks it again.
use super::*;
use std::collections::HashSet;

/// The cells a script declared: its Durable Object classes and the exact
/// cells behind its D1, KV and Queue bindings.
#[derive(Default)]
pub(super) struct Declared {
    script: String,
    classes: HashSet<String>,
    /// Scopes of the shared reserved classes a binding names. Their namespace
    /// key is the same for the whole fleet, so a class check would admit every
    /// database, namespace and queue in it.
    shared: HashSet<String>,
    /// What its `[[services]]` bindings target: the script and the entrypoint.
    services: Vec<(String, Option<String>)>,
    /// The routes a Worker Loader delegated to this isolate through its `env`:
    /// the script, the entrypoint and the props, each exactly as delegated.
    loader_routes: Vec<(String, Option<String>, Vec<u8>)>,
    /// The bucket identities its `r2_buckets` bindings resolve to.
    r2_buckets: HashSet<String>,
    /// The `send_email` bindings: their restrictions are the deployment's, so
    /// the op reads them here and never from the call.
    send_email: Vec<crate::email::SendEmailBinding>,
    /// The messages this isolate has in flight, counted for [`crate::smtp::InFlight`].
    send_in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Declared {
    pub(super) fn of(config: &WorkerConfig) -> Self {
        let mut shared = HashSet::new();
        for (_, identity) in &config.d1_bindings {
            shared.insert(crate::engine_api::d1_cell_scope(identity));
        }
        for (_, namespace) in &config.kv_bindings {
            for shard in 0..celld_logic::kv::SHARDS {
                shared.insert(crate::engine_api::kv_cell_scope(namespace, shard));
            }
        }
        for binding in &config.queue_bindings {
            shared.insert(crate::engine_api::queue_cell_scope(&binding.queue));
        }
        for binding in &config.ratelimit_bindings {
            shared.insert(crate::engine_api::ratelimit_cell_scope(&binding.namespace));
        }
        Self {
            script: config.script_name.clone(),
            classes: config.do_classes.iter().cloned().collect(),
            services: config
                .services
                .iter()
                .map(|(_, target, entrypoint)| (target.clone(), entrypoint.clone()))
                .collect(),
            loader_routes: config
                .loader_env
                .iter()
                .flat_map(|env| {
                    env.routes.iter().map(|route| {
                        (
                            route.script.clone(),
                            route.entrypoint.clone(),
                            route.props.clone(),
                        )
                    })
                })
                .collect(),
            r2_buckets: config
                .r2_bindings
                .iter()
                .map(|(_, bucket)| bucket.clone())
                .collect(),
            shared,
            send_email: config.send_email_bindings.clone(),
            send_in_flight: Default::default(),
        }
    }

    /// A slot for one more message of this isolate, if it has one free.
    pub(super) fn take_send_slot(&self) -> Option<crate::smtp::InFlight> {
        crate::smtp::InFlight::take(&self.send_in_flight)
    }

    /// The name of the script this isolate runs.
    pub(super) fn script(&self) -> &str {
        &self.script
    }

    /// The `send_email` binding named `name`, if the script declared one.
    pub(super) fn send_email(&self, name: &str) -> Option<crate::email::SendEmailBinding> {
        self.send_email
            .iter()
            .find(|binding| binding.environment == name)
            .cloned()
    }

    /// Whether the script may call `entrypoint` of the script `target`, with
    /// `props`, as a service. Its own script takes any entrypoint and props
    /// (the `ctx.exports` loopback). Another script takes only what a binding
    /// names: a `[[services]]` binding's entrypoint with no props, or a route a
    /// Worker Loader delegated, exactly. An omitted entrypoint is the default
    /// one.
    pub(super) fn allows_service(
        &self,
        target: &str,
        entrypoint: Option<&str>,
        props: &[u8],
    ) -> bool {
        let same = |declared: &Option<String>| {
            declared.as_deref().unwrap_or("default") == entrypoint.unwrap_or("default")
        };
        target == self.script
            || (props.is_empty()
                && self
                    .services
                    .iter()
                    .any(|(script, declared)| script == target && same(declared)))
            || self
                .loader_routes
                .iter()
                .any(|(script, declared, declared_props)| {
                    script == target && same(declared) && declared_props == props
                })
    }

    /// Whether the script may use the R2 bucket `bucket`: an identity one of
    /// its `r2_buckets` bindings resolves to.
    pub(super) fn allows_bucket(&self, bucket: &str) -> bool {
        self.r2_buckets.contains(bucket)
    }

    /// Whether the script may route to `target`: a cell of a class it
    /// declared whose id the class's own namespace derived, or one of the
    /// exact cells its bindings name.
    pub(super) fn allows(&self, target: &str) -> bool {
        let Some((class, instance)) = target.split_once(':') else {
            return false;
        };
        if crate::deploy::is_shared_reserved_class(class) {
            return self.shared.contains(target);
        }
        if !self.classes.contains(class) {
            return false;
        }
        let Some(id) = decode_durable_object_id(instance) else {
            return false;
        };
        let key = durable_object_id_key(&crate::engine_api::namespace_key(&self.script, class));
        crate::session::check_id(crate::session::current(), &key, &id).is_ok()
    }
}

/// Whether the running event belongs to the runtime's own code: a cell of a
/// shared reserved class (D1, KV, Queue), which runs only the engine's classes
/// in isolates that hold no tenant code. A workflow or cron cell is not one:
/// it runs the application's code, so it is held to what the script declared.
fn runtime_event(context: &IoContext) -> bool {
    context.egress.lock().unwrap().last().is_some_and(|frame| {
        crate::deploy::reserved_class_of(&frame.storage)
            .is_some_and(crate::deploy::is_shared_reserved_class)
    })
}

/// Refuse a scope that the script did not declare. Throws and returns `false`.
pub(super) fn may_address(scope: &mut v8::PinScope, target: &str) -> bool {
    let context = event_context(scope);
    if runtime_event(&context) || actor_runtime_state(scope).declared.allows(target) {
        return true;
    }
    loader_throw(
        scope,
        "this script did not declare the Durable Object it addressed",
    );
    false
}

/// Refuse a Worker's call of a method that only another cell of the runtime
/// makes: a queue's dead-letter hand-off carries message ids and the queue a
/// redrive returns to, which the target takes from the source queue as they
/// are. Throws and returns `false`.
pub(super) fn may_call_method(scope: &mut v8::PinScope, target: &str, method: &str) -> bool {
    let internal = method == "__queueDlqAcceptBatch"
        && target
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::deploy::QUEUE_CLASS);
    if !internal || runtime_event(&event_context(scope)) {
        return true;
    }
    loader_throw(scope, "this method is a queue's own");
    false
}

/// Refuse a service the script did not declare. Throws and returns `false`.
pub(super) fn may_call_service(
    scope: &mut v8::PinScope,
    target: &str,
    entrypoint: Option<&str>,
    props: &[u8],
) -> bool {
    if actor_runtime_state(scope)
        .declared
        .allows_service(target, entrypoint, props)
    {
        return true;
    }
    loader_throw(
        scope,
        &format!("service {target:?} is not bound in this Worker"),
    );
    false
}

/// Refuse the assets of a script other than the running one. The assets binding
/// is the script's own; the name it carries is one a script can write itself.
/// Throws and returns `false`.
pub(super) fn may_read_assets_of(scope: &mut v8::PinScope, script: &str) -> bool {
    if actor_runtime_state(scope).declared.script() == script {
        return true;
    }
    loader_throw(
        scope,
        "assets: this script's assets binding serves its own assets only",
    );
    false
}

/// The R2 bucket identities the script declared, for an op that checks them
/// later, once it has resolved what the caller named.
pub(super) fn declared_buckets(scope: &mut v8::PinScope) -> HashSet<String> {
    actor_runtime_state(scope).declared.r2_buckets.clone()
}

/// Refuse an R2 bucket the script did not declare. Throws and returns `false`.
pub(super) fn may_use_bucket(scope: &mut v8::PinScope, bucket: &str) -> bool {
    if actor_runtime_state(scope).declared.allows_bucket(bucket) {
        return true;
    }
    loader_throw(
        scope,
        &format!("R2 bucket {bucket:?} is not bound in this Worker"),
    );
    false
}

/// Which argument of an op names the cell it acts on, for the ops that act on
/// the running event's own cell.
pub(super) const fn cell_scope_arg(op: &str) -> Option<usize> {
    match op.as_bytes() {
        b"__facet_fetch" | b"__facet_rpc" | b"__facet_abort" => Some(2),
        b"__storage_get"
        | b"__storage_get_many"
        | b"__storage_put"
        | b"__storage_put_many"
        | b"__storage_put_serialized"
        | b"__storage_queue_put"
        | b"__storage_queue_put_many"
        | b"__storage_queue_put_serialized"
        | b"__storage_delete"
        | b"__storage_delete_many"
        | b"__storage_delete_all"
        | b"__storage_list"
        | b"__storage_sync_list_start"
        | b"__storage_transaction_control"
        | b"__transaction_hold"
        | b"__in_transaction"
        | b"__sql_ingest"
        | b"__sql_cursor_start"
        | b"__storage_flush_pending_puts"
        | b"__storage_cancel_pending_puts"
        | b"__sql_database_size"
        | b"__d1_run"
        | b"__d1_export"
        | b"__alarm_set"
        | b"__alarm_get"
        | b"__alarm_delete"
        | b"__queue_alarm_set_wait"
        | b"__actor_abort"
        | b"__facet_delete"
        | b"__facet_clone"
        | b"__container_running"
        | b"__container_address"
        | b"__container_start"
        | b"__container_monitor"
        | b"__container_destroy"
        | b"__container_signal"
        | b"__container_inactivity"
        | b"__container_exec" => Some(0),
        _ => None,
    }
}

/// Whether the running event may act as `cell`: it is that cell's own event,
/// or it is calling a capability that cell minted.
///
/// The delegation is the event's, not the call's: while the call is in flight,
/// other code in the same event can act as `cell` too. It holds a capability to
/// that cell already and the call runs that cell's code on its behalf, so the
/// window widens what it can do only for the length of the call. Binding it to
/// the call alone needs the JavaScript context id on every storage op.
fn acts_as(context: &IoContext, cell: &str) -> bool {
    let own = context
        .egress
        .lock()
        .unwrap()
        .last()
        .is_some_and(|frame| frame.storage == cell);
    own || context.delegated_cells.lock().unwrap().contains_key(cell)
}

/// `__cell_delegate(cell, on)`: the harness opens and closes the window in
/// which the running event calls a stub that `cell` minted. The harness reads
/// `cell` from its own entry for the stub, which no script can write, and the
/// op is a parameter of internal scripts only.
pub(super) fn op_cell_delegate(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let on = args.get(1).boolean_value(scope);
    if on {
        delegate(scope, cell);
        return;
    }
    let context = event_context(scope);
    let mut delegated = context.delegated_cells.lock().unwrap();
    if let Some(count) = delegated.get_mut(&cell) {
        *count -= 1;
        if *count == 0 {
            delegated.remove(&cell);
        }
    }
}

/// The running event acts for `cell` too, until `__cell_delegate` ends it.
/// Throws and answers `false` for a cell this script does not host.
pub(super) fn delegate(scope: &mut v8::PinScope, cell: String) -> bool {
    let context = event_context(scope);
    // A call may act as a cell this isolate hosts, a facet included, or as one
    // of the runtime for the runtime's own events: the scope the harness names
    // is checked here too.
    if !runtime_event(&context) && !crate::storage::is_open(&cell) {
        loader_throw(
            scope,
            "this operation names a cell this script does not host",
        );
        return false;
    }
    *context
        .delegated_cells
        .lock()
        .unwrap()
        .entry(cell)
        .or_default() += 1;
    true
}

/// Whether the running event is the cell that opened a cursor. A cursor that
/// is not open has no owner and nothing to read, so it passes and the op
/// reports it gone itself.
pub(super) fn own_cursor(scope: &mut v8::PinScope, opened_by: Option<String>) -> bool {
    let Some(opened_by) = opened_by else {
        return true;
    };
    acts_as(&event_context(scope), &opened_by)
}

/// Refuse a scope argument that is not the cell whose event is running.
/// Throws and returns `false`.
pub(super) fn own_cell_arg(
    scope: &mut v8::PinScope,
    args: &v8::FunctionCallbackArguments,
    index: usize,
) -> bool {
    let named = args.get(index as i32).to_rust_string_lossy(scope);
    if acts_as(&event_context(scope), &named) {
        return true;
    }
    loader_throw(
        scope,
        "this operation names a cell other than the running one",
    );
    false
}

/// Ops that take no cell scope, or take an id or a name that another check
/// covers. Every op in the table is either in [`cell_scope_arg`] or here, so
/// adding an op makes this test ask which one it is.
#[cfg(test)]
const NOT_CELL_SCOPED: &[&str] = &[
    "__heap_limit_excessively_exceeded",
    "__heap_over_admission_share",
    "__test_probes",
    "__ws_send",
    "__ws_send_binary",
    "__ws_close",
    "__ws_alloc",
    "__cell_delegate",
    "__ws_prepare_worker_handoff",
    "__ws_prepare_upstream_handoff",
    "__ws_accept",
    "__ws_accept_regular",
    "__ws_list",
    "__ws_attachment_set",
    "__ws_auto_response_set",
    "__ws_auto_response_get",
    "__ws_auto_response_ts",
    "__ws_connect",
    "__ws_bind_target",
    "__ws_next",
    "__ws_upgrade",
    "__hr_create",
    "__hr_write",
    "__hr_end",
    "__hr_cmd",
    "__hr_event",
    "__hr_take",
    "__hr_free",
    "__tcp_connect",
    "__tcp_read",
    "__tcp_write",
    "__tcp_shutdown",
    "__tcp_close",
    "__tcp_starttls",
    "__container_exec_read",
    "__container_exec_write",
    "__container_exec_close",
    "__container_exec_wait",
    "__container_exec_kill",
    "__container_exec_drop",
    "__container_exec_resize",
    "__container_exec_ended",
    "__sql_cursor_next",
    "__sql_cursor_close",
    "__log",
    "__mark_span_error",
    "__storage_sync",
    "__cron_plan",
    "__kv_blob",
    "__process_exit",
    "__storage_sync_list_next",
    "$$urlParse",
    "$$urlPatternParse",
    "$$urlPatternMatchInput",
    "$$atob",
    "$$btoa",
    "$$textDecoderLabel",
    "$$textDecoderNew",
    "$$textDecoderDecode",
    "$$textDecoderDecodeOnce",
    "$$textDecoderFree",
    "__loader_load",
    "__loader_fetch",
    "__loader_rpc",
    "__loader_drop",
    "__do_call",
    "__svc_call",
    "__svc_call_cancellable",
    "__svc_rpc",
    "__queue_dispatch",
    "__queue_policy",
    "__do_call_cancellable",
    "__do_call_cancel",
    "__rpc_signal_new",
    "__rpc_signal_abort",
    "__rpc_signal_release",
    "__rpc_signal_poll",
    "__rpc_signal_wait",
    "__rpc_signal_unsubscribe",
    "__do_id",
    "__rpc_call",
    "__sc_encode",
    "__sc_decode",
    "__structured_clone",
    "__host_type",
    "__clone_host",
    "__op_fetch",
    "__ai_run",
    "__ai_redact",
    "__email_send",
    "__email_reserve",
    "__email_release",
    "__email_forward",
    "__email_reply",
    "__r2_head",
    "__r2_get",
    "__r2_put",
    "__r2_put_begin",
    "__r2_put_chunk",
    "__r2_put_end",
    "__r2_delete",
    "__r2_list",
    "__r2_mp_begin",
    "__r2_mp_resume",
    "__r2_mp_part",
    "__r2_mp_complete",
    "__r2_mp_abort",
    "__asset_fetch",
    "__http_stream_read",
    "__http_stream_cancel",
    "__http_stream_tee",
    "__response_stream_create",
    "__response_stream_write",
    "__response_stream_closed",
    "__response_stream_close",
    "__request_stream_create",
    "__request_stream_write",
    "__request_stream_own",
    "__op_timer",
    "__timer_origin",
    "__timer_now",
    "__timers_orphaned",
    "__timers_forget",
    "__timers_lost",
    "__op_keep_alive",
    "__isolate_condemn",
    "__timer_alloc",
    "__io_context_id",
    "__with_input_gate_context",
    "__gate_acquire",
    "__gate_wait",
    "__gate_release",
    "__transaction_limit",
    "__transaction_reset",
    "__transaction_turn",
    "__transaction_id",
    "__stub_call_enter",
    "__stub_call_leave",
    "__stub_block",
    "__timer_cancel",
    "__crypto_operation",
    "$$randomValues",
    "$$digest",
    "$$hmacSign",
    "$$hmacVerify",
    "$$aesEncrypt",
    "$$aesDecrypt",
    "$$pbkdf2",
    "$$hkdf",
    "$$scrypt",
    "$$timingSafeEqual",
    "__event_begin",
    "__event_end",
    "__pending_event_begin",
    "__pending_event_end",
    "__vfs_mkdir",
    "__vfs_read_file",
    "__vfs_readdir",
    "__vfs_remove",
    "__vfs_write",
    "__vfs_stat",
    "__wait_until",
    "__wait_until_tail_delivery",
    "__wait_until_active",
    "__event_depth",
    "__als_get",
    "__als_set",
    "__util_type_flags",
    "__util_constructor_name",
    "__util_proxy_details",
    "__util_promise_details",
    "__util_preview_entries",
    "__builtin_module",
    "__zlib",
    "__zlib_stream_new",
    "__zlib_stream_push",
    "__zlib_stream_end",
    "__zlib_stream_drop",
];

#[cfg(test)]
mod tests {
    use super::*;

    mod targets {
        use super::Declared;
        use crate::js::{Compat, Worker, WorkerConfig, WorkerConfigOptions};
        use std::sync::Arc;

        const SCRIPT: &str = "export default { fetch() { return new Response('ok'); } };";

        /// Runs `test` on a thread created after V8 initialised: the
        /// protection-key access an isolate needs is inherited at thread
        /// creation.
        fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
            crate::runtime::init_v8();
            crate::asyncrt::install_test_host_runtime();
            std::thread::spawn(test).join().expect("engine thread");
        }

        fn config() -> WorkerConfig {
            WorkerConfig::new(WorkerConfigOptions {
                src: SCRIPT.to_string(),
                script_name: "caller".to_string(),
                r2_bindings: vec![("MINE".to_string(), "caller-bucket".to_string())],
                compat: Compat::default(),
                ..Default::default()
            })
            .with_services(vec![
                ("FRIEND".to_string(), "friend".to_string(), None),
                (
                    "PUBLIC".to_string(),
                    "friend".to_string(),
                    Some("Public".to_string()),
                ),
            ])
        }

        fn load() -> Worker {
            Worker::load_config(Arc::new(config())).expect("load worker")
        }

        #[test]
        fn a_service_is_called_only_if_the_script_declared_it() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(
                    r#"
                    const out = [];
                    const attempt = (name, run) => {
                      try { run(); out.push(name + ": reached"); }
                      catch (error) { out.push(name + ": " + String(error.message ?? error)); }
                    };
                    attempt("call", () => __celld.__svc_call(
                      "stranger", "http://x/", "GET", new Uint8Array(0), "[]",
                      undefined, undefined, undefined));
                    attempt("rpc", () => __celld.__svc_rpc(
                      "stranger", "", "[]", null, undefined));
                    return out.join("\n");
                    "#,
                );
                for op in ["call", "rpc"] {
                    assert!(
                        out.contains(&format!(
                            "{op}: service \"stranger\" is not bound in this Worker"
                        )),
                        "{out}"
                    );
                }
            });
        }

        #[test]
        fn an_r2_bucket_is_used_only_if_the_script_declared_it() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(
                    r#"
                    const out = [];
                    const ops = {
                      head: () => __celld.__r2_head("theirs", "k"),
                      get: () => __celld.__r2_get("theirs", "k", "{}"),
                      delete: () => __celld.__r2_delete("theirs", "[]"),
                      list: () => __celld.__r2_list("theirs", "{}"),
                      put: () => __celld.__r2_put("theirs", "k", new Uint8Array(0), "{}"),
                      putBegin: () => __celld.__r2_put_begin("theirs", "k", "{}"),
                      mpBegin: () => __celld.__r2_mp_begin("theirs", "k", "{}"),
                      mpResume: () => __celld.__r2_mp_resume("theirs", "k", "1"),
                    };
                    for (const [name, run] of Object.entries(ops)) {
                      try { run(); out.push(name + ": reached"); }
                      catch (error) { out.push(name + ": " + String(error.message ?? error)); }
                    }
                    return out.join("\n");
                    "#,
                );
                for op in [
                    "head", "get", "delete", "list", "put", "putBegin", "mpBegin", "mpResume",
                ] {
                    assert!(
                        out.contains(&format!(
                            "{op}: R2 bucket \"theirs\" is not bound in this Worker"
                        )),
                        "{out}"
                    );
                }
            });
        }

        #[test]
        fn a_loader_hands_on_only_services_its_caller_may_call() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(
                    r#"
                    const code = JSON.stringify({
                      compatibilityDate: "2025-01-01",
                      mainModule: "a.js",
                      modules: { "a.js": "export default {};" },
                    });
                    const bytes = new Uint8Array(0);
                    const out = [];
                    const attempt = (name, run) => {
                      try { run(); out.push(name + ": loaded"); }
                      catch (error) { out.push(name + ": " + String(error.message ?? error)); }
                    };
                    attempt("env", () => __celld.__loader_load(
                      code, undefined, undefined, undefined, bytes,
                      [["stranger", null, bytes]]));
                    attempt("outbound", () => __celld.__loader_load(
                      code, undefined, JSON.stringify({ script: "stranger", entrypoint: null }),
                      bytes));
                    return out.join("\n");
                    "#,
                );
                for route in ["env", "outbound"] {
                    assert!(
                        out.contains(&format!(
                            "{route}: service \"stranger\" is not bound in this Worker"
                        )),
                        "{out}"
                    );
                }
            });
        }

        #[test]
        fn what_a_script_declared_is_allowed() {
            let declared = Declared::of(&config());
            assert!(declared.allows_service("friend", None, &[]));
            assert!(declared.allows_service("friend", Some("default"), &[]));
            assert!(declared.allows_service("friend", Some("Public"), &[]));
            assert!(
                !declared.allows_service("friend", Some("Admin"), &[]),
                "a binding does not reach another entrypoint of its target"
            );
            assert!(
                !declared.allows_service("friend", None, &[1]),
                "a binding carries no props of its own"
            );
            assert!(!declared.allows_service("Friend", None, &[]));
            assert!(!declared.allows_service("", None, &[]));
            assert!(
                declared.allows_service("caller", Some("Anything"), &[1]),
                "the ctx.exports loopback"
            );
            assert!(declared.allows_bucket("caller-bucket"));
            assert!(
                !declared.allows_bucket("MINE"),
                "a binding name is not an identity"
            );
            assert!(!declared.allows_bucket("other"));
        }

        #[test]
        fn a_route_a_loader_delegated_is_allowed_exactly() {
            use crate::js::{LoaderEnv, LoaderEnvRoute};
            let config = config().with_loader_env(Some(LoaderEnv {
                bytes: Vec::new(),
                routes: vec![LoaderEnvRoute {
                    script: "delegated".to_string(),
                    entrypoint: Some("Handler".to_string()),
                    props: vec![7],
                }],
            }));
            let declared = Declared::of(&config);
            assert!(declared.allows_service("delegated", Some("Handler"), &[7]));
            assert!(!declared.allows_service("delegated", Some("Handler"), &[8]));
            assert!(!declared.allows_service("delegated", Some("Handler"), &[]));
            assert!(!declared.allows_service("delegated", Some("Other"), &[7]));
            assert!(!declared.allows_service("delegated", None, &[7]));
        }

        #[test]
        fn a_declared_service_is_called_only_at_the_entrypoint_its_binding_names() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(
                    r#"
                    try {
                      __celld.__svc_rpc("friend", "Admin", "[]", null, undefined);
                      return "reached";
                    } catch (error) {
                      return String(error.message ?? error);
                    }
                    "#,
                );
                assert!(out.contains("is not bound in this Worker"), "{out}");
            });
        }

        #[test]
        fn a_write_or_upload_of_another_bucket_is_not_continued() {
            on_engine_thread(|| {
                let mut worker = load();
                crate::js::r2_ops::own_for_test(9_001, "theirs");
                crate::js::r2_ops::own_for_test(9_002, "caller-bucket");
                let out = worker.eval_internal_for_test(
                    r#"
                    const out = [];
                    const ops = {
                      putChunk: (id) => __celld.__r2_put_chunk(id, new Uint8Array(0)),
                      putEnd: (id) => __celld.__r2_put_end(id, false),
                      mpPart: (id) => __celld.__r2_mp_part(id, 1, new Uint8Array(0)),
                      mpComplete: (id) => __celld.__r2_mp_complete(id, "[]"),
                      mpAbort: (id) => __celld.__r2_mp_abort(id),
                    };
                    for (const [name, run] of Object.entries(ops)) {
                      for (const id of [9001, 9002]) {
                        try { run(id); out.push(name + id + ": continued"); }
                        catch (error) { out.push(name + id + ": " + String(error.message ?? error)); }
                      }
                    }
                    return out.join("\n");
                    "#,
                );
                for op in ["putChunk", "putEnd", "mpPart", "mpComplete", "mpAbort"] {
                    assert!(
                        out.contains(&format!(
                            "{op}9001: R2 bucket \"theirs\" is not bound in this Worker"
                        )),
                        "{out}"
                    );
                    assert!(out.contains(&format!("{op}9002: continued")), "{out}");
                }
            });
        }

        const ATTEMPT: &str = r#"
            const out = [];
            const attempt = (name, run) => {
              try { run(); out.push(name + ": reached"); }
              catch (error) { out.push(name + ": " + String(error.message ?? error)); }
            };
        "#;

        #[test]
        fn assets_are_read_only_for_the_script_that_owns_them() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(&format!(
                    r#"{ATTEMPT}
                    attempt("other", () => __celld.__asset_fetch(
                      "stranger", "GET", "http://x/", "[]"));
                    attempt("own", () => __celld.__asset_fetch(
                      "caller", "GET", "http://x/", "[]"));
                    return out.join("\n");"#
                ));
                assert!(
                    out.contains(
                        "other: assets: this script's assets binding serves its own assets only"
                    ),
                    "{out}"
                );
                assert!(out.contains("own: reached"), "{out}");
            });
        }

        #[test]
        fn a_queue_dispatch_leaves_only_the_cell_of_its_queue() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(&format!(
                    r#"{ATTEMPT}
                    attempt("dispatch", () => __celld.__queue_dispatch("consumer", "jobs", "{{}}"));
                    return out.join("\n");"#
                ));
                assert!(
                    out.contains(
                        "dispatch: Queue dispatch names a queue other than the running cell's"
                    ),
                    "{out}"
                );
            });
        }

        /// An id that another isolate's load made is an unknown Worker here, and
        /// freeing it frees nothing.
        #[test]
        fn a_loaded_worker_id_belongs_to_the_isolate_that_loaded_it() {
            on_engine_thread(|| {
                let mut worker = load();
                let (sender, state) = tokio::sync::watch::channel(crate::js::LoaderState::Loading);
                let id = crate::js::admit_loaded_worker(
                    crate::js::LoaderOwner::fresh("another-script", 0),
                    state,
                    crate::js::LoadedRebuild::without_config(sender),
                )
                .expect("room for one more loaded worker");
                let out = worker.eval_internal_for_test(&format!(
                    r#"{ATTEMPT}
                    attempt("fetch", () => __celld.__loader_fetch(
                      {id}, "http://x/", "GET", new Uint8Array(0), "[]", undefined,
                      "default", new Uint8Array(0), "null", false, false));
                    attempt("rpc", () => __celld.__loader_rpc(
                      {id}, "default", "m", new Uint8Array(0), new Uint8Array(0), "null"));
                    attempt("drop", () => __celld.__loader_drop({id}));
                    return out.join("\n");"#
                ));
                assert!(
                    out.contains("fetch: worker loader: unknown worker"),
                    "{out}"
                );
                assert!(out.contains("rpc: worker loader: unknown worker"), "{out}");
                assert!(
                    crate::js::loader_registry()
                        .lock()
                        .unwrap()
                        .contains_key(&id),
                    "another isolate freed the loaded Worker: {out}"
                );
                crate::js::loader_registry().lock().unwrap().remove(&id);
            });
        }

        /// The cell a call is told to act as is checked by the host: a cell whose
        /// storage this isolate has open (a facet's too), and no other.
        #[test]
        fn a_call_acts_only_as_a_cell_this_isolate_hosts() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(&format!(
                    r#"{ATTEMPT}
                    attempt("other", () => __celld.__cell_delegate("Another:x", true));
                    attempt("none", () => __celld.__cell_delegate("nocolon", true));
                    attempt("release", () => __celld.__cell_delegate("Another:x", false));
                    return out.join("\n");"#
                ));
                assert!(
                    out.contains("other: this operation names a cell this script does not host"),
                    "{out}"
                );
                assert!(
                    out.contains("none: this operation names a cell this script does not host"),
                    "{out}"
                );
                assert!(out.contains("release: reached"), "{out}");
            });
        }

        /// A facet runs in a loaded Worker named by id, and only one this
        /// isolate loaded.
        #[test]
        fn a_facet_runs_only_in_a_worker_the_isolate_loaded() {
            on_engine_thread(|| {
                let mut worker = load();
                let (sender, state) = tokio::sync::watch::channel(crate::js::LoaderState::Loading);
                let id = crate::js::admit_loaded_worker(
                    crate::js::LoaderOwner::fresh("another-script", 0),
                    state,
                    crate::js::LoadedRebuild::without_config(sender),
                )
                .expect("room for one more loaded worker");
                let host = worker.with_scope_for_test(|scope| crate::js::FacetHost::of(scope, id));
                crate::js::loader_registry().lock().unwrap().remove(&id);
                assert!(
                    matches!(host, Err(error) if error.contains("unknown worker")),
                    "another isolate's Worker hosted a facet"
                );
            });
        }

        /// A call id names the call to the isolate that made it: another
        /// isolate's cancel leaves the call running.
        #[test]
        fn a_call_is_cancelled_only_by_the_isolate_that_made_it() {
            on_engine_thread(|| {
                let mut worker = load();
                let request_id = crate::js::next_do_request_id();
                let (cancel, mut cancelled) = tokio::sync::oneshot::channel();
                crate::js::do_call_cancels()
                    .lock()
                    .unwrap()
                    .insert(request_id, (u64::MAX, cancel));
                worker.eval_internal_for_test(&format!(
                    r#"__celld.__do_call_cancel("{}"); return "";"#,
                    crate::js::request_id_string(request_id)
                ));
                let kept = crate::js::do_call_cancels()
                    .lock()
                    .unwrap()
                    .remove(&request_id)
                    .is_some();
                assert!(kept, "another isolate cancelled the call");
                assert!(cancelled.try_recv().is_err(), "the call was told to stop");
            });
        }

        /// A timer id is a number the caller writes: it neither cancels nor
        /// takes over the timer another isolate armed.
        #[test]
        fn a_timer_belongs_to_the_isolate_that_armed_it() {
            on_engine_thread(|| {
                let mut worker = load();
                let timer_id = 987_654_321_u64;
                let (cancel, mut cancelled) = tokio::sync::oneshot::channel();
                crate::js::timer_cancels()
                    .lock()
                    .unwrap()
                    .insert(timer_id, (u64::MAX, cancel));
                let out = worker.eval_internal_for_test(&format!(
                    r#"{ATTEMPT}
                    attempt("cancel", () => __celld.__timer_cancel({timer_id}));
                    attempt("arm", () => __celld.__op_timer({timer_id}, 10));
                    return out.join("\n");"#
                ));
                let kept = crate::js::timer_cancels()
                    .lock()
                    .unwrap()
                    .remove(&timer_id)
                    .is_some();
                assert!(
                    kept,
                    "another isolate's cancel or arm replaced the timer: {out}"
                );
                assert!(cancelled.try_recv().is_err(), "the timer was cancelled");
                assert!(out.contains("arm: timer id is in use"), "{out}");
            });
        }

        #[test]
        fn a_script_cannot_reach_the_route_tables_through_the_prototype() {
            on_engine_thread(|| {
                let mut worker = load();
                let out = worker.eval_internal_for_test(
                    r#"
                    const proto = WeakMap.prototype;
                    const originals = { get: proto.get, set: proto.set, has: proto.has };
                    const seen = [];
                    for (const name of ["get", "set", "has"]) {
                      proto[name] = function (...args) {
                        seen.push(this);
                        return originals[name].apply(this, args);
                      };
                    }
                    let binding;
                    try {
                      binding = __celld.__makeServiceBinding("friend", null);
                    } finally {
                      Object.assign(proto, originals);
                    }
                    const leaked = seen.some((table) =>
                      originals.get.call(table, binding) !== undefined);
                    return leaked ? "leaked" : "not leaked";
                    "#,
                );
                assert_eq!(out, "not leaked");
            });
        }
    }

    #[test]
    fn every_op_is_classified_once() {
        for name in OP_NAMES {
            let scoped = cell_scope_arg(name).is_some();
            let listed = NOT_CELL_SCOPED.contains(name);
            assert!(
                scoped != listed,
                "{name} must be in exactly one of cell_scope_arg and NOT_CELL_SCOPED"
            );
        }
        for name in NOT_CELL_SCOPED {
            assert!(OP_NAMES.contains(name), "{name} is not an op");
        }
    }
}
