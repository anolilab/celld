// Copyright 2026 Deno Land Inc. Apache-2.0 license.

#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

//! Effect adapters for the clean-sheet core.
//!
//! The executable owns one serial actor which is the only caller of
//! `celld_logic::on_event`. Adapter futures never borrow core state; they send
//! versioned completion events back through its mailbox.

mod tokio_select;
#[doc(hidden)]
pub use tokio_select::__asyncrt_select_support;

pub mod actor;
pub mod ai;
pub mod assets;
pub mod asyncrt;
pub mod bucket;
pub mod cell_cli;
pub mod cell_directory;
pub(crate) mod cell_directory_compactor;
pub(crate) mod cell_directory_registrar;
pub(crate) mod cell_directory_runs;
pub(crate) mod cell_directory_segments;
pub mod cell_dispatch;
mod cell_host;
pub mod cell_runtime;
pub mod claim_provenance;
pub mod clean_reload;
pub mod cli_options;
pub mod cli_output;
pub mod compat_flags;
pub(crate) mod config_dir;
pub mod container;
pub mod control_plane;
pub(crate) mod credential_file;
pub mod d1_cli;
pub mod d1_export;
pub mod dead_node_gc;
pub mod deploy;
pub mod dev;
pub mod docker;
pub mod drain_token;
pub mod egress_filter;
pub mod email;
pub mod engine_api;
pub mod env_vars;
pub(crate) mod facet_streams;
pub mod fleet;
pub(crate) mod fresh_ids;
pub mod generation;
pub(crate) mod grant_wait_store;
pub mod hardening;
pub mod header_bytes;
pub mod host_channels;
pub mod host_services;
pub mod http_streams;
pub mod hyperdrive;
pub mod invoke;
pub mod invoke_cli;
pub mod js;
pub mod kv_blob;
pub mod kv_cli;
pub(crate) mod local_store;
pub mod ltx_repl;
pub mod ltx_replication;
pub mod machine;
pub mod memory;
pub mod metrics;
pub mod node_addrs;
pub mod node_log;
pub(crate) mod operator_cell;
pub mod operator_token;
#[doc(hidden)]
pub mod otlp;
pub mod ownership_store;
pub mod peer_auth;
pub mod peer_probe;
pub mod pool;
pub mod protocol;
pub(crate) mod queue_batching;
pub mod queue_cli;
pub mod queue_policy;
pub mod r2_cli;
pub(crate) mod r2_store;
pub mod registry;
pub mod registry_api;
#[cfg(test)]
#[path = "benches/birth_registry/gates.rs"]
mod registry_bench_gates;
pub(crate) mod registry_compactor;
pub(crate) mod registry_objects;
pub(crate) mod registry_pace;
pub mod registry_seed;
pub(crate) mod registry_writer;
pub mod replication;
pub(crate) mod response_encoding;
pub mod runtime;
#[cfg(test)]
#[path = "benches/s3bench/accounting.rs"]
mod s3bench_accounting;
pub mod secret_cli;
pub mod secrets;
pub mod session;
pub(crate) mod session_reader;
pub mod session_store;
pub mod smtp;
pub(crate) mod sql_fingerprint;
pub(crate) mod sql_limits;
pub(crate) mod sql_stats;
pub mod staged;
pub mod startup;
pub mod storage;
pub(crate) mod storage_counters;
pub mod tail_consumers;
#[cfg(target_os = "linux")]
pub mod tcp_unsent;
pub mod telemetry;
pub mod tls_roots;
pub mod wake;
pub mod wake_entry;
pub mod wake_format;
pub mod workerd_flags;
pub mod ws_client;
pub mod ws_message;
pub mod ws_registry;

/// Completion token for a resident-isolate reservation made by the decision
/// core. Dropping the queued/running job reports that the cell is idle again;
/// the token contains no selection or lifecycle policy of its own.
pub struct CellActivityGuard {
    finish: Option<Box<dyn FnOnce() + Send>>,
}

impl CellActivityGuard {
    pub fn new(finish: impl FnOnce() + Send + 'static) -> Self {
        Self {
            finish: Some(Box::new(finish)),
        }
    }
}

impl Drop for CellActivityGuard {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish();
        }
    }
}

/// A stateless entrypoint selected for one fetch request.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerFetchEntrypoint {
    pub name: String,
    /// The caller's `ctx.props` as V8 structured-clone bytes. An empty vector
    /// represents an omitted or `undefined` props value.
    pub props: Vec<u8>,
}

/// Resource limits selected by a Worker Loader stub for one invocation.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerInvocationLimits {
    pub cpu_ms: Option<u32>,
    pub sub_requests: Option<u32>,
}

/// One operation on a Worker entrypoint. A property read has no arguments,
/// while a call owns its complete receiver path and structured-clone payload.
pub enum WorkerRpcOperation {
    Get { path: Vec<String> },
    Call { path: Vec<String>, args: Vec<u8> },
}

pub enum WorkerJob {
    Fetch {
        queued_at: std::time::Instant,
        /// An entrypoint dispatcher target, or the direct default export when
        /// absent.
        entrypoint: Option<WorkerFetchEntrypoint>,
        invocation_limits: Option<WorkerInvocationLimits>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        request_id: Option<js::RequestId>,
        /// Receives one completed invocation report for Dynamic Worker tails.
        /// Ordinary fetches leave this empty.
        tail_report: Option<tokio::sync::oneshot::Sender<String>>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::HttpResponse>>,
    },
    Rpc {
        entrypoint: String,
        operation: WorkerRpcOperation,
        /// The caller's `ctx.props` as V8 structured-clone bytes, the same
        /// encoding as `args`. It is empty when the caller sent none, which no
        /// encoded value can be. A Worker Loader entrypoint or a transferred
        /// Service Binding can set it.
        props: Vec<u8>,
        invocation_limits: Option<WorkerInvocationLimits>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    Queue {
        queued_at: std::time::Instant,
        batch: js::QueueBatch,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::QueueDispatchResult>>,
    },
    /// A batch of trace items for the default entrypoint's `tail()`. It
    /// answers `[1]` when the handler returned and `[0]` when it threw.
    Tail {
        items: String,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    /// One inbound message for the Worker's `email()` handler. It answers
    /// with the JSON outcome the handler reached, as bytes.
    Email {
        queued_at: std::time::Instant,
        /// The id a cancellation names this event by, so one that outlives
        /// its deadline can be ended.
        request_id: Option<js::RequestId>,
        message: email::inbound::Inbound,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
}

impl WorkerJob {
    /// Fail this job without running it.
    pub(crate) fn fail(self, error: anyhow::Error) {
        match self {
            WorkerJob::Fetch { reply, .. } => drop(reply.send(Err(error))),
            WorkerJob::Rpc { reply, .. }
            | WorkerJob::Tail { reply, .. }
            | WorkerJob::Email { reply, .. } => {
                drop(reply.send(Err(error)));
            }
            WorkerJob::Queue { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

/// Temporary host seam required by the verbatim JS adapter. The runtime
/// adapter will construct the real shared Worker queue; lifecycle policy does
/// not move into this type.
/// Compatibility switches copied with the JS adapter. These are runtime
/// semantics, not lifecycle decisions.
pub fn worker_compat(metadata: &serde_json::Value) -> js::Compat {
    let flags: Vec<&str> = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array)
        .map(|flags| flags.iter().filter_map(serde_json::Value::as_str).collect())
        .unwrap_or_default();
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    let on = |name: &str| compat_flags::switch(name, &flags, date);
    // Stored versions may carry the old names `queue_v8_messages` and
    // `queue_json_messages`, which an earlier release honoured. Keep these
    // aliases until no stored version carries them; deploy warns about them.
    // The opt-out wins over the old JSON alias, as it does over the date.
    let queue_json_messages =
        if flags.contains(&"queue_v8_messages") || flags.contains(&"no_queues_json_messages") {
            false
        } else {
            flags.contains(&"queue_json_messages") || on("queues_json_messages")
        };
    js::Compat {
        delete_all_deletes_alarm: on("delete_all_deletes_alarm"),
        js_rpc: on("js_rpc"),
        fetcher_get_put_delete: !on("fetcher_no_get_put_delete"),
        sqlite_vec: on("sqlite_vec"),
        websocket_standard_binary_type: on("websocket_standard_binary_type"),
        queue_json_messages,
        populate_process_env: (on("nodejs_compat")
            || (on("nodejs_compat_v2") && !flags.contains(&"no_nodejs_compat")))
            && on("nodejs_compat_populate_process_env"),
        cache_option: on("cache_option_enabled"),
        fetch_redirect_error: on("fetch_redirect_error"),
        fetch_standard_url: on("fetch_standard_url"),
        enhanced_error_serialization: on("enhanced_error_serialization"),
        strict_crypto: on("strict_crypto_checks"),
        fetch_invalid_response_type_error: on("fetch_invalid_response_type_error"),
        pipe_to_backward_propagation: on("pipe_to_backward_propagation"),
    }
}

#[cfg(test)]
pub(crate) mod test_stub;
