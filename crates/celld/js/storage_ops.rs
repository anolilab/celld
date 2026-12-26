// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The V8 surface over `crate::storage`: key-value, SQL, and the value
//! encoding shared by both.
//!
//! Nothing here decides anything. Each op converts V8 values to Rust,
//! calls into `storage`, and converts the answer back — so the storage
//! semantics live in that module and the serialization format lives here,
//! because it is what JS can see.
use super::v8_strings::{message_string, return_string, string_or_throw};
use super::*;

pub(super) fn op_storage_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let scope_s = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    match storage::get_stored(&scope_s, &key) {
        Ok(Some(value)) => {
            if let Some((value, _)) = deserialize_stored(scope, value, args.get(2)) {
                rv.set(value);
            }
        }
        Ok(None) => rv.set(v8::undefined(scope).into()),
        Err(error) => throw_storage_error(scope, "get", error),
    }
}
pub(super) fn op_storage_get_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let keys = match storage_string_array(scope, args.get(1)) {
        Ok(keys) => keys,
        Err(error) => {
            throw_storage_error(scope, "get", error);
            return;
        }
    };
    match storage::get_many_stored(&cell, &keys) {
        Ok(entries) => {
            let sentinel = args.get(2);
            if let Some((map, tagged)) = storage_entries_map(scope, entries, sentinel) {
                rv.set(if tagged {
                    wrap_stored(scope, sentinel, map.into())
                } else {
                    map.into()
                });
            }
        }
        Err(error) => throw_storage_error(scope, "get", error),
    }
}
pub(super) fn op_storage_put(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    let k = args.get(1).to_rust_string_lossy(scope);
    let Some(value) = serialize_storage_value(scope, args.get(2)) else {
        return;
    };
    if let Err(error) = storage::put_serialized(&s, &k, &value) {
        throw_storage_error(scope, "put", error);
    }
}
pub(super) fn op_storage_put_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(1)) else {
        throw_storage_error(scope, "put", "entries must be an array");
        return;
    };
    let mut serialized = Vec::with_capacity(entries.length() as usize);
    for index in 0..entries.length() {
        let Some(entry) = entries.get_index(scope, index) else {
            return;
        };
        let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
            throw_storage_error(scope, "put", "entry must be a key/value pair");
            return;
        };
        let Some(key) = entry.get_index(scope, 0) else {
            return;
        };
        let Some(value) = entry.get_index(scope, 1) else {
            return;
        };
        let Some(value) = serialize_storage_value(scope, value) else {
            return;
        };
        serialized.push((key.to_rust_string_lossy(scope), value));
    }
    if let Err(error) = storage::put_many_serialized(&cell, &serialized) {
        throw_storage_error(scope, "put", error);
    }
}

/// `__storage_put_serialized(cell, key, bytes)`: write pre-encoded row
/// bytes verbatim — the stored-stub envelope (or a plain clone) built by
/// the JS storage wrapper after a plain clone failed. Never on the fast
/// path.
pub(super) fn op_storage_put_serialized(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(bytes) = view_bytes(args.get(2)) else {
        throw_storage_error(scope, "put", "serialized row must be bytes");
        return;
    };
    if let Err(error) = storage::put_serialized(&cell, &key, &bytes) {
        throw_storage_error(scope, "put", error);
    }
}

/// The queued flavor of [`op_storage_put_serialized`], joining the same
/// pending-puts batch the plain queue ops feed.
pub(super) fn op_storage_queue_put_serialized(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(bytes) = view_bytes(args.get(2)) else {
        throw_storage_error(scope, "put", "serialized row must be bytes");
        return;
    };
    queue_serialized_puts(scope, cell, vec![(key, bytes)]);
}

pub(super) fn actor_runtime_state(scope: &mut v8::PinScope) -> Arc<ActorRuntimeState> {
    scope
        .get_slot::<Arc<ActorRuntimeState>>()
        .expect("actor runtime state slot")
        .clone()
}

fn queue_serialized_puts(scope: &mut v8::PinScope, cell: String, entries: Vec<(String, Vec<u8>)>) {
    actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .entry(cell)
        .or_default()
        .extend(entries);
}

pub(super) fn op_storage_queue_put(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(value) = serialize_storage_value(scope, args.get(2)) else {
        return;
    };
    queue_serialized_puts(scope, cell, vec![(key, value)]);
}

pub(super) fn op_storage_queue_put_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(1)) else {
        throw_storage_error(scope, "put", "entries must be an array");
        return;
    };
    let mut serialized = Vec::with_capacity(entries.length() as usize);
    for index in 0..entries.length() {
        let Some(entry) = entries.get_index(scope, index) else {
            return;
        };
        let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
            throw_storage_error(scope, "put", "entry must be a key/value pair");
            return;
        };
        let Some(key) = entry.get_index(scope, 0) else {
            return;
        };
        let Some(value) = entry.get_index(scope, 1) else {
            return;
        };
        let Some(value) = serialize_storage_value(scope, value) else {
            return;
        };
        serialized.push((key.to_rust_string_lossy(scope), value));
    }
    queue_serialized_puts(scope, cell, serialized);
}

pub(super) fn op_storage_flush_pending_puts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if let Err(error) = flush_pending_puts(scope, &cell) {
        throw_storage_error(scope, "put", error);
    }
}

fn flush_pending_puts(scope: &mut v8::PinScope, cell: &str) -> Result<(), String> {
    let entries = actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .remove(cell)
        .unwrap_or_default();
    if entries.is_empty() {
        return Ok(());
    }
    storage::put_many_serialized(cell, &entries).map_err(|error| error.to_string())
}

/// `storage.sync()`: resolve once every write the cell committed before the
/// call is proven durable, by the same proof the output gate accepts before
/// it releases an egress.
///
/// The promise takes an ordinary gate ticket on its own channel rather than
/// calling the replicator: the core checks that the proven position covers
/// the requested one and, for a bucket proof, verifies ownership before it
/// acks, and a direct replicator call would skip both.
///
/// The ticket is always a write ticket at the cell's current committed
/// position, whether or not this event wrote. A read-only ticket trails the
/// newest barrier open on the cell, and a commit opens a barrier only when
/// an output of its own event takes a ticket; an event that committed and
/// then awaited other work has none open yet, so a read-only ticket from a
/// concurrent event would release at once with that commit unproven. The
/// contract is "every write the cell committed before the call", so the
/// position decides, not the caller's share of it. A cell with nothing new
/// pays one local capture pass and uploads nothing.
///
/// Every storage sample happens in this turn. The completion runs on the host
/// loop after the turn ends, and cell storage must not be reached from there
/// (denoland/celld#170).
pub(super) fn op_storage_sync(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    // A promise about durability fails closed. Without a gate channel no
    // ticket can be answered, and without a running cell event nothing says
    // which cell's writes this turn made. An egress in either state leaves
    // ungated because it reveals no cell, but a durability statement with no
    // proof behind it is not one this engine can make. The channel check
    // repeats the verdict's `NoChannel` refusal on purpose: it runs before
    // any storage is read, so a process without a gate never turns `sync()`
    // into a silent local-only pass by a later refactor of the verdict.
    if GATE_TX.get().is_none() {
        throw_storage_error(scope, "sync", "this process has no output-gate channel");
        return;
    }
    let context = event_context(scope);
    let Some(frame) = current_cell_event(&context) else {
        throw_storage_error(scope, "sync", format!("{cell} has no running cell event"));
        return;
    };
    let event_cell = frame.storage;
    // The ticket names the cell of the running event, never the scope the
    // caller passed. They can only differ when JavaScript holds another
    // cell's storage handle, and then the proof would be for the wrong cell.
    // Checked before the sample below, so the op never reads another cell's
    // connection state and never reports that state under this scope's name.
    if event_cell != cell {
        throw_storage_error(
            scope,
            "sync",
            format!("{cell} is not the running event's cell"),
        );
        return;
    }
    let sample = match storage::sync_sample(&cell) {
        Ok(Some(sample)) => sample,
        Ok(None) => return throw_storage_error(scope, "sync", format!("{cell} is not resident")),
        Err(error) => return throw_storage_error(scope, "sync", error.to_string()),
    };
    // An open transaction advances the write position before it commits,
    // and the replicator ships only committed frames. A ticket taken here
    // would be released by a proof that cannot include the transaction, so
    // the promise would settle as a statement about writes the proof does
    // not cover. It rejects instead. The flag is the connection's, so this
    // also rejects a caller that another event's open `transaction()` let
    // in; that caller's own writes joined that transaction and are just as
    // uncommitted, and a wait for the commit would still be a false
    // statement if the transaction rolled back.
    if sample.in_transaction {
        throw_storage_error(
            scope,
            "sync",
            format!(
                "{cell} has an open transaction; its writes are not committed, so no \
                 durability proof can cover them. Call sync() after the transaction commits"
            ),
        );
        return;
    }
    // A facet's `sync()` proves the facet's own stream. The ticket names the
    // root cell, because a ticket in the facet's name would activate a cell
    // no Worker exports.
    let gate = match frame.root {
        Some(root) => match storage::sql_critical_error(&cell) {
            Some(error) => EgressGate::Unpersisted(error),
            None => EgressGate::Facet(
                Box::new(EgressGate::Wrote(
                    root.cell,
                    celld_logic::Channel::Sync,
                    root.position,
                    Some(root.epoch),
                )),
                root.stream,
                root.epoch,
            ),
        },
        None => EgressGate::Wrote(
            cell.clone(),
            celld_logic::Channel::Sync,
            sample.position,
            Some(sample.epoch),
        ),
    };
    let id = asyncrt::enqueue(async move {
        egress_gate_verdict(gate)
            .await
            .map_err(|refusal| format!("storage.sync: {cell}: {refusal}"))?;
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

pub(super) fn op_storage_cancel_pending_puts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .remove(&cell);
}

pub(super) fn op_sql_ingest(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let input = args.get(1).to_rust_string_lossy(scope);
    let out = match storage::sql_ingest(&cell, &input) {
        Ok((remainder, rows_written, statement_count)) => serde_json::json!({
            "remainder": remainder,
            "rowsWritten": rows_written,
            "statementCount": statement_count,
        }),
        Err(error) => serde_json::json!({ "error": error }),
    };
    return_string(scope, &mut rv, &out.to_string());
}
/// `__sql_cursor_start(cell, query, bindsJson, byteBinds)` — open a native SQL
/// cursor and hand back its first row.
///
/// Returns a `v8::Object` with `cursorId`, `columns`, `row`, `rowsWritten` and
/// `reusedCachedQuery`. A failure throws.
///
/// An object and not a fixed-position array, because this op answers once per
/// result set rather than once per row, so the per-call cost of five string
/// keys is paid once and buys a named payload that `SqlCursor` reads field by
/// field. `op_sql_cursor_next` runs per row and therefore tells its two
/// answers apart by type instead; there is only one answer shape here, so
/// there is nothing to tell apart.
///
/// `row` and every value inside it are V8 values, as in `op_sql_cursor_next`.
/// One result set is therefore carried by one encoding, so row 1 and row 2 of
/// the same `SELECT` cannot disagree about a value.
pub(super) fn op_sql_cursor_start(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let query = args.get(1).to_rust_string_lossy(scope);
    let timing_started = (tracing::enabled!(target: "queue_timing", tracing::Level::DEBUG)
        && cell
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::deploy::QUEUE_CLASS))
    .then(crate::asyncrt::mono_us);
    // An undecodable bind payload used to become an empty bind list, and the
    // query ran anyway. `sql_cursor_start` executes every parameter-free
    // prefix statement before it compares the final statement's parameter
    // count against the binds, so an empty default committed a prefix write
    // and then reported a parameter-count mismatch that named nothing the
    // caller had done. Refuse the call before SQLite sees any of it.
    let json_binds: Vec<serde_json::Value> =
        match serde_json::from_str(&args.get(2).to_rust_string_lossy(scope)) {
            Ok(binds) => binds,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("sql: the bind payload is not a JSON array: {error}"),
                )
            }
        };
    let mut binds: Vec<rusqlite::types::Value> =
        json_binds.iter().map(storage::object_sql_bind).collect();
    if !args.get(3).is_undefined() {
        let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(3)) else {
            return loader_throw(scope, "sql: byte bindings must be an array");
        };
        if entries.length() as usize > binds.len() {
            return loader_throw(scope, "sql: there are more byte bindings than placeholders");
        }
        let mut occupied = HashSet::with_capacity(entries.length() as usize);
        for entry_offset in 0..entries.length() {
            let Some(entry) = entries.get_index(scope, entry_offset) else {
                // V8 has already installed the exception from the property
                // read. Returning preserves that exception and, critically,
                // keeps SQLite outside the failed validation path.
                return;
            };
            let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
                return loader_throw(scope, "sql: each byte binding must be an index/view pair");
            };
            if entry.length() != 2 {
                return loader_throw(scope, "sql: each byte binding must be an index/view pair");
            }
            let Some(index_value) = entry.get_index(scope, 0) else {
                return;
            };
            if !index_value.is_number() {
                return loader_throw(scope, "sql: a byte binding index must be an integer");
            }
            let Some(index_number) = index_value.number_value(scope) else {
                return;
            };
            if !index_number.is_finite()
                || index_number < 0.0
                || index_number.fract() != 0.0
                || index_number >= binds.len() as f64
            {
                return loader_throw(scope, "sql: a byte binding index is out of range");
            }
            let index = index_number as usize;
            if !occupied.insert(index) {
                return loader_throw(scope, "sql: a byte binding index is duplicated");
            }
            if !json_binds[index].is_null() {
                return loader_throw(scope, "sql: a byte binding requires a null placeholder");
            }
            let Some(value) = entry.get_index(scope, 1) else {
                return;
            };
            let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(value) else {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            };
            let Some(buffer) = view.buffer(scope) else {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            };
            if buffer.was_detached() {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            }
            let mut bytes = vec![0; view.byte_length()];
            if view.copy_contents(&mut bytes) != bytes.len() {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            }
            binds[index] = rusqlite::types::Value::Blob(bytes);
        }
    }
    let refuse_writes = in_foreign_transaction(scope, &cell).then_some(FOREIGN_TRANSACTION);
    let result = storage::sql_cursor_start_values(&cell, &query, &binds, refuse_writes);
    if let Some(timing_started) = timing_started {
        let statement = query
            .split_ascii_whitespace()
            .next()
            .unwrap_or("empty")
            .to_ascii_lowercase();
        tracing::debug!(
            target: "queue_timing",
            event = "queue_sql_timing",
            statement,
            total_us = crate::asyncrt::mono_us().saturating_sub(timing_started),
            ok = result.is_ok(),
            "Queue SQL statement completed"
        );
    }
    match result {
        Ok((cursor, columns, row, rows_written, reused_cached_query)) => {
            // Row 1 first: a refused BLOB closes the cursor and throws, and nothing
            // is built or registered for a cursor the guest never receives.
            let first: v8::Local<v8::Value> = match row {
                Some(row) => match cursor_row(scope, cursor, row) {
                    Some(row) => row.into(),
                    // The refusal is already scheduled; `rv` stays unset.
                    None => return,
                },
                None => v8::null(scope).into(),
            };
            let result = v8::Object::new(scope);
            let set = |scope: &mut v8::PinScope, name: &str, value: v8::Local<v8::Value>| {
                let key = message_string(scope, name);
                result.set(scope, key.into(), value);
            };
            let cursor_id = v8::Number::new(scope, cursor as f64).into();
            set(scope, "cursorId", cursor_id);
            let mut column_names = Vec::with_capacity(columns.len());
            for name in columns.iter() {
                let Some(name) = string_or_throw(scope, name) else {
                    return;
                };
                column_names.push(name.into());
            }
            let names = v8::Array::new_with_elements(scope, &column_names);
            set(scope, "columns", names.into());
            set(scope, "row", first);
            let written = v8::Number::new(scope, rows_written as f64).into();
            set(scope, "rowsWritten", written);
            let reused = v8::Boolean::new(scope, reused_cached_query).into();
            set(scope, "reusedCachedQuery", reused);
            rv.set(result.into());
        }
        // `SQL error: ` and not `storage.`, because that is the prefix a Worker
        // already sees from a failing `exec()`. The message stays byte for
        // byte what `SqlCursor`'s constructor used to build from the in-band
        // `{"error": ...}` field, following 229da324.
        Err(error) => throw_sql_error(scope, error),
    }
}
/// `__sql_cursor_next(cursorId)` — one step of a native SQL cursor.
///
/// Returns a `v8::Array` of column values for a row, and a `v8::Number` with
/// the cursor's final `rowsWritten` once SQLite reports DONE. The two answers
/// are told apart by type, as `op_storage_sync_list_next` tells a pair from
/// null. A failure throws.
///
/// This op used to serialise the row to JSON and let JS `JSON.parse` it back,
/// once per row. A 100k-row `SELECT` therefore paid 100k serialise/parse
/// round-trips, and a BLOB column paid about four text bytes per data byte,
/// because JSON carries bytes as an array of decimal numbers. Its `start`
/// sibling above carries row 1 through the same converter.
pub(super) fn op_sql_cursor_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    // A cursor id is a number any script can write down. Only the cell that
    // opened the cursor reads from it; another reads as a cursor that ended.
    if !scoping::own_cursor(scope, storage::sql_cursor_scope(cursor)) {
        return throw_sql_error(scope, "SQL cursor is no longer active");
    }
    match storage::sql_cursor_next(cursor) {
        Ok((Some(row), _)) => {
            // A `None` closed the cursor and scheduled the refusal; `rv` stays
            // unset so no partial row crosses.
            if let Some(row) = cursor_row(scope, cursor, row) {
                rv.set(row.into());
            }
        }
        Ok((None, rows_written)) => rv.set(v8::Number::new(scope, rows_written as f64).into()),
        Err(error) => throw_sql_error(scope, error),
    }
}

/// A SQL failure as the Worker sees it. Both cursor ops raise through here, so
/// the two halves of one result set cannot report the same fault differently.
///
/// The prefix is `SQL error: ` and not `storage.`, because that is the prefix
/// `SqlCursor` built in JS from the in-band `{"error": ...}` field that both
/// ops used to answer with, and a Worker already matches on it.
fn throw_sql_error(scope: &mut v8::PinScope, error: impl std::fmt::Display) {
    let error = error.to_string();
    // An input that holds no statement is reported bare, as workerd does.
    let text = if error == storage::EMPTY_STATEMENT_ERROR {
        error
    } else {
        format!("SQL error: {error}")
    };
    let message = message_string(scope, &text);
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}

/// Why a result row could not be built.
pub(super) enum RowRefusal {
    /// The isolate's backing-store budget refused a BLOB.
    Store(super::array_buffer_budget::HostStoreRefusal),
    /// A TEXT value is longer than V8 holds in one string.
    TextTooLong,
}

impl From<super::array_buffer_budget::HostStoreRefusal> for RowRefusal {
    fn from(refusal: super::array_buffer_budget::HostStoreRefusal) -> Self {
        Self::Store(refusal)
    }
}

impl std::fmt::Display for RowRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(refusal) => refusal.fmt(formatter),
            Self::TextTooLong => formatter.write_str("Invalid string length"),
        }
    }
}

/// One SQL result row as a `v8::Array` of column values.
///
/// A column whose bytes the isolate's budget refuses stops the conversion at
/// that column: the rest of the row is simply not built. The caller
/// gets the refusal and must not present a partial row.
fn sql_row_to_v8<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    row: Vec<storage::SqlValue>,
) -> Result<v8::Local<'s, v8::Array>, RowRefusal> {
    let mut values = Vec::with_capacity(row.len());
    for value in row {
        values.push(sql_value_to_v8(scope, value)?);
    }
    // With its elements, not filled by index: an index store would run a
    // setter that a script put on `Array.prototype` and hand it the value.
    Ok(v8::Array::new_with_elements(scope, &values))
}

/// One SQL column value as a V8 value, matching what `JSON.parse` plus the
/// removed `_decode` closure in `harness.js` used to produce, except for a
/// non-finite REAL, which JSON could not carry at all.
fn sql_value_to_v8<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::SqlValue,
) -> Result<v8::Local<'s, v8::Value>, RowRefusal> {
    Ok(match value {
        storage::SqlValue::Null => v8::null(scope).into(),
        // A SQLite integer is an i64 and a JS number is a double, so an
        // integer above 2^53 loses its low bits. `JSON.parse` rounded the
        // decimal literal the same way, so this keeps the old value exactly
        // rather than introducing a new loss. A Smi is used where it fits.
        storage::SqlValue::Integer(i) => match i32::try_from(i) {
            Ok(small) => v8::Integer::new(scope, small).into(),
            Err(_) => v8::Number::new(scope, i as f64).into(),
        },
        // A REAL crosses as a double, including a non-finite one: SQLite reads
        // `9e999` as REAL infinity, and a JS number holds infinity.
        // The JSON path had no such literal and answered null, which lost a
        // value SQLite had stored. Both cursor ops read this arm, so row 1 and
        // row 2 of one result set report the same value.
        storage::SqlValue::Real(f) => v8::Number::new(scope, f).into(),
        storage::SqlValue::Text(text) => v8::String::new(scope, &text)
            .ok_or(RowRefusal::TextTooLong)?
            .into(),
        // An ArrayBuffer, because that is what the `_decode` closure produced
        // from `{__celld_bytes: [...]}`. The bytes move into the backing store
        // without a copy, as `bytes_value` in `js.rs` does.
        storage::SqlValue::Blob(bytes) => {
            if bytes.is_empty() {
                return Ok(v8::ArrayBuffer::new(scope, 0).into());
            }
            let store = super::host_backing_store(scope, bytes)?;
            v8::ArrayBuffer::with_backing_store(scope, &store).into()
        }
    })
}

/// One cursor row as a V8 array, or a thrown refusal.
///
/// A row carrying a BLOB the budget refuses cannot be presented at all: the
/// conversion stops at that column and the native cursor is closed before the
/// `RangeError` is thrown. Closing matters on both cursor paths: on row 1 the
/// exception prevents the `SqlCursor` from ever being built, so no finalizer
/// exists to close it, and on a later row the JS half unregisters the finalizer
/// without closing. Without this, every refusal would retain a SQLite statement
/// on the connection until the cell closes.
pub(super) fn cursor_row<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    cursor: u64,
    row: Vec<storage::SqlValue>,
) -> Option<v8::Local<'s, v8::Array>> {
    match sql_row_to_v8(scope, row) {
        Ok(row) => Some(row),
        Err(refusal) => {
            // Ask before closing: the statement says whether the write this row
            // came from already ran, and the guest has to learn that or a retry
            // duplicates it.
            let wrote = storage::sql_cursor_is_write(cursor);
            match (wrote, storage::sql_cursor_close_checked(cursor)) {
                // A write that returns rows commits when its cursor closes, so
                // a close that fails means the write did not stand: it is a
                // failed statement, and a retry is safe.
                (true, Err(message)) => throw_sql_error(scope, message),
                (true, Ok(())) => super::throw_host_store_refusal_after_write(scope, &refusal),
                (false, _) => super::throw_host_store_refusal(scope, &refusal),
            }
            None
        }
    }
}
pub(super) fn op_sql_cursor_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    if !scoping::own_cursor(scope, storage::sql_cursor_scope(cursor)) {
        return;
    }
    storage::sql_cursor_close(cursor);
}
pub(super) fn op_sql_database_size(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    match storage::sql_database_size(&cell) {
        Ok(bytes) => rv.set(v8::Number::new(scope, bytes as f64).into()),
        Err(error) => throw_storage_error(scope, "sql.databaseSize", error),
    }
}
/// `__d1_run(cell, request)` — the D1 adapter's one op. The request and the
/// reply are the typed structures in `storage::d1_run`; nothing D1 crosses
/// this boundary through the general SQL ops, so the D1 contract cannot
/// drift apart from itself one op at a time.
pub(super) fn op_d1_run(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let request = args.get(1).to_rust_string_lossy(scope);
    let out = storage::d1_run_json(&cell, &request);
    return_string(scope, &mut rv, &out);
}
/// `__d1_export(cell, request)` returns the dump as one string, not inside a
/// JSON envelope: it can be 32 MiB, and an envelope would hold it in memory
/// two or three more times on its way to the response.
pub(super) fn op_d1_export(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let request = args.get(1).to_rust_string_lossy(scope);
    match storage::d1_export_json(&cell, &request) {
        Ok(sql) => match v8::String::new(scope, &sql) {
            Some(text) => rv.set(text.into()),
            None => loader_throw(scope, "D1_ERROR: the export does not fit in a string"),
        },
        Err(failure) => loader_throw(scope, &format!("{}: {}", failure.family, failure.message)),
    }
}
pub(super) fn op_storage_transaction_control(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let action = args.get(1).to_rust_string_lossy(scope);
    let nested = args.get(2).boolean_value(scope);
    let savepoint = args.get(3).to_rust_string_lossy(scope);
    if action == "start" && in_foreign_transaction(scope, &cell) {
        return loader_throw(scope, FOREIGN_TRANSACTION);
    }
    let timing_started = (tracing::enabled!(target: "queue_timing", tracing::Level::DEBUG)
        && cell
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::deploy::QUEUE_CLASS))
    .then(crate::asyncrt::mono_us);
    // A put queues before its first await. Move that queue into the current
    // SQL scope before every boundary: before BEGIN/SAVEPOINT it belongs to
    // the parent, and before COMMIT/ROLLBACK it belongs to the ending scope.
    // Clearing the cell queue on rollback would also discard parent writes;
    // flushing after rollback would commit the canceled writes outside it.
    let result = flush_pending_puts(scope, &cell)
        .and_then(|()| storage::transaction_control(&cell, &action, nested, &savepoint));
    if !nested && action != "start" && !storage::transaction_open(&cell) {
        transaction_hold::ended(&cell);
    }
    if let Some(timing_started) = timing_started {
        tracing::debug!(
            target: "queue_timing",
            event = "queue_transaction_timing",
            action,
            nested,
            total_us = crate::asyncrt::mono_us().saturating_sub(timing_started),
            ok = result.is_ok(),
            "Queue SQL transaction control completed"
        );
    }
    match result {
        Err(error) => throw_storage_error(scope, "transaction", error),
        // An outermost commit published a dirty alarm: register its
        // wake-entry PUT against the current event's output gate.
        Ok(Some(at)) if at >= 0 => spawn_arm_gate(&cell, at, current_reaction_io_context(scope)),
        Ok(_) => {}
    }
}
pub(super) fn op_storage_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    let k = args.get(1).to_rust_string_lossy(scope);
    match storage::delete(&s, &k) {
        Ok(deleted) => rv.set(v8::Boolean::new(scope, deleted).into()),
        Err(error) => throw_storage_error(scope, "delete", error),
    }
}
pub(super) fn op_storage_delete_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let keys = match storage_string_array(scope, args.get(1)) {
        Ok(keys) => keys,
        Err(error) => {
            throw_storage_error(scope, "delete", error);
            return;
        }
    };
    match storage::delete_many(&cell, &keys) {
        Ok(deleted) => rv.set(v8::Number::new(scope, deleted as f64).into()),
        Err(error) => throw_storage_error(scope, "delete", error),
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct StorageListOptions {
    start: Option<String>,
    end: Option<String>,
    start_after: Option<String>,
    prefix: Option<String>,
    limit: Option<usize>,
    reverse: bool,
}

pub(super) fn op_storage_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let options = match serde_json::from_str::<StorageListOptions>(
        &args.get(1).to_rust_string_lossy(scope),
    ) {
        Ok(options) => options,
        Err(error) => {
            throw_storage_error(scope, "list", error);
            return;
        }
    };
    match storage::list_stored_with_options(
        &cell,
        options.start.as_deref(),
        options.end.as_deref(),
        options.start_after.as_deref(),
        options.prefix.as_deref(),
        options.limit,
        options.reverse,
    ) {
        Ok(entries) => {
            let sentinel = args.get(2);
            if let Some((map, tagged)) = storage_entries_map(scope, entries, sentinel) {
                rv.set(if tagged {
                    wrap_stored(scope, sentinel, map.into())
                } else {
                    map.into()
                });
            }
        }
        Err(error) => throw_storage_error(scope, "list", error),
    }
}

pub(super) fn op_storage_sync_list_start(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let options = match serde_json::from_str::<StorageListOptions>(
        &args.get(1).to_rust_string_lossy(scope),
    ) {
        Ok(options) => options,
        Err(error) => {
            throw_storage_error(scope, "kv.list", error);
            return;
        }
    };
    match storage::sync_list_start(
        &cell,
        options.start.as_deref(),
        options.end.as_deref(),
        options.start_after.as_deref(),
        options.prefix.as_deref(),
        options.limit,
        options.reverse,
    ) {
        Ok(cursor) => rv.set(v8::Number::new(scope, cursor as f64).into()),
        Err(error) => throw_storage_error(scope, "kv.list", error),
    }
}

pub(super) fn op_storage_sync_list_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    if !scoping::own_cursor(scope, storage::sync_list_cursor_scope(cursor)) {
        throw_storage_error(scope, "kv.list", "sync KV cursor was invalidated");
        return;
    }
    match storage::sync_list_next(cursor) {
        Ok(Some((key, value))) => {
            let Some((decoded, _)) = deserialize_stored(scope, value, args.get(1)) else {
                throw_storage_error(
                    scope,
                    "kv.list",
                    format!("deserialization failed for key {key}"),
                );
                return;
            };
            let Some(key) = string_or_throw(scope, &key) else {
                return;
            };
            let pair = v8::Array::new_with_elements(scope, &[key.into(), decoded]);
            rv.set(pair.into());
        }
        Ok(None) => rv.set(v8::null(scope).into()),
        Err(error) => throw_storage_error(scope, "kv.list", error),
    }
}

/// The private symbol under which the harness records, on the prototype of a
/// class the runtime owns, the refusal for its instances. A private symbol is
/// not a property a script can list, read, write or reach through a proxy, so
/// the mark cannot be moved to another prototype, removed, or forged.
fn host_type_key<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Private> {
    let name = v8::String::new(scope, "celld#hostType").unwrap();
    v8::Private::for_api(scope, Some(name))
}

/// `__host_type(target, mark)`: with a message for `mark`, `target` is refused
/// by the storage serializer with a `DataCloneError` that says it, and so is
/// every object that has it for a prototype, which makes a class's prototype
/// mark all its instances and those of its subclasses. With `false` the
/// prototype ends the search: nothing above it is a class the runtime owns,
/// which keeps a plain object to one step. Called by the harness while it
/// loads, before any script runs.
pub(super) fn op_host_type(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let mark = args.get(1);
    let (Ok(prototype), true) = (
        args.get(0).try_cast::<v8::Object>(),
        mark.is_string() || mark.is_false(),
    ) else {
        let message =
            v8::String::new(scope, "__host_type expects a prototype and a message").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    if args.get(2).is_true() {
        scope.set_slot(MarkedInstances);
    }
    let key = host_type_key(scope);
    prototype.set_private(scope, key, mark);
}

/// Set in an isolate that has marked an object itself (a key, a form) and not
/// only the prototypes of its classes.
struct MarkedInstances;

/// What lets the serializer pass over a plain object after one look at its
/// prototype. Each private symbol read is a call into V8, and a value can hold
/// thousands of objects. Absent once the isolate marked an object itself: that
/// one can be given the prototype of a plain object.
fn plain_prototype<'s>(scope: &mut v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Value>> {
    if scope.get_slot::<MarkedInstances>().is_some() {
        return None;
    }
    v8::Object::new(scope).get_prototype(scope)
}

fn is_plain(
    scope: &mut v8::PinScope,
    plain: Option<v8::Local<v8::Value>>,
    object: v8::Local<v8::Object>,
) -> bool {
    plain.is_some_and(|plain| object.get_prototype(scope).is_some_and(|its| its == plain))
}

/// The refusal that applies to `object`, found by looking at the object and
/// then at each prototype above it. A proxy is never asked: it would run the
/// script's trap, and it ends the walk.
fn host_type_refusal<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    key: v8::Local<v8::Private>,
    object: v8::Local<'s, v8::Object>,
) -> Option<v8::Local<'s, v8::String>> {
    let mut current: v8::Local<v8::Value> = object.into();
    while let Ok(candidate) = v8::Local::<v8::Object>::try_from(current) {
        if candidate.is_proxy() {
            return None;
        }
        if let Some(mark) = candidate.get_private(scope, key) {
            if let Ok(message) = v8::Local::<v8::String>::try_from(mark) {
                return Some(message);
            }
            if mark.is_false() {
                return None;
            }
        }
        current = candidate.get_prototype(scope)?;
    }
    None
}

/// The private symbol under which the harness records, on the prototype of a
/// class `structuredClone` knows, how its instances are written: a function
/// that returns what to write, or `null` for a class that cannot be cloned.
/// Like [`host_type_key`], it is out of reach of a script, so no script can
/// make another class look like one of these or take a serializer out.
fn clone_host_key<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Private> {
    let name = v8::String::new(scope, "celld#cloneHost").unwrap();
    v8::Private::for_api(scope, Some(name))
}

/// `__clone_host(prototype, mark)`: `mark` is the serializer function of the
/// class, `null` if its instances cannot be cloned, or `false` for a prototype
/// that ends the search. Called by the harness while it loads.
pub(super) fn op_clone_host(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let mark = args.get(1);
    let (Ok(prototype), true) = (
        args.get(0).try_cast::<v8::Object>(),
        mark.is_function() || mark.is_null() || mark.is_false(),
    ) else {
        let message =
            v8::String::new(scope, "__clone_host expects a prototype and a mark").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    let key = clone_host_key(scope);
    prototype.set_private(scope, key, mark);
}

/// The mark of `object` or of the first prototype above it that has one: a
/// function, or `null`. None for any other object, and for a proxy, which is
/// never asked.
fn clone_host_mark<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    key: v8::Local<v8::Private>,
    object: v8::Local<'s, v8::Object>,
) -> Option<v8::Local<'s, v8::Value>> {
    let mut current: v8::Local<v8::Value> = object.into();
    while let Ok(candidate) = v8::Local::<v8::Object>::try_from(current) {
        if candidate.is_proxy() {
            return None;
        }
        if let Some(mark) = candidate.get_private(scope, key) {
            if mark.is_function() || mark.is_null() {
                return Some(mark);
            }
            if mark.is_false() {
                return None;
            }
        }
        current = candidate.get_prototype(scope)?;
    }
    None
}

/// Throws the `DataCloneError` the realm's `DOMException` makes, as workerd
/// does for what it cannot store. The constructor is the harness's own, read
/// through `internal_value`: a Worker that replaces `globalThis.DOMException`
/// must not get a call inside the serializer.
fn throw_data_clone_error(scope: &mut v8::PinScope, message: v8::Local<v8::String>) {
    let exception = super::internal_value(scope, "__primDOMException")
        .and_then(|constructor| v8::Local::<v8::Function>::try_from(constructor).ok())
        .and_then(|constructor| {
            let name = v8::String::new(scope, "DataCloneError")?;
            constructor
                .new_instance(scope, &[message.into(), name.into()])
                .map(Into::into)
        })
        .unwrap_or_else(|| v8::Exception::type_error(scope, message));
    scope.throw_exception(exception);
}

struct StorageValueDelegate;

/// The serializer's side: a refused class is found through `key`, which is
/// looked up once per value, not once per object.
struct StorageSerializer<'a> {
    key: v8::Local<'a, v8::Private>,
    plain: Option<v8::Local<'a, v8::Value>>,
}

impl v8::ValueSerializerImpl for StorageSerializer<'_> {
    fn throw_data_clone_error(&self, scope: &mut v8::PinScope, message: v8::Local<v8::String>) {
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
    }

    fn has_custom_host_object(&self, _isolate: &v8::Isolate) -> bool {
        true
    }

    /// An object the runtime owns keeps its state out of reach of the
    /// serializer, which would write it as an empty object. It is refused
    /// instead, and nothing else is: any other object is serialized as it was.
    fn is_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        object: v8::Local<'s, v8::Object>,
    ) -> Option<bool> {
        if is_plain(scope, self.plain, object) {
            return Some(false);
        }
        match host_type_refusal(scope, self.key, object) {
            Some(message) => {
                throw_data_clone_error(scope, message);
                None
            }
            None => Some(false),
        }
    }
}

impl v8::ValueDeserializerImpl for StorageValueDelegate {}

#[derive(Clone)]
struct TransientCloneDelegate<'a> {
    wasm_modules: std::rc::Rc<RefCell<Vec<v8::CompiledWasmModule>>>,
    shared_buffers: std::rc::Rc<RefCell<Vec<v8::SharedRef<v8::BackingStore>>>>,
    clone_host_key: v8::Local<'a, v8::Private>,
    plain: Option<v8::Local<'a, v8::Value>>,
    deserializers: Option<v8::Local<'a, v8::Object>>,
}

impl v8::ValueSerializerImpl for TransientCloneDelegate<'_> {
    fn throw_data_clone_error(&self, scope: &mut v8::PinScope, message: v8::Local<v8::String>) {
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
    }

    fn get_shared_array_buffer_id<'s>(
        &self,
        _scope: &mut v8::PinScope<'s, '_>,
        buffer: v8::Local<'s, v8::SharedArrayBuffer>,
    ) -> Option<u32> {
        let mut buffers = self.shared_buffers.borrow_mut();
        let id = u32::try_from(buffers.len()).ok()?;
        buffers.push(v8::SharedArrayBuffer::get_backing_store(&buffer));
        Some(id)
    }

    fn get_wasm_module_transfer_id(
        &self,
        _scope: &mut v8::PinScope<'_, '_>,
        module: v8::Local<v8::WasmModuleObject>,
    ) -> Option<u32> {
        let mut modules = self.wasm_modules.borrow_mut();
        let id = u32::try_from(modules.len()).ok()?;
        modules.push(module.get_compiled_module());
        Some(id)
    }

    fn has_custom_host_object(&self, _isolate: &v8::Isolate) -> bool {
        true
    }

    fn is_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        object: v8::Local<'s, v8::Object>,
    ) -> Option<bool> {
        Some(
            !is_plain(scope, self.plain, object)
                && clone_host_mark(scope, self.clone_host_key, object).is_some(),
        )
    }

    fn write_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        object: v8::Local<'s, v8::Object>,
        serializer: &dyn v8::ValueSerializerHelper,
    ) -> Option<bool> {
        let value = clone_host_mark(scope, self.clone_host_key, object)?;
        let Ok(serialize) = value.try_cast::<v8::Function>() else {
            let message = v8::String::new(scope, "Unsupported object type").unwrap();
            self.throw_data_clone_error(scope, message);
            return None;
        };
        let data = serialize.call(scope, object.into(), &[])?;
        serializer.write_uint32(u32::MAX);
        serializer.write_value(scope.get_current_context(), data)
    }
}

impl v8::ValueDeserializerImpl for TransientCloneDelegate<'_> {
    fn read_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        deserializer: &dyn v8::ValueDeserializerHelper,
    ) -> Option<v8::Local<'s, v8::Object>> {
        let mut tag = 0;
        if !deserializer.read_uint32(&mut tag) || tag != u32::MAX {
            return None;
        }
        let data = deserializer.read_value(scope.get_current_context())?;
        let object = data.to_object(scope)?;
        let key = v8::String::new(scope, "type").unwrap();
        let clone_type = object.get(scope, key.into())?;
        let revive = self.deserializers?.get(scope, clone_type)?;
        let Ok(revive) = revive.try_cast::<v8::Function>() else {
            let message = v8::String::new(scope, "Unsupported clone data type").unwrap();
            scope.throw_exception(v8::Exception::error(scope, message));
            return None;
        };
        let receiver = v8::null(scope).into();
        let allow = std::pin::pin!(v8::AllowJavascriptExecutionScope::new(scope));
        let scope = &mut allow.init();
        revive.call(scope, receiver, &[data])?.to_object(scope)
    }

    fn get_shared_array_buffer_from_id<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        id: u32,
    ) -> Option<v8::Local<'s, v8::SharedArrayBuffer>> {
        let buffers = self.shared_buffers.borrow();
        let backing_store = buffers.get(id as usize)?.clone();
        Some(v8::SharedArrayBuffer::with_backing_store(
            scope,
            &backing_store,
        ))
    }

    fn get_wasm_module_from_id<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        id: u32,
    ) -> Option<v8::Local<'s, v8::WasmModuleObject>> {
        let modules = self.wasm_modules.borrow();
        v8::WasmModuleObject::from_compiled_module(scope, modules.get(id as usize)?)
    }
}

fn serialize_storage_value(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> Option<Vec<u8>> {
    serialize_with_trailer(scope, value, None)
}

/// `trailer`, when there is one, is a second value of the same clone, so it can
/// name objects of the first by identity. A reader that does not know of it
/// stops after the first value.
fn serialize_with_trailer(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
    trailer: Option<v8::Local<v8::Value>>,
) -> Option<Vec<u8>> {
    let context = scope.get_current_context();
    let key = host_type_key(scope);
    let plain = plain_prototype(scope);
    let serializer = v8::ValueSerializer::new(scope, Box::new(StorageSerializer { key, plain }));
    serializer.write_header();
    if !serializer.write_value(context, value).unwrap_or(false) {
        return None;
    }
    if let Some(trailer) = trailer {
        if !serializer.write_value(context, trailer).unwrap_or(false) {
            return None;
        }
    }
    let mut bytes = serializer.release();
    // Workerd pins persisted actor values to V8 wire version 15 so rolling
    // upgrades remain readable by older processes. V8 150 writes version 16;
    // for Cells' supported (sub-4GiB) ArrayBuffers its varint encoding is
    // byte-compatible, so retain the Workerd on-disk version tag.
    if bytes.starts_with(&[0xff, 0x10]) {
        bytes[1] = 0x0f;
    }
    Some(bytes)
}

pub(super) fn deserialize_storage_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::StoredValue,
) -> Option<v8::Local<'s, v8::Value>> {
    match value {
        storage::StoredValue::LegacyJson(json) => {
            let json = string_or_throw(scope, &json)?;
            v8::json::parse(scope, json)
        }
        storage::StoredValue::V8(bytes) => {
            let context = scope.get_current_context();
            let deserializer =
                v8::ValueDeserializer::new(scope, Box::new(StorageValueDelegate), &bytes);
            deserializer.set_supports_legacy_wire_format(true);
            if !deserializer.read_header(context).unwrap_or(false) {
                return None;
            }
            deserializer.read_value(context)
        }
    }
}

/// Whether anything follows the first value of `bytes`.
fn has_bytes_after_value(scope: &mut v8::PinScope, bytes: &[u8]) -> bool {
    let context = scope.get_current_context();
    let deserializer = v8::ValueDeserializer::new(scope, Box::new(StorageValueDelegate), bytes);
    deserializer.set_supports_legacy_wire_format(true);
    deserializer.read_header(context).unwrap_or(false)
        && deserializer.read_value(context).is_some()
        && deserializer.read_raw_bytes(1).is_some()
}

/// Decode a value and the trailer behind it as `[value, trailer]`. The trailer
/// is undefined in what an older version wrote, which has nothing behind the
/// value, and null when something is there that cannot be read as a value: a
/// list that is damaged is not the absence of one.
fn deserialize_with_trailer<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
) -> Option<(v8::Local<'s, v8::Value>, v8::Local<'s, v8::Value>)> {
    let context = scope.get_current_context();
    let deserializer = v8::ValueDeserializer::new(scope, Box::new(StorageValueDelegate), bytes);
    deserializer.set_supports_legacy_wire_format(true);
    if !deserializer.read_header(context).unwrap_or(false) {
        return None;
    }
    let value = deserializer.read_value(context)?;
    // Nothing behind the value is an error of the reader, not of the message.
    v8::tc_scope!(let tc, scope);
    let trailer = deserializer.read_value(context);
    tc.reset();
    let trailer = match trailer {
        Some(trailer) => trailer,
        None if has_bytes_after_value(tc, bytes) => v8::null(tc).into(),
        None => v8::undefined(tc).into(),
    };
    Some((value, trailer))
}

/// First byte of a stored-stub row: a durable stub marker tree follows
/// as an ordinary V8 clone. Plain rows keep V8's own 0xff prefix, so
/// the tag branch never runs for them.
const STORED_STUB_TAG: u8 = 0x01;

fn wrap_stored<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    sentinel: v8::Local<v8::Value>,
    value: v8::Local<v8::Value>,
) -> v8::Local<'s, v8::Value> {
    // Built with its elements, not filled by index: an index store would run
    // a setter that a script put on `Array.prototype` and hand it the value.
    v8::Array::new_with_elements(scope, &[sentinel, value]).into()
}

/// Decode one stored row for JS. A stub-tagged row comes back as
/// `[sentinel, tree]` (plus `true`), which only the storage wrapper —
/// holder of the closure-private sentinel — turns back into live stubs.
fn deserialize_stored<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::StoredValue,
    sentinel: v8::Local<v8::Value>,
) -> Option<(v8::Local<'s, v8::Value>, bool)> {
    match value {
        storage::StoredValue::V8(bytes) if bytes.first() == Some(&STORED_STUB_TAG) => {
            let (tree, trailer) = deserialize_with_trailer(scope, &bytes[1..])?;
            let wrapped = v8::Array::new_with_elements(scope, &[sentinel, tree, trailer]);
            Some((wrapped.into(), true))
        }
        value => deserialize_storage_value(scope, value).map(|value| (value, false)),
    }
}

/// `__sc_encode(value)` -> Uint8Array: V8 structured clone, sharing the
/// storage serializer (same delegate, same pinned wire version). The RPC
/// marshalling seam — a failed clone leaves the delegate's throw pending.
pub(super) fn op_sc_encode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let trailer = Some(args.get(1)).filter(|trailer| !trailer.is_undefined());
    let Some(bytes) = serialize_with_trailer(scope, args.get(0), trailer) else {
        return;
    };
    // A refused encode throws and answers nothing: the RPC caller must not
    // receive an empty payload in place of the clone.
    if let Some(value) = bytes_value_or_throw(scope, bytes) {
        rv.set(value);
    }
}

/// `__sc_decode(bytes)` -> value: inverse of `__sc_encode`.
pub(super) fn op_sc_decode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(bytes) = view_bytes(args.get(0)) else {
        let message = v8::String::new(scope, "__sc_decode expects bytes").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    let value = if args.get(1).is_true() {
        deserialize_with_trailer(scope, &bytes)
            .map(|(value, trailer)| wrap_stored(scope, value, trailer))
    } else {
        deserialize_storage_value(scope, storage::StoredValue::V8(bytes))
    };
    match value {
        Some(value) => rv.set(value),
        None => throw_storage_error(scope, "rpc", "corrupt clone payload"),
    }
}

/// Clone one value inside the current isolate. Unlike the persisted storage
/// codec, this transient path can retain compiled WebAssembly modules and
/// shared backing stores between its serializer and deserializer.
pub(super) fn op_structured_clone(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let scope = &mut tc.init();
    let context = scope.get_current_context();
    let Ok(deserializers) = args.get(1).try_cast::<v8::Object>() else {
        let message = v8::String::new(scope, "structured clone deserializers are invalid").unwrap();
        scope.throw_exception(v8::Exception::type_error(scope, message));
        return;
    };
    let delegate = TransientCloneDelegate {
        wasm_modules: Default::default(),
        shared_buffers: Default::default(),
        clone_host_key: clone_host_key(scope),
        plain: plain_prototype(scope),
        deserializers: None,
    };
    let bytes = {
        let serializer = v8::ValueSerializer::new(scope, Box::new(delegate.clone()));
        serializer.write_header();
        if !serializer
            .write_value(context, args.get(0))
            .unwrap_or(false)
        {
            if !scope.has_caught() {
                let message =
                    v8::String::new(scope, "structured clone serialization failed").unwrap();
                let exception = v8::Exception::type_error(scope, message);
                scope.throw_exception(exception);
            }
            scope.rethrow();
            return;
        }
        serializer.release()
    };
    let deserializer = v8::ValueDeserializer::new(
        scope,
        Box::new(TransientCloneDelegate {
            deserializers: Some(deserializers),
            ..delegate
        }),
        &bytes,
    );
    if !deserializer.read_header(context).unwrap_or(false) {
        if !scope.has_caught() {
            let message = v8::String::new(scope, "structured clone header is invalid").unwrap();
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
        }
        scope.rethrow();
        return;
    }
    let Some(value) = deserializer.read_value(context) else {
        if !scope.has_caught() {
            let message =
                v8::String::new(scope, "structured clone deserialization failed").unwrap();
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
        }
        scope.rethrow();
        return;
    };
    rv.set(value);
}

fn storage_string_array(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> std::result::Result<Vec<String>, &'static str> {
    let array = v8::Local::<v8::Array>::try_from(value).map_err(|_| "keys must be an array")?;
    let mut keys = Vec::with_capacity(array.length() as usize);
    for index in 0..array.length() {
        let value = array.get_index(scope, index).ok_or("missing key")?;
        keys.push(value.to_rust_string_lossy(scope));
    }
    Ok(keys)
}

/// The `bool` reports whether any entry was a stored-stub row, so the
/// caller wraps the whole map only then — plain maps cross unwrapped and
/// the JS side never walks them.
fn storage_entries_map<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    entries: Vec<(String, storage::StoredValue)>,
    sentinel: v8::Local<v8::Value>,
) -> Option<(v8::Local<'s, v8::Map>, bool)> {
    let map = v8::Map::new(scope);
    let mut any_tagged = false;
    for (key, value) in entries {
        let key = string_or_throw(scope, &key)?;
        let (value, tagged) = deserialize_stored(scope, value, sentinel)?;
        any_tagged |= tagged;
        map.set(scope, key.into(), value)?;
    }
    Some((map, any_tagged))
}

pub(super) fn throw_storage_error(
    scope: &mut v8::PinScope,
    operation: &str,
    error: impl std::fmt::Display,
) {
    let message = message_string(scope, &format!("storage.{operation}: {error}"));
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}
pub(super) fn op_storage_delete_all(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let delete_alarm = args.get(1).boolean_value(scope);
    if let Err(error) = storage::delete_all_with_alarm(&cell, delete_alarm) {
        let message = message_string(scope, &format!("deleteAll: {error}"));
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    }
}
