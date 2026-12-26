//! An object the runtime owns (a key, a stream, a request, a response) has its
//! state out of the reach of the serializer, which would write an empty object
//! for it. Storage, a queue message of content type `v8` and an RPC call to
//! another isolate refuse it with a `DataCloneError` that names the type, and
//! write nothing.

use serde_json::Value;

use super::harness::Server;

const HOSTS: [&str; 12] = [
    "keyWithoutPrototype",
    "key",
    "readable",
    "writable",
    "transform",
    "request",
    "response",
    "headers",
    "formData",
    "blob",
    "file",
    "signal",
];

/// The hosts that storage keeps, as workerd does.
const STORAGE_KEEPS: [&str; 3] = ["request", "headers", "blob"];

fn assert_refused(what: &str, outcome: &Value) {
    assert_eq!(outcome["ok"], false, "{what} must be refused: {outcome}");
    assert_eq!(outcome["name"], "DataCloneError", "{what}: {outcome}");
    let message = outcome["message"].as_str().unwrap_or_default();
    // The text names a type and does not quote the source of a function.
    assert!(
        message.contains("serializ") && !message.contains("=>"),
        "{what}: {outcome}"
    );
}

#[tokio::test]
async fn storage_refuses_an_object_the_runtime_owns_and_writes_nothing() {
    let server = Server::start("host-values", &[]).await;
    let out: Value = server.get_json("/storage").await;
    // What workerd stores is stored: headers, a blob, a request with no body.
    for host in STORAGE_KEEPS {
        for place in ["single", "nested", "batch"] {
            assert_eq!(
                out[host][place]["ok"], true,
                "storage {host} {place}: {out:#}"
            );
        }
    }
    for host in HOSTS
        .into_iter()
        .filter(|host| !STORAGE_KEEPS.contains(host))
    {
        for place in ["single", "nested", "batch"] {
            assert_refused(&format!("storage {host} {place}"), &out[host][place]);
        }
        assert_eq!(
            out[host]["written"],
            serde_json::json!([]),
            "{host}: {out:#}"
        );
    }
}

#[tokio::test]
async fn a_queue_message_refuses_an_object_the_runtime_owns() {
    let server = Server::start("host-values", &[]).await;
    let out: Value = server.get_json("/queue").await;
    for host in HOSTS {
        for place in ["single", "nested", "batch"] {
            assert_refused(&format!("queue {host} {place}"), &out[host][place]);
        }
    }
    assert_eq!(out["plain"]["ok"], true, "{out:#}");
    // Only the plain message was kept.
    assert_eq!(out["backlogCount"], 1, "{out:#}");
}

#[tokio::test]
async fn an_rpc_call_to_another_isolate_refuses_an_object_the_runtime_owns() {
    let server = Server::start("host-values", &[]).await;
    let out: Value = server.get_json("/rpc").await;
    for host in [
        "key",
        "formData",
        "headers",
        "blob",
        "request",
        "response",
        "transform",
    ] {
        assert_refused(&format!("rpc {host}"), &out[host]);
    }
    assert_eq!(out["plain"]["ok"], true, "{out:#}");
}
