//! What a KV binding refuses, and how it says so: a name that cannot be a key
//! and a type that is not one are a `TypeError`, and what a namespace itself
//! answers with a status is `KV <OP> failed: <status> <text>`, with the texts
//! Cloudflare's service uses.

use serde_json::{json, Value};

use super::harness::Server;

fn refused(name: &str, message: &str) -> Value {
    json!({ "ok": false, "name": name, "message": message })
}

#[tokio::test]
async fn key_names_and_response_types_are_refused_as_workerd_does() {
    let server = Server::start("kv-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    for call in ["get", "put", "delete", "getWithMetadata", "getBulk"] {
        assert_eq!(
            out[format!("{call} empty")],
            refused("TypeError", "Key name cannot be empty."),
            "{call}"
        );
        assert_eq!(
            out[format!("{call} dot")],
            refused("TypeError", "\".\" is not allowed as a key name."),
            "{call}"
        );
        assert_eq!(
            out[format!("{call} dotdot")],
            refused("TypeError", "\"..\" is not allowed as a key name."),
            "{call}"
        );
    }
    // A name that only holds dots is another matter.
    assert_eq!(
        out["dots in a longer name"],
        json!({ "ok": true, "value": ["1", "2", "3"] })
    );
    let unknown = "Unknown response type. Possible types are \"text\", \"arrayBuffer\", \"json\", and \"stream\".";
    for label in ["get type bogus", "get type number", "get type object bogus"] {
        assert_eq!(out[label], refused("TypeError", unknown), "{label}");
    }
    assert_eq!(out["get type text"], json!({ "ok": true, "value": "1" }));
    assert_eq!(out["get type object"], json!({ "ok": true, "value": 1 }));
}

#[tokio::test]
async fn a_namespace_refuses_with_its_status_and_text() {
    let server = Server::start("kv-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    let long = "UTF-8 encoded length of 513 exceeds key length limit of 512.";
    assert_eq!(
        out["get longKey"],
        refused("Error", &format!("KV GET failed: 414 {long}"))
    );
    assert_eq!(
        out["put longKey"],
        refused("Error", &format!("KV PUT failed: 414 {long}"))
    );
    assert_eq!(
        out["delete longKey"],
        refused("Error", &format!("KV DELETE failed: 414 {long}"))
    );
    assert_eq!(
        out["getBulk longKey"],
        refused("Error", &format!("KV GET_BULK failed: 414 {long}"))
    );

    assert_eq!(
        out["ttl 59"],
        refused(
            "Error",
            "KV PUT failed: 400 Invalid expiration_ttl of 59. Expiration TTL must be at least 60."
        )
    );
    assert_eq!(out["ttl 60"], json!({ "ok": true }));
    assert_eq!(
        out["expiration in 30 s"]["message"]
            .as_str()
            .map(|m| m.contains("Expiration times must be at least 60 seconds in the future.")),
        Some(true),
        "{}",
        out["expiration in 30 s"]
    );
    for label in ["expiration past", "expiration now"] {
        let message = out[label]["message"].as_str().unwrap_or_default();
        assert!(
            message.starts_with("KV PUT failed: 400 Invalid expiration of ")
                && message.ends_with(
                    "Please specify integer greater than the current number of seconds since the UNIX epoch."
                ),
            "{label}: {message}"
        );
    }
    assert_eq!(out["expiration in 120 s"], json!({ "ok": true }));

    assert_eq!(
        out["list limit 1001"],
        refused(
            "Error",
            "KV GET failed: 400 Invalid key_count_limit of 1001. Please specify an integer less than 1000."
        )
    );
    assert_eq!(out["list limit 1000"], json!({ "ok": true, "value": true }));
    assert_eq!(out["list limit 1"], json!({ "ok": true, "value": 1 }));
    assert_eq!(
        out["list bad cursor"],
        refused("Error", "KV GET failed: 400 Invalid cursor.")
    );
}

#[tokio::test]
async fn a_bulk_read_answers_null_for_a_key_that_is_not_there() {
    let server = Server::start("kv-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    assert_eq!(
        out["bulk metadata"],
        json!({ "ok": true, "value": [
            ["with", { "value": "v", "metadata": { "n": 1 } }],
            ["absent", null],
        ] })
    );
    assert_eq!(
        out["bulk get"],
        json!({ "ok": true, "value": [["with", "v"], ["absent", null]] })
    );
}
