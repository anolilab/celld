//! The runtime marks what it sends over RPC and into storage with keys of its
//! own. A key that a script wrote and that spells one of them would be taken
//! for the runtime's when the value is read back, so a value that has to be
//! rewritten on its way is refused when one of its objects carries such a key.
//! A value that is plain data all through is not rewritten and keeps every key.

use serde_json::{json, Value};

use super::harness::Server;

const KEYS: [&str; 11] = [
    "__celld$stub",
    "__celld$svc",
    "__celld$do",
    "__celld$hdr",
    "__celld$blob",
    "__celld$req",
    "__celld$res",
    "__celld$rs",
    "__celld$ws",
    "__celld$sig",
    "__celld$disp",
];

#[tokio::test]
async fn a_value_that_is_rewritten_on_its_way_refuses_a_reserved_key() {
    let server = Server::start("reserved-keys", &[]).await;
    let out: Value = server.get_json("/").await;
    for key in KEYS {
        let result = &out[key];
        for place in [
            "argument.top",
            "argument.nested",
            "argument.inArray",
            "argument.onArray",
            "reply",
            "storage.top",
            "storage.nested",
            "storage.inArray",
            "storage.onArray",
        ] {
            assert_eq!(result[place], "DataCloneError", "{key} {place}: {out:#}");
        }
    }
    // A refused store left nothing behind.
    assert_eq!(out["left"], Value::Null, "{out:#}");
}

#[tokio::test]
async fn a_value_that_is_plain_data_keeps_a_reserved_key() {
    let server = Server::start("reserved-keys", &[]).await;
    let out: Value = server.get_json("/").await;
    for key in KEYS {
        assert_eq!(
            out[key]["plain"],
            json!({ key: "kept", "also": [1, 2] }),
            "{key}: {out:#}"
        );
    }
    assert_eq!(
        out["ordinary"],
        json!([[1, { "b": 2 }], "function"]),
        "{out:#}"
    );
}
