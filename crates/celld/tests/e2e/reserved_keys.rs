//! The runtime marks what it sends over RPC and into storage with keys of its
//! own. A key that a script wrote and that spells one of them stays data: the
//! runtime says beside the value which objects are its markers.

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
async fn a_value_that_is_rewritten_on_its_way_keeps_a_reserved_key() {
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
            assert_eq!(result[place], "ok", "{key} {place}: {out:#}");
        }
    }
    // Forged markers that a class instance, an object with a borrowed prototype
    // or a request carries are data too: none runs a disposer or names a stub.
    assert_eq!(
        out["forged"],
        json!({ "disposed": 0, "stored": "object" }),
        "{out:#}"
    );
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
