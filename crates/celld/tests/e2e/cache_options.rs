//! `match()` and `delete()` on a cache refuse the `CacheQueryOptions` fields that
//! workerd does not implement, and take the rest.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn ignore_search_and_ignore_vary_are_refused_as_workerd_refuses_them() {
    let server = Server::start("cache-options", &[]).await;
    let out: Value = server.get_json("/").await;
    for call in ["match", "delete"] {
        for (label, field) in [
            ("ignoreSearch", "ignoreSearch"),
            ("ignoreSearch false", "ignoreSearch"),
            ("ignoreVary", "ignoreVary"),
            ("ignoreVary false", "ignoreVary"),
        ] {
            assert_eq!(
                out[format!("{call} {label}")],
                json!({
                    "ok": false,
                    "name": "Error",
                    "message": format!("The '{field}' field on 'CacheQueryOptions' is not implemented."),
                }),
                "{call} {label}"
            );
        }
        for label in [
            "none",
            "null",
            "empty",
            "ignoreMethod",
            "ignoreSearch undefined",
        ] {
            assert_eq!(
                out[format!("{call} {label}")]["ok"],
                json!(true),
                "{call} {label}"
            );
        }
    }
}
