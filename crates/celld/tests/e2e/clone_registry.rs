//! What `structuredClone` knows about the classes it clones, and the ones it
//! refuses, is out of reach of a script, and no code of the script's own runs
//! while a value is cloned. Values it can clone keep their content.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn a_script_cannot_find_what_structured_clone_knows_about_a_class() {
    let server = Server::start("clone-registry", &[]).await;
    let out: Value = server.get_json("/").await;
    assert_eq!(out["symbolsWithBrandName"], json!([]), "{out:#}");
    assert_eq!(out["trapsRun"], 0, "{out:#}");
}

#[tokio::test]
async fn structured_clone_keeps_what_it_clones_and_refuses_the_rest() {
    let server = Server::start("clone-registry", &[]).await;
    let out: Value = server.get_json("/").await;
    assert_eq!(
        out["blob"],
        json!({ "isBlob": true, "size": 2, "type": "text/plain", "text": "hi" }),
        "{out:#}"
    );
    assert_eq!(
        out["file"],
        json!({ "isFile": true, "name": "a.txt", "text": "hi" }),
        "{out:#}"
    );
    assert_eq!(
        out["exception"],
        json!({ "isException": true, "name": "DataError", "message": "boom" }),
        "{out:#}"
    );
    assert_eq!(
        out["plain"]["a"][1]["b"], "1970-01-01T00:00:00.000Z",
        "{out:#}"
    );
    for name in ["key", "request", "response", "headers", "url", "port"] {
        for place in ["", ".nested"] {
            assert_eq!(
                out[format!("refuses.{name}{place}")],
                "DataCloneError",
                "{name}{place}: {out:#}"
            );
        }
    }
}
