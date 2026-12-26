//! What an R2 binding refuses, and how it says so, in the codes and texts that
//! Cloudflare documents for R2: `10020` for a name that is not valid, `10022`
//! for a page bound, `10012` for metadata that is too large and `10039` for a
//! range that cannot be served. A listing's cursor is an opaque token.

use serde_json::{json, Value};

use super::harness::Server;

fn refused(message: &str) -> Value {
    json!({ "ok": false, "name": "Error", "message": message })
}

fn type_error(message: &str) -> Value {
    json!({ "ok": false, "name": "TypeError", "message": message })
}

#[tokio::test]
async fn a_dot_segment_is_not_an_object_name() {
    let server = Server::start("r2-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    for label in [
        "dot",
        "dotdot",
        "dir dot",
        "dir dotdot",
        "leading dot segment",
        "trailing dotdot",
    ] {
        for method in ["put", "get", "head", "delete"] {
            assert_eq!(
                out[format!("{method} {label}")],
                refused(&format!(
                    "{method}: The specified object name is not valid. (10020)"
                )),
                "{method} {label}"
            );
        }
    }
    assert_eq!(
        out["delete many dots"],
        refused("delete: The specified object name is not valid. (10020)")
    );
    assert_eq!(
        out["multipart dots"],
        refused("createMultipartUpload: The specified object name is not valid. (10020)")
    );
    // Names that only hold dots are names.
    for label in ["dots in a name", "hidden", "trailing dot"] {
        assert_eq!(out[format!("put {label}")]["ok"], json!(true), "{label}");
    }
}

#[tokio::test]
async fn a_page_bound_is_one_to_one_thousand_and_minus_one_is_the_default() {
    let server = Server::start("r2-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    let max_keys = refused("list: MaxKeys params must be positive integer <= 1000. (10022)");
    for label in [
        "number 0",
        "number -2",
        "number 1001",
        "number NaN",
        "string x",
        "object null",
    ] {
        assert_eq!(
            out[format!("list limit {label}")],
            max_keys,
            "limit {label}"
        );
    }
    let all = ["l/1", "l/2", "l/3"];
    for label in ["number -1", "number 1000", "string 5"] {
        let page = &out[format!("list limit {label}")];
        assert_eq!(page["value"]["keys"], json!(all), "limit {label}");
        assert_eq!(page["value"]["truncated"], json!(false), "limit {label}");
    }
    for (label, count) in [("number 1", 1), ("number 1.5", 1), ("number 2", 2)] {
        let page = &out[format!("list limit {label}")];
        assert_eq!(page["value"]["keys"], json!(&all[..count]), "limit {label}");
        assert_eq!(page["value"]["truncated"], json!(true), "limit {label}");
    }
    assert_eq!(
        out["list limit number 2147483648"],
        type_error("Value out of range. Must be between -2147483648 and 2147483647 (inclusive).")
    );
}

#[tokio::test]
async fn a_cursor_is_an_opaque_token_and_anything_else_is_the_empty_page() {
    let server = Server::start("r2-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    let pages = &out["list pages"]["value"];
    assert_eq!(pages["first"], json!(["l/1", "l/2"]));
    assert_eq!(pages["truncated"], json!(true));
    assert_eq!(pages["second"], json!(["l/3"]));
    assert_eq!(pages["secondTruncated"], json!(false));
    assert_eq!(pages["plainKey"], json!(false), "the cursor is not the key");
    // A token takes the key from after the version.
    let by_hand = &out["list cursor made by hand"]["value"];
    assert_eq!(by_hand["sameCursor"], json!(true), "{by_hand}");
    assert_eq!(by_hand["keys"], json!(["l/2", "l/3"]));
    assert!(by_hand["prefix"].as_str().unwrap().ends_with("-v1."));
    let empty = json!({ "ok": true, "value": { "keys": [], "truncated": false } });
    for label in [
        "l/1",
        "l/2",
        "not a cursor",
        "celld-r2-cursor-v1.!!!",
        "xxxxxxxxxxxxxxxxxxxxxxxx",
    ] {
        assert_eq!(out[format!("list cursor {label}")], empty, "cursor {label}");
    }
    // A cursor that holds nothing is no cursor.
    for label in ["", "celld-r2-cursor-v1."] {
        let page = &out[format!("list cursor {label}")];
        let keys = page["value"]["keys"].as_array().expect("a page");
        assert!(
            keys.len() == 3 || keys.is_empty(),
            "cursor {label:?}: {page}"
        );
    }
    assert_eq!(
        out["list cursor number"],
        type_error(
            "Incorrect type for the 'cursor' field on 'ListOptions': the provided value is not of type 'string'."
        )
    );
    assert_eq!(
        out["list prefix number"],
        type_error(
            "Incorrect type for the 'prefix' field on 'ListOptions': the provided value is not of type 'string'."
        )
    );
    assert_eq!(
        out["list include not array"],
        type_error(
            "Incorrect type for the 'include' field on 'ListOptions': the provided value is not of type 'Array'."
        )
    );
}

#[tokio::test]
async fn metadata_is_capped_and_a_range_past_the_end_is_not_satisfiable() {
    let server = Server::start("r2-validation", &[]).await;
    let out: Value = server.get_json("/").await;
    assert_eq!(out["metadata 8 KiB"]["ok"], json!(true));
    assert_eq!(
        out["metadata over 8 KiB"],
        refused("put: Your metadata headers exceed the maximum allowed metadata size. (10012)")
    );
    let unsatisfiable = refused("get: The requested range is not satisfiable (10039)");
    assert_eq!(out["range offset past end"], unsatisfiable);
    assert_eq!(out["range offset at end"], unsatisfiable);
    assert_eq!(
        out["range offset last"],
        json!({ "ok": true, "value": "9" })
    );
    assert_eq!(
        out["range length past end"],
        json!({ "ok": true, "value": "56789" })
    );
    assert_eq!(out["range suffix"], json!({ "ok": true, "value": "789" }));
    assert_eq!(
        out["range suffix long"],
        json!({ "ok": true, "value": "0123456789" })
    );
}
