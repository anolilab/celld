//! A boolean bound in Durable Object SQL is the integer 1 or 0, as it has
//! always been, unless the `sql_boolean_text` flag asks for what workerd stores:
//! the text `'true'` or `'false'`.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn a_boolean_is_an_integer_without_the_flag() {
    let server = Server::start("sql-booleans", &[]).await;
    let out: Value = server.get_json("/").await;
    assert_eq!(
        out["types"],
        json!([
            { "id": 1, "type": "integer", "flag": 1 },
            { "id": 2, "type": "integer", "flag": 0 },
        ])
    );
    assert_eq!(out["whereOne"], json!([{ "id": 1 }]));
    assert_eq!(out["whereText"], json!([]));
    assert_eq!(out["whereBind"], json!([{ "id": 1 }]));
    assert_eq!(
        out["selectBound"],
        json!([{ "t": 1, "f": 0, "ty": "integer" }])
    );
}

#[tokio::test]
async fn a_boolean_is_text_with_the_flag_as_in_workerd() {
    let server = Server::start("sql-booleans-text", &[]).await;
    let out: Value = server.get_json("/").await;
    // The values workerd 1.20261117.1 answers for these queries.
    assert_eq!(
        out["types"],
        json!([
            { "id": 1, "type": "text", "flag": "true" },
            { "id": 2, "type": "text", "flag": "false" },
        ])
    );
    assert_eq!(out["whereText"], json!([{ "id": 1 }]));
    assert_eq!(out["whereOne"], json!([]));
    assert_eq!(out["whereBind"], json!([{ "id": 1 }]));
    assert_eq!(
        out["selectBound"],
        json!([{ "t": "true", "f": "false", "ty": "text" }])
    );
}
