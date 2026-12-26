//! A boolean bound in Durable Object SQL is stored as the text `'true'` or
//! `'false'`, as workerd stores it, on every compatibility date, and by every
//! path to that API. D1 does not change: there `true` is 1 and `false` is 0.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn a_boolean_is_the_text_true_or_false() {
    let server = Server::start("sql-booleans", &[]).await;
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

/// Rows written before booleans were text hold 1 and 0, and a boolean does not
/// find them: the way on is to bind the number, or to rewrite the rows once.
#[tokio::test]
async fn rows_that_hold_integers_are_found_by_the_number_and_rewritten_by_one_statement() {
    let server = Server::start("sql-booleans", &[]).await;
    let out: Value = server.get_json("/migrate").await;
    assert_eq!(out["byBoolean"], json!([]));
    assert_eq!(out["byNumber"], json!([{ "id": 1 }]));
    assert_eq!(
        out["rewritten"],
        json!([
            { "id": 1, "type": "text", "flag": "true" },
            { "id": 2, "type": "text", "flag": "false" },
        ])
    );
    assert_eq!(out["byBooleanAfter"], json!([{ "id": 1 }]));
}

#[tokio::test]
async fn a_facet_binds_a_boolean_as_text() {
    let server = Server::start("facets", &[]).await;
    let out: Value = server.get_json("/flag").await;
    assert_eq!(
        out,
        json!([
            { "type": "text", "flag": "true" },
            { "type": "text", "flag": "false" },
        ])
    );
}
