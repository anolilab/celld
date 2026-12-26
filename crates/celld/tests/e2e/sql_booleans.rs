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
    for affinity in ["none", "INTEGER", "REAL", "TEXT", "NUMERIC"] {
        assert_eq!(
            out["rewritten"][affinity],
            json!({
                "done": ["true", "false", "null", "7"],
                "byBoolean": [1],
                "bare": [4],
            }),
            "{affinity}: {out}"
        );
    }
}

/// What a statement does with a boolean that is text, as workerd answers it: a
/// column or a constraint that wants a number refuses it, and `CASE WHEN ?` with
/// `true` is false, since the text `'true'` is not a number.
#[tokio::test]
async fn statements_that_wanted_a_number_are_refused_or_answer_otherwise() {
    let server = Server::start("sql-booleans", &[]).await;
    let out: Value = server.get_json("/refused").await;
    for refused in [
        "strictInt",
        "strictInteger",
        "strictReal",
        "strictBlob",
        "primaryKey",
        "checkInList",
    ] {
        assert_eq!(out[refused], json!("refused"), "{refused}");
    }
    for stored in ["strictText", "strictAny"] {
        assert_eq!(out[stored], json!("stored"), "{stored}");
    }
    assert_eq!(out["caseWhen"], json!([{ "t": "no", "f": "no" }]));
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
