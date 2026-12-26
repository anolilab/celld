//! `meta` of a D1 result: `changes` is the number of rows the statement itself
//! changed, and `timings` carries the statement's duration under the name D1
//! documents for it.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn changes_counts_what_the_statement_changed_and_timings_is_there() {
    let server = Server::start("d1-meta", &[]).await;
    let out: Value = server.get_json("/").await;
    for (statement, changes) in [
        ("create", 0),
        ("insertTwo", 2),
        ("updateNone", 0),
        ("updateOne", 1),
        ("createAgain", 0),
        ("deleteAll", 2),
        ("select", 0),
    ] {
        assert_eq!(out[statement]["changes"], json!(changes), "{statement}");
        assert_eq!(
            out[statement]["timings"]["sql_duration_ms"], out[statement]["duration"],
            "{statement}"
        );
    }
    assert_eq!(out["create"]["changed_db"], json!(true));
    assert_eq!(out["updateNone"]["changed_db"], json!(false));
}
