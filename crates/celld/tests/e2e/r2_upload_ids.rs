//! The id of a multipart upload is not a count: the ids of uploads made one
//! after the other are unrelated numbers, and an upload still completes by the
//! id it was given.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn the_ids_of_multipart_uploads_are_not_a_count() {
    let server = Server::start("r2-upload-ids", &[]).await;
    let ids: Vec<String> = server.get_json("/ids").await;
    let numbers: Vec<u64> = ids
        .iter()
        .map(|id| id.parse().expect("an upload id is a number"))
        .collect();
    let mut distinct = numbers.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), numbers.len(), "{ids:?}");
    // A counter gives each upload the id after the last one's.
    let steps: Vec<i128> = numbers
        .windows(2)
        .map(|pair| i128::from(pair[1]) - i128::from(pair[0]))
        .collect();
    assert!(steps.iter().any(|step| *step != 1), "{ids:?}");
    assert!(numbers.iter().all(|id| *id > 1_000_000), "{ids:?}");
}

#[tokio::test]
async fn an_upload_completes_by_the_id_it_was_given() {
    let server = Server::start("r2-upload-ids", &[]).await;
    let out: Value = server.get_json("/round-trip").await;
    assert_eq!(out, json!({ "size": 3 }));
}
