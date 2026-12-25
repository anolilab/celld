//! The tables behind a stub are not reachable through the collection
//! prototypes, whose methods application code can replace.

use super::harness::Server;

#[derive(serde::Deserialize)]
struct Report {
    #[serde(rename = "objectStubLeaked")]
    object_stub_leaked: bool,
    #[serde(rename = "rpcStubLeaked")]
    rpc_stub_leaked: bool,
    #[serde(rename = "entriesLeaked")]
    entries_leaked: bool,
    hello: String,
}

#[tokio::test]
async fn patched_collection_prototypes_do_not_see_the_stub_tables() {
    let server = Server::start("stub-tables", &[]).await;
    let report: Report = server.get_json("/").await;
    assert!(!report.object_stub_leaked, "the object stub table leaked");
    assert!(!report.rpc_stub_leaked, "the RPC stub table leaked");
    assert!(!report.entries_leaked, "a table of stub entries leaked");
    assert_eq!(report.hello, "hi", "stubs still work");
}
