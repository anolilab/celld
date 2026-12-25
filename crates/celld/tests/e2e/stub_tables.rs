//! The tables behind a stub are not reachable through `WeakMap.prototype`,
//! which application code can replace.

use super::harness::Server;

#[derive(serde::Deserialize)]
struct Report {
    #[serde(rename = "objectStubLeaked")]
    object_stub_leaked: bool,
    #[serde(rename = "rpcStubLeaked")]
    rpc_stub_leaked: bool,
    hello: String,
}

#[tokio::test]
async fn a_patched_weakmap_prototype_does_not_see_the_stub_tables() {
    let server = Server::start("stub-tables", &[]).await;
    let report: Report = server.get_json("/").await;
    assert!(!report.object_stub_leaked, "the object stub table leaked");
    assert!(!report.rpc_stub_leaked, "the RPC stub table leaked");
    assert_eq!(report.hello, "hi", "stubs still work");
}
