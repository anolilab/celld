//! The tables behind a stub are not reachable through the collection
//! prototypes, and what the harness appends to arrays or reads from its own
//! records does not pass through the prototypes of arrays and objects, whose
//! methods and properties application code can replace.

use super::harness::Server;

#[derive(serde::Deserialize)]
struct Report {
    #[serde(rename = "objectStubLeaked")]
    object_stub_leaked: bool,
    #[serde(rename = "rpcStubLeaked")]
    rpc_stub_leaked: bool,
    #[serde(rename = "entriesLeaked")]
    entries_leaked: bool,
    #[serde(rename = "valuesLeaked")]
    values_leaked: bool,
    #[serde(rename = "markersLeaked")]
    markers_leaked: bool,
    #[serde(rename = "instanceLeaked")]
    instance_leaked: bool,
    #[serde(rename = "socketsLeaked")]
    sockets_leaked: bool,
    hello: String,
}

#[tokio::test]
async fn patched_collection_prototypes_do_not_see_the_stub_tables() {
    let server = Server::start("stub-tables", &[]).await;
    let report: Report = server.get_json("/").await;
    assert!(!report.object_stub_leaked, "the object stub table leaked");
    assert!(!report.rpc_stub_leaked, "the RPC stub table leaked");
    assert!(!report.entries_leaked, "a table of stub entries leaked");
    assert!(
        !report.values_leaked,
        "a stub, an entry or a record reached Worker code through a prototype"
    );
    assert!(
        !report.markers_leaked,
        "a marker the runtime wrote reached Worker code through a prototype"
    );
    assert!(
        !report.instance_leaked,
        "the instance of a callee was handed to a function a script replaced"
    );
    assert!(
        !report.sockets_leaked,
        "the table of the sockets of the isolate was handed to a method a script replaced"
    );
    assert_eq!(report.hello, "hi", "stubs still work");
}
