//! The module of a Worker loads with the stack a request has: building the
//! first generation does not run inside the node's main future.

use super::harness::Server;
use serde_json::Value;

#[tokio::test]
async fn a_module_recurses_nearly_as_deep_at_load_as_in_a_request() {
    let server = Server::start("boot-stack", &[]).await;
    let depths: Value = server.get_json("/depth").await;
    let at_load = depths["atModuleScope"].as_u64().expect("module depth");
    let in_request = depths["inRequest"].as_u64().expect("request depth");
    assert!(
        at_load * 2 >= in_request,
        "the module recursed {at_load} frames deep and a request {in_request}: building the first generation runs on a thread whose stack is mostly used"
    );
    assert_eq!(depths["crypto"], "function", "node:crypto did not load");
}
