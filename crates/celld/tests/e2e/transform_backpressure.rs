use std::collections::BTreeMap;

use super::harness::Server;

/// A `TransformStream` write waits for the readable's consumer to pull, as the
/// standard's handshake and workerd do, and every way the stream can end
/// releases the write that waits. The fixture runs each check in the isolate.
#[tokio::test]
async fn a_transform_stream_write_waits_for_its_reader() {
    let server = Server::start("transform-backpressure", &[]).await;
    let results: BTreeMap<String, String> = server.get_json("/").await;
    assert_eq!(
        results.len(),
        15,
        "the fixture ran a different set of checks: {results:#?}"
    );
    let failed: Vec<_> = results
        .iter()
        .filter(|(_, outcome)| *outcome != "ok")
        .collect();
    assert!(
        failed.is_empty(),
        "transform stream checks failed: {failed:#?}"
    );
}
