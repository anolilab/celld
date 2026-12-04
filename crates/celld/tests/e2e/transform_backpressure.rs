use std::collections::BTreeMap;

use std::time::Duration;

use super::harness::{wait_until, Server, ONE_ISOLATE};

/// A `TransformStream` write waits for the readable's consumer to pull, as the
/// standard's handshake and workerd do, and every way the stream can end
/// releases the write that waits. The fixture runs each check in the isolate.
#[tokio::test]
async fn a_transform_stream_write_waits_for_its_reader() {
    let server = Server::start("transform-backpressure", &[]).await;
    let results: BTreeMap<String, String> = server.get_json("/").await;
    assert_eq!(
        results.len(),
        21,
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

/// The end-to-end case: a Worker streams a response through a `TransformStream`
/// to a client that reads the head and then stops. The producer's writes
/// resolve only as the response pump takes chunks off the stream, so the
/// producer stalls after what the sockets and the pump hold, far short of the
/// 512 writes (64 MiB) it has. On main every write resolves at once.
#[tokio::test]
async fn a_client_that_stops_reading_holds_the_producer_of_a_streamed_response_back() {
    let server = Server::start("transform-backpressure", ONE_ISOLATE).await;
    let response = reqwest::Client::new()
        .get(server.url("/stall"))
        .send()
        .await
        .expect("read the response head");
    assert!(response.status().is_success());
    // The body is never read; the response stays open.
    let last = std::cell::Cell::new(None);
    let settled = wait_until("the producer to settle", Duration::from_secs(30), || {
        let (server, last) = (&server, &last);
        async move {
            let now: u32 = server.get_text("/progress").await.parse().expect("a count");
            // Two equal samples settle the producer only once it has completed
            // a write: before that, nothing has been measured.
            let settled = (now > 0 && last.get() == Some(now)) || now == 512;
            last.set(Some(now));
            settled.then_some(now)
        }
    })
    .await;
    assert!(
        settled < 400,
        "{settled} of 512 writes of 128 KiB completed for a client that reads nothing"
    );
    drop(response);
}
