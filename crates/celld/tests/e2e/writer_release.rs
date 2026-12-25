use super::harness::Server;

/// A writer released while its queued writes wait on a sink that has not
/// started must not leave the stream in backpressure for the next writer.
#[tokio::test]
async fn a_new_writer_is_ready_after_the_old_one_released_its_queue() {
    let server = Server::start("writer-release", &[]).await;
    assert_eq!(server.get_text("/readyAfterRelease").await, "ok");
}

/// An erroring stream reports the queue formula for `desiredSize`, as workerd
/// does; only an errored stream reports null.
#[tokio::test]
async fn desired_size_is_the_queue_formula_while_the_stream_is_erroring() {
    let server = Server::start("writer-release", &[]).await;
    assert_eq!(server.get_text("/desiredSizeWhileErroring").await, "ok");
}

/// A write the sink is running keeps occupying capacity when its writer
/// releases the lock, so the next writer's `ready` waits for it.
#[tokio::test]
async fn a_new_writer_waits_for_a_write_still_in_flight() {
    let server = Server::start("writer-release", &[]).await;
    assert_eq!(server.get_text("/readyWaitsForAnInFlightWrite").await, "ok");
}
