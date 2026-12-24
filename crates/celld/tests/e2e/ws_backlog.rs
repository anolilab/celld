//! A Worker that sends faster than its client reads must not make the node
//! queue the difference without end: past 16 MiB of unwritten frames the socket
//! is closed with 1011 and the rest is dropped.

// The tests drive a child process and a local TCP peer from the outside, so
// they are not part of the execution boundary that the policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use fastwebsockets::{Frame, OpCode, Payload, WebSocketError};

use super::client_streams::client;
use super::harness::Server;

const MIB: usize = 1 << 20;

/// What a client that did not read for a while receives once it does: the
/// bytes of binary frames and the close code, if one arrived.
async fn read_flood(server: &Server, path: &str) -> (usize, Option<u16>) {
    let mut socket = client(server, path).await;
    socket.set_auto_close(false);
    socket
        .write_frame(Frame::text(Payload::Borrowed(b"go")))
        .await
        .expect("send");
    // The Worker sends 64 MiB in one turn while nobody reads.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut received = 0;
    let mut code = None;
    loop {
        let next = tokio::time::timeout(Duration::from_secs(5), socket.read_frame()).await;
        match next {
            Err(_) => break,
            Ok(Ok(frame)) => match frame.opcode {
                OpCode::Binary => received += frame.payload.len(),
                OpCode::Close => {
                    code = Some(u16::from_be_bytes([frame.payload[0], frame.payload[1]]));
                    break;
                }
                _ => {}
            },
            Ok(Err(WebSocketError::ConnectionClosed | WebSocketError::UnexpectedEOF)) => break,
            Ok(Err(error)) => panic!("{path}: {error}"),
        }
    }
    (received, code)
}

#[tokio::test]
async fn a_worker_socket_whose_client_does_not_read_is_closed_with_1011_at_16_mib() {
    let server = Server::start("ws-backlog", &[]).await;
    let (received, code) = read_flood(&server, "/flood").await;
    assert_eq!(code, Some(1011), "received {} MiB", received / MIB);
    assert!(
        received < 40 * MIB,
        "the node queued {} MiB for a client that was not reading",
        received / MIB
    );
}

#[tokio::test]
async fn an_object_socket_whose_client_does_not_read_is_closed_with_1011_at_16_mib() {
    let server = Server::start("ws-backlog", &[]).await;
    let (received, code) = read_flood(&server, "/object/flood").await;
    assert_eq!(code, Some(1011), "received {} MiB", received / MIB);
    assert!(
        received < 40 * MIB,
        "the node queued {} MiB for a client that was not reading",
        received / MIB
    );
}
