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

/// A client that stops reading while the object's one large frame is half
/// written, and then closes, must not keep the socket: the object's close
/// handler runs and the socket is unregistered once the write is given up.
#[tokio::test]
async fn a_client_that_closes_while_a_frame_is_stuck_does_not_keep_the_socket() {
    use serde_json::Value;

    let server = Server::start("ws-backlog", &[]).await;
    let mut socket = client(&server, "/object/stuck").await;
    socket.set_auto_close(false);
    socket
        .write_frame(Frame::text(Payload::Borrowed(b"go")))
        .await
        .expect("send");
    // The object's 32 MiB frame is stuck half written: nobody reads it.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let state = |text: String| serde_json::from_str::<Value>(&text).expect("state");
    assert_eq!(
        state(server.get_text("/object/stuck/state").await)["sockets"],
        1
    );
    socket
        .write_frame(Frame::close(1000, b""))
        .await
        .expect("close");

    let began = std::time::Instant::now();
    let released = loop {
        let now = state(server.get_text("/object/stuck/state").await);
        if now["closed"] == 1000 && now["sockets"] == 0 {
            break true;
        }
        if began.elapsed() > Duration::from_secs(30) {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert!(
        released,
        "the close handler or the unregister never ran: {}",
        server.get_text("/object/stuck/state").await
    );
}

/// A client that closes during the object's 32 MiB frame but goes on reading it,
/// slowly, is not cut off: celld ends the connection only when the socket takes
/// no byte for its idle time, and a reader that drains the kernel's buffers at
/// 150 KiB/s keeps taking bytes for far longer than that.
#[tokio::test]
async fn a_client_that_closes_but_keeps_reading_slowly_is_not_cut_off() {
    use tokio::io::AsyncReadExt;

    let server = Server::start("ws-backlog", &[]).await;
    let mut socket = client(&server, "/object/stuck").await;
    socket.set_auto_close(false);
    socket
        .write_frame(Frame::text(Payload::Borrowed(b"go")))
        .await
        .expect("send");
    tokio::time::sleep(Duration::from_secs(1)).await;
    socket
        .write_frame(Frame::close(1000, b""))
        .await
        .expect("close");
    let mut stream = socket.into_inner();
    let began = std::time::Instant::now();
    let mut buffer = vec![0_u8; 15 * 1024];
    let mut received = 0;
    while began.elapsed() < Duration::from_secs(14) {
        let read = stream.read(&mut buffer).await.expect("read");
        assert!(
            read > 0,
            "cut off after {:?} with {received} bytes read",
            began.elapsed()
        );
        received += read;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
