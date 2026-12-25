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

/// What a client that closed during the object's frame and then read at a fixed
/// rate got.
#[derive(Debug)]
struct SlowRead {
    /// Bytes read before the connection ended or the whole answer arrived.
    received: usize,
    /// The bytes of the frame, its header and the close echo.
    expected: usize,
    /// Whether the connection ended cleanly after the echo.
    clean_end: bool,
    took: Duration,
}

/// Sends "go:<frame>", closes one second later, reads `rate` bytes per second
/// from the raw stream for `slow_for`, and then as fast as the stream gives.
async fn read_slowly(
    mut socket: fastwebsockets::WebSocket<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>,
    frame: usize,
    rate: usize,
    slow_for: Duration,
) -> SlowRead {
    use tokio::io::AsyncReadExt;

    socket.set_auto_close(false);
    let message = format!("go:{frame}");
    socket
        .write_frame(Frame::text(Payload::Borrowed(message.as_bytes())))
        .await
        .expect("send");
    tokio::time::sleep(Duration::from_secs(1)).await;
    socket
        .write_frame(Frame::close(1000, b""))
        .await
        .expect("close");
    let mut stream = socket.into_inner();
    // A 64-bit length header, the payload, and the echo of the close: 1000.
    let expected = 10 + frame + 4;
    let began = std::time::Instant::now();
    let mut received = 0;
    let mut buffer = vec![0_u8; (rate / 10).max(64 * 1024)];
    while received < expected {
        let slow = began.elapsed() < slow_for;
        let wanted = if slow { rate / 10 } else { buffer.len() };
        match stream.read(&mut buffer[..wanted]).await {
            Ok(0) | Err(_) => break,
            Ok(read) => received += read,
        }
        if slow {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let mut rest = Vec::new();
    let clean_end = received == expected
        && tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut rest))
            .await
            .is_ok_and(|ended| ended.is_ok() && rest.is_empty());
    SlowRead {
        received,
        expected,
        clean_end,
        took: began.elapsed(),
    }
}

/// A client that closes during a large frame but goes on reading it at 100
/// KiB/s for 7 s, which is longer than the 5 s that the connection may go without
/// accepting a byte, and then reads on at full speed, gets the whole frame and
/// the close echo. The frame is more than the kernel's buffers hold. Tokio is
/// woken for a write that found the send buffer full only once much of the
/// buffer is free, which at this rate takes longer than those 5 s, unless the
/// server limits the bytes that wait unsent.
///
/// The server's sockets are celld's, so the test cannot give them the kernel's
/// default. On a host that sets `net.ipv4.tcp_notsent_lowat` it passes without
/// the limit as well. To see it fail without the limit, run it in a namespace
/// that has the kernel default: `unshare -Urn sh -c 'ip link set lo up && cargo
/// test -p celld --test e2e a_client_that_closes_but'`.
#[tokio::test]
async fn a_client_that_closes_but_keeps_reading_slowly_gets_the_whole_frame() {
    let server = Server::start("ws-backlog", &[]).await;
    let socket = client(&server, "/object/stuck").await;
    let read = read_slowly(socket, 12 * MIB, 100 * 1024, Duration::from_secs(7)).await;
    assert_eq!(read.received, read.expected, "cut off: {read:?}");
    assert!(read.clean_end, "no clean end: {read:?}");
}

/// Measures what clients that read at 50, 150, 250 and 1024 KiB/s get from a
/// frame that a client at that rate takes about 50 s to read, and how long a
/// client that reads nothing keeps its socket after it closed. Run with
/// `cargo test -p celld --test e2e slow_reader_table -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, about a minute"]
async fn slow_reader_table() {
    let server = Server::start("ws-backlog", &[]).await;
    let mut rows = Vec::new();
    for (kib, frame_kib) in [(50, 2500), (150, 7500), (250, 12500), (1024, 32768)] {
        let socket = client(&server, "/object/stuck").await;
        rows.push(tokio::spawn(async move {
            let read = read_slowly(socket, frame_kib * 1024, kib * 1024, Duration::MAX).await;
            (kib, read)
        }));
    }
    let quiet = Server::start("ws-backlog", &[]).await;
    let mut socket = client(&quiet, "/object/stuck").await;
    socket.set_auto_close(false);
    socket
        .write_frame(Frame::text(Payload::Borrowed(b"go:33554432")))
        .await
        .expect("send");
    tokio::time::sleep(Duration::from_secs(1)).await;
    socket
        .write_frame(Frame::close(1000, b""))
        .await
        .expect("close");
    let closed_at = std::time::Instant::now();
    let released = loop {
        let state = quiet.get_text("/object/stuck/state").await;
        if state.contains("\"sockets\":0") {
            break closed_at.elapsed();
        }
        assert!(closed_at.elapsed() < Duration::from_secs(90), "{state}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    for row in rows {
        let (kib, read) = row.await.unwrap();
        celld::note!(
            "{kib:>5} KiB/s  read {} of {} bytes in {:?}, clean end: {}",
            read.received,
            read.expected,
            read.took,
            read.clean_end
        );
    }
    celld::note!("reads nothing: socket released {released:?} after its close");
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
