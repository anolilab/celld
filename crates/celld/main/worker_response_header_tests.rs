//! A Worker's response headers never carry the names the nodes use to talk to
//! each other: the calling node obeys them on the owner's reply, so a Worker
//! (or an upstream it relays) that could set one would speak for the owner.

use super::*;

const RESERVED: [&str; 8] = [
    STALE_ROUTE_HEADER,
    HANDLER_FAILURE_HEADER,
    "x-celld-overload",
    RETRYABLE_CANCEL_HEADER,
    peer_tunnel::SCOPE_HEADER,
    peer_tunnel::OPERATOR_HEADER,
    "X-Cells-Route-Error",
    "x-cells-anything-added-later",
];

#[test]
fn reserved_names_never_forward() {
    for name in RESERVED {
        assert!(
            !forwards_worker_header(name, false, StatusCode::OK),
            "{name:?} forwards"
        );
    }
}

#[test]
fn application_names_still_forward() {
    for name in [
        "content-type",
        "x-app-route",
        "x-celld",
        "x-cell",
        "x-cellsx",
    ] {
        assert!(
            forwards_worker_header(name, false, StatusCode::OK),
            "{name:?} does not forward"
        );
    }
}

#[test]
fn a_peer_reply_carries_the_workers_headers_without_the_reserved_ones() {
    let mut headers = vec![("content-type".to_string(), "text/plain".to_string())];
    headers.extend(RESERVED.map(|name| (name.to_string(), "1".to_string())));
    let reply = runtime_response(
        celld::js::HttpResponse {
            status: 200,
            body: b"handler ran".to_vec(),
            stream: None,
            headers,
            websocket: None,
            write_position: None,
            observed_position: None,
        },
        false,
    );
    assert_eq!(reply.headers()["content-type"], "text/plain");
    for name in RESERVED {
        assert!(
            !reply.headers().contains_key(name),
            "{name:?} reached the caller"
        );
    }
}

#[test]
fn a_tunnelled_upgrade_answer_carries_the_workers_headers_without_the_reserved_ones() {
    let mut worker_headers = vec![
        ("x-app".to_string(), "kept".to_string()),
        ("upgrade".to_string(), "websocket".to_string()),
    ];
    worker_headers.extend(RESERVED.map(|name| (name.to_string(), "1".to_string())));
    let mut answer = hyper::HeaderMap::new();
    peer_tunnel::copy_worker_headers(&mut answer, &worker_headers);
    assert_eq!(answer["x-app"], "kept");
    assert!(!answer.contains_key("upgrade"));
    for name in RESERVED {
        assert!(!answer.contains_key(name), "{name:?} reached the caller");
    }
}

#[test]
fn the_headers_of_a_connection_never_forward_from_a_worker() {
    for name in [
        "connection",
        "Connection",
        "transfer-encoding",
        "keep-alive",
        "Keep-Alive",
        "te",
        "trailer",
        "upgrade",
        "Upgrade",
    ] {
        assert!(
            !forwards_worker_header(name, false, StatusCode::OK),
            "{name:?} forwards"
        );
        assert!(
            !forwards_worker_header(name, true, StatusCode::OK),
            "{name:?} forwards on a HEAD answer"
        );
    }
    // A HEAD answer keeps the length of the representation, and only it.
    assert!(forwards_worker_header(
        "content-length",
        true,
        StatusCode::OK
    ));
    assert!(!forwards_worker_header(
        "content-length",
        false,
        StatusCode::OK
    ));
}

/// What a script puts on a request to a peer never frames it: the host decides
/// from the body, and a body of no known size keeps only a length its message
/// stated, once and in digits.
mod tunnel_requests {
    use super::*;

    fn inner(
        method: &str,
        headers: &[(&str, &str)],
        body: peer_tunnel::TunnelBodyForTest,
    ) -> hyper::HeaderMap {
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        peer_tunnel::inner_request_for_test(method, &headers, body)
            .headers()
            .clone()
    }

    #[test]
    fn a_script_cannot_frame_a_request_to_a_peer() {
        let sized = peer_tunnel::TunnelBodyForTest::Bytes(b"hello".to_vec());
        for headers in [
            vec![("content-length", "2")],
            vec![("Content-LENGTH", "2")],
            vec![("content-length", "2"), ("content-length", "3")],
            vec![("transfer-encoding", "chunked")],
            vec![("connection", "close"), ("keep-alive", "timeout=5")],
            vec![("te", "trailers"), ("trailer", "x-a"), ("upgrade", "h2c")],
        ] {
            let sent = inner("POST", &headers, sized.clone());
            for name in [
                "transfer-encoding",
                "connection",
                "keep-alive",
                "te",
                "trailer",
                "upgrade",
            ] {
                assert!(!sent.contains_key(name), "{headers:?}: {name} was sent");
            }
            assert!(
                !sent.contains_key("content-length"),
                "{headers:?}: the host frames a body of known size"
            );
        }
    }

    #[test]
    fn a_body_of_no_known_size_keeps_only_the_length_its_message_stated() {
        // The length is the one the registry kept for the body; what a script put
        // in its headers decides nothing.
        let sent = inner(
            "PUT",
            &[("content-length", "3")],
            peer_tunnel::TunnelBodyForTest::Stream(Some(3_145_728)),
        );
        assert_eq!(sent["content-length"], "3145728");
        for headers in [
            vec![("content-length", "3")],
            vec![("transfer-encoding", "chunked")],
        ] {
            let sent = inner(
                "PUT",
                &headers,
                peer_tunnel::TunnelBodyForTest::Stream(None),
            );
            assert!(!sent.contains_key("content-length"), "{headers:?}");
            assert!(!sent.contains_key("transfer-encoding"), "{headers:?}");
        }
    }

    #[test]
    fn a_call_without_a_body_states_a_length_of_zero_unless_it_is_a_get() {
        for method in ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
            let sent = inner(
                method,
                &[],
                peer_tunnel::TunnelBodyForTest::Bytes(Vec::new()),
            );
            assert_eq!(sent["content-length"], "0", "{method}");
        }
        for method in ["GET", "HEAD"] {
            let sent = inner(
                method,
                &[],
                peer_tunnel::TunnelBodyForTest::Bytes(Vec::new()),
            );
            assert!(!sent.contains_key("content-length"), "{method}");
        }
    }

    #[test]
    fn a_websocket_handshake_keeps_its_own_upgrade() {
        let sent = inner(
            "GET",
            &[
                ("upgrade", "websocket"),
                ("connection", "Upgrade"),
                ("keep-alive", "x"),
            ],
            peer_tunnel::TunnelBodyForTest::Bytes(Vec::new()),
        );
        assert_eq!(sent["upgrade"], "websocket");
        assert_eq!(sent["connection"], "Upgrade");
        assert!(!sent.contains_key("keep-alive"));
    }
}
