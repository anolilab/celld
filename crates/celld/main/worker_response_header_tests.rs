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
