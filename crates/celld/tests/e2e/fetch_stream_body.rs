//! A streamed request body leaves `fetch()` as it is produced, with the framing
//! its length calls for. A refused upload settles at once and leaves its body
//! locked, and a one-time body is never sent a second time after a redirect.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, Response};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use super::harness::{wait_until, Server};

/// One request the origin received, filled in while its body arrives.
#[derive(Clone, Default)]
struct Seen {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
    finished: bool,
}

#[derive(Clone, Default)]
struct Seens(Arc<Mutex<Vec<Seen>>>);

impl Seens {
    fn all(&self) -> Vec<Seen> {
        self.0.lock().unwrap().clone()
    }

    fn at(&self, path: &str) -> Vec<Seen> {
        self.all()
            .into_iter()
            .filter(|seen| seen.path == path)
            .collect()
    }
}

/// An HTTP origin that records each request while its body arrives and answers
/// by path: `/echo` repeats the body, `/source` streams three chunks,
/// `/redir307` and `/redir303` send the caller on to `/final`.
struct Origin {
    port: u16,
    seen: Seens,
    /// What `/hold` waits for.
    hold: Arc<Notify>,
}

impl Origin {
    async fn start() -> Self {
        async fn handle(
            State((seen, hold)): State<(Seens, Arc<Notify>)>,
            request: Request<Body>,
        ) -> Response<Body> {
            let (parts, mut body) = request.into_parts();
            let index = {
                let mut all = seen.0.lock().unwrap();
                all.push(Seen {
                    method: parts.method.to_string(),
                    path: parts.uri.path().to_string(),
                    headers: parts
                        .headers
                        .iter()
                        .map(|(name, value)| {
                            (
                                name.as_str().to_string(),
                                value.to_str().unwrap_or("").to_string(),
                            )
                        })
                        .collect(),
                    ..Seen::default()
                });
                all.len() - 1
            };
            let path = parts.uri.path().to_string();
            if path == "/never" {
                std::future::pending::<()>().await;
            }
            if path == "/stream-echo" {
                return Response::new(Body::from_stream(body.into_data_stream()));
            }
            if path == "/hold" {
                hold.notified().await;
                return Response::new(Body::from("go"));
            }
            if path == "/source" {
                let chunks = ["alpha-", "beta-", "gamma"].map(|piece| {
                    Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(piece.as_bytes()))
                });
                return Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
            }
            if path == "/redir307" || path == "/redir303" {
                let status = if path == "/redir307" { 307 } else { 303 };
                return Response::builder()
                    .status(status)
                    .header("location", "/final")
                    .body(Body::empty())
                    .unwrap();
            }
            while let Some(frame) = body.frame().await {
                match frame {
                    Ok(frame) => {
                        if let Ok(data) = frame.into_data() {
                            seen.0.lock().unwrap()[index].body.extend_from_slice(&data);
                        }
                    }
                    // The sender went away or ended the body short.
                    Err(_) => return Response::new(Body::from("incomplete")),
                }
            }
            let mut all = seen.0.lock().unwrap();
            all[index].finished = true;
            let text = String::from_utf8_lossy(&all[index].body).into_owned();
            let prefix = if path == "/final" {
                format!("final:{}:", all[index].method)
            } else {
                "got:".to_string()
            };
            Response::new(Body::from(format!("{prefix}{text}")))
        }
        let seen = Seens::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold = Arc::new(Notify::new());
        let app = Router::new()
            .fallback(handle)
            .with_state((seen.clone(), hold.clone()));
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self { port, seen, hold }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port)
    }
}

fn query(pairs: &[(&str, &str)]) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in pairs {
        query.append_pair(name, value);
    }
    query.finish()
}

#[tokio::test]
async fn a_streamed_body_reaches_the_origin_while_it_is_produced() {
    let origin = Origin::start().await;
    let server = Arc::new(Server::start("fetch-stream-body", &[]).await);
    let path = format!(
        "/gated?{}",
        query(&[
            ("origin", &origin.url("/echo")),
            ("hold", &origin.url("/hold"))
        ])
    );
    let call = tokio::spawn({
        let server = server.clone();
        async move { server.get_json::<Value>(&path).await }
    });

    // The producer is still waiting for the release when its first chunk is
    // here.
    let seen = origin.seen.clone();
    wait_until(
        "the first chunk at the origin",
        Duration::from_secs(10),
        || {
            let seen = seen.clone();
            async move {
                seen.at("/echo")
                    .iter()
                    .any(|request| request.body == b"first" && !request.finished)
                    .then_some(())
            }
        },
    )
    .await;

    origin.hold.notify_one();
    let result = call.await.unwrap();
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], "got:first-second", "{result}");
}

#[tokio::test]
async fn a_fetched_response_body_is_sent_on_as_a_request_body() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[]).await;
    let result: Value = server
        .get_json(&format!(
            "/passthrough?{}",
            query(&[
                ("from", &origin.url("/source")),
                ("to", &origin.url("/echo"))
            ])
        ))
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], "got:alpha-beta-gamma", "{result}");
    // The body went to the sender; the Worker's handle on it is locked.
    assert_eq!(result["sourceLocked"], true, "{result}");
}

async fn length(server: &Server, origin: &Origin, mode: &str) -> Value {
    server
        .get_json(&format!(
            "/length?{}",
            query(&[("mode", mode), ("origin", &origin.url("/echo"))])
        ))
        .await
}

#[tokio::test]
async fn a_streamed_body_is_framed_by_the_length_it_states() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[]).await;

    // A known length goes out as Content-Length.
    let result = length(&server, &origin, "fixed").await;
    assert_eq!(result["value"], "got:0123456789", "{result}");
    let request = origin.seen.at("/echo").remove(0);
    assert_eq!(
        request.headers.get("content-length").map(String::as_str),
        Some("10")
    );
    assert!(
        !request.headers.contains_key("transfer-encoding"),
        "{:?}",
        request.headers
    );

    // An unknown one goes out chunked.
    let result = length(&server, &origin, "chunked").await;
    assert_eq!(result["value"], "got:0123456789", "{result}");
    let request = origin.seen.at("/echo").remove(1);
    assert_eq!(
        request.headers.get("transfer-encoding").map(String::as_str),
        Some("chunked")
    );
    assert!(
        !request.headers.contains_key("content-length"),
        "{:?}",
        request.headers
    );

    // Bytes past the stated length are not sent.
    let result = length(&server, &origin, "long").await;
    assert_eq!(result["value"], "got:0123", "{result}");
    let request = origin.seen.at("/echo").remove(2);
    assert_eq!(
        request.headers.get("content-length").map(String::as_str),
        Some("4")
    );

    // A string chunk is UTF-8.
    let result = length(&server, &origin, "text").await;
    assert_eq!(result["value"], "got:012345€", "{result}");

    // A producer that fails ends the body, and the request completes.
    let result = length(&server, &origin, "failing").await;
    assert_eq!(result["value"], "got:", "{result}");

    // The Worker's own Content-Length frames nothing.
    let result = length(&server, &origin, "header").await;
    assert_eq!(result["value"], "got:0123456789", "{result}");
    let request = origin.seen.at("/echo").remove(5);
    assert_ne!(
        request.headers.get("content-length").map(String::as_str),
        Some("3")
    );

    // A body that ends before its stated length fails the fetch, and the
    // origin is not told it was whole.
    let result = length(&server, &origin, "short").await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], false, "{result}");
    assert_eq!(result["message"], "Network connection lost.", "{result}");
    // The request that carried it, if it got that far, never finished: the
    // six before it are the earlier cases of this test.
    let requests = origin.seen.at("/echo");
    for short in requests.iter().skip(6) {
        assert!(
            !short.finished && short.body == b"0123",
            "the origin saw {:?}, finished: {}",
            String::from_utf8_lossy(&short.body),
            short.finished
        );
    }
}

#[tokio::test]
async fn a_refused_upload_rejects_at_once_and_leaves_its_body_locked() {
    let server = Server::start("fetch-stream-body", &[("CELLD_EGRESS", "public")]).await;
    let result: Value = server.get_json("/refused").await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], true, "{result}");
    // The producer's cancel never settles, and the fetch did not wait on it.
    assert_eq!(result["cancels"], 1, "{result}");
    assert_eq!(result["locked"], true, "{result}");
    assert_eq!(result["getReaderThrows"], true, "{result}");
}

#[tokio::test]
async fn a_one_time_body_is_not_sent_again_after_a_redirect() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[]).await;
    let redirect = |path: &str, mode: &str| {
        format!(
            "/redirect?{}",
            query(&[("mode", mode), ("origin", &origin.url(path))])
        )
    };

    // A stream is read once, so a 307 that asks for it again is an error.
    let result: Value = server.get_json(&redirect("/redir307", "stream")).await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], true, "{result}");
    assert!(
        result["message"]
            .as_str()
            .unwrap()
            .contains("one-time-use body"),
        "{result}"
    );
    assert!(
        origin.seen.at("/final").is_empty(),
        "the body was sent again"
    );

    // A buffer can be sent again.
    let result: Value = server.get_json(&redirect("/redir307", "buffered")).await;
    assert_eq!(result["value"]["text"], "final:POST:payload", "{result}");

    // A 303 sends no body, so the stream is not needed again.
    let result: Value = server.get_json(&redirect("/redir303", "stream")).await;
    assert_eq!(result["value"]["text"], "final:GET:", "{result}");
}

#[tokio::test]
async fn an_event_woken_by_another_event_sends_its_streamed_body() {
    let origin = Origin::start().await;
    let server = Arc::new(Server::start("fetch-stream-body", &[]).await);
    let path = format!("/do/wait?{}", query(&[("origin", &origin.url("/echo"))]));
    let waiting = tokio::spawn({
        let server = server.clone();
        async move { server.get_json::<Value>(&path).await }
    });
    wait_until("the wake", Duration::from_secs(10), || {
        let server = server.clone();
        async move {
            let answer: Value = server.get_json("/do/wake").await;
            (answer["woke"] == true).then_some(())
        }
    })
    .await;
    let result = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the woken event's upload hangs")
        .unwrap();
    assert_eq!(result["value"], "got:one-two", "{result}");
}

#[tokio::test]
async fn a_large_incoming_body_is_passed_on_with_its_content_length() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[]).await;
    let size = 5 * 1024 * 1024;
    let response = reqwest::Client::new()
        .post(server.url(&format!(
            "/proxy?{}",
            query(&[("origin", &origin.url("/echo"))])
        )))
        .body(vec![b'q'; size])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let request = origin.seen.at("/echo").remove(0);
    assert_eq!(request.body.len(), size);
    assert_eq!(
        request.headers.get("content-length").map(String::as_str),
        Some("5242880"),
        "{:?}",
        request.headers
    );
}

/// An origin that answers each request at its head, keeps the connection open
/// and counts the connections and the bytes.
async fn eager_origin() -> (u16, Arc<Mutex<(i64, Vec<u8>)>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(Mutex::new((0, Vec::new())));
    let shared = state.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let state = shared.clone();
            state.lock().unwrap().0 += 1;
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let mut answered = false;
                while let Ok(read @ 1..) = socket.read(&mut buffer).await {
                    state.lock().unwrap().1.extend_from_slice(&buffer[..read]);
                    if !answered {
                        answered = true;
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
                            .await;
                    }
                }
                state.lock().unwrap().0 -= 1;
            });
        }
    });
    (port, state)
}

#[tokio::test]
async fn an_upload_goes_on_after_the_worker_returns() {
    let (port, state) = eager_origin().await;
    let server = Server::start("fetch-stream-body", &[]).await;
    let origin = format!("http://127.0.0.1:{port}/");
    let path = format!(
        "/early-return?{}",
        query(&[("origin", &origin), ("ms", "500")])
    );
    assert_eq!(server.get_text(&path).await, "returned");
    wait_until("the end of the upload", Duration::from_secs(10), || {
        let state = state.clone();
        async move {
            let seen = String::from_utf8_lossy(&state.lock().unwrap().1).into_owned();
            seen.ends_with("5\r\n-last\r\n0\r\n\r\n").then_some(())
        }
    })
    .await;
}

#[tokio::test]
async fn an_upload_that_outlives_its_event_leaves_no_connection() {
    let (port, state) = eager_origin().await;
    let server = Server::start("fetch-stream-body", &[("CELLD_BACKGROUND_BUDGET_S", "2")]).await;
    let origin = format!("http://127.0.0.1:{port}/");
    let path = format!(
        "/early-return?{}",
        query(&[("origin", &origin), ("ms", "3600000")])
    );
    for _ in 0..10 {
        assert_eq!(server.get_text(&path).await, "returned");
    }
    wait_until("the uploads to end", Duration::from_secs(30), || {
        let state = state.clone();
        async move { (state.lock().unwrap().0 <= 1).then_some(()) }
    })
    .await;
}

/// The cases of the conformance fixture `fetch-stream-body`, which workerd
/// answers the same: what a body that stopped, failed or was refused does to its
/// fetch and its producer.
#[tokio::test]
async fn an_upload_that_stops_does_what_workerds_does() {
    let server = Server::start("conformance/fetch-stream-body", &[]).await;
    let get = |path: &'static str| {
        let server = &server;
        async move { server.get_json::<Value>(path).await }
    };
    let disturbed = "This ReadableStream is disturbed (has already been read from), and cannot be used as a body.";
    for path in ["/partly-read", "/partly-read-fixed"] {
        let result = get(path).await;
        assert_eq!(result["type"], true, "{path}: {result}");
        assert_eq!(result["message"], disturbed, "{path}: {result}");
    }

    let result = get("/failing-fixed-length").await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], false, "{result}");
    assert_eq!(result["message"], "Network connection lost.", "{result}");

    // The body is the pump's for good, so it stays locked.
    let result = get("/locked-after-success").await;
    assert_eq!(result["result"]["ok"], true, "{result}");
    assert_eq!(result["locked"], true, "{result}");

    // A producer that never ends is not read on past its length.
    let result = get("/endless-producer").await;
    assert_eq!(result["result"]["value"]["body"], "0123", "{result}");
    assert_eq!(result["result"]["value"]["contentLength"], "4", "{result}");
    assert_eq!(result["fewPulls"], true, "{result}");

    // An abort tells the producer nothing; a peer that answered early, that the
    // connection is lost.
    let result = get("/abort-mid-upload").await;
    assert_eq!(result["result"]["message"], "stop", "{result}");
    assert_eq!(result["cancels"], 1, "{result}");
    assert_eq!(result["reason"], "undefined", "{result}");
    assert_eq!(result["locked"], true, "{result}");
    // celld also cancels a producer that is parked, with nothing to write to the
    // peer; workerd leaves it be (an allow-list entry of the conformance run).
    for path in ["/early-answer", "/early-answer-stalled"] {
        let result = get(path).await;
        assert_eq!(result["result"]["value"], "early", "{path}: {result}");
        assert_eq!(result["cancels"], 1, "{path}: {result}");
        assert_eq!(
            result["reason"],
            serde_json::json!({ "name": "Error", "message": "Network connection lost." }),
            "{path}: {result}"
        );
        assert_eq!(result["locked"], true, "{path}: {result}");
    }
}

/// The work of an event that answered with a stream has no limit while the
/// stream goes on, and the budget of its `waitUntil` work after it is over.
/// An upload that hangs behind the answer is that work.
#[tokio::test]
async fn an_upload_behind_a_streamed_answer_ends_once_the_answer_has_ended() {
    let (port, state) = eager_origin().await;
    let server = Server::start("fetch-stream-body", &[("CELLD_BACKGROUND_BUDGET_S", "2")]).await;
    let origin = format!("http://127.0.0.1:{port}/");
    let path = format!(
        "/early-return?{}",
        query(&[("origin", &origin), ("ms", "3600000"), ("streamed", "1")])
    );
    for _ in 0..10 {
        assert_eq!(server.get_text(&path).await, "ok");
    }
    wait_until("the uploads to end", Duration::from_secs(30), || {
        let state = state.clone();
        async move { (state.lock().unwrap().0 <= 1).then_some(()) }
    })
    .await;
}

#[tokio::test]
async fn an_upload_behind_an_answer_that_is_still_going_is_not_cut() {
    let (port, state) = eager_origin().await;
    let server =
        Arc::new(Server::start("fetch-stream-body", &[("CELLD_BACKGROUND_BUDGET_S", "2")]).await);
    let origin = format!("http://127.0.0.1:{port}/");
    let path = format!(
        "/early-return?{}",
        query(&[("origin", &origin), ("ms", "3600000"), ("slow", "5000")])
    );
    let answering = tokio::spawn({
        let server = server.clone();
        async move { server.get_text(&path).await }
    });
    // Past the budget, with the answer still being sent: the upload is open.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert!(
        state.lock().unwrap().0 >= 1,
        "the upload was cut while the answer went on"
    );
    assert_eq!(answering.await.unwrap(), "late");
    // The answer is over, and the budget starts.
    wait_until("the upload to end", Duration::from_secs(30), || {
        let state = state.clone();
        async move { (state.lock().unwrap().0 <= 0).then_some(()) }
    })
    .await;
}

/// A client that leaves in the middle of an upload ends it: the answer's stream
/// is dropped, and the budget of the work that is left starts.
#[tokio::test]
async fn a_client_that_leaves_in_the_middle_of_an_upload_ends_it() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (port, state) = eager_origin().await;
    let server = Server::start("fetch-stream-body", &[("CELLD_BACKGROUND_BUDGET_S", "2")]).await;
    let origin = format!("http://127.0.0.1:{port}/");
    let address = server
        .url("/")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let mut client = tokio::net::TcpStream::connect(&address).await.unwrap();
    client
        .write_all(
            format!(
                "POST /duplex?{} HTTP/1.1\r\nHost: {address}\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n",
                query(&[("origin", &origin)])
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    // The origin answers at once, with the rest of the upload still to come.
    let mut head = Vec::new();
    let mut piece = [0_u8; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = client.read(&mut piece).await.unwrap();
        assert_ne!(read, 0, "the connection closed before the answer");
        head.extend_from_slice(&piece[..read]);
    }
    assert!(String::from_utf8_lossy(&head).starts_with("HTTP/1.1 200"));
    drop(client);
    wait_until("the upload to end", Duration::from_secs(30), || {
        let state = state.clone();
        async move { (state.lock().unwrap().0 <= 0).then_some(()) }
    })
    .await;
}

/// An object's event ends its upload with the handler budget, as a Worker's
/// ends it with the background budget.
#[tokio::test]
async fn an_upload_of_an_object_ends_with_its_event() {
    let (port, state) = eager_origin().await;
    let server = Server::start(
        "fetch-stream-body",
        &[("CELLD_HANDLER_BUDGET_S", "3"), ("CELLD_IDLE_EVICT_S", "1")],
    )
    .await;
    let origin = format!("http://127.0.0.1:{port}/");
    let path = format!(
        "/object-upload?{}",
        query(&[("origin", &origin), ("ms", "3600000")])
    );
    assert_eq!(server.get_text(&path).await, "returned");
    wait_until("the upload to end", Duration::from_secs(30), || {
        let state = state.clone();
        async move { (state.lock().unwrap().0 <= 0).then_some(()) }
    })
    .await;
}

/// A body that is sent while its answer is read goes on for as long as it
/// keeps arriving, past the deadline of the request.
#[tokio::test]
async fn a_two_way_stream_outlives_the_deadline_of_its_request() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    let pieces: Vec<Result<Vec<u8>, std::io::Error>> =
        (0..8).map(|index| Ok(vec![b'a' + index; 4])).collect();
    let body = reqwest::Body::wrap_stream(futures_util::StreamExt::then(
        futures_util::stream::iter(pieces),
        |piece| async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            piece
        },
    ));
    let answer = reqwest::Client::new()
        .post(server.url(&format!(
            "/duplex?{}",
            query(&[("origin", &origin.url("/stream-echo"))])
        )))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
    assert_eq!(
        answer.text().await.unwrap(),
        "aaaabbbbccccddddeeeeffffgggghhhh"
    );
}

/// A peer that never answers ends a request whose body is a stream too, at the
/// deadline of the request, whatever the producer does.
#[tokio::test]
async fn a_peer_that_never_answers_ends_a_streamed_request() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-stream-body", &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    let result: Value = server
        .get_json(&format!(
            "/never-answered?{}",
            query(&[("origin", &origin.url("/never"))])
        ))
        .await;
    assert_eq!(result["ok"], false, "{result}");
    let ms = result["ms"].as_u64().unwrap();
    assert!((1_500..9_000).contains(&ms), "{result}");
}
