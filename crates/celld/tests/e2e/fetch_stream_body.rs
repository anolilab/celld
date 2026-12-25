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
