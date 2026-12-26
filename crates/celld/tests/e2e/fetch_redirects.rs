//! A redirect that a service binding answers is followed by the same code that
//! follows one that the network answers: the hop limit, the headers that stay
//! on a change of origin, the body that is read once, and `redirect: "error"`.

#![allow(clippy::disallowed_methods)]

use serde_json::Value;

use super::harness::Server;

const A: &str = "fetch-redirect-service-a";
const B: &str = "fetch-redirect-service-b";

async fn call(server: &Server, query: &str) -> Value {
    server.get_json(&format!("/call?{query}")).await
}

async fn start() -> Server {
    Server::start_projects(&[A, B], &[], |_| {}).await
}

#[tokio::test]
async fn a_redirect_from_a_service_is_followed_and_reports_where_it_went() {
    let server = start().await;
    let result = call(&server, "status=302").await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["redirected"], true, "{result}");
    let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
    assert_eq!(echoed["method"], "GET", "{result}");
    assert_eq!(echoed["keep"], "k", "{result}");

    // A redirect of `manual` is the Worker's to follow.
    let result = call(&server, "status=302&redirect=manual").await;
    assert_eq!(result["status"], 302, "{result}");
    assert_eq!(result["redirected"], false, "{result}");
    assert!(
        result["location"].as_str().unwrap().ends_with("/echo"),
        "{result}"
    );
}

/// A hop goes to the same target as the first request, whatever host the
/// `Location` names: nothing the Worker put on the request reaches the network.
#[tokio::test]
async fn a_redirect_out_of_a_service_goes_back_to_the_service() {
    let server = start().await;
    let result = call(&server, "status=302&far=1").await;
    assert_eq!(result["redirected"], true, "{result}");
    let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
    assert_eq!(echoed["url"], "http://elsewhere.invalid/echo", "{result}");
    // The service answered, so the caller's headers stayed in the host. Only
    // `Authorization` goes on a change of origin.
    assert_eq!(echoed["authorization"], Value::Null, "{result}");
    assert_eq!(echoed["cookie"], "c=1", "{result}");
    assert_eq!(echoed["keep"], "k", "{result}");
}

async fn through(server: &Server, path: &str) -> Value {
    server.get_json(path).await
}

/// The same for an object's stub and for a Worker that was loaded.
#[tokio::test]
async fn a_redirect_out_of_an_object_or_a_loaded_worker_goes_back_to_it() {
    let server = Server::start("fetch-redirect-target", &[]).await;
    for path in ["/object", "/loaded"] {
        let result = through(&server, path).await;
        assert_eq!(result["ok"], true, "{path}: {result}");
        assert_eq!(result["redirected"], true, "{path}: {result}");
        let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            echoed["url"], "http://elsewhere.invalid/echo",
            "{path}: {result}"
        );
        assert_eq!(echoed["authorization"], Value::Null, "{path}: {result}");
        assert_eq!(echoed["cookie"], "c=1", "{path}: {result}");

        // `manual` is the Worker's to follow.
        let result = through(&server, &format!("{path}?redirect=manual")).await;
        assert_eq!(result["status"], 302, "{path}: {result}");
        assert_eq!(result["redirected"], false, "{path}: {result}");
        assert_eq!(
            result["location"], "http://elsewhere.invalid/echo",
            "{path}: {result}"
        );
    }
}

#[tokio::test]
async fn a_body_that_is_read_once_is_not_sent_again_after_a_307() {
    let server = start().await;
    let result = call(&server, "status=307&body=buffer").await;
    let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
    assert_eq!(echoed["method"], "POST", "{result}");
    assert_eq!(echoed["body"], "payload", "{result}");

    let result = call(&server, "status=307&body=stream").await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], true, "{result}");
    assert!(
        result["message"]
            .as_str()
            .unwrap()
            .starts_with("A request with a one-time-use body"),
        "{result}"
    );
}

#[tokio::test]
async fn redirect_error_refuses_a_redirect_from_a_service() {
    let server = start().await;
    let result = call(&server, "status=302&redirect=error").await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["type"], true, "{result}");
    assert_eq!(
        result["message"], "Received a redirect response with redirect mode set to \"error\".",
        "{result}"
    );
}

/// The facet of an object is a target like any other.
#[tokio::test]
async fn a_redirect_out_of_a_facet_goes_back_to_the_facet() {
    let server = Server::start("fetch-redirect-target", &[]).await;
    let result = through(&server, "/facet").await;
    assert_eq!(result["ok"], true, "{result}");
    let report: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
    assert_eq!(report["redirected"], true, "{result}");
    let echoed: Value = serde_json::from_str(report["text"].as_str().unwrap()).unwrap();
    assert_eq!(echoed["url"], "http://elsewhere.invalid/echo", "{result}");
    assert_eq!(echoed["authorization"], Value::Null, "{result}");
    assert_eq!(echoed["cookie"], "c=1", "{result}");
}

/// A redirect that an object answers to a client's own request is the client's
/// to follow: a Worker that passes the request on passes the `302` back.
#[tokio::test]
async fn a_redirect_for_the_client_is_passed_back_and_not_followed() {
    let server = Server::start("fetch-redirect-target", &[]).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let answer = client.get(server.url("/passed-on")).send().await.unwrap();
    assert_eq!(answer.status(), 302);
    assert_eq!(
        answer.headers()["location"],
        "http://elsewhere.invalid/echo"
    );
}

/// The redirect mode of a request that comes in is `manual`, as is the mode of
/// a copy of it, until a copy says `follow`; a service or an object always sees
/// `manual`, since whoever calls it follows. As recorded from workerd.
#[tokio::test]
async fn a_request_that_comes_in_is_manual_and_a_target_always_sees_manual() {
    let server = Server::start("fetch-redirect-target", &[]).await;
    for (path, mode) in [
        ("incoming", "manual"),
        ("copy", "manual"),
        ("copy-follow", "follow"),
        ("fresh", "follow"),
        ("clone", "manual"),
        ("object-incoming", "manual"),
        ("object-copy", "manual"),
        ("object-fresh", "manual"),
        ("object-follow", "manual"),
    ] {
        let result = through(&server, &format!("/mode/{path}")).await;
        assert_eq!(result["redirect"], mode, "{path}: {result}");
    }
    let services = start().await;
    for path in ["incoming", "copy", "follow", "fresh"] {
        let result = through(&services, &format!("/mode/service-{path}")).await;
        assert_eq!(result["redirect"], "manual", "service-{path}: {result}");
    }
}
