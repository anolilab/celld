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

#[tokio::test]
async fn a_change_of_origin_removes_the_authorization_header_and_no_other() {
    let server = start().await;
    let result = call(&server, "status=302&far=1").await;
    let echoed: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
    assert_eq!(echoed["authorization"], Value::Null, "{result}");
    assert_eq!(echoed["cookie"], "c=1", "{result}");
    assert_eq!(echoed["keep"], "k", "{result}");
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
