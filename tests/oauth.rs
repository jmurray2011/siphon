//! OAuth 2.0 client credentials: siphon exchanges a client id and secret for
//! an access token, sends it as a bearer token, and fetches a new one when the
//! API stops accepting it.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::{MockApi, Reply, Request};
use siphon::cli::{App, Storage};
use siphon::store::RunStatus;
use siphon::sync::RunOptions;

const STREAM: &str = r"  - name: things
    source: api
    freshness: 15m
    priority: high
    request:
      path: /things
    pagination:
      strategy: page
      page_size: 2
    records:
      path: $
      primary_key: $.id
";

async fn run(base_url: &str) -> (tempfile::TempDir, App, siphon::sync::RunReport) {
    let dir = tempfile::tempdir().expect("temp dir");
    let config_path = dir.path().join("siphon.yaml");
    let config = format!(
        r"version: 1
store:
  type: sqlite
  path: {db}
sources:
  api:
    base_url: {base_url}
    auth:
      type: oauth2_client_credentials
      token_url: {base_url}/oauth/token
      client_id: app-id
      client_secret: app-secret
    budget:
      requests_per_hour: 3600000
streams:
{STREAM}",
        db = dir.path().join("mirror.db").display(),
    );
    std::fs::write(&config_path, config).expect("config writes");
    let app = App::build(&config_path, Storage::OnDisk)
        .await
        .expect("app builds");
    let handle = app.stream("things").expect("stream is configured");
    let report = app
        .worker
        .run(
            &handle,
            RunOptions {
                deficit: 0.0,
                full: true,
            },
        )
        .await
        .expect("run completes");
    (dir, app, report)
}

fn page(request: &Request) -> Reply {
    match request.param("page").unwrap_or("1") {
        "1" => Reply::json(r#"[{"id":1},{"id":2}]"#),
        _ => Reply::json(r#"[{"id":3}]"#),
    }
}

fn form(body: &str) -> BTreeMap<String, String> {
    url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect()
}

#[tokio::test]
async fn one_token_is_fetched_and_sent_on_every_page() {
    let api = MockApi::spawn(|request| {
        if request.path == "/oauth/token" {
            return Reply::json(r#"{"access_token":"tok-1","token_type":"Bearer"}"#);
        }
        if request.header("authorization") != Some("Bearer tok-1") {
            return Reply::status(401);
        }
        page(request)
    })
    .await;

    let (_dir, app, report) = run(&api.base_url()).await;

    assert_eq!(report.status, RunStatus::Ok, "{report:?}");
    assert_eq!(app.store.record_count("things").await.expect("count"), 3);
    let requests = api.requests();
    let tokens: Vec<_> = requests
        .iter()
        .filter(|r| r.path == "/oauth/token")
        .collect();
    assert_eq!(tokens.len(), 1, "a token is reused across pages");
    let token = tokens[0];
    assert_eq!(token.method, "POST");
    assert_eq!(
        token.header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    let body = form(&token.body);
    assert_eq!(
        body.get("grant_type").map(String::as_str),
        Some("client_credentials")
    );
    assert_eq!(body.get("client_id").map(String::as_str), Some("app-id"));
    assert_eq!(
        body.get("client_secret").map(String::as_str),
        Some("app-secret")
    );
    assert_eq!(requests.len(), 3);
}

#[tokio::test]
async fn a_rejected_token_is_replaced_once_and_the_request_repeated() {
    let issued = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&issued);
    let api = MockApi::spawn(move |request| {
        if request.path == "/oauth/token" {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            return Reply::json(format!(r#"{{"access_token":"tok-{n}"}}"#));
        }
        // The first token has expired; the second works.
        if request.header("authorization") != Some("Bearer tok-2") {
            return Reply::status(401);
        }
        page(request)
    })
    .await;

    let (_dir, app, report) = run(&api.base_url()).await;

    assert_eq!(report.status, RunStatus::Ok, "{report:?}");
    assert_eq!(app.store.record_count("things").await.expect("count"), 3);
    assert_eq!(issued.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn credentials_the_token_endpoint_refuses_fail_the_run_without_looping() {
    let api = MockApi::spawn(|request| {
        if request.path == "/oauth/token" {
            return Reply {
                status: 400,
                headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                body: r#"{"error":"invalid_client"}"#.to_owned(),
            };
        }
        page(request)
    })
    .await;

    let (_dir, _app, report) = run(&api.base_url()).await;

    // A fatal answer, handled as any other: the page is quarantined after its
    // attempts and the walk stops, rather than retrying without end.
    assert_ne!(report.status, RunStatus::Ok, "{report:?}");
    assert_eq!(
        report.stop_reason.as_deref(),
        Some("endpoint_failing"),
        "{report:?}"
    );
    assert!(report.quarantined > 0, "{report:?}");
    assert!(
        api.requests().iter().all(|r| r.path == "/oauth/token"),
        "no API request goes out without a token"
    );
}
