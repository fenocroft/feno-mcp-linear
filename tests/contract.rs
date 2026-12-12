use feno_mcp_linear::Linear;
use feno_plugin_sdk::{ToolPlugin, events::Sep3415EventSource};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{method, path},
};

struct NoEtag;

impl wiremock::Match for NoEtag {
    fn matches(&self, request: &wiremock::Request) -> bool {
        !request.headers.contains_key("if-none-match")
    }
}

struct RetryOnce(AtomicUsize);

impl Respond for RetryOnce {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            ResponseTemplate::new(429).insert_header("retry-after", "1")
        } else {
            ResponseTemplate::new(200).set_body_json(json!({"data":{"issues":{"nodes":[]}}}))
        }
    }
}

#[tokio::test]
async fn issue_lookup_uses_linear_graphql_and_returns_compact_object() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data":{"issue":{"id":"i1","identifier":"ENG-412","title":"Fix it"}}
        })))
        .mount(&server)
        .await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let result = plugin
        .call("get_issue", json!({"identifier":"ENG-412"}))
        .await
        .unwrap();
    assert_eq!(result["identifier"], "ENG-412");
}

#[test]
fn tool_contract_is_six_tools_and_token_lean() {
    let defs = Linear::tool_definitions();
    assert_eq!(defs.len(), 6);
    feno_plugin_sdk::testing::assert_tools_token_budget(&defs, 800);
}

#[tokio::test]
async fn unknown_tool_is_rejected() {
    let plugin = Linear::with_endpoint("synthetic-key", "http://127.0.0.1:1/graphql").unwrap();
    assert!(plugin.call("delete_issue", json!({})).await.is_err());
}

#[tokio::test]
async fn bootstrap_does_not_replay_history_and_delta_is_delivered_once() {
    let server = MockServer::start().await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let args = json!({"team_key":"ENG","to_state":"In Progress"});
    let bootstrap = plugin
        .poll_events("issue.state_changed", &args, None, None, 20)
        .await
        .unwrap();
    assert!(bootstrap.events.is_empty());
    assert!(bootstrap.cursor.is_some());
    assert_eq!(server.received_requests().await.unwrap().len(), 0);

    let stamp = (time::OffsetDateTime::now_utc() + time::Duration::seconds(2))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let body = json!({"data":{"issues":{"nodes":[{
        "id":"issue-1","identifier":"ENG-7","team":{"key":"ENG"},
        "history":{"nodes":[{"id":"history-1","createdAt":stamp,"fromState":{"name":"Todo"},"toState":{"name":"In Progress"},"fromAssignee":null,"toAssignee":null}]}
    }]}}});
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body.clone()))
        .expect(2)
        .mount(&server)
        .await;

    let first = plugin
        .poll_events(
            "issue.state_changed",
            &args,
            bootstrap.cursor.as_deref(),
            None,
            20,
        )
        .await
        .unwrap();
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].event_id, "issue.state_changed:history-1");
    assert_eq!(first.events[0].timestamp, stamp);
    let again = plugin
        .poll_events(
            "issue.state_changed",
            &args,
            first.cursor.as_deref(),
            None,
            20,
        )
        .await
        .unwrap();
    assert!(again.events.is_empty());
    assert_eq!(again.cursor, first.cursor);
}

#[tokio::test]
async fn conditional_304_preserves_watermark_without_duplicate_events() {
    let server = MockServer::start().await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let args = json!({"mention_query":"@feno"});
    let bootstrap = plugin
        .poll_events("issue.comment_mention", &args, None, None, 10)
        .await
        .unwrap();
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(NoEtag)
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("etag", "\"comments-v1\"")
                .set_body_json(json!({"data":{"comments":{"nodes":[]}}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let first = plugin
        .poll_events(
            "issue.comment_mention",
            &args,
            bootstrap.cursor.as_deref(),
            None,
            10,
        )
        .await
        .unwrap();
    assert!(first.events.is_empty());
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(wiremock::matchers::header(
            "if-none-match",
            "\"comments-v1\"",
        ))
        .respond_with(ResponseTemplate::new(304))
        .expect(1)
        .mount(&server)
        .await;
    let unchanged = plugin
        .poll_events(
            "issue.comment_mention",
            &args,
            first.cursor.as_deref(),
            None,
            10,
        )
        .await
        .unwrap();
    assert!(unchanged.events.is_empty());
    assert_eq!(unchanged.cursor, first.cursor);
}

#[tokio::test]
async fn graphql_errors_are_reported_as_upstream_failures() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"errors":[{"message":"denied"}]})),
        )
        .mount(&server)
        .await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let boot = plugin
        .poll_events("issue.assigned", &json!({}), None, None, 10)
        .await
        .unwrap();
    let err = plugin
        .poll_events(
            "issue.assigned",
            &json!({}),
            boot.cursor.as_deref(),
            None,
            10,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        feno_plugin_sdk::events::Sep3415Error::Upstream(_)
    ));
}

#[tokio::test]
async fn signed_cursor_rejects_tampering_before_upstream_access() {
    let server = MockServer::start().await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let boot = plugin
        .poll_events("issue.assigned", &json!({}), None, None, 10)
        .await
        .unwrap();
    let mut invalid = boot.cursor.unwrap();
    invalid.push('x');
    let error = plugin
        .poll_events("issue.assigned", &json!({}), Some(&invalid), None, 10)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        feno_plugin_sdk::events::Sep3415Error::InvalidCursor
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 0);
}

#[tokio::test]
async fn rate_limit_retry_after_is_honored_and_retried() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .respond_with(RetryOnce(AtomicUsize::new(0)))
        .expect(2)
        .mount(&server)
        .await;
    let plugin =
        Linear::with_endpoint("synthetic-key", format!("{}/graphql", server.uri())).unwrap();
    let boot = plugin
        .poll_events("issue.state_changed", &json!({}), None, None, 10)
        .await
        .unwrap();
    let page = plugin
        .poll_events(
            "issue.state_changed",
            &json!({}),
            boot.cursor.as_deref(),
            None,
            10,
        )
        .await
        .unwrap();
    assert!(page.events.is_empty());
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}
