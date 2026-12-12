use anyhow::{Context, Result, anyhow, bail};
use feno_plugin_sdk::events::{
    CursorCodec, EventDescriptor, EventOccurrence, EventsPollPage, McpEventDeliveryMode,
    Sep3415Error, Sep3415EventSource, now_ms,
};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{env, time::Duration};
use tokio::sync::Mutex;

const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone)]
pub struct Linear {
    client: Client,
    endpoint: String,
    key: String,
    cursor: CursorCodec,
    event_etag: std::sync::Arc<Mutex<Option<(String, String)>>>,
}

impl Linear {
    pub fn new(key: impl Into<String>) -> Result<Self> {
        Self::with_endpoint(key, "https://api.linear.app/graphql")
    }

    pub fn with_endpoint(key: impl Into<String>, endpoint: impl Into<String>) -> Result<Self> {
        let key = key.into();
        if key.trim().is_empty() {
            bail!("LINEAR_API_KEY is required");
        }
        let endpoint = endpoint.into();
        let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
        let cursor_key = env::var("LINEAR_CURSOR_KEY").unwrap_or_else(|_| key.clone());
        let cursor = CursorCodec::new(Sha256::digest(cursor_key.as_bytes()))
            .context("LINEAR_CURSOR_KEY must contain at least 32 bytes")?;
        Ok(Self {
            client,
            endpoint,
            key,
            cursor,
            event_etag: std::sync::Arc::new(Mutex::new(None)),
        })
    }

    pub fn from_env() -> Result<Self> {
        let key = env::var("LINEAR_API_KEY").context("LINEAR_API_KEY is required")?;
        Self::with_endpoint(
            key,
            env::var("LINEAR_API_URL").unwrap_or_else(|_| "https://api.linear.app/graphql".into()),
        )
    }

    async fn graphql(&self, query: &str, variables: Value) -> Result<Value> {
        self.graphql_conditional(query, variables, false)
            .await
            .map(|(value, _)| value.unwrap_or(Value::Null))
    }

    async fn graphql_conditional(
        &self,
        query: &str,
        variables: Value,
        conditional: bool,
    ) -> Result<(Option<Value>, Option<String>)> {
        let request_scope = format!("{query}\n{variables}");
        for attempt in 0..4 {
            let mut request = self
                .client
                .post(&self.endpoint)
                .header("Authorization", &self.key)
                .json(&json!({"query": query, "variables": variables}));
            if conditional
                && let Some((scope, etag)) = self.event_etag.lock().await.clone()
                && scope == request_scope
            {
                request = request.header("If-None-Match", etag);
            }
            let mut response = request.send().await.context("Linear request failed")?;
            let status = response.status();
            let etag = response
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            if status == StatusCode::NOT_MODIFIED {
                return Ok((None, etag));
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                let delay = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .or_else(|| {
                        response
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| {
                                time::OffsetDateTime::parse(
                                    v,
                                    &time::format_description::well_known::Rfc2822,
                                )
                                .ok()
                            })
                            .map(|t| {
                                t.unix_timestamp()
                                    .saturating_sub(
                                        time::OffsetDateTime::now_utc().unix_timestamp(),
                                    )
                                    .max(0) as u64
                            })
                    })
                    .or_else(|| {
                        response
                            .headers()
                            .get("x-ratelimit-reset")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<u64>().ok())
                            .map(|t| t.saturating_sub(now_ms() / 1000))
                    })
                    .unwrap_or(1)
                    .clamp(1, 30);
                if attempt == 3 {
                    bail!("Linear rate limit exceeded; retry after {delay}s");
                }
                tokio::time::sleep(Duration::from_secs(delay)).await;
                continue;
            }
            let length = response.content_length().unwrap_or(0);
            if length > MAX_RESPONSE_BYTES as u64 {
                bail!("Linear response exceeded size limit");
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                    bail!("Linear response exceeded size limit");
                }
                bytes.extend_from_slice(&chunk);
            }
            if !status.is_success() {
                bail!("Linear API returned HTTP {status}");
            }
            let data: Value = serde_json::from_slice(&bytes).context("invalid Linear response")?;
            if let Some(errors) = data.get("errors").filter(|e| !e.is_null()) {
                bail!(
                    "Linear GraphQL error: {}",
                    errors.to_string().chars().take(1000).collect::<String>()
                );
            }
            return Ok((Some(data.get("data").cloned().unwrap_or(Value::Null)), etag));
        }
        bail!("Linear request retry limit exceeded")
    }

    async fn call_inner(&self, name: &str, a: Value) -> Result<Value> {
        let string = |key: &str| -> Result<&str> {
            a.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("{key} is required"))
        };
        match name {
            "get_issue" => {
                let id = string("identifier")?;
                let d = self.graphql("query($id:String!){ issue(id:$id){ id identifier title description url priority createdAt updatedAt assignee{name} state{name} team{key name} labels{nodes{name}} } }", json!({"id":id})).await?;
                d.get("issue")
                    .cloned()
                    .ok_or_else(|| anyhow!("issue not found"))
            }
            "search_issues" => {
                let filter = json!({
                    "team": a.get("team"), "assignee": a.get("assignee"), "state": a.get("state"),
                    "query": a.get("query")
                });
                self.graphql("query($filter:IssueFilter){ issues(filter:$filter, first:50){ nodes{id identifier title url priority updatedAt state{name} assignee{name} team{key} } } }", json!({"filter":filter})).await
            }
            "list_workflow_states" => {
                let team = string("team")?;
                self.graphql("query($team:String!){ team(id:$team){ states{nodes{id name type position}} } }", json!({"team":team})).await
            }
            "post_comment" => {
                let id = string("issue_id")?;
                let body = string("body")?;
                self.graphql("mutation($input:CommentCreateInput!){ commentCreate(input:$input){ success comment{id body url} } }", json!({"input":{"issueId":id,"body":body}})).await
            }
            "update_issue_state" => {
                let id = string("issue_id")?;
                let state = string("state_id")?;
                self.graphql("mutation($input:IssueUpdateInput!){ issueUpdate(id:$id,input:$input){ success issue{id identifier state{name}} } }", json!({"id":id,"input":{"stateId":state}})).await
            }
            "attach_pr_link" => {
                let id = string("issue_id")?;
                let url = string("url")?;
                let title = string("title")?;
                self.graphql("mutation($input:AttachmentCreateInput!){ attachmentCreate(input:$input){ success attachment{id url title} } }", json!({"input":{"issueId":id,"url":url,"title":title}})).await
            }
            _ => bail!("unknown tool: {name}"),
        }
    }

    pub fn tool_definitions() -> Vec<Value> {
        let defs = [
            (
                "get_issue",
                "Get a Linear issue by identifier.",
                json!({"identifier":{"type":"string","description":"Issue identifier, e.g. ENG-412"}}),
                json!(["identifier"]),
                true,
            ),
            (
                "search_issues",
                "Search Linear issues.",
                json!({"team":{"type":"string"},"assignee":{"type":"string"},"state":{"type":"string"},"query":{"type":"string"}}),
                json!([]),
                true,
            ),
            (
                "list_workflow_states",
                "List workflow states for a team.",
                json!({"team":{"type":"string"}}),
                json!(["team"]),
                true,
            ),
            (
                "post_comment",
                "Post a comment to an issue.",
                json!({"issue_id":{"type":"string"},"body":{"type":"string"}}),
                json!(["issue_id", "body"]),
                false,
            ),
            (
                "update_issue_state",
                "Update an issue's workflow state.",
                json!({"issue_id":{"type":"string"},"state_id":{"type":"string"}}),
                json!(["issue_id", "state_id"]),
                false,
            ),
            (
                "attach_pr_link",
                "Attach a pull request link to an issue.",
                json!({"issue_id":{"type":"string"},"url":{"type":"string"},"title":{"type":"string"}}),
                json!(["issue_id", "url", "title"]),
                false,
            ),
        ];
        defs.iter().map(|(name,description,properties,required,read_only)| json!({
            "name":name,"description":description,"inputSchema":{"type":"object","properties":properties,"required":required},
            "annotations":{"readOnlyHint":read_only}
        })).collect()
    }
}

#[feno_plugin_sdk::async_trait]
impl feno_plugin_sdk::ToolPlugin for Linear {
    fn tools(&self) -> Vec<Value> {
        Self::tool_definitions()
    }
    async fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        self.call_inner(name, arguments).await
    }
}

#[feno_plugin_sdk::async_trait]
impl Sep3415EventSource for Linear {
    fn descriptors(&self) -> Vec<EventDescriptor> {
        [
            ("issue.assigned", "Issues assigned to a user."),
            (
                "issue.state_changed",
                "Issues whose workflow state changed.",
            ),
            ("issue.comment_mention", "Comments mentioning a query."),
        ]
        .iter()
        .map(|(name, description)| EventDescriptor {
            name: (*name).into(),
            description: (*description).into(),
            input_schema: json!({"type":"object","properties":{
                "assignee_me":{"type":"boolean"},"team_key":{"type":"string"},
                "to_state":{"type":"string"},"mention_query":{"type":"string"}
            }}),
            delivery: vec![McpEventDeliveryMode::Poll],
        })
        .collect()
    }

    async fn poll_events(
        &self,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        _max_age_ms: Option<u64>,
        limit: usize,
    ) -> std::result::Result<EventsPollPage, Sep3415Error> {
        let scope = format!("{event_name}:{}", arguments);
        let codec = self.cursor.scoped(scope);
        if ![
            "issue.assigned",
            "issue.state_changed",
            "issue.comment_mention",
        ]
        .contains(&event_name)
        {
            return Err(Sep3415Error::invalid_params("unknown Linear event"));
        }
        let Some(cursor) = cursor else {
            // A sampled watermark avoids replaying issues/comments already present.
            return Ok(EventsPollPage::bootstrap(
                codec
                    .encode(now_ms(), "")
                    .map_err(|_| Sep3415Error::upstream("cursor encoding failed"))?,
            ));
        };
        let mark = codec
            .decode(cursor)
            .map_err(|_| Sep3415Error::InvalidCursor)?;
        let query_since = mark.ts_ms.saturating_sub(1_000);
        let since =
            time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(query_since) * 1_000_000)
                .map_err(|_| Sep3415Error::InvalidCursor)?
                .format(&time::format_description::well_known::Rfc3339)
                .map_err(|_| Sep3415Error::InvalidCursor)?;
        let (query, variables) = if event_name == "issue.comment_mention" {
            (
                "query($since:DateTime!){ comments(filter:{createdAt:{gt:$since}},first:100){nodes{id body createdAt issue{id identifier team{key}}}}}",
                json!({"since":since}),
            )
        } else {
            // Linear's IssueHistory contains actual state/assignee transitions; current
            // Issue.assignee/state alone cannot distinguish an update from a change.
            (
                "query($since:DateTime!){ viewer{id} issues(filter:{updatedAt:{gt:$since}},first:100){nodes{id identifier updatedAt team{key} history{nodes{id createdAt fromState{name} toState{name} fromAssignee{id name} toAssignee{id name}}}}}}",
                json!({"since":since}),
            )
        };
        let request_scope = format!("{query}\n{variables}");
        let (payload, new_etag) = self
            .graphql_conditional(query, variables, true)
            .await
            .map_err(|error| Sep3415Error::upstream(error.to_string()))?;
        if let Some(etag) = new_etag {
            *self.event_etag.lock().await = Some((request_scope, etag));
        }
        let Some(data) = payload else {
            return Ok(EventsPollPage {
                cursor: Some(cursor.to_owned()),
                next_poll_ms: Some(30_000),
                ..EventsPollPage::default()
            });
        };
        let mut found: Vec<(u64, String, String, Value)> = Vec::new();
        if event_name == "issue.comment_mention" {
            for c in data
                .pointer("/comments/nodes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let body = c.get("body").and_then(Value::as_str).unwrap_or("");
                let needle = arguments
                    .get("mention_query")
                    .and_then(Value::as_str)
                    .unwrap_or("@feno");
                if !body.to_lowercase().contains(&needle.to_lowercase()) {
                    continue;
                }
                if let Some(team) = arguments.get("team_key").and_then(Value::as_str)
                    && c.pointer("/issue/team/key").and_then(Value::as_str) != Some(team)
                {
                    continue;
                }
                if let Some((ms, stamp)) = timestamp(c, "createdAt") {
                    let id = c.get("id").and_then(Value::as_str).unwrap_or("");
                    let eid = format!("{event_name}:{id}");
                    if (ms, eid.clone()) > (mark.ts_ms, mark.last_id.clone()) {
                        found.push((ms, eid, stamp, c.clone()));
                    }
                }
            }
        } else {
            let viewer_id = data.pointer("/viewer/id").and_then(Value::as_str);
            for issue in data
                .pointer("/issues/nodes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(team) = arguments.get("team_key").and_then(Value::as_str)
                    && issue.pointer("/team/key").and_then(Value::as_str) != Some(team)
                {
                    continue;
                }
                for h in issue
                    .pointer("/history/nodes")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let changed = match event_name {
                        "issue.assigned" => {
                            h.get("fromAssignee") != h.get("toAssignee")
                                && (arguments.get("assignee_me").and_then(Value::as_bool)
                                    != Some(true)
                                    || viewer_id.is_some()
                                        && h.pointer("/toAssignee/id").and_then(Value::as_str)
                                            == viewer_id)
                        }
                        "issue.state_changed" => {
                            h.get("fromState") != h.get("toState")
                                && arguments
                                    .get("to_state")
                                    .and_then(Value::as_str)
                                    .is_none_or(|s| {
                                        h.pointer("/toState/name").and_then(Value::as_str)
                                            == Some(s)
                                    })
                        }
                        _ => false,
                    };
                    if !changed {
                        continue;
                    }
                    if let Some((ms, stamp)) = timestamp(h, "createdAt") {
                        let id = h.get("id").and_then(Value::as_str).unwrap_or("");
                        let eid = format!("{event_name}:{id}");
                        if (ms, eid.clone()) > (mark.ts_ms, mark.last_id.clone()) {
                            found.push((ms, eid, stamp, json!({"issue":issue,"change":h})));
                        }
                    }
                }
            }
        }
        found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        let take = limit.clamp(1, 100);
        let has_more = found.len() > take;
        found.truncate(take);
        let mut events = Vec::with_capacity(found.len());
        let mut next = cursor.to_owned();
        for (ms, eid, stamp, data) in found {
            next = codec
                .encode(ms, &eid)
                .map_err(|_| Sep3415Error::upstream("cursor encoding failed"))?;
            events.push(EventOccurrence {
                event_id: eid,
                name: event_name.into(),
                timestamp: stamp,
                data,
                cursor: Some(next.clone()),
            });
        }
        Ok(EventsPollPage {
            events,
            cursor: Some(next),
            has_more,
            next_poll_ms: Some(30_000),
            truncated: false,
        })
    }
}

fn timestamp(value: &Value, field: &str) -> Option<(u64, String)> {
    let stamp = value.get(field)?.as_str()?;
    let parsed =
        time::OffsetDateTime::parse(stamp, &time::format_description::well_known::Rfc3339).ok()?;
    Some((
        u64::try_from(parsed.unix_timestamp_nanos() / 1_000_000).ok()?,
        parsed
            .format(&time::format_description::well_known::Rfc3339)
            .ok()?,
    ))
}
