# feno-mcp-linear

A compact Linear GraphQL MCP adapter for Feno. Set `LINEAR_API_KEY` and run
`feno-mcp-linear`; the API key is sent only to `https://api.linear.app/graphql`.
Use `LINEAR_CURSOR_KEY` to keep SEP-3415 cursors stable when rotating API keys.
`--tools-json` prints the six tool definitions without requiring credentials.

## Tools

`get_issue(identifier)`, `search_issues(team?, assignee?, state?, query?)`,
`list_workflow_states(team)`, `post_comment(issue_id, body)`,
`update_issue_state(issue_id, state_id)`, and
`attach_pr_link(issue_id, url, title)`.

Reads are marked read-only. Commenting, state changes, and attaching links are
mutations. Event subscriptions provide `issue.assigned`, `issue.state_changed`,
and `issue.comment_mention` via SEP-3415 polling. Mention polling defaults to
`@feno` when `mention_query` is omitted.

Set `LINEAR_API_URL` only when deliberately targeting a trusted compatible
endpoint (the default is Linear Cloud). The adapter bounds response sizes and
request timeouts; never put API credentials in arguments or endpoint URLs.

## Development

Run `cargo test`. Tests use a local mock server and synthetic data only.
