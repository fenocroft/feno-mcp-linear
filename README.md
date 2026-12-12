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

## Container or native binary

Build locally with rootless Podman (or replace `podman` with `docker`). The first command after the build checks the schema without any credentials.

```sh
podman build -t localhost/feno-mcp-linear:local .
podman run --rm --network=none localhost/feno-mcp-linear:local --tools-json
# Export the variables described above before launching the connector.
podman run --rm -i --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --env LINEAR_API_KEY \
  localhost/feno-mcp-linear:local
```

Use `-i` without a TTY: MCP JSON-RPC uses stdin and stdout. The image runs as UID 65532. Pass secrets by environment variable name at runtime, never as build arguments.

For a release with a published image, `feno plugin install linear --method container` and `feno plugin enable linear --agent <agent-id> --method container` select the catalog's pinned GHCR image. Use `--method binary` for a native archive. Both modes expose the same tools and require the same host policy. See the [catalog guide](https://github.com/fenocroft/feno-plugins#native-and-container-delivery).
