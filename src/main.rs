use anyhow::Result;
use feno_mcp_linear::Linear;

#[tokio::main]
async fn main() -> Result<()> {
    feno_plugin_sdk::init_tracing();
    if feno_plugin_sdk::handle_tools_json(Linear::tool_definitions)? {
        return Ok(());
    }
    let plugin = Linear::from_env()?;
    feno_plugin_sdk::serve_tools_events(plugin).await
}
