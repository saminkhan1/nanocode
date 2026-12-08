#![cfg(unix)]

use std::{os::unix::fs::PermissionsExt, path::PathBuf, sync::Arc, time::Duration};

use nanocode_tool_provider::DynamicToolProvider;
use nanocode_tool_runtime::mcp::{Mcp, McpServer};

/// A stdio MCP server that waits before its handshake, so discovery is still running when a call arrives.
fn slow_server() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nanocode-mcp-resolve-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("server");
    std::fs::write(
        &script,
        r#"#!/bin/sh
sleep 1
read -r _
echo '{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"slow","version":"1"}}}'
read -r _
read -r _
echo '{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}}'
while read -r _; do :; done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn run<F: std::future::Future<Output = ()>>(test: F) {
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a runtime")
        .block_on(test);
}

/// The registry asks `resolve` about a name no provider lists yet; an MCP provider must wait for its own
/// discovery (starting an on-demand server) instead of answering `false` while `tools/list` is in flight.
#[test]
fn resolve_waits_for_discovery_and_answers_only_for_its_own_servers() {
    for on_demand in [false, true] {
        run(async move {
            let builder = Mcp::builder().server(
                "slow",
                McpServer::stdio(slow_server().display().to_string()),
            );
            let builder = if on_demand {
                builder.on_demand()
            } else {
                builder
            };
            let provider: Arc<dyn DynamicToolProvider> = Arc::new(builder.build().unwrap());
            provider.start();
            assert!(
                !provider.contains("mcp__slow__echo"),
                "discovery is still running"
            );

            let started = std::time::Instant::now();
            assert!(!provider.resolve("mcp__other__echo").await);
            assert!(!provider.resolve("stage_write").await);
            assert!(
                started.elapsed() < Duration::from_millis(500),
                "a name outside its servers is answered without waiting"
            );

            assert!(
                provider.resolve("mcp__slow__echo").await,
                "on_demand={on_demand}: a tool its server lists resolves once discovery ends"
            );
            assert!(provider.contains("mcp__slow__echo"));
            assert!(!provider.resolve("mcp__slow__missing").await);
        });
    }
}
