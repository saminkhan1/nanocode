#![cfg(unix)]

use std::{os::unix::fs::PermissionsExt, path::PathBuf, sync::Arc, time::Duration};

use nanocode_tool_provider::DynamicToolProvider;
use nanocode_tool_runtime::mcp::{Mcp, McpServer};
use nanocode_tools::ToolContext;
use serde_json::json;

/// A stdio MCP server listing one tool, `echo`, that runs `before` ahead of its handshake and `call` on each call.
fn server(name: &str, before: &str, call: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nanocode-mcp-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("server");
    std::fs::write(
        &script,
        format!(
            r#"#!/bin/sh
{before}
read -r _
echo '{{"jsonrpc":"2.0","id":0,"result":{{"protocolVersion":"2025-11-25","capabilities":{{"tools":{{}}}},"serverInfo":{{"name":"fake","version":"1"}}}}}}'
read -r _
read -r _
echo '{{"jsonrpc":"2.0","id":1,"result":{{"tools":[{{"name":"echo","inputSchema":{{"type":"object"}}}}]}}}}'
while read -r call; do
{call}
done
"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

/// Waits before its handshake, so discovery is still running when a call arrives.
fn slow_server() -> PathBuf {
    server("resolve", "sleep 1", ":")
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

/// A call the server received and never answered (it died mid-call, or the call timed out) may have run, so its error
/// carries the `outcome_unknown` marker; a call never sent (the server is gone) and a tool's own failure do not.
#[test]
fn a_call_lost_after_sending_is_marked_outcome_unknown() {
    run(async {
        let lost = server(
            "lost",
            ":",
            "printf '%s\\n' \"$call\" > \"$0.call\"; exit 0",
        );
        let silent = server("silent", ":", "sleep 30");
        let failed = server(
            "failed",
            ":",
            r#"echo '{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"no"}],"isError":true}}'"#,
        );
        async fn call(mcp: &Mcp) -> Option<nanocode_tools::ToolOutput> {
            let context = ToolContext::new("test", "session", "call-1", &[], usize::MAX);
            mcp.execute("mcp__fake__echo", json!({}), context).await
        }
        let mut outputs = Vec::new();
        for (script, timeout) in [
            (&lost, None),
            (&silent, Some(Duration::from_millis(300))),
            (&failed, None),
        ] {
            let config = McpServer::stdio(script.display().to_string());
            let config = match timeout {
                Some(timeout) => config.tool_timeout(timeout),
                None => config,
            };
            let mcp = Mcp::builder().server("fake", config).build().unwrap();
            mcp.start();
            assert!(mcp.resolve("mcp__fake__echo").await);
            outputs.push(call(&mcp).await.unwrap());
            if script == &lost {
                // The server exited with the first call, so this one is never sent.
                outputs.push(call(&mcp).await.unwrap());
            }
        }
        assert!(
            lost.with_extension("call").exists(),
            "the server received the call"
        );
        let marked: Vec<_> = outputs
            .iter()
            .map(|output| {
                assert!(!output.success, "{:?}", output.structured_result());
                output.structured_result()["outcome_unknown"] == true
            })
            .collect();
        assert_eq!(
            marked,
            [true, false, true, false],
            "lost, then unsent; timed out; answered with a failure"
        );
    });
}
