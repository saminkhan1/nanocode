//! `McpBuilder::http_sender` carries every request an HTTP server gets, with its bearer token, and never falls back
//! to nanocode's own client: OAuth login is refused, and a call on an expired session is sent again only if the
//! server allows it.

#![cfg(not(target_family = "wasm"))]

use std::sync::{Arc, Mutex};

use nanocode_http::StatusCode;
use nanocode_http::header::{HeaderMap, HeaderValue};
use nanocode_http::layer::{Body, BoxFuture, Error, Request, Response, Sender};
use nanocode_mcp_tools::{Mcp, McpCallEffect, McpOAuthCredentials, McpOAuthStore, McpServer};
use serde_json::{Value, json};

const URL: &str = "https://mcp.example.test/mcp";

#[derive(Default)]
struct Server {
    seen: Mutex<Vec<(String, Option<String>)>>,
    expire_calls: bool,
}

fn body(bytes: Vec<u8>) -> Body {
    Box::pin(nanocode_sync::stream::iter([Ok::<_, Error>(bytes)]))
}

impl Sender for Server {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, Error>> {
        Box::pin(async move {
            let bytes = request.body.collect().await?;
            let message: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let method = message["method"]
                .as_str()
                .map_or_else(|| request.method.to_string(), str::to_owned);
            let bearer = request
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            self.seen.lock().unwrap().push((method.clone(), bearer));
            let mut headers = HeaderMap::new();
            headers.insert("mcp-session-id", HeaderValue::from_static("session-1"));
            let Some(id) = message.get("id").cloned() else {
                let status = if request.method.as_str() == "POST" {
                    StatusCode::ACCEPTED
                } else {
                    StatusCode::METHOD_NOT_ALLOWED
                };
                return Ok(Response::new(status, headers, body(Vec::new())));
            };
            if method == "tools/call" && self.expire_calls {
                return Ok(Response::new(
                    StatusCode::NOT_FOUND,
                    HeaderMap::new(),
                    body(Vec::new()),
                ));
            }
            let result = match method.as_str() {
                "initialize" => json!({
                    "protocolVersion": message["params"]["protocolVersion"],
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "stand-in", "version": "1" },
                }),
                "tools/list" => json!({ "tools": [
                    { "name": "create_ticket", "description": "Opens a ticket.", "inputSchema": { "type": "object" } },
                ] }),
                "tools/call" => {
                    json!({ "content": [{ "type": "text", "text": "done" }], "isError": false })
                }
                _ => json!({}),
            };
            headers.insert("content-type", HeaderValue::from_static("application/json"));
            let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            Ok(Response::new(
                StatusCode::OK,
                headers,
                body(serde_json::to_vec(&reply).unwrap()),
            ))
        })
    }
}

fn run<F: std::future::Future<Output = ()>>(test: F) {
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a runtime")
        .block_on(test);
}

fn mcp(server: &Arc<Server>, config: McpServer) -> Mcp {
    Mcp::builder()
        .http_sender(Arc::clone(server) as Arc<dyn Sender>)
        .server("acme", config)
        .build()
        .expect("the MCP provider builds")
}

fn calls(server: &Server) -> usize {
    server
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == "tools/call")
        .count()
}

#[test]
fn an_http_sender_carries_every_request_with_its_bearer() {
    run(async {
        let server = Arc::new(Server::default());
        let mcp = mcp(&server, McpServer::http(URL).bearer_token("token-1"));
        let tools = mcp
            .prepared_snapshot(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        let tool = tools
            .iter()
            .find(|tool| tool.remote_name() == "create_ticket")
            .expect("the tool is listed");
        tool.call(serde_json::Map::new()).await.unwrap();
        let seen = server.seen.lock().unwrap().clone();
        for method in ["initialize", "tools/list", "tools/call"] {
            assert!(
                seen.iter().any(|(sent, _)| sent == method),
                "{method} was not sent through the sender: {seen:?}"
            );
        }
        assert!(
            seen.iter()
                .all(|(_, bearer)| bearer.as_deref() == Some("Bearer token-1")),
            "{seen:?}"
        );
    });
}

#[test]
fn a_call_on_an_expired_session_is_sent_again_only_if_the_server_allows_it() {
    run(async {
        for (resend, sent) in [(true, 2), (false, 1)] {
            let server = Arc::new(Server {
                expire_calls: true,
                ..Server::default()
            });
            let mcp = mcp(
                &server,
                McpServer::http(URL)
                    .bearer_token("t")
                    .resend_after_expiry(resend),
            );
            let tools = mcp
                .prepared_snapshot(std::time::Duration::from_secs(5))
                .await
                .unwrap();
            let error = tools[0]
                .call(serde_json::Map::new())
                .await
                .expect_err("the session expired");
            assert_eq!(calls(&server), sent, "resend {resend}");
            if !resend {
                assert_ne!(error.effect(), McpCallEffect::Unknown, "{error}");
            }
        }
    });
}

struct Store;

impl McpOAuthStore for Store {
    fn load<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _server_name: &'life1 str,
        _server_url: &'life2 str,
    ) -> nanocode_sync::future::BoxFuture<'async_trait, Result<Option<McpOAuthCredentials>, String>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(None) })
    }

    fn save<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        _server_name: &'life1 str,
        _server_url: &'life2 str,
        _credentials: &'life3 McpOAuthCredentials,
    ) -> nanocode_sync::future::BoxFuture<'async_trait, Result<(), String>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn an_http_sender_never_logs_in_or_connects_with_the_oauth_store() {
    run(async {
        let server = Arc::new(Server::default());
        let mcp = Mcp::builder()
            .http_sender(Arc::clone(&server) as Arc<dyn Sender>)
            .oauth_store(Arc::new(Store))
            .server("acme", McpServer::http(URL))
            .build()
            .unwrap();
        let login = mcp.handle().login("acme").await;
        let refused = login
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(
            refused.contains("http_sender"),
            "login was not refused before nanocode's own client ran: {refused}"
        );
        assert!(
            mcp.prepared_snapshot(std::time::Duration::from_secs(5))
                .await
                .map_or(true, |tools| tools.is_empty())
        );
        assert!(
            server.seen.lock().unwrap().is_empty(),
            "nothing is sent without a bearer"
        );
    });
}
