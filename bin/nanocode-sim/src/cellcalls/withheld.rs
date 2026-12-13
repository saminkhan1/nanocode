//! Full Claude and Gemini turns over scripted model wires, with [`Withholding`] installed: what the gate projects is
//! all a later model request carries, for a cell's notification, a cancelled turn's unread cell output (Claude hands
//! it back as the output of the `wait` in flight), and a background `run_command`'s completion notice (Gemini).

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, Nanocode, PromptRequest, Thinking, Tools,
    antigravity::{AntigravityHarness, Auth, Endpoint, GoogleBuilder, Route},
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::SessionStore,
    process::{ExecCommand, ExecCommandResult, ProcessFuture, ShellExecutor, WriteStdin},
};
use nanocode_sync::{Atom, Signal};
use serde_json::{Value, json};

use super::{CellCallsMutation, Withholding};
use crate::{
    executor::{Clock, Ended},
    sqlstore::SimSql,
    steercarry::{epoch, event_stream},
};

const RAW: &str = "RAW-CELL";
const CELL: &str = "WITHHELD-exec";
const NOTICE: &str = "WITHHELD-notice";
const DONE: &str = "done";
const WAITING: &str = "waiting for the build";
const BASE_URL: &str = "http://model.sim/v1";
const CLAUDE_MODEL: &str = "claude-haiku-5-5";
const GEMINI_MODEL: &str = "gemini-4-neon";
const RUNNING: &str = "Script running with cell ID ";
/// The cells build [`RAW`] when they run, so the model's own code, which later requests carry, never spells it.
const NOTIFY: &str = "notify(['RAW', 'CELL'].join('-') + ' note'); text('noted');";
const UNREAD: &str =
    "yield_control(); text(['RAW', 'CELL'].join('-') + ' partial'); await new Promise(() => {});";
const IDLE: &str = "yield_control(); await new Promise(() => {});";
const BUILD: &str = "notify(['RAW', 'CELL'].join('-') + ' note'); await tools.run_command({CommandLine: 'build', toolSummary: 'Build', WaitMsBeforeAsync: 500}); text('started');";
const WAIT_MS: u64 = 3_600_000;
const CELL_YIELD_MS: u64 = 10_000;
const BUILD_POLLS: u64 = 3;
const POLL: Duration = Duration::from_millis(250);
const CUT_AFTER: Duration = Duration::from_secs(1);
const NOTIFIED: &str = "0190f5a2-7c1e-7000-8000-00000057e101";
const CUT: &str = "0190f5a2-7c1e-7000-8000-00000057e102";
const BUILT: &str = "0190f5a2-7c1e-7000-8000-00000057e103";

#[derive(Clone, Copy)]
enum Reply {
    Exec(&'static str),
    Wait,
    Text(&'static str),
}

/// A model that answers each request with the next scripted reply (then [`DONE`]) and keeps every request body.
#[derive(Default)]
struct Wire {
    script: Atom<Vec<Reply>>,
    bodies: Atom<Vec<String>>,
    waiting: Signal,
}

impl Wire {
    fn scripted(script: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            script: Atom::new(script),
            ..Self::default()
        })
    }

    /// The next reply to `body`, with the id of the cell the last result reported running for a `wait`.
    fn next(&self, body: String) -> (Reply, Option<String>) {
        // The `wait` tool's own description spells RUNNING too, followed by `...`, not an id.
        let running = body
            .match_indices(RUNNING)
            .map(|(at, _)| {
                body[at + RUNNING.len()..]
                    .chars()
                    .take_while(char::is_ascii_alphanumeric)
                    .collect::<String>()
            })
            .filter(|id| !id.is_empty())
            .last();
        self.bodies.update(|bodies| bodies.push(body.clone()));
        let reply = self.script.update(|script| match script.is_empty() {
            true => Reply::Text(DONE),
            false => script.remove(0),
        });
        if matches!(reply, Reply::Wait) {
            self.waiting.fire();
        }
        (reply, running)
    }

    fn bodies(&self) -> Vec<String> {
        (*self.bodies.get()).clone()
    }
}

fn call(reply: Reply, running: Option<String>) -> Option<(&'static str, Value)> {
    match reply {
        Reply::Exec(code) => Some((
            "exec",
            json!({"code": code, "yield_time_ms": CELL_YIELD_MS}),
        )),
        Reply::Wait => Some((
            "wait",
            json!({"cell_id": running.unwrap_or_default(), "yield_time_ms": WAIT_MS}),
        )),
        Reply::Text(_) => None,
    }
}

struct ClaudeWire(Arc<Wire>);

impl HttpTransport for ClaudeWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let (reply, running) = self
                .0
                .next(String::from_utf8_lossy(request.body.as_bytes()).into_owned());
            let number = self.0.bodies.read(Vec::len);
            let (block, delta, stop) = match (call(reply, running), reply) {
                (Some((name, input)), _) => (
                    json!({"type": "tool_use", "id": format!("toolu_withheld{number}"), "name": name, "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": input.to_string()}),
                    "tool_use",
                ),
                (None, Reply::Text(text)) => (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": text}),
                    "end_turn",
                ),
                (None, _) => unreachable!("only a text reply makes no call"),
            };
            let sse = crate::server::events(CLAUDE_MODEL, "withheld", &block, Some(delta), stop);
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct GeminiWire(Arc<Wire>);

impl nanocode::http::Sender for GeminiWire {
    fn send(
        &self,
        request: nanocode::http::Request,
    ) -> nanocode::http::BoxFuture<'_, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let body = request.body.collect().await?;
            let (reply, running) = self.0.next(String::from_utf8_lossy(&body).into_owned());
            let part = match (call(reply, running), reply) {
                (Some((name, args)), _) => json!({"functionCall": {"name": name, "args": args}}),
                (None, Reply::Text(text)) => json!({"text": text}),
                (None, _) => unreachable!("only a text reply makes no call"),
            };
            let chunk = json!({
                "candidates": [{"content": {"role": "model", "parts": [part]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
                "modelVersion": GEMINI_MODEL,
            });
            let sse = format!("data: {chunk}\n\n");
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

/// A shell whose one command runs in the background and finishes, a few polls later, printing [`RAW`].
#[derive(Default)]
struct BuildShell {
    polls: AtomicU64,
}

const fn running(session: i64) -> ExecCommandResult {
    ExecCommandResult {
        error: None,
        chunk_id: None,
        wall_time_seconds: 0.0,
        exit_code: None,
        session_id: Some(session),
        original_token_count: None,
        output: String::new(),
        time_left_seconds: None,
    }
}

impl ShellExecutor for BuildShell {
    fn execute<'a>(
        &'a self,
        _command: ExecCommand,
        _workspace: &'a std::path::Path,
    ) -> ProcessFuture<'a, ExecCommandResult> {
        Box::pin(async { running(1) })
    }

    fn write_stdin(&self, request: WriteStdin) -> ProcessFuture<'_, ExecCommandResult> {
        Box::pin(async move {
            nanocode_platform::sleep(
                request
                    .yield_time_ms
                    .map_or(POLL, Duration::from_millis)
                    .min(POLL),
            )
            .await;
            let session = i64::from(request.session_id);
            if self.polls.fetch_add(1, Ordering::AcqRel) + 1 < BUILD_POLLS {
                return running(session);
            }
            let mut done = running(session);
            done.exit_code = Some(0);
            done.session_id = None;
            done.output = format!("{RAW} built");
            done
        })
    }

    fn terminate_all(&self) -> ProcessFuture<'_, ()> {
        Box::pin(async {})
    }

    fn terminate(&self, _session_id: i64, _caller: Option<String>) -> ProcessFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn gated(tools: Tools) -> Result<Tools, String> {
    tools
        .into_builder()
        .effect_gate(Arc::new(Withholding))
        .build()
        .map_err(|error| format!("tools: {error}"))
}

fn claude(wire: &Arc<Wire>, store: SessionStore) -> Result<Nanocode, String> {
    let client = ClaudeClient::messages_api(
        BASE_URL,
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(ClaudeWire(Arc::clone(wire)));
    let tools = Tools::builder()
        .without_defaults()
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    Nanocode::builder()
        .tools(gated(tools)?)
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(store)
        .claude(nanocode::ClaudeHarness::new(client).direct_tools_for(|_| false))
        .build()
        .map_err(|error| format!("claude runtime: {error}"))
}

async fn claude_agent(runtime: &Nanocode, session: &str) -> Result<nanocode::Agent, String> {
    let (agent, events) = runtime
        .spawn()
        .session_id(session)
        .backend::<nanocode::Claude>()
        .model(nanocode::ClaudeModel::Haiku55)
        .build()
        .await
        .map_err(|error| format!("claude spawn: {error}"))?;
    drop(events);
    Ok(agent)
}

fn clean(label: &str, bodies: &[String], replacement: &str) -> Result<(), String> {
    if bodies.is_empty()
        || bodies.iter().any(|body| body.contains(RAW))
        || !bodies.iter().any(|body| body.contains(replacement))
    {
        return Err(format!(
            "withheld_turns: {label}: later requests carry {} raw and {} replaced of {}: {:?}",
            bodies.iter().filter(|body| body.contains(RAW)).count(),
            bodies
                .iter()
                .filter(|body| body.contains(replacement))
                .count(),
            bodies.len(),
            bodies.last().map(|body| body
                .chars()
                .rev()
                .take(1_500)
                .collect::<String>()
                .chars()
                .rev()
                .collect::<String>())
        ));
    }
    Ok(())
}

/// A Claude cell's `notify` reaches the next request only as the gate's replacement.
async fn claude_notify(store: SessionStore) -> Result<(), String> {
    let wire = Wire::scripted(vec![Reply::Exec(NOTIFY)]);
    let runtime = claude(&wire, store)?;
    let agent = claude_agent(&runtime, NOTIFIED).await?;
    agent
        .prompt(PromptRequest::new("note it").request_id("withheld-notify"))
        .await
        .map_err(|error| format!("claude notify admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("claude notify: {error}"))?;
    clean("claude notify", &wire.bodies()[1..], CELL)
}

/// Turn 1 leaves cell 1's output unread and is cancelled during a `wait` on cell 2, so Claude ends that `wait` with
/// cell 1's partial output; turn 2's request carries the gate's replacement for it.
async fn claude_cut_off(store: SessionStore) -> Result<(), String> {
    let wire = Wire::scripted(vec![Reply::Exec(UNREAD), Reply::Exec(IDLE), Reply::Wait]);
    let runtime = claude(&wire, store)?;
    let agent = claude_agent(&runtime, CUT).await?;
    let turn = agent
        .prompt(PromptRequest::new("run the cells").request_id("withheld-cut"))
        .await
        .map_err(|error| format!("claude cut admit: {error}"))?;
    wire.waiting.wait().await;
    nanocode_platform::sleep(CUT_AFTER).await;
    turn.cancel()
        .await
        .map_err(|error| format!("claude cut cancel: {error}"))?;
    let _ = turn.result().await;
    let sent = wire.bodies.read(Vec::len);
    agent
        .prompt(PromptRequest::new("go on").request_id("withheld-next"))
        .await
        .map_err(|error| format!("claude next admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("claude next: {error}"))?;
    clean("claude cut-off cell", &wire.bodies()[sent..], CELL)
}

/// A Gemini cell notifies and starts a background `run_command`; the next request carries the notification's
/// replacement, and the request after the command finishes carries its notice's.
async fn gemini_notices(store: SessionStore) -> Result<(), String> {
    let wire = Wire::scripted(vec![Reply::Exec(BUILD), Reply::Text(WAITING)]);
    let tools = nanocode::antigravity::host_tools(
        std::env::temp_dir(),
        std::env::temp_dir().join("nanocode-sim-withheld"),
        Arc::new(crate::antigravitydurable::NoFiles),
        Arc::new(BuildShell::default()),
    )
    .map_err(|error| format!("antigravity tools: {error}"))?;
    let runtime = Nanocode::builder()
        .tools(gated(tools)?)
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(store)
        .google(
            AntigravityHarness::new()
                .direct_tools_for(|_| false)
                .endpoint(Endpoint {
                    base_url: "http://model.sim".to_owned(),
                    auth: Auth::ApiKey("sim".to_owned()),
                    user_agent: "sim".to_owned(),
                    route: Route::GeminiApi,
                    notice: None,
                })
                .sender(Arc::new(GeminiWire(Arc::clone(&wire))))
                .app_data(std::env::temp_dir().join("nanocode-sim-withheld")),
        )
        .for_backend::<crate::antigravitydurable::Gemini>()
        .model(GEMINI_MODEL)
        .build()
        .map_err(|error| format!("gemini runtime: {error}"))?;
    let (agent, events) = runtime
        .spawn()
        .session_id(BUILT)
        .build()
        .await
        .map_err(|error| format!("gemini spawn: {error}"))?;
    drop(events);
    agent
        .prompt(PromptRequest::new("build it").request_id("withheld-build"))
        .await
        .map_err(|error| format!("gemini admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("gemini build: {error}"))?;
    let bodies = wire.bodies();
    clean("gemini notify", bodies.get(1..2).unwrap_or_default(), CELL)?;
    clean(
        "gemini run_command notice",
        bodies.get(2..).unwrap_or_default(),
        NOTICE,
    )
}

/// Each check on its own clock and executor; the first that fails names what reached a model raw.
pub(super) fn turns(seed: u64, mutation: CellCallsMutation) -> Result<(), String> {
    type Check = fn(SessionStore) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>>>>;
    let checks: [(&str, Check); 3] = [
        ("claude notify", |store| Box::pin(claude_notify(store))),
        ("claude cut-off cell", |store| {
            Box::pin(claude_cut_off(store))
        }),
        ("gemini notices", |store| Box::pin(gemini_notices(store))),
    ];
    for (label, check) in checks {
        nanocode_tool_runtime::sim::mutate(match mutation {
            CellCallsMutation::KeepsRaw => nanocode_tool_runtime::sim::Mutation::KeepsRaw,
            _ => nanocode_tool_runtime::sim::Mutation::None,
        });
        let clock = Clock::new();
        crate::host::enter(seed, &clock);
        let store = nanocode::session_store(SimSql::open(seed, &clock).store())
            .map_err(|error| format!("withheld_turns: {label}: session store: {error}"))?;
        match epoch(seed, &clock, label, check(store)) {
            (_, Some(result)) => result?,
            (ended, None) => {
                if !matches!(ended, Ended::Finished) {
                    return Err(format!(
                        "withheld_turns: {label} ended {ended:?} without a result"
                    ));
                }
                return Err(format!("withheld_turns: {label} finished without a result"));
            }
        }
    }
    Ok(())
}
