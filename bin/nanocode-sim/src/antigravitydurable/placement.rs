use super::*;
use nanocode::claude::transport::{
    HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport,
};
use nanocode::{Agent, ModelSelection, agent::SpawnOptions};
use nanocode_home::SessionEnvironment;
use nanocode_process_contracts::{
    ExecCommand, ExecCommandResult, ProcessFuture, ShellExecutor, WriteStdin,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

const RUNTIME: &str = "/";
const OVERRIDE: &str = "/nanocode-sim/placement/destination";
const CHILD: &str = "/nanocode-sim/placement/child";
const CHILD_TEXT: &str = "child fixture contents";
const FIXTURE: &str = "workspace.txt";
const COMMAND: &str = "printf placed > placement.txt; cat workspace.txt";
const FALLBACK_TEXT: &str = "runtime fixture contents";
const OVERRIDE_TEXT: &str = "antigravity fixture contents";
const READ: &str = "Read workspace.txt";

struct Placement {
    next: Atom<PathBuf>,
    sessions: Atom<BTreeMap<String, PathBuf>>,
    /// Places only the root it started and, through the parent each one reports under that root, the root's
    /// descendants, and refuses any session it cannot place, the way a host that fails closed does. Otherwise
    /// every session gets the next directory on first sight.
    root: Option<String>,
}

impl Placement {
    fn new(path: &str) -> Self {
        Self {
            next: Atom::new(PathBuf::from(path)),
            sessions: Atom::new(BTreeMap::new()),
            root: None,
        }
    }

    fn by_root(root: &str, path: &str) -> Self {
        Self {
            next: Atom::new(PathBuf::from(path)),
            sessions: Atom::new(BTreeMap::from([(root.to_owned(), PathBuf::from(path))])),
            root: Some(root.to_owned()),
        }
    }

    fn directory(&self, session: &SessionEnvironment) -> Result<PathBuf, String> {
        if let Some(root) = &self.root {
            return self.sessions.update(|sessions| {
                let reported = session.root_session_id() == root;
                if let Some(directory) = sessions.get(session.session_id()).filter(|_| reported) {
                    return Ok(directory.clone());
                }
                let directory = session
                    .parent_session_id()
                    .filter(|_| reported)
                    .and_then(|parent| sessions.get(parent))
                    .cloned()
                    .ok_or_else(|| {
                        format!(
                            "placement: cannot place session {} reporting root {} and parent {:?}",
                            session.session_id(),
                            session.root_session_id(),
                            session.parent_session_id()
                        )
                    })?;
                sessions.insert(session.session_id().to_owned(), directory.clone());
                Ok(directory)
            });
        }
        Ok(self.sessions.update(|sessions| {
            sessions
                .entry(session.session_id().to_owned())
                .or_insert_with(|| self.next.get().as_ref().clone())
                .clone()
        }))
    }
}

struct ProbeShell(Arc<Atom<Vec<PathBuf>>>);

impl ShellExecutor for ProbeShell {
    fn execute<'a>(
        &'a self,
        command: ExecCommand,
        workspace: &'a Path,
    ) -> ProcessFuture<'a, ExecCommandResult> {
        Box::pin(async move {
            if command.script != COMMAND || command.workdir.as_deref() != workspace.to_str() {
                return refused();
            }
            let target = workspace.join(FIXTURE);
            let runtime = Path::new(RUNTIME).join(FIXTURE);
            let antigravity = Path::new(OVERRIDE).join(FIXTURE);
            let child = Path::new(CHILD).join(FIXTURE);
            let output = match target {
                path if path == runtime => FALLBACK_TEXT,
                path if path == antigravity => OVERRIDE_TEXT,
                path if path == child => CHILD_TEXT,
                _ => return refused(),
            };
            self.0
                .update(|writes| writes.push(workspace.join("placement.txt")));
            ExecCommandResult {
                error: None,
                exit_code: Some(0),
                output: output.to_owned(),
                chunk_id: None,
                wall_time_seconds: 0.0,
                session_id: None,
                original_token_count: None,
                time_left_seconds: None,
            }
        })
    }

    fn write_stdin(&self, request: WriteStdin) -> ProcessFuture<'_, ExecCommandResult> {
        NoShell.write_stdin(request)
    }

    fn terminate_all(&self) -> ProcessFuture<'_, ()> {
        NoShell.terminate_all()
    }
}

#[derive(Default)]
struct ProbeModel {
    calls: AtomicU64,
    writes: Arc<Atom<Vec<PathBuf>>>,
}

impl nanocode_http::layer::Sender for ProbeModel {
    fn send(
        &self,
        request: nanocode_http::layer::Request,
    ) -> nanocode_http::layer::BoxFuture<
        '_,
        Result<nanocode_http::layer::Response, nanocode_http::layer::Error>,
    > {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::AcqRel);
            let body: Value = serde_json::from_slice(&request.body.collect().await?)
                .map_err(|error| nanocode_http::layer::Error::new(error.to_string()))?;
            let last = body["contents"].as_array().and_then(|parts| parts.last());
            let last = last.ok_or_else(|| nanocode_http::layer::Error::new("no content"))?;
            let content = last.to_string();
            let advertised = body["systemInstruction"]["parts"][0]["text"]
                .as_str()
                .and_then(|text| {
                    text.lines()
                        .find_map(|line| line.strip_prefix("Command Working Directory: "))
                });
            let parts = if content.contains(READ) {
                vec![json!({"functionCall": {"name": "run_command", "args": {
                    "CommandLine": COMMAND,
                    "toolSummary": "Read workspace fixture",
                    "WaitMsBeforeAsync": 500,
                }}})]
            } else {
                let text = [
                    (RUNTIME, FALLBACK_TEXT),
                    (OVERRIDE, OVERRIDE_TEXT),
                    (CHILD, CHILD_TEXT),
                ]
                .into_iter()
                .find(|(path, text)| advertised == Some(*path) && content.contains(text))
                .map(|(_, text)| text)
                .ok_or_else(|| {
                    nanocode_http::layer::Error::new(
                        "command fixture output does not match the advertised directory",
                    )
                })?;
                vec![json!({"text": text})]
            };
            Ok(model_response(parts, true))
        })
    }
}

struct CodexModel(Arc<ProbeModel>);
struct ClaudeModel(Arc<ProbeModel>);

fn answer(body: &Value, key: &str) -> Result<Option<&'static str>, String> {
    let last = body[key]
        .as_array()
        .and_then(|items| items.iter().rev().find(|item| item["role"] != "system"))
        .ok_or("placement: no provider content")?
        .to_string();
    if last.contains("Prepare placement checkpoint") {
        return Ok(Some(DONE));
    }
    let encoded = body.to_string();
    let expected = [CHILD, OVERRIDE]
        .into_iter()
        .find(|path| {
            if key == "messages" {
                encoded.contains(&format!(" - Primary working directory: {path}"))
            } else {
                encoded.contains(path)
            }
        })
        .ok_or_else(|| format!("placement: provider {key} did not advertise a placed cwd"))?;
    if last.contains(READ) {
        return Ok(None);
    }
    let text = if expected == CHILD {
        CHILD_TEXT
    } else {
        OVERRIDE_TEXT
    };
    if !last.contains(text) {
        return Err(format!(
            "placement: provider {key} did not receive {text:?}: {last}"
        ));
    }
    Ok(Some(text))
}

impl HttpTransport for ClaudeModel {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let call = self.0.calls.fetch_add(1, Ordering::AcqRel);
            let body: Value = serde_json::from_slice(request.body.as_bytes()).map_err(|error| {
                HttpError::Transport {
                    detail: error.to_string(),
                    unsent: true,
                    retryable: false,
                    timeout: false,
                }
            })?;
            let reply = answer(&body, "messages").map_err(|message| HttpError::Transport {
                detail: message,
                unsent: true,
                retryable: false,
                timeout: false,
            })?;
            let (block, delta, stop) = match reply {
                Some(text) => (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": text}),
                    "end_turn",
                ),
                None => (
                    json!({"type": "tool_use", "id": format!("toolu_placement_{call}"),
                    "name": "run_command", "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": json!({
                        "CommandLine": COMMAND, "toolSummary": "Placement probe",
                        "WaitMsBeforeAsync": 500}).to_string()}),
                    "tool_use",
                ),
            };
            let body = crate::server::events(
                "claude-haiku-5-5",
                &format!("placement_{call}"),
                &block,
                Some(delta),
                stop,
            );
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(body.into_bytes()) },
                )),
            ))
        })
    }
}

impl nanocode::http::Layer for CodexModel {
    fn send<'a>(
        &'a self,
        request: nanocode::http::Request,
        _next: nanocode::http::Next<'a>,
    ) -> nanocode::http::BoxFuture<'a, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let call = self.0.calls.fetch_add(1, Ordering::AcqRel);
            let body: Value = serde_json::from_slice(&request.body.collect().await?)
                .map_err(|error| nanocode::http::Error::new(error.to_string()))?;
            let reply = answer(&body, "input").map_err(nanocode::http::Error::new)?;
            let item = match reply {
                Some(text) => {
                    json!({"type": "message", "id": format!("msg_placement_{call}"), "role": "assistant",
                    "content": [{"type": "output_text", "text": text}]})
                }
                None => {
                    json!({"type": "function_call", "id": format!("fc_placement_{call}"), "call_id": format!("call_placement_{call}"),
                    "name": "run_command", "arguments": json!({"CommandLine": COMMAND,
                    "toolSummary": "Placement probe", "WaitMsBeforeAsync": 500}).to_string()})
                }
            };
            let events = [
                json!({"type": "response.created", "response": {"id": format!("resp_placement_{call}")}}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                json!({"type": "response.completed", "response": {"id": format!("resp_placement_{call}"),
                    "status": "completed", "output": [], "usage": {"input_tokens": 1,
                    "output_tokens": 1, "total_tokens": 2}}}),
            ];
            let body = events
                .iter()
                .map(|event| {
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap_or_default()
                    )
                })
                .collect::<String>();
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(body.into_bytes()) },
                )),
            ))
        })
    }
}

fn runtime_for(
    model: Arc<ProbeModel>,
    store: SessionStore,
    placement: Option<Arc<Placement>>,
    mutation: AntigravityMutation,
) -> Result<Nanocode, String> {
    let placed = placement.is_some();
    let placement = placement.unwrap_or_else(|| Arc::new(Placement::new(RUNTIME)));
    let tools_placement = Arc::clone(&placement);
    let writes = Arc::clone(&model.writes);
    let claude = nanocode::ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| error.to_string())?
    .with_transport(ClaudeModel(Arc::clone(&model)));
    let codex = nanocode::OpenAi::builder(nanocode::codex::OpenAiAuth::api_key("sk-sim"))
        .api_base_url("http://model.sim")
        .transport(nanocode::codex::transport::ResponsesTransport::Https)
        .http_layer(CodexModel(Arc::clone(&model)))
        .build()
        .map_err(|error| error.to_string())?;
    let builder = Nanocode::builder()
        .tools_factory(move |handle| {
            nanocode::antigravity::host_tools(
                tools_placement
                    .directory(&handle.session_environment())
                    .map_err(nanocode_tool_host::ToolsBuildError::HostInitialization)?,
                PathBuf::from("/nanocode-sim/placement/log"),
                Arc::new(NoFiles),
                Arc::new(ProbeShell(Arc::clone(&writes))),
            )
        })
        .runner_management(false)
        .workspace(RUNTIME)
        .durability(store)
        .openai(
            nanocode::CodexHarness::new(codex)
                .headless(true)
                .direct_tools_for(|_| true),
        )
        .claude(nanocode::ClaudeHarness::new(claude).direct_tools_for(|_| true))
        .google(harness(model, true))
        .for_backend::<Gemini>()
        .model(MODEL);
    let builder = if placed && mutation != AntigravityMutation::IgnorePlacementResolver {
        builder.working_directory_resolver(move |session: &SessionEnvironment| {
            placement
                .directory(session)
                .map(Some)
                .map_err(nanocode::NanocodeError::InvalidRequest)
        })
    } else if placed {
        builder
    } else {
        builder.working_directory_resolver(|_session: &SessionEnvironment| Ok(None))
    };
    builder.build().map_err(|error| error.to_string())
}

async fn check(agent: &Agent, path: &str, expected: &str) -> Result<(), String> {
    let result = agent
        .prompt(PromptRequest::new(READ))
        .await
        .map_err(|error| format!("{path} admission: {error}"))?
        .result()
        .await
        .map_err(|error| format!("{path} turn: {error}"))?;
    if result.final_message != expected {
        return Err(format!(
            "{path} read {:?}, expected {expected:?}",
            result.final_message
        ));
    }
    Ok(())
}

async fn context(agent: &Agent, expected: &str) -> Result<(), String> {
    if agent.harness_family() != nanocode::HarnessFamily::Codex {
        return Ok(());
    }
    let context = agent.context().await.map_err(|error| error.to_string())?;
    if context.workspace() != expected {
        return Err(format!(
            "placement: session {} uses {:?}, expected {expected:?}",
            agent.session_id(),
            context.workspace()
        ));
    }
    Ok(())
}

async fn children(fork: &Agent, placement: &Placement) -> Result<(), String> {
    let (same, _) = fork.spawn().await.map_err(|error| error.to_string())?;
    context(&same, OVERRIDE).await?;
    check(&same, "same-harness child", OVERRIDE_TEXT).await?;
    let (child, _) = fork
        .spawn_with(SpawnOptions::new().harness_model(AntigravityHarness::selection(MODEL)))
        .await
        .map_err(|error| error.to_string())?;
    check(&child, "placed cross-harness child", OVERRIDE_TEXT).await?;
    let (claude, _) = fork
        .spawn_with(
            SpawnOptions::new()
                .harness_model(ModelSelection::Claude(nanocode::ClaudeModel::Haiku55)),
        )
        .await
        .map_err(|error| error.to_string())?;
    context(&claude, OVERRIDE).await?;
    check(&claude, "cross-harness Claude child", OVERRIDE_TEXT).await?;
    let (codex, _) = fork
        .spawn_with(
            SpawnOptions::new().harness_model(ModelSelection::Codex(nanocode::codex::Model::Luna)),
        )
        .await
        .map_err(|error| error.to_string())?;
    context(&codex, OVERRIDE).await?;
    check(&codex, "explicit Codex child", OVERRIDE_TEXT).await?;
    placement.next.set(PathBuf::from(CHILD));
    let (own, _) = child.spawn().await.map_err(|error| error.to_string())?;
    check(&own, "child with its own placement", CHILD_TEXT).await?;
    Ok(())
}

/// Where a lineage case keeps its sessions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    /// A session store with checkpoints.
    Store,
    /// A store that keeps only facts, in the root's family.
    Facts,
}

async fn store_for(
    media: &Media,
    kept: Kept,
    root: &ModelSelection,
) -> Result<SessionStore, String> {
    let extract: Arc<dyn nanocode_gates::Extract> = match kept {
        Kept::Store => return Ok(media.open(Store::Kv).await?.0),
        Kept::Facts if root.as_codex().is_some() => Arc::new(
            nanocode_backend_codex::durability::CodexExtract::new(false, Vec::new()),
        ),
        Kept::Facts if root.family() == nanocode::HarnessFamily::Claude => {
            Arc::new(nanocode::claude::durability::ClaudeExtract::new(Vec::new()))
        }
        Kept::Facts => return Ok(media.open(Store::GateLog).await?.0),
    };
    let facts = Arc::new(GateFacts::new(GateConfig {
        store: Arc::clone(&media.gates) as SharedGates,
        policy: nanocode_gates::Policy {
            codec: Codec::Plain,
            at_risk: Default::default(),
            seen: Window::Turns(8),
            thinking: nanocode_gatelog::ThinkingRetention::Session,
        },
        extract,
        tools: Arc::new(NoEffects),
        workspace: None,
    }));
    nanocode::session_store(GateStateStore::new(facts))
        .map_err(|error| format!("session store: {error}"))
}

/// A host that placed only the root session it started: every child, of any family, and a child's own child
/// report that root as their lineage, so each runs in the root's directory, and so does each of them reopened,
/// on the same runtime and after a restart.
async fn lineage_case(
    model: Arc<ProbeModel>,
    media: &Media,
    mutation: AntigravityMutation,
    root_model: ModelSelection,
    kept: Kept,
) -> Result<(), String> {
    let writes_before = model.writes.get().len();
    let store = store_for(media, kept, &root_model).await?;
    let root_id = nanocode_platform::uuid_v7().to_string();
    let placement = Arc::new(Placement::by_root(&root_id, OVERRIDE));
    let runtime = runtime_for(
        Arc::clone(&model),
        store.clone(),
        Some(Arc::clone(&placement)),
        mutation,
    )?;
    let (root, _) = runtime
        .spawn()
        .session_id(&root_id)
        .harness_model(root_model)
        .build()
        .await
        .map_err(|error| error.to_string())?;
    context(&root, OVERRIDE).await?;
    check(&root, "placed root", OVERRIDE_TEXT).await?;
    let mut checks = 1;
    let families = [
        ("same-harness", SpawnOptions::new()),
        (
            "Antigravity",
            SpawnOptions::new().harness_model(AntigravityHarness::selection(MODEL)),
        ),
        (
            "Claude",
            SpawnOptions::new()
                .harness_model(ModelSelection::Claude(nanocode::ClaudeModel::Haiku55)),
        ),
        (
            "Codex",
            SpawnOptions::new().harness_model(ModelSelection::Codex(nanocode::codex::Model::Luna)),
        ),
    ];
    let mut spawned = Vec::new();
    // A facts store reads one family's facts, so its children stay in the root's family.
    for (label, options) in families
        .into_iter()
        .filter(|(label, _)| kept != Kept::Facts || *label == "same-harness")
    {
        let (child, _) = root
            .spawn_with(options)
            .await
            .map_err(|error| format!("{label} child of a placed root: {error}"))?;
        context(&child, OVERRIDE).await?;
        check(
            &child,
            &format!("{label} child of a placed root"),
            OVERRIDE_TEXT,
        )
        .await?;
        let (grandchild, _) = child
            .spawn()
            .await
            .map_err(|error| format!("child of a {label} child: {error}"))?;
        context(&grandchild, OVERRIDE).await?;
        check(
            &grandchild,
            &format!("child of a {label} child"),
            OVERRIDE_TEXT,
        )
        .await?;
        checks += 2;
        spawned.push((format!("{label} child"), child));
        spawned.push((format!("child of a {label} child"), grandchild));
    }
    {
        let mut ids = vec![("root".to_owned(), root_id.clone())];
        ids.extend(
            spawned
                .iter()
                .map(|(label, agent)| (label.clone(), agent.session_id().to_owned())),
        );
        for (_, agent) in &spawned {
            agent
                .disconnect()
                .await
                .map_err(|error| error.to_string())?;
        }
        root.disconnect().await.map_err(|error| error.to_string())?;
        for (label, id) in &ids[1..] {
            checks += reopened(&runtime, label, id, "reopened").await?;
        }
        runtime
            .shutdown()
            .await
            .map_err(|error| error.to_string())?;
        let restarted = runtime_for(Arc::clone(&model), store, Some(placement), mutation)?;
        for (label, id) in &ids {
            checks += reopened(&restarted, label, id, "restarted").await?;
        }
    }
    let writes = model.writes.get();
    if writes.len() != writes_before + checks
        || writes[writes_before..]
            .iter()
            .any(|path| path.parent() != Some(Path::new(OVERRIDE)))
    {
        return Err(format!(
            "placement: unexpected lineage shell writes {writes:?}"
        ));
    }
    Ok(())
}

async fn reopened(runtime: &Nanocode, label: &str, id: &str, how: &str) -> Result<usize, String> {
    let (opened, _) = runtime
        .open_session(id)
        .await
        .map_err(|error| format!("{how} {label}: {error}"))?;
    context(&opened, OVERRIDE).await?;
    check(&opened, &format!("{how} {label}"), OVERRIDE_TEXT).await?;
    opened
        .disconnect()
        .await
        .map_err(|error| error.to_string())?;
    Ok(1)
}

/// Builds a runtime for a backend the shared case runtime does not carry.
type Single = dyn Fn(Arc<Placement>) -> Result<Nanocode, String>;

/// A session on a Pi or registered backend, and its children, placed only through the root that started them,
/// can each be placed again when reopened and after a restart: a host that fails closed refuses any session that
/// reports the wrong root.
async fn single_case(
    label: &str,
    build: &Single,
    root: ModelSelection,
    child: SpawnOptions,
    grandchild: bool,
) -> Result<(), String> {
    // These backends' default file tools need their directory to exist.
    let directory = std::env::temp_dir().join("nanocode-sim-placement");
    std::fs::create_dir_all(&directory).map_err(|error| error.to_string())?;
    let root_id = nanocode_platform::uuid_v7().to_string();
    let placement = Arc::new(Placement::by_root(
        &root_id,
        directory
            .to_str()
            .ok_or("placement: temp dir is not UTF-8")?,
    ));
    let runtime = build(Arc::clone(&placement))?;
    let (root, _) = runtime
        .spawn()
        .session_id(&root_id)
        .harness_model(root)
        .build()
        .await
        .map_err(|error| format!("{label} root: {error}"))?;
    let (child, _) = root
        .spawn_with(child)
        .await
        .map_err(|error| format!("{label} child: {error}"))?;
    let mut agents = vec![child];
    if grandchild {
        let (grandchild, _) = agents[0]
            .spawn()
            .await
            .map_err(|error| format!("{label} grandchild: {error}"))?;
        agents.push(grandchild);
    }
    let mut ids = Vec::new();
    for agent in agents.iter().rev().chain([&root]) {
        ids.push(agent.session_id().to_owned());
        agent
            .disconnect()
            .await
            .map_err(|error| error.to_string())?;
    }
    for (how, runtime) in [("reopened", runtime), ("restarted", build(placement)?)] {
        for id in &ids {
            let (opened, _) = runtime
                .open_session(id)
                .await
                .map_err(|error| format!("{label} {how} {id}: {error}"))?;
            opened
                .disconnect()
                .await
                .map_err(|error| error.to_string())?;
        }
        runtime
            .shutdown()
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn resolver(
    placement: Arc<Placement>,
) -> impl Fn(&SessionEnvironment) -> Result<Option<PathBuf>, nanocode::NanocodeError>
+ Send
+ Sync
+ 'static {
    move |session| {
        placement
            .directory(session)
            .map(Some)
            .map_err(nanocode::NanocodeError::InvalidRequest)
    }
}

fn claude_client(model: &Arc<ProbeModel>) -> Result<nanocode::ClaudeClient, String> {
    Ok(nanocode::ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| error.to_string())?
    .with_transport(ClaudeModel(Arc::clone(model))))
}

const PI_MODEL: &str = "gpt-6.2-astra";

/// A Pi child of a Claude root (Pi agents spawn no children of their own).
async fn pi_case(model: Arc<ProbeModel>, media: &Media) -> Result<(), String> {
    use nanocode::pi::PiBuilder as _;
    let store = media.open(Store::Kv).await?.0;
    let build = move |placement: Arc<Placement>| {
        let tools =
            nanocode::pi::host_tools(PathBuf::from(RUNTIME), Arc::new(NoFiles), Arc::new(NoShell))
                .map_err(|error| error.to_string())?;
        Nanocode::builder()
            .runner_management(false)
            .workspace(RUNTIME)
            .durability(store.clone())
            .claude(nanocode::ClaudeHarness::new(claude_client(&model)?))
            .pi(nanocode::pi::PiHarness::new()
                .openai(nanocode::pi::OpenAiEndpoint {
                    base_url: "http://model.sim/v1".to_owned(),
                    api_key: Some("sk-sim".to_owned()),
                    subscription: false,
                    model_prefix: None,
                })
                .sender(Arc::clone(&model) as Arc<dyn nanocode_http::layer::Sender>)
                .tools(tools))
            .working_directory_resolver(resolver(placement))
            .build()
            .map_err(|error| error.to_string())
    };
    single_case(
        "Pi",
        &build,
        ModelSelection::Claude(nanocode::ClaudeModel::Haiku55),
        SpawnOptions::new().harness_model(ModelSelection::new(
            nanocode::HarnessFamily::new(nanocode::pi::FAMILY),
            PI_MODEL,
        )),
        false,
    )
    .await
}

/// A Claude client registered as a plain backend, its child and its child's child.
async fn registered_case(model: Arc<ProbeModel>, media: &Media) -> Result<(), String> {
    let store = media.open(Store::Kv).await?.0;
    let build = move |placement: Arc<Placement>| {
        Nanocode::builder()
            .runner_management(false)
            .workspace(RUNTIME)
            .durability(store.clone())
            .backend(nanocode::Claude::new(
                claude_client(&model)?,
                nanocode::ClaudeModel::Haiku55.as_str(),
            ))
            .working_directory_resolver(resolver(placement))
            .build()
            .map_err(|error| error.to_string())
    };
    single_case(
        "registered Claude",
        &build,
        ModelSelection::Claude(nanocode::ClaudeModel::Haiku55),
        SpawnOptions::new(),
        true,
    )
    .await
}

async fn source(
    model: Arc<ProbeModel>,
    media: &Media,
    mutation: AntigravityMutation,
    source_model: ModelSelection,
) -> Result<(SessionStore, nanocode::SessionCheckpoint), String> {
    let (store, _facts) = media.open(Store::Kv).await?;
    let original = runtime_for(Arc::clone(&model), store.clone(), None, mutation)?;
    let (source, _) = original
        .spawn()
        .harness_model(source_model)
        .build()
        .await
        .map_err(|error| error.to_string())?;
    context(&source, RUNTIME).await?;
    source
        .prompt(PromptRequest::new("Prepare placement checkpoint"))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map_err(|error| error.to_string())?;
    let checkpoint = source
        .checkpoint()
        .await
        .map_err(|error| error.to_string())?;
    source
        .disconnect()
        .await
        .map_err(|error| error.to_string())?;
    Ok((store, checkpoint))
}

async fn ordinary_resume(
    model: Arc<ProbeModel>,
    media: &Media,
    mutation: AntigravityMutation,
    source_model: ModelSelection,
) -> Result<(), String> {
    let (store, checkpoint) = source(Arc::clone(&model), media, mutation, source_model).await?;
    let ordinary = runtime_for(Arc::clone(&model), store.clone(), None, mutation)?;
    let (resumed, _) = ordinary
        .resume(checkpoint.clone())
        .await
        .map_err(|error| format!("ordinary resume: {error}"))?;
    context(&resumed, RUNTIME).await?;
    resumed
        .disconnect()
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn reopen(runtime: &Nanocode, store: &SessionStore, agent: Agent) -> Result<Agent, String> {
    context(&agent, OVERRIDE).await?;
    check(&agent, "placed resume", OVERRIDE_TEXT).await?;
    agent
        .disconnect()
        .await
        .map_err(|error| error.to_string())?;
    let (opened, _) = runtime
        .open_session(agent.session_id())
        .await
        .map_err(|error| error.to_string())?;
    context(&opened, OVERRIDE).await?;
    check(&opened, "placed durable open", OVERRIDE_TEXT).await?;
    opened
        .disconnect()
        .await
        .map_err(|error| error.to_string())?;
    let stored = store
        .load(agent.session_id())
        .await
        .map_err(|error| error.to_string())?;
    if stored.summary.record.workspace.as_deref() != Some(Path::new(RUNTIME)) {
        return Err("placement: durable open rewrote the recorded workspace".to_owned());
    }
    let (loaded, _) = runtime
        .open_loaded(store, &stored)
        .await
        .map_err(|error| error.to_string())?;
    context(&loaded, OVERRIDE).await?;
    check(&loaded, "placed loaded open", OVERRIDE_TEXT).await?;
    Ok(loaded)
}

async fn run_case(
    model: Arc<ProbeModel>,
    media: &Media,
    mutation: AntigravityMutation,
    source_model: ModelSelection,
) -> Result<(), String> {
    let codex = source_model.as_codex().is_some();
    let writes_before = model.writes.get().len();
    let (store, checkpoint) = source(Arc::clone(&model), media, mutation, source_model).await?;
    let placement = Arc::new(Placement::new(OVERRIDE));
    let placed = runtime_for(
        Arc::clone(&model),
        store.clone(),
        Some(Arc::clone(&placement)),
        mutation,
    )?;
    let (moved, _) = placed
        .resume(checkpoint)
        .await
        .map_err(|error| format!("placed resume: {error}"))?;
    let moved = reopen(&placed, &store, moved).await?;
    let (fork, _) = moved
        .fork(nanocode::ForkRequest::latest())
        .await
        .map_err(|error| error.to_string())?;
    context(&fork, OVERRIDE).await?;
    let saved = fork.checkpoint().await.map_err(|error| error.to_string())?;
    let payload: Value = saved
        .payload()
        .decode()
        .map_err(|error| error.to_string())?;
    if codex && payload["conversation"]["workspace"].as_str() != Some(RUNTIME) {
        return Err("placement: the fork rewrote the checkpoint workspace label".to_owned());
    }
    check(&fork, "placed checkpoint fork", OVERRIDE_TEXT).await?;
    children(&fork, &placement).await?;
    let writes = model.writes.get();
    if writes.len() != writes_before + 9
        || writes
            .iter()
            .any(|path| path.parent() == Some(Path::new(RUNTIME)))
    {
        return Err(format!("placement: unexpected shell writes {writes:?}"));
    }
    Ok(())
}

async fn run(
    model: Arc<ProbeModel>,
    media: &Media,
    mutation: AntigravityMutation,
) -> Result<(), String> {
    for source_model in [
        ModelSelection::Codex(nanocode::codex::Model::Luna),
        ModelSelection::Claude(nanocode::ClaudeModel::Haiku55),
    ] {
        let label = source_model.to_string();
        ordinary_resume(Arc::clone(&model), media, mutation, source_model.clone())
            .await
            .map_err(|error| format!("{label} fallback: {error}"))?;
        run_case(Arc::clone(&model), media, mutation, source_model)
            .await
            .map_err(|error| format!("{label} placement: {error}"))?;
    }
    let mut wrong = Vec::new();
    for kept in [Kept::Store, Kept::Facts] {
        for root_model in [
            ModelSelection::Codex(nanocode::codex::Model::Luna),
            ModelSelection::Claude(nanocode::ClaudeModel::Haiku55),
            AntigravityHarness::selection(MODEL),
        ] {
            let label = root_model.to_string();
            if let Err(error) =
                lineage_case(Arc::clone(&model), media, mutation, root_model, kept).await
            {
                wrong.push(format!("{label} lineage placement ({kept:?}): {error}"));
            }
        }
    }
    if let Err(error) = pi_case(Arc::clone(&model), media).await {
        wrong.push(format!("Pi placement: {error}"));
    }
    if let Err(error) = registered_case(Arc::clone(&model), media).await {
        wrong.push(format!("registered placement: {error}"));
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(wrong.join("; "))
    }
}

pub(super) fn simulate(seed: u64, mutation: AntigravityMutation) -> (u64, Vec<String>) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = Media {
        kv: SimSql::open(seed, &clock),
        gates: Arc::new(nanocode_gatelog::MemoryGates::new()),
    };
    let model = Arc::new(ProbeModel::default());
    let (ended, result) = epoch(
        seed,
        &clock,
        "session placement",
        run(Arc::clone(&model), &media, mutation),
    );
    let wrong = match (ended, result) {
        (Ended::Finished, Some(Ok(()))) => Vec::new(),
        (Ended::Finished, Some(Err(error))) => vec![error],
        (ended, _) => vec![format!("workspace ended {ended:?} without a result")],
    };
    (model.calls.load(Ordering::Acquire), wrong)
}
