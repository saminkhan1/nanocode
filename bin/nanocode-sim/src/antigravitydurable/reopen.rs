use std::path::PathBuf;

use nanocode_http::layer::{self, Response};

use super::*;

const RUNTIME_INSTRUCTIONS: &str = "RUNTIME_DEFAULT_INSTRUCTIONS_MARKER";
const SESSION_INSTRUCTIONS: &str = "PER_SESSION_INSTRUCTIONS_MARKER";
const REOPENED: &str = "0190f5a2-7c1e-7000-8000-00000000d404";

#[derive(Default)]
struct CaptureSender {
    systems: Atom<Vec<String>>,
}

impl layer::Sender for CaptureSender {
    fn send(
        &self,
        request: layer::Request,
    ) -> layer::BoxFuture<'_, Result<Response, layer::Error>> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&request.body.collect().await?)
                .map_err(|error| layer::Error::new(error.to_string()))?;
            let system = body["systemInstruction"]["parts"][0]["text"]
                .as_str()
                .ok_or_else(|| layer::Error::new("missing systemInstruction text"))?
                .to_owned();
            self.systems.update(|seen| seen.push(system.clone()));
            Ok(model_response(vec![json!({"text": DONE})], true))
        })
    }
}

async fn prompt_once(
    sender: Arc<CaptureSender>,
    media: &Media,
    app_data: PathBuf,
    reopen: bool,
) -> Result<String, String> {
    let (store, _) = media.open(Store::Kv).await?;
    let harness = AntigravityHarness::new()
        .endpoint(Endpoint {
            base_url: "http://model.sim".to_owned(),
            auth: Auth::ApiKey("sim".to_owned()),
            user_agent: "sim".to_owned(),
            route: Route::GeminiApi,
            notice: None,
        })
        .sender(Arc::clone(&sender) as Arc<dyn layer::Sender>)
        .app_data(app_data);
    let runtime = Nanocode::builder()
        .instructions(RUNTIME_INSTRUCTIONS)
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(store)
        .google(harness)
        .for_backend::<Gemini>()
        .model(MODEL)
        .build()
        .map_err(|error| format!("runtime build: {error}"))?;
    let (agent, events) = match reopen {
        true => runtime.open_session(REOPENED).await,
        false => {
            runtime
                .spawn()
                .session_id(REOPENED)
                .instructions(SESSION_INSTRUCTIONS)
                .build()
                .await
        }
    }
    .map_err(|error| format!("open (reopen {reopen}): {error}"))?;
    drop(events);
    let done = agent
        .prompt(PromptRequest::new(PROMPT).request_id(format!("reopen-{reopen}")))
        .await
        .map_err(|error| format!("admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("result: {error}"))?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    if done.final_message != DONE {
        return Err(format!("expected {DONE:?}, got {:?}", done.final_message));
    }
    sender
        .systems
        .read(|seen| seen.last().cloned())
        .ok_or_else(|| "no model request recorded".to_owned())
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let clock = Arc::new(Clock::new());
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let sender = Arc::new(CaptureSender::default());
    let app_data = std::env::temp_dir().join("nanocode-sim-reopen");
    let mut wrong = Vec::new();
    for reopen in [false, true] {
        let label = if reopen {
            "antigravity reopen second"
        } else {
            "antigravity reopen first"
        };
        let run = prompt_once(Arc::clone(&sender), &media, app_data.clone(), reopen);
        match epoch(seed, &clock, label, run) {
            (_, Some(Ok(system))) => {
                if !system.contains(SESSION_INSTRUCTIONS) || system.contains(RUNTIME_INSTRUCTIONS)
                {
                    wrong.push(format!(
                        "antigravity_reopen_drops_instructions: reopen {reopen} sent the runtime default instead of the session's own instructions"
                    ));
                }
            }
            (_, Some(Err(error))) => {
                wrong.push(error);
                break;
            }
            (ended, None) => {
                wrong.push(format!("{label} ended {ended:?} without a result"));
                break;
            }
        }
    }
    (u64::try_from(sender.systems.read(Vec::len)).unwrap_or(0), wrong)
}
