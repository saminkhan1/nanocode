use std::sync::Arc;

pub use nanocode_code_mode::remote::{Carried, RemoteBarrier};
use nanocode_sync::OnceCell;
use nanocode_tool_contracts::{CellGate, ToolCallFuture};
use nanocode_tools::{EffectKey, ToolContext, ToolInput, ToolOutput};
pub use nanocode_types_core::turn_types::{EffectClass, Effects};
use nanocode_types_core::tools::{ToolOutputBody, ToolOutputContent};

use crate::embedded::{CodeModeObserver, CodeModeUpdate, HostFuture};

pub struct EffectCall<'a> {
    pub call_id: &'a str,
    pub effect: EffectClass,
    pub input: &'a ToolInput,
    pub session_id: &'a str,
    pub tool: &'a str,
    pub turn_id: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecordClass {
    Reproducible,
    #[default]
    Recorded,
}

pub enum Recovered {
    Output(ToolOutput),
    NotDispatched,
    Unknown,
}

pub trait EffectGate: Send + Sync + 'static {
    fn effect(&self, tool: &str) -> EffectClass;

    fn record(&self, _tool: &str) -> RecordClass {
        RecordClass::Recorded
    }

    fn before<'a>(&'a self, call: EffectCall<'a>) -> HostFuture<'a, Result<(), String>>;

    fn key(&self, _call_id: &str) -> Option<EffectKey> {
        None
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a EffectKey,
    ) -> HostFuture<'a, Result<Recovered, String>> {
        Box::pin(async { Ok(Recovered::Unknown) })
    }

    fn after<'a>(&'a self, call_id: &'a str, output: &'a ToolOutput) -> HostFuture<'a, ()>;

    fn after_nested<'a>(
        &'a self,
        _call_id: &'a str,
        _output: &'a ToolOutput,
    ) -> HostFuture<'a, ()> {
        Box::pin(async {})
    }

    /// What the model gets in place of `output`, or `None` to keep it. Every backend's history, compaction, forks
    /// and reopened sessions then carry only the replacement, so the original is the gate's to keep. It runs after
    /// `after` (`after_nested` for a Code Mode call), on a recovered call's output, on a cell's own output and each
    /// of its notifications from `exec`, `wait` or `recover_code`, on a cell's partial output when a cancel cuts it
    /// off, and on each background job notice (`tool` is [`NOTICE`], `call_id` the session id).
    fn project<'a>(
        &'a self,
        _call_id: &'a str,
        _tool: &'a str,
        _output: &'a ToolOutput,
    ) -> HostFuture<'a, Option<ToolOutput>> {
        Box::pin(async { None })
    }

    fn settle(&self) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn abandon<'a>(
        &'a self,
        _call_id: &'a str,
    ) -> HostFuture<'a, Result<Option<ToolOutput>, String>> {
        Box::pin(async { Ok(None) })
    }
}

pub(crate) async fn gated<'c, E, F>(
    gate: Option<&Arc<dyn EffectGate>>,
    tool: &str,
    input: ToolInput,
    context: ToolContext<'c>,
    run: impl FnOnce(ToolInput, ToolContext<'c>) -> F,
) -> Result<ToolOutput, E>
where
    F: Future<Output = Result<ToolOutput, E>>,
{
    let Some(gate) = gate else {
        return run(input, context).await;
    };
    if !gate.effect(tool).needs_row() {
        if let Err(error) = gate.settle().await {
            return Ok(ToolOutput::error(format!(
                "tool `{tool}` was not run because the turn log could not be saved: {error}"
            )));
        }
        return run(input, context).await;
    }
    let recorded = gate
        .before(EffectCall {
            call_id: context.call_id(),
            effect: EffectClass::External,
            input: &input,
            session_id: context.session_id(),
            tool,
            turn_id: context.turn_id(),
        })
        .await;
    if let Err(error) = recorded {
        return Ok(ToolOutput::error(format!(
            "tool `{tool}` was not run because its call could not be recorded durably: {error}"
        )));
    }
    let context = context.with_effect_key(gate.key(context.call_id()));
    let output = run(input, context).await?;
    gate.after(context.call_id(), &output).await;
    Ok(projected(gate, context.call_id(), tool, output).await)
}

/// `output`, or the gate's replacement for it, which carries the original's receipts.
pub(crate) async fn projected(
    gate: &Arc<dyn EffectGate>,
    call_id: &str,
    tool: &str,
    mut output: ToolOutput,
) -> ToolOutput {
    if crate::sim::mutated(crate::sim::Mutation::KeepsRaw) {
        return output;
    }
    match gate.project(call_id, tool, &output).await {
        Some(replacement) => output
            .take_receipts()
            .into_iter()
            .fold(replacement, ToolOutput::with_receipt),
        None => output,
    }
}

/// `text` (a notice, a cell's notification or its cut-off output), or the text of the gate's replacement for it.
pub(crate) async fn projected_text(
    gate: &Arc<dyn EffectGate>,
    call_id: &str,
    tool: &str,
    text: String,
) -> String {
    if crate::sim::mutated(crate::sim::Mutation::KeepsRaw) {
        return text;
    }
    let output = ToolOutput::text(text);
    let output = gate.project(call_id, tool, &output).await.unwrap_or(output);
    match output.output {
        ToolOutputBody::Text(text) => text,
        ToolOutputBody::Content(content) => content
            .into_iter()
            .filter_map(|item| match item {
                ToolOutputContent::InputText { text } => Some(text),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// A Code Mode cell's own output and each of its notifications, from `exec` or `wait`, projected like a call's.
pub(crate) async fn projected_cell(
    gate: Option<&Arc<dyn EffectGate>>,
    call_id: &str,
    tool: &str,
    execution: Option<&mut crate::embedded::CodeModeExecution>,
) {
    let (Some(gate), Some(execution)) = (gate, execution) else {
        return;
    };
    if !gate.effect(tool).needs_row() || crate::sim::mutated(crate::sim::Mutation::KeepsRaw) {
        return;
    }
    let mut output = ToolOutput::text(String::new());
    output.output = std::mem::replace(&mut execution.output, output.output);
    output.success = execution.success;
    let output = gate.project(call_id, tool, &output).await.unwrap_or(output);
    execution.output = output.output;
    execution.success = output.success;
    for notification in &mut execution.notifications {
        let text = std::mem::take(&mut notification.text);
        notification.text = projected_text(gate, &notification.call_id, tool, text).await;
    }
}

/// Forwards a cancel's updates, but holds each cut-off cell's partial output (`cell_terminated`, which is not async)
/// until [`HeldPartials::deliver`] has had the gate project it.
pub(crate) struct HeldPartials<'a> {
    observer: &'a mut dyn CodeModeObserver,
    partials: Vec<(String, String)>,
}

impl<'a> HeldPartials<'a> {
    pub(crate) fn new(observer: &'a mut dyn CodeModeObserver) -> Self {
        Self {
            observer,
            partials: Vec::new(),
        }
    }

    pub(crate) async fn deliver(self, gate: &Arc<dyn EffectGate>) {
        for (origin_call_id, output) in self.partials {
            let output = projected_text(gate, &origin_call_id, EXEC, output).await;
            self.observer.cell_terminated(&origin_call_id, &output);
        }
    }
}

impl CodeModeObserver for HeldPartials<'_> {
    fn update(&mut self, update: CodeModeUpdate<'_>) {
        self.observer.update(update);
    }

    fn completed(&mut self) {
        self.observer.completed();
    }

    fn cell_terminated(&mut self, origin_call_id: &str, output: &str) {
        self.partials
            .push((origin_call_id.to_owned(), output.to_owned()));
    }

    fn yield_extended(&mut self, remaining: std::time::Duration) {
        self.observer.yield_extended(remaining);
    }
}

pub(crate) const EXEC: &str = "exec";
pub(crate) const WAIT: &str = "wait";
/// The `tool` a background job notice is projected as.
pub const NOTICE: &str = "notice";

pub(crate) async fn ended<E>(
    deferred: Option<&Deferred>,
    execution: &Result<crate::embedded::CodeModeExecution, E>,
) {
    if let Some(deferred) = deferred {
        deferred
            .ended(execution.as_ref().is_ok_and(|execution| execution.success))
            .await;
    }
}

pub(crate) struct Deferred {
    gate: Arc<dyn EffectGate>,
    call_id: String,
    session_id: String,
    turn_id: Option<String>,
    source: String,
    gated: OnceCell<()>,
}

impl Deferred {
    pub(crate) fn new(
        gate: Option<&Arc<dyn EffectGate>>,
        context: ToolContext<'_>,
        source: &str,
    ) -> Option<Arc<Self>> {
        if context.cell_gate().is_some() || crate::sim::mutated(crate::sim::Mutation::CellsUngated)
        {
            return None;
        }
        let gate = gate.filter(|gate| gate.effect(EXEC).needs_row())?;
        Some(Arc::new(Self {
            gate: Arc::clone(gate),
            call_id: context.call_id().to_owned(),
            session_id: context.session_id().to_owned(),
            turn_id: context.turn_id().map(str::to_owned),
            source: source.to_owned(),
            gated: OnceCell::new(),
        }))
    }

    pub(crate) fn hook(self: &Arc<Self>) -> Arc<dyn CellGate> {
        Arc::clone(self) as Arc<dyn CellGate>
    }

    pub(crate) async fn ended(&self, success: bool) {
        if !self.gated.initialized() {
            return;
        }
        let output = if success {
            ToolOutput::text(String::new())
        } else {
            ToolOutput::error(String::new())
        };
        self.gate.after(&self.call_id, &output).await;
    }
}

impl CellGate for Deferred {
    fn needs_row(&self, tool: &str) -> bool {
        self.gate.effect(tool).needs_row()
    }

    fn gated(&self) -> bool {
        self.gated.initialized()
    }

    fn gate(&self) -> ToolCallFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.gated
                .get_or_try_init(|| async {
                    let input = ToolInput::Freeform(self.source.clone());
                    self.gate
                        .before(EffectCall {
                            call_id: &self.call_id,
                            effect: EffectClass::External,
                            input: &input,
                            session_id: &self.session_id,
                            tool: EXEC,
                            turn_id: self.turn_id.as_deref(),
                        })
                        .await
                })
                .await
                .map(|()| ())
        })
    }
}
