//! What a host recovers after a restart passes the effect gate like what it runs: a top-level call recovered through
//! `ToolRuntime::recover_tool`, a resumed cell's own output and notifications from `recover_code`, and a nested call
//! the resumed cell recovers (`recover_nested`), which the cell reads before any model could.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Waker},
};

use nanocode_code_mode::{
    code_mode::{CellJournalSink, CellJournals, JournaledCallState},
    embedded::{CodeModeExecution, HostFuture},
};
use nanocode_tool_runtime::{
    Tool, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolRecovery, ToolResult, Tools,
    runtime::ToolRuntime,
};
use serde_json::json;

use super::{CellCallsMutation, Clock, Withholding, cell_context, gate_journals, spin};

const RAW: &str = "RAW-CELL recovered";
const CLEAN: &str = "recovered";
/// The resumed cell recovers a clean result, then notifies and prints what `Withholding` withholds.
const NOTIFIES: &str = "await tools.r({ raw: false }); notify(['RAW', 'CELL'].join('-') + ' note'); text(['RAW', 'CELL'].join('-') + ' out');";
/// The resumed cell recovers a flagged result and prints only which one it read, so only `recover_nested`'s own
/// projection can keep the raw result from it.
const READS: &str = "let seen; try { seen = JSON.stringify(await tools.r({ raw: true })); } catch (e) { seen = String(e); } text(seen.includes('WITHHELD-r') ? 'SAW-WITHHELD' : seen.includes('RAW') ? 'SAW-RAW' : 'SAW-OTHER');";
const CRASH_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// Tool `r`: a call never finishes (the host goes away first), and its recovery returns [`RAW`] for `{raw: true}`.
struct Recoverable(Arc<AtomicU64>);

impl Tool for Recoverable {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition::function(
            "r",
            "Tool r",
            json!({ "type": "object", "properties": { "raw": { "type": "boolean" } } }),
        )
    }

    fn execute<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _input: ToolInput,
        _context: ToolContext<'life1>,
    ) -> HostFuture<'async_trait, ToolResult>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(std::future::pending())
    }

    fn recover<'life0, 'life1, 'async_trait>(
        &'life0 self,
        input: ToolInput,
        _context: ToolContext<'life1>,
    ) -> Option<HostFuture<'async_trait, Option<ToolOutput>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.0.fetch_add(1, Ordering::SeqCst);
        let raw = match &input {
            ToolInput::Function(args) => args.get().contains("true"),
            ToolInput::SharedFunction(args) => args.get().contains("true"),
            ToolInput::Freeform(text) => text.contains("true"),
        };
        Some(Box::pin(async move {
            Some(ToolOutput::text(if raw { RAW } else { CLEAN }))
        }))
    }
}

/// Recovers every interrupted top-level call as [`RAW`].
struct RawRecovery(Arc<AtomicU64>);

impl ToolRecovery for RawRecovery {
    fn recover<'a>(
        &'a self,
        _name: &'a str,
        _context: ToolContext<'a>,
    ) -> HostFuture<'a, Option<ToolOutput>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Some(ToolOutput::text(RAW)) })
    }
}

pub(super) fn recovered_outputs(
    seed: u64,
    mutation: CellCallsMutation,
    clock: &Clock,
) -> Result<(), String> {
    nanocode_tool_runtime::sim::mutate(if mutation == CellCallsMutation::KeepsRaw {
        nanocode_tool_runtime::sim::Mutation::KeepsRaw
    } else {
        nanocode_tool_runtime::sim::Mutation::None
    });
    let mut spawned = Vec::new();
    recovered_call(seed, clock, &mut spawned)?;

    let execution = resumed(&format!("cell-recovered-notes-{seed}"), NOTIFIES, clock)?;
    let output = serde_json::to_string(&execution.output).unwrap_or_default();
    let notes = execution
        .notifications
        .iter()
        .map(|note| note.text.as_str())
        .collect::<Vec<_>>();
    if output.contains("RAW-CELL")
        || !output.contains("WITHHELD-exec")
        || execution.success
        || notes != ["WITHHELD-exec"]
    {
        return Err(format!(
            "recovered_outputs: a resumed cell handed back {output} (success {}) and notifications {notes:?}",
            execution.success
        ));
    }

    let execution = resumed(&format!("cell-recovered-read-{seed}"), READS, clock)?;
    let output = serde_json::to_string(&execution.output).unwrap_or_default();
    if !output.contains("SAW-WITHHELD") || !execution.success {
        return Err(format!(
            "recovered_outputs: a resumed cell read its recovered nested call as {output} (success {})",
            execution.success
        ));
    }
    Ok(())
}

/// (a) A top-level call recovered after a restart reaches the model only as the gate projects it.
fn recovered_call(
    seed: u64,
    clock: &Clock,
    spawned: &mut Vec<nanocode_platform::HostFuture>,
) -> Result<(), String> {
    let recovered = Arc::new(AtomicU64::new(0));
    let tools = Tools::builder()
        .without_defaults()
        .tool_recovery(Arc::new(RawRecovery(Arc::clone(&recovered))))
        .effect_gate(Arc::new(Withholding))
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let runtime = ToolRuntime::new_with_tools(std::env::temp_dir(), Vec::new(), &tools);
    let session = format!("cell-recovered-call-{seed}");
    let context = cell_context(&session, &format!("{session}-call"));
    let recover = runtime.recover_tool("r", context.as_context());
    let mut recover = std::pin::pin!(recover);
    let output = spin(&mut recover, spawned, clock)
        .ok_or("recovered_outputs: a recovered call never finished")?
        .ok_or("recovered_outputs: the interrupted call was not recovered")?;
    let text = serde_json::to_string(&output.output).unwrap_or_default();
    let ran = recovered.load(Ordering::SeqCst);
    if ran != 1 || text.contains("RAW-CELL") || !text.contains("WITHHELD-r") {
        return Err(format!(
            "recovered_outputs: a call recovered {ran} times reached the model as {text}"
        ));
    }
    Ok(())
}

/// Runs `script` until its call to `r` is journaled running, abandons that host (a crash: nothing of it runs
/// again), then resumes the cell on a new host over the same journal store, which recovers the call.
fn resumed(session: &str, script: &str, clock: &Clock) -> Result<CodeModeExecution, String> {
    let store = Arc::new(nanocode_gatelog::MemoryGates::new());
    let recovered = Arc::new(AtomicU64::new(0));
    let opened = || {
        let tools = Tools::builder()
            .without_defaults()
            .tool(Recoverable(Arc::clone(&recovered)))
            .cell_journals(CellJournals::with_sink(gate_journals(&store)))
            .effect_gate(Arc::new(Withholding))
            .build()
            .map_err(|error| format!("tools: {error}"))?;
        Ok::<_, String>(ToolRuntime::new_with_tools(
            std::env::temp_dir(),
            Vec::new(),
            &tools,
        ))
    };
    let origin = format!("{session}-exec");
    let first = opened()?;
    let mut crashed = Vec::new();
    let exec = first.execute_code_owned(script, cell_context(session, &origin));
    let mut exec = std::pin::pin!(exec);
    // Polled without moving the clock, so the host goes away inside the cell's first yield window, as a crash
    // would; it and its tasks are kept, never polled again, until the check ends.
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + CRASH_WITHIN;
    loop {
        if exec.as_mut().poll(&mut cx).is_ready() {
            return Err(
                "recovered_outputs: the first exec returned before its call was journaled"
                    .to_owned(),
            );
        }
        crashed.extend(crate::host::spawned().into_iter().map(|(future, _)| future));
        crashed.retain_mut(|future| future.as_mut().poll(&mut cx).is_pending());
        let journals = super::block(gate_journals(&store).load(session))?;
        let running = journals.iter().any(|journal| {
            !journal.finished
                && journal
                    .calls
                    .iter()
                    .any(|call| matches!(call.state, JournaledCallState::Running))
        });
        if running {
            break;
        }
        if std::time::Instant::now() > deadline {
            return Err(
                "recovered_outputs: the cell's running call was never journaled".to_owned(),
            );
        }
        std::thread::yield_now();
    }
    let second = opened()?;
    let mut spawned = Vec::new();
    let context = cell_context(session, &origin);
    let recover = second.recover_code(context.as_context());
    let mut recover = std::pin::pin!(recover);
    let execution = spin(&mut recover, &mut spawned, clock)
        .ok_or("recovered_outputs: the resumed cell never finished")?
        .map_err(|error| format!("recovered_outputs: the resumed cell failed: {error}"))?
        .ok_or("recovered_outputs: the crashed cell was not resumed")?;
    let ran = recovered.load(Ordering::SeqCst);
    if ran != 1 {
        return Err(format!(
            "recovered_outputs: the resumed cell recovered its interrupted call {ran} times"
        ));
    }
    Ok(execution)
}
