use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nanocode_gatelog::Session;
use nanocode_gates::{GateFactLog, GatesError, SharedGates};
use nanocode_sync::{Atom, Semaphore};
use nanocode_tool_host::{
    effects::{Carried, RemoteBarrier},
    embedded::HostFuture,
    hold::{HoldCall, HoldLedger, LedgerError, Running},
};
use nanocode_turnlog::{Answer, EffectClass, Effects, HeldCall, Hold, HoldError, Resumption};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::durability::StoreError;

const HOLD_RECORD_PREFIX: &str = "nanocode-holds:";

fn hold_session(session_id: &str) -> Session {
    Session::new(format!("{HOLD_RECORD_PREFIX}{session_id}"))
}

fn stored(error: GatesError) -> StoreError {
    match error {
        GatesError::Store(error) => error,
        error => StoreError::NotCommitted(error.to_string()),
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct HoldState {
    holds: BTreeMap<String, Hold>,
    /// Monotonic version for concurrent-mutation detection.
    #[serde(default)]
    version: u64,
}

fn journal(error: impl std::fmt::Display) -> LedgerError {
    LedgerError::Journal(error.to_string())
}

/// GateHolds keeps each hold as a `nanocode_turnlog::Hold` in a gate-store
/// record, fenced by the GateFactLog's owner claim, and moves it only through
/// `Hold::{hold, resolve, release}`. Implements HoldLedger and RemoteBarrier.
///
/// One write runs at a time, and the record is saved before the change is
/// published, so two answers to one hold never both run. A write that may have
/// landed without being published (a failed or dropped save) marks the state
/// stale, and the next write reloads the record first.
///
/// `resolved` holds the keys this instance resolved to `Resumption::Run` and
/// nobody has claimed yet. A new instance starts with none, so every
/// `Hold::Running` it loads is reported by `uncertain_holds` and never runs.
///
/// # EffectGate
///
/// GateHolds does NOT implement EffectGate. Product paths use GateEffects
/// (backed by GateFactLog) for tool-call effect gating (before/after/abandon).
/// GateHolds is responsible only for the hold/resolve/release lifecycle of
/// approval cards. This separation is intentional: EffectGate gates tool
/// executions via the fact log's intent tracking, while HoldLedger manages
/// the held-call lifecycle independently.
pub struct GateHolds {
    facts: Arc<GateFactLog>,
    store: SharedGates,
    hold_session: Session,
    state: Atom<HoldState>,
    resolved: Atom<BTreeSet<String>>,
    effects: Arc<Atom<Effects>>,
    writer: Semaphore,
    stale: Atom<bool>,
}

impl GateHolds {
    /// Open or create hold state for a session. The store must keep session
    /// records: holds that did not survive a restart could run twice.
    pub async fn open(
        facts: Arc<GateFactLog>,
        store: SharedGates,
        session_id: &str,
    ) -> Result<Self, StoreError> {
        if !store.keeps_records() {
            return Err(StoreError::Backend(
                "gate holds need a store that keeps session records".to_owned(),
            ));
        }
        let hold_session = hold_session(session_id);
        let state = load(&store, &hold_session).await?;
        Ok(Self {
            facts,
            store,
            hold_session,
            state: Atom::new(state),
            resolved: Atom::default(),
            effects: Arc::new(Atom::new(Effects::default())),
            writer: Semaphore::new(1),
            stale: Atom::new(false),
        })
    }

    pub fn with_effects(mut self, effects: Effects) -> Self {
        self.effects = Arc::new(Atom::new(effects));
        self
    }

    async fn persist(&self, state: &HoldState) -> Result<(), StoreError> {
        let epoch = self.facts.head_epoch().await.map_err(stored)?;
        let body =
            serde_json::to_vec(state).map_err(|e| StoreError::NotCommitted(e.to_string()))?;
        self.store
            .put_record_fenced(&self.hold_session, epoch, &body)
            .await
    }

    /// Bytes written by the last persist.
    pub fn last_persist_bytes(&self) -> usize {
        self.state
            .read(|s| serde_json::to_vec(s).map(|b| b.len()).unwrap_or(0))
    }

    pub fn declare(&self, tool: impl Into<String>, class: EffectClass) {
        let tool = tool.into();
        self.effects
            .update(|effects| effects.insert(tool.clone(), class));
    }

    pub fn effect_of(&self, tool: &str) -> EffectClass {
        self.effects.read(|effects| effects.of(tool))
    }

    /// The hold saved under `key`.
    pub fn held(&self, key: &str) -> Option<Hold> {
        self.state.read(|state| state.holds.get(key).cloned())
    }

    /// Every saved hold, by key.
    pub fn holds(&self) -> Vec<(String, Hold)> {
        self.state.read(|state| {
            state
                .holds
                .iter()
                .map(|(key, hold)| (key.clone(), hold.clone()))
                .collect()
        })
    }

    /// Holds answered to run that no live caller of this instance may still
    /// run: claimed, or loaded from before a restart. Their outcome is unknown.
    pub fn uncertain_holds(&self) -> Vec<String> {
        let resolved = self.resolved.get();
        self.state.read(|state| {
            state
                .holds
                .iter()
                .filter(|(key, hold)| {
                    matches!(hold, Hold::Running { .. }) && !resolved.contains(key.as_str())
                })
                .map(|(key, _)| key.clone())
                .collect()
        })
    }

    /// Saves the hold `next` decides for `key`, runs `saved`, then publishes
    /// the hold. `next` returning no hold writes nothing.
    async fn journal<T>(
        &self,
        key: &str,
        next: impl FnOnce(Option<&Hold>) -> Result<(Option<Hold>, T), HoldError>,
        saved: impl FnOnce(&T),
    ) -> Result<T, LedgerError> {
        let _writer = self
            .writer
            .acquire_within(std::future::pending::<()>())
            .await
            .map_err(journal)?;
        self.facts
            .verify_fence()
            .await
            .map_err(|e| journal(stored(e)))?;
        if *self.stale.get() {
            self.state.set(
                load(&self.store, &self.hold_session)
                    .await
                    .map_err(journal)?,
            );
            self.stale.set(false);
        }
        let current = self.state.get();
        let existing = current.holds.get(key);
        let (hold, decided) = next(existing).map_err(LedgerError::Hold)?;
        let Some(hold) = hold else {
            return Ok(decided);
        };
        if !hold.follows(existing) {
            return Err(journal(format!(
                "hold `{key}` rejected invalid transition to phase `{}`",
                hold.phase()
            )));
        }
        let mut state = HoldState::clone(&current);
        state.version += 1;
        state.holds.insert(key.to_owned(), hold);
        self.stale.set(true);
        self.persist(&state).await.map_err(journal)?;
        saved(&decided);
        self.state.set(state);
        self.stale.set(false);
        Ok(decided)
    }
}

async fn load(store: &SharedGates, session: &Session) -> Result<HoldState, StoreError> {
    let records = store.records().await?;
    match records.into_iter().find(|(id, _)| id == session.id()) {
        Some((_, body)) => serde_json::from_slice::<HoldState>(&body).map_err(|error| {
            StoreError::Backend(format!(
                "corrupt gate hold record for {}: {error}",
                session.id()
            ))
        }),
        None => Ok(HoldState::default()),
    }
}

impl HoldLedger for GateHolds {
    fn hold<'a>(
        &'a self,
        key: &'a str,
        call: HoldCall<'a>,
        card: &'a RawValue,
    ) -> HostFuture<'a, Result<(), LedgerError>> {
        Box::pin(async move {
            let held = HeldCall {
                call_id: call.call_id,
                card,
                input: call.input,
                tool: call.tool,
                turn: call.turn_id,
            };
            self.journal(
                key,
                |existing| Hold::hold(existing, key, &held).map(|hold| (hold, ())),
                |()| {},
            )
            .await
        })
    }

    fn resolve<'a>(
        &'a self,
        key: &'a str,
        answer: Answer,
    ) -> HostFuture<'a, Result<Resumption, LedgerError>> {
        Box::pin(async move {
            // The key is resolved before the running hold is published, so no
            // reader sees that hold as uncertain while its caller may still run it.
            self.journal(
                key,
                |existing| {
                    Hold::resolve(existing, key, answer)
                        .map(|(hold, resumed)| (Some(hold), resumed))
                },
                |resumed| {
                    if matches!(resumed, Resumption::Run { .. }) {
                        self.resolved.update(|resolved| {
                            resolved.insert(key.to_owned());
                        });
                    }
                },
            )
            .await
        })
    }

    /// The one resolved, unclaimed hold answered for `call_id`. Two such holds
    /// are ambiguous, so neither runs.
    fn running<'a>(&'a self, call_id: &'a str) -> HostFuture<'a, Option<Running>> {
        let resolved = self.resolved.get();
        let state = self.state.get();
        Box::pin(async move {
            let mut runnable = state.holds.iter().filter_map(|(key, hold)| match hold {
                Hold::Running {
                    call_id: held,
                    input,
                    ..
                } if held == call_id && resolved.contains(key) => Some(Running {
                    input: input.clone(),
                    key: key.clone(),
                }),
                _ => None,
            });
            let first = runnable.next()?;
            runnable.next().is_none().then_some(first)
        })
    }

    fn claim<'a>(&'a self, key: &'a str) -> HostFuture<'a, bool> {
        Box::pin(async move { self.resolved.update(|resolved| resolved.remove(key)) })
    }

    fn release<'a>(&'a self, key: &'a str) -> HostFuture<'a, Result<(), LedgerError>> {
        Box::pin(async move {
            self.journal(
                key,
                |existing| Hold::release(existing, key).map(|hold| (Some(hold), ())),
                |()| {
                    self.resolved.update(|resolved| resolved.remove(key));
                },
            )
            .await
        })
    }
}

impl RemoteBarrier for GateHolds {
    fn settle(&self) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.facts
                .verify_fence()
                .await
                .map_err(|e| stored(e).to_string())?;
            Ok(())
        })
    }

    fn carry(&self, _carried: Carried) -> HostFuture<'_, Result<bool, String>> {
        // The gate-store persists on every mutation, so there's nothing
        // extra to carry. Return false (not carried, but not needed).
        Box::pin(async move { Ok(false) })
    }
}
