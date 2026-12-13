use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nanocode_gatelog::Session;
use nanocode_gates::{GateFactLog, GatesError, SharedGates};
use nanocode_sync::{Atom, Semaphore, SemaphorePermit};
use nanocode_tool_host::{
    effects::{Carried, RemoteBarrier},
    embedded::HostFuture,
    hold::{HoldCall, HoldLedger, LedgerError, Running},
};
use nanocode_types_core::turn_types::{Answer, EffectClass, Effects, HeldCall, Hold, Resumption};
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

/// What `GateHolds::resolve_if` did with an answer.
#[derive(Debug)]
pub enum Resolved {
    /// The answer was saved, and the hold resumed as this says.
    Saved(Resumption),
    /// The hold waits with other content than its caller accepted, so
    /// nothing was saved; the caller reads it again before answering it.
    Changed,
}

/// Lost swaps a release retries before it gives up.
const RELEASE_RETRIES: usize = 8;

/// GateHolds keeps each hold as a `nanocode_types_core::turn_types::Hold` in a gate-store
/// record, fenced by the GateFactLog's owner claim, and moves it only through
/// `Hold::{hold, resolve, release}`. Implements HoldLedger and RemoteBarrier.
///
/// One write runs at a time, and the record is saved before the change is
/// published, so two answers to one hold never both run. Each save swaps the
/// record only if it still holds the bytes this instance last loaded or saved,
/// so a second instance on the same store (whose claim a sole-writer store
/// does not fence) cannot overwrite it. A write whose swap is lost, or whose
/// save fails and so may have landed, reads the record again and decides again
/// before it answers. A dropped save marks the state stale, and the next read
/// or write reads the record again first.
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
    /// The record's bytes as this instance last loaded or saved them.
    saved: Atom<Option<Arc<[u8]>>>,
    resolved: Atom<BTreeSet<String>>,
    claimed: Atom<BTreeSet<String>>,
    effects: Arc<Atom<Effects>>,
    writer: Semaphore,
    /// True while a save is in flight, and after one that may have landed unseen.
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
        let (state, saved) = load(&store, &hold_session).await?;
        Ok(Self {
            facts,
            store,
            hold_session,
            state: Atom::new(state),
            saved: Atom::new(saved),
            resolved: Atom::default(),
            claimed: Atom::default(),
            effects: Arc::new(Atom::new(Effects::default())),
            writer: Semaphore::new(1),
            stale: Atom::new(false),
        })
    }

    pub fn with_effects(mut self, effects: Effects) -> Self {
        self.effects = Arc::new(Atom::new(effects));
        self
    }

    async fn write_turn(&self) -> Result<SemaphorePermit<'_>, StoreError> {
        self.writer
            .acquire_within(std::future::pending::<()>())
            .await
            .map_err(|error| StoreError::Backend(error.to_string()))
    }

    /// Swaps the record to `state`; false when it no longer holds what this
    /// instance last loaded or saved.
    async fn persist(&self, state: &HoldState) -> Result<bool, StoreError> {
        let body: Arc<[u8]> = serde_json::to_vec(state)
            .map_err(|e| StoreError::NotCommitted(e.to_string()))?
            .into();
        let expected = self.saved.get();
        let swapped = self
            .store
            .swap_record(&self.hold_session, expected.as_deref(), &body)
            .await?;
        if swapped {
            self.saved.set(Some(body));
        }
        Ok(swapped)
    }

    /// Reads the record again. Only the holder of the write turn reloads, so a
    /// reload never lands between a write's read of the state and its save.
    async fn reload(&self) -> Result<(), StoreError> {
        let (state, saved) = load(&self.store, &self.hold_session).await?;
        self.state.set(state);
        self.saved.set(saved);
        self.stale.set(false);
        Ok(())
    }

    /// The saved state, read again first if a save may have landed unseen.
    async fn current(&self) -> Result<Arc<HoldState>, StoreError> {
        if *self.stale.get() {
            let _writer = self.write_turn().await?;
            if *self.stale.get() {
                self.reload().await?;
            }
        }
        Ok(self.state.get())
    }

    /// Bytes written by the last persist.
    pub fn last_persist_bytes(&self) -> usize {
        self.saved
            .read(|saved| saved.as_deref().map_or(0, <[u8]>::len))
    }

    pub fn declare(&self, tool: impl Into<String>, class: EffectClass) {
        let tool = tool.into();
        self.effects
            .update(|effects| effects.insert(tool.clone(), class));
    }

    pub fn effect_of(&self, tool: &str) -> EffectClass {
        self.effects.read(|effects| effects.of(tool))
    }

    /// The hold saved under `key`. A key this instance does not hold is read
    /// again from the store, since another instance may have staged it.
    pub async fn held(&self, key: &str) -> Result<Option<Hold>, StoreError> {
        if let Some(hold) = self.current().await?.holds.get(key) {
            return Ok(Some(hold.clone()));
        }
        let _writer = self.write_turn().await?;
        self.reload().await?;
        Ok(self.state.read(|state| state.holds.get(key).cloned()))
    }

    /// Every saved hold, by key.
    pub async fn holds(&self) -> Result<Vec<(String, Hold)>, StoreError> {
        Ok(self
            .current()
            .await?
            .holds
            .iter()
            .map(|(key, hold)| (key.clone(), hold.clone()))
            .collect())
    }

    /// Holds answered to run that no live caller of this instance may still
    /// run: claimed, or loaded from before a restart. Their outcome is unknown.
    pub async fn uncertain_holds(&self) -> Result<Vec<String>, StoreError> {
        // The state before `resolved`: resolve adds its key before it publishes
        // the running hold, so a running hold read here whose key is then not
        // resolved was claimed or loaded, never one still being resolved.
        let state = self.current().await?;
        let resolved = self.resolved.get();
        Ok(state
            .holds
            .iter()
            .filter(|(key, hold)| {
                matches!(hold, Hold::Running { .. }) && !resolved.contains(key.as_str())
            })
            .map(|(key, _)| key.clone())
            .collect())
    }

    /// Resolves the hold under `key` only while `read` accepts it as waiting,
    /// checked in the write that saves the answer, so an answer never runs a
    /// hold that changed after its caller read and checked it. A waiting hold
    /// `read` refuses on the record read fresh is `Resolved::Changed`.
    pub async fn resolve_if(
        &self,
        key: &str,
        answer: Answer,
        read: impl Fn(&Hold) -> bool,
    ) -> Result<Resolved, LedgerError> {
        // The key is resolved before the running hold is published, so no
        // reader sees that hold as uncertain while its caller may still run it.
        self.journal(
            key,
            false,
            |existing| {
                if let Some(waiting @ Hold::Waiting { .. }) = existing
                    && !read(waiting)
                {
                    return Ok((None, Resolved::Changed));
                }
                Hold::resolve(existing, key, answer.clone())
                    .map(|(hold, resumed)| (Some(hold), Resolved::Saved(resumed)))
                    .map_err(LedgerError::Hold)
            },
            |resolved| {
                if matches!(resolved, Resolved::Saved(Resumption::Run { .. })) {
                    self.resolved.update(|resolved| {
                        resolved.insert(key.to_owned());
                    });
                }
            },
        )
        .await
    }

    pub async fn forget_input(&self, key: &str) -> Result<bool, LedgerError> {
        self.journal(
            key,
            true,
            |existing| {
                if matches!(existing, Some(Hold::Running { .. }))
                    && (self.resolved.read(|resolved| resolved.contains(key))
                        || self.claimed.read(|claimed| claimed.contains(key)))
                {
                    return Err(journal(format!(
                        "hold `{key}` is answered and still runs here"
                    )));
                }
                Hold::forget_input(existing, key)
                    .map(|hold| {
                        let forgot = hold.is_some();
                        (hold, forgot)
                    })
                    .map_err(LedgerError::Hold)
            },
            |_| {},
        )
        .await
    }

    /// Saves the hold `next` decides for `key`, runs `saved`, then publishes
    /// the hold. `next` returning no hold writes nothing.
    ///
    /// A decision that writes nothing (a refusal or a no-op) is made again on
    /// the record read fresh, since another instance may have changed the key.
    /// A write whose swap is lost, or whose save failed and may have landed,
    /// reads the record and decides again: a refusal (the hold was answered,
    /// taken or settled meanwhile) is returned as is. A write still to make is
    /// retried when `retry` (a release: nothing but a release moves a running
    /// hold) and otherwise refused as unsaved, so its caller reads the hold
    /// again before it answers it.
    async fn journal<T>(
        &self,
        key: &str,
        retry: bool,
        next: impl Fn(Option<&Hold>) -> Result<(Option<Hold>, T), LedgerError>,
        saved: impl FnOnce(&T),
    ) -> Result<T, LedgerError> {
        let _writer = self.write_turn().await.map_err(journal)?;
        self.facts
            .verify_fence()
            .await
            .map_err(|e| journal(stored(e)))?;
        let mut fresh = *self.stale.get();
        if fresh {
            self.reload().await.map_err(journal)?;
        }
        let mut unsaved: Option<String> = None;
        let mut lost = 0;
        loop {
            let current = self.state.get();
            let existing = current.holds.get(key);
            let (hold, decided) = match next(existing) {
                Ok((Some(hold), decided)) => (hold, decided),
                Ok((None, decided)) if fresh => return Ok(decided),
                Err(error) if fresh => return Err(error),
                _ => {
                    self.reload().await.map_err(journal)?;
                    fresh = true;
                    continue;
                }
            };
            if let Some(why) = unsaved.take()
                && (!retry || lost > RELEASE_RETRIES)
            {
                return Err(journal(why));
            }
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
            unsaved = Some(match self.persist(&state).await {
                Ok(true) => {
                    saved(&decided);
                    self.state.set(state);
                    self.stale.set(false);
                    return Ok(decided);
                }
                Ok(false) => {
                    format!("the hold record changed under this writer; read hold `{key}` again")
                }
                Err(error) => error.to_string(),
            });
            self.reload().await.map_err(journal)?;
            fresh = true;
            lost += 1;
        }
    }
}

async fn load(
    store: &SharedGates,
    session: &Session,
) -> Result<(HoldState, Option<Arc<[u8]>>), StoreError> {
    let records = store.records().await?;
    match records.into_iter().find(|(id, _)| id == session.id()) {
        Some((_, body)) => {
            let state = serde_json::from_slice::<HoldState>(&body).map_err(|error| {
                StoreError::Backend(format!(
                    "corrupt gate hold record for {}: {error}",
                    session.id()
                ))
            })?;
            Ok((state, Some(body.into())))
        }
        None => Ok((HoldState::default(), None)),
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
                false,
                |existing| {
                    Hold::hold(existing, key, &held)
                        .map(|hold| (hold, ()))
                        .map_err(LedgerError::Hold)
                },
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
            match self.resolve_if(key, answer, |_| true).await? {
                Resolved::Saved(resumed) => Ok(resumed),
                Resolved::Changed => unreachable!("a check that accepts every hold refused one"),
            }
        })
    }

    /// The one resolved, unclaimed hold answered for `call_id`. Two such holds
    /// are ambiguous, so neither runs, and a state that cannot be read runs none.
    fn running<'a>(&'a self, call_id: &'a str) -> HostFuture<'a, Option<Running>> {
        Box::pin(async move {
            // The state before `resolved`, as in `uncertain_holds`.
            let state = self.current().await.ok()?;
            let resolved = self.resolved.get();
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
        Box::pin(async move {
            let claimed = self.resolved.update(|resolved| resolved.remove(key));
            if claimed {
                self.claimed.update(|running| running.insert(key.to_owned()));
            }
            claimed
        })
    }

    fn release<'a>(&'a self, key: &'a str) -> HostFuture<'a, Result<(), LedgerError>> {
        Box::pin(async move {
            self.journal(
                key,
                true,
                |existing| {
                    Hold::release(existing, key)
                        .map(|hold| (Some(hold), ()))
                        .map_err(LedgerError::Hold)
                },
                |()| {},
            )
            .await?;
            // On the tool-host path `claim` took the key out of `resolved`
            // before the call ran, so the hold read as uncertain while it ran
            // and this removes nothing. Only a release without a claim keeps
            // the key until the settled hold is published.
            self.resolved.update(|resolved| resolved.remove(key));
            self.claimed.update(|claimed| claimed.remove(key));
            Ok(())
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
