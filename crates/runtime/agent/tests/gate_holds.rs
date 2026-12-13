//! `GateHolds` keeps each hold as a `nanocode_types_core::turn_types::Hold` and moves it only through
//! `Hold::{hold, resolve, release}`, so an approved call runs once with its answered input, a
//! denied call never runs, and a call interrupted mid-run reads as uncertain after a restart.
//!
//! 1. `gate_holds_follow_the_hold_state_machine_across_restarts` – seeded random ops against a
//!    model, reopening on the same store (a new process) between steps.
//! 2. The named tests below pin each lifecycle rule on its own.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

use nanocode_agent::{GateHolds, Resolved};
use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_gatelog::{
    AtRisk, ChunkKey, ChunkSink, Codec, Encoded, GateError, GateStore, Hash, Head, LiveSink,
    MemoryGates, Session, ThinkingRetention, Tip,
};
use nanocode_gates::{
    Extract, Extracted, GateConfig, GateFactLog, Intended, Policy, SharedGates, Tools, Window,
};
use nanocode_tool_host::hold::{
    Answer, Hold, HoldCall, HoldError, HoldLedger, LedgerError, Resumption,
};
use nanocode_types_core::turn_types::EffectClass;
use serde_json::{Value, json, value::RawValue};

const OWNER: &str = "holds-owner";

struct NoExtract;
impl Extract for NoExtract {
    fn blocks(&self, _: &RawValue) -> Result<Extracted, String> {
        Ok(Extracted {
            blocks: Vec::new(),
            cost: 0,
            retrievable: false,
        })
    }
    fn response(&self, _: &[nanocode_gatelog::Block]) -> Result<Box<RawValue>, String> {
        serde_json::value::to_raw_value(&json!({})).map_err(|e| e.to_string())
    }
    fn intended(&self, _: &[nanocode_gatelog::Block], _: usize) -> Option<Intended> {
        None
    }
}

struct NoTools;
impl Tools for NoTools {
    fn effect(&self, _: &str) -> EffectClass {
        EffectClass::None
    }
}

fn config(store: SharedGates) -> Arc<GateConfig> {
    Arc::new(GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk::default(),
            seen: Window::Turns(4),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(NoExtract),
        tools: Arc::new(NoTools),
        workspace: None,
    })
}

/// One process: claims the owner session (fencing out any earlier process) and opens its holds.
async fn boot(store: &SharedGates) -> GateHolds {
    let facts = Arc::new(GateFactLog::new(
        config(Arc::clone(store)),
        Session::new(OWNER),
    ));
    facts.claim().await.expect("claim the owner session");
    GateHolds::open(facts, Arc::clone(store), OWNER)
        .await
        .expect("open gate holds")
}

fn memory() -> SharedGates {
    Arc::new(MemoryGates::new())
}

fn raw(value: &Value) -> Box<RawValue> {
    serde_json::value::to_raw_value(value).expect("raw json")
}

fn card(version: u8) -> Value {
    json!({ "session_id": "sess-1", "version": version })
}

async fn stage(
    holds: &GateHolds,
    key: &str,
    call_id: &str,
    input: &Value,
    card_value: &Value,
) -> Result<(), LedgerError> {
    let input = raw(input);
    let card_raw = raw(card_value);
    let call = HoldCall {
        call_id,
        input: &input,
        session_id: "sess-1",
        tool: "stage_write",
        turn_id: Some("turn-1"),
    };
    holds.hold(key, call, &card_raw).await
}

fn run<F: std::future::Future<Output = ()>>(test: F) {
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .expect("a runtime")
        .block_on(test);
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Stage { key: u8, call: u8, ver: u8 },
    Resolve { key: u8, kind: u8 },
    Claim { key: u8 },
    Release { key: u8 },
    Restart,
}

#[derive(Clone, Debug)]
enum Model {
    Waiting {
        call: String,
        card_v: u8,
        input: String,
    },
    Resolved {
        call: String,
        input: String,
        claimed: bool,
        after_restart: bool,
    },
    Settled {
        call: String,
    },
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u8 {
        u8::try_from(self.next() % n).expect("small")
    }
    fn op(&mut self) -> Op {
        match self.next() % 12 {
            0..4 => Op::Stage {
                key: self.below(3),
                call: self.below(3),
                ver: self.below(3),
            },
            4..7 => Op::Resolve {
                key: self.below(3),
                kind: self.below(3),
            },
            7..9 => Op::Claim { key: self.below(3) },
            9..11 => Op::Release { key: self.below(3) },
            _ => Op::Restart,
        }
    }
}

#[test]
fn gate_holds_follow_the_hold_state_machine_across_restarts() {
    for seed in 1..=60u64 {
        run(async move {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let store = memory();
            let mut holds = boot(&store).await;
            let mut model: BTreeMap<String, Model> = BTreeMap::new();
            let steps = 1 + rng.next() % 30;
            for step in 0..steps {
                let op = rng.op();
                let at = format!("seed {seed} step {step} {op:?}");
                match op {
                    Op::Stage { key, call, ver } => {
                        let k = format!("k{key}");
                        let cid = format!("c{call}");
                        let input = json!({ "k": key, "c": call, "v": ver });
                        let res = stage(&holds, &k, &cid, &input, &card(ver)).await;
                        match model.get(&k) {
                            None => {
                                res.unwrap_or_else(|e| panic!("{at}: {e}"));
                                model.insert(
                                    k,
                                    Model::Waiting {
                                        call: cid,
                                        card_v: ver,
                                        input: raw(&input).get().to_owned(),
                                    },
                                );
                            }
                            Some(Model::Waiting {
                                call: held, card_v, ..
                            }) if *held == cid => {
                                res.unwrap_or_else(|e| panic!("{at}: re-hold: {e}"));
                                let Some(Hold::Waiting { card: kept, .. }) =
                                    holds.held(&k).await.expect("read")
                                else {
                                    panic!("{at}: expected the first hold kept waiting");
                                };
                                let kept: Value = serde_json::from_str(kept.get()).expect("card");
                                assert_eq!(kept["version"], *card_v, "{at}: first card kept");
                            }
                            Some(Model::Waiting { .. }) => assert!(
                                matches!(res, Err(LedgerError::Hold(HoldError::Taken { .. }))),
                                "{at}: {res:?}"
                            ),
                            Some(
                                Model::Resolved { call: held, .. } | Model::Settled { call: held },
                            ) => {
                                if *held == cid {
                                    assert!(
                                        matches!(
                                            res,
                                            Err(LedgerError::Hold(HoldError::Answered { .. }))
                                        ),
                                        "{at}: {res:?}"
                                    );
                                } else {
                                    assert!(
                                        matches!(
                                            res,
                                            Err(LedgerError::Hold(HoldError::Taken { .. }))
                                        ),
                                        "{at}: {res:?}"
                                    );
                                }
                            }
                        }
                    }
                    Op::Resolve { key, kind } => {
                        let k = format!("k{key}");
                        let edited = raw(&json!({ "edited": key, "seq": kind }));
                        let answer = match kind {
                            0 => Answer::Approved,
                            1 => Answer::Edited {
                                input: edited.clone(),
                            },
                            _ => Answer::Denied {
                                reason: Some("no".into()),
                            },
                        };
                        let res = holds.resolve(&k, answer).await;
                        match model.get(&k).cloned() {
                            None => assert!(
                                matches!(res, Err(LedgerError::Hold(HoldError::Unknown { .. }))),
                                "{at}: {res:?}"
                            ),
                            Some(Model::Waiting {
                                call, input: held, ..
                            }) => {
                                let resumed = res.unwrap_or_else(|e| panic!("{at}: {e}"));
                                if kind == 2 {
                                    assert!(
                                        matches!(resumed, Resumption::Answered { .. }),
                                        "{at}: a denial must not run"
                                    );
                                    model.insert(k, Model::Settled { call });
                                } else {
                                    let Resumption::Run {
                                        call_id,
                                        input: got,
                                        ..
                                    } = resumed
                                    else {
                                        panic!("{at}: expected Run");
                                    };
                                    assert_eq!(call_id, call, "{at}");
                                    let want = if kind == 1 {
                                        edited.get()
                                    } else {
                                        held.as_str()
                                    };
                                    assert_eq!(got.get(), want, "{at}: answered input");
                                    model.insert(
                                        k,
                                        Model::Resolved {
                                            call,
                                            input: got.get().to_owned(),
                                            claimed: false,
                                            after_restart: false,
                                        },
                                    );
                                }
                            }
                            Some(_) => assert!(
                                matches!(res, Err(LedgerError::Hold(HoldError::Answered { .. }))),
                                "{at}: {res:?}"
                            ),
                        }
                    }
                    Op::Claim { key } => {
                        let k = format!("k{key}");
                        let won = holds.claim(&k).await;
                        match model.get_mut(&k) {
                            Some(Model::Resolved {
                                claimed,
                                after_restart,
                                ..
                            }) if !*claimed && !*after_restart => {
                                assert!(won, "{at}: the first claim wins");
                                *claimed = true;
                            }
                            _ => assert!(!won, "{at}: no claim"),
                        }
                    }
                    Op::Release { key } => {
                        let k = format!("k{key}");
                        let res = holds.release(&k).await;
                        match model.get(&k).cloned() {
                            Some(Model::Resolved { call, .. }) => {
                                res.unwrap_or_else(|e| panic!("{at}: {e}"));
                                model.insert(k, Model::Settled { call });
                            }
                            None => assert!(
                                matches!(res, Err(LedgerError::Hold(HoldError::Unknown { .. }))),
                                "{at}: {res:?}"
                            ),
                            Some(_) => assert!(
                                matches!(res, Err(LedgerError::Hold(HoldError::NotRunning { .. }))),
                                "{at}: {res:?}"
                            ),
                        }
                    }
                    Op::Restart => {
                        holds = boot(&store).await;
                        for state in model.values_mut() {
                            if let Model::Resolved { after_restart, .. } = state {
                                *after_restart = true;
                            }
                        }
                    }
                }

                let expected: BTreeSet<String> = model
                    .iter()
                    .filter(|(_, state)| {
                        matches!(
                            state,
                            Model::Resolved { claimed: true, .. }
                                | Model::Resolved {
                                    after_restart: true,
                                    ..
                                }
                        )
                    })
                    .map(|(key, _)| key.clone())
                    .collect();
                let actual: BTreeSet<String> = uncertain(&holds).await.into_iter().collect();
                assert_eq!(actual, expected, "{at}: uncertain holds");

                for cid in ["c0", "c1", "c2"] {
                    let runnable: Vec<(&String, &String)> = model
                        .iter()
                        .filter_map(|(key, state)| match state {
                            Model::Resolved {
                                call,
                                input,
                                claimed: false,
                                after_restart: false,
                            } if call == cid => Some((key, input)),
                            _ => None,
                        })
                        .collect();
                    let got = holds.running(cid).await;
                    if let [(key, input)] = runnable.as_slice() {
                        let got = got.unwrap_or_else(|| panic!("{at}: {cid} must be runnable"));
                        assert_eq!(&got.key, *key, "{at}");
                        assert_eq!(got.input.get(), input.as_str(), "{at}");
                    } else {
                        assert!(got.is_none(), "{at}: {cid} ambiguous or absent");
                    }
                }

                let stored: BTreeMap<String, &'static str> = holds
                    .holds()
                    .await
                    .expect("read the holds")
                    .into_iter()
                    .map(|(key, hold)| (key, hold.phase()))
                    .collect();
                let modeled: BTreeMap<String, &'static str> = model
                    .iter()
                    .map(|(key, state)| {
                        let phase = match state {
                            Model::Waiting { .. } => "waiting",
                            Model::Resolved { .. } => "running",
                            Model::Settled { .. } => "settled",
                        };
                        (key.clone(), phase)
                    })
                    .collect();
                assert_eq!(stored, modeled, "{at}: phases");
            }
        });
    }
}

#[test]
fn re_holding_a_waiting_call_keeps_it_and_another_call_is_taken() {
    run(async {
        let holds = boot(&memory()).await;
        stage(&holds, "k", "c", &json!({ "v": 1 }), &card(1))
            .await
            .unwrap();
        stage(&holds, "k", "c", &json!({ "v": 1 }), &card(2))
            .await
            .expect("re-holding the same waiting call is idempotent");
        let Some(Hold::Waiting { card: kept, .. }) = held(&holds, "k").await else {
            panic!("the first hold still waits");
        };
        assert_eq!(kept.get(), raw(&card(1)).get(), "the first card is kept");
        assert!(matches!(
            stage(&holds, "k", "other", &json!({}), &card(1)).await,
            Err(LedgerError::Hold(HoldError::Taken { .. }))
        ));
    });
}

#[test]
fn a_denied_hold_settles_and_never_runs() {
    run(async {
        let holds = boot(&memory()).await;
        stage(&holds, "k", "c", &json!({ "v": 1 }), &card(1))
            .await
            .unwrap();
        let resumed = holds
            .resolve("k", Answer::Denied { reason: None })
            .await
            .unwrap();
        assert!(matches!(resumed, Resumption::Answered { .. }));
        assert!(holds.running("c").await.is_none());
        assert!(matches!(
            held(&holds, "k").await,
            Some(Hold::Settled { .. })
        ));
    });
}

#[test]
fn an_approved_hold_runs_its_answered_input_once_and_never_after_a_restart() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "k", "c", &json!({ "v": 1 }), &card(1))
            .await
            .unwrap();
        let Resumption::Run { input, .. } = holds.resolve("k", Answer::Approved).await.unwrap()
        else {
            panic!("expected Run");
        };
        assert!(matches!(
            holds.resolve("k", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        let running = holds
            .running("c")
            .await
            .expect("the approved call is runnable");
        assert_eq!(running.input.get(), input.get());
        assert!(holds.claim(&running.key).await);
        assert!(!holds.claim(&running.key).await);
        assert_eq!(uncertain(&holds).await, vec!["k".to_owned()]);

        // The process crashes mid-run: the hold stays uncertain and is never runnable again.
        let holds = boot(&store).await;
        assert_eq!(uncertain(&holds).await, vec!["k".to_owned()]);
        assert!(holds.running("c").await.is_none());
        assert!(!holds.claim("k").await);
        holds.release("k").await.unwrap();
        assert!(uncertain(&holds).await.is_empty());
    });
}

#[test]
fn waiting_holds_are_not_uncertain() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "k", "c", &json!({}), &card(1)).await.unwrap();
        assert!(uncertain(&holds).await.is_empty());
        let holds = boot(&store).await;
        assert!(uncertain(&holds).await.is_empty());
        assert!(matches!(
            held(&holds, "k").await,
            Some(Hold::Waiting { .. })
        ));
    });
}

#[test]
fn only_a_running_hold_is_released() {
    run(async {
        let holds = boot(&memory()).await;
        stage(&holds, "k", "c", &json!({}), &card(1)).await.unwrap();
        assert!(matches!(
            holds.release("k").await,
            Err(LedgerError::Hold(HoldError::NotRunning { .. }))
        ));
        assert!(matches!(
            held(&holds, "k").await,
            Some(Hold::Waiting { .. })
        ));
        holds.resolve("k", Answer::Approved).await.unwrap();
        holds.release("k").await.unwrap();
        assert!(matches!(
            held(&holds, "k").await,
            Some(Hold::Settled { .. })
        ));
        assert!(!holds.claim("k").await, "a released hold is not claimable");
    });
}

#[test]
fn concurrent_resolves_have_exactly_one_winner() {
    run(async {
        let holds = Arc::new(boot(&memory()).await);
        stage(&holds, "k", "c", &json!({}), &card(1)).await.unwrap();
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let holds = Arc::clone(&holds);
                nanocode_executor::spawn(async move { holds.resolve("k", Answer::Approved).await })
            })
            .collect();
        let (mut runs, mut answered) = (0, 0);
        for task in tasks {
            match task.await.expect("task") {
                Ok(Resumption::Run { .. }) => runs += 1,
                Err(LedgerError::Hold(HoldError::Answered { .. })) => answered += 1,
                other => panic!("unexpected resolve outcome: {other:?}"),
            }
        }
        assert_eq!((runs, answered), (1, 7));
        let claims: Vec<_> = (0..8)
            .map(|_| {
                let holds = Arc::clone(&holds);
                nanocode_executor::spawn(async move { holds.claim("k").await })
            })
            .collect();
        let mut won = 0;
        for claim in claims {
            won += usize::from(claim.await.expect("task"));
        }
        assert_eq!(won, 1);
    });
}

#[test]
fn a_later_process_fences_out_the_earlier_one() {
    run(async {
        let store = memory();
        let first = boot(&store).await;
        stage(&first, "k", "c", &json!({}), &card(1)).await.unwrap();
        let second = boot(&store).await;
        assert!(matches!(
            first.resolve("k", Answer::Approved).await,
            Err(LedgerError::Journal(_))
        ));
        assert!(first.running("c").await.is_none());
        assert!(matches!(
            second.resolve("k", Answer::Approved).await,
            Ok(Resumption::Run { .. })
        ));
    });
}

#[test]
fn two_answered_holds_sharing_a_call_id_fail_closed_only_while_both_are_unclaimed() {
    run(async {
        let holds = boot(&memory()).await;
        stage(&holds, "k1", "c", &json!({ "turn": 1 }), &card(1))
            .await
            .unwrap();
        stage(&holds, "k2", "c", &json!({ "turn": 2 }), &card(1))
            .await
            .unwrap();
        holds.resolve("k1", Answer::Approved).await.unwrap();
        holds.resolve("k2", Answer::Approved).await.unwrap();
        assert!(
            holds.running("c").await.is_none(),
            "ambiguous: neither runs"
        );
        assert!(holds.claim("k1").await);
        let running = holds.running("c").await.expect("k2 alone is runnable");
        assert_eq!(running.key, "k2");
        assert_eq!(running.input.get(), r#"{"turn":2}"#);
    });
}

/// A record changed under a live process (row 356): the answer read against the old hold never runs, and the
/// changed hold is what the next read sees, so a caller's held-hash check catches it.
#[test]
fn an_answer_never_runs_a_hold_changed_after_it_was_read() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "k", "c", &json!({ "v": "held" }), &card(1))
            .await
            .unwrap();
        let mut tampered: Value =
            serde_json::from_slice(&store.records().await.unwrap()[0].1).unwrap();
        tampered["holds"]["k"]["waiting"]["input"] = json!({ "v": "tampered" });
        store
            .put_record(
                &Session::new(format!("nanocode-holds:{OWNER}")),
                &serde_json::to_vec(&tampered).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            holds.resolve("k", Answer::Approved).await,
            Err(LedgerError::Journal(_))
        ));
        assert!(holds.running("c").await.is_none(), "nothing runs");
        let Some(Hold::Waiting { input, .. }) = held(&holds, "k").await else {
            panic!("the hold still waits");
        };
        assert_eq!(
            input.get(),
            r#"{"v":"tampered"}"#,
            "the next read sees the change"
        );
    });
}

fn sqlite_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gate-holds-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn sqlite(path: &std::path::Path) -> SharedGates {
    Arc::new(
        nanocode_store_sqlite::open(path, nanocode_store_sqlite::Synchronous::Full)
            .await
            .unwrap(),
    )
}

/// Two processes on one gates.sqlite, both alive. The sole-writer store does not fence the earlier one's claim, so
/// the record swap is what keeps two answers sent to both from both running.
#[test]
fn two_live_processes_on_one_sqlite_store_run_an_answer_once() {
    run(async {
        let dir = sqlite_dir("two");
        let path = dir.join("gates.sqlite");
        let first = Arc::new(boot(&sqlite(&path).await).await);
        stage(&first, "k", "c", &json!({}), &card(1)).await.unwrap();
        let second = Arc::new(boot(&sqlite(&path).await).await);
        let answers: Vec<_> = (0..8)
            .map(|i| {
                let holds = Arc::clone(if i % 2 == 0 { &first } else { &second });
                nanocode_executor::spawn(async move { holds.resolve("k", Answer::Approved).await })
            })
            .collect();
        let (mut runs, mut answered) = (0, 0);
        for answer in answers {
            match answer.await.expect("task") {
                Ok(Resumption::Run { .. }) => runs += 1,
                Err(LedgerError::Hold(HoldError::Answered { .. })) => answered += 1,
                other => panic!("unexpected resolve outcome: {other:?}"),
            }
        }
        assert_eq!(
            (runs, answered),
            (1, 7),
            "one answer runs; every other one reads it answered"
        );
        let runnable = usize::from(first.running("c").await.is_some())
            + usize::from(second.running("c").await.is_some());
        assert_eq!(runnable, 1);
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// A process that opened before another one's writes never writes its stale view back over them.
#[test]
fn a_stale_process_never_overwrites_another_ones_holds() {
    run(async {
        let dir = sqlite_dir("stale");
        let path = dir.join("gates.sqlite");
        let a = boot(&sqlite(&path).await).await;
        stage(&a, "k1", "c1", &json!({}), &card(1)).await.unwrap();
        let b = boot(&sqlite(&path).await).await;
        a.resolve("k1", Answer::Approved).await.unwrap();
        a.release("k1").await.unwrap();
        assert!(matches!(
            stage(&b, "k2", "c2", &json!({}), &card(1)).await,
            Err(LedgerError::Journal(_))
        ));
        stage(&b, "k2", "c2", &json!({}), &card(1))
            .await
            .expect("the stale process reloads and then writes");
        let reopened = boot(&sqlite(&path).await).await;
        assert!(matches!(
            held(&reopened, "k1").await,
            Some(Hold::Settled { .. })
        ));
        assert!(matches!(
            held(&reopened, "k2").await,
            Some(Hold::Waiting { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn holds_survive_a_restart_on_sqlite() {
    run(async {
        let dir = sqlite_dir("restart");
        let path = dir.join("gates.sqlite");
        let open = || sqlite(&path);
        {
            let holds = boot(&open().await).await;
            stage(&holds, "k", "c", &json!({ "v": 1 }), &card(1))
                .await
                .unwrap();
            stage(&holds, "k2", "c2", &json!({ "v": 2 }), &card(1))
                .await
                .unwrap();
            holds.resolve("k", Answer::Approved).await.unwrap();
        }
        let holds = boot(&open().await).await;
        assert_eq!(uncertain(&holds).await, vec!["k".to_owned()]);
        assert!(matches!(
            held(&holds, "k2").await,
            Some(Hold::Waiting { .. })
        ));
        assert!(matches!(
            holds.resolve("k", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    });
}

async fn held(holds: &GateHolds, key: &str) -> Option<Hold> {
    holds.held(key).await.expect("read the hold")
}

async fn uncertain(holds: &GateHolds) -> Vec<String> {
    holds
        .uncertain_holds()
        .await
        .expect("read the uncertain holds")
}

/// Two live processes on one gates.sqlite (each opened its view before the other wrote).
async fn two_processes(name: &str) -> (PathBuf, GateHolds, GateHolds) {
    let dir = sqlite_dir(name);
    let path = dir.join("gates.sqlite");
    let a = boot(&sqlite(&path).await).await;
    let b = boot(&sqlite(&path).await).await;
    (dir, a, b)
}

/// Finding 1: a writer that loses its swap to a hold the other writer already answered reports it answered (the
/// caller settles it as outcome unknown), never as an unsaved journal (the caller would offer it again).
#[test]
fn a_lost_swap_on_a_hold_the_other_writer_answered_reports_it_answered() {
    run(async {
        let dir = sqlite_dir("lost-answered");
        let path = dir.join("gates.sqlite");
        let a = boot(&sqlite(&path).await).await;
        stage(&a, "k", "c", &json!({ "v": 1 }), &card(1))
            .await
            .unwrap();
        stage(&a, "d", "cd", &json!({ "v": 2 }), &card(1))
            .await
            .unwrap();
        let b = boot(&sqlite(&path).await).await;
        b.resolve("k", Answer::Approved).await.unwrap();
        b.resolve("d", Answer::Denied { reason: None })
            .await
            .unwrap();
        assert!(matches!(
            a.resolve("k", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        assert!(a.running("c").await.is_none(), "the loser never runs it");
        assert!(matches!(
            a.resolve("d", Answer::Denied { reason: None }).await,
            Err(LedgerError::Hold(HoldError::Answered {
                answered: nanocode_tool_host::hold::Answered::Denied,
                ..
            }))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// Finding 2: a writer whose view predates another writer's hold reads that hold and answers it, instead of calling it
/// unknown (which the Control Plane treats as spent) while it stays waiting and approvable. A re-hold of a call the
/// other writer answered is refused, not reported held.
#[test]
fn a_writer_reads_and_answers_a_hold_the_other_writer_staged() {
    run(async {
        let (dir, a, b) = two_processes("other-staged").await;
        stage(&a, "k", "c", &json!({ "v": 1 }), &card(1))
            .await
            .unwrap();
        assert!(
            matches!(held(&b, "k").await, Some(Hold::Waiting { .. })),
            "b reads a's hold"
        );
        assert!(matches!(
            b.resolve("k", Answer::Denied { reason: None }).await,
            Ok(Resumption::Answered { .. })
        ));

        stage(&b, "r", "cr", &json!({ "v": 2 }), &card(1))
            .await
            .unwrap();
        held(&a, "r").await;
        b.resolve("r", Answer::Approved).await.unwrap();
        assert!(matches!(
            stage(&a, "r", "cr", &json!({ "v": 2 }), &card(1)).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// Finding 3: a release whose swap loses to an unrelated write settles anyway, so a call that ran never strands in
/// Running (read as uncertain forever).
#[test]
fn a_release_settles_through_an_unrelated_write() {
    run(async {
        let dir = sqlite_dir("release");
        let path = dir.join("gates.sqlite");
        let a = boot(&sqlite(&path).await).await;
        stage(&a, "k", "c", &json!({}), &card(1)).await.unwrap();
        a.resolve("k", Answer::Approved).await.unwrap();
        let running = a.running("c").await.expect("runnable");
        assert!(a.claim(&running.key).await);
        let b = boot(&sqlite(&path).await).await;
        stage(&b, "other", "co", &json!({}), &card(1))
            .await
            .unwrap();
        a.release("k").await.expect("the release settles");
        assert!(matches!(held(&a, "k").await, Some(Hold::Settled { .. })));
        assert!(uncertain(&a).await.is_empty());
        assert!(
            matches!(held(&a, "other").await, Some(Hold::Waiting { .. })),
            "b's hold is kept"
        );
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// Finding 4: a reader racing resolves never sees a hold its writer just resolved, and nobody claimed, as uncertain.
#[test]
fn uncertain_holds_never_lists_a_hold_being_resolved() {
    run(async {
        let holds = Arc::new(boot(&memory()).await);
        let keys: Vec<String> = (0..300).map(|i| format!("k{i}")).collect();
        for key in &keys {
            stage(&holds, key, key, &json!({}), &card(1)).await.unwrap();
        }
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let (holds, done) = (Arc::clone(&holds), Arc::clone(&done));
                nanocode_executor::spawn(async move {
                    let mut reads = 0u64;
                    while !done.load(std::sync::atomic::Ordering::SeqCst) {
                        let seen = uncertain(&holds).await;
                        assert!(
                            seen.is_empty(),
                            "a live resolved hold read as uncertain: {seen:?}"
                        );
                        reads += 1;
                        nanocode_executor::yield_now().await;
                    }
                    reads
                })
            })
            .collect();
        for key in &keys {
            holds.resolve(key, Answer::Approved).await.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        for reader in readers {
            assert!(reader.await.expect("reader") > 0);
        }
    });
}

/// What the next record swap does after (or instead of) writing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Swap {
    Writes,
    FailsUnwritten,
    WritesThenFails,
    WritesThenHangs,
}

/// MemoryGates whose next record swap can fail before writing, fail after writing, or write and never return.
struct Faulty {
    inner: MemoryGates,
    next: std::sync::Mutex<Swap>,
}

impl Faulty {
    fn shared() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryGates::new(),
            next: std::sync::Mutex::new(Swap::Writes),
        })
    }

    fn next_swap(&self, swap: Swap) {
        *self.next.lock().unwrap() = swap;
    }
}

impl GateStore for Faulty {
    fn keeps_records(&self) -> bool {
        self.inner.keeps_records()
    }
    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_record(session, body)
    }
    fn swap_record<'a>(
        &'a self,
        session: &'a Session,
        expected: Option<&'a [u8]>,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            let swap = std::mem::replace(&mut *self.next.lock().unwrap(), Swap::Writes);
            let failed = || StoreError::Backend("the swap's reply was lost".to_owned());
            if swap == Swap::FailsUnwritten {
                return Err(failed());
            }
            let wrote = self.inner.swap_record(session, expected, body).await?;
            match swap {
                Swap::WritesThenFails => Err(failed()),
                Swap::WritesThenHangs => std::future::pending().await,
                _ => Ok(wrote),
            }
        })
    }
    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        self.inner.records()
    }
    fn next_epoch(&self, current: u64) -> Option<u64> {
        self.inner.next_epoch(current)
    }
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.claim(session)
    }
    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.inner.tip(session)
    }
    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        self.inner.append(session, head, gate)
    }
    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.live(session, sink)
    }
    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.chunks(session, keys, sink)
    }
    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.template(digest)
    }
    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_template(digest, body)
    }
}

/// Findings 5 and 6b: a resolve whose swap landed but whose reply was lost is refused as answered (its caller settles
/// it as outcome unknown, never "still held"), reads as uncertain, and never runs. A swap that failed before writing
/// leaves the hold waiting.
#[test]
fn a_resolve_whose_reply_was_lost_after_it_landed_reads_answered_and_never_runs() {
    run(async {
        let faulty = Faulty::shared();
        let store: SharedGates = faulty.clone();
        let holds = boot(&store).await;
        for key in ["lost", "unwritten"] {
            stage(&holds, key, key, &json!({ "v": key }), &card(1))
                .await
                .unwrap();
        }
        faulty.next_swap(Swap::FailsUnwritten);
        assert!(matches!(
            holds.resolve("unwritten", Answer::Approved).await,
            Err(LedgerError::Journal(_))
        ));
        assert!(matches!(
            held(&holds, "unwritten").await,
            Some(Hold::Waiting { .. })
        ));

        faulty.next_swap(Swap::WritesThenFails);
        assert!(matches!(
            holds.resolve("lost", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        assert_eq!(uncertain(&holds).await, vec!["lost".to_owned()]);
        assert!(holds.running("lost").await.is_none(), "it never runs");
        assert!(matches!(
            holds.resolve("unwritten", Answer::Approved).await,
            Ok(Resumption::Run { .. })
        ));
    });
}

/// Findings 5 and 6b: a resolve dropped after its swap landed (a client disconnect) leaves memory behind the record.
/// Every reader reads the record again: the hold is running, uncertain, never runnable, and the next answer is refused
/// as answered.
#[test]
fn a_resolve_dropped_after_it_landed_reads_answered_and_never_runs() {
    run(async {
        let faulty = Faulty::shared();
        let store: SharedGates = faulty.clone();
        let holds = boot(&store).await;
        stage(&holds, "k", "c", &json!({}), &card(1)).await.unwrap();
        faulty.next_swap(Swap::WritesThenHangs);
        let dropped = nanocode_executor::timeout(
            std::time::Duration::from_millis(200),
            holds.resolve("k", Answer::Approved),
        )
        .await;
        assert!(
            dropped.is_err(),
            "the resolve was dropped after its swap landed"
        );
        assert!(matches!(
            held(&holds, "k").await,
            Some(Hold::Running { .. })
        ));
        assert_eq!(uncertain(&holds).await, vec!["k".to_owned()]);
        assert!(holds.running("c").await.is_none(), "it never runs");
        assert!(matches!(
            holds.resolve("k", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
    });
}

/// Finding 6a: a record corrupted under a live ledger fails every write and read closed and is never overwritten.
#[test]
fn a_record_corrupted_under_a_live_ledger_fails_closed_without_overwriting() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "ran", "c1", &json!({}), &card(1))
            .await
            .unwrap();
        holds.resolve("ran", Answer::Approved).await.unwrap();
        assert!(holds.claim("ran").await);
        stage(&holds, "waits", "c2", &json!({}), &card(1))
            .await
            .unwrap();
        let session = Session::new(format!("nanocode-holds:{OWNER}"));
        store.put_record(&session, b"{not-json").await.unwrap();

        assert!(matches!(
            stage(&holds, "new", "c3", &json!({}), &card(1)).await,
            Err(LedgerError::Journal(_))
        ));
        assert!(matches!(
            holds.resolve("waits", Answer::Approved).await,
            Err(LedgerError::Journal(_))
        ));
        assert!(matches!(
            holds.release("ran").await,
            Err(LedgerError::Journal(_))
        ));
        assert!(holds.running("c2").await.is_none());
        assert!(holds.held("new").await.is_err());
        assert!(holds.uncertain_holds().await.is_err());
        let records = store.records().await.unwrap();
        assert_eq!(
            records[0].1, b"{not-json",
            "the corrupt record is never overwritten"
        );
    });
}

/// Row 356: an answer checked against what its caller read never runs a hold changed since, and reads
/// `Resolved::Changed` (not an unsaved journal), whether the changed record reached memory before the answer (here
/// through a read of another key) or only the answer's lost save finds it.
#[test]
fn an_answer_checked_against_its_read_never_runs_a_hold_changed_since() {
    for read_again_first in [true, false] {
        run(async {
            let store = memory();
            let holds = boot(&store).await;
            stage(&holds, "k", "c", &json!({ "v": "held" }), &card(1))
                .await
                .unwrap();
            let read = held(&holds, "k").await.expect("the caller reads the hold");
            let Hold::Waiting { input: read, .. } = read else {
                panic!("waiting");
            };
            let mut tampered: Value =
                serde_json::from_slice(&store.records().await.unwrap()[0].1).unwrap();
            tampered["holds"]["k"]["waiting"]["input"] = json!({ "v": "tampered" });
            store
                .put_record(
                    &Session::new(format!("nanocode-holds:{OWNER}")),
                    &serde_json::to_vec(&tampered).unwrap(),
                )
                .await
                .unwrap();
            if read_again_first {
                assert!(
                    held(&holds, "elsewhere").await.is_none(),
                    "a miss reads the record again"
                );
            } else {
                let Some(Hold::Waiting { input, .. }) = held(&holds, "k").await else {
                    panic!("waiting");
                };
                assert_eq!(input.get(), read.get(), "memory still holds what the caller read");
            }

            let unchanged = |hold: &Hold| {
                matches!(hold, Hold::Waiting { input, .. } if input.get() == read.get())
            };
            let resolved = holds.resolve_if("k", Answer::Approved, unchanged).await;
            assert!(
                matches!(resolved, Ok(Resolved::Changed)),
                "read again first {read_again_first}: {resolved:?}"
            );
            assert!(holds.running("c").await.is_none(), "nothing runs");
            assert!(
                matches!(held(&holds, "k").await, Some(Hold::Waiting { .. })),
                "the hold still waits"
            );
        });
    }
}

type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

struct Resuming(Arc<std::sync::atomic::AtomicUsize>);

impl nanocode_tool_provider::DynamicToolProvider for Resuming {
    fn contains(&self, name: &str) -> bool {
        name == "write"
    }

    fn resumes(&self, _name: &str) -> bool {
        true
    }

    fn recover<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _name: &'life1 str,
        _input: Value,
        _context: nanocode_tools::ToolContext<'life2>,
    ) -> Boxed<'async_trait, Option<nanocode_tools::ToolOutput>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Some(nanocode_tools::ToolOutput::text("ran")) })
    }
}

struct RefuseAll;

impl nanocode_tool_host::hold::HoldPolicy for RefuseAll {
    fn judge<'a>(&'a self, _call: HoldCall<'a>) -> Boxed<'a, nanocode_tool_host::hold::Judgment> {
        Box::pin(async {
            nanocode_tool_host::hold::Judgment::Refuse {
                message: "refused".to_owned(),
            }
        })
    }
}

#[test]
fn a_held_provider_never_resumes_a_call_its_policy_did_not_judge() {
    run(async {
        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let holds = nanocode_tool_host::hold::Holds::new(
            Arc::new(RefuseAll),
            Arc::new(boot(&memory()).await),
        );
        let held = holds.wrap_provider(Arc::new(Resuming(Arc::clone(&ran))));
        assert!(!held.resumes("write"));
        let context = nanocode_tools::ToolContext::new("model", "sess-1", "call-1", &[], 0);
        assert!(held.recover("write", json!({}), context).await.is_none());
        assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 0);
    });
}

/// `forget_input` clears the input only of a hold that will never run here: never a waiting hold, an answered one not
/// yet claimed, or one claimed and still running; a running hold a later process found (uncertain) is cleared once.
#[test]
fn forgetting_an_input_spares_every_hold_that_may_still_run() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "w", "cw", &json!({ "v": 1 }), &card(1)).await.unwrap();
        assert!(holds.forget_input("w").await.is_err(), "a waiting hold");
        stage(&holds, "r", "cr", &json!({ "v": 2 }), &card(1)).await.unwrap();
        holds.resolve("r", Answer::Approved).await.unwrap();
        assert!(holds.forget_input("r").await.is_err(), "an answered hold not yet claimed");
        assert!(holds.claim("r").await);
        assert!(holds.forget_input("r").await.is_err(), "a claimed hold still running");
        holds.release("r").await.unwrap();
        assert!(!holds.forget_input("r").await.unwrap(), "a settled hold keeps no input");

        stage(&holds, "u", "cu", &json!({ "secret": "x" }), &card(1)).await.unwrap();
        holds.resolve("u", Answer::Approved).await.unwrap();
        assert!(holds.claim("u").await);
        let holds = boot(&store).await;
        assert!(holds.forget_input("u").await.unwrap());
        assert!(matches!(held(&holds, "u").await, Some(Hold::Running { input, .. }) if input.get() == "null"));
        assert!(!holds.forget_input("u").await.unwrap());
        assert_eq!(uncertain(&holds).await, vec!["u".to_owned()]);
        assert!(holds.forget_input("missing").await.is_err());
    });
}
