//! `GateHolds` keeps each hold as a `nanocode_turnlog::Hold` and moves it only through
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

use nanocode_agent::GateHolds;
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, Session, ThinkingRetention};
use nanocode_gates::{
    Extract, Extracted, GateConfig, GateFactLog, Intended, Policy, SharedGates, Tools, Window,
};
use nanocode_tool_host::hold::{
    Answer, Hold, HoldCall, HoldError, HoldLedger, LedgerError, Resumption,
};
use nanocode_turnlog::EffectClass;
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
                                let Some(Hold::Waiting { card: kept, .. }) = holds.held(&k) else {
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
                let actual: BTreeSet<String> = holds.uncertain_holds().into_iter().collect();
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
        let Some(Hold::Waiting { card: kept, .. }) = holds.held("k") else {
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
        assert!(matches!(holds.held("k"), Some(Hold::Settled { .. })));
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
        assert_eq!(holds.uncertain_holds(), vec!["k".to_owned()]);

        // The process crashes mid-run: the hold stays uncertain and is never runnable again.
        let holds = boot(&store).await;
        assert_eq!(holds.uncertain_holds(), vec!["k".to_owned()]);
        assert!(holds.running("c").await.is_none());
        assert!(!holds.claim("k").await);
        holds.release("k").await.unwrap();
        assert!(holds.uncertain_holds().is_empty());
    });
}

#[test]
fn waiting_holds_are_not_uncertain() {
    run(async {
        let store = memory();
        let holds = boot(&store).await;
        stage(&holds, "k", "c", &json!({}), &card(1)).await.unwrap();
        assert!(holds.uncertain_holds().is_empty());
        let holds = boot(&store).await;
        assert!(holds.uncertain_holds().is_empty());
        assert!(matches!(holds.held("k"), Some(Hold::Waiting { .. })));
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
        assert!(matches!(holds.held("k"), Some(Hold::Waiting { .. })));
        holds.resolve("k", Answer::Approved).await.unwrap();
        holds.release("k").await.unwrap();
        assert!(matches!(holds.held("k"), Some(Hold::Settled { .. })));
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
        let Some(Hold::Waiting { input, .. }) = holds.held("k") else {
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
        let mut runs = 0;
        for answer in answers {
            match answer.await.expect("task") {
                Ok(Resumption::Run { .. }) => runs += 1,
                Err(LedgerError::Journal(_) | LedgerError::Hold(HoldError::Answered { .. })) => {}
                other => panic!("unexpected resolve outcome: {other:?}"),
            }
        }
        assert_eq!(runs, 1, "one answer runs");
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
        assert!(matches!(reopened.held("k1"), Some(Hold::Settled { .. })));
        assert!(matches!(reopened.held("k2"), Some(Hold::Waiting { .. })));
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
        assert_eq!(holds.uncertain_holds(), vec!["k".to_owned()]);
        assert!(matches!(holds.held("k2"), Some(Hold::Waiting { .. })));
        assert!(matches!(
            holds.resolve("k", Answer::Approved).await,
            Err(LedgerError::Hold(HoldError::Answered { .. }))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    });
}
