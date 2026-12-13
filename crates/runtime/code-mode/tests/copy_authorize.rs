//! `copy(from, to)` reaches a session's hands only through the pool's `HandAuthorizer`, like every other
//! hand call: a refusal on either hand stops the copy before either hand does anything.

use std::sync::{Arc, Mutex};

use nanocode_code_mode::{
    ToolContext, ToolDefinition,
    embedded::{COPY_HOST_TOOL, CodeModeExecution, CodeModeHost, CodeModeHostError, HostFuture},
    remote::{CodeModeExecutors, HandAuthorizer, HandCallDecision, PeerOperation},
};
use serde_json::{Value, json};

#[derive(Default)]
struct Hand {
    peered: Mutex<Vec<String>>,
}

impl CodeModeHost for Hand {
    fn tool_definitions(
        &self,
        _session_id: &str,
    ) -> Result<Vec<ToolDefinition>, CodeModeHostError> {
        Ok(Vec::new())
    }

    fn execute<'a>(
        &'a self,
        _source: &'a str,
        _context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        Box::pin(async { Err(CodeModeHostError::new("unused")) })
    }

    fn peer(&self, operation: PeerOperation) -> HostFuture<'_, Result<Value, CodeModeHostError>> {
        self.peered.lock().unwrap().push(format!("{operation:?}"));
        Box::pin(async {
            Ok(json!({
                "kind": "file",
                "files": 1,
                "bytes": 3,
                "sha256": "00",
                "transport": "local",
                "elapsed_ms": 0,
            }))
        })
    }
}

/// Refuses every call on `refused`, records every call it is asked about.
struct Authorizer {
    refused: &'static str,
    asked: Mutex<Vec<(String, String, String, Value)>>,
}

impl HandAuthorizer for Authorizer {
    fn authorize_call<'a>(
        &'a self,
        session_id: &'a str,
        hand: &'a str,
        name: &'a str,
        input: &'a Value,
    ) -> HostFuture<'a, HandCallDecision> {
        self.asked.lock().unwrap().push((
            session_id.to_owned(),
            hand.to_owned(),
            name.to_owned(),
            input.clone(),
        ));
        let decision = if hand == self.refused {
            HandCallDecision::Refuse(format!("turn stopped; `{hand}` refused"))
        } else {
            HandCallDecision::Allow
        };
        Box::pin(async move { decision })
    }
}

struct Pool {
    executors: CodeModeExecutors,
    a: Arc<Hand>,
    b: Arc<Hand>,
    authorizer: Arc<Authorizer>,
}

fn pool(refused: &'static str) -> Pool {
    let executors = CodeModeExecutors::new();
    let a = Arc::new(Hand::default());
    let b = Arc::new(Hand::default());
    executors.insert("a", a.clone());
    executors.insert("b", b.clone());
    let authorizer = Arc::new(Authorizer {
        refused,
        asked: Mutex::default(),
    });
    executors.set_authorizer(Some(authorizer.clone()));
    Pool {
        executors,
        a,
        b,
        authorizer,
    }
}

fn copy(pool: &Pool, from: &str, to: &str) -> nanocode_code_mode::ToolOutput {
    let calls = pool.executors.calls();
    nanocode_executor::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(async {
            calls
                .copy(
                    Some(from),
                    "/src/f.txt",
                    Some(to),
                    "/dst/f.txt",
                    ToolContext::new("model", "session-1", "call-1", &[], 1024),
                )
                .await
        })
}

fn touched(pool: &Pool) -> usize {
    pool.a.peered.lock().unwrap().len() + pool.b.peered.lock().unwrap().len()
}

#[test]
fn a_refused_destination_stops_a_cross_hand_copy() {
    let pool = pool("b");
    let output = copy(&pool, "a", "b");
    assert!(!output.success, "a refused copy fails");
    assert_eq!(
        touched(&pool),
        0,
        "neither hand serves, pulls, receives or pushes"
    );
    let asked = pool.authorizer.asked.lock().unwrap();
    assert!(
        asked
            .iter()
            .any(|(session, hand, name, _)| session == "session-1"
                && hand == "b"
                && name == COPY_HOST_TOOL),
        "the destination hand is authorized: {asked:?}"
    );
}

#[test]
fn a_refused_source_stops_a_cross_hand_copy() {
    let pool = pool("a");
    let output = copy(&pool, "a", "b");
    assert!(!output.success);
    assert_eq!(touched(&pool), 0);
}

#[test]
fn a_refused_hand_stops_a_copy_within_it() {
    let pool = pool("a");
    let output = copy(&pool, "a", "a");
    assert!(!output.success);
    assert_eq!(touched(&pool), 0);
}

#[test]
fn an_authorized_copy_runs_and_names_both_ends() {
    let pool = pool("none");
    let output = copy(&pool, "a", "a");
    assert!(output.success, "an allowed copy runs");
    assert_eq!(touched(&pool), 1, "the hand copies locally once");
    let asked = pool.authorizer.asked.lock().unwrap();
    assert_eq!(asked.len(), 1, "one hand is asked once");
    assert_eq!(
        asked[0].3,
        json!({ "from_hand": "a", "from_path": "/src/f.txt", "to_hand": "a", "to_path": "/dst/f.txt" })
    );
}

/// A copy between two hands relays through the brain's own sockets to each hand: neither hand is asked to open a
/// listener or dial the other (`Serve`, `Pull`, `Receive`, `Push`), so no hand-to-hand socket bypasses the brain or
/// outlives its teardown.
#[test]
fn a_cross_hand_copy_relays_through_the_brain_and_opens_no_direct_socket() {
    let pool = pool("none");
    let _ = copy(&pool, "a", "b");
    let asked: Vec<String> = pool
        .a
        .peered
        .lock()
        .unwrap()
        .iter()
        .chain(pool.b.peered.lock().unwrap().iter())
        .cloned()
        .collect();
    assert!(!asked.is_empty(), "the copy reached a hand");
    for operation in &asked {
        for direct in ["Serve", "Pull", "Receive", "Push"] {
            assert!(
                !operation.starts_with(direct),
                "a hand was asked to transfer directly: {operation}"
            );
        }
    }
}
