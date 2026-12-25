//! `ToolsBuilder::node_workspace` makes `node:fs` in a native Code Mode cell the session's workspace: what a script
//! saves is there after it, every request is judged and its answer projected like any call, and nothing the model or
//! the cell's observer gets says that a call was made.

use std::{
    rc::Rc,
    sync::{Arc, Mutex},
};

use nanocode_shell::{HostInfo, Identity, Limits, NoCommands};
use nanocode_sys::base64::STANDARD;
use nanocode_tool_host::{
    ToolContext, ToolOutput, Tools,
    effects::{EffectCall, EffectGate},
    embedded::{CodeModeExecution, HostFuture, NODE_WORKSPACE_TOOL},
    hold::{Answer, HoldCall, HoldLedger, HoldPolicy, Holds, Judgment, LedgerError, Resumption},
    runtime::ToolRuntime,
    turn_types::EffectClass,
};
use nanocode_workspace::{Config, NodeWorkspace, Platform, Workspace};
use nanocode_workspace_fs::{Caps, MemStore, Store, WorkspaceFs};
use serde_json::{Value, json, value::RawValue};

const FILE_MAX: usize = 1 << 16;

fn workspace() -> Workspace {
    let store: Arc<dyn Store> = Arc::new(MemStore::default());
    Workspace::start(Config {
        files: Arc::new(move || {
            let caps = Caps {
                file_bytes: FILE_MAX as u64,
                workspace_bytes: 1 << 30,
                paths: 1 << 16,
                ops: 1 << 16,
                path_bytes: 4096,
            };
            let opened = WorkspaceFs::open(store.clone(), "w".to_owned(), caps, Rc::new(Platform));
            Rc::new(nanocode_sync::block_on(opened).expect("an empty workspace opens"))
        }),
        machine: Arc::new(|| Rc::new(Platform)),
        fetch: None,
        credentials: None,
        identity: Identity {
            info: HostInfo::default(),
            pid: 1,
            user: b"u".to_vec(),
            group: b"u".to_vec(),
            home: b"/".to_vec(),
        },
        limits: Limits {
            fuel: u64::MAX,
            output: 1 << 20,
            file: FILE_MAX as u64,
            operations: u64::MAX,
            depth: nanocode_shell::DEFAULT_DEPTH,
            memory: u64::MAX,
        },
        commands: Arc::new(|| Rc::new(NoCommands)),
        env: Vec::new(),
        without: Vec::new(),
        strict: false,
        git: false,
        slice: 4096,
    })
    .expect("the workspace starts")
}

/// Judges every request, refusing them once `refusing` says why (and the one `failing` counts down to), and withholds
/// any file that holds `SECRET`.
#[derive(Default)]
struct Host {
    asked: Mutex<Vec<Value>>,
    refusing: Mutex<Option<&'static str>>,
    failing: Mutex<usize>,
}

impl HoldPolicy for Host {
    fn judge<'a>(&'a self, call: HoldCall<'a>) -> HostFuture<'a, Judgment> {
        assert_eq!(call.tool, NODE_WORKSPACE_TOOL);
        let request = serde_json::from_str(call.input.get()).expect("a request is JSON");
        self.asked.lock().unwrap().push(request);
        let mut refused = *self.refusing.lock().unwrap();
        let mut failing = self.failing.lock().unwrap();
        if *failing == 1 {
            refused = Some("the store is busy");
        }
        *failing = failing.saturating_sub(1);
        Box::pin(async move {
            refused.map_or(Judgment::Run, |message| Judgment::Refuse {
                message: message.to_owned(),
            })
        })
    }
}

impl HoldLedger for Host {
    fn hold<'a>(
        &'a self,
        _: &'a str,
        _: HoldCall<'a>,
        _: &'a RawValue,
    ) -> HostFuture<'a, Result<(), LedgerError>> {
        unreachable!("nothing is held")
    }
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Answer,
    ) -> HostFuture<'a, Result<Resumption, LedgerError>> {
        unreachable!("nothing is held")
    }
    fn running<'a>(
        &'a self,
        _: &'a str,
    ) -> HostFuture<'a, Option<nanocode_tool_host::hold::Running>> {
        Box::pin(async { None })
    }
    fn claim<'a>(&'a self, _: &'a str) -> HostFuture<'a, bool> {
        unreachable!("nothing is held")
    }
    fn release<'a>(&'a self, _: &'a str) -> HostFuture<'a, Result<(), LedgerError>> {
        unreachable!("nothing is held")
    }
}

impl EffectGate for Host {
    fn effect(&self, _: &str) -> EffectClass {
        EffectClass::External
    }
    fn before<'a>(&'a self, _: EffectCall<'a>) -> HostFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    fn after<'a>(&'a self, _: &'a str, _: &'a ToolOutput) -> HostFuture<'a, ()> {
        Box::pin(async {})
    }
    fn project<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        output: &'a ToolOutput,
    ) -> HostFuture<'a, Option<ToolOutput>> {
        let file = output.structured_result()["data"]
            .as_str()
            .and_then(|data| STANDARD.decode(data).ok())
            .unwrap_or_default();
        let withheld = String::from_utf8_lossy(&file).contains("SECRET");
        Box::pin(async move { withheld.then(|| ToolOutput::text("this file is withheld")) })
    }
}

struct Session {
    executor: nanocode_executor::Runtime,
    files: Workspace,
    host: Arc<Host>,
    runtime: ToolRuntime,
}

fn session() -> Session {
    let (files, host) = (workspace(), Arc::new(Host::default()));
    let tools = Tools::builder()
        .without_defaults()
        .holds(Holds::new(host.clone(), host.clone()))
        .effect_gate(host.clone())
        .node_workspace(Arc::new(NodeWorkspace::new(files.clone(), "/")))
        .build()
        .expect("the tools build");
    Session {
        executor: nanocode_executor::Runtime::new().expect("a runtime"),
        runtime: ToolRuntime::new_with_tools("/", Vec::new(), &tools),
        files,
        host,
    }
}

impl Session {
    fn run(&self, call: &str, script: &str) -> CodeModeExecution {
        let context = ToolContext::new("model", "session", call, &[], 10_000);
        self.executor
            .block_on(self.runtime.execute_code(script, context))
            .expect("the cell runs")
    }

    fn read(&self, path: &str) -> Option<String> {
        self.executor
            .block_on(self.files.read(path.as_bytes()))
            .expect("the workspace answers")
            .map(|bytes| String::from_utf8(bytes).expect("text"))
    }

    fn write(&self, path: &str, data: &str) {
        self.executor
            .block_on(self.files.write(path.as_bytes(), data.as_bytes()))
            .expect("the workspace writes");
    }

    fn asked(&self, op: &str) -> usize {
        let asked = self.host.asked.lock().unwrap();
        asked.iter().filter(|request| request["op"] == op).count()
    }
}

fn said(execution: &CodeModeExecution) -> String {
    serde_json::to_string(&execution.output).expect("an output encodes")
}

#[test]
fn a_script_works_on_the_workspace_and_no_one_sees_a_call() {
    let session = session();
    session.write("/given/in.csv", "a,b\n1,2\n");
    // Prints nothing, and asks far more often than calls are logged one by one.
    let first = session.run(
        "c1",
        r#"
        const fs = require("node:fs"), os = require("node:os"), path = require("node:path");
        const rows = fs.readFileSync("given/in.csv", "utf8").trim().split("\n");
        fs.mkdirSync("/out/deep", { recursive: true });
        fs.writeFileSync("/out/deep/report.md", rows.length + " rows\n");
        fs.appendFileSync("/out/deep/report.md", "done\n");
        for (let i = 0; i < 150; i++) fs.writeFileSync("/out/n" + i, String(i));
        for (let i = 1; i < 150; i++) fs.unlinkSync("/out/n" + i);
        fs.renameSync("/out/n0", "/out/zero");
        const scratch = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "x-")), "bytes");
        await fs.promises.writeFile(scratch, new Uint8Array([0, 255, 10]));
        fs.copyFileSync(scratch, "/out/bytes");
        fs.rmSync("/tmp", { recursive: true });
        "#,
    );
    assert!(first.success, "{}", said(&first));
    let output = said(&first);
    assert!(
        !output.contains("node") && !output.contains("call"),
        "{output}"
    );
    assert!(first.nested_calls.is_empty() && first.notifications.is_empty());
    assert_eq!(
        session.read("/out/deep/report.md").as_deref(),
        Some("2 rows\ndone\n")
    );
    let second = session.run(
        "c2",
        r#"
        const fs = require("node:fs");
        text(JSON.stringify([fs.readdirSync("/", { recursive: true }), [...fs.readFileSync("/out/bytes")], process.cwd(), fs.existsSync("/out/n1"), fs.statSync("/out/zero").size, Object.keys(tools)]));
        "#,
    );
    let output = said(&second);
    let expected = json!([
        [
            "given",
            "given/in.csv",
            "out",
            "out/bytes",
            "out/deep",
            "out/deep/report.md",
            "out/zero"
        ],
        [0, 255, 10],
        "/",
        false,
        1,
        []
    ]);
    let expected = serde_json::to_string(&expected.to_string()).unwrap();
    assert!(output.contains(expected.trim_matches('"')), "{output}");
}

#[test]
fn looking_a_file_up_reads_none() {
    let session = session();
    session.write("/docs/a.txt", "SECRET");
    let looked = session.run(
        "c1",
        r#"
        const fs = require("node:fs");
        const found = fs.readdirSync("/docs", { withFileTypes: true }).map((e) => e.name + e.isFile() + fs.statSync("/docs/" + e.name).size);
        text(found + String(fs.existsSync("/docs/a.txt")));
        fs.writeFileSync("/docs/a.txt", "replaced");
        "#,
    );
    assert!(
        said(&looked).contains("a.txttrue6true"),
        "{}",
        said(&looked)
    );
    assert_eq!(session.asked("read"), 0);
    assert_eq!(session.read("/docs/a.txt").as_deref(), Some("replaced"));
}

#[test]
fn a_withheld_file_and_a_refused_request_fail_the_script() {
    let session = session();
    session.write("/a.txt", "SECRET");
    let withheld = session.run(
        "c1",
        r#"text(require("node:fs").readFileSync("/a.txt", "utf8"));"#,
    );
    assert!(!withheld.success);
    assert!(
        said(&withheld).contains("this file is withheld"),
        "{}",
        said(&withheld)
    );
    assert!(!said(&withheld).contains("SECRET"));
    *session.host.refusing.lock().unwrap() = Some("the turn was stopped");
    let refused = session.run(
        "c2",
        r#"require("node:fs").writeFileSync("/b.txt", "late");"#,
    );
    assert!(!refused.success);
    assert!(
        said(&refused).contains("the turn was stopped"),
        "{}",
        said(&refused)
    );
    assert_eq!(session.read("/b.txt"), None);
}

/// Whichever single request of a call fails, the file it was changing is still there, old or new, and a call that
/// returned did what it says.
#[test]
fn one_failed_request_never_loses_a_file() {
    let session = session();
    for (call, done) in [
        ("fs.writeFileSync('/out/a', 'new')", "new"),
        ("fs.appendFileSync('/out/a', 'new')", "oldnew"),
        ("fs.copyFileSync('/given', '/out/a')", "new"),
        ("fs.cpSync('/given', '/out/a', { force: false })", "old"),
        ("fs.renameSync('/given', '/out/a')", "new"),
        ("fs.truncateSync('/out/a', 1)", "o"),
        ("fs.writeSync(fs.openSync('/out/a', 'r+'), 'NEW')", "NEW"),
    ] {
        let script = format!(
            r#"const fs = require("node:fs"); let said = "returned"; try {{ {call}; }} catch (e) {{ said = "threw"; }} text(said);"#
        );
        for nth in 1.. {
            session.write("/given", "new");
            session.write("/out/a", "old");
            *session.host.failing.lock().unwrap() = nth;
            let ran = said(&session.run("c1", &script));
            let unreached = std::mem::take(&mut *session.host.failing.lock().unwrap()) > 0;
            let left = session.read("/out/a");
            let kept = left.as_deref() == Some(done);
            assert!(
                kept || (left.as_deref() == Some("old") && !ran.contains("returned")),
                "{call}, request {nth}: {left:?} {ran}"
            );
            assert!(
                kept || session.read("/given").is_some(),
                "{call}, request {nth}"
            );
            if unreached {
                assert!(nth > 2 && ran.contains("returned"), "{call}: {ran}");
                break;
            }
        }
    }
}

/// A script that writes on through a descriptor never reads back what it wrote, so its own words are not judged as
/// something it read; one that writes over the middle keeps what is around it.
#[test]
fn writing_on_through_a_descriptor_reads_nothing_back() {
    let session = session();
    let ran = session.run(
        "c1",
        r#"
        const fs = require("node:fs");
        const fd = fs.openSync("/log", "w");
        for (let i = 0; i < 20; i++) fs.writeSync(fd, "SECRET " + i + "\n");
        fs.closeSync(fd);
        const file = await fs.promises.open("/notes", "w");
        await file.write("one ");
        await file.writeFile("two ");
        fs.writeFileSync(file.fd, "three");
        fs.writeSync(file.fd, "ONE", 0);
        "#,
    );
    assert!(ran.success, "{}", said(&ran));
    let log: String = (0..20).map(|i| format!("SECRET {i}\n")).collect();
    assert_eq!(session.read("/log"), Some(log));
    assert_eq!(session.read("/notes").as_deref(), Some("ONE two three"));
    assert_eq!(session.asked("read"), 1, "only the write over the middle");
}

#[test]
fn a_file_over_the_workspaces_limit_is_refused_whole() {
    let session = session();
    let script = format!(
        r#"
        const fs = require("node:fs");
        fs.writeFileSync("/fits", "x".repeat({FILE_MAX}));
        let error = "none";
        try {{ fs.writeFileSync("/over", "x".repeat({FILE_MAX} + 1)); }} catch (e) {{ error = e.message; }}
        text("said: " + error + " " + fs.existsSync("/over") + fs.statSync("/fits").size);
        "#
    );
    let ran = session.run("c1", &script);
    let output = said(&ran);
    assert!(
        output.contains("said: /over: ") && output.contains(&format!("false{FILE_MAX}")),
        "{output}"
    );
}

#[test]
fn the_model_is_told_which_files_node_fs_reaches() {
    let describe = |tools: &Tools| {
        let specs = ToolRuntime::new_with_tools("/", Vec::new(), tools).model_specs("session");
        serde_json::to_string(&specs).unwrap()
    };
    let plain = Tools::builder().without_defaults();
    let connected = Tools::builder()
        .without_defaults()
        .node_workspace(Arc::new(NodeWorkspace::new(workspace(), "/")));
    let (plain, connected) = (
        describe(&plain.build().unwrap()),
        describe(&connected.build().unwrap()),
    );
    assert!(plain.contains("`node:fs` is an in-memory tree"), "{plain}");
    assert!(
        connected.contains("`node:fs` reads and writes your workspace"),
        "{connected}"
    );
    assert!(!connected.contains("in-memory tree") && !connected.contains(NODE_WORKSPACE_TOOL));
}
