#![cfg(not(target_family = "wasm"))]

use nanocode_computer::{
    ComputerConfig,
    stream::{BatchStep, ControlGate, DispatchState, FocusTarget, StepExecutor, run_batch},
};
#[cfg(unix)]
use nanocode_computer::DesktopTool;
#[cfg(unix)]
use nanocode_tool_contracts::{ToolOutputBody, ToolOutputContent};
#[cfg(unix)]
use nanocode_types::ImageDetail;
#[cfg(unix)]
use serde_json::json;

struct AlwaysOk(usize);

impl StepExecutor for AlwaysOk {
    fn execute(&mut self, _index: usize, _step: &BatchStep) -> DispatchState {
        self.0 += 1;
        DispatchState::Confirmed("ok".into())
    }
}

#[test]
fn computer_config_defaults_and_builders() {
    let default = ComputerConfig::default();
    assert!(!default.allow_sensitive);
    assert!(default.screenshots);

    let configured = ComputerConfig::default()
        .allow_sensitive(true)
        .screenshots(false);
    assert!(configured.allow_sensitive);
    assert!(!configured.screenshots);
}

#[test]
fn control_gate_allow_sensitive_controls_check_policy_and_run_batch() {
    let target = FocusTarget {
        pid: 42,
        window_id: 7,
    };
    let step = BatchStep {
        tool: "click".into(),
        app_name: "1Password".into(),
        app_id: "com.1password.1password".into(),
        target,
        requires_focus: true,
        destructive: false,
        confirmed: true,
    };

    let strict = ControlGate::new();
    strict.set_focus(Some(target));
    assert!(strict.check_policy("1Password", "com.1password.1password").is_err());
    let mut exec = AlwaysOk(0);
    let outcome = run_batch(std::slice::from_ref(&step), &strict, &mut exec).expect("batch runs");
    assert_eq!(outcome.completed, 0);
    assert_eq!(outcome.refused_at, Some(0));
    assert_eq!(exec.0, 0);

    let permissive = ControlGate::new().with_allow_sensitive(true);
    permissive.set_focus(Some(target));
    assert!(
        permissive
            .check_policy("1Password", "com.1password.1password")
            .is_ok()
    );
    let mut exec = AlwaysOk(0);
    let outcome =
        run_batch(std::slice::from_ref(&step), &permissive, &mut exec).expect("batch runs");
    assert_eq!(outcome.completed, 1);
    assert_eq!(outcome.refused_at, None);
    assert_eq!(exec.0, 1);
}

#[cfg(target_os = "macos")]
#[test]
fn session_config_threads_allow_sensitive_to_control_gate() {
    use nanocode_computer::{
        Leases, LiveHud,
        embedded::{DesktopSession, SessionConfig},
    };
    use nanocode_sync::Atom;
    use std::{sync::Arc, time::Duration};

    let gate = Arc::new(ControlGate::new());
    assert!(gate.check_policy("Keychain Access", "com.apple.keychainaccess").is_err());

    let _session = DesktopSession::with_config(
        Arc::clone(&gate),
        Arc::new(LiveHud::new()),
        Arc::new(Atom::new(Leases::new(Duration::from_secs(60)))),
        SessionConfig {
            allow_sensitive: true,
            ..SessionConfig::default()
        },
    );
    assert!(gate.check_policy("Keychain Access", "com.apple.keychainaccess").is_ok());
}

#[cfg(unix)]
#[test]
fn desktop_prepare_args_disables_screenshots_and_defaults_ax_on_observe() {
    let mut click = json!({"pid": 1, "x": 10, "y": 20});
    DesktopTool::prepare_args("click", &mut click, "s1", Some("t1"), true);
    assert_eq!(click["include_screenshot"], json!(true));

    let mut click_no_ss = json!({"pid": 1, "x": 10, "y": 20, "include_screenshot": true});
    DesktopTool::prepare_args("click", &mut click_no_ss, "s1", Some("t1"), false);
    assert_eq!(click_no_ss["include_screenshot"], json!(false));

    // observe defaults include_ax = true when neither include_ax nor include_accessibility_tree is set
    let mut observe = json!({"pid": 1});
    DesktopTool::prepare_args("observe", &mut observe, "s1", None, false);
    assert_eq!(observe["include_screenshot"], json!(false));
    assert_eq!(observe["include_ax"], json!(true));

    // explicit include_ax: false is respected
    let mut observe_no_ax = json!({"pid": 1, "include_ax": false});
    DesktopTool::prepare_args("observe", &mut observe_no_ax, "s1", None, false);
    assert_eq!(observe_no_ax["include_screenshot"], json!(false));
    assert_eq!(observe_no_ax["include_ax"], json!(false));

    // explicit include_accessibility_tree: false is respected
    let mut observe_no_tree = json!({"pid": 1, "include_accessibility_tree": false});
    DesktopTool::prepare_args("observe", &mut observe_no_tree, "s1", None, false);
    assert_eq!(observe_no_tree["include_screenshot"], json!(false));
    assert!(observe_no_tree.get("include_ax").is_none());

    // run_steps forces include_screenshot = false at top level and on every step (even missing args)
    let mut batch = json!({
        "pid": 1,
        "include_screenshot": true,
        "steps": [
            {"tool": "click", "args": {"x": 5, "y": 6, "include_screenshot": true}},
            {"tool": "press_key"},
            {"tool": "observe", "args": {}},
            {"tool": "observe", "args": {"include_accessibility_tree": false}}
        ]
    });
    DesktopTool::prepare_args("run_steps", &mut batch, "s1", None, false);
    assert_eq!(batch["include_screenshot"], json!(false));
    assert_eq!(batch["steps"][0]["args"]["include_screenshot"], json!(false));
    assert_eq!(batch["steps"][1]["args"]["include_screenshot"], json!(false));
    assert_eq!(batch["steps"][2]["args"]["include_screenshot"], json!(false));
    assert_eq!(batch["steps"][2]["args"]["include_ax"], json!(true));
    assert_eq!(batch["steps"][3]["args"]["include_screenshot"], json!(false));
    assert!(batch["steps"][3]["args"].get("include_ax").is_none());
}

#[cfg(unix)]
#[test]
fn desktop_strip_images_preserves_text_and_keeps_browser_convert_result_intact() {
    let raw = json!({
        "content": [
            {"type": "text", "text": "clicked"},
            {"type": "image", "mimeType": "image/jpeg", "data": "AAAA"}
        ],
        "structuredContent": {"pid": 1}
    });

    // BrowserTool uses DesktopTool::convert_result directly and MUST keep InputImage.
    let browser_output = DesktopTool::convert_result(&raw, ImageDetail::Original);
    let ToolOutputBody::Content(items) = &browser_output.output else {
        panic!("expected content items");
    };
    assert!(
        items
            .iter()
            .any(|item| matches!(item, ToolOutputContent::InputImage { .. })),
        "convert_result must preserve InputImage for BrowserTool"
    );

    // DesktopTool::strip_images drops InputImage and preserves text + structuredContent.
    let stripped = DesktopTool::strip_images(browser_output);
    assert!(stripped.success);
    let ToolOutputBody::Content(items) = &stripped.output else {
        panic!("expected content items");
    };
    assert!(
        items
            .iter()
            .all(|item| !matches!(item, ToolOutputContent::InputImage { .. })),
        "strip_images must remove InputImage"
    );
    assert_eq!(items.len(), 2);

    // Image-only result falls back to "ok" after stripping.
    let image_only = json!({
        "content": [{"type": "image", "mimeType": "image/png", "data": "BBBB"}]
    });
    let stripped_only =
        DesktopTool::strip_images(DesktopTool::convert_result(&image_only, ImageDetail::Low));
    assert!(stripped_only.success);
    let ToolOutputBody::Content(items) = &stripped_only.output else {
        panic!("expected content items");
    };
    assert_eq!(items.len(), 1);
    assert!(matches!(
        &items[0],
        ToolOutputContent::InputText { text } if text == "ok"
    ));
}
