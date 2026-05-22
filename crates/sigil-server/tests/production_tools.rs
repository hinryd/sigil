#![allow(unused_imports)]

use serde_json::json;
use sigil_server::policy::{Policy, get_home_dir};
use sigil_server::{
    EditFileTool, LogBus, ProviderRegistry, ReadFileTool, RunContext, Runtime, ShellTool, Store,
    Tool, ToolRegistry, WriteFileTool,
};
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

fn create_run_context(allowed_paths: Vec<std::path::PathBuf>, shell_allowed: bool) -> RunContext {
    let policy = Arc::new(Policy {
        allowed_tools: vec![],
        allowed_paths,
        shell_allowed,
        approval_timeout_secs: 300,
        risk_overrides: std::collections::HashMap::new(),
    });
    let cancellation = CancellationToken::new();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let approvals = Arc::new(sigil_server::runtime::ApprovalRegistry::new());
    RunContext {
        policy,
        cancellation,
        approvals,
        store: store.clone(),
        session_id: "test-sess".to_string(),
    }
}

#[tokio::test]
async fn test_production_tools() {
    let temp_dir = tempfile::tempdir().unwrap();
    let allowed_paths = vec![temp_dir.path().to_path_buf()];
    let ctx = create_run_context(allowed_paths.clone(), true);

    let test_file = temp_dir.path().join("test.txt");
    let test_file_str = test_file.to_string_lossy().to_string();

    // 1. Write file (WriteFileTool)
    let write_tool = WriteFileTool;
    let res = write_tool
        .call(
            json!({
                "path": test_file_str,
                "content": "hello\nworld\nworld"
            }),
            &ctx,
        )
        .await
        .unwrap();
    assert!(res.contains("wrote"));

    // Fails if exists
    let res_err = write_tool
        .call(
            json!({
                "path": test_file_str,
                "content": "new content"
            }),
            &ctx,
        )
        .await;
    assert!(res_err.is_err());
    assert!(res_err.unwrap_err().to_string().contains("already exists"));

    // 2. Read file (ReadFileTool)
    let read_tool = ReadFileTool;
    let content = read_tool
        .call(json!({ "path": test_file_str }), &ctx)
        .await
        .unwrap();
    assert_eq!(content, "hello\nworld\nworld");

    // 3. Edit file (EditFileTool)
    let edit_tool = EditFileTool;

    // Fails if expect_unique is true and multiple occurrences found
    let res_edit_err = edit_tool
        .call(
            json!({
                "path": test_file_str,
                "old_text": "world",
                "new_text": "universe",
                "expect_unique": true
            }),
            &ctx,
        )
        .await;
    assert!(res_edit_err.is_err());
    assert!(
        res_edit_err
            .unwrap_err()
            .to_string()
            .contains("expected unique")
    );

    // Succeeds if expect_unique is false
    let res_edit_ok = edit_tool
        .call(
            json!({
                "path": test_file_str,
                "old_text": "world",
                "new_text": "universe",
                "expect_unique": false
            }),
            &ctx,
        )
        .await
        .unwrap();
    assert!(res_edit_ok.contains("replaced"));

    // Verify content edited
    let content_after = read_tool
        .call(json!({ "path": test_file_str }), &ctx)
        .await
        .unwrap();
    assert_eq!(content_after, "hello\nuniverse\nuniverse");

    // Fails if old_text not found
    let res_edit_not_found = edit_tool
        .call(
            json!({
                "path": test_file_str,
                "old_text": "notexist",
                "new_text": "xyz"
            }),
            &ctx,
        )
        .await;
    assert!(res_edit_not_found.is_err());
    assert!(
        res_edit_not_found
            .unwrap_err()
            .to_string()
            .contains("not found")
    );

    // 4. Shell tool (ShellTool)
    let shell_tool = ShellTool;

    // Executing sh command
    let res_shell = shell_tool
        .call(
            json!({
                "cmd": "echo 'hello shell'"
            }),
            &ctx,
        )
        .await
        .unwrap();
    assert!(res_shell.contains("hello shell"));

    // Rejects outside allowed paths
    let res_shell_outside = shell_tool
        .call(
            json!({
                "cmd": "ls",
                "cwd": "/etc"
            }),
            &ctx,
        )
        .await;
    assert!(res_shell_outside.is_err());
    assert!(
        res_shell_outside
            .unwrap_err()
            .to_string()
            .contains("path outside allowed paths")
    );

    // Shell disabled by policy
    let ctx_no_shell = create_run_context(allowed_paths.clone(), false);
    let res_shell_disabled = shell_tool
        .call(
            json!({
                "cmd": "echo 'hello'"
            }),
            &ctx_no_shell,
        )
        .await;
    assert!(res_shell_disabled.is_err());
    assert!(
        res_shell_disabled
            .unwrap_err()
            .to_string()
            .contains("shell disabled by policy")
    );

    // Shell timeout kills the child
    let res_shell_timeout = shell_tool
        .call(
            json!({
                "cmd": "sleep 10",
                "timeout_secs": 1
            }),
            &ctx,
        )
        .await;
    assert!(res_shell_timeout.is_err());
    assert!(
        res_shell_timeout
            .unwrap_err()
            .to_string()
            .contains("timeout")
    );
}
