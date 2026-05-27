use crate::agent::ToolSpec;
use crate::harness::policy::{Risk, get_home_dir};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};

use super::arg_string;
use super::paths::validate_and_canonicalize_path;
use super::registry::{RunContext, Tool};

pub struct ShellTool;

#[async_trait]
impl Tool for ShellTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "shell".to_string(),
            description: "Run a sh command under allowed paths.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "cmd": { "type": "string" },
                    "cwd": { "type": "string" },
                    "timeout_secs": { "type": "integer", "default": 60 }
                },
                "required": ["cmd"]
            }),
        }
    }

    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String> {
        if !ctx.policy.shell_allowed {
            return Err(anyhow!("shell disabled by policy"));
        }
        let cmd = arg_string(&args, "cmd")?;
        let cwd_str = args.get("cwd").and_then(Value::as_str);

        let cwd = match cwd_str {
            Some(c) => validate_and_canonicalize_path(c, &ctx.policy.allowed_paths)?,
            None => {
                if ctx.policy.allowed_paths.is_empty() {
                    get_home_dir()
                } else {
                    ctx.policy.allowed_paths[0].clone()
                }
            }
        };

        let timeout_secs = args
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(60);

        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(&cmd)
            .current_dir(&cwd)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()?;

        let mut stdout_pipe = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("failed to take stdout"))?;
        let mut stderr_pipe = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("failed to take stderr"))?;

        let stdout_handle = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = tokio::io::copy(&mut stdout_pipe, &mut buf).await;
            buf
        });
        let stderr_handle = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = tokio::io::copy(&mut stderr_pipe, &mut buf).await;
            buf
        });

        let cancellation = ctx.cancellation.clone();

        let result: std::io::Result<std::process::ExitStatus> = tokio::select! {
            res = child.wait() => res,
            _ = cancellation.cancelled() => {
                let _ = child.kill().await;
                Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "cancelled"))
            }
            _ = tokio::time::sleep(tokio::time::Duration::from_secs(timeout_secs)) => {
                let _ = child.kill().await;
                Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"))
            }
        };

        let status = result.map_err(|e| {
            if e.kind() == std::io::ErrorKind::Interrupted {
                anyhow!("cancelled")
            } else if e.kind() == std::io::ErrorKind::TimedOut {
                anyhow!("timeout")
            } else {
                anyhow::Error::from(e)
            }
        })?;
        let code = status.code().unwrap_or(-1);

        let stdout_buf = stdout_handle.await.unwrap_or_default();
        let stderr_buf = stderr_handle.await.unwrap_or_default();

        let stdout_str = String::from_utf8_lossy(&stdout_buf).to_string();
        let stderr_str = String::from_utf8_lossy(&stderr_buf).to_string();

        Ok(format!(
            "exit {code}\nstdout:\n{stdout_str}\nstderr:\n{stderr_str}"
        ))
    }

    fn risk(&self, _args: &Value) -> Risk {
        Risk::High
    }
}
