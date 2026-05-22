use crate::agent::ToolSpec;
use crate::policy::{Policy, Risk, get_home_dir};
use crate::runtime::ApprovalRegistry;
use crate::store::Store;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

pub struct RunContext {
    pub policy: Arc<Policy>,
    pub cancellation: CancellationToken,
    pub approvals: Arc<ApprovalRegistry>,
    pub store: Arc<Store>,
    pub session_id: String,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String>;
    fn risk(&self, _args: &Value) -> Risk {
        Risk::None
    }
}

pub struct ToolRegistry {
    tools: BTreeMap<String, Arc<dyn Tool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            tools: BTreeMap::new(),
        }
    }

    pub fn with_defaults() -> Self {
        let mut registry = Self::new();
        registry.insert(Arc::new(ReadFileTool));
        registry.insert(Arc::new(WriteFileTool));
        registry.insert(Arc::new(EditFileTool));
        registry.insert(Arc::new(ShellTool));
        registry
    }

    pub fn insert(&mut self, tool: Arc<dyn Tool>) {
        self.tools.insert(tool.spec().name, tool);
    }

    pub fn names(&self) -> Vec<String> {
        self.tools.keys().cloned().collect()
    }

    pub fn is_allowed(&self, allowlist: &[String], name: &str) -> bool {
        if !self.tools.contains_key(name) {
            return false;
        }
        if allowlist.is_empty() {
            return false;
        }
        allowlist.iter().any(|n| n == name)
    }

    pub fn specs(&self, allowlist: &[String]) -> Vec<ToolSpec> {
        self.tools
            .values()
            .filter(|t| {
                let name = t.spec().name;
                allowlist.iter().any(|n| n == &name)
            })
            .map(|t| t.spec())
            .collect()
    }

    pub async fn call(&self, name: &str, args: Value, ctx: &RunContext) -> Result<String> {
        let tool = self
            .tools
            .get(name)
            .ok_or_else(|| anyhow!("unknown tool: {name}"))?;
        tool.call(args, ctx).await
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub fn validate_and_canonicalize_path(
    path_str: &str,
    allowed_paths: &[PathBuf],
) -> Result<PathBuf> {
    let path = PathBuf::from(path_str);
    let absolute_path = if path.exists() {
        path.canonicalize()?
    } else {
        if let Some(parent) = path.parent() {
            if parent.as_os_str().is_empty() {
                std::env::current_dir()?.join(&path)
            } else {
                let parent_canon = parent
                    .canonicalize()
                    .unwrap_or_else(|_| parent.to_path_buf());
                parent_canon.join(path.file_name().unwrap_or_default())
            }
        } else {
            std::env::current_dir()?.join(&path)
        }
    };

    let mut is_allowed = false;
    for allowed in allowed_paths {
        let allowed_canon = allowed.canonicalize().unwrap_or_else(|_| allowed.clone());
        if absolute_path.starts_with(&allowed_canon) {
            is_allowed = true;
            break;
        }
    }

    if !is_allowed {
        return Err(anyhow!("path outside allowed paths: {path_str}"));
    }

    Ok(absolute_path)
}

pub struct ReadFileTool;

#[async_trait]
impl Tool for ReadFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_file".to_string(),
            description: "Read a UTF-8 text file from disk under allowed paths.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path to the file" }
                },
                "required": ["path"]
            }),
        }
    }

    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String> {
        let path_str = arg_string(&args, "path")?;
        let path = validate_and_canonicalize_path(&path_str, &ctx.policy.allowed_paths)?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| anyhow!("read_file {path_str}: {e}"))?;
        Ok(String::from_utf8(bytes)?)
    }

    fn risk(&self, _args: &Value) -> Risk {
        Risk::None
    }
}

pub struct WriteFileTool;

#[async_trait]
impl Tool for WriteFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write_file".to_string(),
            description: "Create a new UTF-8 text file under allowed paths. Fails if file exists."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" }
                },
                "required": ["path", "content"]
            }),
        }
    }

    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String> {
        let path_str = arg_string(&args, "path")?;
        let content = arg_string(&args, "content")?;
        let path = validate_and_canonicalize_path(&path_str, &ctx.policy.allowed_paths)?;
        if path.exists() {
            return Err(anyhow!("file already exists: {path_str}"));
        }
        let uuid = uuid::Uuid::new_v4().to_string();
        let tmp_path = path.with_extension(format!("tmp.{}", uuid));
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
        tokio::fs::write(&tmp_path, content.as_bytes()).await?;
        if let Err(e) = tokio::fs::rename(&tmp_path, &path).await {
            tokio::fs::remove_file(&tmp_path).await.ok();
            return Err(e.into());
        }
        Ok(format!("wrote {} bytes to {}", content.len(), path_str))
    }

    fn risk(&self, _args: &Value) -> Risk {
        Risk::Low
    }
}

pub struct EditFileTool;

#[async_trait]
impl Tool for EditFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "edit_file".to_string(),
            description: "Edit an existing file under allowed paths by exact find-and-replace."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "old_text": { "type": "string" },
                    "new_text": { "type": "string" },
                    "expect_unique": { "type": "boolean", "default": true }
                },
                "required": ["path", "old_text", "new_text"]
            }),
        }
    }

    async fn call(&self, args: Value, ctx: &RunContext) -> Result<String> {
        let path_str = arg_string(&args, "path")?;
        let old_text = arg_string(&args, "old_text")?;
        let new_text = arg_string(&args, "new_text")?;
        let expect_unique = args
            .get("expect_unique")
            .and_then(Value::as_bool)
            .unwrap_or(true);

        let path = validate_and_canonicalize_path(&path_str, &ctx.policy.allowed_paths)?;
        let content_bytes = tokio::fs::read(&path).await?;
        let content = String::from_utf8(content_bytes)?;

        let matches: Vec<_> = content.match_indices(&old_text).collect();
        if matches.is_empty() {
            return Err(anyhow!("old_text not found in file"));
        }
        if expect_unique && matches.len() > 1 {
            return Err(anyhow!(
                "multiple occurrences of old_text found, expected unique"
            ));
        }

        let new_content = content.replace(&old_text, &new_text);
        let uuid = uuid::Uuid::new_v4().to_string();
        let tmp_path = path.with_extension(format!("tmp.{}", uuid));
        tokio::fs::write(&tmp_path, new_content.as_bytes()).await?;
        if let Err(e) = tokio::fs::rename(&tmp_path, &path).await {
            tokio::fs::remove_file(&tmp_path).await.ok();
            return Err(e.into());
        }
        Ok(format!(
            "successfully replaced {} occurrences in {}",
            matches.len(),
            path_str
        ))
    }

    fn risk(&self, _args: &Value) -> Risk {
        Risk::High
    }
}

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

fn arg_string(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow!("missing string argument: {key}"))
}
