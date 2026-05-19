use crate::agent::ToolSpec;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn call(&self, args: Value) -> Result<String>;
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
        registry.insert(Arc::new(ListFilesTool));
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

    pub async fn call(&self, name: &str, args: Value) -> Result<String> {
        let tool = self
            .tools
            .get(name)
            .ok_or_else(|| anyhow!("unknown tool: {name}"))?;
        tool.call(args).await
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ReadFileTool;

#[async_trait]
impl Tool for ReadFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_file".to_string(),
            description: "Read a UTF-8 text file from disk.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path to the file" }
                },
                "required": ["path"]
            }),
        }
    }

    async fn call(&self, args: Value) -> Result<String> {
        let path = arg_string(&args, "path")?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| anyhow!("read_file {path}: {e}"))?;
        Ok(String::from_utf8_lossy(&bytes).to_string())
    }
}

pub struct WriteFileTool;

#[async_trait]
impl Tool for WriteFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write_file".to_string(),
            description: "Write text content to a file, creating parents as needed.".to_string(),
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

    async fn call(&self, args: Value) -> Result<String> {
        let path = arg_string(&args, "path")?;
        let content = arg_string(&args, "content")?;
        if let Some(parent) = Path::new(&path).parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await.ok();
            }
        }
        tokio::fs::write(&path, content.as_bytes())
            .await
            .map_err(|e| anyhow!("write_file {path}: {e}"))?;
        Ok(format!("wrote {} bytes to {}", content.len(), path))
    }
}

pub struct ListFilesTool;

#[async_trait]
impl Tool for ListFilesTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "list_files".to_string(),
            description: "List files and directories in a path (non-recursive).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Directory path" }
                },
                "required": ["path"]
            }),
        }
    }

    async fn call(&self, args: Value) -> Result<String> {
        let path = arg_string(&args, "path")?;
        let mut entries = tokio::fs::read_dir(&path)
            .await
            .map_err(|e| anyhow!("list_files {path}: {e}"))?;
        let mut names: Vec<String> = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let kind = if entry.file_type().await?.is_dir() {
                "dir"
            } else {
                "file"
            };
            let name = entry.file_name().to_string_lossy().to_string();
            names.push(format!("{kind}\t{name}"));
        }
        names.sort();
        Ok(names.join("\n"))
    }
}

fn arg_string(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow!("missing string argument: {key}"))
}

#[allow(dead_code)]
fn resolve_under(root: &Path, candidate: &str) -> Result<PathBuf> {
    let path = root.join(candidate);
    let canonical = path.canonicalize().unwrap_or(path);
    let root_canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    if !canonical.starts_with(&root_canonical) {
        return Err(anyhow!("path escapes workspace root"));
    }
    Ok(canonical)
}
