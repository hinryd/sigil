use crate::agent::ToolSpec;
use crate::harness::policy::Risk;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};

use super::arg_string;
use super::paths::validate_and_canonicalize_path;
use super::registry::{RunContext, Tool};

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
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await?;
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
