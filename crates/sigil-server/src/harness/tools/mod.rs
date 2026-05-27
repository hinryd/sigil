mod filesystem;
mod paths;
mod registry;
mod shell;

pub use filesystem::{EditFileTool, ReadFileTool, WriteFileTool};
pub use paths::validate_and_canonicalize_path;
pub use registry::{RunContext, Tool, ToolRegistry};
pub use shell::ShellTool;

use anyhow::{Result, anyhow};
use serde_json::Value;

fn arg_string(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow!("missing string argument: {key}"))
}
