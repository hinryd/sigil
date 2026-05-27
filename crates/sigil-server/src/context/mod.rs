pub mod assembler;
pub mod snapshot;

use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const DEFAULT_MAX_CHARS: usize = 8_000;
const READ_FILE_MAX_CHARS: usize = 20_000;
const SHELL_MAX_CHARS: usize = 12_000;
const LIST_FILES_MAX_CHARS: usize = 10_000;
const WRITE_STYLE_MAX_CHARS: usize = 4_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ToolOutputPolicy {
    pub max_chars_default: usize,
    pub max_chars_by_tool: BTreeMap<String, usize>,
}

impl Default for ToolOutputPolicy {
    fn default() -> Self {
        let mut max_chars_by_tool = BTreeMap::new();
        max_chars_by_tool.insert("read_file".to_string(), READ_FILE_MAX_CHARS);
        max_chars_by_tool.insert("shell".to_string(), SHELL_MAX_CHARS);
        max_chars_by_tool.insert("list_files".to_string(), LIST_FILES_MAX_CHARS);
        max_chars_by_tool.insert("edit_file".to_string(), WRITE_STYLE_MAX_CHARS);
        max_chars_by_tool.insert("write_file".to_string(), WRITE_STYLE_MAX_CHARS);
        Self {
            max_chars_default: DEFAULT_MAX_CHARS,
            max_chars_by_tool,
        }
    }
}

impl ToolOutputPolicy {
    pub fn from_value(value: &Value) -> Result<Self> {
        if value.is_null() {
            return Ok(Self::default());
        }

        let object = value
            .as_object()
            .ok_or_else(|| anyhow!("tool output policy config must be an object"))?;
        let mut policy = Self::default();

        if let Some(default_value) = object.get("max_model_chars_default") {
            policy.max_chars_default =
                parse_positive_usize(default_value, "max_model_chars_default")?;
        }

        if let Some(per_tool_limits) = object.get("per_tool_limits") {
            let limits = per_tool_limits
                .as_object()
                .ok_or_else(|| anyhow!("per_tool_limits must be an object"))?;
            for (tool_name, limit_value) in limits {
                let limit =
                    parse_positive_usize(limit_value, &format!("per_tool_limits.{tool_name}"))?;
                policy.max_chars_by_tool.insert(tool_name.clone(), limit);
            }
        }

        Ok(policy)
    }

    pub fn limit_for(&self, tool_name: &str) -> usize {
        self.max_chars_by_tool
            .get(tool_name)
            .copied()
            .unwrap_or(self.max_chars_default)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutputStrategy {
    Unchanged,
    HeadTail,
    ShellHeadTail,
    FileHeadTail,
    ListFilesSummary,
}

impl ToolOutputStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::HeadTail => "head_tail",
            Self::ShellHeadTail => "shell_head_tail",
            Self::FileHeadTail => "file_head_tail",
            Self::ListFilesSummary => "list_files_summary",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OmittedRange {
    pub start_char: usize,
    pub end_char: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShapedToolOutput {
    pub tool_name: String,
    pub model_output: String,
    pub original_chars: usize,
    pub included_chars: usize,
    pub pruned: bool,
    pub strategy: ToolOutputStrategy,
    #[serde(default)]
    pub omitted_ranges: Vec<OmittedRange>,
}

pub fn shape_tool_output(
    tool_name: &str,
    output: &str,
    policy: &ToolOutputPolicy,
) -> ShapedToolOutput {
    let limit = policy.limit_for(tool_name);
    let original_chars = output.chars().count();
    let strategy = strategy_for(tool_name, original_chars, limit);

    if original_chars <= limit {
        return ShapedToolOutput {
            tool_name: tool_name.to_string(),
            model_output: output.to_string(),
            original_chars,
            included_chars: original_chars,
            pruned: false,
            strategy,
            omitted_ranges: Vec::new(),
        };
    }

    let mut marker = omission_marker(&strategy, original_chars, limit, original_chars);
    let mut marker_chars = marker.chars().count();

    if limit <= marker_chars {
        let shortened = take_head_chars(&marker, limit);
        let included_chars = shortened.chars().count();
        return ShapedToolOutput {
            tool_name: tool_name.to_string(),
            model_output: shortened,
            original_chars,
            included_chars,
            pruned: true,
            strategy,
            omitted_ranges: vec![OmittedRange {
                start_char: 0,
                end_char: original_chars,
            }],
        };
    }

    let (head_chars, tail_chars, omitted_start, omitted_end, omitted_original_chars) = loop {
        let remaining = limit - marker_chars;
        let head_chars = remaining / 2;
        let tail_chars = remaining - head_chars;
        let omitted_start = head_chars;
        let omitted_end = original_chars.saturating_sub(tail_chars);
        let omitted_original_chars = omitted_end.saturating_sub(omitted_start);
        let next_marker = omission_marker(&strategy, original_chars, limit, omitted_original_chars);
        let next_marker_chars = next_marker.chars().count();

        if next_marker_chars == marker_chars {
            marker = next_marker;
            break (
                head_chars,
                tail_chars,
                omitted_start,
                omitted_end,
                omitted_original_chars,
            );
        }

        marker = next_marker;
        marker_chars = next_marker_chars;
        if limit <= marker_chars {
            let shortened = take_head_chars(&marker, limit);
            let included_chars = shortened.chars().count();
            return ShapedToolOutput {
                tool_name: tool_name.to_string(),
                model_output: shortened,
                original_chars,
                included_chars,
                pruned: true,
                strategy,
                omitted_ranges: vec![OmittedRange {
                    start_char: 0,
                    end_char: original_chars,
                }],
            };
        }
    };

    let head = take_head_chars(output, head_chars);
    let tail = take_tail_chars(output, tail_chars);
    let model_output = format!("{head}{marker}{tail}");
    let included_chars = model_output.chars().count();
    let omitted_ranges = if omitted_original_chars == 0 {
        Vec::new()
    } else {
        vec![OmittedRange {
            start_char: omitted_start,
            end_char: omitted_end,
        }]
    };

    ShapedToolOutput {
        tool_name: tool_name.to_string(),
        model_output,
        original_chars,
        included_chars,
        pruned: true,
        strategy,
        omitted_ranges,
    }
}

fn strategy_for(tool_name: &str, original_chars: usize, limit: usize) -> ToolOutputStrategy {
    if original_chars <= limit {
        return ToolOutputStrategy::Unchanged;
    }

    match tool_name {
        "shell" => ToolOutputStrategy::ShellHeadTail,
        "read_file" => ToolOutputStrategy::FileHeadTail,
        "list_files" => ToolOutputStrategy::ListFilesSummary,
        _ => ToolOutputStrategy::HeadTail,
    }
}

fn omission_marker(
    strategy: &ToolOutputStrategy,
    original_chars: usize,
    limit: usize,
    omitted_original_chars: usize,
) -> String {
    match strategy {
        ToolOutputStrategy::ShellHeadTail => format!(
            "\n\n… [command output truncated: original {original_chars} chars, included about {limit} chars, omitted {omitted_original_chars} original chars] …\n\n"
        ),
        ToolOutputStrategy::FileHeadTail => format!(
            "\n\n… [file content truncated: original {original_chars} chars, included about {limit} chars, omitted {omitted_original_chars} original chars] …\n\n"
        ),
        ToolOutputStrategy::ListFilesSummary => format!(
            "\n\n… [file listing truncated: original {original_chars} chars, included about {limit} chars, omitted {omitted_original_chars} original chars] …\n\n"
        ),
        ToolOutputStrategy::HeadTail | ToolOutputStrategy::Unchanged => format!(
            "\n\n… [tool output truncated: original {original_chars} chars, included about {limit} chars, omitted {omitted_original_chars} original chars] …\n\n"
        ),
    }
}

fn parse_positive_usize(value: &Value, field_name: &str) -> Result<usize> {
    let raw = value
        .as_u64()
        .ok_or_else(|| anyhow!("{field_name} must be a positive integer"))?;
    if raw == 0 {
        return Err(anyhow!("{field_name} must be greater than zero"));
    }
    usize::try_from(raw).map_err(|_| anyhow!("{field_name} is too large"))
}

fn take_head_chars(input: &str, count: usize) -> String {
    input.chars().take(count).collect()
}

fn take_tail_chars(input: &str, count: usize) -> String {
    let total = input.chars().count();
    input.chars().skip(total.saturating_sub(count)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repeated(ch: char, count: usize) -> String {
        std::iter::repeat_n(ch, count).collect()
    }

    #[test]
    fn null_config_equals_default_behavior() {
        let policy = ToolOutputPolicy::from_value(&Value::Null).unwrap();

        assert_eq!(policy, ToolOutputPolicy::default());
    }

    #[test]
    fn empty_config_equals_default_behavior() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({})).unwrap();

        assert_eq!(policy, ToolOutputPolicy::default());
    }

    #[test]
    fn unknown_keys_are_ignored() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "unknown": true,
            "max_model_chars_default": 4321,
            "per_tool_limits": {
                "shell": 2222
            },
            "unused_nested": {
                "ignored": "value"
            }
        }))
        .unwrap();

        assert_eq!(policy.limit_for("unknown_tool"), 4321);
        assert_eq!(policy.limit_for("shell"), 2222);
        assert_eq!(policy.limit_for("read_file"), 20_000);
    }

    #[test]
    fn default_max_override_affects_unknown_tool() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "max_model_chars_default": 1234
        }))
        .unwrap();

        assert_eq!(policy.limit_for("unknown_tool"), 1234);
        assert_eq!(policy.limit_for("shell"), 12_000);
    }

    #[test]
    fn per_tool_override_affects_known_tool() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "per_tool_limits": {
                "shell": 2222
            }
        }))
        .unwrap();

        assert_eq!(policy.limit_for("shell"), 2222);
    }

    #[test]
    fn per_tool_override_merges_with_existing_defaults() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "per_tool_limits": {
                "shell": 3333
            }
        }))
        .unwrap();

        assert_eq!(policy.limit_for("shell"), 3333);
        assert_eq!(policy.limit_for("read_file"), 20_000);
    }

    #[test]
    fn invalid_zero_or_non_number_limit_errors() {
        let zero_default = ToolOutputPolicy::from_value(&serde_json::json!({
            "max_model_chars_default": 0
        }))
        .unwrap_err();
        assert!(
            zero_default
                .to_string()
                .contains("max_model_chars_default must be greater than zero")
        );

        let string_limit = ToolOutputPolicy::from_value(&serde_json::json!({
            "per_tool_limits": {
                "shell": "large"
            }
        }))
        .unwrap_err();
        assert!(
            string_limit
                .to_string()
                .contains("per_tool_limits.shell must be a positive integer")
        );
    }

    #[test]
    fn shaping_with_custom_policy_uses_custom_limits() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "per_tool_limits": {
                "shell": 100
            }
        }))
        .unwrap();
        let output = repeated('x', 150);
        let shaped = shape_tool_output("shell", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::ShellHeadTail);
        assert!(shaped.included_chars <= 100);
    }

    #[test]
    fn legacy_shaped_tool_output_deserializes_without_omitted_ranges() {
        let shaped: ShapedToolOutput = serde_json::from_value(serde_json::json!({
            "tool_name": "shell",
            "model_output": "ok",
            "original_chars": 2,
            "included_chars": 2,
            "pruned": false,
            "strategy": "unchanged"
        }))
        .unwrap();

        assert_eq!(shaped.tool_name, "shell");
        assert!(shaped.omitted_ranges.is_empty());
    }

    #[test]
    fn unchanged_small_output() {
        let policy = ToolOutputPolicy::default();
        let shaped = shape_tool_output("shell", "ok", &policy);

        assert_eq!(shaped.tool_name, "shell");
        assert_eq!(shaped.model_output, "ok");
        assert_eq!(shaped.original_chars, 2);
        assert_eq!(shaped.included_chars, 2);
        assert!(!shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::Unchanged);
        assert!(shaped.omitted_ranges.is_empty());
    }

    #[test]
    fn generic_large_output_prunes_with_head_tail_and_marker() {
        let policy = ToolOutputPolicy::default();
        let output = format!("{}{}", repeated('A', 5_000), repeated('Z', 5_000));
        let shaped = shape_tool_output("unknown_tool", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::HeadTail);
        assert!(shaped.model_output.starts_with(&repeated('A', 100)));
        assert!(shaped.model_output.contains("tool output truncated"));
        assert!(shaped.model_output.contains("original 10000 chars"));
        assert!(shaped.model_output.contains("omitted 2109 original chars"));
        assert!(shaped.model_output.ends_with(&repeated('Z', 100)));
        assert!(shaped.included_chars <= policy.max_chars_default);
        assert_eq!(shaped.original_chars, 10_000);
        assert_eq!(
            shaped.omitted_ranges,
            vec![OmittedRange {
                start_char: 3945,
                end_char: 6054,
            }]
        );
    }

    #[test]
    fn shell_large_output_uses_shell_strategy_and_limit() {
        let policy = ToolOutputPolicy::default();
        let output = repeated('x', 13_000);
        let shaped = shape_tool_output("shell", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::ShellHeadTail);
        assert!(shaped.model_output.contains("command output truncated"));
        assert!(shaped.included_chars <= policy.limit_for("shell"));
        assert_eq!(policy.limit_for("shell"), 12_000);
    }

    #[test]
    fn marker_only_tiny_limit_records_full_omitted_range() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "max_model_chars_default": 5
        }))
        .unwrap();
        let output = repeated('x', 100);
        let shaped = shape_tool_output("unknown_tool", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.included_chars, 5);
        assert!(shaped.included_chars <= policy.limit_for("unknown_tool"));
        assert_eq!(
            shaped.omitted_ranges,
            vec![OmittedRange {
                start_char: 0,
                end_char: 100,
            }]
        );
    }

    #[test]
    fn read_file_limit_is_larger_than_default() {
        let policy = ToolOutputPolicy::default();
        let output = repeated('r', 15_000);
        let shaped = shape_tool_output("read_file", &output, &policy);

        assert_eq!(policy.max_chars_default, 8_000);
        assert_eq!(policy.limit_for("read_file"), 20_000);
        assert!(!shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::Unchanged);
        assert_eq!(shaped.included_chars, 15_000);
    }

    #[test]
    fn unicode_output_does_not_panic_and_respects_char_counts() {
        let policy = ToolOutputPolicy::default();
        let output = repeated('你', 9_500);
        let shaped = shape_tool_output("edit_file", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.strategy, ToolOutputStrategy::HeadTail);
        assert!(shaped.included_chars <= shaped.original_chars);
        assert!(shaped.included_chars <= policy.limit_for("edit_file"));
        assert_eq!(shaped.original_chars, 9_500);
        assert!(shaped.model_output.contains("tool output truncated"));
    }

    #[test]
    fn unicode_omitted_ranges_use_character_offsets_not_bytes() {
        let policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "max_model_chars_default": 20
        }))
        .unwrap();
        let output = format!("{}{}", repeated('你', 100), repeated('好', 100));
        let shaped = shape_tool_output("unknown_tool", &output, &policy);

        assert!(shaped.pruned);
        assert_eq!(shaped.original_chars, 200);
        assert!(shaped.included_chars <= 20);
        assert_eq!(
            shaped.omitted_ranges,
            vec![OmittedRange {
                start_char: 0,
                end_char: 200,
            }]
        );

        let roomier_policy = ToolOutputPolicy::from_value(&serde_json::json!({
            "max_model_chars_default": 120
        }))
        .unwrap();
        let roomier = shape_tool_output("unknown_tool", &output, &roomier_policy);
        assert!(roomier.pruned);
        assert_eq!(roomier.omitted_ranges.len(), 1);
        let omitted = &roomier.omitted_ranges[0];
        assert_eq!(omitted.start_char, 7);
        assert_eq!(omitted.end_char, 192);
        assert_eq!(omitted.end_char - omitted.start_char, 185);
    }
}
