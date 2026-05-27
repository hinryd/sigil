use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A skill record stored in the database.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SkillRecord {
    pub id: String,
    pub name: String,
    pub description: String,
    pub kind: String,
    pub instructions: String,
    pub required_tools: Vec<String>,
    pub examples: Vec<String>,
    pub scope: String,
    pub scope_id: Option<String>,
    pub enabled: bool,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

/// Input for creating a new skill.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSkill {
    pub id: Option<String>,
    pub name: String,
    pub description: String,
    pub kind: String,
    pub instructions: String,
    pub required_tools: Vec<String>,
    pub examples: Vec<String>,
    pub scope: String,
    pub scope_id: Option<String>,
}

/// Input for updating an existing skill.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateSkill {
    pub name: Option<String>,
    pub description: Option<String>,
    pub kind: Option<String>,
    pub instructions: Option<String>,
    pub required_tools: Option<Vec<String>>,
    pub examples: Option<Vec<String>>,
    pub scope: Option<String>,
    pub scope_id: Option<Option<String>>,
    pub enabled: Option<bool>,
}

/// Query parameters for listing skills.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SkillQuery {
    pub scope: Option<String>,
    pub scope_id: Option<String>,
}
