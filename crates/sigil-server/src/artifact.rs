use crate::memory::MemoryScope;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub id: String,
    pub scope: MemoryScope,
    pub scope_id: Option<String>,
    pub kind: String,
    pub name: String,
    pub mime_type: String,
    pub content: String,
    pub metadata: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateArtifact {
    pub scope: MemoryScope,
    pub scope_id: Option<String>,
    pub kind: String,
    pub name: String,
    pub mime_type: String,
    pub content: String,
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ArtifactQuery {
    pub scope: Option<MemoryScope>,
    pub scope_id: Option<String>,
    pub kind: Option<String>,
    pub limit: Option<usize>,
}
