// Project schema foundation
//
// This module provides domain types for project management. It is independent of
// command-bus or token/session.compact features.

use serde::{Deserialize, Serialize};

/// Record for a project in the store
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub metadata: serde_json::Value,
    pub created_at: String,
}

/// Create a new project
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateProject {
    pub name: String,
    pub description: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

/// Update an existing project
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateProject {
    pub name: Option<String>,
    pub description: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

/// Query projects from store
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectQuery {
    pub limit: Option<usize>,
}
