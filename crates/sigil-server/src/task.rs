// Task and Project schema foundation
//
// This module provides domain types and store methods for generic task/project
// management. It is independent of command-bus or token/session.compact features.

use serde::{Deserialize, Serialize};

/// Task scope types for organized task management
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TaskScope {
    Global,
    Agent,
    Session,
    Project,
}

impl TaskScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskScope::Global => "global",
            TaskScope::Agent => "agent",
            TaskScope::Session => "session",
            TaskScope::Project => "project",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "global" => Ok(TaskScope::Global),
            "agent" => Ok(TaskScope::Agent),
            "session" => Ok(TaskScope::Session),
            "project" => Ok(TaskScope::Project),
            _ => Err(format!("unknown scope: {}", s)),
        }
    }
}

/// Task status enum
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::InProgress => "in_progress",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Result<TaskStatus, String> {
        match s {
            "pending" => Ok(TaskStatus::Pending),
            "in_progress" => Ok(TaskStatus::InProgress),
            "completed" => Ok(TaskStatus::Completed),
            "failed" => Ok(TaskStatus::Failed),
            _ => Err(format!("unknown task status: {}", s)),
        }
    }
}

/// Record for a task in the store
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub scope: TaskScope,
    pub scope_id: Option<String>,
    pub name: String,
    pub description: Option<String>,
    pub status: TaskStatus,
    pub metadata: serde_json::Value,
    pub created_at: String,
}

/// Create a new task
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTask {
    pub scope: TaskScope,
    pub scope_id: Option<String>,
    pub name: String,
    pub description: Option<String>,
    pub status: TaskStatus,
    pub metadata: Option<serde_json::Value>,
}

/// Update an existing task
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateTask {
    pub name: Option<String>,
    pub description: Option<String>,
    pub status: Option<TaskStatus>,
    pub metadata: Option<serde_json::Value>,
}

/// Query tasks from store
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskQuery {
    pub scope: Option<TaskScope>,
    pub scope_id: Option<String>,
    pub status: Option<TaskStatus>,
    pub limit: Option<usize>,
}
