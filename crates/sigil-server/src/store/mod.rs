mod agents;
mod db;
mod events;
mod maintenance;
mod migrations;
mod providers;
mod rows;
mod schema;
mod sessions;
mod settings;
mod token_helpers;
mod tokens;

use crate::agent::AgentRecord;
use crate::domain::sessions::SessionRecord;
use crate::events::AgentEvent;
use crate::provider::ProviderRecord;
use anyhow::Result;
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use sigil_core::{AuthToken, AuthTokenSummary, AuthenticatedToken, StoredEvent};
use std::path::Path;
use std::sync::Mutex;
use uuid::Uuid;

use migrations::*;
use rows::*;
use schema::SCHEMA;
pub use token_helpers::preview_token;
use token_helpers::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPolicy {
    pub session_id: String,
    pub mode: String,
    pub payload: Value,
    pub updated_at: String,
}

pub struct Store {
    db: Mutex<Connection>,
}

fn new_id(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(12)
            .collect::<String>()
    )
}
