use crate::adapter::AdapterRecord;
use crate::agent::AgentRecord;
use crate::event::AgentEvent;
use crate::provider::ProviderRecord;
use crate::session::SessionRecord;
use anyhow::Result;
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPolicy {
    pub session_id: String,
    pub mode: String,
    pub payload: Value,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub id: i64,
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_run_id: Option<String>,
    pub kind: String,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthToken {
    pub token: String,
    pub label: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthTokenSummary {
    pub label: Option<String>,
    pub created_at: String,
    pub preview: String,
}

pub struct Store {
    db: Mutex<Connection>,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        if let Some(parent) = path_ref.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let db = Connection::open(path_ref)?;
        db.execute_batch(SCHEMA)?;
        let store = Self { db: Mutex::new(db) };
        store.migrate()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        let store = Self { db: Mutex::new(db) };
        store.migrate()?;
        Ok(store)
    }

    /// Run pending schema migrations.
    #[allow(clippy::redundant_closure_call)]
    pub fn migrate(&self) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let version: i64 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap_or(0);
        if version < 1 {
            // Version 1: initial schema (handled by SCHEMA const)
            db.pragma_update(None, "user_version", 1)?;
        }
        // Future migrations:
        // if version < 2 { ... db.pragma_update(None, "user_version", &2)?; }
        Ok(())
    }

    pub fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let db = self.db.lock().expect("store lock poisoned");
        Ok(db
            .query_row(
                "select value from settings where key = ?1",
                params![key],
                |row| row.get::<_, String>(0),
            )
            .optional()?)
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "insert into settings (key, value) values (?1, ?2) on conflict(key) do update set value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn backup(&self, path: impl AsRef<Path>) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let path_ref = path.as_ref();
        if let Some(parent) = path_ref.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        db.execute_batch(&format!(
            "VACUUM INTO '{}'",
            path_ref.display().to_string().replace('\'', "\\''")
        ))?;
        Ok(())
    }

    pub fn vacuum(&self) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        db.execute_batch("VACUUM")?;
        Ok(())
    }

    pub fn cleanup_deltas(&self, retention_hours: i64) -> Result<usize> {
        let db = self.db.lock().expect("store lock poisoned");
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(retention_hours);
        let cutoff_str = cutoff.to_rfc3339();
        let count = db.execute(
            "delete from events where kind = 'assistant_delta' and created_at < ?1",
            params![cutoff_str],
        )?;
        Ok(count)
    }

    pub fn append_event(&self, event: AgentEvent) -> Result<StoredEvent> {
        let db = self.db.lock().expect("store lock poisoned");
        let kind = event.kind().to_string();
        let payload_value = event.payload();
        let payload = serde_json::to_string(&payload_value)?;
        let created_at = Utc::now().to_rfc3339();
        db.execute(
            "insert into events (run_id, session_id, agent_id, parent_run_id, kind, payload, created_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                event.run_id,
                event.session_id,
                event.agent_id,
                event.parent_run_id,
                kind,
                payload,
                created_at
            ],
        )?;
        Ok(StoredEvent {
            id: db.last_insert_rowid(),
            run_id: event.run_id,
            session_id: event.session_id,
            agent_id: event.agent_id,
            parent_run_id: event.parent_run_id,
            kind,
            payload: payload_value,
            created_at,
        })
    }

    pub fn update_event_payload(&self, event_id: i64, payload: &Value) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let payload_str = serde_json::to_string(payload)?;
        db.execute(
            "update events set payload = ?1 where id = ?2",
            params![payload_str, event_id],
        )?;
        Ok(())
    }

    pub fn events_after(&self, after: i64, limit: usize) -> Result<Vec<StoredEvent>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, run_id, session_id, agent_id, parent_run_id, kind, payload, created_at from events where id > ?1 order by id limit ?2",
        )?;
        let rows = stmt.query_map(params![after, limit as i64], read_event)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn events_for_session(&self, session_id: &str) -> Result<Vec<StoredEvent>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, run_id, session_id, agent_id, parent_run_id, kind, payload, created_at from events where session_id = ?1 order by id",
        )?;
        let rows = stmt.query_map(params![session_id], read_event)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn upsert_agent(&self, record: &AgentRecord) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        let allowlist = serde_json::to_string(&record.tool_allowlist)?;
        let policy = serde_json::to_string(&record.policy)?;
        db.execute(
            "insert into agents (id, name, system_prompt, provider_id, model, tool_allowlist, policy, created_at, updated_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8) on conflict(id) do update set name=excluded.name, system_prompt=excluded.system_prompt, provider_id=excluded.provider_id, model=excluded.model, tool_allowlist=excluded.tool_allowlist, policy=excluded.policy, updated_at=excluded.updated_at",
            params![
                record.id,
                record.name,
                record.system_prompt,
                record.provider_id,
                record.model,
                allowlist,
                policy,
                now
            ],
        )?;
        Ok(())
    }

    pub fn list_agents(&self) -> Result<Vec<AgentRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, name, system_prompt, provider_id, model, tool_allowlist, policy from agents order by name",
        )?;
        let rows = stmt.query_map([], read_agent)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn get_agent(&self, id: &str) -> Result<Option<AgentRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, name, system_prompt, provider_id, model, tool_allowlist, policy from agents where id = ?1",
            params![id],
            read_agent,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn delete_agent(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from agents where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn upsert_provider(&self, record: &ProviderRecord) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        db.execute(
            "insert into providers (id, kind, base_url, model, secret_ref, api_key, created_at, updated_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7) on conflict(id) do update set kind=excluded.kind, base_url=excluded.base_url, model=excluded.model, secret_ref=excluded.secret_ref, api_key=coalesce(excluded.api_key, providers.api_key), updated_at=excluded.updated_at",
            params![
                record.id,
                record.kind,
                record.base_url,
                record.model,
                record.secret_ref,
                record.api_key,
                now
            ],
        )?;
        Ok(())
    }

    pub fn clear_provider_api_key(&self, id: &str) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "update providers set api_key = NULL, updated_at = ?2 where id = ?1",
            params![id, Utc::now().to_rfc3339()],
        )?;
        Ok(())
    }

    pub fn list_providers(&self) -> Result<Vec<ProviderRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, kind, base_url, model, secret_ref, api_key from providers order by id",
        )?;
        let rows = stmt.query_map([], read_provider)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn get_provider(&self, id: &str) -> Result<Option<ProviderRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, kind, base_url, model, secret_ref, api_key from providers where id = ?1",
            params![id],
            read_provider,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn delete_provider(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from providers where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn upsert_session(&self, record: &SessionRecord) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        let metadata = serde_json::to_string(&record.metadata)?;
        db.execute(
            "insert into sessions (id, agent_id, title, metadata, created_at, updated_at) values (?1, ?2, ?3, ?4, ?5, ?5) on conflict(id) do update set agent_id=excluded.agent_id, title=excluded.title, metadata=excluded.metadata, updated_at=excluded.updated_at",
            params![record.id, record.agent_id, record.title, metadata, now],
        )?;
        Ok(())
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, agent_id, title, metadata, created_at, updated_at from sessions order by updated_at desc",
        )?;
        let rows = stmt.query_map([], read_session)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn get_session(&self, id: &str) -> Result<Option<SessionRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, agent_id, title, metadata, created_at, updated_at from sessions where id = ?1",
            params![id],
            read_session,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn delete_session(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from sessions where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn touch_session(&self, id: &str) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        db.execute(
            "update sessions set updated_at = ?1 where id = ?2",
            params![now, id],
        )?;
        Ok(())
    }

    pub fn get_session_policy(&self, session_id: &str) -> Result<Option<SessionPolicy>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select session_id, mode, payload, updated_at from session_policies where session_id = ?1",
            params![session_id],
            |row| {
                let payload_str: String = row.get(2)?;
                Ok(SessionPolicy {
                    session_id: row.get(0)?,
                    mode: row.get(1)?,
                    payload: serde_json::from_str(&payload_str).unwrap_or(Value::Null),
                    updated_at: row.get(3)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn upsert_session_policy(&self, record: &SessionPolicy) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let payload_str = serde_json::to_string(&record.payload)?;
        let now = Utc::now().to_rfc3339();
        db.execute(
            "insert into session_policies (session_id, mode, payload, updated_at) values (?1, ?2, ?3, ?4) on conflict(session_id) do update set mode=excluded.mode, payload=excluded.payload, updated_at=excluded.updated_at",
            params![record.session_id, record.mode, payload_str, now],
        )?;
        Ok(())
    }

    pub fn clear_session_policy(&self, session_id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute(
            "delete from session_policies where session_id = ?1",
            params![session_id],
        )?;
        Ok(n > 0)
    }

    pub fn upsert_adapter(&self, record: &AdapterRecord) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        let config = serde_json::to_string(&record.config)?;
        db.execute(
            "insert into adapters (id, kind, enabled, config, created_at, updated_at) values (?1, ?2, ?3, ?4, ?5, ?5) on conflict(id) do update set kind=excluded.kind, enabled=excluded.enabled, config=excluded.config, updated_at=excluded.updated_at",
            params![record.id, record.kind, record.enabled as i64, config, now],
        )?;
        Ok(())
    }

    pub fn list_adapters(&self) -> Result<Vec<AdapterRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, kind, enabled, config, created_at, updated_at from adapters order by id",
        )?;
        let rows = stmt.query_map([], read_adapter)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn list_enabled_adapters(&self) -> Result<Vec<AdapterRecord>> {
        Ok(self
            .list_adapters()?
            .into_iter()
            .filter(|a| a.enabled)
            .collect())
    }

    pub fn get_adapter(&self, id: &str) -> Result<Option<AdapterRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, kind, enabled, config, created_at, updated_at from adapters where id = ?1",
            params![id],
            read_adapter,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn set_adapter_enabled(&self, id: &str, enabled: bool) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let now = Utc::now().to_rfc3339();
        let n = db.execute(
            "update adapters set enabled = ?2, updated_at = ?3 where id = ?1",
            params![id, enabled as i64, now],
        )?;
        Ok(n > 0)
    }

    pub fn delete_adapter(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from adapters where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn mint_auth_token(&self, label: Option<String>) -> Result<AuthToken> {
        let token = format!("sk_{}", Uuid::new_v4().simple());
        let created_at = Utc::now().to_rfc3339();
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "insert into auth_tokens (token, label, created_at) values (?1, ?2, ?3)",
            params![token, label, created_at],
        )?;
        Ok(AuthToken {
            token,
            label,
            created_at,
        })
    }

    pub fn token_exists(&self, token: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let count: i64 = db.query_row(
            "select count(*) from auth_tokens where token = ?1",
            params![token],
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }

    pub fn count_auth_tokens(&self) -> Result<i64> {
        let db = self.db.lock().expect("store lock poisoned");
        let count: i64 = db.query_row("select count(*) from auth_tokens", [], |row| row.get(0))?;
        Ok(count)
    }

    pub fn list_auth_tokens(&self) -> Result<Vec<AuthTokenSummary>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt =
            db.prepare("select token, label, created_at from auth_tokens order by created_at")?;
        let rows = stmt.query_map([], |row| {
            let token: String = row.get(0)?;
            let label: Option<String> = row.get(1)?;
            let created_at: String = row.get(2)?;
            Ok(AuthTokenSummary {
                label,
                created_at,
                preview: preview_token(&token),
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn revoke_auth_token_by_preview(&self, preview: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare("select token from auth_tokens")?;
        let tokens: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for token in tokens {
            if preview_token(&token) == preview || token == preview {
                let n = db.execute("delete from auth_tokens where token = ?1", params![token])?;
                return Ok(n > 0);
            }
        }
        Ok(false)
    }
}

const SCHEMA: &str = r#"
create table if not exists events (
    id integer primary key autoincrement,
    run_id text not null,
    session_id text not null,
    agent_id text not null default '',
    parent_run_id text,
    kind text not null,
    payload text not null,
    created_at text not null
);
create index if not exists events_session_idx on events(session_id, id);

create table if not exists agents (
    id text primary key,
    name text not null,
    system_prompt text not null,
    provider_id text not null,
    model text not null,
    tool_allowlist text not null default '[]',
    policy text not null default '{}',
    created_at text not null,
    updated_at text not null
);

create table if not exists sessions (
    id text primary key,
    agent_id text not null,
    title text,
    metadata text not null default '{}',
    created_at text not null,
    updated_at text not null
);

create table if not exists providers (
    id text primary key,
    kind text not null,
    base_url text,
    model text,
    secret_ref text,
    api_key text,
    created_at text not null,
    updated_at text not null
);

create table if not exists auth_tokens (
    token text primary key,
    label text,
    created_at text not null
);

create table if not exists adapters (
    id text primary key,
    kind text not null,
    enabled integer not null default 0,
    config text not null default '{}',
    created_at text not null,
    updated_at text not null
);

create table if not exists settings (
    key text primary key,
    value text not null
);

create table if not exists session_policies (
    session_id text primary key references sessions(id) on delete cascade,
    mode text not null default 'prompt',
    payload text not null default '{}',
    updated_at text not null
);
"#;

fn read_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredEvent> {
    let payload: String = row.get(6)?;
    Ok(StoredEvent {
        id: row.get(0)?,
        run_id: row.get(1)?,
        session_id: row.get(2)?,
        agent_id: row.get(3)?,
        parent_run_id: row.get(4)?,
        kind: row.get(5)?,
        payload: serde_json::from_str(&payload).unwrap_or(Value::Null),
        created_at: row.get(7)?,
    })
}

fn read_agent(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    let allowlist: String = row.get(5)?;
    let policy: String = row.get(6)?;
    Ok(AgentRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        system_prompt: row.get(2)?,
        provider_id: row.get(3)?,
        model: row.get(4)?,
        tool_allowlist: serde_json::from_str(&allowlist).unwrap_or_default(),
        policy: serde_json::from_str(&policy).unwrap_or_default(),
    })
}

fn read_provider(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProviderRecord> {
    Ok(ProviderRecord {
        id: row.get(0)?,
        kind: row.get(1)?,
        base_url: row.get(2)?,
        model: row.get(3)?,
        secret_ref: row.get(4)?,
        api_key: row.get(5)?,
    })
}

fn read_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRecord> {
    let metadata: String = row.get(3)?;
    Ok(SessionRecord {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        title: row.get(2)?,
        metadata: serde_json::from_str(&metadata).unwrap_or(Value::Null),
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
    })
}

fn read_adapter(row: &rusqlite::Row<'_>) -> rusqlite::Result<AdapterRecord> {
    let config: String = row.get(3)?;
    let enabled: i64 = row.get(2)?;
    Ok(AdapterRecord {
        id: row.get(0)?,
        kind: row.get(1)?,
        enabled: enabled != 0,
        config: serde_json::from_str(&config).unwrap_or(Value::Null),
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
    })
}

pub fn preview_token(token: &str) -> String {
    if token.len() <= 8 {
        return format!("{token}...");
    }
    let prefix: String = token.chars().take(6).collect();
    let suffix: String = token
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{prefix}...{suffix}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Event;
    use serde_json::json;

    #[test]
    fn test_store_crud() -> Result<()> {
        let store = Store::open_in_memory()?;

        // 1. Agent Record CRUD
        let agent = AgentRecord {
            id: "agent-1".to_string(),
            name: "Test Agent".to_string(),
            system_prompt: "You are a test agent".to_string(),
            provider_id: "openai".to_string(),
            model: "gpt-4o-mini".to_string(),
            tool_allowlist: vec!["read_file".to_string()],
            policy: json!({}),
        };
        store.upsert_agent(&agent)?;
        let agents = store.list_agents()?;
        assert_eq!(agents.len(), 1);
        assert_eq!(agents[0].id, "agent-1");

        let fetched_agent = store.get_agent("agent-1")?;
        assert!(fetched_agent.is_some());
        assert_eq!(fetched_agent.unwrap().name, "Test Agent");

        // 2. Session Record CRUD
        let session = SessionRecord {
            id: "session-1".to_string(),
            agent_id: "agent-1".to_string(),
            title: Some("Test Session".to_string()),
            metadata: json!({}),
            created_at: "".to_string(),
            updated_at: "".to_string(),
        };
        store.upsert_session(&session)?;
        let sessions = store.list_sessions()?;
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "session-1");

        let fetched_session = store.get_session("session-1")?;
        assert!(fetched_session.is_some());
        assert_eq!(
            fetched_session.unwrap().title,
            Some("Test Session".to_string())
        );

        // 2b. Session Policy Record CRUD
        let session_policy = SessionPolicy {
            session_id: "session-1".to_string(),
            mode: "prompt".to_string(),
            payload: json!({}),
            updated_at: "".to_string(),
        };
        store.upsert_session_policy(&session_policy)?;
        let fetched_policy = store.get_session_policy("session-1")?.unwrap();
        assert_eq!(fetched_policy.mode, "prompt");

        assert!(store.clear_session_policy("session-1")?);
        assert!(store.get_session_policy("session-1")?.is_none());

        // 3. Provider Record CRUD
        let provider = ProviderRecord {
            id: "openai".to_string(),
            kind: "openai".to_string(),
            base_url: Some("https://api.openai.com".to_string()),
            model: Some("gpt-4o-mini".to_string()),
            secret_ref: Some("OPENAI_API_KEY".to_string()),
            api_key: Some("sk-test-key".to_string()),
        };
        store.upsert_provider(&provider)?;
        let providers = store.list_providers()?;
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id, "openai");

        let fetched_provider = store.get_provider("openai")?;
        assert_eq!(
            fetched_provider.unwrap().api_key,
            Some("sk-test-key".to_string())
        );

        store.clear_provider_api_key("openai")?;
        let cleared_provider = store.get_provider("openai")?.unwrap();
        assert_eq!(cleared_provider.api_key, None);

        // 4. Adapter Record CRUD
        let adapter = AdapterRecord {
            id: "telegram".to_string(),
            kind: "telegram".to_string(),
            enabled: false,
            config: json!({"bot_token": "secret"}),
            created_at: "".to_string(),
            updated_at: "".to_string(),
        };
        store.upsert_adapter(&adapter)?;
        let adapters = store.list_adapters()?;
        assert_eq!(adapters.len(), 1);
        assert_eq!(adapters[0].id, "telegram");
        assert!(!adapters[0].enabled);

        store.set_adapter_enabled("telegram", true)?;
        let enabled_adapters = store.list_enabled_adapters()?;
        assert_eq!(enabled_adapters.len(), 1);
        assert!(enabled_adapters[0].enabled);

        // 5. Agent Event CRUD
        let event = AgentEvent {
            run_id: "run-1".to_string(),
            session_id: "session-1".to_string(),
            agent_id: "agent-1".to_string(),
            parent_run_id: None,
            event: Event::RunStarted,
        };
        let stored_event = store.append_event(event)?;
        assert_eq!(stored_event.id, 1);
        assert_eq!(stored_event.kind, "run_started");

        let events_after = store.events_after(0, 10)?;
        assert_eq!(events_after.len(), 1);
        assert_eq!(events_after[0].id, 1);

        let session_events = store.events_for_session("session-1")?;
        assert_eq!(session_events.len(), 1);

        // 6. Auth Token CRUD
        let token_record = store.mint_auth_token(Some("my-token".to_string()))?;
        assert!(store.token_exists(&token_record.token)?);
        assert_eq!(store.count_auth_tokens()?, 1);

        let summaries = store.list_auth_tokens()?;
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].label, Some("my-token".to_string()));

        let revoked = store.revoke_auth_token_by_preview(&summaries[0].preview)?;
        assert!(revoked);
        assert_eq!(store.count_auth_tokens()?, 0);

        // Deletions
        assert!(store.delete_agent("agent-1")?);
        assert_eq!(store.list_agents()?.len(), 0);

        assert!(store.delete_session("session-1")?);
        assert_eq!(store.list_sessions()?.len(), 0);

        assert!(store.delete_provider("openai")?);
        assert_eq!(store.list_providers()?.len(), 0);

        assert!(store.delete_adapter("telegram")?);
        assert_eq!(store.list_adapters()?.len(), 0);

        Ok(())
    }
}
