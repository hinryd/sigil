use crate::adapter::AdapterRecord;
use crate::agent::AgentRecord;
use crate::artifact::{ArtifactQuery, ArtifactRecord, CreateArtifact};
use crate::context_snapshot::{ContextSnapshotRecord, ContextSnapshotScope, CreateContextSnapshot};
use crate::event::AgentEvent;
use crate::memory::{CreateMemory, MemoryQuery, MemoryRecord, MemoryScope, UpdateMemory};
use crate::project::{CreateProject, ProjectQuery, ProjectRecord, UpdateProject};
use crate::provider::ProviderRecord;
use crate::session::SessionRecord;
use crate::skill::SkillRecord;
use crate::task::{CreateTask, TaskQuery, TaskRecord, TaskScope, TaskStatus, UpdateTask};
use anyhow::Result;
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use sigil_core::{AuthToken, AuthTokenSummary, AuthenticatedToken, StoredEvent};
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

    pub fn migrate(&self) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut version: i64 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap_or(0);
        if version < 1 {
            db.pragma_update(None, "user_version", 1)?;
            version = 1;
        }
        if version < 2 {
            migrate_auth_tokens_v2(&db)?;
            db.pragma_update(None, "user_version", 2)?;
            version = 2;
        }
        if version < 3 {
            migrate_memories_v3(&db)?;
            db.pragma_update(None, "user_version", 3)?;
            version = 3;
        }
        if version < 4 {
            migrate_memory_fts_v4(&db)?;
            db.pragma_update(None, "user_version", 4)?;
            version = 4;
        }
        if version < 5 {
            migrate_artifacts_v5(&db)?;
            db.pragma_update(None, "user_version", 5)?;
            version = 5;
        }
        if version < 6 {
            migrate_context_snapshots_v6(&db)?;
            db.pragma_update(None, "user_version", 6)?;
            version = 6;
        }
        if version < 7 {
            migrate_tasks_and_projects_v7(&db)?;
            db.pragma_update(None, "user_version", 7)?;
        }
        if version < 8 {
            migrate_skills_v8(&db)?;
            db.pragma_update(None, "user_version", 8)?;
        }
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

    pub fn events_for_run(
        &self,
        run_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, run_id, session_id, agent_id, parent_run_id, kind, payload, created_at from events where run_id = ?1 and id > ?2 order by id limit ?3",
        )?;
        let rows = stmt.query_map(params![run_id, after, limit as i64], read_event)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn run_has_events(&self, run_id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let count: i64 = db.query_row(
            "select count(*) from events where run_id = ?1",
            params![run_id],
            |row| row.get(0),
        )?;
        Ok(count > 0)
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

    // --- Skills ---

    pub fn upsert_skill(&self, record: &SkillRecord) -> Result<()> {
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "insert into skills (id, name, description, kind, instructions, required_tools, examples, scope, scope_id, enabled, version, created_at, updated_at) \
             values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) \
             on conflict(id) do update set \
                name=excluded.name, description=excluded.description, kind=excluded.kind, \
                instructions=excluded.instructions, required_tools=excluded.required_tools, \
                examples=excluded.examples, scope=excluded.scope, scope_id=excluded.scope_id, \
                enabled=excluded.enabled, version=excluded.version, updated_at=excluded.updated_at",
            params![
                record.id,
                record.name,
                record.description,
                record.kind,
                record.instructions,
                serde_json::to_string(&record.required_tools)?,
                serde_json::to_string(&record.examples)?,
                record.scope,
                record.scope_id,
                record.enabled as i64,
                record.version,
                record.created_at,
                record.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_skill(&self, id: &str) -> Result<Option<SkillRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, name, description, kind, instructions, required_tools, examples, \
             scope, scope_id, enabled, version, created_at, updated_at \
             from skills where id = ?1",
            params![id],
            read_skill,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_skills(&self, scope: &str, scope_id: Option<&str>) -> Result<Vec<SkillRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = if let Some(sid) = scope_id {
            let mut s = db.prepare(
                "select id, name, description, kind, instructions, required_tools, examples, \
                 scope, scope_id, enabled, version, created_at, updated_at \
                 from skills where scope = ?1 and scope_id = ?2 order by name",
            )?;
            let rows = s.query_map(params![scope, sid], read_skill)?;
            return rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Into::into);
        } else {
            let mut s = db.prepare(
                "select id, name, description, kind, instructions, required_tools, examples, \
                 scope, scope_id, enabled, version, created_at, updated_at \
                 from skills where scope = ?1 order by name",
            )?;
            let rows = s.query_map(params![scope], read_skill)?;
            return rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Into::into);
        };
    }

    pub fn delete_skill(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from skills where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn list_enabled_skills(&self) -> Result<Vec<SkillRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, name, description, kind, instructions, required_tools, examples, \
             scope, scope_id, enabled, version, created_at, updated_at \
             from skills where enabled != 0 order by name",
        )?;
        let rows = stmt.query_map([], read_skill)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn list_all_skills(&self) -> Result<Vec<SkillRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, name, description, kind, instructions, required_tools, examples, \
             scope, scope_id, enabled, version, created_at, updated_at \
             from skills order by name",
        )?;
        let rows = stmt.query_map([], read_skill)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    // --- Auth Tokens ---

    pub fn mint_auth_token(&self, label: Option<String>) -> Result<AuthToken> {
        let token = format!("sk_{}", Uuid::new_v4().simple());
        let created_at = Utc::now().to_rfc3339();
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "insert into auth_tokens (token, label, created_at) values (?1, ?2, ?3)",
            params![token, label, created_at],
        )?;
        Ok(AuthToken {
            id: token.clone(),
            token: token.clone(),
            label,
            preview: preview_token(&token),
            scopes: vec![],
            created_at,
        })
    }

    pub fn mint_auth_token_with_scopes(
        &self,
        label: Option<String>,
        scopes: Vec<String>,
    ) -> Result<AuthToken> {
        let token = format!("sk_{}", Uuid::new_v4().simple());
        let created_at = Utc::now().to_rfc3339();
        let id = new_id("tok");
        let token_hash = hash_token(&token);
        let scopes_json = serde_json::to_string(&validate_token_scopes(&scopes)?)?;
        let preview = preview_token(&token);
        let db = self.db.lock().expect("store lock poisoned");
        db.execute(
            "insert into auth_tokens (id, token_hash, preview, label, scopes, created_at) values (?1, ?2, ?3, ?4, ?5, ?6)",
            params![id, token_hash, preview, label, scopes_json, created_at],
        )?;
        Ok(AuthToken {
            id: id.clone(),
            token: token.clone(),
            label,
            preview,
            scopes,
            created_at,
        })
    }

    pub fn authenticate_token(&self, presented: &str) -> Result<Option<AuthenticatedToken>> {
        let db = self.db.lock().expect("store lock poisoned");
        // Fast path: check old raw token table
        if db
            .query_row(
                "select count(*) from auth_tokens where token = ?1",
                params![presented],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            > 0
        {
            let now = Utc::now().to_rfc3339();
            let row = db.query_row(
                "select token, label, created_at from auth_tokens where token = ?1",
                params![presented],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )?;
            return Ok(Some(AuthenticatedToken {
                id: row.0.clone(),
                label: row.1,
                preview: preview_token(&row.0),
                scopes: vec![],
                created_at: row.2,
                last_used_at: Some(now),
                expires_at: None,
                revoked_at: None,
            }));
        }
        // Hashed token path
        let hash = hash_token(presented);
        let row = db.query_row(
            "select id, label, preview, scopes, created_at, last_used_at, expires_at, revoked_at from auth_tokens where token_hash = ?1",
            params![hash],
            |row| {
                let scopes_str: String = row.get::<_, String>(3)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    parse_scopes(&scopes_str),
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            },
        ).optional()?;
        if let Some((
            id,
            label,
            preview,
            scopes,
            created_at,
            last_used_at,
            expires_at,
            revoked_at,
        )) = row
        {
            if revoked_at.is_some() {
                return Ok(None);
            }
            if let Some(exp) = &expires_at {
                if exp.as_str() < Utc::now().to_rfc3339().as_str() {
                    return Ok(None);
                }
            }
            let now = Utc::now().to_rfc3339();
            db.execute(
                "update auth_tokens set last_used_at = ?1 where id = ?2",
                params![now, id],
            )?;
            Ok(Some(AuthenticatedToken {
                id,
                label,
                preview,
                scopes,
                created_at,
                last_used_at: Some(now),
                expires_at,
                revoked_at,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn rotate_auth_token(
        &self,
        preview: &str,
        label: Option<String>,
        scopes: Option<Vec<String>>,
    ) -> Result<Option<AuthToken>> {
        let db = self.db.lock().expect("store lock poisoned");
        let existing = db.query_row(
            "select id, label, scopes, preview from auth_tokens where preview = ?1 and revoked_at is null",
            params![preview],
            |row| {
                let scopes_str: String = row.get::<_, String>(2)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    parse_scopes(&scopes_str),
                    row.get::<_, String>(3)?,
                ))
            },
        ).optional()?;
        let Some((old_id, old_label, old_scopes, _old_preview)) = existing else {
            return Ok(None);
        };
        let now = Utc::now().to_rfc3339();
        db.execute(
            "update auth_tokens set revoked_at = ?1 where id = ?2",
            params![now, old_id],
        )?;
        let new_label = label.or(old_label);
        let new_scopes = scopes.unwrap_or(old_scopes);
        let new_token = format!("sk_{}", Uuid::new_v4().simple());
        let new_id = new_id("tok");
        let new_hash = hash_token(&new_token);
        let new_preview = preview_token(&new_token);
        let scopes_json = serde_json::to_string(&new_scopes)?;
        db.execute(
            "insert into auth_tokens (id, token_hash, preview, label, scopes, created_at) values (?1, ?2, ?3, ?4, ?5, ?6)",
            params![new_id, new_hash, new_preview, new_label, scopes_json, now],
        )?;
        Ok(Some(AuthToken {
            id: new_id.clone(),
            token: new_token.clone(),
            label: new_label,
            preview: preview_token(&new_token),
            scopes: new_scopes.clone(),
            created_at: now,
        }))
    }

    pub fn token_exists(&self, token: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        // Check raw tokens
        let raw: i64 = db.query_row(
            "select count(*) from auth_tokens where token = ?1",
            params![token],
            |row| row.get(0),
        )?;
        if raw > 0 {
            return Ok(true);
        }
        // Check hashed tokens
        let hash = hash_token(token);
        let hashed: i64 = db.query_row(
            "select count(*) from auth_tokens where token_hash = ?1 and revoked_at is null",
            params![hash],
            |row| row.get(0),
        )?;
        Ok(hashed > 0)
    }

    pub fn count_auth_tokens(&self) -> Result<i64> {
        let db = self.db.lock().expect("store lock poisoned");
        let count: i64 = db.query_row("select count(*) from auth_tokens", [], |row| row.get(0))?;
        Ok(count)
    }

    pub fn list_auth_tokens(&self) -> Result<Vec<AuthTokenSummary>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut summaries = Vec::new();
        // Raw tokens first
        if let Ok(mut stmt) = db.prepare("select token, label, created_at from auth_tokens where token is not null order by created_at") {
            let rows = stmt.query_map([], |row| {
                let token: String = row.get(0)?;
                let label: Option<String> = row.get(1)?;
                let created_at: String = row.get(2)?;
                Ok((token, label, created_at))
            })?;
            for r in rows {
                let (token, label, created_at) = r?;
                summaries.push(AuthTokenSummary {
                    id: token.clone(),
                    label,
                    preview: preview_token(&token),
                    scopes: vec![],
                    created_at,
                    last_used_at: None,
                    expires_at: None,
                    revoked_at: None,
                });
            }
        }
        // Hashed tokens
        if let Ok(mut stmt) = db.prepare("select id, label, preview, scopes, created_at, last_used_at, expires_at, revoked_at from auth_tokens where token_hash is not null and revoked_at is null order by created_at") {
            let rows = stmt.query_map([], |row| {
                let scopes_str: String = row.get::<_, String>(3)?;
                Ok(AuthTokenSummary {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    preview: row.get(2)?,
                    scopes: parse_scopes(&scopes_str),
                    created_at: row.get(4)?,
                    last_used_at: row.get(5)?,
                    expires_at: row.get(6)?,
                    revoked_at: row.get(7)?,
                })
            })?;
            for r in rows {
                summaries.push(r?);
            }
        }
        Ok(summaries)
    }

    pub fn revoke_auth_token_by_preview(&self, preview: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        // Hashed tokens
        let n = db.execute(
            "update auth_tokens set revoked_at = ?1 where preview = ?2 and revoked_at is null",
            params![Utc::now().to_rfc3339(), preview],
        )?;
        if n > 0 {
            return Ok(true);
        }
        // Raw tokens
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

    // --- Memory CRUD ---

    pub fn create_memory(&self, input: &CreateMemory) -> Result<MemoryRecord> {
        let db = self.db.lock().expect("store lock poisoned");
        let id = new_id("mem");
        let now = Utc::now().to_rfc3339();
        let metadata = serde_json::to_string(&input.metadata)?;
        db.execute(
            "insert into memories (id, scope, scope_id, kind, content, metadata, importance, created_at, updated_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
            params![&id, input.scope.as_str(), &input.scope_id, &input.kind, &input.content, metadata, input.importance as f64, &now],
        )?;
        upsert_memory_fts(&db, &id, &input.content)?;
        Ok(MemoryRecord {
            id,
            scope: input.scope.clone(),
            scope_id: input.scope_id.clone(),
            kind: input.kind.clone(),
            content: input.content.clone(),
            metadata: input.metadata.clone(),
            importance: input.importance,
            created_at: now.clone(),
            updated_at: now,
        })
    }

    pub fn get_memory(&self, id: &str) -> Result<Option<MemoryRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, scope, scope_id, kind, content, metadata, importance, created_at, updated_at from memories where id = ?1",
            params![id],
            read_memory,
        ).optional().map_err(Into::into)
    }

    pub fn update_memory(&self, id: &str, input: &UpdateMemory) -> Result<Option<MemoryRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let Some(mut record) = db.query_row(
            "select id, scope, scope_id, kind, content, metadata, importance, created_at, updated_at from memories where id = ?1",
            params![id], read_memory,
        ).optional()? else { return Ok(None) };
        if let Some(kind) = &input.kind {
            record.kind = kind.clone();
        }
        if let Some(content) = &input.content {
            record.content = content.clone();
        }
        if let Some(metadata) = &input.metadata {
            record.metadata = metadata.clone();
        }
        if let Some(importance) = input.importance {
            record.importance = importance;
        }
        record.updated_at = Utc::now().to_rfc3339();
        db.execute(
            "update memories set kind=?2, content=?3, metadata=?4, importance=?5, updated_at=?6 where id=?1",
            params![id, &record.kind, &record.content, serde_json::to_string(&record.metadata)?, record.importance as f64, &record.updated_at],
        )?;
        upsert_memory_fts(&db, id, &record.content)?;
        Ok(Some(record))
    }

    pub fn delete_memory(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        delete_memory_fts(&db, id)?;
        let n = db.execute("delete from memories where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn list_memories(&self, query: &MemoryQuery) -> Result<Vec<MemoryRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let limit = query.limit.unwrap_or(100);
        let normalized_q = query.q.as_deref().map(normalize_fts_query);
        let has_text_query = normalized_q.as_deref().is_some_and(|n| !n.is_empty());
        let using_fts = has_text_query && memory_fts_ready(&db)?;

        if using_fts {
            let fts_term = normalized_q.unwrap();
            let mut sql = String::from(
                "select memories.id, memories.scope, memories.scope_id, memories.kind, memories.content, memories.metadata, memories.importance, memories.created_at, memories.updated_at from memories join memories_fts on memories.rowid = memories_fts.rowid where memories_fts.content match ?",
            );
            let mut param_values: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
            param_values.push(Box::new(fts_term));
            if let Some(scope) = &query.scope {
                sql.push_str(" and memories.scope = ?");
                param_values.push(Box::new(scope.as_str().to_string()));
            }
            if let Some(scope_id) = &query.scope_id {
                sql.push_str(" and memories.scope_id = ?");
                param_values.push(Box::new(scope_id.clone()));
            }
            sql.push_str(&format!(
                " order by memories.created_at desc limit {}",
                limit
            ));
            let params_refs: Vec<&dyn rusqlite::types::ToSql> =
                param_values.iter().map(|p| p.as_ref()).collect();
            let mut stmt = db.prepare(&sql)?;
            let rows = stmt.query_map(params_refs.as_slice(), read_memory)?;
            return rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Into::into);
        }

        let mut sql = String::from(
            "select id, scope, scope_id, kind, content, metadata, importance, created_at, updated_at from memories where 1=1",
        );
        let mut param_values: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
        if let Some(scope) = &query.scope {
            sql.push_str(" and scope = ?");
            param_values.push(Box::new(scope.as_str().to_string()));
        }
        if let Some(scope_id) = &query.scope_id {
            sql.push_str(" and scope_id = ?");
            param_values.push(Box::new(scope_id.clone()));
        }
        if let Some(kind) = &query.kind {
            sql.push_str(" and kind = ?");
            param_values.push(Box::new(kind.clone()));
        }
        sql.push_str(&format!(" order by created_at desc limit {}", limit));
        let params_refs: Vec<&dyn rusqlite::types::ToSql> =
            param_values.iter().map(|p| p.as_ref()).collect();
        let mut stmt = db.prepare(&sql)?;
        let rows = stmt.query_map(params_refs.as_slice(), read_memory)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    // --- Artifact CRUD ---

    pub fn create_artifact(&self, input: &CreateArtifact) -> Result<ArtifactRecord> {
        let db = self.db.lock().expect("store lock poisoned");
        let id = new_id("art");
        let now = Utc::now().to_rfc3339();
        let metadata = serde_json::to_string(&input.metadata)?;
        db.execute(
            "insert into artifacts (id, scope, scope_id, kind, name, mime_type, content, metadata, created_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![&id, input.scope.as_str(), &input.scope_id, &input.kind, &input.name, &input.mime_type, &input.content, metadata, &now],
        )?;
        Ok(ArtifactRecord {
            id,
            scope: input.scope.clone(),
            scope_id: input.scope_id.clone(),
            kind: input.kind.clone(),
            name: input.name.clone(),
            mime_type: input.mime_type.clone(),
            content: input.content.clone(),
            metadata: input.metadata.clone(),
            created_at: now,
        })
    }

    pub fn get_artifact(&self, id: &str) -> Result<Option<ArtifactRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, scope, scope_id, kind, name, mime_type, content, metadata, created_at from artifacts where id = ?1",
            params![id], read_artifact,
        ).optional().map_err(Into::into)
    }

    pub fn list_artifacts(&self, query: &ArtifactQuery) -> Result<Vec<ArtifactRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let limit = query.limit.unwrap_or(100);
        let mut sql = String::from(
            "select id, scope, scope_id, kind, name, mime_type, content, metadata, created_at from artifacts where 1=1",
        );
        let mut param_values: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
        if let Some(scope) = &query.scope {
            sql.push_str(" and scope = ?");
            param_values.push(Box::new(scope.as_str().to_string()));
        }
        if let Some(scope_id) = &query.scope_id {
            sql.push_str(" and scope_id = ?");
            param_values.push(Box::new(scope_id.clone()));
        }
        sql.push_str(&format!(" order by created_at desc limit {}", limit));
        let params_refs: Vec<&dyn rusqlite::types::ToSql> =
            param_values.iter().map(|p| p.as_ref()).collect();
        let mut stmt = db.prepare(&sql)?;
        let rows = stmt.query_map(params_refs.as_slice(), read_artifact)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn delete_artifact(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from artifacts where id = ?1", params![id])?;
        Ok(n > 0)
    }

    // --- Context Snapshot CRUD ---

    pub fn create_context_snapshot(
        &self,
        input: &CreateContextSnapshot,
    ) -> Result<ContextSnapshotRecord> {
        let db = self.db.lock().expect("store lock poisoned");
        let id = new_id("ctxsnap");
        let now = Utc::now().to_rfc3339();
        let pinned = serde_json::to_string(&input.pinned_facts)?;
        let tasks = serde_json::to_string(&input.open_tasks)?;
        let decisions = serde_json::to_string(&input.decisions)?;
        let art_refs = serde_json::to_string(&input.artifact_refs)?;
        db.execute(
            "insert into context_snapshots (id, scope_type, scope_id, through_event_id, summary, pinned_facts, open_tasks, decisions, artifact_refs, token_estimate, created_by, created_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![&id, input.scope_type.as_str(), &input.scope_id, input.through_event_id, &input.summary, pinned, tasks, decisions, art_refs, input.token_estimate, &input.created_by, &now],
        )?;
        Ok(ContextSnapshotRecord {
            id,
            scope_type: input.scope_type.clone(),
            scope_id: input.scope_id.clone(),
            through_event_id: input.through_event_id,
            summary: input.summary.clone(),
            pinned_facts: input.pinned_facts.clone(),
            open_tasks: input.open_tasks.clone(),
            decisions: input.decisions.clone(),
            artifact_refs: input.artifact_refs.clone(),
            token_estimate: input.token_estimate,
            created_by: input.created_by.clone(),
            created_at: now,
        })
    }

    pub fn get_context_snapshot(&self, id: &str) -> Result<Option<ContextSnapshotRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, scope_type, scope_id, through_event_id, summary, pinned_facts, open_tasks, decisions, artifact_refs, token_estimate, created_by, created_at from context_snapshots where id = ?1",
            params![id], read_context_snapshot,
        ).optional().map_err(Into::into)
    }

    pub fn latest_context_snapshot(
        &self,
        scope_type: ContextSnapshotScope,
        scope_id: &str,
        through_event_id: Option<i64>,
    ) -> Result<Option<ContextSnapshotRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut sql = String::from(
            "select id, scope_type, scope_id, through_event_id, summary, pinned_facts, open_tasks, decisions, artifact_refs, token_estimate, created_by, created_at from context_snapshots where scope_type = ?1 and scope_id = ?2",
        );
        if let Some(max_id) = through_event_id {
            sql.push_str(&format!(" and through_event_id <= {}", max_id));
        }
        sql.push_str(" order by through_event_id desc limit 1");
        db.query_row(
            &sql,
            params![scope_type.as_str(), scope_id],
            read_context_snapshot,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_context_snapshots(
        &self,
        scope_type: ContextSnapshotScope,
        scope_id: &str,
        limit: usize,
    ) -> Result<Vec<ContextSnapshotRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let mut stmt = db.prepare(
            "select id, scope_type, scope_id, through_event_id, summary, pinned_facts, open_tasks, decisions, artifact_refs, token_estimate, created_by, created_at from context_snapshots where scope_type = ?1 and scope_id = ?2 order by through_event_id desc limit ?3",
        )?;
        let rows = stmt.query_map(
            params![scope_type.as_str(), scope_id, limit as i64],
            read_context_snapshot,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    // --- Task CRUD ---

    pub fn create_task(&self, input: &CreateTask) -> Result<TaskRecord> {
        let db = self.db.lock().expect("store lock poisoned");
        let id = new_id("task");
        let now = Utc::now().to_rfc3339();
        let metadata = serde_json::to_string(
            &input
                .metadata
                .clone()
                .unwrap_or(Value::Object(Default::default())),
        )?;
        db.execute(
            "insert into tasks (id, scope, scope_id, name, description, status, metadata, created_at) values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![&id, input.scope.as_str(), &input.scope_id, &input.name, &input.description, input.status.as_str(), metadata, &now],
        )?;
        Ok(TaskRecord {
            id,
            scope: input.scope,
            scope_id: input.scope_id.clone(),
            name: input.name.clone(),
            description: input.description.clone(),
            status: input.status,
            metadata: input
                .metadata
                .clone()
                .unwrap_or(Value::Object(Default::default())),
            created_at: now,
        })
    }

    pub fn get_task(&self, id: &str) -> Result<Option<TaskRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, scope, scope_id, name, description, status, metadata, created_at from tasks where id = ?1",
            params![id], read_task,
        ).optional().map_err(Into::into)
    }

    pub fn list_tasks(&self, query: &TaskQuery) -> Result<Vec<TaskRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let limit = query.limit.unwrap_or(100);
        let mut sql = String::from(
            "select id, scope, scope_id, name, description, status, metadata, created_at from tasks where 1=1",
        );
        let mut param_values: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
        if let Some(scope) = &query.scope {
            sql.push_str(" and scope = ?");
            param_values.push(Box::new(scope.as_str().to_string()));
        }
        if let Some(scope_id) = &query.scope_id {
            sql.push_str(" and scope_id = ?");
            param_values.push(Box::new(scope_id.clone()));
        }
        if let Some(status) = &query.status {
            sql.push_str(" and status = ?");
            param_values.push(Box::new(status.as_str().to_string()));
        }
        sql.push_str(&format!(" order by created_at desc limit {}", limit));
        let params_refs: Vec<&dyn rusqlite::types::ToSql> =
            param_values.iter().map(|p| p.as_ref()).collect();
        let mut stmt = db.prepare(&sql)?;
        let rows = stmt.query_map(params_refs.as_slice(), read_task)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn update_task(&self, id: &str, input: &UpdateTask) -> Result<Option<TaskRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let Some(mut record) = db.query_row(
            "select id, scope, scope_id, name, description, status, metadata, created_at from tasks where id = ?1",
            params![id], read_task,
        ).optional()? else { return Ok(None) };
        if let Some(name) = &input.name {
            record.name = name.clone();
        }
        if let Some(description) = &input.description {
            record.description = Some(description.clone());
        }
        if let Some(status) = &input.status {
            record.status = *status;
        }
        if let Some(metadata) = &input.metadata {
            record.metadata = metadata.clone();
        }
        let metadata_json = serde_json::to_string(&record.metadata)?;
        db.execute(
            "update tasks set name=?2, description=?3, status=?4, metadata=?5 where id=?1",
            params![
                id,
                &record.name,
                &record.description,
                record.status.as_str(),
                metadata_json
            ],
        )?;
        Ok(Some(record))
    }

    pub fn delete_task(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from tasks where id = ?1", params![id])?;
        Ok(n > 0)
    }

    // --- Project CRUD ---

    pub fn create_project(&self, input: &CreateProject) -> Result<ProjectRecord> {
        let db = self.db.lock().expect("store lock poisoned");
        let id = new_id("proj");
        let now = Utc::now().to_rfc3339();
        let metadata = serde_json::to_string(
            &input
                .metadata
                .clone()
                .unwrap_or(Value::Object(Default::default())),
        )?;
        db.execute(
            "insert into projects (id, name, description, metadata, created_at) values (?1, ?2, ?3, ?4, ?5)",
            params![&id, &input.name, &input.description, metadata, &now],
        )?;
        Ok(ProjectRecord {
            id,
            name: input.name.clone(),
            description: input.description.clone(),
            metadata: input
                .metadata
                .clone()
                .unwrap_or(Value::Object(Default::default())),
            created_at: now,
        })
    }

    pub fn get_project(&self, id: &str) -> Result<Option<ProjectRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        db.query_row(
            "select id, name, description, metadata, created_at from projects where id = ?1",
            params![id],
            read_project,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_projects(&self, query: &ProjectQuery) -> Result<Vec<ProjectRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let limit = query.limit.unwrap_or(100);
        let sql = format!(
            "select id, name, description, metadata, created_at from projects order by created_at desc limit {}",
            limit
        );
        let mut stmt = db.prepare(&sql)?;
        let rows = stmt.query_map([], read_project)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn update_project(&self, id: &str, input: &UpdateProject) -> Result<Option<ProjectRecord>> {
        let db = self.db.lock().expect("store lock poisoned");
        let Some(mut record) = db
            .query_row(
                "select id, name, description, metadata, created_at from projects where id = ?1",
                params![id],
                read_project,
            )
            .optional()?
        else {
            return Ok(None);
        };
        if let Some(name) = &input.name {
            record.name = name.clone();
        }
        if let Some(description) = &input.description {
            record.description = Some(description.clone());
        }
        if let Some(metadata) = &input.metadata {
            record.metadata = metadata.clone();
        }
        let metadata_json = serde_json::to_string(&record.metadata)?;
        db.execute(
            "update projects set name=?2, description=?3, metadata=?4 where id=?1",
            params![id, &record.name, &record.description, metadata_json],
        )?;
        Ok(Some(record))
    }

    pub fn delete_project(&self, id: &str) -> Result<bool> {
        let db = self.db.lock().expect("store lock poisoned");
        let n = db.execute("delete from projects where id = ?1", params![id])?;
        Ok(n > 0)
    }

    pub fn db_size_bytes(&self) -> Result<u64> {
        let db = self.db.lock().expect("store lock poisoned");
        let size: i64 = db.query_row(
            "select page_count * page_size from pragma_page_count(), pragma_page_size()",
            [],
            |row| row.get(0),
        )?;
        Ok(size as u64)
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
create index if not exists events_run_idx on events(run_id, id);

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
    id text,
    token text,
    token_hash text,
    preview text,
    label text,
    scopes text not null default '[]',
    created_at text not null,
    last_used_at text,
    expires_at text,
    revoked_at text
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

create virtual table if not exists memories_fts using fts5(content, content_rowid='rowid');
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
        default_skills: vec![],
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

fn read_memory(row: &rusqlite::Row<'_>) -> rusqlite::Result<MemoryRecord> {
    let scope: String = row.get(1)?;
    let metadata_str: String = row.get(5)?;
    let importance_f: f64 = row.get(6)?;
    Ok(MemoryRecord {
        id: row.get(0)?,
        scope: MemoryScope::parse(&scope).unwrap_or(MemoryScope::Global),
        scope_id: row.get(2)?,
        kind: row.get(3)?,
        content: row.get(4)?,
        metadata: serde_json::from_str(&metadata_str).unwrap_or(Value::Null),
        importance: importance_f as i64,
        created_at: row.get(7)?,
        updated_at: row.get(8)?,
    })
}

fn read_artifact(row: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRecord> {
    let scope: String = row.get(1)?;
    let metadata_str: String = row.get(7)?;
    Ok(ArtifactRecord {
        id: row.get(0)?,
        scope: MemoryScope::parse(&scope).unwrap_or(MemoryScope::Global),
        scope_id: row.get(2)?,
        kind: row.get(3)?,
        name: row.get(4)?,
        mime_type: row.get(5)?,
        content: row.get(6)?,
        metadata: serde_json::from_str(&metadata_str).unwrap_or(Value::Null),
        created_at: row.get(8)?,
    })
}

fn read_context_snapshot(row: &rusqlite::Row<'_>) -> rusqlite::Result<ContextSnapshotRecord> {
    let scope_type: String = row.get(1)?;
    let pinned: String = row.get(5)?;
    let tasks: String = row.get(6)?;
    let decisions: String = row.get(7)?;
    let art_refs: String = row.get(8)?;
    Ok(ContextSnapshotRecord {
        id: row.get(0)?,
        scope_type: ContextSnapshotScope::parse(&scope_type)
            .unwrap_or(ContextSnapshotScope::Session),
        scope_id: row.get(2)?,
        through_event_id: row.get(3)?,
        summary: row.get(4)?,
        pinned_facts: serde_json::from_str(&pinned).unwrap_or_default(),
        open_tasks: serde_json::from_str(&tasks).unwrap_or_default(),
        decisions: serde_json::from_str(&decisions).unwrap_or_default(),
        artifact_refs: serde_json::from_str(&art_refs).unwrap_or_default(),
        token_estimate: row.get(9)?,
        created_by: row.get(10)?,
        created_at: row.get(11)?,
    })
}

fn read_task(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    let scope: String = row.get(1)?;
    let status: String = row.get(5)?;
    let metadata_str: String = row.get(6)?;
    Ok(TaskRecord {
        id: row.get(0)?,
        scope: TaskScope::parse(&scope).unwrap_or(TaskScope::Global),
        scope_id: row.get(2)?,
        name: row.get(3)?,
        description: row.get(4)?,
        status: TaskStatus::parse(&status).unwrap_or(TaskStatus::Pending),
        metadata: serde_json::from_str(&metadata_str).unwrap_or(Value::Null),
        created_at: row.get(7)?,
    })
}

fn read_project(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProjectRecord> {
    let metadata_str: String = row.get(3)?;
    Ok(ProjectRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        description: row.get(2)?,
        metadata: serde_json::from_str(&metadata_str).unwrap_or(Value::Null),
        created_at: row.get(4)?,
    })
}

fn read_skill(row: &rusqlite::Row<'_>) -> rusqlite::Result<SkillRecord> {
    let required_tools_str: String = row.get(5)?;
    let examples_str: String = row.get(6)?;
    Ok(SkillRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        description: row.get(2)?,
        kind: row.get(3)?,
        instructions: row.get(4)?,
        required_tools: serde_json::from_str(&required_tools_str).unwrap_or_default(),
        examples: serde_json::from_str(&examples_str).unwrap_or_default(),
        scope: row.get(7)?,
        scope_id: row.get(8)?,
        enabled: row.get::<_, i64>(9)? != 0,
        version: row.get(10)?,
        created_at: row.get(11)?,
        updated_at: row.get(12)?,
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

fn hash_token(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

const CANONICAL_TOKEN_SCOPES: &[&str] = &[
    "admin",
    "read",
    "invoke",
    "manage_agents",
    "manage_providers",
    "manage_tokens",
    "manage_adapters",
    "manage_store",
];

fn parse_scopes(scopes: &str) -> Vec<String> {
    serde_json::from_str(scopes).unwrap_or_default()
}

fn validate_token_scopes(scopes: &[String]) -> Result<Vec<String>> {
    let mut validated = Vec::new();
    for scope in scopes {
        if !CANONICAL_TOKEN_SCOPES.contains(&scope.as_str()) {
            return Err(anyhow::anyhow!("unknown token scope: {scope}"));
        }
        validated.push(scope.clone());
    }
    Ok(validated)
}

fn column_exists(db: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = db.prepare(&format!("pragma table_info({table})"))?;
    let columns = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for candidate in columns {
        if candidate? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn normalize_fts_query(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .trim()
        .to_string()
}

fn memory_fts_ready(db: &Connection) -> Result<bool> {
    let count: i64 = db.query_row(
        "select count(*) from sqlite_master where type='table' and name='memories_fts'",
        [],
        |r| r.get(0),
    )?;
    Ok(count > 0)
}

fn upsert_memory_fts(db: &Connection, id: &str, content: &str) -> Result<()> {
    if !memory_fts_ready(db)? {
        return Ok(());
    }
    db.execute(
        "delete from memories_fts where rowid = (select rowid from memories where id = ?1)",
        params![id],
    )?;
    db.execute("insert into memories_fts (rowid, content) select rowid, content from memories where id = ?1", params![id])?;
    Ok(())
}

fn delete_memory_fts(db: &Connection, id: &str) -> Result<()> {
    if !memory_fts_ready(db)? {
        return Ok(());
    }
    db.execute(
        "delete from memories_fts where rowid = (select rowid from memories where id = ?1)",
        params![id],
    )?;
    Ok(())
}

fn migrate_auth_tokens_v2(db: &Connection) -> Result<()> {
    if !column_exists(db, "auth_tokens", "token_hash")? {
        db.execute_batch(
            "alter table auth_tokens add column id text;
             alter table auth_tokens add column token_hash text;
             alter table auth_tokens add column preview text;
             alter table auth_tokens add column scopes text not null default '[]';
             alter table auth_tokens add column last_used_at text;
             alter table auth_tokens add column expires_at text;
             alter table auth_tokens add column revoked_at text;",
        )?;
        // Migrate existing raw tokens to hashed storage
        let mut stmt =
            db.prepare("select token, label, created_at from auth_tokens where token is not null")?;
        let tokens: Vec<(String, Option<String>, String)> = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (token, label, created_at) in tokens {
            let id = new_id("tok");
            let hash = hash_token(&token);
            let preview = preview_token(&token);
            db.execute(
                "update auth_tokens set id=?1, token_hash=?2, preview=?3 where token=?4",
                params![id, hash, preview, token],
            )?;
        }
    }
    Ok(())
}

fn migrate_memories_v3(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create table if not exists memories (
            id text primary key,
            scope text not null,
            scope_id text,
            kind text not null,
            content text not null,
            metadata text not null default '{}',
            importance real not null default 0.0,
            created_at text not null,
            updated_at text not null
        );
        create index if not exists memories_scope_scope_id_idx on memories(scope, scope_id);
        create index if not exists memories_kind_idx on memories(kind);
        create index if not exists memories_created_at_idx on memories(created_at);",
    )?;
    Ok(())
}

fn migrate_memory_fts_v4(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create virtual table if not exists memories_fts using fts5(content, content_rowid='rowid');
         insert into memories_fts (rowid, content) select rowid, content from memories;",
    )?;
    Ok(())
}

fn migrate_artifacts_v5(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create table if not exists artifacts (
            id text primary key,
            scope text not null,
            scope_id text,
            kind text not null,
            name text not null,
            mime_type text not null,
            content text not null,
            metadata text not null default '{}',
            created_at text not null
        );
        create index if not exists artifacts_scope_scope_id_idx on artifacts(scope, scope_id);
        create index if not exists artifacts_kind_idx on artifacts(kind);
        create index if not exists artifacts_created_at_idx on artifacts(created_at);",
    )?;
    Ok(())
}

fn migrate_context_snapshots_v6(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create table if not exists context_snapshots (
            id text primary key,
            scope_type text not null,
            scope_id text not null,
            through_event_id integer not null,
            summary text not null,
            pinned_facts text not null default '[]',
            open_tasks text not null default '[]',
            decisions text not null default '[]',
            artifact_refs text not null default '[]',
            token_estimate integer not null default 0,
            created_by text not null,
            created_at text not null
        );
        create index if not exists context_snapshots_scope_idx on context_snapshots(scope_type, scope_id, through_event_id);
        create index if not exists context_snapshots_created_at_idx on context_snapshots(created_at);",
    )?;
    Ok(())
}

fn migrate_tasks_and_projects_v7(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create table if not exists tasks (
            id text primary key,
            scope text not null,
            scope_id text,
            name text not null,
            description text,
            status text not null,
            metadata text not null default '{}',
            created_at text not null
         );
         create index if not exists tasks_scope_scope_id_idx on tasks(scope, scope_id);
         create index if not exists tasks_status_idx on tasks(status);
         create index if not exists tasks_created_at_idx on tasks(created_at);",
    )?;
    db.execute_batch(
        "create table if not exists projects (
            id text primary key,
            name text not null,
            description text,
            metadata text not null default '{}',
            created_at text not null
         );
         create index if not exists projects_name_idx on projects(name);
         create index if not exists projects_created_at_idx on projects(created_at);",
    )?;
    Ok(())
}

fn migrate_skills_v8(db: &Connection) -> Result<()> {
    db.execute_batch(
        "create table if not exists skills (
            id text primary key,
            name text not null,
            description text not null default '',
            kind text not null,
            instructions text not null default '',
            required_tools text not null default '[]',
            examples text not null default '[]',
            scope text not null,
            scope_id text,
            enabled integer not null default 1,
            version integer not null default 1,
            created_at text not null,
            updated_at text not null
         );
         create index if not exists skills_scope_idx on skills(scope, scope_id);
         create index if not exists skills_enabled_idx on skills(enabled);
         create index if not exists skills_kind_idx on skills(kind);",
    )?;
    Ok(())
}
