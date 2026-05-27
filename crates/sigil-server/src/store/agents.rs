use super::*;

impl Store {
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
}
