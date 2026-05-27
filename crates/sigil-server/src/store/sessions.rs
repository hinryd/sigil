use super::*;

impl Store {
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
}
