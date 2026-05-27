use super::*;

impl Store {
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
}
