use super::*;

pub(super) fn read_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredEvent> {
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

pub(super) fn read_agent(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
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

pub(super) fn read_provider(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProviderRecord> {
    Ok(ProviderRecord {
        id: row.get(0)?,
        kind: row.get(1)?,
        base_url: row.get(2)?,
        model: row.get(3)?,
        secret_ref: row.get(4)?,
        api_key: row.get(5)?,
    })
}

pub(super) fn read_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRecord> {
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
