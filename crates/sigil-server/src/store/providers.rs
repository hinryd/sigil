use super::*;

impl Store {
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
}
