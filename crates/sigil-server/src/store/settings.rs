use super::*;

impl Store {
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
}
