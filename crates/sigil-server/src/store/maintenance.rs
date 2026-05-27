use super::*;

impl Store {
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
