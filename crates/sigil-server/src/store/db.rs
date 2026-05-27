use super::*;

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
        if version < 8 {
            db.pragma_update(None, "user_version", 8)?;
        }
        Ok(())
    }
}
