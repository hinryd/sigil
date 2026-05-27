use super::*;

fn column_exists(db: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = db.prepare(&format!("pragma table_info({table})"))?;
    let columns = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for existing in columns {
        if existing? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn migrate_auth_tokens_v2(db: &Connection) -> Result<()> {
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
        for (token, _label, _created_at) in tokens {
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
