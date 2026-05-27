use super::*;

impl Store {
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
            _last_used_at,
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
}
