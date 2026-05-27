use super::*;

pub fn preview_token(token: &str) -> String {
    if token.len() <= 8 {
        return format!("{token}...");
    }
    let prefix: String = token.chars().take(6).collect();
    let suffix: String = token
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{prefix}...{suffix}")
}

pub(super) fn hash_token(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub(super) const CANONICAL_TOKEN_SCOPES: &[&str] = &[
    "admin",
    "read",
    "invoke",
    "manage_agents",
    "manage_providers",
    "manage_tokens",
    "manage_store",
];

pub(super) fn parse_scopes(scopes: &str) -> Vec<String> {
    serde_json::from_str(scopes).unwrap_or_default()
}

pub(super) fn validate_token_scopes(scopes: &[String]) -> Result<Vec<String>> {
    let mut validated = Vec::new();
    for scope in scopes {
        if !CANONICAL_TOKEN_SCOPES.contains(&scope.as_str()) {
            return Err(anyhow::anyhow!("unknown token scope: {scope}"));
        }
        validated.push(scope.clone());
    }
    Ok(validated)
}
