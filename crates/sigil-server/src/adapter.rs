use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AdapterRecord {
    pub id: String,
    pub kind: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub config: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdapterView {
    pub id: String,
    pub kind: String,
    pub enabled: bool,
    pub has_secrets: bool,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&AdapterRecord> for AdapterView {
    fn from(record: &AdapterRecord) -> Self {
        Self {
            id: record.id.clone(),
            kind: record.kind.clone(),
            enabled: record.enabled,
            has_secrets: contains_secrets(&record.config),
            created_at: record.created_at.clone(),
            updated_at: record.updated_at.clone(),
        }
    }
}

fn contains_secrets(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            map.iter().any(|(k, v)| {
                is_secret_key(k) && v.as_str().map(|s| !s.is_empty()).unwrap_or(false)
            }) || map.values().any(contains_secrets)
        }
        Value::Array(items) => items.iter().any(contains_secrets),
        _ => false,
    }
}

fn is_secret_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "bot_token" | "token" | "secret" | "api_key" | "password" | "webhook_secret"
    )
}

pub fn redact_config(config: &Value) -> Value {
    match config {
        Value::Object(map) => {
            let mut redacted = Map::new();
            for (k, v) in map {
                if is_secret_key(k) {
                    let masked = match v.as_str() {
                        Some(s) if !s.is_empty() => Value::String(mask(s)),
                        _ => v.clone(),
                    };
                    redacted.insert(k.clone(), masked);
                } else {
                    redacted.insert(k.clone(), redact_config(v));
                }
            }
            Value::Object(redacted)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_config).collect()),
        other => other.clone(),
    }
}

fn mask(value: &str) -> String {
    if value.len() <= 8 {
        return "***".to_string();
    }
    let prefix: String = value.chars().take(4).collect();
    let suffix: String = value
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{prefix}...{suffix}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_redact_config() {
        let config = json!({
            "bot_token": "123456:ABC-DEF1234ghIkl-zyx",
            "normal_key": "not-secret",
            "nested": {
                "api_key": "some-secret-key-long-enough",
                "other": "value"
            }
        });
        let redacted = redact_config(&config);
        assert_ne!(redacted["bot_token"], "123456:ABC-DEF1234ghIkl-zyx");
        assert!(redacted["bot_token"].as_str().unwrap().contains("..."));
        assert_eq!(redacted["normal_key"], "not-secret");
        assert_ne!(redacted["nested"]["api_key"], "some-secret-key-long-enough");
        assert_eq!(redacted["nested"]["other"], "value");
    }
}
