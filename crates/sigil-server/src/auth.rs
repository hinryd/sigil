use crate::store::AuthenticatedToken;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scope {
    Admin,
    Read,
    Invoke,
    ManageAgents,
    ManageProviders,
    ManageTokens,
    ManageAdapters,
    ManageStore,
}

impl Scope {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Read => "read",
            Self::Invoke => "invoke",
            Self::ManageAgents => "manage_agents",
            Self::ManageProviders => "manage_providers",
            Self::ManageTokens => "manage_tokens",
            Self::ManageAdapters => "manage_adapters",
            Self::ManageStore => "manage_store",
        }
    }

    pub const fn all() -> &'static [Scope] {
        &[
            Self::Admin,
            Self::Read,
            Self::Invoke,
            Self::ManageAgents,
            Self::ManageProviders,
            Self::ManageTokens,
            Self::ManageAdapters,
            Self::ManageStore,
        ]
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::from_str(value).ok()
    }
}

impl FromStr for Scope {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "admin" => Ok(Self::Admin),
            "read" => Ok(Self::Read),
            "invoke" => Ok(Self::Invoke),
            "manage_agents" => Ok(Self::ManageAgents),
            "manage_providers" => Ok(Self::ManageProviders),
            "manage_tokens" => Ok(Self::ManageTokens),
            "manage_adapters" => Ok(Self::ManageAdapters),
            "manage_store" => Ok(Self::ManageStore),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone)]
pub enum AuthContext {
    Open,
    Token(AuthenticatedToken),
}

impl AuthContext {
    pub fn open() -> Self {
        Self::Open
    }

    pub fn token(token: AuthenticatedToken) -> Self {
        Self::Token(token)
    }

    pub fn is_open(&self) -> bool {
        matches!(self, Self::Open)
    }

    pub fn token_ref(&self) -> Option<&AuthenticatedToken> {
        match self {
            Self::Open => None,
            Self::Token(token) => Some(token),
        }
    }

    pub fn has_scope(&self, scope: Scope) -> bool {
        match self {
            Self::Open => true,
            Self::Token(token) => {
                if token.scopes.is_empty() {
                    return true;
                }
                token
                    .scopes
                    .iter()
                    .any(|value| value == Scope::Admin.as_str())
                    || token.scopes.iter().any(|value| value == scope.as_str())
            }
        }
    }

    pub fn require_scope(&self, scope: Scope) -> Result<(), AuthScopeError> {
        if self.has_scope(scope) {
            Ok(())
        } else {
            Err(AuthScopeError::new(scope))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthScopeError {
    required: Scope,
}

impl AuthScopeError {
    pub fn new(required: Scope) -> Self {
        Self { required }
    }

    pub fn required(&self) -> Scope {
        self.required
    }
}

impl Display for AuthScopeError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "insufficient scope: {} required", self.required.as_str())
    }
}

impl Error for AuthScopeError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_token(scopes: Vec<&str>) -> AuthenticatedToken {
        AuthenticatedToken {
            id: "tok_test".to_string(),
            label: Some("test".to_string()),
            preview: "sk_t...test".to_string(),
            scopes: scopes.into_iter().map(ToString::to_string).collect(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            last_used_at: None,
            expires_at: None,
            revoked_at: None,
        }
    }

    #[test]
    fn scope_roundtrip_covers_all_canonical_scopes() {
        for scope in Scope::all() {
            assert_eq!(Scope::parse(scope.as_str()), Some(*scope));
        }
    }

    #[test]
    fn open_mode_grants_all_scopes() {
        let context = AuthContext::open();
        assert!(context.is_open());
        for scope in Scope::all() {
            assert!(context.has_scope(*scope));
            assert!(context.require_scope(*scope).is_ok());
        }
    }

    #[test]
    fn admin_scope_grants_all_scopes() {
        let context = AuthContext::token(sample_token(vec!["admin"]));
        for scope in Scope::all() {
            assert!(context.has_scope(*scope));
        }
    }

    #[test]
    fn empty_token_scopes_grant_all_scopes_for_legacy_compatibility() {
        let context = AuthContext::token(sample_token(Vec::new()));
        for scope in Scope::all() {
            assert!(context.has_scope(*scope));
        }
    }

    #[test]
    fn read_only_token_is_limited() {
        let context = AuthContext::token(sample_token(vec!["read"]));
        assert!(context.has_scope(Scope::Read));
        assert!(!context.has_scope(Scope::Invoke));
        assert!(!context.has_scope(Scope::ManageTokens));
    }

    #[test]
    fn require_scope_error_mentions_required_scope() {
        let context = AuthContext::token(sample_token(vec!["read"]));
        let error = context
            .require_scope(Scope::ManageTokens)
            .expect_err("expected scope failure");
        assert_eq!(error.required(), Scope::ManageTokens);
        assert!(
            error
                .to_string()
                .contains("insufficient scope: manage_tokens required")
        );
    }
}
