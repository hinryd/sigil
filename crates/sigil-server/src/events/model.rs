use crate::context::OmittedRange;
use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEvent {
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_run_id: Option<String>,
    pub event: Event,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    RunStarted,
    RunFinished {
        content: String,
    },
    RunFailed {
        error: String,
    },
    RunQueued {
        run_id: String,
        queue_depth: usize,
    },
    RunStartedFromQueue {
        run_id: String,
    },
    RunBudgetExceeded {
        budget_kind: String,
        limit: u64,
        used: u64,
    },
    RunMaxStepsExceeded {
        limit: u64,
        used: u64,
    },
    UserMessage {
        content: String,
    },
    AssistantMessage {
        content: String,
    },
    AssistantDelta {
        content: String,
    },
    ToolCallStarted {
        call_id: String,
        name: String,
        args: Value,
    },
    ToolCallFinished {
        call_id: String,
        name: String,
        output: String,
        model_output: String,
        output_pruned: bool,
        original_chars: usize,
        included_chars: usize,
        output_strategy: String,
        artifact_id: Option<String>,
        omitted_ranges: Vec<OmittedRange>,
    },
    ToolCallFailed {
        call_id: String,
        name: String,
        error: String,
    },
    ToolCallRejected {
        call_id: String,
        name: String,
        reason: String,
    },
    ToolOutputPruned {
        call_id: String,
        tool_name: String,
        original_chars: usize,
        included_chars: usize,
        pruned: bool,
    },
    ToolCallCorrected {
        call_id: String,
        name: String,
        reason: String,
    },
    ApprovalRequested {
        approval_id: String,
        tool: String,
        args: Value,
        risk: String,
    },
    ApprovalResolved {
        approval_id: String,
        approved: bool,
    },
    AgentInvoked {
        agent_id: String,
    },
    AgentDelegated {
        from_agent: String,
        to_agent: String,
        message: String,
    },
    AgentSpawned {
        parent_run_id: String,
        child_run_id: String,
        agent_id: String,
    },
    ChildRunFinished {
        parent_run_id: String,
        child_run_id: String,
    },
    ServerError {
        error: String,
    },
    ProviderUsage {
        prompt_tokens: u32,
        completion_tokens: u32,
        model: String,
        run_id: String,
    },
    AdapterEnabled {
        id: String,
        kind: String,
    },
    AdapterDisabled {
        id: String,
    },
    AdapterUpdated {
        id: String,
    },
    AgentCreated {
        id: String,
        name: String,
        provider_id: String,
        model: String,
        tool_count: usize,
        tool_names: Vec<String>,
        system_prompt_length: usize,
        policy_kind: String,
        policy_keys: Vec<String>,
    },
    AgentUpdated {
        id: String,
        name: String,
        provider_id: String,
        model: String,
        tool_count: usize,
        tool_names: Vec<String>,
        system_prompt_length: usize,
        policy_kind: String,
        policy_keys: Vec<String>,
    },
    AgentDeleted {
        id: String,
        name: String,
        provider_id: String,
        model: String,
        tool_count: usize,
        tool_names: Vec<String>,
        system_prompt_length: usize,
        policy_kind: String,
        policy_keys: Vec<String>,
    },
    ProviderCreated {
        id: String,
        kind: String,
        base_url: Option<String>,
        model: Option<String>,
        has_api_key: bool,
        secret_ref_present: bool,
    },
    ProviderUpdated {
        id: String,
        kind: String,
        base_url: Option<String>,
        model: Option<String>,
        has_api_key: bool,
        secret_ref_present: bool,
    },
    ProviderDeleted {
        id: String,
        kind: String,
        base_url: Option<String>,
        model: Option<String>,
        has_api_key: bool,
        secret_ref_present: bool,
    },
    SessionCreated {
        id: String,
        agent_id: String,
        title_present: bool,
        title_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    SessionDeleted {
        id: String,
        agent_id: String,
        title_present: bool,
        title_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    AdapterConfigured {
        id: String,
        kind: String,
        enabled: bool,
        has_secrets: bool,
        config_kind: String,
        config_keys: Vec<String>,
    },
    AdapterDeleted {
        id: String,
        kind: String,
        enabled: bool,
        has_secrets: bool,
        config_kind: String,
        config_keys: Vec<String>,
    },
    SettingUpdated {
        key: String,
        value_present: bool,
        value_length: usize,
    },
    StoreBackupCreated {
        path_present: bool,
        path_basename: Option<String>,
    },
    StoreVacuumed {
        ok: bool,
    },
    ProjectScouted {
        project_id: String,
        snapshot_id: String,
    },
    TokenMinted {
        id: String,
        label: Option<String>,
        preview: String,
        scopes: Vec<String>,
        created_at: String,
        expires_at: Option<String>,
        revoked_at: Option<String>,
    },
    TokenRevoked {
        id: String,
        label: Option<String>,
        preview: String,
        scopes: Vec<String>,
        created_at: String,
        expires_at: Option<String>,
        revoked_at: Option<String>,
    },
    ProviderRateLimited {
        provider_id: String,
        model: String,
        retry_after_secs: Option<u64>,
        message: String,
    },
    ProviderAuthFailed {
        provider_id: String,
        model: String,
        status: u16,
    },
    ProviderModelNotFound {
        provider_id: String,
        model: String,
    },
    ProviderContextOverflow {
        provider_id: String,
        model: String,
        requested_tokens: Option<u32>,
        limit_tokens: Option<u32>,
        message: String,
    },
    ProviderUnavailable {
        provider_id: String,
        model: String,
        message: String,
    },
    ProviderBillingError {
        provider_id: String,
        model: String,
    },
    MemoryWritten {
        id: String,
        scope: String,
        scope_id: Option<String>,
        kind: String,
        importance: i64,
        content_preview: String,
        content_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    MemoryUpdated {
        id: String,
        scope: String,
        scope_id: Option<String>,
        kind: String,
        importance: i64,
        content_preview: String,
        content_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    MemoryDeleted {
        id: String,
        scope: String,
        scope_id: Option<String>,
        kind: String,
        importance: i64,
        content_preview: String,
        content_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    AgentLoopRetry {
        attempt: u32,
        reason: String,
    },
    ArtifactCreated {
        id: String,
        scope: String,
        scope_id: Option<String>,
        kind: String,
        name: String,
        mime_type: String,
        content_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    ArtifactDeleted {
        id: String,
        scope: String,
        scope_id: Option<String>,
        kind: String,
        name: String,
        mime_type: String,
        content_length: usize,
        metadata_kind: String,
        metadata_keys: Vec<String>,
    },
    ContextCompactionCreated {
        session_id: String,
        snapshot_id: String,
        through_event_id: i64,
    },
    ContextCompactionFallbackUsed {
        session_id: String,
        reason: String,
    },
    MemorySearched {
        query: String,
        result_count: usize,
    },
    SkillCreated {
        id: String,
        name: String,
        kind: String,
        scope: String,
        scope_id_present: bool,
    },
    SkillUpdated {
        id: String,
        name: String,
        kind: String,
        scope: String,
        scope_id_present: bool,
    },
    SkillDeleted {
        id: String,
        name: String,
        kind: String,
        scope: String,
        scope_id_present: bool,
    },
    TaskCreated {
        id: String,
        name: String,
    },
    TaskUpdated {
        id: String,
        name: String,
    },
    TaskDeleted {
        id: String,
        name: String,
    },
}

impl AgentEvent {
    pub fn new(run_id: &str, session_id: &str, agent_id: &str, event: Event) -> Self {
        Self {
            run_id: run_id.to_string(),
            session_id: session_id.to_string(),
            agent_id: agent_id.to_string(),
            parent_run_id: None,
            event,
        }
    }

    pub fn with_parent(mut self, parent_run_id: impl Into<String>) -> Self {
        self.parent_run_id = Some(parent_run_id.into());
        self
    }

    pub fn kind(&self) -> &'static str {
        self.event.kind()
    }

    pub fn payload(&self) -> Value {
        self.event.payload()
    }
}

impl Event {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::RunStarted => "run_started",
            Self::RunFinished { .. } => "run_finished",
            Self::RunFailed { .. } => "run_failed",
            Self::RunQueued { .. } => "run_queued",
            Self::RunStartedFromQueue { .. } => "run_started_from_queue",
            Self::RunBudgetExceeded { .. } => "run_budget_exceeded",
            Self::RunMaxStepsExceeded { .. } => "run_max_steps_exceeded",
            Self::UserMessage { .. } => "user_message",
            Self::AssistantMessage { .. } => "assistant_message",
            Self::AssistantDelta { .. } => "assistant_delta",
            Self::ToolCallStarted { .. } => "tool_call_started",
            Self::ToolCallFinished { .. } => "tool_call_finished",
            Self::ToolCallFailed { .. } => "tool_call_failed",
            Self::ToolCallRejected { .. } => "tool_call_rejected",
            Self::ToolOutputPruned { .. } => "tool_output_pruned",
            Self::ToolCallCorrected { .. } => "tool_call_corrected",
            Self::ApprovalRequested { .. } => "approval_requested",
            Self::ApprovalResolved { .. } => "approval_resolved",
            Self::AgentInvoked { .. } => "agent_invoked",
            Self::AgentDelegated { .. } => "agent_delegated",
            Self::AgentSpawned { .. } => "agent_spawned",
            Self::ChildRunFinished { .. } => "child_run_finished",
            Self::ProviderUsage { .. } => "provider_usage",
            Self::AdapterEnabled { .. } => "adapter_enabled",
            Self::AdapterDisabled { .. } => "adapter_disabled",
            Self::AdapterUpdated { .. } => "adapter_updated",
            Self::AgentCreated { .. } => "agent_created",
            Self::AgentUpdated { .. } => "agent_updated",
            Self::AgentDeleted { .. } => "agent_deleted",
            Self::ProviderCreated { .. } => "provider_created",
            Self::ProviderUpdated { .. } => "provider_updated",
            Self::ProviderDeleted { .. } => "provider_deleted",
            Self::SessionCreated { .. } => "session_created",
            Self::SessionDeleted { .. } => "session_deleted",
            Self::AdapterConfigured { .. } => "adapter_configured",
            Self::AdapterDeleted { .. } => "adapter_deleted",
            Self::SettingUpdated { .. } => "setting_updated",
            Self::StoreBackupCreated { .. } => "store_backup_created",
            Self::StoreVacuumed { .. } => "store_vacuumed",
            Self::ProjectScouted { .. } => "project_scouted",
            Self::TokenMinted { .. } => "token_minted",
            Self::TokenRevoked { .. } => "token_revoked",
            Self::AgentLoopRetry { .. } => "agent_loop_retry",
            Self::ServerError { .. } => "server_error",
            Self::ProviderRateLimited { .. } => "provider_rate_limited",
            Self::ProviderAuthFailed { .. } => "provider_auth_failed",
            Self::ProviderModelNotFound { .. } => "provider_model_not_found",
            Self::ProviderContextOverflow { .. } => "provider_context_overflow",
            Self::ProviderUnavailable { .. } => "provider_unavailable",
            Self::ProviderBillingError { .. } => "provider_billing_error",
            Self::MemoryWritten { .. } => "memory_written",
            Self::MemoryUpdated { .. } => "memory_updated",
            Self::MemoryDeleted { .. } => "memory_deleted",
            Self::ArtifactCreated { .. } => "artifact_created",
            Self::ArtifactDeleted { .. } => "artifact_deleted",
            Self::ContextCompactionCreated { .. } => "context_compaction_created",
            Self::ContextCompactionFallbackUsed { .. } => "context_compaction_fallback_used",
            Self::MemorySearched { .. } => "memory_searched",
            Self::SkillCreated { .. } => "skill_created",
            Self::SkillUpdated { .. } => "skill_updated",
            Self::SkillDeleted { .. } => "skill_deleted",
            Self::TaskCreated { .. } => "task_created",
            Self::TaskUpdated { .. } => "task_updated",
            Self::TaskDeleted { .. } => "task_deleted",
        }
    }

    pub fn payload(&self) -> Value {
        match self {
            Self::RunStarted => json!({}),
            Self::RunFinished { content } => json!({ "content": content }),
            Self::RunFailed { error } => json!({ "error": error }),
            Self::RunQueued {
                run_id,
                queue_depth,
            } => json!({
                "run_id": run_id,
                "queue_depth": queue_depth,
            }),
            Self::RunStartedFromQueue { run_id } => json!({
                "run_id": run_id,
            }),
            Self::RunBudgetExceeded {
                budget_kind,
                limit,
                used,
            } => {
                json!({ "budget_kind": budget_kind, "limit": limit, "used": used })
            }
            Self::RunMaxStepsExceeded { limit, used } => {
                json!({ "limit": limit, "used": used })
            }
            Self::UserMessage { content } => json!({ "content": content }),
            Self::AssistantMessage { content } => json!({ "content": content }),
            Self::AssistantDelta { content } => json!({ "content": content }),
            Self::ToolCallStarted {
                call_id,
                name,
                args,
            } => {
                json!({ "call_id": call_id, "name": name, "args": args })
            }
            Self::ToolCallFinished {
                call_id,
                name,
                output,
                model_output,
                output_pruned,
                original_chars,
                included_chars,
                output_strategy,
                artifact_id,
                omitted_ranges,
            } => {
                json!({
                    "call_id": call_id,
                    "name": name,
                    "output": output,
                    "model_output": model_output,
                    "output_pruned": output_pruned,
                    "original_chars": original_chars,
                    "included_chars": included_chars,
                    "output_strategy": output_strategy,
                    "artifact_id": artifact_id,
                    "omitted_ranges": omitted_ranges,
                })
            }
            Self::ToolCallFailed {
                call_id,
                name,
                error,
            } => {
                json!({ "call_id": call_id, "name": name, "error": error })
            }
            Self::ToolCallRejected {
                call_id,
                name,
                reason,
            } => {
                json!({ "call_id": call_id, "name": name, "reason": reason })
            }
            Self::ToolOutputPruned {
                call_id,
                tool_name,
                original_chars,
                included_chars,
                pruned,
            } => json!({
                "call_id": call_id,
                "tool_name": tool_name,
                "original_chars": original_chars,
                "included_chars": included_chars,
                "pruned": pruned,
            }),
            Self::ToolCallCorrected {
                call_id,
                name,
                reason,
            } => {
                json!({ "call_id": call_id, "name": name, "reason": reason })
            }
            Self::ApprovalRequested {
                approval_id,
                tool,
                args,
                risk,
            } => {
                json!({ "approval_id": approval_id, "tool": tool, "args": args, "risk": risk })
            }
            Self::ApprovalResolved {
                approval_id,
                approved,
            } => {
                json!({ "approval_id": approval_id, "approved": approved })
            }
            Self::AgentInvoked { agent_id } => json!({ "agent_id": agent_id }),
            Self::AgentDelegated {
                from_agent,
                to_agent,
                message,
            } => {
                json!({ "from_agent": from_agent, "to_agent": to_agent, "message": message })
            }
            Self::AgentSpawned {
                parent_run_id,
                child_run_id,
                agent_id,
            } => json!({
                "parent_run_id": parent_run_id,
                "child_run_id": child_run_id,
                "agent_id": agent_id,
            }),
            Self::ChildRunFinished {
                parent_run_id,
                child_run_id,
            } => json!({
                "parent_run_id": parent_run_id,
                "child_run_id": child_run_id,
            }),
            Self::ProviderUsage {
                prompt_tokens,
                completion_tokens,
                model,
                run_id,
            } => json!({
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "model": model,
                "run_id": run_id,
            }),
            Self::AdapterEnabled { id, kind } => json!({
                "id": id,
                "kind": kind,
            }),
            Self::AdapterDisabled { id } => json!({
                "id": id,
            }),
            Self::AdapterUpdated { id } => json!({
                "id": id,
            }),
            Self::AgentCreated {
                id,
                name,
                provider_id,
                model,
                tool_count,
                tool_names,
                system_prompt_length,
                policy_kind,
                policy_keys,
            }
            | Self::AgentUpdated {
                id,
                name,
                provider_id,
                model,
                tool_count,
                tool_names,
                system_prompt_length,
                policy_kind,
                policy_keys,
            }
            | Self::AgentDeleted {
                id,
                name,
                provider_id,
                model,
                tool_count,
                tool_names,
                system_prompt_length,
                policy_kind,
                policy_keys,
            } => json!({
                "id": id,
                "name": name,
                "provider_id": provider_id,
                "model": model,
                "tool_count": tool_count,
                "tool_names": tool_names,
                "system_prompt_length": system_prompt_length,
                "policy_kind": policy_kind,
                "policy_keys": policy_keys,
            }),
            Self::ProviderCreated {
                id,
                kind,
                base_url,
                model,
                has_api_key,
                secret_ref_present,
            }
            | Self::ProviderUpdated {
                id,
                kind,
                base_url,
                model,
                has_api_key,
                secret_ref_present,
            }
            | Self::ProviderDeleted {
                id,
                kind,
                base_url,
                model,
                has_api_key,
                secret_ref_present,
            } => json!({
                "id": id,
                "kind": kind,
                "base_url": base_url,
                "model": model,
                "has_api_key": has_api_key,
                "secret_ref_present": secret_ref_present,
            }),
            Self::SessionCreated {
                id,
                agent_id,
                title_present,
                title_length,
                metadata_kind,
                metadata_keys,
            }
            | Self::SessionDeleted {
                id,
                agent_id,
                title_present,
                title_length,
                metadata_kind,
                metadata_keys,
            } => json!({
                "id": id,
                "agent_id": agent_id,
                "title_present": title_present,
                "title_length": title_length,
                "metadata_kind": metadata_kind,
                "metadata_keys": metadata_keys,
            }),
            Self::AdapterConfigured {
                id,
                kind,
                enabled,
                has_secrets,
                config_kind,
                config_keys,
            }
            | Self::AdapterDeleted {
                id,
                kind,
                enabled,
                has_secrets,
                config_kind,
                config_keys,
            } => json!({
                "id": id,
                "kind": kind,
                "enabled": enabled,
                "has_secrets": has_secrets,
                "config_kind": config_kind,
                "config_keys": config_keys,
            }),
            Self::SettingUpdated {
                key,
                value_present,
                value_length,
            } => json!({
                "key": key,
                "value_present": value_present,
                "value_length": value_length,
            }),
            Self::StoreBackupCreated {
                path_present,
                path_basename,
            } => json!({
                "path_present": path_present,
                "path_basename": path_basename,
            }),
            Self::StoreVacuumed { ok } => json!({ "ok": ok }),
            Self::ProjectScouted {
                project_id,
                snapshot_id,
            } => json!({
                "project_id": project_id,
                "snapshot_id": snapshot_id,
            }),
            Self::TokenMinted {
                id,
                label,
                preview,
                scopes,
                created_at,
                expires_at,
                revoked_at,
            }
            | Self::TokenRevoked {
                id,
                label,
                preview,
                scopes,
                created_at,
                expires_at,
                revoked_at,
            } => json!({
                "id": id,
                "label": label,
                "preview": preview,
                "scopes": scopes,
                "created_at": created_at,
                "expires_at": expires_at,
                "revoked_at": revoked_at,
            }),
            Self::ServerError { error } => json!({ "error": error }),
            Self::ProviderRateLimited {
                provider_id,
                model,
                retry_after_secs,
                message,
            } => json!({
                "provider_id": provider_id, "model": model,
                "retry_after_secs": retry_after_secs, "message": message,
            }),
            Self::ProviderAuthFailed {
                provider_id,
                model,
                status,
            } => json!({
                "provider_id": provider_id, "model": model, "status": status,
            }),
            Self::ProviderModelNotFound { provider_id, model } => json!({
                "provider_id": provider_id, "model": model,
            }),
            Self::ProviderContextOverflow {
                provider_id,
                model,
                requested_tokens,
                limit_tokens,
                message,
            } => json!({
                "provider_id": provider_id, "model": model,
                "requested_tokens": requested_tokens, "limit_tokens": limit_tokens,
                "message": message,
            }),
            Self::ProviderUnavailable {
                provider_id,
                model,
                message,
            } => json!({
                "provider_id": provider_id, "model": model, "message": message,
            }),
            Self::ProviderBillingError { provider_id, model } => json!({
                "provider_id": provider_id, "model": model,
            }),
            Self::MemoryWritten {
                id,
                scope,
                scope_id,
                kind,
                importance,
                content_preview,
                content_length,
                metadata_kind,
                metadata_keys,
            }
            | Self::MemoryUpdated {
                id,
                scope,
                scope_id,
                kind,
                importance,
                content_preview,
                content_length,
                metadata_kind,
                metadata_keys,
            }
            | Self::MemoryDeleted {
                id,
                scope,
                scope_id,
                kind,
                importance,
                content_preview,
                content_length,
                metadata_kind,
                metadata_keys,
            } => json!({
                "id": id,
                "scope": scope,
                "scope_id": scope_id,
                "kind": kind,
                "importance": importance,
                "content_preview": content_preview,
                "content_length": content_length,
                "metadata_kind": metadata_kind,
                "metadata_keys": metadata_keys,
            }),
            Self::AgentLoopRetry { attempt, reason } => json!({
                "attempt": attempt,
                "reason": reason,
            }),
            Self::ArtifactCreated {
                id,
                scope,
                scope_id,
                kind,
                name,
                mime_type,
                content_length,
                metadata_kind,
                metadata_keys,
            }
            | Self::ArtifactDeleted {
                id,
                scope,
                scope_id,
                kind,
                name,
                mime_type,
                content_length,
                metadata_kind,
                metadata_keys,
            } => json!({
                "id": id,
                "scope": scope,
                "scope_id": scope_id,
                "kind": kind,
                "name": name,
                "mime_type": mime_type,
                "content_length": content_length,
                "metadata_kind": metadata_kind,
                "metadata_keys": metadata_keys,
            }),
            Self::ContextCompactionCreated {
                session_id,
                snapshot_id,
                through_event_id,
            } => json!({
                "session_id": session_id,
                "snapshot_id": snapshot_id,
                "through_event_id": through_event_id,
            }),
            Self::ContextCompactionFallbackUsed { session_id, reason } => json!({
                "session_id": session_id,
                "reason": reason,
            }),
            Self::MemorySearched {
                query,
                result_count,
            } => json!({
                "query": query,
                "result_count": result_count,
            }),
            Self::SkillCreated {
                id,
                name,
                kind,
                scope,
                scope_id_present,
            }
            | Self::SkillUpdated {
                id,
                name,
                kind,
                scope,
                scope_id_present,
            }
            | Self::SkillDeleted {
                id,
                name,
                kind,
                scope,
                scope_id_present,
            } => json!({
                "id": id,
                "name": name,
                "kind": kind,
                "scope": scope,
                "scope_id_present": scope_id_present,
            }),
            Self::TaskCreated { id, name }
            | Self::TaskUpdated { id, name }
            | Self::TaskDeleted { id, name } => json!({
                "id": id,
                "name": name,
            }),
        }
    }
}

#[async_trait]
pub trait EventSink: Send + Sync {
    async fn emit(&self, event: AgentEvent) -> Result<i64>;
    async fn update_payload(&self, event_id: i64, payload: Value) -> Result<()>;
}
