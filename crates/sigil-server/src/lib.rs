pub mod agent;
pub mod api;
pub mod app;
pub mod domain;
pub mod events;
pub mod harness;
pub mod logs;
pub mod provider;
pub mod runtime;
pub mod store;

pub use agent::{Agent, AgentRecord, Message, Provider, ProviderCall, Role, ToolRequest, ToolSpec};
pub use api::{router, serve};
pub use app::boot::{
    ServerConfig, StartedServer, build_runtime, build_runtime_with_log_bus, default_db_path,
    default_token_path, init_server_tracing, run_server, write_token_file,
};
pub use app::defaults::{DefaultBootstrap, bootstrap_defaults};
pub use domain::auth::{AuthContext, AuthScopeError, Scope};
pub use domain::sessions::{ChatTurn, SessionRecord};
pub use events::{AgentEvent, Event, EventSink, Topic, topics_for_event};
pub use harness::approvals::{ApprovalRecord, ApprovalRecordSummary, ApprovalRegistry};
pub use harness::context::{
    ShapedToolOutput, ToolOutputPolicy, ToolOutputStrategy, shape_tool_output,
};
pub use harness::policy::{Policy, Risk, get_home_dir, merge_policy};
pub use harness::tools::{
    EditFileTool, ReadFileTool, RunContext, ShellTool, Tool, ToolRegistry, WriteFileTool,
};
pub use logs::{LogBus, LogEvent, LogLayer};
pub use provider::{
    EchoProvider, OpenAiProvider, ProviderChunk, ProviderFailureError, ProviderRecord,
    ProviderRegistry, ProviderView, ToolCallDelta, Usage, mask,
};
pub use runtime::registry::{ActiveRunHandle, ActiveRunState, RunInboxMessage, RunRegistry};
pub use runtime::{InvokeRequest, InvokeStarted, Runtime, RuntimeSink};
pub use sigil_protocol::{
    ChatStreamParams, CreateAgent, CreateProvider, CreateSession, EventReplayParams, UpdateAgent,
    UpdateProvider,
};
pub use store::{
    AuthToken, AuthTokenSummary, AuthenticatedToken, Store, StoredEvent, preview_token,
};
