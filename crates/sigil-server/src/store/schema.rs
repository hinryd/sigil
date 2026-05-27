pub(super) const SCHEMA: &str = r#"
create table if not exists events (
    id integer primary key autoincrement,
    run_id text not null,
    session_id text not null,
    agent_id text not null default '',
    parent_run_id text,
    kind text not null,
    payload text not null,
    created_at text not null
);
create index if not exists events_session_idx on events(session_id, id);
create index if not exists events_run_idx on events(run_id, id);

create table if not exists agents (
    id text primary key,
    name text not null,
    system_prompt text not null,
    provider_id text not null,
    model text not null,
    tool_allowlist text not null default '[]',
    policy text not null default '{}',
    created_at text not null,
    updated_at text not null
);

create table if not exists sessions (
    id text primary key,
    agent_id text not null,
    title text,
    metadata text not null default '{}',
    created_at text not null,
    updated_at text not null
);

create table if not exists providers (
    id text primary key,
    kind text not null,
    base_url text,
    model text,
    secret_ref text,
    api_key text,
    created_at text not null,
    updated_at text not null
);

create table if not exists auth_tokens (
    id text,
    token text,
    token_hash text,
    preview text,
    label text,
    scopes text not null default '[]',
    created_at text not null,
    last_used_at text,
    expires_at text,
    revoked_at text
);

create table if not exists settings (
    key text primary key,
    value text not null
);

create table if not exists session_policies (
    session_id text primary key references sessions(id) on delete cascade,
    mode text not null default 'prompt',
    payload text not null default '{}',
    updated_at text not null
);

"#;
