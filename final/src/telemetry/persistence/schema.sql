CREATE TABLE IF NOT EXISTS metrics (
    id BIGSERIAL PRIMARY KEY,
    agent_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    agent_ts TIMESTAMPTZ NOT NULL,
    server_recv_ts TIMESTAMPTZ NOT NULL,
    cpu DOUBLE PRECISION,
    ram DOUBLE PRECISION,
    disk DOUBLE PRECISION,
    UNIQUE (agent_id, session_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_metrics_agent_ts
    ON metrics (agent_id, server_recv_ts);

CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL,
    agent_id TEXT,
    type TEXT NOT NULL,
    detail JSONB
);

CREATE INDEX IF NOT EXISTS idx_events_ts
    ON events (ts);

CREATE INDEX IF NOT EXISTS idx_events_agent_ts
    ON events (agent_id, ts);

CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    hostname TEXT,
    state TEXT,
    last_seen_ts TIMESTAMPTZ,
    current_interval INTEGER,
    last_seq INTEGER,
    updated_ts TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_agents_last_seen
    ON agents (last_seen_ts);
