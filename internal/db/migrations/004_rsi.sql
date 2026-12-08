CREATE TABLE rsi_agent_versions (
    project_id text NOT NULL,
    agent_id text NOT NULL,
    version_id text NOT NULL,
    parent_version_id text,
    digest text NOT NULL,
    image text NOT NULL,
    command jsonb NOT NULL,
    request_key text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, agent_id, version_id),
    UNIQUE (project_id, agent_id, request_key),
    FOREIGN KEY (project_id, agent_id) REFERENCES agents (project_id, id),
    FOREIGN KEY (project_id, agent_id, parent_version_id)
        REFERENCES rsi_agent_versions (project_id, agent_id, version_id)
);

CREATE TABLE rsi_agent_references (
    project_id text NOT NULL,
    agent_id text NOT NULL,
    version_id text NOT NULL,
    PRIMARY KEY (project_id, agent_id),
    FOREIGN KEY (project_id, agent_id, version_id)
        REFERENCES rsi_agent_versions (project_id, agent_id, version_id)
);

CREATE TABLE rsi_runs (
    project_id text NOT NULL,
    run_id text NOT NULL,
    agent_id text NOT NULL,
    reference_version_id text NOT NULL,
    request_key text NOT NULL,
    request jsonb NOT NULL,
    plan json NOT NULL,
    state text NOT NULL DEFAULT 'building' CHECK (state IN ('building','evaluating','cancelling','completed','cancelled')),
    workflow_started boolean NOT NULL DEFAULT false,
    started_build_at timestamptz,
    proposals_generated boolean NOT NULL DEFAULT false,
    build_error text NOT NULL DEFAULT '',
    cells_used integer NOT NULL DEFAULT 0 CHECK (cells_used >= 0),
    tokens_used bigint NOT NULL DEFAULT 0 CHECK (tokens_used >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, run_id),
    UNIQUE (project_id, request_key),
    FOREIGN KEY (project_id, agent_id, reference_version_id)
        REFERENCES rsi_agent_versions (project_id, agent_id, version_id)
);
CREATE INDEX rsi_pending_dispatch ON rsi_runs (created_at) WHERE NOT workflow_started OR state = 'cancelling';

CREATE TABLE rsi_proposals (
    project_id text NOT NULL,
    run_id text NOT NULL,
    proposal_id text NOT NULL,
    position integer NOT NULL,
    proposal jsonb NOT NULL,
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','building','sealed','failed','cancelled')),
    session_id text NOT NULL,
    candidate_version_id text,
    error text NOT NULL DEFAULT '',
    PRIMARY KEY (project_id, proposal_id),
    UNIQUE (project_id, run_id, position),
    UNIQUE (project_id, session_id),
    FOREIGN KEY (project_id, run_id) REFERENCES rsi_runs (project_id, run_id)
);

CREATE TABLE rsi_sessions (
    project_id text NOT NULL,
    session_id text NOT NULL,
    optimizer_ref text NOT NULL,
    state text NOT NULL DEFAULT 'running' CHECK (state IN ('running','sealed','failed','cancelled')),
    environment_id text NOT NULL DEFAULT '',
    cleanup_pending boolean NOT NULL DEFAULT true,
    checkpoint_ref text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, session_id),
    FOREIGN KEY (project_id, session_id) REFERENCES rsi_proposals (project_id, session_id)
);

CREATE TABLE rsi_cells (
    project_id text NOT NULL,
    session_id text NOT NULL,
    cell_no integer NOT NULL CHECK (cell_no > 0),
    code text NOT NULL,
    state text NOT NULL DEFAULT 'running' CHECK (state IN ('running','succeeded','failed','interrupted')),
    stdout text NOT NULL DEFAULT '',
    stderr text NOT NULL DEFAULT '',
    output jsonb,
    error text NOT NULL DEFAULT '',
    recoverable boolean NOT NULL DEFAULT false,
    checkpoint_ref text,
    transcript_ref text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, session_id, cell_no),
    FOREIGN KEY (project_id, session_id) REFERENCES rsi_sessions (project_id, session_id)
);

CREATE TABLE rsi_model_calls (
    project_id text NOT NULL,
    run_id text NOT NULL,
    operation text NOT NULL,
    allowance integer NOT NULL CHECK (allowance > 0),
    response jsonb,
    PRIMARY KEY (project_id, run_id, operation),
    FOREIGN KEY (project_id, run_id) REFERENCES rsi_runs (project_id, run_id)
);

CREATE TABLE rsi_experiments (
    project_id text NOT NULL,
    run_id text NOT NULL,
    role text NOT NULL CHECK (role IN ('baseline','candidate')),
    version_id text NOT NULL,
    experiment_id text,
    submit_key text NOT NULL,
    created_by_run boolean NOT NULL,
    PRIMARY KEY (project_id, run_id, role, version_id),
    FOREIGN KEY (project_id, run_id) REFERENCES rsi_runs (project_id, run_id)
);
CREATE INDEX rsi_experiment_consumers ON rsi_experiments (project_id, experiment_id);

CREATE TABLE rsi_version_decisions (
    project_id text NOT NULL,
    agent_id text NOT NULL,
    decision_id text NOT NULL,
    run_id text,
    action text NOT NULL CHECK (action IN ('adopt','retain','rollback')),
    before_version_id text NOT NULL,
    after_version_id text NOT NULL,
    reason text NOT NULL,
    request_key text NOT NULL,
    request jsonb NOT NULL,
    experiment_ids jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, decision_id),
    UNIQUE (project_id, agent_id, request_key),
    UNIQUE (project_id, run_id),
    FOREIGN KEY (project_id, run_id) REFERENCES rsi_runs (project_id, run_id),
    FOREIGN KEY (project_id, agent_id, before_version_id)
        REFERENCES rsi_agent_versions (project_id, agent_id, version_id),
    FOREIGN KEY (project_id, agent_id, after_version_id)
        REFERENCES rsi_agent_versions (project_id, agent_id, version_id)
);
