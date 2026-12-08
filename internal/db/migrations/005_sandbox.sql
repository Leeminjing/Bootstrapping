CREATE TABLE sandbox_environments (
    id text PRIMARY KEY,
    project_id text NOT NULL,
    owner_id text NOT NULL,
    role text NOT NULL CHECK (role IN ('agent', 'verifier', 'optimizer')),
    spec jsonb NOT NULL,
    deadline timestamptz NOT NULL,
    pod_uid text NOT NULL DEFAULT '',
    primary_executor text NOT NULL CHECK (primary_executor IN ('task', 'agent', 'optimizer')),
    primary_token text NOT NULL,
    task_token text NOT NULL,
    model_token text UNIQUE,
    state text NOT NULL CHECK (state IN ('active', 'releasing', 'released')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (project_id, owner_id, role)
);

CREATE INDEX sandbox_environment_cleanup
    ON sandbox_environments (state, deadline) WHERE state <> 'released';

CREATE TABLE sandbox_operations (
    environment_id text NOT NULL REFERENCES sandbox_environments (id),
    operation_id text NOT NULL,
    executor text NOT NULL,
    request jsonb NOT NULL,
    deadline timestamptz NOT NULL,
    state text NOT NULL CHECK (state IN ('queued', 'claimed', 'completed')),
    result jsonb,
    ordinal bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (environment_id, operation_id),
    CHECK ((state = 'completed') = (result IS NOT NULL))
);

CREATE UNIQUE INDEX sandbox_single_claim
    ON sandbox_operations (environment_id) WHERE state = 'claimed';

CREATE INDEX sandbox_operation_queue
    ON sandbox_operations (environment_id, executor, ordinal) WHERE state = 'queued';
