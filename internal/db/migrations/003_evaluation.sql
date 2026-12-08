CREATE TABLE evaluation_experiments (
    id text PRIMARY KEY,
    project_id text NOT NULL REFERENCES projects(id),
    idempotency_key text NOT NULL,
    request_digest text NOT NULL,
    plan_digest text NOT NULL,
    plan json NOT NULL,
    agent_ref text NOT NULL,
    agent_execution jsonb NOT NULL,
    state text NOT NULL CHECK (state IN ('waiting','running','awaiting_analysis','cancelled')),
    result jsonb,
    revision bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (project_id, id),
    UNIQUE (project_id, idempotency_key)
);

CREATE INDEX evaluation_experiment_baselines
    ON evaluation_experiments (project_id, agent_ref, plan_digest, created_at DESC)
    WHERE state = 'awaiting_analysis';

CREATE TABLE evaluation_jobs (
    id text PRIMARY KEY,
    project_id text NOT NULL,
    experiment_id text NOT NULL UNIQUE,
    state text NOT NULL CHECK (state IN ('queued','running','ended','cancelled')),
    cancel_requested boolean NOT NULL DEFAULT false,
    workflow_started boolean NOT NULL DEFAULT false,
    cancel_dispatched boolean NOT NULL DEFAULT false,
    completed_samples bigint NOT NULL DEFAULT 0 CHECK (completed_samples >= 0),
    FOREIGN KEY (project_id, experiment_id) REFERENCES evaluation_experiments(project_id, id)
);

CREATE INDEX evaluation_job_dispatch
    ON evaluation_jobs (id)
    WHERE NOT workflow_started OR (cancel_requested AND NOT cancel_dispatched);

CREATE TABLE evaluation_items (
    project_id text NOT NULL,
    experiment_id text NOT NULL,
    item_id text NOT NULL,
    revision_id text NOT NULL,
    trace_id text NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    PRIMARY KEY (experiment_id, item_id),
    UNIQUE (experiment_id, ordinal),
    FOREIGN KEY (project_id, experiment_id) REFERENCES evaluation_experiments(project_id, id)
);

CREATE TABLE evaluation_samples (
    experiment_id text NOT NULL,
    item_id text NOT NULL,
    sample_no integer NOT NULL CHECK (sample_no >= 0),
    state text NOT NULL CHECK (state IN ('pending','scored','missing')),
    PRIMARY KEY (experiment_id, item_id, sample_no),
    FOREIGN KEY (experiment_id, item_id) REFERENCES evaluation_items(experiment_id, item_id)
);

CREATE TABLE evaluation_trials (
    id text PRIMARY KEY,
    experiment_id text NOT NULL,
    item_id text NOT NULL,
    sample_no integer NOT NULL,
    attempt_no integer NOT NULL CHECK (attempt_no >= 0),
    retry_of text REFERENCES evaluation_trials(id),
    state text NOT NULL CHECK (state IN ('queued','running','scored','failed','cancelled')),
    generation bigint NOT NULL DEFAULT 0,
    cleaned_up boolean NOT NULL DEFAULT false,
    started_at timestamptz,
    ended_at timestamptz,
    CHECK ((attempt_no = 0) = (retry_of IS NULL)),
    FOREIGN KEY (experiment_id, item_id, sample_no) REFERENCES evaluation_samples(experiment_id, item_id, sample_no),
    UNIQUE (experiment_id, item_id, sample_no, attempt_no)
);

CREATE INDEX evaluation_trial_cleanup
    ON evaluation_trials (experiment_id, id) WHERE NOT cleaned_up;

CREATE UNIQUE INDEX evaluation_sample_scored_trial
    ON evaluation_trials (experiment_id,item_id,sample_no) WHERE state='scored';
