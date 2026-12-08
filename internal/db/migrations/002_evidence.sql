CREATE TABLE evidence_traces (
    project_id text NOT NULL REFERENCES projects(id),
    trace_id text NOT NULL,
    experiment_id text,
    item_id text,
    revision_id text,
    name text NOT NULL,
    data jsonb NOT NULL DEFAULT 'null',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, trace_id),
    UNIQUE (project_id, experiment_id, item_id),
    CHECK ((experiment_id IS NULL AND item_id IS NULL AND revision_id IS NULL)
        OR (experiment_id IS NOT NULL AND item_id IS NOT NULL AND revision_id IS NOT NULL))
);

CREATE TABLE evidence_observations (
    project_id text NOT NULL,
    trace_id text NOT NULL,
    observation_id text NOT NULL,
    parent_observation_id text,
    kind text NOT NULL,
    name text NOT NULL,
    start_time timestamptz NOT NULL,
    end_time timestamptz,
    data jsonb NOT NULL DEFAULT 'null',
    PRIMARY KEY (project_id, trace_id, observation_id),
    FOREIGN KEY (project_id, trace_id) REFERENCES evidence_traces,
    FOREIGN KEY (project_id, trace_id, parent_observation_id) REFERENCES evidence_observations,
    CHECK (parent_observation_id IS DISTINCT FROM observation_id),
    CHECK (end_time IS NULL OR end_time >= start_time)
);

CREATE TABLE evidence_trials (
    project_id text NOT NULL,
    trial_id text NOT NULL,
    trace_id text NOT NULL,
    sample_no integer NOT NULL CHECK (sample_no >= 0),
    retry_of text,
    status text NOT NULL CHECK (status IN ('scored', 'failed', 'cancelled')),
    output jsonb NOT NULL DEFAULT 'null',
    failure text NOT NULL,
    recording_digest text NOT NULL CHECK (length(recording_digest) = 71),
    PRIMARY KEY (project_id, trial_id),
    UNIQUE (project_id, trace_id, trial_id),
    FOREIGN KEY (project_id, trace_id) REFERENCES evidence_traces,
    FOREIGN KEY (project_id, trace_id, retry_of) REFERENCES evidence_trials (project_id, trace_id, trial_id),
    CHECK (retry_of IS DISTINCT FROM trial_id)
);
CREATE INDEX evidence_trials_trace_idx ON evidence_trials (project_id, trace_id, sample_no, trial_id);
ALTER TABLE evidence_observations ADD COLUMN trial_id text;
ALTER TABLE evidence_observations ADD FOREIGN KEY (project_id, trace_id, trial_id) REFERENCES evidence_trials (project_id, trace_id, trial_id);
CREATE INDEX evidence_observations_trial_idx ON evidence_observations (project_id, trace_id, trial_id, observation_id);

CREATE TABLE evidence_trial_scores (
    project_id text NOT NULL,
    trial_id text NOT NULL,
    score_id text NOT NULL,
    metric text NOT NULL,
    value double precision NOT NULL,
    verifier_ref text NOT NULL,
    PRIMARY KEY (project_id, score_id),
    UNIQUE (project_id, trial_id, metric),
    FOREIGN KEY (project_id, trial_id) REFERENCES evidence_trials,
    CHECK (value > '-Infinity'::double precision AND value < 'Infinity'::double precision)
);

CREATE TABLE evidence_artifacts (
    project_id text NOT NULL,
    trial_id text NOT NULL,
    artifact_key text NOT NULL,
    content_type text NOT NULL,
    digest text NOT NULL CHECK (length(digest) = 71),
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    PRIMARY KEY (project_id, trial_id, artifact_key),
    FOREIGN KEY (project_id, trial_id) REFERENCES evidence_trials
);

CREATE TABLE evidence_experiment_analyses (
    project_id text NOT NULL,
    experiment_id text NOT NULL,
    plan_digest text NOT NULL,
    projected_at timestamptz,
    PRIMARY KEY (project_id, experiment_id)
);

CREATE TABLE evidence_experiment_items (
    project_id text NOT NULL,
    experiment_id text NOT NULL,
    item_id text NOT NULL,
    trace_id text NOT NULL,
    PRIMARY KEY (project_id, experiment_id, item_id),
    FOREIGN KEY (project_id, experiment_id) REFERENCES evidence_experiment_analyses,
    FOREIGN KEY (project_id, experiment_id, item_id) REFERENCES evidence_traces (project_id, experiment_id, item_id),
    FOREIGN KEY (project_id, trace_id) REFERENCES evidence_traces
);

CREATE TABLE evidence_experiment_item_scores (
    project_id text NOT NULL,
    experiment_id text NOT NULL,
    item_id text NOT NULL,
    score_id text NOT NULL,
    metric text NOT NULL,
    value double precision,
    valid integer NOT NULL CHECK (valid >= 0),
    planned integer NOT NULL CHECK (planned > 0),
    PRIMARY KEY (project_id, score_id),
    UNIQUE (project_id, experiment_id, item_id, metric),
    FOREIGN KEY (project_id, experiment_id, item_id) REFERENCES evidence_experiment_items,
    CHECK ((valid = 0 AND value IS NULL) OR (valid > 0 AND value IS NOT NULL)),
    CHECK (value IS NULL OR (value > '-Infinity'::double precision AND value < 'Infinity'::double precision)),
    CHECK (valid <= planned)
);

CREATE TABLE evidence_outbox (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id text NOT NULL,
    scope_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('experiment', 'production_trace', 'trial')),
    dedupe_key text NOT NULL,
    ready_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    failures integer NOT NULL DEFAULT 0,
    UNIQUE (project_id, kind, dedupe_key)
);
CREATE INDEX evidence_outbox_ready_idx ON evidence_outbox (ready_at, event_id) WHERE delivered_at IS NULL;
