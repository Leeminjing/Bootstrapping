CREATE TABLE projects (
    id text PRIMARY KEY,
    name text NOT NULL CHECK (btrim(name) <> ''),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE project_members (
    project_id text NOT NULL REFERENCES projects(id),
    subject text NOT NULL CHECK (btrim(subject) <> ''),
    role text NOT NULL CHECK (role IN ('read', 'operate', 'manage')),
    PRIMARY KEY (project_id, subject)
);

CREATE INDEX project_members_subject_idx ON project_members (subject, project_id);

CREATE TABLE datasets (
    project_id text NOT NULL REFERENCES projects(id),
    id text NOT NULL,
    name text NOT NULL CHECK (btrim(name) <> ''),
    input_schema jsonb NOT NULL,
    output_schema jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    version_at timestamptz NOT NULL CHECK (version_at >= created_at),
    PRIMARY KEY (project_id, id)
);

CREATE TABLE verifier_versions (
    project_id text NOT NULL REFERENCES projects(id),
    ref text NOT NULL,
    specification jsonb NOT NULL,
    PRIMARY KEY (project_id, ref)
);

CREATE TABLE task_versions (
    project_id text NOT NULL REFERENCES projects(id),
    ref text NOT NULL,
    verifier_ref text NOT NULL,
    specification jsonb NOT NULL,
    PRIMARY KEY (project_id, ref),
    FOREIGN KEY (project_id, verifier_ref) REFERENCES verifier_versions(project_id, ref)
);

CREATE TABLE dataset_items (
    project_id text NOT NULL,
    dataset_id text NOT NULL,
    id text NOT NULL,
    PRIMARY KEY (project_id, dataset_id, id),
    FOREIGN KEY (project_id, dataset_id) REFERENCES datasets(project_id, id)
);

CREATE TABLE dataset_item_revisions (
    project_id text NOT NULL,
    dataset_id text NOT NULL,
    item_id text NOT NULL,
    id text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz CHECK (valid_to > valid_from),
    input jsonb NOT NULL,
    expected_output jsonb NOT NULL,
    metadata jsonb NOT NULL,
    source jsonb,
    task_ref text NOT NULL,
    PRIMARY KEY (project_id, dataset_id, item_id, id),
    FOREIGN KEY (project_id, dataset_id, item_id) REFERENCES dataset_items(project_id, dataset_id, id),
    FOREIGN KEY (project_id, task_ref) REFERENCES task_versions(project_id, ref),
    UNIQUE (project_id, dataset_id, item_id, valid_from)
);

CREATE UNIQUE INDEX dataset_item_revisions_current_idx
    ON dataset_item_revisions (project_id, dataset_id, item_id) WHERE valid_to IS NULL;

CREATE INDEX dataset_item_revisions_by_time_idx ON dataset_item_revisions
    (project_id, dataset_id, valid_from, valid_to, item_id);

CREATE TABLE agents (
    project_id text NOT NULL REFERENCES projects(id),
    id text NOT NULL,
    PRIMARY KEY (project_id, id)
);

CREATE TABLE agent_executions (
    project_id text NOT NULL,
    agent_id text NOT NULL,
    version text NOT NULL,
    image text NOT NULL,
    command jsonb NOT NULL,
    snapshot_ref text NOT NULL DEFAULT '',
    PRIMARY KEY (project_id, agent_id, version),
    FOREIGN KEY (project_id, agent_id) REFERENCES agents(project_id, id)
);
