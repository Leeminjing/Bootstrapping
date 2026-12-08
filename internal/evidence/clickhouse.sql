CREATE TABLE IF NOT EXISTS touchstone_evidence (
    project_id String,
    scope String,
    kind LowCardinality(String),
    record_id String,
    parent_id String,
    event_version UInt64,
    payload String
)
ENGINE = ReplacingMergeTree(event_version)
ORDER BY (project_id, scope, kind, record_id)
