CREATE TABLE image_builds (
    project_id text NOT NULL REFERENCES projects(id),
    idempotency_key text NOT NULL,
    request_digest text NOT NULL CHECK (request_digest ~ '^[a-f0-9]{64}$'),
    lease_id text,
    lease_until timestamptz,
    image_ref text,
    image_digest text CHECK (image_digest ~ '^sha256:[a-f0-9]{64}$'),
    PRIMARY KEY (project_id, idempotency_key),
    CHECK ((lease_id IS NULL) = (lease_until IS NULL)),
    CHECK ((image_ref IS NULL) = (image_digest IS NULL)),
    CHECK (image_ref IS NULL OR lease_id IS NULL)
);
