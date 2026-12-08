# Touchstone integration test

Run from the repository root against the disposable local Compose stack.

```powershell
docker compose -f deploy/compose/compose.yaml up -d --wait
# Run once to generate the local API's BuildKit client certificates.
./deploy/compose/buildkit-tls.ps1
$env:BOOTSTRAPPING_COMPOSE_TEST='1'
go test ./integration -run TestTouchstoneExperiment -count=1 -v
```

The test builds and starts the Touchstone API, signs in to the local Keycloak realm with PKCE, migrates a fresh PostgreSQL schema, and starts a Temporal worker with the evidence projector. The scenario checks publication, trace-backed dataset revisions, experiment request replay, business retries, zero and missing scores, SSE completion, comparison, and artifact retrieval. It uses the S3-compatible server and ClickHouse from Compose. Stop the disposable stack and remove its volumes when the test data is no longer needed.

The test controller supplies predictable Agent and Verifier results at the sandbox boundary. Deployment validation requires Linux/KVM with Kubernetes, Kata, and Cilium to run the actual images and verify isolation and cleanup. Image builds and live model calls require their corresponding deployed services.

To run the same signed-in HTTP scenario through formal PostgreSQL archive without the analysis projection, start `postgres temporal s3 keycloak`, set `BOOTSTRAPPING_CONTROL_TEST=1` in place of `BOOTSTRAPPING_COMPOSE_TEST`, and rerun `TestTouchstoneExperiment`.

To exercise durable workflow dispatch, an activity transport interruption, fresh trial retries, sandbox cleanup, and formal archiving independently of the workbench and projection services, run the PostgreSQL and Temporal test.

```powershell
docker compose -f deploy/compose/compose.yaml up -d --wait postgres temporal
$env:BOOTSTRAPPING_TEMPORAL_TEST='1'
go test ./integration -run TestTemporalJobDispatchAndArchive -count=1 -v
```

This test uses the same sandbox controller substitute and keeps raw evidence bytes in memory. The Worker executes on Temporal Server and writes formal results to PostgreSQL.
