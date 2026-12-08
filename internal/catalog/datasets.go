package catalog

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"bootstrapping/internal/domainerr"

	"github.com/jackc/pgx/v5"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

func compileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	const schemaURL = "https://touchstone.invalid/dataset-schema"
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(jsonschema.SchemeURLLoader{})
	if err := compiler.AddResource(schemaURL, doc); err != nil {
		return nil, err
	}
	return compiler.Compile(schemaURL)
}

func validateValue(label string, schema, value json.RawMessage) error {
	compiled, err := compileSchema(schema)
	if err != nil {
		return fmt.Errorf("compile persisted %s schema: %w", label, err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(value))
	if err != nil {
		return invalid(label + " must be a JSON value")
	}
	if err := compiled.Validate(doc); err != nil {
		return invalid(fmt.Sprintf("%s doesn't match its schema: %s", label, err))
	}
	return nil
}

func (s *Service) CreateDataset(ctx context.Context, projectID, name string, inputSchema, outputSchema json.RawMessage) (Dataset, error) {
	name = strings.TrimSpace(name)
	if !validName(name) {
		return Dataset{}, invalid("dataset name is required and may contain at most 200 bytes")
	}
	if len(inputSchema) == 0 {
		inputSchema = json.RawMessage(`{}`)
	}
	if len(outputSchema) == 0 {
		outputSchema = json.RawMessage(`{}`)
	}
	if _, err := compileSchema(inputSchema); err != nil {
		return Dataset{}, invalid("input_schema: " + err.Error())
	}
	if _, err := compileSchema(outputSchema); err != nil {
		return Dataset{}, invalid("output_schema: " + err.Error())
	}
	dataset := Dataset{ID: rand.Text(), Name: name, InputSchema: inputSchema, OutputSchema: outputSchema}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO datasets (project_id, id, name, input_schema, output_schema, created_at, version_at)
		VALUES ($1, $2, $3, $4, $5, statement_timestamp(), statement_timestamp())
		RETURNING created_at, version_at
	`, projectID, dataset.ID, name, inputSchema, outputSchema).Scan(&dataset.CreatedAt, &dataset.VersionAt)
	if foreignKeyMissing(err) {
		return Dataset{}, domainerr.ErrNotFound
	}
	return dataset, err
}

func (s *Service) ListDatasets(ctx context.Context, projectID string, page Page) ([]Dataset, error) {
	limit, err := page.limit()
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, input_schema, output_schema, created_at, version_at FROM datasets
		WHERE project_id = $1 AND id > $2 ORDER BY id LIMIT $3
	`, projectID, page.After, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	datasets := []Dataset{}
	for rows.Next() {
		dataset, err := scanDataset(rows)
		if err != nil {
			return nil, err
		}
		datasets = append(datasets, dataset)
	}
	return datasets, rows.Err()
}

func scanDataset(row pgx.Row) (Dataset, error) {
	var dataset Dataset
	err := row.Scan(&dataset.ID, &dataset.Name, &dataset.InputSchema, &dataset.OutputSchema,
		&dataset.CreatedAt, &dataset.VersionAt)
	return dataset, notFound(err)
}

func bumpDatasetVersion(ctx context.Context, tx pgx.Tx, projectID, datasetID string) (time.Time, error) {
	var version time.Time
	err := tx.QueryRow(ctx, `
		UPDATE datasets SET version_at = GREATEST(clock_timestamp(), version_at + interval '1 microsecond')
		WHERE project_id = $1 AND id = $2 RETURNING version_at
	`, projectID, datasetID).Scan(&version)
	return version, notFound(err)
}

func (s *Service) ReviseDatasetItem(ctx context.Context, projectID, datasetID, itemID string, revision DatasetItemRevision) (DatasetItem, error) {
	if !validReference(revision.TaskRef) {
		return DatasetItem{}, invalid("task_ref must be an identifier@version")
	}
	newItem := itemID == ""
	if newItem != (revision.PreviousRevisionID == "") {
		return DatasetItem{}, invalid("previous_revision_id is required for editing an existing item")
	}
	if newItem {
		itemID = rand.Text()
	}
	if revision.Source != nil {
		if strings.TrimSpace(revision.Source.TraceID) == "" {
			return DatasetItem{}, invalid("source.trace_id is required")
		}
		if s.sources == nil {
			return DatasetItem{}, domainerr.ErrUnavailable
		}
		if err := s.sources.ValidateSource(ctx, projectID, revision.Source.TraceID, revision.Source.ObservationID); err != nil {
			return DatasetItem{}, err
		}
	}
	if len(revision.Metadata) == 0 {
		revision.Metadata = json.RawMessage(`{}`)
	}
	if !json.Valid(revision.Metadata) {
		return DatasetItem{}, invalid("metadata must be valid JSON")
	}
	item := DatasetItem{
		ID: itemID, RevisionID: rand.Text(), DatasetID: datasetID, TaskRef: revision.TaskRef,
		Input: revision.Input, ExpectedOutput: revision.ExpectedOutput, Metadata: revision.Metadata,
		Source: revision.Source,
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		dataset, err := scanDataset(tx.QueryRow(ctx, `
			SELECT id, name, input_schema, output_schema, created_at, version_at
			FROM datasets WHERE project_id = $1 AND id = $2 FOR UPDATE
		`, projectID, datasetID))
		if err != nil {
			return err
		}
		if err := validateValue("input", dataset.InputSchema, revision.Input); err != nil {
			return err
		}
		if err := validateValue("expected_output", dataset.OutputSchema, revision.ExpectedOutput); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `
			SELECT t.specification, v.specification
			FROM task_versions t JOIN verifier_versions v
			  ON v.project_id = t.project_id AND v.ref = t.verifier_ref
			WHERE t.project_id = $1 AND t.ref = $2
		`, projectID, item.TaskRef).Scan(&item.Task, &item.Verifier); err != nil {
			return notFound(err)
		}
		item.ValidFrom, err = bumpDatasetVersion(ctx, tx, projectID, datasetID)
		if err != nil {
			return err
		}
		if newItem {
			if _, err := tx.Exec(ctx, `
				INSERT INTO dataset_items (project_id, dataset_id, id) VALUES ($1, $2, $3)
			`, projectID, datasetID, item.ID); err != nil {
				return err
			}
		} else {
			tag, err := tx.Exec(ctx, `
				UPDATE dataset_item_revisions SET valid_to = $5
				WHERE project_id = $1 AND dataset_id = $2 AND item_id = $3 AND id = $4 AND valid_to IS NULL
			`, projectID, datasetID, item.ID, revision.PreviousRevisionID, item.ValidFrom)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return revisionConflict(ctx, tx, projectID, datasetID, item.ID)
			}
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO dataset_item_revisions
				(project_id, dataset_id, item_id, id, valid_from, input, expected_output, metadata, source, task_ref)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		`, projectID, datasetID, item.ID, item.RevisionID, item.ValidFrom, item.Input,
			item.ExpectedOutput, item.Metadata, item.Source, item.TaskRef)
		return err
	})
	return item, err
}

func revisionConflict(ctx context.Context, tx pgx.Tx, projectID, datasetID, itemID string) error {
	var exists bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM dataset_items WHERE project_id = $1 AND dataset_id = $2 AND id = $3)
	`, projectID, datasetID, itemID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return domainerr.ErrNotFound
	}
	return fmt.Errorf("%w: item revision is no longer current", domainerr.ErrConflict)
}

func (s *Service) RemoveDatasetItem(ctx context.Context, projectID, datasetID, itemID, revisionID string) error {
	if itemID == "" || revisionID == "" {
		return invalid("item and revision_id are required")
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var id string
		if err := tx.QueryRow(ctx, `
			SELECT id FROM datasets WHERE project_id = $1 AND id = $2 FOR UPDATE
		`, projectID, datasetID).Scan(&id); err != nil {
			return notFound(err)
		}
		var latest string
		var alreadyRemoved bool
		if err := tx.QueryRow(ctx, `
			SELECT id, valid_to IS NOT NULL FROM dataset_item_revisions
			WHERE project_id = $1 AND dataset_id = $2 AND item_id = $3
			ORDER BY valid_from DESC LIMIT 1
		`, projectID, datasetID, itemID).Scan(&latest, &alreadyRemoved); err != nil {
			return notFound(err)
		}
		if latest != revisionID {
			return fmt.Errorf("%w: item revision is no longer current", domainerr.ErrConflict)
		}
		if alreadyRemoved {
			return nil
		}
		at, err := bumpDatasetVersion(ctx, tx, projectID, datasetID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE dataset_item_revisions SET valid_to = $5
			WHERE project_id = $1 AND dataset_id = $2 AND item_id = $3 AND id = $4
		`, projectID, datasetID, itemID, revisionID, at)
		return err
	})
}

func (s *Service) ReadDatasetVersion(ctx context.Context, projectID, datasetID string, at time.Time, selected []string) (DatasetVersion, error) {
	unique := make(map[string]struct{}, len(selected))
	for _, item := range selected {
		if item == "" {
			return DatasetVersion{}, invalid("selected item identifiers must be nonempty")
		}
		if _, ok := unique[item]; ok {
			return DatasetVersion{}, invalid("selected item identifiers must be unique")
		}
		unique[item] = struct{}{}
	}
	version := DatasetVersion{Items: []DatasetItem{}}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Writers lock the dataset and advance its version before applying each edit.
		// Hold a shared lock until all revisions for this timepoint have been read.
		dataset, err := scanDataset(tx.QueryRow(ctx, `
			SELECT id, name, input_schema, output_schema, created_at, version_at
			FROM datasets WHERE project_id = $1 AND id = $2 FOR SHARE
		`, projectID, datasetID))
		if err != nil {
			return err
		}
		if at.IsZero() {
			at = dataset.VersionAt
		} else if at.After(dataset.VersionAt) {
			var now time.Time
			if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
				return err
			}
			if at.After(now) {
				return invalid("dataset timepoint must not be in the future")
			}
		}
		if at.Before(dataset.CreatedAt) {
			return domainerr.ErrNotFound
		}
		version.Dataset, version.At = dataset, at.UTC()
		rows, err := tx.Query(ctx, `
			SELECT r.item_id, r.id, r.task_ref, r.input, r.expected_output, r.metadata,
			       r.source, r.valid_from, t.specification, v.specification
			FROM dataset_item_revisions r
			JOIN task_versions t ON t.project_id = r.project_id AND t.ref = r.task_ref
			JOIN verifier_versions v ON v.project_id = t.project_id AND v.ref = t.verifier_ref
			WHERE r.project_id = $1 AND r.dataset_id = $2
			  AND r.valid_from <= $3 AND (r.valid_to IS NULL OR r.valid_to > $3)
			  AND (coalesce(cardinality($4::text[]), 0) = 0 OR r.item_id = ANY($4::text[]))
			ORDER BY r.item_id
		`, projectID, datasetID, at, selected)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			item := DatasetItem{DatasetID: datasetID}
			if err := rows.Scan(&item.ID, &item.RevisionID, &item.TaskRef, &item.Input,
				&item.ExpectedOutput, &item.Metadata, &item.Source, &item.ValidFrom,
				&item.Task, &item.Verifier); err != nil {
				return err
			}
			version.Items = append(version.Items, item)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(selected) > 0 && len(version.Items) != len(selected) {
			return fmt.Errorf("%w: a selected item was not active in the dataset at that time", domainerr.ErrNotFound)
		}
		return nil
	})
	return version, err
}
