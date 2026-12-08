package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"bootstrapping/internal/httpapi"
)

type endpoint func(http.ResponseWriter, *http.Request) error

func respond(handler endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := handler(w, r); err != nil {
			httpapi.Error(w, err)
		}
	}
}

func authorized(permission string, handler endpoint) http.HandlerFunc {
	return respond(func(w http.ResponseWriter, r *http.Request) error {
		if err := httpapi.RequireProject(r, permission); err != nil {
			return err
		}
		return handler(w, r)
	})
}

func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	const projects = "/api/v1/projects"
	const project = projects + "/{project}"
	const items = project + "/datasets/{dataset}/items"
	mux.HandleFunc("GET "+projects, respond(s.projects))
	mux.HandleFunc("POST "+projects, respond(s.createProject))
	mux.HandleFunc("GET "+project+"/access", respond(s.projectAccess))
	mux.HandleFunc("PUT "+project+"/access", authorized(roleManage, s.setProjectAccess))
	mux.HandleFunc("GET "+project+"/datasets", authorized(roleRead, listPage(s.ListDatasets)))
	mux.HandleFunc("POST "+project+"/datasets", authorized(roleOperate, s.createDataset))
	mux.HandleFunc("GET "+items, authorized(roleRead, s.readDataset))
	mux.HandleFunc("POST "+items, authorized(roleOperate, s.reviseItem))
	mux.HandleFunc("PUT "+items+"/{item}", authorized(roleOperate, s.reviseItem))
	mux.HandleFunc("DELETE "+items+"/{item}", authorized(roleOperate, s.removeItem))
	mux.HandleFunc("GET "+project+"/tasks", authorized(roleRead, listPage(s.ListTasks)))
	mux.HandleFunc("POST "+project+"/tasks", authorized(roleOperate, publish(s.PublishTask)))
	mux.HandleFunc("GET "+project+"/verifiers", authorized(roleRead, listPage(s.visibleVerifiers)))
	mux.HandleFunc("POST "+project+"/verifiers", authorized(roleOperate, publish(s.PublishVerifier)))
	mux.HandleFunc("GET "+project+"/agents", authorized(roleRead, listPage(s.visibleAgents)))
	mux.HandleFunc("POST "+project+"/agents", authorized(roleOperate, publish(s.registerPublishedAgent)))
}

func listPage[T any](list func(context.Context, string, Page) ([]T, error)) endpoint {
	return func(w http.ResponseWriter, r *http.Request) error {
		query := r.URL.Query()
		page := Page{After: query.Get("after")}
		if value := query.Get("limit"); value != "" {
			limit, err := strconv.Atoi(value)
			if err != nil || limit < 1 {
				return invalid("limit must be between 1 and 500")
			}
			page.Limit = limit
		}
		items, err := list(r.Context(), r.PathValue("project"), page)
		if err == nil {
			httpapi.JSON(w, http.StatusOK, items)
		}
		return err
	}
}

func publish[T any](save func(context.Context, string, T) (T, error)) endpoint {
	return func(w http.ResponseWriter, r *http.Request) error {
		var input T
		if !httpapi.Decode(w, r, &input) {
			return nil
		}
		result, err := save(r.Context(), r.PathValue("project"), input)
		if err == nil {
			httpapi.JSON(w, http.StatusCreated, result)
		}
		return err
	}
}

func (s *Service) projects(w http.ResponseWriter, r *http.Request) error {
	projects, err := s.ListProjects(r.Context(), httpapi.Subject(r))
	if err == nil {
		httpapi.JSON(w, http.StatusOK, projects)
	}
	return err
}

func (s *Service) createProject(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		Name string `json:"name"`
	}
	if !httpapi.Decode(w, r, &input) {
		return nil
	}
	result, err := s.CreateProject(r.Context(), httpapi.Subject(r), input.Name)
	if err == nil {
		httpapi.JSON(w, http.StatusCreated, result)
	}
	return err
}

func (s *Service) projectAccess(w http.ResponseWriter, r *http.Request) error {
	access, err := s.ListProjectAccess(r.Context(), httpapi.Subject(r), r.PathValue("project"))
	if err == nil {
		httpapi.JSON(w, http.StatusOK, access)
	}
	return err
}

func (s *Service) setProjectAccess(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		Subject string  `json:"subject"`
		Role    *string `json:"role"`
	}
	if !httpapi.Decode(w, r, &input) {
		return nil
	}
	if input.Role == nil {
		return invalid("role is required; use an empty value to revoke access")
	}
	access := ProjectAccess{Subject: input.Subject, Role: *input.Role}
	err := s.SetProjectAccess(r.Context(), httpapi.Subject(r), r.PathValue("project"), access)
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
	}
	return err
}

func (s *Service) createDataset(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		Name         string          `json:"name"`
		InputSchema  json.RawMessage `json:"input_schema"`
		OutputSchema json.RawMessage `json:"output_schema"`
	}
	if !httpapi.Decode(w, r, &input) {
		return nil
	}
	result, err := s.CreateDataset(r.Context(), r.PathValue("project"), input.Name, input.InputSchema, input.OutputSchema)
	if err == nil {
		httpapi.JSON(w, http.StatusCreated, result)
	}
	return err
}

func (s *Service) readDataset(w http.ResponseWriter, r *http.Request) error {
	var at time.Time
	query := r.URL.Query()
	if value := query.Get("at"); value != "" {
		var err error
		at, err = time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return invalid("at must be an RFC3339 timestamp")
		}
	}
	result, err := s.ReadDatasetVersion(r.Context(), r.PathValue("project"), r.PathValue("dataset"), at, query["item_id"])
	if err != nil {
		return err
	}
	for i := range result.Items {
		redactVerifier(&result.Items[i].Verifier)
	}
	httpapi.JSON(w, http.StatusOK, result)
	return nil
}

func (s *Service) reviseItem(w http.ResponseWriter, r *http.Request) error {
	var input DatasetItemRevision
	if !httpapi.Decode(w, r, &input) {
		return nil
	}
	itemID := r.PathValue("item")
	result, err := s.ReviseDatasetItem(r.Context(), r.PathValue("project"), r.PathValue("dataset"), itemID, input)
	if err != nil {
		return err
	}
	status := http.StatusOK
	if itemID == "" {
		status = http.StatusCreated
	}
	redactVerifier(&result.Verifier)
	httpapi.JSON(w, status, result)
	return nil
}

func (s *Service) removeItem(w http.ResponseWriter, r *http.Request) error {
	err := s.RemoveDatasetItem(r.Context(), r.PathValue("project"), r.PathValue("dataset"),
		r.PathValue("item"), r.URL.Query().Get("revision_id"))
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
	}
	return err
}

func redactVerifier(verifier *Verifier) {
	if verifier.Private {
		verifier.Image = ""
		verifier.Command = nil
	}
}

func (s *Service) visibleVerifiers(ctx context.Context, projectID string, page Page) ([]Verifier, error) {
	verifiers, err := s.ListVerifiers(ctx, projectID, page)
	for i := range verifiers {
		redactVerifier(&verifiers[i])
	}
	return verifiers, err
}

func (s *Service) visibleAgents(ctx context.Context, projectID string, page Page) ([]AgentExecution, error) {
	agents, err := s.ListAgents(ctx, projectID, page)
	for i := range agents {
		agents[i].SnapshotRef = ""
	}
	return agents, err
}

func (s *Service) registerPublishedAgent(ctx context.Context, projectID string, item AgentExecution) (AgentExecution, error) {
	if item.SnapshotRef != "" {
		return AgentExecution{}, invalid("snapshot_ref is assigned by version management")
	}
	return s.RegisterAgent(ctx, projectID, item)
}
