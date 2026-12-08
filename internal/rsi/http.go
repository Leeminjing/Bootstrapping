package rsi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"bootstrapping/internal/httpapi"
)

func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	const project = " /api/v1/projects/{project}"
	mux.HandleFunc("POST"+project+"/optimizations", projectPermission("operate", s.startHTTP))
	mux.HandleFunc("GET"+project+"/optimizations", projectPermission("read", s.listRunsHTTP))
	mux.HandleFunc("GET"+project+"/optimizations/{run}", projectPermission("read", s.getRunHTTP))
	mux.HandleFunc("POST"+project+"/optimizations/{run}/cancel", projectPermission("operate", s.cancelHTTP))
	mux.HandleFunc("GET"+project+"/optimizations/{run}/events", projectPermission("read", s.eventsHTTP))
	mux.HandleFunc("GET"+project+"/optimization-sessions/{session}", projectPermission("read", s.getSessionHTTP))
	mux.HandleFunc("GET"+project+"/optimization-sessions/{session}/cells/{cell}", projectPermission("read", s.getCellHTTP))
	mux.HandleFunc("POST"+project+"/agents/{agent}/versions", projectPermission("manage", s.importHTTP))
	mux.HandleFunc("GET"+project+"/agents/{agent}/versions", projectPermission("read", s.listVersionsHTTP))
	mux.HandleFunc("GET"+project+"/agents/{agent}/version-decisions", projectPermission("read", s.listDecisionsHTTP))
	mux.HandleFunc("POST"+project+"/agents/{agent}/rollback", projectPermission("manage", s.rollbackHTTP))
}

func projectPermission(permission string, fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := httpapi.RequireProject(r, permission); err != nil {
			httpapi.Error(w, err)
			return
		}
		fn(w, r)
	}
}

func (s *Service) startHTTP(w http.ResponseWriter, r *http.Request) {
	var in StartInput
	if !httpapi.Decode(w, r, &in) {
		return
	}
	run, err := s.StartOptimizationRun(r.Context(), r.PathValue("project"), in)
	respond(w, http.StatusAccepted, run, err)
}

func (s *Service) getRunHTTP(w http.ResponseWriter, r *http.Request) {
	run, err := s.GetOptimizationRun(r.Context(), r.PathValue("project"), r.PathValue("run"))
	respond(w, http.StatusOK, run, err)
}

func (s *Service) listRunsHTTP(w http.ResponseWriter, r *http.Request) {
	limit, ok := paginationLimit(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	page, err := s.ListOptimizationRuns(r.Context(), r.PathValue("project"), query.Get("agent_id"), query.Get("cursor"), limit)
	respond(w, http.StatusOK, page, err)
}

func (s *Service) cancelHTTP(w http.ResponseWriter, r *http.Request) {
	run, err := s.CancelOptimizationRun(r.Context(), r.PathValue("project"), r.PathValue("run"))
	respond(w, http.StatusAccepted, run, err)
}

func (s *Service) importHTTP(w http.ResponseWriter, r *http.Request) {
	var in ImportInput
	if !httpapi.Decode(w, r, &in) {
		return
	}
	version, err := s.ImportInitialVersion(r.Context(), r.PathValue("project"), r.PathValue("agent"), in)
	respond(w, http.StatusCreated, version, err)
}

func (s *Service) listVersionsHTTP(w http.ResponseWriter, r *http.Request) {
	limit, ok := paginationLimit(w, r)
	if !ok {
		return
	}
	page, err := s.ListAgentVersions(r.Context(), r.PathValue("project"), r.PathValue("agent"), r.URL.Query().Get("cursor"), limit)
	respond(w, http.StatusOK, page, err)
}

func (s *Service) listDecisionsHTTP(w http.ResponseWriter, r *http.Request) {
	limit, ok := paginationLimit(w, r)
	if !ok {
		return
	}
	page, err := s.ListVersionDecisions(r.Context(), r.PathValue("project"), r.PathValue("agent"), r.URL.Query().Get("cursor"), limit)
	respond(w, http.StatusOK, page, err)
}

func (s *Service) rollbackHTTP(w http.ResponseWriter, r *http.Request) {
	var in RollbackInput
	if !httpapi.Decode(w, r, &in) {
		return
	}
	decision, err := s.RollbackAgentVersion(r.Context(), r.PathValue("project"), r.PathValue("agent"), in)
	respond(w, http.StatusOK, decision, err)
}

func (s *Service) getSessionHTTP(w http.ResponseWriter, r *http.Request) {
	limit, ok := paginationLimit(w, r)
	if !ok {
		return
	}
	cursor := 0
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			httpapi.Error(w, invalid("cursor must be a nonnegative Cell number"))
			return
		}
		cursor = v
	}
	session, err := s.GetOptimizationSession(r.Context(), r.PathValue("project"), r.PathValue("session"), cursor, limit)
	respond(w, http.StatusOK, session, err)
}

func (s *Service) getCellHTTP(w http.ResponseWriter, r *http.Request) {
	index, err := strconv.Atoi(r.PathValue("cell"))
	if err != nil || index < 1 {
		httpapi.Error(w, invalid("Cell number must be positive"))
		return
	}
	cell, err := s.GetCell(r.Context(), r.PathValue("project"), r.PathValue("session"), index)
	respond(w, http.StatusOK, cell, err)
}

func (s *Service) eventsHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	project, runID := r.PathValue("project"), r.PathValue("run")
	run, err := s.GetOptimizationRun(ctx, project, runID)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	flusher := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	previous := r.Header.Get("Last-Event-ID")
	if previous == "" {
		previous = r.URL.Query().Get("cursor")
	}
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		payload, err := json.Marshal(run)
		if err != nil {
			return
		}
		eventID := stableID("progress", string(payload))
		if previous != eventID {
			if _, err := fmt.Fprintf(w, "id: %s\nevent: progress\ndata: %s\n\n", eventID, payload); err != nil || flusher.Flush() != nil {
				return
			}
			previous = eventID
		}
		if run.State == "completed" || run.State == "cancelled" {
			return
		}
		select {
		case <-ticker.C:
			if err := httpapi.RequireProject(r, "read"); err != nil {
				return
			}
			run, err = s.GetOptimizationRun(ctx, project, runID)
			if err != nil {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil || flusher.Flush() != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

func paginationLimit(w http.ResponseWriter, r *http.Request) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 50, true
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > 100 {
		httpapi.Error(w, invalid("limit must be between 1 and 100"))
		return 0, false
	}
	return limit, true
}

func respond(w http.ResponseWriter, status int, value any, err error) {
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, status, value)
}
