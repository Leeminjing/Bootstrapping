package evidence

import (
	"mime"
	"net/http"
	"path"
	"strconv"

	"bootstrapping/internal/httpapi"
)

func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	const base = "/api/v1/projects/{project}"
	mux.HandleFunc("GET "+base+"/traces", s.listTracesHTTP)
	mux.HandleFunc("POST "+base+"/traces", s.ingestTraceHTTP)
	mux.HandleFunc("GET "+base+"/traces/{trace}", s.getTraceHTTP)
	mux.HandleFunc("GET "+base+"/experiments/{experiment}/items/{item}/evidence", s.getTrialEvidenceHTTP)
	mux.HandleFunc("GET "+base+"/experiments/{experiment}/compare", s.compareExperimentsHTTP)
	mux.HandleFunc("GET "+base+"/trials/{trial}/artifacts/{key...}", s.readArtifactHTTP)
}

func (s *Service) listTracesHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "read"); err != nil {
		httpapi.Error(w, err)
		return
	}
	limit := 100
	if value := r.URL.Query().Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 200 {
			httpapi.Fail(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
		limit = parsed
	}
	traces, err := s.listTraceHeads(r.Context(), r.PathValue("project"), r.URL.Query().Get("cursor"), limit)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, traces)
}

func (s *Service) ingestTraceHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "operate"); err != nil {
		httpapi.Error(w, err)
		return
	}
	var trace Trace
	if !httpapi.Decode(w, r, &trace) {
		return
	}
	if err := s.IngestTrace(r.Context(), r.PathValue("project"), trace); err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusAccepted, map[string]string{"trace_id": trace.ID})
}

func (s *Service) getTraceHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "read"); err != nil {
		httpapi.Error(w, err)
		return
	}
	trace, err := s.GetTrace(r.Context(), r.PathValue("project"), r.PathValue("trace"))
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, trace)
}

func (s *Service) getTrialEvidenceHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "read"); err != nil {
		httpapi.Error(w, err)
		return
	}
	result, err := s.GetTrialEvidence(r.Context(), r.PathValue("project"), r.PathValue("experiment"),
		r.PathValue("item"), r.URL.Query().Get("trial_id"))
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, result)
}

func (s *Service) compareExperimentsHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "read"); err != nil {
		httpapi.Error(w, err)
		return
	}
	comparison, err := s.CompareExperiments(r.Context(), r.PathValue("project"), r.PathValue("experiment"),
		r.URL.Query().Get("baseline"))
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, comparison)
}

func (s *Service) readArtifactHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "read"); err != nil {
		httpapi.Error(w, err)
		return
	}
	artifact, err := s.ReadArtifact(r.Context(), r.PathValue("project"), r.PathValue("trial"), r.PathValue("key"))
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{
		"filename": path.Base(artifact.Key),
	}))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.FormatInt(artifact.Size, 10))
	_, _ = w.Write(artifact.Data)
}
