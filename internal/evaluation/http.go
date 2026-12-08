package evaluation

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/httpapi"
	"github.com/jackc/pgx/v5"
)

func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	const experiments = "/api/v1/projects/{project}/experiments"
	mux.HandleFunc("GET "+experiments, authorized("read", s.list))
	mux.HandleFunc("POST "+experiments, authorized("operate", s.submitHTTP))
	mux.HandleFunc("GET "+experiments+"/{experiment}", authorized("read", s.progress))
	mux.HandleFunc("GET "+experiments+"/{experiment}/progress", authorized("read", s.progress))
	mux.HandleFunc("GET "+experiments+"/{experiment}/events", authorized("read", s.events))
	mux.HandleFunc("GET "+experiments+"/{experiment}/archived", authorized("read", s.archived))
	mux.HandleFunc("POST "+experiments+"/{experiment}/cancel", authorized("operate", s.cancel))
}

func authorized(permission string, handle http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := httpapi.RequireProject(r, permission); err != nil {
			httpapi.Error(w, err)
			return
		}
		handle(w, r)
	}
}

func publicExperiment(e Experiment) Experiment {
	e.Plan.Items = append([]FrozenItem(nil), e.Plan.Items...)
	for i, item := range e.Plan.Items {
		item.Input, item.ExpectedOutput, item.Metadata = nil, nil, nil
		item.Task = catalog.Task{Ref: item.Task.Ref, VerifierRef: item.Task.VerifierRef}
		item.Verifier = catalog.Verifier{Ref: item.Verifier.Ref, Private: item.Verifier.Private, Metrics: item.Verifier.Metrics}
		e.Plan.Items[i] = item
	}
	return e
}

func (s *Service) list(w http.ResponseWriter, r *http.Request) {
	limit := 50
	query := r.URL.Query()
	if input := query.Get("limit"); input != "" {
		n, err := strconv.Atoi(input)
		if err != nil || n < 1 || n > 100 {
			httpapi.Error(w, invalid("limit must be between 1 and 100"))
			return
		}
		limit = n
	}
	list, err := s.ListExperiments(r.Context(), r.PathValue("project"), query.Get("after"), limit)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	for i := range list {
		list[i] = publicExperiment(list[i])
	}
	httpapi.JSON(w, http.StatusOK, list)
}

type submitInput struct {
	PlanInput
	AgentRef       string `json:"agent_ref"`
	IdempotencyKey string `json:"idempotency_key"`
}

func (s *Service) submitHTTP(w http.ResponseWriter, r *http.Request) {
	var in submitInput
	if !httpapi.Decode(w, r, &in) {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = in.IdempotencyKey
	} else if in.IdempotencyKey != "" && in.IdempotencyKey != key {
		httpapi.Error(w, invalid("idempotency key differs between header and body"))
		return
	}
	if key == "" || len(key) > 512 || in.AgentRef == "" {
		httpapi.Error(w, invalid("agent_ref and an idempotency key are required"))
		return
	}
	normalized, err := normalizePlanInput(in.PlanInput)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	requestDigest, err := digest(submitInput{AgentRef: in.AgentRef, PlanInput: normalized})
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	ctx, project := r.Context(), r.PathValue("project")
	experiment, found, err := submitted(ctx, s.db, project, key, requestDigest)
	if err == nil && !found {
		var plan FrozenPlan
		plan, err = s.FreezeEvaluationPlan(ctx, project, normalized)
		if err == nil {
			err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
				var acceptErr error
				experiment, acceptErr = s.submit(ctx, tx, project, key, in.AgentRef, requestDigest, plan)
				return acceptErr
			})
		}
	}
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusAccepted, publicExperiment(experiment))
}

func (s *Service) progress(w http.ResponseWriter, r *http.Request) {
	experiment, err := s.GetExperimentProgress(r.Context(), r.PathValue("project"), r.PathValue("experiment"))
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, publicExperiment(experiment))
}

func (s *Service) archived(w http.ResponseWriter, r *http.Request) {
	result, err := s.GetArchivedResult(r.Context(), r.PathValue("project"), r.PathValue("experiment"))
	if errors.Is(err, ErrPending) {
		httpapi.Fail(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, result)
}

func (s *Service) cancel(w http.ResponseWriter, r *http.Request) {
	if err := s.CancelJob(r.Context(), r.PathValue("project"), r.PathValue("experiment")); err != nil {
		httpapi.Error(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) events(w http.ResponseWriter, r *http.Request) {
	controller := http.NewResponseController(w)
	ctx, project, experimentID := r.Context(), r.PathValue("project"), r.PathValue("experiment")
	experiment, err := s.GetExperimentProgress(ctx, project, experimentID)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	_ = controller.SetWriteDeadline(time.Time{})
	if err := controller.Flush(); err != nil {
		return
	}
	last, _ := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		if experiment.Revision != last {
			body, err := json.Marshal(publicExperiment(experiment))
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: experiment\ndata: %s\n\n", experiment.Revision, body); err != nil || controller.Flush() != nil {
				return
			}
			last = experiment.Revision
		}
		if experiment.AnalysisReady {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := httpapi.RequireProject(r, "read"); err != nil {
				return
			}
			experiment, err = s.GetExperimentProgress(ctx, project, experimentID)
			if err != nil {
				return
			}
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil || controller.Flush() != nil {
				return
			}
		}
	}
}
