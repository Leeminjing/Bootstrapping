package imagebuild

import (
	"net/http"

	"bootstrapping/internal/httpapi"
)

func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/projects/{project}/images/build", s.buildImage)
}

func (s *Service) buildImage(w http.ResponseWriter, r *http.Request) {
	if err := httpapi.RequireProject(r, "operate"); err != nil {
		httpapi.Error(w, err)
		return
	}
	var input Request
	if !httpapi.Decode(w, r, &input) {
		return
	}
	result, err := s.BuildExecutionImage(r.Context(), r.PathValue("project"), r.Header.Get("Idempotency-Key"), input)
	if err != nil {
		httpapi.Error(w, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, result)
}
