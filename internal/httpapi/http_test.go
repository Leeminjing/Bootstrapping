package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProjectAuthenticationAndAuthorizationAtRouter(t *testing.T) {
	routes := http.NewServeMux()
	routes.HandleFunc("GET /api/v1/projects/{project}/sample", func(w http.ResponseWriter, r *http.Request) {
		if err := RequireProject(r, "read"); err != nil {
			Error(w, err)
			return
		}
		JSON(w, http.StatusOK, map[string]string{"subject": Subject(r)})
	})
	secured := Authenticate(routes, func(_ context.Context, token string) (string, error) {
		if token != "valid" {
			return "", errors.New("signature failure")
		}
		return "oidc-subject", nil
	}, func(_ context.Context, subject, project, action string) error {
		if subject != "oidc-subject" || project != "selected" || action != "read" {
			return ErrForbidden
		}
		return nil
	})
	for _, tc := range []struct {
		token   string
		project string
		status  int
	}{
		{"", "selected", http.StatusUnauthorized},
		{"unverified", "selected", http.StatusUnauthorized},
		{"valid", "other", http.StatusForbidden},
		{"valid", "selected", http.StatusOK},
	} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/projects/"+tc.project+"/sample", nil)
		if tc.token != "" {
			request.Header.Set("Authorization", "Bearer "+tc.token)
		}
		secured.ServeHTTP(recorder, request)
		if recorder.Code != tc.status {
			t.Errorf("got %d, want %d for %s", recorder.Code, tc.status, tc.project)
		}
	}
}
