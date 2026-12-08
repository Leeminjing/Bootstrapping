package modelgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExecutionTokenPinsModelAndBoundsUpstreamRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer upstream-secret" {
			t.Error("wrong upstream route or credential")
		}
		var input map[string]any
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
		}
		if input["model"] != "example-fixed" || input["temperature"] != 0.1 ||
			input["max_completion_tokens"] != 13.0 || input["api_key"] != nil {
			t.Errorf("unexpected frozen completion request: %v", input)
		}
		_, _ = fmt.Fprint(w, `{"model":"example-fixed","choices":[{"index":0,"message":{"role":"assistant","content":"safe"}}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`)
	}))
	defer server.Close()
	credential := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(credential, []byte("upstream-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	gateway, err := Open(server.URL, credential)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	gateway.RegisterRoutes(mux, func(_ context.Context, token, model string) (int, json.RawMessage, error) {
		if token != "runner" || model != "example-fixed" {
			return 0, nil, errors.New("unbound model")
		}
		return 17, json.RawMessage(`{"temperature":0.1,"max_completion_tokens":13,"api_key":"untrusted","model":"different"}`), nil
	})
	for _, tc := range []struct {
		token  string
		model  string
		status int
	}{
		{"runner", "different", http.StatusForbidden},
		{"different", "example-fixed", http.StatusForbidden},
		{"runner", "example-fixed", http.StatusOK},
	} {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"fixture"}],"max_tokens":900}`, tc.model)
		request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+tc.token)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != tc.status || strings.Contains(response.Body.String(), "upstream-secret") {
			t.Errorf("unexpected status or unsafe body: %d", response.Code)
		}
	}
}
