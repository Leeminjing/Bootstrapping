package httpapi

import (
	_ "embed"
	"net/http"
)

//go:embed openapi.yaml
var apiDescription []byte

func OpenAPI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(apiDescription)
}
