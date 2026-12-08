package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"bootstrapping/internal/domainerr"
)

var (
	ErrInvalid     = domainerr.ErrInvalid
	ErrNotFound    = domainerr.ErrNotFound
	ErrConflict    = domainerr.ErrConflict
	ErrForbidden   = domainerr.ErrForbidden
	ErrUnavailable = domainerr.ErrUnavailable
)

type authorizeProject func(ctx context.Context, subject, project, permission string) error

type requestIdentity struct {
	subject   string
	authorize authorizeProject
}

type identityKey struct{}

func Authenticate(next http.Handler, verify func(context.Context, string) (string, error), authorize authorizeProject) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			Fail(w, http.StatusUnauthorized, "A bearer token is required")
			return
		}
		subject, err := verify(r.Context(), token)
		if err != nil || subject == "" {
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			Fail(w, http.StatusUnauthorized, "The bearer token is invalid")
			return
		}
		identity := requestIdentity{subject: subject, authorize: authorize}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityKey{}, identity)))
	})
}

func Subject(r *http.Request) string {
	identity, _ := r.Context().Value(identityKey{}).(requestIdentity)
	return identity.subject
}

func RequireProject(r *http.Request, permission string) error {
	identity, _ := r.Context().Value(identityKey{}).(requestIdentity)
	project := r.PathValue("project")
	if identity.subject == "" || project == "" || identity.authorize == nil {
		return ErrForbidden
	}
	return identity.authorize(r.Context(), identity.subject, project, permission)
}

func Decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 32<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		if err = decoder.Decode(new(json.RawMessage)); err == io.EOF {
			return true
		}
	}
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		Fail(w, http.StatusRequestEntityTooLarge, "The request body exceeds 32 MiB")
	} else {
		Fail(w, http.StatusBadRequest, "A single valid JSON document is required")
	}
	return false
}

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	if status != http.StatusNoContent {
		if err := json.NewEncoder(w).Encode(value); err != nil {
			slog.Warn("write HTTP response", "error", err)
		}
	}
}

func Fail(w http.ResponseWriter, status int, message string) {
	JSON(w, status, map[string]string{"error": message})
}

func Error(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalid):
		Fail(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrNotFound):
		Fail(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrConflict):
		Fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, ErrForbidden):
		Fail(w, http.StatusForbidden, ErrForbidden.Error())
	case errors.Is(err, ErrUnavailable):
		Fail(w, http.StatusServiceUnavailable, ErrUnavailable.Error())
	default:
		slog.Error("request failed", "error", err)
		Fail(w, http.StatusInternalServerError, "The request could not be completed")
	}
}
