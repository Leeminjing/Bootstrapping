package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

type Config struct {
	IssuerURL       string `json:"issuer_url"`
	APIAudience     string `json:"api_audience"`
	BrowserClientID string `json:"browser_client_id"`
}

type Verifier struct {
	verifier *oidc.IDTokenVerifier
}

func Open(ctx context.Context, config Config) (*Verifier, error) {
	issuer, err := url.Parse(config.IssuerURL)
	if err != nil || issuer.Host == "" || issuer.User != nil || issuer.RawQuery != "" || issuer.Fragment != "" ||
		(issuer.Scheme != "https" && issuer.Scheme != "http") {
		return nil, errors.New("oidc.issuer_url must be an HTTP(S) issuer URL")
	}
	if config.APIAudience == "" || config.BrowserClientID == "" {
		return nil, errors.New("oidc.api_audience and oidc.browser_client_id are required")
	}
	httpClient := &http.Client{Timeout: 15 * time.Second}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, httpClient), config.IssuerURL)
	if err != nil {
		return nil, err
	}
	return &Verifier{verifier: provider.VerifierContext(oidc.ClientContext(context.Background(), httpClient),
		&oidc.Config{ClientID: config.APIAudience})}, nil
}

func (v *Verifier) Verify(ctx context.Context, raw string) (string, error) {
	token, err := v.verifier.Verify(ctx, raw)
	if err != nil {
		return "", err
	}
	var claims struct {
		Type string `json:"typ"`
	}
	if err := token.Claims(&claims); err != nil {
		return "", err
	}
	if token.Subject == "" || claims.Type != "Bearer" {
		return "", errors.New("expected a Keycloak bearer access token")
	}
	return token.Subject, nil
}
