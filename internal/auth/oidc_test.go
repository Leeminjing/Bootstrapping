package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOIDCVerifierChecksSignatureAudienceAndAccessTokenType(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	b64 := base64.RawURLEncoding
	var discovery *httptest.Server
	discovery = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer": discovery.URL, "jwks_uri": discovery.URL + "/keys",
				"id_token_signing_alg_values_supported": []string{"RS256"},
			})
		case "/keys":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
				"kty": "RSA", "kid": "test-key", "alg": "RS256", "use": "sig",
				"n": b64.EncodeToString(key.N.Bytes()), "e": b64.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer discovery.Close()
	ctx := context.Background()
	verifier, err := Open(ctx, Config{IssuerURL: discovery.URL, APIAudience: "control-api", BrowserClientID: "workbench"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, audience, tokenType string
		expires                   time.Time
		valid                     bool
	}{
		{"access token", "control-api", "Bearer", time.Now().Add(time.Hour), true},
		{"ID token", "control-api", "ID", time.Now().Add(time.Hour), false},
		{"wrong audience", "unrelated", "Bearer", time.Now().Add(time.Hour), false},
		{"expired token", "control-api", "Bearer", time.Now().Add(-time.Hour), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims, err := json.Marshal(map[string]any{
				"iss": discovery.URL, "aud": tc.audience, "sub": "test-subject",
				"exp": tc.expires.Unix(), "typ": tc.tokenType,
			})
			if err != nil {
				t.Fatal(err)
			}
			body := b64.EncodeToString([]byte(`{"alg":"RS256","kid":"test-key"}`)) + "." + b64.EncodeToString(claims)
			hash := sha256.Sum256([]byte(body))
			signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hash[:])
			if err != nil {
				t.Fatal(err)
			}
			subject, err := verifier.Verify(ctx, body+"."+b64.EncodeToString(signature))
			if tc.valid && (err != nil || subject != "test-subject") {
				t.Fatalf("access token rejected: %v", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("untrusted token accepted")
			}
			signature[0] ^= 1
			if _, err := verifier.Verify(ctx, body+"."+b64.EncodeToString(signature)); err == nil {
				t.Fatal("modified signature accepted")
			}
		})
	}
}
