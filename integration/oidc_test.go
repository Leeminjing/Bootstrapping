package integration_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

var (
	keycloakLoginForm   = regexp.MustCompile(`(?is)<form\b[^>]*\bid="kc-form-login"[^>]*>`)
	keycloakLoginAction = regexp.MustCompile(`\baction="([^"]+)"`)
)

func loginEvaluator(t *testing.T) string {
	t.Helper()
	const redirect = "http://localhost:8080/"
	const base = issuer + "/protocol/openid-connect"
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	browser := &http.Client{Jar: jar, Timeout: 15 * time.Second, CheckRedirect: func(req *http.Request, _ []*http.Request) error {
		if strings.HasPrefix(req.URL.String(), issuer+"/") {
			return nil
		}
		return http.ErrUseLastResponse
	}}
	state := rand.Text()
	verifier := rand.Text() + rand.Text()
	challenge := sha256.Sum256([]byte(verifier))
	params := url.Values{"client_id": {browserClient}, "redirect_uri": {redirect}, "response_type": {"code"}, "scope": {"openid"},
		"state": {state}, "code_challenge_method": {"S256"}, "code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])}}
	page, err := browser.Get(base + "/auth?" + params.Encode())
	if err != nil {
		t.Fatalf("open local Keycloak login: %v", err)
	}
	body, err := io.ReadAll(page.Body)
	_ = page.Body.Close()
	if err != nil || page.StatusCode != http.StatusOK {
		t.Fatalf("read local Keycloak login: status=%d error=%v", page.StatusCode, err)
	}
	match := keycloakLoginAction.FindSubmatch(keycloakLoginForm.Find(body))
	if len(match) != 2 {
		t.Fatal("Keycloak's local test realm did not return the evaluator login form")
	}
	action, err := page.Request.URL.Parse(html.UnescapeString(string(match[1])))
	if err != nil || !strings.HasPrefix(action.String(), issuer+"/") {
		t.Fatal("local Keycloak returned an unexpected login action")
	}
	login, err := browser.PostForm(action.String(), url.Values{"username": {"evaluator"}, "password": {"integration-only"}})
	if err != nil {
		t.Fatalf("login as local evaluator: %v", err)
	}
	_ = login.Body.Close()
	callback, err := login.Location()
	if err != nil || !strings.HasPrefix(callback.String(), redirect+"?") {
		t.Fatalf("local Keycloak did not redirect to the callback: status=%d", login.StatusCode)
	}
	code := callback.Query().Get("code")
	if code == "" || callback.Query().Get("state") != state {
		t.Fatal("local Keycloak callback did not contain the matching authorization code and state")
	}
	response, err := browser.PostForm(base+"/token", url.Values{"client_id": {browserClient}, "grant_type": {"authorization_code"},
		"redirect_uri": {redirect}, "code": {code}, "code_verifier": {verifier}})
	if err != nil {
		t.Fatalf("exchange local authorization code: %v", err)
	}
	defer response.Body.Close()
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(response.Body).Decode(&token); response.StatusCode != http.StatusOK || err != nil || token.AccessToken == "" {
		t.Fatalf("exchange local authorization code: status=%d error=%v", response.StatusCode, err)
	}
	return token.AccessToken
}
