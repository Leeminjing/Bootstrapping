package modelgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"bootstrapping/internal/httpapi"
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Completion struct {
	Content          string
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
}

type Gateway struct {
	endpoint   string
	credential string
	client     *http.Client
}

type modelAuthorizer func(context.Context, string, string) (int, json.RawMessage, error)

type chatRequest struct {
	Model               string    `json:"model"`
	Messages            []Message `json:"messages"`
	MaxTokens           int       `json:"max_tokens,omitempty"`
	MaxCompletionTokens int       `json:"max_completion_tokens,omitempty"`
}

type usage struct {
	Prompt     int `json:"prompt_tokens"`
	Completion int `json:"completion_tokens"`
	Total      int `json:"total_tokens"`
}

type chatResponse struct {
	ID      string `json:"id,omitempty"`
	Object  string `json:"object,omitempty"`
	Created int64  `json:"created,omitempty"`
	Model   string `json:"model,omitempty"`
	Choices []struct {
		Index        int     `json:"index"`
		Message      Message `json:"message"`
		FinishReason string  `json:"finish_reason"`
	} `json:"choices"`
	Usage *usage `json:"usage"`
}

func Open(upstreamURL, credentialFile string) (*Gateway, error) {
	endpoint, err := url.Parse(upstreamURL)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.Fragment != "" || endpoint.RawQuery != "" ||
		(endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return nil, errors.New("model_gateway.upstream_url must be an HTTP(S) URL")
	}
	switch strings.TrimSuffix(endpoint.Path, "/") {
	case "":
		endpoint.Path = "/v1/chat/completions"
	case "/v1":
		endpoint.Path = "/v1/chat/completions"
	}
	if credentialFile == "" {
		return nil, errors.New("model_gateway.upstream_credential_secret_ref is required")
	}
	data, err := os.ReadFile(credentialFile)
	if err != nil {
		return nil, fmt.Errorf("read model gateway credential file: %w", err)
	}
	credential := strings.TrimSpace(string(data))
	if credential == "" || strings.ContainsAny(credential, "\r\n") {
		return nil, errors.New("model gateway credential is empty or has invalid formatting")
	}
	return &Gateway{
		endpoint: endpoint.String(), credential: credential,
		client: &http.Client{
			Timeout:       2 * time.Minute,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func (g *Gateway) Complete(ctx context.Context, model string, messages []Message, maxTokens int) (Completion, error) {
	response, err := g.invoke(ctx, model, messages, maxTokens, maxTokens, nil)
	if err != nil {
		return Completion{}, err
	}
	return Completion{
		Content: response.Choices[0].Message.Content, PromptTokens: response.Usage.Prompt,
		CompletionTokens: response.Usage.Completion, TotalTokens: response.Usage.Total,
	}, nil
}

func (g *Gateway) RegisterRoutes(mux *http.ServeMux, authorize modelAuthorizer) {
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
			httpapi.Fail(w, http.StatusUnauthorized, "An execution token is required")
			return
		}
		var body chatRequest
		if !httpapi.Decode(w, r, &body) {
			return
		}
		ceiling, parameters, err := authorize(r.Context(), token, body.Model)
		if err != nil || ceiling <= 0 {
			httpapi.Fail(w, http.StatusForbidden, "The execution cannot invoke this model")
			return
		}
		limit := body.MaxCompletionTokens
		if limit == 0 {
			limit = body.MaxTokens
		}
		if limit <= 0 || limit > ceiling {
			limit = ceiling
		}
		response, err := g.invoke(r.Context(), body.Model, body.Messages, limit, ceiling, parameters)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, http.StatusOK, response)
	})
}

func (g *Gateway) invoke(ctx context.Context, model string, messages []Message, maxTokens, ceiling int, parameters json.RawMessage) (chatResponse, error) {
	var response chatResponse
	if model == "" || len(messages) == 0 || maxTokens <= 0 {
		return response, fmt.Errorf("%w: a fixed model, messages and a positive token limit are required", httpapi.ErrInvalid)
	}
	request := map[string]any{
		"model": model, "messages": messages, "max_completion_tokens": maxTokens, "stream": false, "n": 1,
	}
	if len(parameters) > 0 {
		var options map[string]json.RawMessage
		if err := json.Unmarshal(parameters, &options); err != nil {
			return response, fmt.Errorf("decode frozen model parameters: %w", err)
		}
		tokenLimit := options["max_completion_tokens"]
		if tokenLimit == nil {
			tokenLimit = options["max_tokens"]
		}
		if tokenLimit != nil {
			var frozenLimit int
			if err := json.Unmarshal(tokenLimit, &frozenLimit); err != nil || frozenLimit < 1 || frozenLimit > ceiling {
				return response, fmt.Errorf("%w: the frozen completion token limit is outside the available execution budget", httpapi.ErrInvalid)
			}
			request["max_completion_tokens"] = frozenLimit
		}
		for _, name := range []string{"temperature", "top_p", "seed", "stop", "frequency_penalty", "presence_penalty", "response_format", "reasoning_effort"} {
			if value, exists := options[name]; exists {
				request[name] = value
			}
		}
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return response, err
	}
	outbound, err := http.NewRequestWithContext(ctx, http.MethodPost, g.endpoint, bytes.NewReader(raw))
	if err != nil {
		return response, err
	}
	outbound.Header.Set("Authorization", "Bearer "+g.credential)
	outbound.Header.Set("Content-Type", "application/json")
	res, err := g.client.Do(outbound)
	if err != nil {
		return response, fmt.Errorf("invoke upstream model: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return response, fmt.Errorf("upstream model rejected completion (HTTP %d)", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&response); err != nil {
		return response, fmt.Errorf("decode upstream model completion: %w", err)
	}
	if response.Model != model {
		return response, errors.New("upstream did not return the fixed model version")
	}
	if len(response.Choices) == 0 || response.Usage == nil || response.Usage.Prompt < 0 ||
		response.Usage.Completion < 0 || response.Usage.Total < response.Usage.Prompt+response.Usage.Completion {
		return response, errors.New("upstream model returned an incomplete completion")
	}
	return response, nil
}
