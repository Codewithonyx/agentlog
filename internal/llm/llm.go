// Package llm is a client for an OpenAI-style /v1/completions endpoint, such
// as the mini-inference-engine server (github.com/Codewithonyx/mini-inference-engine).
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// RunHeader tells a counting proxy which agent run a request belongs to.
const RunHeader = "X-Agentlog-Run"

type Request struct {
	Prompt      string  `json:"prompt"`
	MaxTokens   int     `json:"max_tokens"`
	Temperature float64 `json:"temperature"`
}

type Response struct {
	Choices []struct {
		Text         string `json:"text"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

type Client struct {
	URL  string // base URL, e.g. http://127.0.0.1:8000
	HTTP *http.Client
}

func New(url string) *Client {
	return &Client{URL: url, HTTP: &http.Client{Timeout: 5 * time.Minute}}
}

// Complete generates text for prompt. runID is passed in a header so a proxy
// can count tokens per agent run; the engine ignores it.
func (c *Client) Complete(ctx context.Context, runID string, req Request) (string, error) {
	b, _ := json.Marshal(req)
	hr, err := http.NewRequestWithContext(ctx, "POST", c.URL+"/v1/completions", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set(RunHeader, runID)
	resp, err := c.HTTP.Do(hr)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("llm: status %d", resp.StatusCode)
	}
	var out Response
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("llm: no choices")
	}
	return out.Choices[0].Text, nil
}
