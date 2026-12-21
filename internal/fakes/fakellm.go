package fakes

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"
)

// FakeLLM stands in for the inference engine when testing the crash-cost
// study without a GPU. It speaks the same /v1/completions API, takes PerToken
// per generated token (a T4 serving Qwen3-0.6B to a dozen agents gives each
// about 20-40 ms per token), and samples like a real model: at temperature 0
// the output depends only on the prompt, above 0 it is random each call. A
// prompt that ends in "Answer yes or no." gets "yes" or "no", so an agent's
// decisions can change when a step is generated again.
type FakeLLM struct {
	PerToken time.Duration
	PYes     float64 // chance of "yes" when sampling

	mu  sync.Mutex
	rng *rand.Rand
}

func NewFakeLLM(perToken time.Duration, seed int64) *FakeLLM {
	return &FakeLLM{PerToken: perToken, PYes: 0.5, rng: rand.New(rand.NewSource(seed))}
}

func (f *FakeLLM) source(prompt string, temperature float64) *rand.Rand {
	if temperature == 0 {
		h := sha256.Sum256([]byte(prompt))
		return rand.New(rand.NewSource(int64(binary.LittleEndian.Uint64(h[:8]))))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return rand.New(rand.NewSource(f.rng.Int63()))
}

func (f *FakeLLM) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("POST /v1/completions", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Prompt      string  `json:"prompt"`
			MaxTokens   int     `json:"max_tokens"`
			Temperature float64 `json:"temperature"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if req.MaxTokens <= 0 {
			req.MaxTokens = 64
		}
		rng := f.source(req.Prompt, req.Temperature)
		var out []string
		if strings.HasSuffix(strings.TrimSpace(req.Prompt), "Answer yes or no.\nAnswer:") {
			if rng.Float64() < f.PYes {
				out = []string{" yes"}
			} else {
				out = []string{" no"}
			}
		} else {
			n := req.MaxTokens/2 + rng.Intn(req.MaxTokens/2+1) // replies vary in length
			for i := 0; i < n; i++ {
				out = append(out, words[rng.Intn(len(words))])
			}
		}
		time.Sleep(time.Duration(len(out)) * f.PerToken) // generation keeps going even if the caller died
		json.NewEncoder(w).Encode(map[string]any{
			"object":  "text_completion",
			"choices": []map[string]any{{"index": 0, "text": strings.Join(out, " "), "finish_reason": "stop"}},
			"usage":   map[string]int{"prompt_tokens": len(strings.Fields(req.Prompt)), "completion_tokens": len(out)},
		})
	})
	return mux
}
