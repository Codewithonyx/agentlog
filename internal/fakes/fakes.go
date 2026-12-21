// Package fakes provides the outside world for tests: a deterministic "LLM",
// and a service with side effects (emails, refunds) that deduplicates on
// idempotency keys and counts everything it receives.
package fakes

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

var words = strings.Fields(`the customer asked about a late order refund shipping delay
apology policy account priority escalate confirm resolve tracking warehouse credit`)

// LLM returns the same text for the same prompt, after a short "thinking" delay,
// so a crashed and replayed agent can be checked against a clean run.
func LLM(prompt string) string {
	h := sha256.Sum256([]byte(prompt))
	time.Sleep(time.Duration(5+int(h[0])%15) * time.Millisecond)
	out := make([]string, 8)
	for i := range out {
		out[i] = words[int(h[i+1])%len(words)]
	}
	return strings.Join(out, " ")
}

// Effects is the receiving side of every side effect.
type Effects struct {
	mu       sync.Mutex
	calls    int
	byKey    map[string]string          // idempotency key -> stored response
	perRunOp map[string]map[string]bool // run|kind -> distinct keys seen
	log      []Performed                // every effect actually carried out, in order
}

// Performed is one effect that really happened: what the customer saw.
type Performed struct {
	RunID string `json:"run_id"`
	Kind  string `json:"kind"`
	Key   string `json:"key"`
	Body  string `json:"body"`
}

func NewEffects() *Effects {
	return &Effects{byKey: map[string]string{}, perRunOp: map[string]map[string]bool{}}
}

type EffectRequest struct {
	Kind  string `json:"kind"`
	RunID string `json:"run_id"`
	Key   string `json:"key"`
	Body  string `json:"body"`
}

// Apply performs the effect once per key and returns the same id for repeats.
func (e *Effects) Apply(r EffectRequest) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if id, ok := e.byKey[r.Key]; ok {
		return id // duplicate delivery: no second email, no second refund
	}
	sum := sha256.Sum256([]byte(r.Key))
	id := r.Kind + "-" + hex.EncodeToString(sum[:4])
	e.byKey[r.Key] = id
	k := r.RunID + "|" + r.Kind
	if e.perRunOp[k] == nil {
		e.perRunOp[k] = map[string]bool{}
	}
	e.perRunOp[k][r.Key] = true
	e.log = append(e.log, Performed{RunID: r.RunID, Kind: r.Kind, Key: r.Key, Body: r.Body})
	return id
}

type EffectStats struct {
	Calls        int `json:"calls"`         // deliveries received, including repeats
	Performed    int `json:"performed"`     // effects actually carried out
	Deduplicated int `json:"deduplicated"`  // repeats absorbed by the key
	Duplicates   int `json:"duplicates"`    // extra effects for the same logical step (the bug)
	RunsAffected int `json:"runs_affected"` // runs that got at least one duplicate effect
}

func (e *Effects) Stats() EffectStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	st := EffectStats{Calls: e.calls, Performed: len(e.byKey)}
	st.Deduplicated = st.Calls - st.Performed
	runs := map[string]bool{}
	for k, keys := range e.perRunOp {
		if len(keys) > 1 {
			st.Duplicates += len(keys) - 1
			runs[strings.SplitN(k, "|", 2)[0]] = true
		}
	}
	st.RunsAffected = len(runs)
	return st
}

// Log returns every effect actually carried out, in order.
func (e *Effects) Log() []Performed {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Performed(nil), e.log...)
}

func (e *Effects) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /effects", func(w http.ResponseWriter, r *http.Request) {
		var req EffectRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"id": e.Apply(req)})
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(e.Stats())
	})
	return mux
}
