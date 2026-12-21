// Package llmagent is the agent used in the crash-cost study: a support agent
// whose every decision and message comes from a real language model.
//
//	think x N  LLM: reasoning steps about the case (order, policy, tone, ...)
//	decide     LLM: should this customer get a refund? (yes / no)
//	draft      LLM: write the reply, telling the customer the decision
//	send-email side effect: the customer receives the reply
//	refund     side effect, only if the decision was yes
//	summarize  LLM: one-line case note
//
// Sampling is on (temperature > 0), as in most agents, so generating a step
// again can give a different answer. Whether a crash then leads to a second
// email, a lost refund or an email that contradicts what happened depends on
// how the agent is run: that is what the study measures.
package llmagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Codewithonyx/agentlog/internal/fakes"
	"github.com/Codewithonyx/agentlog/internal/llm"
	"github.com/Codewithonyx/agentlog/workflow"
)

const Name = "llm-agent"

type Ticket struct {
	ID      string `json:"id"`
	Message string `json:"message"`
}

type Output struct {
	Refund   bool   `json:"refund"`
	EmailID  string `json:"email_id"`
	RefundID string `json:"refund_id,omitempty"`
	Summary  string `json:"summary"`
}

type Deps struct {
	LLM         *llm.Client
	EffectsURL  string
	Temperature float64
	DraftTokens int // length of the reply
	ThinkSteps  int // reasoning steps before deciding: how long the agent works before acting
	ThinkTokens int
	HTTP        *http.Client
}

var aspects = []string{"the order history", "the refund policy", "how upset the customer is",
	"what the refund would cost us", "similar past cases", "whether the claim can be verified",
	"the customer's lifetime value", "the risk of fraud"}

func Workflows(d Deps) map[string]workflow.Func {
	if d.HTTP == nil {
		d.HTTP = &http.Client{Timeout: 10 * time.Second}
	}
	if d.DraftTokens == 0 {
		d.DraftTokens = 96
	}
	if d.ThinkTokens == 0 {
		d.ThinkTokens = 64
	}
	return map[string]workflow.Func{Name: d.run}
}

// EmailBody starts with the decision the email announces, so the study can
// check it against what actually happened.
func EmailBody(refund bool, reply string) string {
	return fmt.Sprintf("decision=%s\n%s", decisionWord(refund), reply)
}

func decisionWord(refund bool) string {
	if refund {
		return "approved"
	}
	return "declined"
}

// EmailDecision reads back the decision an email announced.
func EmailDecision(body string) (refund bool, ok bool) {
	first, _, _ := strings.Cut(body, "\n")
	switch first {
	case "decision=approved":
		return true, true
	case "decision=declined":
		return false, true
	}
	return false, false
}

func (d Deps) run(c *workflow.Context, raw json.RawMessage) (any, error) {
	var t Ticket
	if err := json.Unmarshal(raw, &t); err != nil {
		return nil, err
	}
	ask := func(prompt string, max int) func(workflow.Activity) (string, error) {
		return func(a workflow.Activity) (string, error) {
			return d.LLM.Complete(context.Background(), a.RunID, llm.Request{Prompt: prompt, MaxTokens: max, Temperature: d.Temperature})
		}
	}

	notes := ""
	for i := 0; i < d.ThinkSteps; i++ {
		note, err := workflow.Step(c, fmt.Sprintf("think-%d", i), ask(
			"You are a support agent. Customer message:\n"+t.Message+"\nPrevious note: "+notes+
				"\nThink briefly about "+aspects[i%len(aspects)]+".\nNote:", d.ThinkTokens))
		if err != nil {
			return nil, err
		}
		notes = note
	}

	answer, err := workflow.Step(c, "decide", ask(
		"You are a support agent. Customer message:\n"+t.Message+"\nYour last note: "+notes+
			"\nShould we refund this customer? Answer yes or no.\nAnswer:", 4))
	if err != nil {
		return nil, err
	}
	refund := strings.HasPrefix(strings.ToLower(strings.TrimSpace(answer)), "yes")

	reply, err := workflow.Step(c, "draft", ask(
		"You are a support agent. Customer message:\n"+t.Message+
			"\nWrite a short, polite reply telling the customer their refund was "+decisionWord(refund)+".\nReply:", d.DraftTokens))
	if err != nil {
		return nil, err
	}

	out := Output{Refund: refund}
	if out.EmailID, err = workflow.Step(c, "send-email", func(a workflow.Activity) (string, error) {
		return d.effect(a, "email", EmailBody(refund, reply))
	}); err != nil {
		return nil, err
	}
	if refund {
		if out.RefundID, err = workflow.Step(c, "refund", func(a workflow.Activity) (string, error) {
			return d.effect(a, "refund", "ticket="+t.ID)
		}); err != nil {
			return nil, err
		}
	}
	if out.Summary, err = workflow.Step(c, "summarize", ask(
		"Summarize this support case in one sentence. Customer: "+t.Message+
			" Decision: refund "+decisionWord(refund)+".\nSummary:", 32)); err != nil {
		return nil, err
	}
	return out, nil
}

func (d Deps) effect(a workflow.Activity, kind, body string) (string, error) {
	b, _ := json.Marshal(fakes.EffectRequest{Kind: kind, RunID: a.RunID, Key: a.Key, Body: body})
	resp, err := d.HTTP.Post(d.EffectsURL+"/effects", "application/json", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.ID, nil
}

// Tickets are the study's inputs: refund requests where a reasonable agent
// could go either way, so the model's sampled decision really varies.
func Tickets(n int) []Ticket {
	msgs := []string{
		"My order arrived two weeks late and the box was damaged, but the item works. Can I get my money back?",
		"I was charged twice for the same subscription month. Please fix this.",
		"The headphones stopped working after 40 days. Your return window is 30 days. Refund please?",
		"I changed my mind about the jacket, it is unworn and still has tags.",
		"The delivery driver left the parcel in the rain and the book is soaked.",
		"I ordered the wrong size by mistake. Can you refund instead of exchanging?",
		"Your app crashed during checkout and I think I paid but got no confirmation.",
		"The product works but looks different from the photos on your site.",
	}
	out := make([]Ticket, n)
	for i := range out {
		out[i] = Ticket{ID: fmt.Sprintf("T%04d", i), Message: msgs[i%len(msgs)]}
	}
	return out
}
