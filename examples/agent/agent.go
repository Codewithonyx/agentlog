// Package agent is a demo support agent built on the workflow SDK.
//
// For each ticket it plans with an LLM, looks up the customer, drafts a reply,
// waits for a human to approve, then sends the email and issues a refund (the
// two real side effects), cools down, and writes a summary.
package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Codewithonyx/agentlog/internal/fakes"
	"github.com/Codewithonyx/agentlog/workflow"
)

type Input struct {
	Ticket   string `json:"ticket"`
	Customer string `json:"customer"`
	Amount   int    `json:"amount"`
}

type Output struct {
	Approver string `json:"approver"`
	EmailID  string `json:"email_id"`
	RefundID string `json:"refund_id"`
	Summary  string `json:"summary"`
}

type Deps struct {
	EffectsURL string
	HTTP       *http.Client
	Cooldown   time.Duration
}

func Workflows(d Deps) map[string]workflow.Func {
	if d.HTTP == nil {
		d.HTTP = &http.Client{Timeout: 5 * time.Second}
	}
	return map[string]workflow.Func{"support-agent": d.supportAgent}
}

func (d Deps) supportAgent(c *workflow.Context, raw json.RawMessage) (any, error) {
	var in Input
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	plan, err := workflow.Step(c, "plan", func(workflow.Activity) (string, error) {
		return fakes.LLM("plan a reply to: " + in.Ticket), nil
	})
	if err != nil {
		return nil, err
	}
	tier, err := workflow.Step(c, "lookup-customer", func(workflow.Activity) (string, error) {
		h := sha256.Sum256([]byte(in.Customer))
		return []string{"standard", "gold", "platinum"}[int(h[0])%3], nil
	})
	if err != nil {
		return nil, err
	}
	draft, err := workflow.Step(c, "draft-reply", func(workflow.Activity) (string, error) {
		return fakes.LLM(fmt.Sprintf("draft for a %s customer following plan: %s", tier, plan)), nil
	})
	if err != nil {
		return nil, err
	}

	var approver string
	json.Unmarshal(workflow.WaitSignal(c, "approve"), &approver)

	emailID, err := workflow.Step(c, "send-email", func(a workflow.Activity) (string, error) {
		return d.effect(a, "email", draft)
	})
	if err != nil {
		return nil, err
	}
	refundID, err := workflow.Step(c, "issue-refund", func(a workflow.Activity) (string, error) {
		return d.effect(a, "refund", fmt.Sprint(in.Amount))
	})
	if err != nil {
		return nil, err
	}

	workflow.Sleep(c, "cooldown", d.Cooldown)

	summary, err := workflow.Step(c, "summarize", func(workflow.Activity) (string, error) {
		return fakes.LLM("summarize: " + draft + " / " + emailID + " / " + refundID), nil
	})
	if err != nil {
		return nil, err
	}
	return Output{Approver: approver, EmailID: emailID, RefundID: refundID, Summary: summary}, nil
}

// effect calls the side-effect service, passing the step's idempotency key.
func (d Deps) effect(a workflow.Activity, kind, body string) (string, error) {
	req := fakes.EffectRequest{Kind: kind, RunID: a.RunID, Key: a.Key, Body: body}
	b, _ := json.Marshal(req)
	resp, err := d.HTTP.Post(d.EffectsURL+"/effects", "application/json", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("effects service: %s", resp.Status)
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.ID, nil
}
