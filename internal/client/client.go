// Package client talks to the history server over HTTP.
//
// Retry rule: a request is retried only if it never reached the server
// (connection refused while the server restarts). Once a request may have been
// applied, retrying could apply it twice, so the error is returned instead and
// the worker abandons the run; a later claim replays from the recorded history.
package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/Codewithonyx/agentlog/internal/server"
)

type Client struct {
	Base string
	HTTP *http.Client
	// DialRetry is how long to keep retrying while the server is unreachable.
	DialRetry time.Duration
}

func New(base string) *Client {
	return &Client{Base: base, HTTP: &http.Client{Timeout: 10 * time.Second}, DialRetry: 30 * time.Second}
}

type apiError struct {
	Code string `json:"code"`
	Msg  string `json:"error"`
}

func isDialError(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// do POSTs (or GETs when body is nil) and decodes into out. Returns ok=false on 204.
func (c *Client) do(method, path string, body, out any) (bool, error) {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return false, err
		}
	}
	deadline := time.Now().Add(c.DialRetry)
	backoff := 20 * time.Millisecond
	for {
		req, err := http.NewRequest(method, c.Base+path, bytes.NewReader(payload))
		if err != nil {
			return false, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.HTTP.Do(req)
		if err != nil {
			if isDialError(err) && time.Now().Before(deadline) {
				time.Sleep(backoff)
				backoff = min(backoff*2, 500*time.Millisecond)
				continue
			}
			return false, err
		}
		defer resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusNoContent:
			return false, nil
		case resp.StatusCode >= 300:
			var ae apiError
			json.NewDecoder(resp.Body).Decode(&ae)
			switch ae.Code {
			case "fenced":
				return false, fmt.Errorf("%w (%s)", server.ErrFenced, ae.Msg)
			case "seq":
				return false, fmt.Errorf("%w (%s)", server.ErrSeq, ae.Msg)
			case "no_run":
				return false, server.ErrNoRun
			case "finished":
				return false, server.ErrFinished
			}
			return false, fmt.Errorf("server %d: %s", resp.StatusCode, ae.Msg)
		}
		if out != nil {
			return true, json.NewDecoder(resp.Body).Decode(out)
		}
		return true, nil
	}
}

func (c *Client) Create(id, workflow string, input any) error {
	in, err := json.Marshal(input)
	if err != nil {
		return err
	}
	_, err = c.do("POST", "/runs", map[string]any{"id": id, "workflow": workflow, "input": json.RawMessage(in)}, nil)
	return err
}

func (c *Client) Claim(worker string) (*server.ClaimResult, error) {
	var res server.ClaimResult
	ok, err := c.do("POST", "/claim", map[string]string{"worker": worker}, &res)
	if err != nil || !ok {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Heartbeat(runID string, epoch int64) error {
	_, err := c.do("POST", "/heartbeat", map[string]any{"run_id": runID, "epoch": epoch}, nil)
	return err
}

func (c *Client) AppendEvent(runID string, epoch int64, ev server.Event, durationMs int64) (server.Event, error) {
	var out server.Event
	_, err := c.do("POST", "/events", map[string]any{"run_id": runID, "epoch": epoch, "event": ev, "duration_ms": durationMs}, &out)
	return out, err
}

func (c *Client) ConsumeSignal(runID string, epoch int64, seq int, name string) (server.Event, bool, error) {
	var out server.Event
	ok, err := c.do("POST", "/consume", map[string]any{"run_id": runID, "epoch": epoch, "seq": seq, "name": name}, &out)
	return out, ok, err
}

func (c *Client) Park(runID string, epoch, wakeAt int64, waitSignal string) error {
	_, err := c.do("POST", "/park", map[string]any{"run_id": runID, "epoch": epoch, "wake_at": wakeAt, "wait_signal": waitSignal}, nil)
	return err
}

func (c *Client) Complete(runID string, epoch int64, result json.RawMessage, errMsg string) error {
	_, err := c.do("POST", "/complete", map[string]any{"run_id": runID, "epoch": epoch, "result": result, "error": errMsg}, nil)
	return err
}

func (c *Client) Signal(runID, name string, payload any) error {
	p, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = c.do("POST", "/signal", map[string]any{"run_id": runID, "name": name, "payload": json.RawMessage(p)}, nil)
	return err
}

func (c *Client) Get(runID string) (server.RunView, error) {
	var v server.RunView
	_, err := c.do("GET", "/runs/"+runID, nil, &v)
	return v, err
}

func (c *Client) Stats() (server.Stats, error) {
	var s server.Stats
	_, err := c.do("GET", "/stats", nil, &s)
	return s, err
}
