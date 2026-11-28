package remote

import (
	"context"
	"time"
)

// RunKeyReceipt contains only the original execution identity and current state.
// It deliberately excludes prompts, tool inputs, session IDs and credentials.
type RunKeyReceipt struct {
	ID        string
	DeviceID  string
	Agent     string
	Workspace string
	State     string
}

// RunByRequestKey resolves an existing run within the authenticated principal's
// durable idempotency index. It never creates or dispatches a run, even on a
// missing key. Like Run, it reconciles elapsed leases and retention on success.
// A missing or expired receipt is not proof that an execution never happened.
// This is a host-side API; callers must establish the principal independently.
func (s *Service) RunByRequestKey(ctx context.Context, p Principal, key string) (RunKeyReceipt, error) {
	var out RunKeyReceipt
	if err := validatePrincipal(p); err != nil {
		return out, err
	}
	if !bounded(key, 128) {
		return out, problem("invalid_request_key", 400)
	}
	issued, err := timedID(key, "rk1")
	if err != nil {
		return out, err
	}
	err = s.mutate(ctx, hash(p.ID), p.ID, func(st *state, now time.Time) error {
		id := st.Idempotency[key]
		if id == "" {
			if err := s.checkKeyTime(issued, now, "request_expired"); err != nil {
				return err
			}
			return problem("not_found", 404)
		}
		r, err := ownedRun(st, id)
		if err != nil || r.Key != key {
			return problem("state_corrupt", 500)
		}
		out = RunKeyReceipt{ID: r.Run.ID, DeviceID: r.Run.DeviceID, Agent: r.Run.Agent, Workspace: r.Run.Workspace, State: r.Run.State}
		return nil
	})
	if err != nil {
		return RunKeyReceipt{}, err
	}
	return out, nil
}
