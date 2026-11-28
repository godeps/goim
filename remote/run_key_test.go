package remote

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestRunByRequestKeyNoCreateOrCrossPrincipalRead(t *testing.T) {
	f := newFixture(t)
	_, creds, _ := f.enroll("alice")
	ctx := context.Background()
	owner := Principal{"alice"}
	key := testKey("lost-dispatch-response")
	run := f.create("alice", creds, "lost-dispatch-response", "")
	stored := func(p Principal) Snapshot {
		t.Helper()
		st, err := f.service.store.Load(ctx, f.service.key(hash(p.ID)))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	before := stored(owner)
	f.service.options.AuthorizeRun = func(context.Context, Principal, CreateRunRequest) error { return errors.New("creation forbidden") }
	for range 2 {
		got, err := f.service.RunByRequestKey(ctx, owner, key)
		if err != nil || got != (RunKeyReceipt{ID: run.ID, DeviceID: run.DeviceID, Agent: run.Agent, Workspace: run.Workspace, State: StateQueued}) {
			t.Fatalf("original receipt: %+v %v", got, err)
		}
	}
	for _, tc := range []struct {
		p         Principal
		key, code string
	}{
		{owner, testKey("missing"), "not_found"},
		{Principal{"bob"}, key, "not_found"},
		{owner, "invalid", "invalid_request_key"},
	} {
		got, err := f.service.RunByRequestKey(ctx, tc.p, tc.key)
		wantCode(t, err, tc.code)
		if got != (RunKeyReceipt{}) {
			t.Fatal("error leaked receipt")
		}
	}
	after := stored(owner)
	if before.Version != after.Version || !bytes.Equal(before.Data, after.Data) || stored(Principal{"bob"}).Version != 0 {
		t.Fatal("lookup changed durable state or created another principal")
	}
	f.disabled.Store(true)
	_, err := f.service.RunByRequestKey(ctx, owner, key)
	wantCode(t, err, "principal_unavailable")
}

func TestRunByRequestKeyRetentionAndUnknown(t *testing.T) {
	f := newFixture(t)
	c, creds, _ := f.enroll("alice")
	ctx := context.Background()
	owner := Principal{"alice"}
	run := f.create("alice", creds, "retained-key", "")
	_ = mustPoll(t, c, "retained-key-claim")
	f.clock.add(40 * 24 * time.Hour)
	got, err := f.service.RunByRequestKey(ctx, owner, testKey("retained-key"))
	if err != nil || got.ID != run.ID || got.State != StateUnknown {
		t.Fatalf("retained unknown: %+v %v", got, err)
	}
	_, err = f.service.RunByRequestKey(ctx, owner, testKey("expired-absent"))
	wantCode(t, err, "request_expired")
	future, _ := newTimedID("rk1", f.clock.now().Add(6*time.Minute))
	_, err = f.service.RunByRequestKey(ctx, owner, future)
	wantCode(t, err, "request_from_future")
}

func TestRunByRequestKeyPrunedTerminalIsNotRecreated(t *testing.T) {
	f := newFixture(t)
	c, creds, _ := f.enroll("alice")
	ctx := context.Background()
	owner := Principal{"alice"}
	run := f.create("alice", creds, "pruned-key", "")
	_ = mustPoll(t, c, "pruned-key-claim")
	appendBatch(t, c, run, Event{Seq: 1, Type: EventStarted}, Event{Seq: 2, Type: EventCompleted})
	got, err := f.service.RunByRequestKey(ctx, owner, testKey("pruned-key"))
	if err != nil || got.ID != run.ID || got.State != StateSucceeded {
		t.Fatalf("terminal lookup: %+v %v", got, err)
	}
	f.clock.add(25 * time.Hour)
	_, err = f.service.Policy(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	got, err = f.service.RunByRequestKey(ctx, owner, testKey("pruned-key"))
	wantCode(t, err, "request_expired")
	if got != (RunKeyReceipt{}) {
		t.Fatal("expired receipt returned")
	}
	runs, err := f.service.Runs(ctx, owner)
	if err != nil || len(runs) != 0 {
		t.Fatalf("expired request recreated: %d %v", len(runs), err)
	}
}
