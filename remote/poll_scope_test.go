package remote

import (
	"context"
	"sync"
	"testing"
)

func TestPollForRunExactScope(t *testing.T) {
	f := newFixture(t)
	client, a, _ := f.enroll("alice")
	_, b, _ := f.enroll("alice")
	_, foreign, _ := f.enroll("bob")
	ctx := context.Background()
	owner := Principal{"alice"}
	old := f.create("alice", a, "older-queue", "")
	selected := f.create("alice", a, "selected-queue", "")
	otherDevice := f.create("alice", b, "other-device", "")
	otherPrincipal := f.create("bob", foreign, "foreign-queue", "")
	claim := PollRequest{ID: testPoll("exact-selected")}
	reject := func(p Principal, creds Credentials, req PollRequest, run, code string) {
		t.Helper()
		got, err := f.service.PollForRun(ctx, p, creds.Token, req, run)
		wantCode(t, err, code)
		if got.Assignment != nil {
			t.Fatal("rejected claim disclosed assignment")
		}
	}
	reject(owner, a, claim, "", "invalid_run")
	reject(owner, foreign, claim, otherPrincipal.ID, "unauthorized")
	reject(owner, a, claim, otherPrincipal.ID, "not_found")
	reject(owner, a, claim, otherDevice.ID, "not_found")

	// Concurrent identical requests can only return the exact same assignment.
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			got, err := f.service.PollForRun(ctx, owner, a.Token, claim, selected.ID)
			if err != nil || got.Assignment == nil || got.Assignment.Run.ID != selected.ID || !got.Assignment.New {
				t.Errorf("exact claim failed: %v", err)
			}
		})
	}
	wg.Wait()
	reject(owner, a, claim, old.ID, "claim_scope_conflict")
	reject(owner, a, PollRequest{ID: testPoll("different-claim")}, old.ID, "claim_scope_conflict")
	got, err := f.service.PollForRun(ctx, owner, a.Token, PollRequest{ID: testPoll("existing-selected")}, selected.ID)
	if err != nil || got.Assignment == nil || got.Assignment.Run.ID != selected.ID || got.Assignment.New {
		t.Fatal("existing exact assignment failed", err)
	}
	appendBatch(t, client, selected, Event{Seq: 1, Type: EventStarted}, Event{Seq: 2, Type: EventCompleted})
	reject(owner, a, PollRequest{ID: testPoll("new-after-terminal")}, selected.ID, "run_not_claimable")
	reject(owner, a, claim, old.ID, "claim_scope_conflict")

	// A rejected exact claim has not consumed the older queued run.
	still, err := f.service.Run(ctx, owner, old.ID)
	if err != nil || still.State != StateQueued {
		t.Fatal("unrelated queue changed", err)
	}
	// Generic personal protocol retains its original behavior.
	if run := mustPoll(t, client, "generic-older"); run.ID != old.ID {
		t.Fatal("generic poll no longer selects queued run")
	}
	if err := f.service.RevokeDevice(ctx, owner, a.DeviceID); err != nil {
		t.Fatal(err)
	}
	reject(owner, a, claim, selected.ID, "unauthorized")
}
