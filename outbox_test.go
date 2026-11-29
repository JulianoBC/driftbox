package outbox

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAtomicClaimPreventsDuplicateDispatch(t *testing.T) {
	store := NewOutboxStore(3)
	base := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)

	for i := 1; i <= 10; i++ {
		store.Enqueue(OutboxEvent{
			ID:          string(rune('A' + i - 1)),
			EntityID:    "paciente-1",
			Operation:   OpUpsert,
			UpdatedAt:   base.Add(time.Duration(i) * time.Second),
			NextRetryAt: base.Add(-time.Second),
		})
	}

	var dispatched atomic.Int32
	var seen sync.Map

	sender := func(_ context.Context, evt OutboxEvent) error {
		if _, loaded := seen.LoadOrStore(evt.ID, true); loaded {
			t.Errorf("duplicate dispatch detected for event %s", evt.ID)
		}
		dispatched.Add(1)
		return nil
	}

	var wg sync.WaitGroup
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = store.ProcessBatch(context.Background(), base, 5, sender)
			_ = store.ProcessBatch(context.Background(), base, 5, sender)
		}()
	}
	wg.Wait()

	if got := dispatched.Load(); got != 10 {
		t.Fatalf("expected exactly 10 unique dispatches, got %d", got)
	}
}

func TestDeadLetterTransitionAfterMaxAttempts(t *testing.T) {
	store := NewOutboxStore(2)
	now := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)

	store.Enqueue(OutboxEvent{
		ID:          "evt-poison",
		EntityID:    "doc-1",
		Operation:   OpUpsert,
		UpdatedAt:   now,
		NextRetryAt: now.Add(-time.Second),
	})
	store.Enqueue(OutboxEvent{
		ID:          "evt-healthy",
		EntityID:    "doc-2",
		Operation:   OpUpsert,
		UpdatedAt:   now,
		NextRetryAt: now.Add(-time.Second),
	})

	failingSender := func(_ context.Context, evt OutboxEvent) error {
		if evt.ID == "evt-poison" {
			return errors.New("500 internal server error")
		}
		return nil
	}

	// Attempt 1
	_ = store.ProcessBatch(context.Background(), now, 10, failingSender)
	poison, _ := store.GetEvent("evt-poison")
	if poison.Status != StatusPending || poison.Attempts != 1 {
		t.Fatalf("expected PENDING with 1 attempt, got %s (%d)", poison.Status, poison.Attempts)
	}
	healthy, _ := store.GetEvent("evt-healthy")
	if healthy.Status != StatusSynced {
		t.Fatalf("expected evt-healthy to be SYNCED despite poison event, got %s", healthy.Status)
	}

	// Attempt 2 (must cross MaxAttempts=2 -> DEAD_LETTER)
	_ = store.ProcessBatch(context.Background(), poison.NextRetryAt.Add(time.Second), 10, failingSender)
	poisonAfter, _ := store.GetEvent("evt-poison")
	if poisonAfter.Status != StatusDeadLetter {
		t.Fatalf("expected DEAD_LETTER after hitting MaxAttempts, got %s", poisonAfter.Status)
	}
}

func TestLWWConflictResolutionIgnoresStaleUpdate(t *testing.T) {
	cloud := NewCloudTarget()
	tNew := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	tOld := tNew.Add(-10 * time.Minute)

	cloud.ApplyMutation(OutboxEvent{
		ID:        "evt-new",
		EntityID:  "pac-42",
		Operation: OpUpsert,
		Payload:   "Nome Atualizado",
		UpdatedAt: tNew,
	})

	applied := cloud.ApplyMutation(OutboxEvent{
		ID:        "evt-stale",
		EntityID:  "pac-42",
		Operation: OpUpsert,
		Payload:   "Nome Antigo Offline",
		UpdatedAt: tOld,
	})

	if applied {
		t.Fatal("expected stale mutation to be rejected by LWW rule")
	}
	rec, _ := cloud.Get("pac-42")
	if rec.Payload != "Nome Atualizado" {
		t.Fatalf("expected latest payload preserved, got %q", rec.Payload)
	}
}

func TestTombstonePreventsResurrection(t *testing.T) {
	cloud := NewCloudTarget()
	tCreate := time.Date(2026, 11, 15, 9, 0, 0, 0, time.UTC)
	tDelete := tCreate.Add(1 * time.Hour)
	tLateOfflineEdit := tCreate.Add(2 * time.Hour)

	cloud.ApplyMutation(OutboxEvent{
		ID:        "evt-1",
		EntityID:  "pac-99",
		Operation: OpUpsert,
		Payload:   "Ativo",
		UpdatedAt: tCreate,
	})
	cloud.ApplyMutation(OutboxEvent{
		ID:        "evt-2",
		EntityID:  "pac-99",
		Operation: OpDelete,
		UpdatedAt: tDelete,
	})

	resurrected := cloud.ApplyMutation(OutboxEvent{
		ID:        "evt-3",
		EntityID:  "pac-99",
		Operation: OpUpsert,
		Payload:   "Editado Offline Apos Exclusao",
		UpdatedAt: tLateOfflineEdit,
	})

	if resurrected {
		t.Fatal("tombstone violated: deleted record must never be resurrected by upsert")
	}
	rec, _ := cloud.Get("pac-99")
	if rec.DeletedAt == nil {
		t.Fatal("expected DeletedAt tombstone to remain intact")
	}
}
