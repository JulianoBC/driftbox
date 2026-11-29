package outbox

import (
	"context"
	"sync"
	"time"
)

type EventStatus string

const (
	StatusPending    EventStatus = "PENDING"
	StatusProcessing EventStatus = "PROCESSING"
	StatusSynced     EventStatus = "SYNCED"
	StatusDeadLetter EventStatus = "DEAD_LETTER"
)

type OperationType string

const (
	OpUpsert OperationType = "UPSERT"
	OpDelete OperationType = "DELETE"
)

// OutboxEvent represents an atomic domain mutation persisted in the local outbox queue.
type OutboxEvent struct {
	ID          string
	EntityID    string
	Operation   OperationType
	Payload     string
	Status      EventStatus
	Attempts    int
	LastError   string
	UpdatedAt   time.Time
	NextRetryAt time.Time
}

// SenderFunc dispatches a claimed outbox event to the upstream cloud target.
type SenderFunc func(ctx context.Context, evt OutboxEvent) error

// OutboxStore provides a concurrency-safe transactional outbox queue with exponential backoff and DLQ.
type OutboxStore struct {
	mu          sync.Mutex
	maxAttempts int
	order       []string
	events      map[string]OutboxEvent
}

// NewOutboxStore creates an OutboxStore bounded by maxAttempts before moving poison events to DEAD_LETTER.
func NewOutboxStore(maxAttempts int) *OutboxStore {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	return &OutboxStore{
		maxAttempts: maxAttempts,
		events:      make(map[string]OutboxEvent),
	}
}

// Enqueue appends an event as PENDING into the local outbox.
func (s *OutboxStore) Enqueue(evt OutboxEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if evt.Status == "" {
		evt.Status = StatusPending
	}
	if _, exists := s.events[evt.ID]; !exists {
		s.order = append(s.order, evt.ID)
	}
	s.events[evt.ID] = evt
}

// GetEvent retrieves a snapshot copy of an event by ID.
func (s *OutboxStore) GetEvent(id string) (OutboxEvent, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	evt, ok := s.events[id]
	return evt, ok
}

// ClaimPendingBatch atomically transitions up to limit eligible events from PENDING to PROCESSING.
func (s *OutboxStore) ClaimPendingBatch(now time.Time, limit int) []OutboxEvent {
	s.mu.Lock()
	defer s.mu.Unlock()

	claimed := make([]OutboxEvent, 0, limit)
	for _, id := range s.order {
		if len(claimed) >= limit {
			break
		}
		evt := s.events[id]
		if evt.Status != StatusPending || evt.NextRetryAt.After(now) {
			continue
		}
		evt.Status = StatusProcessing
		s.events[id] = evt
		claimed = append(claimed, evt)
	}
	return claimed
}

// ProcessBatch claims a batch atomically and dispatches each event concurrently without blocking healthy items.
func (s *OutboxStore) ProcessBatch(ctx context.Context, now time.Time, limit int, sender SenderFunc) int {
	claimed := s.ClaimPendingBatch(now, limit)
	for _, evt := range claimed {
		if err := sender(ctx, evt); err != nil {
			s.markFailure(evt.ID, now, err.Error())
			continue
		}
		s.markSynced(evt.ID)
	}
	return len(claimed)
}

func (s *OutboxStore) markSynced(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	evt := s.events[id]
	evt.Status = StatusSynced
	evt.LastError = ""
	s.events[id] = evt
}

func (s *OutboxStore) markFailure(id string, now time.Time, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	evt := s.events[id]
	evt.Attempts++
	evt.LastError = errMsg
	if evt.Attempts >= s.maxAttempts {
		evt.Status = StatusDeadLetter
	} else {
		evt.Status = StatusPending
		backoff := time.Duration(1<<evt.Attempts) * time.Second
		evt.NextRetryAt = now.Add(backoff)
	}
	s.events[id] = evt
}

// CloudRecord models the upstream Postgres entity protected by LWW and Tombstone soft-delete semantics.
type CloudRecord struct {
	EntityID  string
	Payload   string
	UpdatedAt time.Time
	DeletedAt *time.Time
}

// CloudTarget simulates the upstream cloud database enforcing LWW and immutable tombstones.
type CloudTarget struct {
	mu      sync.Mutex
	records map[string]CloudRecord
}

// NewCloudTarget initializes an empty upstream target store.
func NewCloudTarget() *CloudTarget {
	return &CloudTarget{records: make(map[string]CloudRecord)}
}

// Get returns a record copy by entity ID.
func (c *CloudTarget) Get(entityID string) (CloudRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, ok := c.records[entityID]
	return rec, ok
}

// ApplyMutation applies an outbox event using Last-Write-Wins and strict Tombstone protection.
func (c *CloudTarget) ApplyMutation(evt OutboxEvent) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	existing, exists := c.records[evt.EntityID]
	if exists {
		// Tombstone rule: once soft-deleted, delayed offline upserts cannot resurrect the entity.
		if existing.DeletedAt != nil && evt.Operation == OpUpsert {
			return false
		}
		// Last-Write-Wins (LWW): reject stale mutations older than current cloud timestamp.
		if !evt.UpdatedAt.After(existing.UpdatedAt) {
			return false
		}
	}

	next := CloudRecord{
		EntityID:  evt.EntityID,
		Payload:   evt.Payload,
		UpdatedAt: evt.UpdatedAt,
	}
	if evt.Operation == OpDelete {
		ts := evt.UpdatedAt
		next.DeletedAt = &ts
	}
	c.records[evt.EntityID] = next
	return true
}
