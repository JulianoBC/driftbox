# Driftbox — Go Transactional Outbox Sync Engine (Offline-First Edge -> Cloud)

> Repo: [github.com/JulianoBC/driftbox](https://github.com/JulianoBC/driftbox)

[![Go Tests](https://img.shields.io/badge/Go-1.24%2B-00ADD8?style=flat-square&logo=go)](#)
[![Pattern](https://img.shields.io/badge/Pattern-Transactional_Outbox_%2B_LWW_%2B_Tombstone-1e293b?style=flat-square)](#)

> **English Summary**: Production-extracted synchronization engine written in Go for **100% Offline-First** edge applications (SQLite WAL local node -> Cloud PostgreSQL). Solves concurrent duplicate dispatch, head-of-line queue blocking, stale out-of-order writes, and soft-delete resurrection.  
> **Contexto PT-BR**: Motor de sincronização extraído de arquitetura médica/clínica em produção (nó local em Go + SQLite WAL -> Neon PostgreSQL na nuvem), garantindo operação contínua mesmo sem internet e consistência eventual determinística.

---

## Architecture & Invariants

```mermaid
sequenceDiagram
    participant App as Local Edge App (SQLite WAL)
    participant Outbox as OutboxStore (Go Worker)
    participant Cloud as Cloud Target (PostgreSQL)

    App->>Outbox: Commit Data + Enqueue(PENDING) atomically
    Outbox->>Outbox: ClaimPendingBatch(PENDING -> PROCESSING)
    alt Transient Network Failure
        Outbox->>Outbox: Attempts++ & Exponential Backoff (2^n s)
    else Exceeds MaxAttempts
        Outbox->>Outbox: Move to DEAD_LETTER (Queue stays unblocked)
    else Upstream Reachable
        Outbox->>Cloud: ApplyMutation(UpdatedAt, Op)
        Cloud->>Cloud: Check Tombstone (DeletedAt != nil) & LWW (UpdatedAt)
        Cloud-->>Outbox: ACK -> Mark SYNCED
    end
```

### Production Guarantees Solved
1. **Atomic Batch Claim (`PENDING -> PROCESSING`)**: Prevents multiple concurrent workers from dispatching the same event twice.
2. **Exponential Backoff & Dead-Letter Queue (DLQ)**: Poison events hitting `maxAttempts` transition to `DEAD_LETTER` so healthy patient/billing records are never blocked behind a failing event.
3. **Last-Write-Wins (LWW) Conflict Resolution**: Mutations carrying an `UpdatedAt` older than the cloud record are deterministically rejected.
4. **Tombstone Protection (Anti-Resurrection)**: Once an entity is soft-deleted (`DeletedAt != nil`), delayed offline `UPSERT` events from disconnected clients cannot resurrect it.

---

## Running the Test Suite

```bash
go test -v ./...
```

Test coverage (`outbox_test.go`):
- `TestAtomicClaimPreventsDuplicateDispatch` — 2 concurrent workers racing over 10 events with zero duplicate dispatches.
- `TestDeadLetterTransitionAfterMaxAttempts` — poison event isolation (`DEAD_LETTER`) without stalling healthy items.
- `TestLWWConflictResolutionIgnoresStaleUpdate` — rejection of out-of-order stale updates.
- `TestTombstonePreventsResurrection` — strict enforcement of soft-delete tombstones against late edits.
