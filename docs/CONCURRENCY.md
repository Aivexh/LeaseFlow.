# Concurrency Model & Fencing

## Atomic Job Claiming

Workers claim jobs inside an explicit `BEGIN IMMEDIATE;` transaction in `JobStore::claim_next_job`:

1. Select the highest-priority eligible job:
   ```sql
   WHERE status = 'PENDING' AND run_at <= ?
   ORDER BY priority DESC, run_at ASC, created_at ASC
   LIMIT 1
   ```
2. Atomically transition that row to `RUNNING`, assign `worker_id`, set `lease_expires_at = now_ms + lease_duration_ms`, and increment `lease_epoch = lease_epoch + 1`:
   ```sql
   UPDATE jobs
   SET status = 'RUNNING', worker_id = ?, lease_expires_at = ?, lease_epoch = ?, updated_at = ?
   WHERE id = ? AND status = 'PENDING' AND lease_epoch = ?;
   ```
3. Assert `sqlite3_changes(db) == 1` and commit.

Because `BEGIN IMMEDIATE` acquires SQLite's write lock up front, concurrent claiming threads serialize cleanly and can never claim the same job.

## Monotonic `lease_epoch` Fencing

Each claim increments `lease_epoch` (`0 -> 1 -> 2 -> ...`). Lease recovery preserves `lease_epoch` rather than resetting it; the next reclaim increments it further.

Every ownership-sensitive operation (`renew_lease`, `complete_job`, `fail_job`) includes the full fencing predicate:

```sql
WHERE id = ?
  AND status = 'RUNNING'
  AND worker_id = ?
  AND lease_epoch = ?
  AND lease_expires_at > ?
```

If `sqlite3_changes(db) != 1`, the update is rejected. This protects against:
- A stalled worker finishing after another worker reclaimed the job (epoch mismatch).
- A worker finishing after its lease expired even before the reaper runs (`lease_expires_at > now_ms` fails).
- A stale heartbeat attempting to extend an expired or reassigned lease.

## Heartbeat Thread Isolation

While executing a handler, `Worker::execute_job` runs an RAII `HeartbeatGuard` thread that wakes every `heartbeat_interval` via `std::condition_variable::wait_for`.
- If `renew_lease` returns `false`, `HeartbeatGuard` sets an atomic `lease_lost` flag and exits.
- Handlers can inspect `JobContext::is_lease_lost()`.
- `HeartbeatGuard::stop()` joins the heartbeat thread before `Worker::execute_job` issues `release_on_success` or `release_on_failure`, preventing self-races between heartbeats and terminal state transitions.

## Lost-Wakeup-Free Condition Variable Scheduling

`Scheduler::wait_and_claim` snapshots `generation_` under `Scheduler::mutex_` *before* querying SQLite (`acquire_lease` / `get_earliest_pending_run_at`). Any `submit()`, `LeaseReaper::run_once()`, or delayed retry requeue increments `generation_` under the same mutex and calls `cv_.notify_all()`. If `generation_ != seen_gen` by the time a worker re-acquires `Scheduler::mutex_`, the wait predicate returns immediately without sleeping.

## Locking Order & Safety

- `JobStore::mutex_` is held only for short SQLite statement/transaction execution, never across handler execution or condition-variable waits.
- `Scheduler::mutex_` is never held while executing SQLite queries.
- No detached threads are created anywhere in the codebase; all worker, reaper, and heartbeat threads are joined on stop/destruction.
