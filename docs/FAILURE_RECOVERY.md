# Failure Handling & Crash Recovery

## Separation of Handler Failures vs. Worker Crashes

LeaseFlow treats handler execution failures and expired worker leases as distinct failure modes:

| Event | `status` transition | `retry_count` | `lease_epoch` | `run_at` |
|---|---|---|---|---|
| Handler fails (`retry_count < max_retries`) | `RUNNING -> PENDING` | Incremented (`+1`) | Unchanged until next claim | `now + backoff` |
| Handler fails (`retry_count >= max_retries`) | `RUNNING -> DEAD` | Incremented (`+1`) | Unchanged | `now` |
| Lease expires (worker crash/stall) | `RUNNING -> PENDING` | Preserved (unchanged) | Preserved (next claim increments) | `now` |

With `max_retries = 3`, a job gets 1 initial attempt (`retry_count = 0`) plus 3 retries (`retry_count = 1, 2, 3`). On the 4th handler failure, `retry_count` becomes `4` and the job transitions to `DEAD`.

## Exponential Backoff

When retries remain, `RetryPolicy::calculate_backoff(current_retry_count)` computes:

```text
delay = min(base_delay * 2^current_retry_count, max_backoff)
```

Multiplication stops early as soon as `delay` would exceed `max_backoff / 2`, preventing signed 64-bit integer overflow for large `retry_count` values.

## Periodic & Startup Lease Recovery

1. **Startup Recovery:** `LeaseFlow::start()` executes `LeaseReaper::run_once()` synchronously before launching workers, immediately moving abandoned `RUNNING` jobs whose `lease_expires_at <= now_ms` back to `PENDING`.
2. **Periodic Reaper:** `LeaseReaper` runs every `reaper_interval` and invokes `recover_expired_leases()`.
3. **Unexpired Leases Protected:** `RUNNING` jobs whose `lease_expires_at > now_ms` remain untouched.
4. **Idempotency:** Repeating recovery sweeps has no effect once expired rows are transitioned to `PENDING`.

## Cancellation & Shutdown

- **Atomic Cancellation:** `UPDATE jobs SET status = 'CANCELLED', updated_at = ? WHERE id = ? AND status = 'PENDING';` serialized against `BEGIN IMMEDIATE` claiming ensures a race between `cancel()` and `claim_next_job()` has a single deterministic winner.
- **Graceful Shutdown:** `LeaseFlow::stop()` sets stop flags, wakes idle workers via `Scheduler::request_stop()`, joins the reaper thread, and joins all worker threads (and their scoped heartbeat threads). Handlers can observe `JobContext::is_stopping()` to abort cooperative work without falsely returning `HandlerResult::ok()`.
