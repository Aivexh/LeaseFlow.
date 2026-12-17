# Database Schema & SQLite Design

## SQLite Connection Configuration

Every `SqliteConnection::open()` call configures:

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
```

and sets `sqlite3_busy_timeout(db, config.sqlite_busy_timeout_ms)` (default `5000` ms). Connections are opened with `SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX` and wrapped in RAII classes (`SqliteConnection`, `SqliteStatement`, `SqliteTransaction`).

## `jobs` Table

```sql
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    job_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    priority INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    run_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    worker_id TEXT,
    lease_expires_at INTEGER,
    lease_epoch INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    last_error TEXT,
    idempotency_key TEXT,
    CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
    CHECK (lease_epoch >= 0),
    CHECK (retry_count >= 0),
    CHECK (max_retries >= 0)
);
```

## Indexes

1. **Pending eligibility & priority ordering:**
   ```sql
   CREATE INDEX IF NOT EXISTS idx_jobs_pending
   ON jobs(status, run_at, priority, created_at);
   ```
2. **Lease expiration recovery:**
   ```sql
   CREATE INDEX IF NOT EXISTS idx_jobs_lease
   ON jobs(status, lease_expires_at);
   ```
3. **Optional database-enforced idempotency:**
   ```sql
   CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency
   ON jobs(idempotency_key)
   WHERE idempotency_key IS NOT NULL;
   ```

Absent idempotency keys are bound via `sqlite3_bind_null` as SQL `NULL` (empty strings are rejected by validation), allowing arbitrarily many non-idempotent jobs while strictly guaranteeing uniqueness for any non-NULL key.

## Persisted Timestamp Contract

All persisted timestamps (`created_at`, `run_at`, `updated_at`, `lease_expires_at`) are stored as signed 64-bit Unix epoch milliseconds (`int64_t`) sourced from `std::chrono::system_clock`. Monotonic `std::chrono::steady_clock` values are never persisted.
