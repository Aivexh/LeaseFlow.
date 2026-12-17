# LeaseFlow

**LeaseFlow** is a persistent, concurrent job scheduling and execution engine built in modern **C++17** and backed by **SQLite 3** (WAL mode). It provides reliable multi-worker execution for single-process applications without requiring external message brokers or distributed coordination infrastructure.

---

## 1. Engineering Problems Solved

Basic in-memory queues lose state on restart and fail under concurrency. LeaseFlow addresses core reliability problems in concurrent asynchronous job processing:

1. **Double Claiming:** Concurrent workers serialize job acquisition through SQLite `BEGIN IMMEDIATE` transactions.
2. **Worker Crashes & Hung Handlers:** Workers hold time-bounded leases rather than infinite locks; a background reaper (plus an immediate startup sweep) recovers expired `RUNNING` jobs.
3. **Stale Worker Overwrites (Split-Brain):** Every claim increments a monotonic `lease_epoch`. Heartbeats, completions, and failures validate `(id, status='RUNNING', worker_id, lease_epoch, lease_expires_at > now)` so stale workers are rejected at the database layer.
4. **Duplicate Submissions:** Optional `idempotency_key` values are enforced via a SQLite partial `UNIQUE` index (`WHERE idempotency_key IS NOT NULL`), while absent keys are stored as SQL `NULL`.
5. **Handler Failures vs. Crashes:** Handler failures increment `retry_count`, record `last_error`, apply capped exponential backoff, and transition exhausted jobs to `DEAD`. Lease expiration recovery returns jobs to `PENDING` without consuming retry budget.
6. **Claim vs. Cancel Races:** Cancellation executes a conditional `UPDATE ... WHERE id = ? AND status = 'PENDING'` serialized with `BEGIN IMMEDIATE` claiming, guaranteeing a single winner.
7. **Restart-Safe Delayed Scheduling:** Persisted timestamps use `std::chrono::system_clock` Unix epoch milliseconds (`int64_t`), while in-process waiting converts remaining durations to `std::chrono::steady_clock` deadlines for `std::condition_variable::wait_until`.

---

## 2. Key Features

- **Persistent SQLite WAL storage** with RAII connection, prepared statement, and transaction wrappers.
- **Atomic priority-ordered claiming** (`priority DESC, run_at ASC, created_at ASC`).
- **Monotonic `lease_epoch` fencing** across heartbeats, completion, and failure transitions.
- **Independent per-job heartbeat thread** (`HeartbeatGuard`) during handler execution so long-running handlers do not starve lease renewal.
- **Startup recovery & periodic `LeaseReaper`** for abandoned `RUNNING` jobs.
- **Capped exponential retry backoff** with overflow protection and `DEAD` terminal state.
- **Delayed scheduling & lost-wakeup-free condition-variable coordination** (no busy polling).
- **Database-enforced optional idempotency** and **atomic `PENDING`-only cancellation**.
- **Built-in & extensible `HandlerRegistry`** (`PRINT_MESSAGE`, `SIMULATE_WORK`, `COMPUTE_SUM`, `INTENTIONAL_FAILURE`).
- **Graceful shutdown** joining all reaper, worker, and heartbeat threads cleanly.

---

## 3. Architecture & Modules

```text
Application ──► LeaseFlow (engine.hpp)
                   │
                   ├──► JobStore (job_store.hpp) ──► SqliteConnection (WAL)
                   ├──► LeaseManager (lease_manager.hpp)
                   ├──► Scheduler (scheduler.hpp, condition_variable)
                   ├──► LeaseReaper (lease_reaper.hpp, startup + periodic sweep)
                   ├──► WorkerPool / Worker (worker_pool.hpp, worker.hpp + HeartbeatGuard)
                   ├──► RetryPolicy (retry_policy.hpp)
                   └──► HandlerRegistry (job_handler.hpp)
```

For deeper technical details, see:
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/DATABASE_SCHEMA.md](docs/DATABASE_SCHEMA.md)
- [docs/CONCURRENCY.md](docs/CONCURRENCY.md)
- [docs/FAILURE_RECOVERY.md](docs/FAILURE_RECOVERY.md)
- [docs/TESTING.md](docs/TESTING.md)

---

## 4. Technology Stack

- **Language:** C++17 (`std::thread`, `std::mutex`, `std::condition_variable`, `std::atomic`, `std::chrono`)
- **Database:** SQLite 3 (WAL mode, `synchronous = NORMAL`, `busy_timeout = 5000`, `SQLITE_OPEN_FULLMUTEX`)
- **Build & Test:** CMake (3.16+) and CTest with a zero-dependency C++17 test harness

---

## 5. Job Lifecycle

```text
SUBMIT ──► PENDING ──(atomic claim)──► RUNNING
              ▲  │                     /  │  \
              │  │(cancel)            /   │   \
              │  ▼                   v    │    v
              │ CANCELLED      SUCCEEDED  │   DEAD
              │                           │
              └──(retry w/ backoff or lease recovery)──┘
```

- **Terminal states:** `SUCCEEDED`, `DEAD`, `CANCELLED` (never transition back to active states).
- **Retry limit:** `max_retries` is the number of additional attempts after the initial attempt (e.g., `max_retries = 3` allows up to 4 total handler executions).

---

## 6. Installation & Build Instructions

### Prerequisites
- C++17 compiler (MSVC 2022, GCC 8+, or Clang 7+)
- CMake 3.16+
- SQLite3 development library (`find_package(SQLite3)`), or the bundled SQLite3 amalgamation in `third_party/sqlite3/`

### Standard Build & Test

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

*(On Windows with Visual Studio Build Tools, run from a Visual Studio Developer command prompt or configure with Ninja/MSVC toolchain.)*

### ThreadSanitizer Build (Linux / macOS with Clang or GCC)

```bash
cmake -S . -B build-tsan -DLEASEFLOW_ENABLE_TSAN=ON
cmake --build build-tsan -j
ctest --test-dir build-tsan --output-on-failure
```

*(Note: ThreadSanitizer is not supported by MSVC on Windows.)*

---

## 7. Running the CLI & Examples

### Built-in Demo
Runs all core capabilities end-to-end (concurrent workers, delayed jobs, cancellation, retries, dead-lettering, idempotency, crash recovery, and restart persistence):

```bash
./build/leaseflow demo
```

### Individual CLI Commands

```bash
# Submit a job (immediate or delayed)
./build/leaseflow submit --type PRINT_MESSAGE --payload "Hello LeaseFlow" --priority 10 --idempotency-key msg-1
./build/leaseflow submit --type COMPUTE_SUM --payload "10 20 30" --delay-ms 1000

# Inspect jobs
./build/leaseflow status
./build/leaseflow status --status PENDING
./build/leaseflow status --id <job_id>

# Cancel a pending job
./build/leaseflow cancel --id <job_id>

# Run workers for a bounded duration
./build/leaseflow workers --workers 4 --duration-ms 3000
```

### Example Executables

```bash
./build/basic_example
./build/retry_example
```

---

## 8. C++ API Quick Start

```cpp
#include "leaseflow/engine.hpp"

leaseflow::Config config;
config.db_path = "app.db";
config.worker_count = 4;

leaseflow::LeaseFlow engine(config);
engine.register_handler("EMAIL_SEND", [](const std::string& payload, const leaseflow::JobContext& ctx) {
    if (ctx.is_lease_lost()) {
        return leaseflow::HandlerResult::fail("Lease lost");
    }
    return leaseflow::HandlerResult::ok();
});

engine.start();
auto id = engine.submit({"EMAIL_SEND", "user@example.com", 5, std::nullopt, 3, "welcome-42"});
engine.stop();
```

---

## 9. Current Limitations & Future Work

### Current Limitations
- Single-process, single-node execution only (no distributed worker coordination over network RPC).
- Running jobs cannot be forcibly preempted mid-handler unless the handler cooperatively polls `JobContext::is_stopping()` or `JobContext::is_lease_lost()`.
- `WorkerPool::stop()` joins active worker threads cleanly; therefore, a handler that blocks indefinitely will block `stop()` until it returns.
- Exactly-once external side effects are not guaranteed across crash boundaries (handlers should be idempotent).

### Potential Future Improvements
- Cooperative cancellation tokens for `RUNNING` jobs.
- Dead-letter queue (DLQ) replay / manual requeue API.
- Job result payload persistence and structured metrics hooks.
- Cron / recurring job templates built on top of `run_at` scheduling.
