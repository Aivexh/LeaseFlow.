# LeaseFlow Architecture

## Overview

LeaseFlow is a single-process, multi-threaded, persistent job scheduling and execution engine written in C++17 and backed by SQLite 3 in WAL mode. It separates public lifecycle/API concerns (`LeaseFlow`), persistence (`JobStore`), lease lifecycle (`LeaseManager`), worker coordination (`Scheduler`), background expiration recovery (`LeaseReaper`), retry policy (`RetryPolicy`), handler dispatch (`HandlerRegistry`), and execution (`WorkerPool` / `Worker`).

## Component Responsibilities

### 1. `LeaseFlow` (`include/leaseflow/engine.hpp`, `src/engine.cpp`)
- Public entry point and lifecycle coordinator.
- Initializes `JobStore`, performs synchronous startup recovery before workers start, launches `LeaseReaper` and `WorkerPool`, and performs deterministic shutdown (`stop()`).
- Keeps `<sqlite3.h>` completely out of public headers.

### 2. `JobStore` (`include/leaseflow/job_store.hpp`, `src/job_store.cpp`)
- Sole owner of SQLite access via `SqliteConnection`, `SqliteStatement`, and `SqliteTransaction` (`src/sqlite_connection.hpp`, `src/sqlite_connection.cpp`).
- Serializes connection access under an internal `std::mutex` with short, explicit `BEGIN IMMEDIATE` transaction scopes.
- Enforces schema constraints, idempotency, priority-ordered atomic claims, conditional ownership updates, retry transitions, cancellation, and expired-lease recovery.

### 3. `LeaseManager` (`include/leaseflow/lease_manager.hpp`, `src/lease_manager.cpp`)
- Mediates lease acquisition, periodic lease renewal (heartbeats), and fenced completion/failure releases using the configured `lease_duration`.

### 4. `Scheduler` (`include/leaseflow/scheduler.hpp`, `src/scheduler.cpp`)
- Eliminates worker busy-polling by coordinating `std::condition_variable` waits.
- Uses a monotonic `generation_` counter read prior to database queries so concurrent submissions or recoveries between DB lookup and `wait()`/`wait_until()` never cause missed wakeups.
- Converts persisted `system_clock` `run_at` timestamps into local `steady_clock` deadlines for bounded `wait_until()` calls.

### 5. `WorkerPool` & `Worker` (`include/leaseflow/worker_pool.hpp`, `include/leaseflow/worker.hpp`)
- Manages a fixed pool of `std::thread` workers (`worker-1` ... `worker-N`).
- Each worker claims one job at a time, runs a scoped RAII `HeartbeatGuard` thread while executing the handler, stops and joins the heartbeat thread before reporting completion or failure, and catches handler exceptions safely.

### 6. `LeaseReaper` (`include/leaseflow/lease_reaper.hpp`, `src/lease_reaper.cpp`)
- Executes an immediate recovery sweep at startup (`run_once()`) and periodic sweeps on `reaper_interval`.
- Transitions expired `RUNNING` jobs back to `PENDING` without incrementing `retry_count` and notifies `Scheduler` when work is recovered.

### 7. `RetryPolicy` (`include/leaseflow/retry_policy.hpp`, `src/retry_policy.cpp`)
- Computes overflow-safe exponential backoff: `min(base_delay * 2^retry_count, max_backoff)`.
- Separates handler failure semantics (`retry_count` incremented) from crash/lease-expiry recovery (`retry_count` preserved).

### 8. `HandlerRegistry` (`include/leaseflow/job_handler.hpp`, `src/handlers.cpp`)
- Thread-safe map from `job_type` string to `JobHandler`.
- Registers built-in handlers: `PRINT_MESSAGE`, `SIMULATE_WORK`, `COMPUTE_SUM`, and `INTENTIONAL_FAILURE`.
