# Testing Strategy & Validation

## Test Harness

LeaseFlow uses a zero-dependency C++17 test harness (`tests/test_harness.hpp`, `tests/test_main.cpp`) integrated with CTest. Every test uses an isolated temporary SQLite database (`TempDbPath`) removed on teardown.

## Suites

| Suite | File | Coverage |
|---|---|---|
| `job_store` | `tests/test_job_store.cpp` | WAL mode, indexes, CRUD, validation errors, `SQLITE_BUSY` handling |
| `claiming` | `tests/test_claiming.cpp` | Priority/FIFO ordering, future `run_at` exclusion, 8-thread concurrent claim race |
| `leases` | `tests/test_leases.cpp` | Monotonic `lease_epoch`, heartbeat renewal, stale-worker rejection, expired completion/failure rejection, heartbeat vs. recovery race |
| `recovery` | `tests/test_recovery.cpp` | Crash recovery preserving `retry_count`, reaper idempotency, startup recovery, restart persistence |
| `retries` | `tests/test_retries.cpp` | Exponential backoff & overflow safety, retry vs. recovery separation, `DEAD` transition, unknown handler type, throwing handler |
| `idempotency` | `tests/test_idempotency.cpp` | SQL `NULL` absent keys, duplicate key returns existing ID, 8-thread concurrent duplicate submit |
| `cancellation` | `tests/test_cancellation.cpp` | Pending-only cancel rules, 60-iteration cancel vs. claim concurrency race |
| `scheduler` | `tests/test_scheduler.cpp` | Delayed execution timing, idle wakeup on submit and delayed retry, prompt idle shutdown |
| `worker_pool` | `tests/test_worker_pool.cpp` | Multi-worker parallel execution barrier, heartbeat extension past `lease_duration`, shutdown during active handler |

## Deterministic Synchronization

Concurrency tests synchronize via `std::mutex`, `std::condition_variable`, `std::atomic`, and bounded condition polling (`test::wait_until`) rather than relying on fragile blind sleeps.

## Running Tests

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

To run an individual suite:

```bash
./build/leaseflow_tests --suite leases
```
