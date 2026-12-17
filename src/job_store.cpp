#include "leaseflow/job_store.hpp"
#include "leaseflow/errors.hpp"
#include "sqlite_connection.hpp"

#include <atomic>
#include <iomanip>
#include <random>
#include <sstream>
#include <utility>

namespace leaseflow {

namespace {

constexpr const char* kSelectJobColumns =
    "SELECT id, job_type, payload, status, priority, created_at, run_at, updated_at, "
    "worker_id, lease_expires_at, lease_epoch, retry_count, max_retries, "
    "last_error, idempotency_key "
    "FROM jobs ";

Job read_job_row(const SqliteStatement& stmt) {
    Job job;
    job.id = stmt.column_text(0);
    job.job_type = stmt.column_text(1);
    job.payload = stmt.column_text(2);
    job.status = job_status_from_string(stmt.column_text(3));
    job.priority = stmt.column_int(4);
    job.created_at_ms = stmt.column_int64(5);
    job.run_at_ms = stmt.column_int64(6);
    job.updated_at_ms = stmt.column_int64(7);
    job.worker_id = stmt.column_optional_text(8);
    job.lease_expires_at_ms = stmt.column_optional_int64(9);
    job.lease_epoch = stmt.column_int64(10);
    job.retry_count = stmt.column_int(11);
    job.max_retries = stmt.column_int(12);
    job.last_error = stmt.column_optional_text(13);
    job.idempotency_key = stmt.column_optional_text(14);
    return job;
}

} // namespace

JobStore::JobStore(Config config)
    : config_(std::move(config)),
      db_(std::make_unique<SqliteConnection>()) {
    validate_config(config_);
}

JobStore::~JobStore() {
    close();
}

void JobStore::initialize() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (db_->is_open()) {
        return;
    }

    db_->open(config_.db_path, config_.sqlite_busy_timeout_ms);

    db_->exec(
        "CREATE TABLE IF NOT EXISTS jobs ("
        "    id TEXT PRIMARY KEY,"
        "    job_type TEXT NOT NULL,"
        "    payload TEXT NOT NULL,"
        "    status TEXT NOT NULL DEFAULT 'PENDING',"
        "    priority INTEGER NOT NULL DEFAULT 0,"
        "    created_at INTEGER NOT NULL,"
        "    run_at INTEGER NOT NULL,"
        "    updated_at INTEGER NOT NULL,"
        "    worker_id TEXT,"
        "    lease_expires_at INTEGER,"
        "    lease_epoch INTEGER NOT NULL DEFAULT 0,"
        "    retry_count INTEGER NOT NULL DEFAULT 0,"
        "    max_retries INTEGER NOT NULL DEFAULT 3,"
        "    last_error TEXT,"
        "    idempotency_key TEXT,"
        "    CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'DEAD', 'CANCELLED')),"
        "    CHECK (lease_epoch >= 0),"
        "    CHECK (retry_count >= 0),"
        "    CHECK (max_retries >= 0)"
        ");");

    db_->exec(
        "CREATE INDEX IF NOT EXISTS idx_jobs_pending "
        "ON jobs(status, run_at, priority, created_at);");

    db_->exec(
        "CREATE INDEX IF NOT EXISTS idx_jobs_lease "
        "ON jobs(status, lease_expires_at);");

    db_->exec(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency "
        "ON jobs(idempotency_key) "
        "WHERE idempotency_key IS NOT NULL;");
}

void JobStore::close() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (db_) {
        db_->close();
    }
}

bool JobStore::is_open() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return db_ && db_->is_open();
}

void JobStore::ensure_open_locked() const {
    if (!db_ || !db_->is_open()) {
        throw EngineStateError("JobStore is not initialized");
    }
}

JobId JobStore::generate_job_id() {
    static std::atomic<uint64_t> counter{0};
    thread_local std::mt19937_64 rng([] {
        std::random_device rd;
        return (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    }());

    const uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    const uint64_t rand_part = rng();
    const uint64_t time_part = static_cast<uint64_t>(now_epoch_ms());

    std::ostringstream oss;
    oss << "job-" << std::hex << std::setfill('0')
        << std::setw(12) << (time_part & 0xffffffffffffULL) << "-"
        << std::setw(8) << (seq & 0xffffffffULL) << "-"
        << std::setw(12) << (rand_part & 0xffffffffffffULL);
    return oss.str();
}

JobId JobStore::submit(const JobRequest& request, std::optional<int64_t> now_override_ms) {
    if (request.job_type.empty()) {
        throw ValidationError("job_type must not be empty");
    }
    const int max_retries = request.max_retries.value_or(config_.default_max_retries);
    if (max_retries < 0) {
        throw ValidationError("max_retries must be non-negative");
    }
    if (request.idempotency_key.has_value() && request.idempotency_key->empty()) {
        throw ValidationError(
            "idempotency_key must not be empty when provided; use std::nullopt when absent");
    }

    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());
    const int64_t run_at_ms = request.run_at_ms.value_or(now_ms);

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    if (request.idempotency_key.has_value()) {
        auto lookup = db_->prepare("SELECT id FROM jobs WHERE idempotency_key = ? LIMIT 1;");
        lookup.bind_text(1, *request.idempotency_key);
        if (lookup.step()) {
            JobId existing_id = lookup.column_text(0);
            txn.commit();
            return existing_id;
        }
    }

    const JobId new_id = generate_job_id();
    auto insert = db_->prepare(
        "INSERT INTO jobs ("
        "    id, job_type, payload, status, priority, "
        "    created_at, run_at, updated_at, "
        "    worker_id, lease_expires_at, lease_epoch, "
        "    retry_count, max_retries, last_error, idempotency_key"
        ") VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, NULL, NULL, 0, 0, ?, NULL, ?);");

    insert.bind_text(1, new_id);
    insert.bind_text(2, request.job_type);
    insert.bind_text(3, request.payload);
    insert.bind_int(4, request.priority);
    insert.bind_int64(5, now_ms);
    insert.bind_int64(6, run_at_ms);
    insert.bind_int64(7, now_ms);
    insert.bind_int(8, max_retries);
    insert.bind_optional_text(9, request.idempotency_key);

    insert.step();
    txn.commit();
    return new_id;
}

std::optional<Job> JobStore::get_job(const JobId& id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    auto stmt = db_->prepare(std::string(kSelectJobColumns) + "WHERE id = ? LIMIT 1;");
    stmt.bind_text(1, id);
    if (!stmt.step()) {
        return std::nullopt;
    }
    return read_job_row(stmt);
}

std::vector<Job> JobStore::list_jobs(JobStatus status) const {
    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    auto stmt = db_->prepare(
        std::string(kSelectJobColumns) +
        "WHERE status = ? ORDER BY created_at ASC, id ASC;");
    stmt.bind_text(1, to_string(status));

    std::vector<Job> jobs;
    while (stmt.step()) {
        jobs.push_back(read_job_row(stmt));
    }
    return jobs;
}

std::vector<Job> JobStore::list_all_jobs() const {
    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    auto stmt = db_->prepare(
        std::string(kSelectJobColumns) +
        "ORDER BY created_at ASC, id ASC;");

    std::vector<Job> jobs;
    while (stmt.step()) {
        jobs.push_back(read_job_row(stmt));
    }
    return jobs;
}

std::optional<Job> JobStore::claim_next_job(const WorkerId& worker_id,
                                          std::chrono::milliseconds lease_duration,
                                          std::optional<int64_t> now_override_ms) {
    if (worker_id.empty()) {
        throw ValidationError("worker_id must not be empty");
    }
    if (lease_duration.count() <= 0) {
        throw ValidationError("lease_duration must be positive");
    }

    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());
    const int64_t expires_at_ms = now_ms + lease_duration.count();

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto select_stmt = db_->prepare(
        std::string(kSelectJobColumns) +
        "WHERE status = 'PENDING' AND run_at <= ? "
        "ORDER BY priority DESC, run_at ASC, created_at ASC "
        "LIMIT 1;");
    select_stmt.bind_int64(1, now_ms);

    if (!select_stmt.step()) {
        txn.commit();
        return std::nullopt;
    }

    Job job = read_job_row(select_stmt);
    const int64_t next_epoch = job.lease_epoch + 1;

    auto update_stmt = db_->prepare(
        "UPDATE jobs "
        "SET status = 'RUNNING', "
        "    worker_id = ?, "
        "    lease_expires_at = ?, "
        "    lease_epoch = ?, "
        "    updated_at = ? "
        "WHERE id = ? "
        "  AND status = 'PENDING' "
        "  AND lease_epoch = ?;");
    update_stmt.bind_text(1, worker_id);
    update_stmt.bind_int64(2, expires_at_ms);
    update_stmt.bind_int64(3, next_epoch);
    update_stmt.bind_int64(4, now_ms);
    update_stmt.bind_text(5, job.id);
    update_stmt.bind_int64(6, job.lease_epoch);
    update_stmt.step();

    if (db_->changes() != 1) {
        throw DatabaseError("Atomic job claim failed to update exactly one row");
    }

    txn.commit();

    job.status = JobStatus::Running;
    job.worker_id = worker_id;
    job.lease_expires_at_ms = expires_at_ms;
    job.lease_epoch = next_epoch;
    job.updated_at_ms = now_ms;
    return job;
}

bool JobStore::renew_lease(const JobId& id,
                           const WorkerId& worker_id,
                           int64_t lease_epoch,
                           std::chrono::milliseconds lease_duration,
                           std::optional<int64_t> now_override_ms) {
    if (lease_duration.count() <= 0) {
        throw ValidationError("lease_duration must be positive");
    }

    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());
    const int64_t new_expires_at_ms = now_ms + lease_duration.count();

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto stmt = db_->prepare(
        "UPDATE jobs "
        "SET lease_expires_at = ?, "
        "    updated_at = ? "
        "WHERE id = ? "
        "  AND status = 'RUNNING' "
        "  AND worker_id = ? "
        "  AND lease_epoch = ? "
        "  AND lease_expires_at > ?;");
    stmt.bind_int64(1, new_expires_at_ms);
    stmt.bind_int64(2, now_ms);
    stmt.bind_text(3, id);
    stmt.bind_text(4, worker_id);
    stmt.bind_int64(5, lease_epoch);
    stmt.bind_int64(6, now_ms);
    stmt.step();

    const bool renewed = (db_->changes() == 1);
    txn.commit();
    return renewed;
}

bool JobStore::complete_job(const JobId& id,
                            const WorkerId& worker_id,
                            int64_t lease_epoch,
                            std::optional<int64_t> now_override_ms) {
    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto stmt = db_->prepare(
        "UPDATE jobs "
        "SET status = 'SUCCEEDED', "
        "    lease_expires_at = NULL, "
        "    updated_at = ? "
        "WHERE id = ? "
        "  AND status = 'RUNNING' "
        "  AND worker_id = ? "
        "  AND lease_epoch = ? "
        "  AND lease_expires_at > ?;");
    stmt.bind_int64(1, now_ms);
    stmt.bind_text(2, id);
    stmt.bind_text(3, worker_id);
    stmt.bind_int64(4, lease_epoch);
    stmt.bind_int64(5, now_ms);
    stmt.step();

    const bool completed = (db_->changes() == 1);
    txn.commit();
    return completed;
}

FailureDecision JobStore::fail_job(const JobId& id,
                                   const WorkerId& worker_id,
                                   int64_t lease_epoch,
                                   const std::string& error_message,
                                   const RetryPolicy& retry_policy,
                                   std::optional<int64_t> now_override_ms) {
    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto select_stmt = db_->prepare(
        "SELECT retry_count, max_retries "
        "FROM jobs "
        "WHERE id = ? "
        "  AND status = 'RUNNING' "
        "  AND worker_id = ? "
        "  AND lease_epoch = ? "
        "  AND lease_expires_at > ?;");
    select_stmt.bind_text(1, id);
    select_stmt.bind_text(2, worker_id);
    select_stmt.bind_int64(3, lease_epoch);
    select_stmt.bind_int64(4, now_ms);

    if (!select_stmt.step()) {
        txn.commit();
        return FailureDecision{};
    }

    const int current_retry_count = select_stmt.column_int(0);
    const int max_retries = select_stmt.column_int(1);
    const bool will_retry = retry_policy.should_retry(current_retry_count, max_retries);
    const int new_retry_count = current_retry_count + 1;
    const JobStatus next_status = will_retry ? JobStatus::Pending : JobStatus::Dead;
    const int64_t next_run_at_ms =
        will_retry ? (now_ms + retry_policy.calculate_backoff(current_retry_count).count()) : now_ms;

    auto update_stmt = db_->prepare(
        "UPDATE jobs "
        "SET status = ?, "
        "    retry_count = ?, "
        "    last_error = ?, "
        "    run_at = ?, "
        "    worker_id = NULL, "
        "    lease_expires_at = NULL, "
        "    updated_at = ? "
        "WHERE id = ? "
        "  AND status = 'RUNNING' "
        "  AND worker_id = ? "
        "  AND lease_epoch = ? "
        "  AND lease_expires_at > ?;");
    update_stmt.bind_text(1, to_string(next_status));
    update_stmt.bind_int(2, new_retry_count);
    update_stmt.bind_text(3, error_message);
    update_stmt.bind_int64(4, next_run_at_ms);
    update_stmt.bind_int64(5, now_ms);
    update_stmt.bind_text(6, id);
    update_stmt.bind_text(7, worker_id);
    update_stmt.bind_int64(8, lease_epoch);
    update_stmt.bind_int64(9, now_ms);
    update_stmt.step();

    if (db_->changes() != 1) {
        txn.commit();
        return FailureDecision{};
    }

    txn.commit();
    return FailureDecision{true, next_status, new_retry_count, next_run_at_ms};
}

bool JobStore::cancel_job(const JobId& id, std::optional<int64_t> now_override_ms) {
    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto stmt = db_->prepare(
        "UPDATE jobs "
        "SET status = 'CANCELLED', "
        "    updated_at = ? "
        "WHERE id = ? "
        "  AND status = 'PENDING';");
    stmt.bind_int64(1, now_ms);
    stmt.bind_text(2, id);
    stmt.step();

    const bool cancelled = (db_->changes() == 1);
    txn.commit();
    return cancelled;
}

std::size_t JobStore::recover_expired_leases(std::optional<int64_t> now_override_ms) {
    const int64_t now_ms = now_override_ms.value_or(now_epoch_ms());

    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    SqliteTransaction txn(*db_, TransactionMode::Immediate);

    auto stmt = db_->prepare(
        "UPDATE jobs "
        "SET status = 'PENDING', "
        "    worker_id = NULL, "
        "    lease_expires_at = NULL, "
        "    run_at = ?, "
        "    updated_at = ? "
        "WHERE status = 'RUNNING' "
        "  AND lease_expires_at IS NOT NULL "
        "  AND lease_expires_at <= ?;");
    stmt.bind_int64(1, now_ms);
    stmt.bind_int64(2, now_ms);
    stmt.bind_int64(3, now_ms);
    stmt.step();

    const std::size_t recovered = static_cast<std::size_t>(db_->changes());
    txn.commit();
    return recovered;
}

std::optional<int64_t> JobStore::get_earliest_pending_run_at() const {
    std::lock_guard<std::mutex> lock(mutex_);
    ensure_open_locked();

    auto stmt = db_->prepare("SELECT MIN(run_at) FROM jobs WHERE status = 'PENDING';");
    if (!stmt.step() || stmt.column_is_null(0)) {
        return std::nullopt;
    }
    return stmt.column_int64(0);
}

} // namespace leaseflow
