#pragma once

#include "leaseflow/config.hpp"
#include "leaseflow/job.hpp"
#include "leaseflow/job_request.hpp"
#include "leaseflow/job_status.hpp"
#include "leaseflow/retry_policy.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace leaseflow {

class SqliteConnection;

struct FailureDecision {
    bool accepted = false;
    JobStatus new_status = JobStatus::Running;
    int new_retry_count = 0;
    int64_t next_run_at_ms = 0;
};

class JobStore {
public:
    explicit JobStore(Config config);
    ~JobStore();

    JobStore(const JobStore&) = delete;
    JobStore& operator=(const JobStore&) = delete;

    void initialize();
    void close();
    bool is_open() const;

    JobId submit(const JobRequest& request, std::optional<int64_t> now_override_ms = std::nullopt);

    std::optional<Job> get_job(const JobId& id) const;
    std::vector<Job> list_jobs(JobStatus status) const;
    std::vector<Job> list_all_jobs() const;

    std::optional<Job> claim_next_job(
        const WorkerId& worker_id,
        std::chrono::milliseconds lease_duration,
        std::optional<int64_t> now_override_ms = std::nullopt);

    bool renew_lease(
        const JobId& id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        std::chrono::milliseconds lease_duration,
        std::optional<int64_t> now_override_ms = std::nullopt);

    bool complete_job(
        const JobId& id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        std::optional<int64_t> now_override_ms = std::nullopt);

    FailureDecision fail_job(
        const JobId& id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        const std::string& error_message,
        const RetryPolicy& retry_policy,
        std::optional<int64_t> now_override_ms = std::nullopt);

    bool cancel_job(const JobId& id, std::optional<int64_t> now_override_ms = std::nullopt);

    std::size_t recover_expired_leases(std::optional<int64_t> now_override_ms = std::nullopt);

    std::optional<int64_t> get_earliest_pending_run_at() const;

private:
    static JobId generate_job_id();
    void ensure_open_locked() const;

    Config config_;
    mutable std::mutex mutex_;
    std::unique_ptr<SqliteConnection> db_;
};

} // namespace leaseflow
