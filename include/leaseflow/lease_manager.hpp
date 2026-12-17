#pragma once

#include "leaseflow/job.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/retry_policy.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace leaseflow {

class LeaseManager {
public:
    LeaseManager(JobStore& store, std::chrono::milliseconds lease_duration);

    std::chrono::milliseconds lease_duration() const noexcept { return lease_duration_; }

    std::optional<Job> acquire_lease(
        const WorkerId& worker_id,
        std::optional<int64_t> now_override_ms = std::nullopt);

    bool heartbeat(
        const JobId& job_id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        std::optional<int64_t> now_override_ms = std::nullopt);

    bool release_on_success(
        const JobId& job_id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        std::optional<int64_t> now_override_ms = std::nullopt);

    FailureDecision release_on_failure(
        const JobId& job_id,
        const WorkerId& worker_id,
        int64_t lease_epoch,
        const std::string& error_message,
        const RetryPolicy& retry_policy,
        std::optional<int64_t> now_override_ms = std::nullopt);

private:
    JobStore& store_;
    std::chrono::milliseconds lease_duration_;
};

} // namespace leaseflow
