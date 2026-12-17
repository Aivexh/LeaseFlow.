#pragma once

#include "leaseflow/job_status.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace leaseflow {

using JobId = std::string;
using WorkerId = std::string;

struct Job {
    JobId id;
    std::string job_type;
    std::string payload;
    JobStatus status = JobStatus::Pending;
    int priority = 0;

    int64_t created_at_ms = 0;
    int64_t run_at_ms = 0;
    int64_t updated_at_ms = 0;

    std::optional<WorkerId> worker_id;
    std::optional<int64_t> lease_expires_at_ms;
    int64_t lease_epoch = 0;

    int retry_count = 0;
    int max_retries = 3;

    std::optional<std::string> last_error;
    std::optional<std::string> idempotency_key;
};

} // namespace leaseflow
