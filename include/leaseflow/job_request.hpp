#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace leaseflow {

struct JobRequest {
    std::string job_type;
    std::string payload;
    int priority = 0;
    std::optional<int64_t> run_at_ms;
    std::optional<int> max_retries;
    std::optional<std::string> idempotency_key;
};

} // namespace leaseflow
