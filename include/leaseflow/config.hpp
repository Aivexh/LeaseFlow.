#pragma once

#include "leaseflow/errors.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

namespace leaseflow {

struct Config {
    std::string db_path = "leaseflow.db";
    std::size_t worker_count = 4;
    std::chrono::milliseconds lease_duration{5000};
    std::chrono::milliseconds heartbeat_interval{1000};
    std::chrono::milliseconds reaper_interval{1000};
    std::chrono::milliseconds base_retry_delay{500};
    std::chrono::milliseconds max_retry_backoff{30000};
    int default_max_retries = 3;
    int sqlite_busy_timeout_ms = 5000;
};

inline int64_t now_epoch_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// Convert a persisted system_clock Unix-epoch deadline into a local
// steady_clock deadline by measuring remaining duration first.
inline std::chrono::steady_clock::time_point to_steady_deadline(int64_t target_epoch_ms) {
    constexpr int64_t kMaxWaitSliceMs = 3600LL * 1000LL; // 1 hour cap to prevent steady_clock overflow
    const int64_t now_ms = now_epoch_ms();
    const auto now_steady = std::chrono::steady_clock::now();
    const int64_t remaining_ms = target_epoch_ms - now_ms;
    if (remaining_ms <= 0) {
        return now_steady;
    }
    const int64_t bounded_ms = std::min(remaining_ms, kMaxWaitSliceMs);
    return now_steady + std::chrono::milliseconds(bounded_ms);
}

inline void validate_config(const Config& config) {
    if (config.db_path.empty()) {
        throw ValidationError("db_path must not be empty");
    }
    if (config.worker_count == 0) {
        throw ValidationError("worker_count must be at least 1");
    }
    if (config.lease_duration.count() <= 0) {
        throw ValidationError("lease_duration must be positive");
    }
    if (config.heartbeat_interval.count() <= 0) {
        throw ValidationError("heartbeat_interval must be positive");
    }
    if (config.reaper_interval.count() <= 0) {
        throw ValidationError("reaper_interval must be positive");
    }
    if (config.base_retry_delay.count() < 0) {
        throw ValidationError("base_retry_delay must be non-negative");
    }
    if (config.max_retry_backoff.count() < 0) {
        throw ValidationError("max_retry_backoff must be non-negative");
    }
    if (config.default_max_retries < 0) {
        throw ValidationError("default_max_retries must be non-negative");
    }
    if (config.sqlite_busy_timeout_ms < 0) {
        throw ValidationError("sqlite_busy_timeout_ms must be non-negative");
    }
}

} // namespace leaseflow
