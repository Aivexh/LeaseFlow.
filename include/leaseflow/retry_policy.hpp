#pragma once

#include <chrono>

namespace leaseflow {

class RetryPolicy {
public:
    RetryPolicy(
        std::chrono::milliseconds base_delay = std::chrono::milliseconds(500),
        std::chrono::milliseconds max_backoff = std::chrono::milliseconds(30000));

    std::chrono::milliseconds base_delay() const noexcept { return base_delay_; }
    std::chrono::milliseconds max_backoff() const noexcept { return max_backoff_; }

    // Returns true if another retry is allowed after a failure when the job
    // currently has `current_retry_count` prior handler failures.
    bool should_retry(int current_retry_count, int max_retries) const noexcept;

    // Computes exponential backoff: min(base_delay * 2^current_retry_count, max_backoff)
    std::chrono::milliseconds calculate_backoff(int current_retry_count) const noexcept;

private:
    std::chrono::milliseconds base_delay_;
    std::chrono::milliseconds max_backoff_;
};

} // namespace leaseflow
