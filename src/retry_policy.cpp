#include "leaseflow/retry_policy.hpp"

#include <algorithm>
#include <cstdint>

namespace leaseflow {

RetryPolicy::RetryPolicy(std::chrono::milliseconds base_delay,
                         std::chrono::milliseconds max_backoff)
    : base_delay_(std::max(std::chrono::milliseconds(0), base_delay)),
      max_backoff_(std::max(std::chrono::milliseconds(0), max_backoff)) {}

bool RetryPolicy::should_retry(int current_retry_count, int max_retries) const noexcept {
    if (current_retry_count < 0 || max_retries < 0) {
        return false;
    }
    return current_retry_count < max_retries;
}

std::chrono::milliseconds RetryPolicy::calculate_backoff(int current_retry_count) const noexcept {
    const int64_t base_ms = base_delay_.count();
    const int64_t cap_ms = max_backoff_.count();
    if (base_ms <= 0 || cap_ms <= 0) {
        return std::chrono::milliseconds(0);
    }

    const int exponent = std::max(0, current_retry_count);
    int64_t delay_ms = base_ms;

    for (int i = 0; i < exponent; ++i) {
        if (delay_ms >= cap_ms) {
            return std::chrono::milliseconds(cap_ms);
        }
        if (delay_ms > cap_ms / 2) {
            return std::chrono::milliseconds(cap_ms);
        }
        delay_ms *= 2;
    }

    return std::chrono::milliseconds(std::min(delay_ms, cap_ms));
}

} // namespace leaseflow
