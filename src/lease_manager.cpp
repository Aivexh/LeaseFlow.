#include "leaseflow/lease_manager.hpp"

#include <utility>

namespace leaseflow {

LeaseManager::LeaseManager(JobStore& store, std::chrono::milliseconds lease_duration)
    : store_(store), lease_duration_(lease_duration) {
    if (lease_duration_.count() <= 0) {
        throw ValidationError("LeaseManager lease_duration must be positive");
    }
}

std::optional<Job> LeaseManager::acquire_lease(const WorkerId& worker_id,
                                               std::optional<int64_t> now_override_ms) {
    return store_.claim_next_job(worker_id, lease_duration_, now_override_ms);
}

bool LeaseManager::heartbeat(const JobId& job_id,
                             const WorkerId& worker_id,
                             int64_t lease_epoch,
                             std::optional<int64_t> now_override_ms) {
    return store_.renew_lease(job_id, worker_id, lease_epoch, lease_duration_, now_override_ms);
}

bool LeaseManager::release_on_success(const JobId& job_id,
                                      const WorkerId& worker_id,
                                      int64_t lease_epoch,
                                      std::optional<int64_t> now_override_ms) {
    return store_.complete_job(job_id, worker_id, lease_epoch, now_override_ms);
}

FailureDecision LeaseManager::release_on_failure(const JobId& job_id,
                                                 const WorkerId& worker_id,
                                                 int64_t lease_epoch,
                                                 const std::string& error_message,
                                                 const RetryPolicy& retry_policy,
                                                 std::optional<int64_t> now_override_ms) {
    return store_.fail_job(
        job_id, worker_id, lease_epoch, error_message, retry_policy, now_override_ms);
}

} // namespace leaseflow
