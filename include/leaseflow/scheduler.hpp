#pragma once

#include "leaseflow/job.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/lease_manager.hpp"

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>

namespace leaseflow {

class Scheduler {
public:
    Scheduler() = default;

    void notify_work_available();
    void request_stop();
    void reset();
    bool is_stop_requested() const;

    // Attempts to claim an eligible job; if none is ready, waits on a condition
    // variable until notified of new work, the earliest pending run_at arrives,
    // or shutdown is requested.
    std::optional<Job> wait_and_claim(
        const WorkerId& worker_id,
        LeaseManager& lease_manager,
        const JobStore& store);

private:
    uint64_t current_generation() const;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    bool stop_requested_ = false;
    uint64_t generation_ = 0;
};

} // namespace leaseflow
