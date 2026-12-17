#include "leaseflow/scheduler.hpp"
#include "leaseflow/config.hpp"

namespace leaseflow {

void Scheduler::notify_work_available() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++generation_;
    }
    cv_.notify_all();
}

void Scheduler::request_stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = true;
        ++generation_;
    }
    cv_.notify_all();
}

void Scheduler::reset() {
    std::lock_guard<std::mutex> lock(mutex_);
    stop_requested_ = false;
    ++generation_;
}

bool Scheduler::is_stop_requested() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stop_requested_;
}

uint64_t Scheduler::current_generation() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return generation_;
}

std::optional<Job> Scheduler::wait_and_claim(const WorkerId& worker_id,
                                             LeaseManager& lease_manager,
                                             const JobStore& store) {
    while (true) {
        if (is_stop_requested()) {
            return std::nullopt;
        }

        // Snapshot generation before querying SQLite so any submit/recover
        // occurring after this check will bump generation_ and prevent lost wakeups.
        const uint64_t seen_gen = current_generation();

        if (auto claimed = lease_manager.acquire_lease(worker_id)) {
            return claimed;
        }

        const auto next_run_at = store.get_earliest_pending_run_at();

        std::unique_lock<std::mutex> lock(mutex_);
        if (stop_requested_) {
            return std::nullopt;
        }
        if (generation_ != seen_gen) {
            continue;
        }

        if (next_run_at.has_value()) {
            const int64_t now_ms = now_epoch_ms();
            if (*next_run_at <= now_ms) {
                continue;
            }
            const auto deadline = to_steady_deadline(*next_run_at);
            cv_.wait_until(lock, deadline, [&] {
                return stop_requested_ || generation_ != seen_gen;
            });
        } else {
            cv_.wait(lock, [&] {
                return stop_requested_ || generation_ != seen_gen;
            });
        }
    }
}

} // namespace leaseflow
