#include "leaseflow/lease_reaper.hpp"
#include "leaseflow/errors.hpp"

namespace leaseflow {

LeaseReaper::LeaseReaper(JobStore& store,
                         Scheduler& scheduler,
                         std::chrono::milliseconds interval)
    : store_(store), scheduler_(scheduler), interval_(interval) {
    if (interval_.count() <= 0) {
        throw ValidationError("LeaseReaper interval must be positive");
    }
}

LeaseReaper::~LeaseReaper() {
    stop();
}

std::size_t LeaseReaper::run_once() {
    const std::size_t recovered = store_.recover_expired_leases();
    if (recovered > 0) {
        scheduler_.notify_work_available();
    }
    return recovered;
}

void LeaseReaper::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_) {
        return;
    }
    stop_requested_ = false;
    running_ = true;
    thread_ = std::thread(&LeaseReaper::run_loop, this);
}

void LeaseReaper::stop() {
    std::thread to_join;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) {
            return;
        }
        stop_requested_ = true;
        cv_.notify_all();
        to_join = std::move(thread_);
        running_ = false;
    }

    if (to_join.joinable()) {
        to_join.join();
    }
}

bool LeaseReaper::is_running() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return running_;
}

void LeaseReaper::run_loop() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stop_requested_) {
        if (cv_.wait_for(lock, interval_, [&] { return stop_requested_; })) {
            break;
        }
        lock.unlock();
        try {
            run_once();
        } catch (...) {
            // Keep reaper resilient across transient database errors.
        }
        lock.lock();
    }
}

} // namespace leaseflow
