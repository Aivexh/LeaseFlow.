#pragma once

#include "leaseflow/job_store.hpp"
#include "leaseflow/scheduler.hpp"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <thread>

namespace leaseflow {

class LeaseReaper {
public:
    LeaseReaper(JobStore& store, Scheduler& scheduler, std::chrono::milliseconds interval);
    ~LeaseReaper();

    LeaseReaper(const LeaseReaper&) = delete;
    LeaseReaper& operator=(const LeaseReaper&) = delete;

    void start();
    void stop();
    std::size_t run_once();
    bool is_running() const;

private:
    void run_loop();

    JobStore& store_;
    Scheduler& scheduler_;
    std::chrono::milliseconds interval_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    bool running_ = false;
    bool stop_requested_ = false;
    std::thread thread_;
};

} // namespace leaseflow
