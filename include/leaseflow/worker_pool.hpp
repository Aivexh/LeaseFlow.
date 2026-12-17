#pragma once

#include "leaseflow/config.hpp"
#include "leaseflow/job_handler.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/lease_manager.hpp"
#include "leaseflow/retry_policy.hpp"
#include "leaseflow/scheduler.hpp"
#include "leaseflow/worker.hpp"

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace leaseflow {

class WorkerPool {
public:
    WorkerPool(JobStore& store,
               LeaseManager& lease_manager,
               Scheduler& scheduler,
               const HandlerRegistry& registry,
               const RetryPolicy& retry_policy,
               Config config);
    ~WorkerPool();

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    void start();
    void stop();

    std::size_t worker_count() const noexcept { return config_.worker_count; }
    std::size_t active_worker_count() const noexcept {
        return active_workers_.load(std::memory_order_acquire);
    }
    bool is_running() const;

private:
    JobStore& store_;
    LeaseManager& lease_manager_;
    Scheduler& scheduler_;
    const HandlerRegistry& registry_;
    const RetryPolicy& retry_policy_;
    Config config_;

    mutable std::mutex mutex_;
    bool running_ = false;
    std::atomic<std::size_t> active_workers_{0};
    std::vector<std::unique_ptr<Worker>> workers_;
    std::vector<std::thread> threads_;
};

} // namespace leaseflow
