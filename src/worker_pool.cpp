#include "leaseflow/worker_pool.hpp"

#include <utility>

namespace leaseflow {

WorkerPool::WorkerPool(JobStore& store,
                       LeaseManager& lease_manager,
                       Scheduler& scheduler,
                       const HandlerRegistry& registry,
                       const RetryPolicy& retry_policy,
                       Config config)
    : store_(store),
      lease_manager_(lease_manager),
      scheduler_(scheduler),
      registry_(registry),
      retry_policy_(retry_policy),
      config_(std::move(config)) {}

WorkerPool::~WorkerPool() {
    stop();
}

void WorkerPool::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_) {
        return;
    }

    workers_.clear();
    threads_.clear();
    workers_.reserve(config_.worker_count);
    threads_.reserve(config_.worker_count);

    running_ = true;
    for (std::size_t i = 0; i < config_.worker_count; ++i) {
        WorkerId worker_id = "worker-" + std::to_string(i + 1);
        auto worker = std::make_unique<Worker>(
            std::move(worker_id),
            store_,
            lease_manager_,
            scheduler_,
            registry_,
            retry_policy_,
            config_,
            active_workers_);
        Worker* raw_worker = worker.get();
        workers_.push_back(std::move(worker));
        threads_.emplace_back([raw_worker]() { raw_worker->run(); });
    }
}

void WorkerPool::stop() {
    std::vector<std::thread> threads_to_join;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) {
            return;
        }
        for (const auto& worker : workers_) {
            worker->request_stop();
        }
        scheduler_.request_stop();
        threads_to_join = std::move(threads_);
        threads_.clear();
        running_ = false;
    }

    for (auto& t : threads_to_join) {
        if (t.joinable()) {
            t.join();
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    workers_.clear();
}

bool WorkerPool::is_running() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return running_;
}

} // namespace leaseflow
