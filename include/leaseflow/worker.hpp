#pragma once

#include "leaseflow/config.hpp"
#include "leaseflow/job.hpp"
#include "leaseflow/job_handler.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/lease_manager.hpp"
#include "leaseflow/retry_policy.hpp"
#include "leaseflow/scheduler.hpp"

#include <atomic>
#include <cstddef>

namespace leaseflow {

class Worker {
public:
    Worker(WorkerId id,
           JobStore& store,
           LeaseManager& lease_manager,
           Scheduler& scheduler,
           const HandlerRegistry& registry,
           const RetryPolicy& retry_policy,
           Config config,
           std::atomic<std::size_t>& active_workers);

    void run();
    void request_stop();

    const WorkerId& id() const noexcept { return id_; }

private:
    void execute_job(const Job& job);

    WorkerId id_;
    JobStore& store_;
    LeaseManager& lease_manager_;
    Scheduler& scheduler_;
    const HandlerRegistry& registry_;
    const RetryPolicy& retry_policy_;
    Config config_;
    std::atomic<std::size_t>& active_workers_;
    std::atomic<bool> stop_requested_{false};
};

} // namespace leaseflow
