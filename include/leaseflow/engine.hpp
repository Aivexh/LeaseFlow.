#pragma once

#include "leaseflow/config.hpp"
#include "leaseflow/job.hpp"
#include "leaseflow/job_handler.hpp"
#include "leaseflow/job_request.hpp"
#include "leaseflow/job_status.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/lease_manager.hpp"
#include "leaseflow/lease_reaper.hpp"
#include "leaseflow/retry_policy.hpp"
#include "leaseflow/scheduler.hpp"
#include "leaseflow/worker_pool.hpp"

#include <cstddef>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace leaseflow {

class LeaseFlow {
public:
    explicit LeaseFlow(Config config = Config{});
    ~LeaseFlow();

    LeaseFlow(const LeaseFlow&) = delete;
    LeaseFlow& operator=(const LeaseFlow&) = delete;

    void start();
    void stop();
    bool is_running() const;

    JobId submit(const JobRequest& request);
    bool cancel(const JobId& id);

    std::optional<Job> get_job(const JobId& id) const;
    std::vector<Job> list_jobs(JobStatus status) const;
    std::vector<Job> list_all_jobs() const;

    void register_handler(const std::string& job_type, JobHandler handler);

    std::size_t worker_count() const noexcept;
    std::size_t active_worker_count() const noexcept;

    JobStore& store() noexcept { return store_; }
    const JobStore& store() const noexcept { return store_; }
    const Config& config() const noexcept { return config_; }

private:
    Config config_;
    JobStore store_;
    RetryPolicy retry_policy_;
    HandlerRegistry registry_;
    Scheduler scheduler_;
    LeaseManager lease_manager_;
    LeaseReaper reaper_;
    WorkerPool worker_pool_;

    mutable std::mutex lifecycle_mutex_;
    bool running_ = false;
};

} // namespace leaseflow
