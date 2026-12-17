#include "leaseflow/engine.hpp"

#include <utility>

namespace leaseflow {

LeaseFlow::LeaseFlow(Config config)
    : config_(std::move(config)),
      store_(config_),
      retry_policy_(config_.base_retry_delay, config_.max_retry_backoff),
      lease_manager_(store_, config_.lease_duration),
      reaper_(store_, scheduler_, config_.reaper_interval),
      worker_pool_(store_, lease_manager_, scheduler_, registry_, retry_policy_, config_) {
    store_.initialize();
}

LeaseFlow::~LeaseFlow() {
    stop();
    store_.close();
}

void LeaseFlow::start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (running_) {
        return;
    }

    if (!store_.is_open()) {
        store_.initialize();
    }

    scheduler_.reset();

    // Perform startup recovery immediately so abandoned RUNNING jobs with
    // expired leases become eligible before workers enter their claim loop.
    (void)reaper_.run_once();

    reaper_.start();
    worker_pool_.start();
    running_ = true;
}

void LeaseFlow::stop() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!running_) {
        return;
    }

    scheduler_.request_stop();
    reaper_.stop();
    worker_pool_.stop();
    running_ = false;
}

bool LeaseFlow::is_running() const {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    return running_;
}

JobId LeaseFlow::submit(const JobRequest& request) {
    JobId id = store_.submit(request);
    scheduler_.notify_work_available();
    return id;
}

bool LeaseFlow::cancel(const JobId& id) {
    return store_.cancel_job(id);
}

std::optional<Job> LeaseFlow::get_job(const JobId& id) const {
    return store_.get_job(id);
}

std::vector<Job> LeaseFlow::list_jobs(JobStatus status) const {
    return store_.list_jobs(status);
}

std::vector<Job> LeaseFlow::list_all_jobs() const {
    return store_.list_all_jobs();
}

void LeaseFlow::register_handler(const std::string& job_type, JobHandler handler) {
    registry_.register_handler(job_type, std::move(handler));
}

std::size_t LeaseFlow::worker_count() const noexcept {
    return worker_pool_.worker_count();
}

std::size_t LeaseFlow::active_worker_count() const noexcept {
    return worker_pool_.active_worker_count();
}

} // namespace leaseflow
