#include "leaseflow/worker.hpp"

#include <condition_variable>
#include <exception>
#include <mutex>
#include <thread>
#include <utility>

namespace leaseflow {

namespace {

class ActiveWorkerGuard {
public:
    explicit ActiveWorkerGuard(std::atomic<std::size_t>& counter)
        : counter_(counter) {
        counter_.fetch_add(1, std::memory_order_acq_rel);
    }

    ~ActiveWorkerGuard() {
        counter_.fetch_sub(1, std::memory_order_acq_rel);
    }

    ActiveWorkerGuard(const ActiveWorkerGuard&) = delete;
    ActiveWorkerGuard& operator=(const ActiveWorkerGuard&) = delete;

private:
    std::atomic<std::size_t>& counter_;
};

class HeartbeatGuard {
public:
    HeartbeatGuard(LeaseManager& lease_manager,
                   JobId job_id,
                   WorkerId worker_id,
                   int64_t lease_epoch,
                   std::chrono::milliseconds interval,
                   std::atomic<bool>& lease_lost)
        : lease_manager_(lease_manager),
          job_id_(std::move(job_id)),
          worker_id_(std::move(worker_id)),
          lease_epoch_(lease_epoch),
          interval_(interval),
          lease_lost_(lease_lost) {
        thread_ = std::thread(&HeartbeatGuard::run, this);
    }

    ~HeartbeatGuard() {
        stop();
    }

    HeartbeatGuard(const HeartbeatGuard&) = delete;
    HeartbeatGuard& operator=(const HeartbeatGuard&) = delete;

    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopped_) {
                return;
            }
            stopped_ = true;
        }
        cv_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

private:
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!stopped_) {
            if (cv_.wait_for(lock, interval_, [&] { return stopped_; })) {
                break;
            }
            lock.unlock();

            bool renewed = false;
            try {
                renewed = lease_manager_.heartbeat(job_id_, worker_id_, lease_epoch_);
            } catch (...) {
                renewed = false;
            }

            if (!renewed) {
                lease_lost_.store(true, std::memory_order_release);
                break;
            }

            lock.lock();
        }
    }

    LeaseManager& lease_manager_;
    JobId job_id_;
    WorkerId worker_id_;
    int64_t lease_epoch_;
    std::chrono::milliseconds interval_;
    std::atomic<bool>& lease_lost_;

    std::mutex mutex_;
    std::condition_variable cv_;
    bool stopped_ = false;
    std::thread thread_;
};

} // namespace

Worker::Worker(WorkerId id,
               JobStore& store,
               LeaseManager& lease_manager,
               Scheduler& scheduler,
               const HandlerRegistry& registry,
               const RetryPolicy& retry_policy,
               Config config,
               std::atomic<std::size_t>& active_workers)
    : id_(std::move(id)),
      store_(store),
      lease_manager_(lease_manager),
      scheduler_(scheduler),
      registry_(registry),
      retry_policy_(retry_policy),
      config_(std::move(config)),
      active_workers_(active_workers) {}

void Worker::request_stop() {
    stop_requested_.store(true, std::memory_order_release);
}

void Worker::run() {
    while (!stop_requested_.load(std::memory_order_acquire) && !scheduler_.is_stop_requested()) {
        std::optional<Job> job;
        try {
            job = scheduler_.wait_and_claim(id_, lease_manager_, store_);
        } catch (...) {
            if (stop_requested_.load(std::memory_order_acquire) || scheduler_.is_stop_requested()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
            continue;
        }

        if (!job.has_value()) {
            break;
        }

        execute_job(*job);
    }
}

void Worker::execute_job(const Job& job) {
    ActiveWorkerGuard active_guard(active_workers_);
    std::atomic<bool> lease_lost{false};

    HandlerResult result = HandlerResult::fail("Handler did not produce a result");
    {
        HeartbeatGuard heartbeat(
            lease_manager_,
            job.id,
            id_,
            job.lease_epoch,
            config_.heartbeat_interval,
            lease_lost);

        const JobContext ctx(job, id_, &lease_lost, &stop_requested_);
        auto handler = registry_.find_handler(job.job_type);
        if (!handler.has_value()) {
            result = HandlerResult::fail("No handler registered for job_type: " + job.job_type);
        } else {
            try {
                result = (*handler)(job.payload, ctx);
            } catch (const std::exception& ex) {
                result = HandlerResult::fail(std::string("Unhandled exception in handler: ") + ex.what());
            } catch (...) {
                result = HandlerResult::fail("Unhandled non-standard exception in handler");
            }
        }

        // Explicitly stop and join heartbeat thread before updating terminal/retry state.
        heartbeat.stop();
    }

    if (lease_lost.load(std::memory_order_acquire)) {
        return;
    }

    if (result.success) {
        (void)lease_manager_.release_on_success(job.id, id_, job.lease_epoch);
        return;
    }

    const std::string error_msg =
        result.error_message.empty() ? "Handler returned failure" : result.error_message;
    const FailureDecision decision = lease_manager_.release_on_failure(
        job.id, id_, job.lease_epoch, error_msg, retry_policy_);
    if (decision.accepted && decision.new_status == JobStatus::Pending) {
        scheduler_.notify_work_available();
    }
}

} // namespace leaseflow
