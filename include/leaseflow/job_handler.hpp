#pragma once

#include "leaseflow/job.hpp"

#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace leaseflow {

struct HandlerResult {
    bool success = true;
    std::string error_message;

    static HandlerResult ok() { return HandlerResult{true, {}}; }
    static HandlerResult fail(std::string message) {
        return HandlerResult{false, std::move(message)};
    }
};

class JobContext {
public:
    JobContext(const Job& job,
               WorkerId worker_id,
               const std::atomic<bool>* lease_lost,
               const std::atomic<bool>* stop_requested)
        : job_id_(job.id),
          job_type_(job.job_type),
          worker_id_(std::move(worker_id)),
          lease_epoch_(job.lease_epoch),
          retry_count_(job.retry_count),
          max_retries_(job.max_retries),
          priority_(job.priority),
          lease_lost_(lease_lost),
          stop_requested_(stop_requested) {}

    const JobId& job_id() const noexcept { return job_id_; }
    const std::string& job_type() const noexcept { return job_type_; }
    const WorkerId& worker_id() const noexcept { return worker_id_; }
    int64_t lease_epoch() const noexcept { return lease_epoch_; }
    int retry_count() const noexcept { return retry_count_; }
    int attempt_number() const noexcept { return retry_count_ + 1; }
    int max_retries() const noexcept { return max_retries_; }
    int priority() const noexcept { return priority_; }

    bool is_lease_lost() const noexcept {
        return lease_lost_ != nullptr && lease_lost_->load(std::memory_order_acquire);
    }

    bool is_stopping() const noexcept {
        return stop_requested_ != nullptr && stop_requested_->load(std::memory_order_acquire);
    }

private:
    JobId job_id_;
    std::string job_type_;
    WorkerId worker_id_;
    int64_t lease_epoch_;
    int retry_count_;
    int max_retries_;
    int priority_;
    const std::atomic<bool>* lease_lost_;
    const std::atomic<bool>* stop_requested_;
};

using JobHandler = std::function<HandlerResult(const std::string& payload, const JobContext& ctx)>;

class HandlerRegistry {
public:
    HandlerRegistry();

    void register_handler(const std::string& job_type, JobHandler handler);
    bool has_handler(const std::string& job_type) const;
    std::optional<JobHandler> find_handler(const std::string& job_type) const;
    void register_builtin_handlers();

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, JobHandler> handlers_;
};

} // namespace leaseflow
