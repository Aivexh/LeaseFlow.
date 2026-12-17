#include "leaseflow/job_handler.hpp"
#include "leaseflow/errors.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>

namespace leaseflow {

namespace {

std::string trim(const std::string& input) {
    std::size_t start = 0;
    while (start < input.size() && std::isspace(static_cast<unsigned char>(input[start]))) {
        ++start;
    }
    std::size_t end = input.size();
    while (end > start && std::isspace(static_cast<unsigned char>(input[end - 1]))) {
        --end;
    }
    return input.substr(start, end - start);
}

HandlerResult handle_print_message(const std::string& payload, const JobContext& ctx) {
    std::ostringstream oss;
    oss << "[PRINT_MESSAGE] job=" << ctx.job_id()
        << " worker=" << ctx.worker_id()
        << " epoch=" << ctx.lease_epoch()
        << " message=\"" << payload << "\"\n";
    std::cout << oss.str() << std::flush;
    return HandlerResult::ok();
}

HandlerResult handle_simulate_work(const std::string& payload, const JobContext& ctx) {
    int64_t duration_ms = 100;
    std::string trimmed = trim(payload);
    if (!trimmed.empty()) {
        const std::string prefix = "duration_ms=";
        if (trimmed.rfind(prefix, 0) == 0) {
            trimmed = trimmed.substr(prefix.size());
        }
        try {
            std::size_t pos = 0;
            duration_ms = std::stoll(trimmed, &pos);
            if (pos != trimmed.size() || duration_ms < 0) {
                return HandlerResult::fail("Invalid duration_ms for SIMULATE_WORK: " + payload);
            }
        } catch (const std::exception&) {
            return HandlerResult::fail("Failed to parse duration_ms for SIMULATE_WORK: " + payload);
        }
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(duration_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (ctx.is_lease_lost()) {
            return HandlerResult::fail("Lease lost during SIMULATE_WORK execution");
        }
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining.count() <= 0) {
            break;
        }
        std::this_thread::sleep_for(std::min(remaining, std::chrono::milliseconds(20)));
    }
    return HandlerResult::ok();
}

HandlerResult handle_compute_sum(const std::string& payload, const JobContext& /*ctx*/) {
    std::string normalized = payload;
    std::replace(normalized.begin(), normalized.end(), ',', ' ');
    std::istringstream iss(normalized);

    long long total = 0;
    std::size_t count = 0;
    std::string token;
    while (iss >> token) {
        try {
            std::size_t pos = 0;
            long long value = std::stoll(token, &pos);
            if (pos != token.size()) {
                return HandlerResult::fail("Invalid integer token in COMPUTE_SUM: " + token);
            }
            total += value;
            ++count;
        } catch (const std::exception&) {
            return HandlerResult::fail("Failed to parse integer token in COMPUTE_SUM: " + token);
        }
    }

    if (count == 0) {
        return HandlerResult::fail("COMPUTE_SUM requires at least one integer");
    }

    (void)total;
    return HandlerResult::ok();
}

HandlerResult handle_intentional_failure(const std::string& payload, const JobContext& ctx) {
    std::string trimmed = trim(payload);
    if (trimmed.empty() || trimmed == "always" || trimmed == "permanent") {
        return HandlerResult::fail("Intentional permanent failure (attempt " +
                                   std::to_string(ctx.attempt_number()) + ")");
    }

    const std::string prefix = "fail_count=";
    if (trimmed.rfind(prefix, 0) == 0) {
        trimmed = trimmed.substr(prefix.size());
    }

    int fail_count = -1;
    try {
        std::size_t pos = 0;
        fail_count = std::stoi(trimmed, &pos);
        if (pos != trimmed.size()) {
            return HandlerResult::fail("Invalid payload for INTENTIONAL_FAILURE: " + payload);
        }
    } catch (const std::exception&) {
        return HandlerResult::fail("Failed to parse fail_count for INTENTIONAL_FAILURE: " + payload);
    }

    if (fail_count < 0 || ctx.retry_count() < fail_count) {
        return HandlerResult::fail("Intentional failure on attempt " +
                                   std::to_string(ctx.attempt_number()));
    }

    return HandlerResult::ok();
}

} // namespace

HandlerRegistry::HandlerRegistry() {
    register_builtin_handlers();
}

void HandlerRegistry::register_handler(const std::string& job_type, JobHandler handler) {
    if (job_type.empty()) {
        throw ValidationError("job_type must not be empty");
    }
    if (!handler) {
        throw ValidationError("handler must not be empty");
    }
    std::lock_guard<std::mutex> lock(mutex_);
    handlers_[job_type] = std::move(handler);
}

bool HandlerRegistry::has_handler(const std::string& job_type) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return handlers_.find(job_type) != handlers_.end();
}

std::optional<JobHandler> HandlerRegistry::find_handler(const std::string& job_type) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = handlers_.find(job_type);
    if (it == handlers_.end()) {
        return std::nullopt;
    }
    return it->second;
}

void HandlerRegistry::register_builtin_handlers() {
    register_handler("PRINT_MESSAGE", handle_print_message);
    register_handler("SIMULATE_WORK", handle_simulate_work);
    register_handler("COMPUTE_SUM", handle_compute_sum);
    register_handler("INTENTIONAL_FAILURE", handle_intentional_failure);
}

} // namespace leaseflow
