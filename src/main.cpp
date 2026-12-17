#include "leaseflow/engine.hpp"
#include "leaseflow/errors.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

void print_usage() {
    std::cout
        << "LeaseFlow CLI\n\n"
        << "Usage:\n"
        << "  leaseflow demo [--db <path>]\n"
        << "  leaseflow submit --type <job_type> [--payload <text>] [--priority <n>]\n"
        << "                   [--delay-ms <ms>] [--max-retries <n>] [--idempotency-key <key>] [--db <path>]\n"
        << "  leaseflow status [--id <job_id>] [--status <PENDING|RUNNING|SUCCEEDED|DEAD|CANCELLED>] [--db <path>]\n"
        << "  leaseflow cancel --id <job_id> [--db <path>]\n"
        << "  leaseflow workers [--workers <n>] [--duration-ms <ms>] [--db <path>]\n";
}

void print_job(const leaseflow::Job& job) {
    std::cout << "  id=" << job.id
              << " type=" << job.job_type
              << " status=" << leaseflow::to_string(job.status)
              << " priority=" << job.priority
              << " epoch=" << job.lease_epoch
              << " retries=" << job.retry_count << "/" << job.max_retries;
    if (job.worker_id.has_value()) {
        std::cout << " worker=" << *job.worker_id;
    }
    if (job.idempotency_key.has_value()) {
        std::cout << " idempotency_key=" << *job.idempotency_key;
    }
    if (job.last_error.has_value()) {
        std::cout << " last_error=\"" << *job.last_error << "\"";
    }
    std::cout << "\n";
}

std::optional<std::string> get_arg_value(int argc, char* argv[], const std::string& flag) {
    for (int i = 2; i < argc; ++i) {
        if (flag == argv[i] && i + 1 < argc) {
            return std::string(argv[i + 1]);
        }
    }
    return std::nullopt;
}

bool wait_until_condition(const std::function<bool()>& pred,
                          std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    return pred();
}

int run_demo(const std::string& db_path) {
    std::remove(db_path.c_str());
    std::remove((db_path + "-wal").c_str());
    std::remove((db_path + "-shm").c_str());

    std::cout << "=== LeaseFlow V1.0 Interactive Demo ===\n";
    std::cout << "Database: " << db_path << "\n\n";

    leaseflow::Config cfg;
    cfg.db_path = db_path;
    cfg.worker_count = 4;
    cfg.lease_duration = std::chrono::milliseconds(600);
    cfg.heartbeat_interval = std::chrono::milliseconds(150);
    cfg.reaper_interval = std::chrono::milliseconds(100);
    cfg.base_retry_delay = std::chrono::milliseconds(80);
    cfg.max_retry_backoff = std::chrono::milliseconds(500);

    std::string persisted_job_id;
    std::string crash_recovery_id;

    {
        leaseflow::LeaseFlow engine(cfg);

        // Track concurrent custom jobs via synchronization primitives.
        std::mutex conc_mutex;
        std::condition_variable conc_cv;
        int active_custom = 0;
        int peak_custom = 0;
        int completed_custom = 0;
        engine.register_handler("CONCURRENT_TRACKER", [&](const std::string&, const leaseflow::JobContext&) {
            {
                std::lock_guard<std::mutex> lock(conc_mutex);
                ++active_custom;
                if (active_custom > peak_custom) {
                    peak_custom = active_custom;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(120));
            {
                std::lock_guard<std::mutex> lock(conc_mutex);
                --active_custom;
                ++completed_custom;
            }
            conc_cv.notify_all();
            return leaseflow::HandlerResult::ok();
        });

        engine.start();
        std::cout << "[1] Started engine with " << engine.worker_count() << " workers.\n";

        // 2 & 4. Concurrent processing across workers
        for (int i = 0; i < 4; ++i) {
            engine.submit({"CONCURRENT_TRACKER", "task-" + std::to_string(i), i, std::nullopt, std::nullopt, std::nullopt});
        }
        {
            std::unique_lock<std::mutex> lock(conc_mutex);
            conc_cv.wait_for(lock, std::chrono::seconds(5), [&] { return completed_custom == 4; });
        }
        std::cout << "[2] Concurrent jobs completed (observed peak concurrency=" << peak_custom << ").\n";

        // 3 & 6. Delayed scheduling + cancellation
        const int64_t future_ms = leaseflow::now_epoch_ms() + 10000;
        auto cancel_id = engine.submit({"PRINT_MESSAGE", "Should be cancelled", 0, future_ms, std::nullopt, std::nullopt});
        bool cancelled = engine.cancel(cancel_id);
        std::cout << "[3] Cancelled delayed job " << cancel_id << ": " << (cancelled ? "SUCCESS" : "FAILED") << "\n";

        // Delayed job that executes soon
        auto delayed_id = engine.submit({"PRINT_MESSAGE", "Delayed hello!", 5, leaseflow::now_epoch_ms() + 150, std::nullopt, std::nullopt});
        wait_until_condition([&] {
            auto j = engine.get_job(delayed_id);
            return j && j->status == leaseflow::JobStatus::Succeeded;
        });
        std::cout << "[4] Delayed job " << delayed_id << " executed after scheduled delay.\n";

        // 7. Automatic retries + dead-letter
        auto flaky_id = engine.submit({"INTENTIONAL_FAILURE", "fail_count=2", 0, std::nullopt, 3, std::nullopt});
        auto dead_id = engine.submit({"INTENTIONAL_FAILURE", "always", 0, std::nullopt, 2, std::nullopt});
        wait_until_condition([&] {
            auto f = engine.get_job(flaky_id);
            auto d = engine.get_job(dead_id);
            return f && f->status == leaseflow::JobStatus::Succeeded &&
                   d && d->status == leaseflow::JobStatus::Dead;
        });
        auto flaky_job = engine.get_job(flaky_id);
        auto dead_job = engine.get_job(dead_id);
        std::cout << "[5] Flaky job " << flaky_id << " SUCCEEDED after retry_count="
                  << flaky_job->retry_count << ".\n";
        std::cout << "[6] Permanent-failure job " << dead_id << " moved to DEAD after retry_count="
                  << dead_job->retry_count << ".\n";

        // 9. Idempotency
        auto idem1 = engine.submit({"COMPUTE_SUM", "10 20 30", 0, std::nullopt, std::nullopt, "demo-key-1"});
        auto idem2 = engine.submit({"COMPUTE_SUM", "10 20 30", 0, std::nullopt, std::nullopt, "demo-key-1"});
        auto idem3 = engine.submit({"COMPUTE_SUM", "10 20 30", 0, std::nullopt, std::nullopt, "demo-key-2"});
        std::cout << "[7] Idempotency check: same key returned same id=" << (idem1 == idem2 ? "true" : "false")
                  << ", different key distinct=" << (idem1 != idem3 ? "true" : "false") << "\n";
        persisted_job_id = idem1;

        wait_until_condition([&] {
            auto j1 = engine.get_job(idem1);
            auto j3 = engine.get_job(idem3);
            return j1 && j1->status == leaseflow::JobStatus::Succeeded &&
                   j3 && j3->status == leaseflow::JobStatus::Succeeded;
        });

        // 8. Lease expiration recovery (simulate a crashed worker claiming directly)
        crash_recovery_id = engine.submit({"PRINT_MESSAGE", "Recovered after simulated crash", 0, leaseflow::now_epoch_ms() + 60000, std::nullopt, std::nullopt});
        // Wait: to simulate a crashed worker cleanly, stop workers first or claim before worker wakes:
        engine.stop();

        // Simulate a worker claiming the job right now with an already-expired lease
        const int64_t past_ms = leaseflow::now_epoch_ms() - 5000;
        engine.store().submit({"PRINT_MESSAGE", "Crash recovery job", 0, past_ms, 3, "crash-recovery-key"}, past_ms);
        auto crashed_claim = engine.store().claim_next_job("crashed-worker-99", std::chrono::milliseconds(100), past_ms);
        if (crashed_claim.has_value()) {
            crash_recovery_id = crashed_claim->id;
            std::cout << "[8] Simulated crashed worker claimed " << crash_recovery_id
                      << " at epoch=" << crashed_claim->lease_epoch << " (expired lease).\n";
        }
        // Also cancel the dummy 60s delayed job we created above so queue is clean
        engine.cancel(engine.list_jobs(leaseflow::JobStatus::Pending).empty() ? "" : engine.list_jobs(leaseflow::JobStatus::Pending).front().id);
    }

    // 10. Restart engine on the same database -> startup recovery + retained state
    {
        leaseflow::LeaseFlow restarted(cfg);
        restarted.start();

        wait_until_condition([&] {
            auto j = restarted.get_job(crash_recovery_id);
            return j && j->status == leaseflow::JobStatus::Succeeded;
        });

        auto recovered_job = restarted.get_job(crash_recovery_id);
        auto retained_job = restarted.get_job(persisted_job_id);
        std::cout << "[9] Restarted engine recovered crashed job " << crash_recovery_id
                  << ": status=" << leaseflow::to_string(recovered_job->status)
                  << " final_epoch=" << recovered_job->lease_epoch
                  << " retry_count=" << recovered_job->retry_count << " (preserved!)\n";
        std::cout << "[10] Retained previous job " << persisted_job_id
                  << ": status=" << leaseflow::to_string(retained_job->status) << "\n\n";

        std::cout << "All jobs in database:\n";
        for (const auto& j : restarted.list_all_jobs()) {
            print_job(j);
        }
        restarted.stop();
    }

    std::cout << "\nDemo completed successfully.\n";
    return 0;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc < 2) {
        print_usage();
        return 1;
    }

    const std::string command = argv[1];
    const std::string db_path = get_arg_value(argc, argv, "--db").value_or("leaseflow.db");

    try {
        if (command == "demo") {
            return run_demo(db_path);
        }

        leaseflow::Config cfg;
        cfg.db_path = db_path;

        if (command == "submit") {
            auto job_type = get_arg_value(argc, argv, "--type");
            if (!job_type.has_value()) {
                std::cerr << "Error: --type is required for submit\n";
                return 1;
            }
            leaseflow::JobRequest req;
            req.job_type = *job_type;
            req.payload = get_arg_value(argc, argv, "--payload").value_or("");
            if (auto prio = get_arg_value(argc, argv, "--priority")) {
                req.priority = std::stoi(*prio);
            }
            if (auto delay = get_arg_value(argc, argv, "--delay-ms")) {
                req.run_at_ms = leaseflow::now_epoch_ms() + std::stoll(*delay);
            }
            if (auto retries = get_arg_value(argc, argv, "--max-retries")) {
                req.max_retries = std::stoi(*retries);
            }
            req.idempotency_key = get_arg_value(argc, argv, "--idempotency-key");

            leaseflow::LeaseFlow engine(cfg);
            const auto id = engine.submit(req);
            std::cout << "Submitted job: " << id << "\n";
            return 0;
        }

        if (command == "status") {
            leaseflow::LeaseFlow engine(cfg);
            if (auto id = get_arg_value(argc, argv, "--id")) {
                auto job = engine.get_job(*id);
                if (!job.has_value()) {
                    std::cerr << "Job not found: " << *id << "\n";
                    return 1;
                }
                print_job(*job);
                return 0;
            }
            if (auto status_str = get_arg_value(argc, argv, "--status")) {
                auto jobs = engine.list_jobs(leaseflow::job_status_from_string(*status_str));
                std::cout << "Jobs (" << *status_str << "): " << jobs.size() << "\n";
                for (const auto& j : jobs) {
                    print_job(j);
                }
                return 0;
            }
            auto jobs = engine.list_all_jobs();
            std::cout << "Total jobs: " << jobs.size() << "\n";
            for (const auto& j : jobs) {
                print_job(j);
            }
            return 0;
        }

        if (command == "cancel") {
            auto id = get_arg_value(argc, argv, "--id");
            if (!id.has_value()) {
                std::cerr << "Error: --id is required for cancel\n";
                return 1;
            }
            leaseflow::LeaseFlow engine(cfg);
            const bool ok = engine.cancel(*id);
            std::cout << (ok ? "Cancelled job: " : "Could not cancel job (not PENDING or not found): ")
                      << *id << "\n";
            return ok ? 0 : 1;
        }

        if (command == "workers") {
            if (auto w = get_arg_value(argc, argv, "--workers")) {
                cfg.worker_count = static_cast<std::size_t>(std::stoul(*w));
            }
            const int64_t duration_ms =
                std::stoll(get_arg_value(argc, argv, "--duration-ms").value_or("2000"));

            leaseflow::LeaseFlow engine(cfg);
            engine.start();
            std::cout << "Running " << engine.worker_count() << " workers for "
                      << duration_ms << " ms on " << db_path << "...\n";
            std::this_thread::sleep_for(std::chrono::milliseconds(duration_ms));
            engine.stop();
            std::cout << "Workers stopped.\n";
            return 0;
        }

        print_usage();
        return 1;
    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << "\n";
        return 1;
    }
}
