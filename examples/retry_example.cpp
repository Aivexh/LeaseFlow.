#include "leaseflow/engine.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <iostream>
#include <mutex>

int main() {
    const std::string db_path = "retry_example.db";
    std::remove(db_path.c_str());

    leaseflow::Config config;
    config.db_path = db_path;
    config.worker_count = 2;
    config.base_retry_delay = std::chrono::milliseconds(50);
    config.max_retry_backoff = std::chrono::milliseconds(400);

    {
        leaseflow::LeaseFlow engine(config);

        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;

        engine.register_handler("FLAKY_TASK", [&](const std::string&, const leaseflow::JobContext& ctx) {
            std::cout << "Attempt " << ctx.attempt_number() << " (retry_count=" << ctx.retry_count() << ")\n";
            if (ctx.retry_count() < 2) {
                return leaseflow::HandlerResult::fail("Temporary failure");
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                done = true;
            }
            cv.notify_all();
            return leaseflow::HandlerResult::ok();
        });

        engine.start();

        const auto job_id = engine.submit({"FLAKY_TASK", "", 0, std::nullopt, 3, std::nullopt});

        {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait_for(lock, std::chrono::seconds(5), [&] { return done; });
        }

        // Allow release_on_success DB commit to finish cleanly before inspecting
        for (int i = 0; i < 50; ++i) {
            auto j = engine.get_job(job_id);
            if (j && j->status == leaseflow::JobStatus::Succeeded) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }

        engine.stop();

        if (auto job = engine.get_job(job_id)) {
            std::cout << "Final status=" << leaseflow::to_string(job->status)
                      << " retry_count=" << job->retry_count << "\n";
        }
    }

    std::remove(db_path.c_str());
    std::remove((db_path + "-wal").c_str());
    std::remove((db_path + "-shm").c_str());
    return 0;
}
