#include "test_harness.hpp"

#include "leaseflow/engine.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>

using namespace leaseflow;

TEST_CASE("scheduler", "delayed_job_runs_only_after_run_at") {
    test::TempDbPath db("lf_sched_delay");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 2;
    cfg.reaper_interval = std::chrono::milliseconds(1000);

    LeaseFlow engine(cfg);
    std::mutex mu;
    std::condition_variable cv;
    bool executed = false;
    int64_t executed_at_ms = 0;

    engine.register_handler("RECORD_TIME", [&](const std::string&, const JobContext&) {
        {
            std::lock_guard<std::mutex> lock(mu);
            executed = true;
            executed_at_ms = now_epoch_ms();
        }
        cv.notify_all();
        return HandlerResult::ok();
    });

    engine.start();

    const int64_t scheduled_for_ms = now_epoch_ms() + 180;
    const JobId id = engine.submit({"RECORD_TIME", "", 0, scheduled_for_ms, 0, std::nullopt});

    // Immediately verify it is not executed before delay elapses
    REQUIRE(engine.get_job(id)->status == JobStatus::Pending);

    {
        std::unique_lock<std::mutex> lock(mu);
        REQUIRE(cv.wait_for(lock, std::chrono::seconds(3), [&] { return executed; }));
    }

    // System-clock execution time must not precede scheduled_for_ms (allow 1ms clock rounding if any)
    REQUIRE(executed_at_ms + 5 >= scheduled_for_ms);
    REQUIRE(test::wait_until([&] {
        auto j = engine.get_job(id);
        return j && j->status == JobStatus::Succeeded;
    }));

    engine.stop();
}

TEST_CASE("scheduler", "idle_wakeup_on_submit_delayed_retry_and_shutdown") {
    test::TempDbPath db("lf_sched_wakeup");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 3;
    cfg.base_retry_delay = std::chrono::milliseconds(60);
    cfg.max_retry_backoff = std::chrono::milliseconds(200);
    cfg.reaper_interval = std::chrono::milliseconds(5000);

    LeaseFlow engine(cfg);

    std::mutex mu;
    std::condition_variable cv;
    int attempts = 0;
    bool succeeded = false;

    engine.register_handler("RETRY_WAKE", [&](const std::string&, const JobContext& ctx) {
        std::lock_guard<std::mutex> lock(mu);
        ++attempts;
        if (ctx.retry_count() == 0) {
            return HandlerResult::fail("first attempt fails");
        }
        succeeded = true;
        cv.notify_all();
        return HandlerResult::ok();
    });

    // Start engine with empty queue -> workers enter idle CV wait
    engine.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    const JobId id = engine.submit({"RETRY_WAKE", "", 0, std::nullopt, 2, std::nullopt});

    {
        std::unique_lock<std::mutex> lock(mu);
        REQUIRE(cv.wait_for(lock, std::chrono::seconds(3), [&] { return succeeded; }));
        REQUIRE_EQ(attempts, 2);
    }

    REQUIRE(test::wait_until([&] {
        auto j = engine.get_job(id);
        return j && j->status == JobStatus::Succeeded;
    }));

    // Shutdown while workers are idle waiting must return promptly
    const auto stop_start = std::chrono::steady_clock::now();
    engine.stop();
    const auto stop_elapsed = std::chrono::steady_clock::now() - stop_start;
    REQUIRE(stop_elapsed < std::chrono::seconds(2));
}
