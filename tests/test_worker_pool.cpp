#include "test_harness.hpp"

#include "leaseflow/engine.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

using namespace leaseflow;

TEST_CASE("worker_pool", "concurrent_execution_across_multiple_workers") {
    test::TempDbPath db("lf_wp_conc");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 4;

    LeaseFlow engine(cfg);

    std::mutex mu;
    std::condition_variable cv;
    int inside = 0;
    int completed = 0;
    bool barrier_released = false;

    engine.register_handler("BARRIER_TASK", [&](const std::string&, const JobContext&) {
        {
            std::unique_lock<std::mutex> lock(mu);
            ++inside;
            if (inside >= 3) {
                barrier_released = true;
                cv.notify_all();
            } else {
                cv.wait_for(lock, std::chrono::seconds(3), [&] { return barrier_released; });
            }
            ++completed;
        }
        cv.notify_all();
        return HandlerResult::ok();
    });

    engine.start();

    for (int i = 0; i < 4; ++i) {
        engine.submit({"BARRIER_TASK", std::to_string(i), 0, std::nullopt, 0, std::nullopt});
    }

    {
        std::unique_lock<std::mutex> lock(mu);
        REQUIRE(cv.wait_for(lock, std::chrono::seconds(4), [&] {
            return barrier_released && completed == 4;
        }));
    }

    REQUIRE(test::wait_until([&] {
        return engine.list_jobs(JobStatus::Succeeded).size() == 4;
    }));

    engine.stop();
}

TEST_CASE("worker_pool", "heartbeat_keeps_long_running_job_alive") {
    test::TempDbPath db("lf_wp_hb");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 2;
    cfg.lease_duration = std::chrono::milliseconds(500);
    cfg.heartbeat_interval = std::chrono::milliseconds(60);
    cfg.reaper_interval = std::chrono::milliseconds(60);

    LeaseFlow engine(cfg);

    int64_t observed_epoch = 0;
    std::atomic<int> invocations{0};

    engine.register_handler("LONG_JOB", [&](const std::string&, const JobContext& ctx) {
        invocations.fetch_add(1, std::memory_order_acq_rel);
        observed_epoch = ctx.lease_epoch();

        auto initial_job = engine.get_job(ctx.job_id());
        REQUIRE(initial_job.has_value());
        REQUIRE(initial_job->lease_expires_at_ms.has_value());
        const int64_t initial_expires = *initial_job->lease_expires_at_ms;

        // Stay active past lease_duration (500ms) and verify heartbeats actually
        // extended lease_expires_at_ms in SQLite before returning.
        const auto start = std::chrono::steady_clock::now();
        const bool extended = test::wait_until([&] {
            auto j = engine.get_job(ctx.job_id());
            const auto elapsed = std::chrono::steady_clock::now() - start;
            return elapsed >= std::chrono::milliseconds(620) &&
                   j.has_value() &&
                   j->lease_expires_at_ms.has_value() &&
                   *j->lease_expires_at_ms > initial_expires + 200;
        }, std::chrono::milliseconds(3000));

        REQUIRE(extended);
        REQUIRE(!ctx.is_lease_lost());
        return HandlerResult::ok();
    });

    engine.start();

    const JobId id = engine.submit({"LONG_JOB", "", 0, std::nullopt, 2, std::nullopt});

    REQUIRE(test::wait_until([&] {
        auto j = engine.get_job(id);
        return j && j->status == JobStatus::Succeeded;
    }));

    auto final_job = engine.get_job(id);
    REQUIRE(final_job.has_value());
    REQUIRE_EQ(invocations.load(), 1);
    REQUIRE_EQ(observed_epoch, int64_t{1});
    REQUIRE_EQ(final_job->lease_epoch, int64_t{1});
    REQUIRE_EQ(final_job->retry_count, 0);

    engine.stop();
}

TEST_CASE("worker_pool", "shutdown_during_execution_preserves_state_integrity") {
    test::TempDbPath db("lf_wp_shutdown");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 2;
    cfg.lease_duration = std::chrono::milliseconds(1000);
    cfg.heartbeat_interval = std::chrono::milliseconds(100);

    LeaseFlow engine(cfg);

    std::mutex mu;
    std::condition_variable cv;
    bool started = false;
    bool allow_finish = false;

    engine.register_handler("SHUTDOWN_SAFE", [&](const std::string&, const JobContext& ctx) {
        {
            std::lock_guard<std::mutex> lock(mu);
            started = true;
        }
        cv.notify_all();

        std::unique_lock<std::mutex> lock(mu);
        cv.wait_for(lock, std::chrono::seconds(2), [&] {
            return allow_finish || ctx.is_stopping();
        });

        // If interrupted before work actually completed, never pretend it succeeded!
        if (!allow_finish && ctx.is_stopping()) {
            return HandlerResult::fail("Interrupted by shutdown before completion");
        }
        return HandlerResult::ok();
    });

    engine.start();
    const JobId id = engine.submit({"SHUTDOWN_SAFE", "", 0, std::nullopt, 2, std::nullopt});

    {
        std::unique_lock<std::mutex> lock(mu);
        REQUIRE(cv.wait_for(lock, std::chrono::seconds(3), [&] { return started; }));
    }

    // Trigger shutdown while handler is actively running
    engine.stop();

    auto job = engine.get_job(id);
    REQUIRE(job.has_value());
    REQUIRE(job->status != JobStatus::Succeeded);
    REQUIRE(job->status == JobStatus::Pending);
    REQUIRE_EQ(job->retry_count, 1);
}
