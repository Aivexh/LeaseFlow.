#include "test_harness.hpp"

#include "leaseflow/job_store.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>

using namespace leaseflow;

TEST_CASE("cancellation", "only_pending_jobs_can_be_cancelled") {
    test::TempDbPath db("lf_cancel_rules");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    const int64_t t0 = 50000;
    const JobId pending_id = store.submit({"PRINT_MESSAGE", "p", 0, t0, 3, std::nullopt}, t0);
    REQUIRE(store.cancel_job(pending_id, t0 + 1));
    // Re-cancelling terminal job fails
    REQUIRE(!store.cancel_job(pending_id, t0 + 2));
    REQUIRE(store.get_job(pending_id)->status == JobStatus::Cancelled);

    // Running job cannot be cancelled
    const JobId running_id = store.submit({"PRINT_MESSAGE", "r", 0, t0, 3, std::nullopt}, t0);
    auto claimed = store.claim_next_job("w1", std::chrono::milliseconds(1000), t0);
    REQUIRE(claimed.has_value());
    REQUIRE_EQ(claimed->id, running_id);
    REQUIRE(!store.cancel_job(running_id, t0 + 1));
    REQUIRE(store.get_job(running_id)->status == JobStatus::Running);

    // Succeeded job cannot be cancelled
    REQUIRE(store.complete_job(running_id, "w1", claimed->lease_epoch, t0 + 2));
    REQUIRE(!store.cancel_job(running_id, t0 + 3));

    // Nonexistent job returns false
    REQUIRE(!store.cancel_job("missing-job-id", t0));
}

TEST_CASE("cancellation", "cancel_races_atomically_with_claim") {
    test::TempDbPath db("lf_cancel_race");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    int cancel_wins = 0;
    int claim_wins = 0;

    for (int iter = 0; iter < 60; ++iter) {
        const int64_t t0 = 100000 + iter * 1000;
        const JobId id = store.submit({"PRINT_MESSAGE", "race", 0, t0, 3, std::nullopt}, t0);

        std::mutex start_mutex;
        std::condition_variable start_cv;
        int ready = 0;
        bool go = false;

        bool cancelled = false;
        std::optional<Job> claimed;

        std::thread t_cancel([&]() {
            {
                std::unique_lock<std::mutex> lock(start_mutex);
                ++ready;
                start_cv.notify_all();
                start_cv.wait(lock, [&] { return go; });
            }
            cancelled = store.cancel_job(id, t0 + 1);
        });

        std::thread t_claim([&]() {
            {
                std::unique_lock<std::mutex> lock(start_mutex);
                ++ready;
                start_cv.notify_all();
                start_cv.wait(lock, [&] { return go; });
            }
            claimed = store.claim_next_job("w1", std::chrono::milliseconds(1000), t0 + 1);
        });

        {
            std::unique_lock<std::mutex> lock(start_mutex);
            start_cv.wait(lock, [&] { return ready == 2; });
            go = true;
        }
        start_cv.notify_all();

        t_cancel.join();
        t_claim.join();

        // Strictly mutually exclusive: exactly one must win
        const bool claim_won = claimed.has_value() && claimed->id == id;
        REQUIRE(cancelled != claim_won);

        auto final_state = store.get_job(id);
        REQUIRE(final_state.has_value());
        if (cancelled) {
            ++cancel_wins;
            REQUIRE(final_state->status == JobStatus::Cancelled);
        } else {
            ++claim_wins;
            REQUIRE(final_state->status == JobStatus::Running);
            REQUIRE(store.complete_job(id, "w1", claimed->lease_epoch, t0 + 2));
        }
    }

    REQUIRE(cancel_wins + claim_wins == 60);
}
