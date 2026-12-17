#include "test_harness.hpp"

#include "leaseflow/job_store.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

using namespace leaseflow;

TEST_CASE("claiming", "priority_and_run_at_ordering") {
    test::TempDbPath db("lf_prio");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    const int64_t now_ms = 50000;
    const JobId low = store.submit({"PRINT_MESSAGE", "low", 1, now_ms, 3, std::nullopt}, now_ms);
    const JobId high = store.submit({"PRINT_MESSAGE", "high", 10, now_ms, 3, std::nullopt}, now_ms);
    const JobId future = store.submit({"PRINT_MESSAGE", "future", 100, now_ms + 5000, 3, std::nullopt}, now_ms);
    const JobId tie_earlier = store.submit({"PRINT_MESSAGE", "tie1", 5, now_ms - 100, 3, std::nullopt}, now_ms);
    const JobId tie_later = store.submit({"PRINT_MESSAGE", "tie2", 5, now_ms, 3, std::nullopt}, now_ms);

    const auto lease = std::chrono::milliseconds(1000);
    auto c1 = store.claim_next_job("w1", lease, now_ms);
    REQUIRE(c1.has_value());
    REQUIRE_EQ(c1->id, high);
    REQUIRE(c1->status == JobStatus::Running);
    REQUIRE_EQ(c1->lease_epoch, int64_t{1});

    auto c2 = store.claim_next_job("w1", lease, now_ms);
    REQUIRE(c2.has_value());
    REQUIRE_EQ(c2->id, tie_earlier);

    auto c3 = store.claim_next_job("w1", lease, now_ms);
    REQUIRE(c3.has_value());
    REQUIRE_EQ(c3->id, tie_later);

    auto c4 = store.claim_next_job("w1", lease, now_ms);
    REQUIRE(c4.has_value());
    REQUIRE_EQ(c4->id, low);

    // Future job must NOT be claimed before run_at
    REQUIRE(!store.claim_next_job("w1", lease, now_ms).has_value());

    // Once time reaches future run_at, it becomes claimable
    auto c5 = store.claim_next_job("w1", lease, now_ms + 5000);
    REQUIRE(c5.has_value());
    REQUIRE_EQ(c5->id, future);
}

TEST_CASE("claiming", "concurrent_threads_never_double_claim") {
    test::TempDbPath db("lf_race_claim");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    constexpr int kJobCount = 40;
    constexpr int kThreadCount = 8;
    const int64_t now_ms = 100000;

    for (int i = 0; i < kJobCount; ++i) {
        store.submit({"PRINT_MESSAGE", std::to_string(i), i % 5, now_ms, 3, std::nullopt}, now_ms);
    }

    std::mutex start_mutex;
    std::condition_variable start_cv;
    bool go = false;
    std::atomic<int> ready_count{0};

    std::mutex results_mutex;
    std::vector<JobId> claimed_ids;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreadCount; ++t) {
        threads.emplace_back([&, t]() {
            {
                std::unique_lock<std::mutex> lock(start_mutex);
                ready_count.fetch_add(1, std::memory_order_acq_rel);
                start_cv.wait(lock, [&] { return go; });
            }
            const WorkerId wid = "claimer-" + std::to_string(t);
            while (auto job = store.claim_next_job(wid, std::chrono::milliseconds(5000), now_ms)) {
                REQUIRE_EQ(job->lease_epoch, int64_t{1});
                std::lock_guard<std::mutex> lock(results_mutex);
                claimed_ids.push_back(job->id);
            }
        });
    }

    REQUIRE(test::wait_until([&] { return ready_count.load(std::memory_order_acquire) == kThreadCount; }));
    {
        std::lock_guard<std::mutex> lock(start_mutex);
        go = true;
    }
    start_cv.notify_all();

    for (auto& th : threads) {
        th.join();
    }

    REQUIRE_EQ(claimed_ids.size(), static_cast<std::size_t>(kJobCount));
    std::set<JobId> unique_ids(claimed_ids.begin(), claimed_ids.end());
    REQUIRE_EQ(unique_ids.size(), static_cast<std::size_t>(kJobCount));
}
