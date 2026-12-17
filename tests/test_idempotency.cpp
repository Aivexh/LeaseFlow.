#include "test_harness.hpp"

#include "leaseflow/job_store.hpp"
#include "sqlite_connection.hpp"

#include <condition_variable>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

using namespace leaseflow;

TEST_CASE("idempotency", "null_absent_keys_and_unique_enforcement") {
    test::TempDbPath db("lf_idem_null");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    // Multiple jobs without idempotency key must all succeed and store SQL NULL
    const JobId no_key_1 = store.submit({"PRINT_MESSAGE", "a", 0, std::nullopt, std::nullopt, std::nullopt});
    const JobId no_key_2 = store.submit({"PRINT_MESSAGE", "b", 0, std::nullopt, std::nullopt, std::nullopt});
    REQUIRE(no_key_1 != no_key_2);

    SqliteConnection inspect;
    inspect.open(db.str(), 1000);
    auto stmt = inspect.prepare("SELECT typeof(idempotency_key) FROM jobs WHERE id = ?;");
    stmt.bind_text(1, no_key_1);
    REQUIRE(stmt.step());
    REQUIRE_EQ(stmt.column_text(0), std::string("null"));

    // Duplicate idempotency key returns existing job ID
    const JobId first = store.submit({"PRINT_MESSAGE", "one", 0, std::nullopt, std::nullopt, "order-42"});
    const JobId second = store.submit({"PRINT_MESSAGE", "two", 99, std::nullopt, std::nullopt, "order-42"});
    const JobId other = store.submit({"PRINT_MESSAGE", "three", 0, std::nullopt, std::nullopt, "order-43"});

    REQUIRE_EQ(first, second);
    REQUIRE(first != other);
    REQUIRE_EQ(store.list_all_jobs().size(), std::size_t{4});
}

TEST_CASE("idempotency", "concurrent_duplicate_submissions_produce_single_job") {
    test::TempDbPath db("lf_idem_conc");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    constexpr int kThreads = 8;
    std::mutex start_mutex;
    std::condition_variable start_cv;
    bool go = false;
    int ready = 0;

    std::vector<JobId> returned(kThreads);
    std::vector<std::thread> threads;
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i]() {
            {
                std::unique_lock<std::mutex> lock(start_mutex);
                ++ready;
                start_cv.notify_all();
                start_cv.wait(lock, [&] { return go; });
            }
            returned[i] = store.submit(
                {"PRINT_MESSAGE", "dup", 0, std::nullopt, std::nullopt, "concurrent-key"});
        });
    }

    {
        std::unique_lock<std::mutex> lock(start_mutex);
        start_cv.wait(lock, [&] { return ready == kThreads; });
        go = true;
    }
    start_cv.notify_all();

    for (auto& t : threads) {
        t.join();
    }

    std::set<JobId> unique_ids(returned.begin(), returned.end());
    REQUIRE_EQ(unique_ids.size(), std::size_t{1});
    REQUIRE_EQ(store.list_all_jobs().size(), std::size_t{1});
}
