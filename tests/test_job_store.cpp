#include "test_harness.hpp"

#include "leaseflow/errors.hpp"
#include "leaseflow/job_store.hpp"
#include "sqlite_connection.hpp"

using namespace leaseflow;

TEST_CASE("job_store", "schema_wal_and_indexes") {
    test::TempDbPath db("lf_schema");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    SqliteConnection inspect;
    inspect.open(db.str(), 1000);

    auto mode_stmt = inspect.prepare("PRAGMA journal_mode;");
    REQUIRE(mode_stmt.step());
    REQUIRE_EQ(mode_stmt.column_text(0), std::string("wal"));

    auto idx_stmt = inspect.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'jobs';");
    bool has_pending = false;
    bool has_lease = false;
    bool has_idem = false;
    while (idx_stmt.step()) {
        const std::string name = idx_stmt.column_text(0);
        if (name == "idx_jobs_pending") has_pending = true;
        if (name == "idx_jobs_lease") has_lease = true;
        if (name == "idx_jobs_idempotency") has_idem = true;
    }
    REQUIRE(has_pending);
    REQUIRE(has_lease);
    REQUIRE(has_idem);
}

TEST_CASE("job_store", "submit_get_and_list") {
    test::TempDbPath db("lf_submit");
    Config cfg;
    cfg.db_path = db.str();
    cfg.default_max_retries = 4;

    JobStore store(cfg);
    store.initialize();

    JobRequest req;
    req.job_type = "PRINT_MESSAGE";
    req.payload = "hello";
    req.priority = 7;

    const JobId id = store.submit(req, 100000);
    REQUIRE(!id.empty());

    auto loaded = store.get_job(id);
    REQUIRE(loaded.has_value());
    REQUIRE_EQ(loaded->id, id);
    REQUIRE_EQ(loaded->job_type, std::string("PRINT_MESSAGE"));
    REQUIRE_EQ(loaded->payload, std::string("hello"));
    REQUIRE(loaded->status == JobStatus::Pending);
    REQUIRE_EQ(loaded->priority, 7);
    REQUIRE_EQ(loaded->created_at_ms, int64_t{100000});
    REQUIRE_EQ(loaded->run_at_ms, int64_t{100000});
    REQUIRE_EQ(loaded->lease_epoch, int64_t{0});
    REQUIRE_EQ(loaded->retry_count, 0);
    REQUIRE_EQ(loaded->max_retries, 4);
    REQUIRE(!loaded->worker_id.has_value());
    REQUIRE(!loaded->lease_expires_at_ms.has_value());
    REQUIRE(!loaded->idempotency_key.has_value());

    REQUIRE(!store.get_job("nonexistent-id").has_value());

    auto pending = store.list_jobs(JobStatus::Pending);
    REQUIRE_EQ(pending.size(), std::size_t{1});
    REQUIRE(store.list_jobs(JobStatus::Running).empty());
}

TEST_CASE("job_store", "validation_errors") {
    test::TempDbPath db("lf_val");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    REQUIRE_THROWS(store.submit(JobRequest{"", "x", 0, std::nullopt, std::nullopt, std::nullopt}),
                   ValidationError);
    REQUIRE_THROWS(store.submit(JobRequest{"PRINT_MESSAGE", "x", 0, std::nullopt, -1, std::nullopt}),
                   ValidationError);
    REQUIRE_THROWS(store.submit(JobRequest{"PRINT_MESSAGE", "x", 0, std::nullopt, 1, std::string("")}),
                   ValidationError);
}

TEST_CASE("job_store", "sqlite_busy_handled_safely") {
    test::TempDbPath db("lf_busy");
    Config cfg;
    cfg.db_path = db.str();
    cfg.sqlite_busy_timeout_ms = 20;

    JobStore store(cfg);
    store.initialize();

    SqliteConnection locker;
    locker.open(db.str(), 20);
    {
        SqliteTransaction exclusive_txn(locker, TransactionMode::Exclusive);

        bool caught_busy = false;
        try {
            store.submit(JobRequest{"PRINT_MESSAGE", "blocked", 0, std::nullopt, std::nullopt, std::nullopt});
        } catch (const DatabaseError& ex) {
            caught_busy = ex.is_busy();
        }
        REQUIRE(caught_busy);
    }

    // After the external lock releases, subsequent operations must succeed cleanly.
    const JobId id = store.submit(JobRequest{"PRINT_MESSAGE", "unblocked", 0, std::nullopt, std::nullopt, std::nullopt});
    REQUIRE(store.get_job(id).has_value());
}
