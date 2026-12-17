#include "test_harness.hpp"

#include "leaseflow/engine.hpp"
#include "leaseflow/job_store.hpp"

using namespace leaseflow;

TEST_CASE("recovery", "expired_recovery_preserves_retry_count_and_is_idempotent") {
    test::TempDbPath db("lf_rec_idem");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    const int64_t t0 = 30000;
    const JobId expired_id = store.submit({"PRINT_MESSAGE", "crashed", 0, t0, 3, std::nullopt}, t0);
    const JobId active_id = store.submit({"PRINT_MESSAGE", "healthy", 0, t0, 3, std::nullopt}, t0);

    auto c1 = store.claim_next_job("dead-worker", std::chrono::milliseconds(100), t0);
    auto c2 = store.claim_next_job("live-worker", std::chrono::milliseconds(1000), t0);
    REQUIRE(c1.has_value());
    REQUIRE(c2.has_value());

    // Simulate one prior handler failure on expired_id? No, verify retry_count stays 0 here,
    // and then test with a prior retry_count > 0 separately.
    REQUIRE_EQ(store.recover_expired_leases(t0 + 150), std::size_t{1});
    // Running reaper again must be idempotent
    REQUIRE_EQ(store.recover_expired_leases(t0 + 150), std::size_t{0});

    auto rec = store.get_job(expired_id);
    REQUIRE(rec.has_value());
    REQUIRE(rec->status == JobStatus::Pending);
    REQUIRE(!rec->worker_id.has_value());
    REQUIRE(!rec->lease_expires_at_ms.has_value());
    REQUIRE_EQ(rec->lease_epoch, int64_t{1});
    REQUIRE_EQ(rec->retry_count, 0);
    REQUIRE_EQ(rec->run_at_ms, t0 + 150);

    // Unexpired active job remains RUNNING
    auto active = store.get_job(active_id);
    REQUIRE(active.has_value());
    REQUIRE(active->status == JobStatus::Running);
    REQUIRE_EQ(*active->worker_id, std::string("live-worker"));

    // Reclaiming increments lease_epoch to 2
    auto reclaim = store.claim_next_job("new-worker", std::chrono::milliseconds(500), t0 + 150);
    REQUIRE(reclaim.has_value());
    REQUIRE_EQ(reclaim->id, expired_id);
    REQUIRE_EQ(reclaim->lease_epoch, int64_t{2});
}

TEST_CASE("recovery", "startup_recovery_and_persistence_across_restart") {
    test::TempDbPath db("lf_startup_rec");

    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 2;
    cfg.lease_duration = std::chrono::milliseconds(500);
    cfg.heartbeat_interval = std::chrono::milliseconds(100);
    cfg.reaper_interval = std::chrono::milliseconds(5000); // Long reaper interval to prove startup sweep ran immediately!

    JobId expired_id;
    JobId completed_id;

    {
        JobStore store(cfg);
        store.initialize();

        const int64_t past_ms = now_epoch_ms() - 5000;
        expired_id = store.submit({"PRINT_MESSAGE", "abandoned", 0, past_ms, 3, "rec-1"}, past_ms);
        auto c = store.claim_next_job("crashed-process-worker", std::chrono::milliseconds(100), past_ms);
        REQUIRE(c.has_value());
        REQUIRE_EQ(c->lease_epoch, int64_t{1});

        completed_id = store.submit({"PRINT_MESSAGE", "already-done", 0, past_ms, 3, "rec-2"}, past_ms);
        auto c_done = store.claim_next_job("old-worker", std::chrono::milliseconds(10000), past_ms);
        REQUIRE(c_done.has_value());
        REQUIRE(store.complete_job(completed_id, "old-worker", 1, past_ms + 10));
    }

    // Start a fresh LeaseFlow engine instance pointing at the same SQLite DB
    {
        LeaseFlow engine(cfg);
        engine.start();

        REQUIRE(test::wait_until([&] {
            auto j = engine.get_job(expired_id);
            return j && j->status == JobStatus::Succeeded;
        }));

        auto recovered = engine.get_job(expired_id);
        REQUIRE(recovered.has_value());
        REQUIRE(recovered->status == JobStatus::Succeeded);
        REQUIRE_EQ(recovered->lease_epoch, int64_t{2});
        REQUIRE_EQ(recovered->retry_count, 0);

        auto retained = engine.get_job(completed_id);
        REQUIRE(retained.has_value());
        REQUIRE(retained->status == JobStatus::Succeeded);
        REQUIRE_EQ(retained->lease_epoch, int64_t{1});

        engine.stop();
    }
}
