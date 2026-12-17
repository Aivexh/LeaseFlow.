#include "test_harness.hpp"

#include "leaseflow/job_store.hpp"
#include "leaseflow/retry_policy.hpp"

#include <atomic>
#include <thread>

using namespace leaseflow;

TEST_CASE("leases", "epoch_fencing_and_stale_worker_rejection") {
    test::TempDbPath db("lf_fence");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    const int64_t t0 = 10000;
    const JobId id = store.submit({"PRINT_MESSAGE", "fence", 0, t0, 3, std::nullopt}, t0);

    // Worker A claims at epoch 1
    auto claim1 = store.claim_next_job("worker-A", std::chrono::milliseconds(500), t0);
    REQUIRE(claim1.has_value());
    REQUIRE_EQ(claim1->lease_epoch, int64_t{1});
    REQUIRE_EQ(*claim1->worker_id, std::string("worker-A"));

    // Valid heartbeat extends lease
    REQUIRE(store.renew_lease(id, "worker-A", 1, std::chrono::milliseconds(500), t0 + 200));
    auto after_hb = store.get_job(id);
    REQUIRE(after_hb.has_value());
    REQUIRE_EQ(*after_hb->lease_expires_at_ms, t0 + 700);

    // Simulate lease expiry at t0 + 700 and recovery
    REQUIRE_EQ(store.recover_expired_leases(t0 + 700), std::size_t{1});

    // Worker B reclaims at epoch 2
    auto claim2 = store.claim_next_job("worker-B", std::chrono::milliseconds(500), t0 + 700);
    REQUIRE(claim2.has_value());
    REQUIRE_EQ(claim2->lease_epoch, int64_t{2});
    REQUIRE_EQ(*claim2->worker_id, std::string("worker-B"));

    // Stale Worker A (epoch 1) MUST be rejected on heartbeat, completion, and failure
    REQUIRE(!store.renew_lease(id, "worker-A", 1, std::chrono::milliseconds(500), t0 + 750));
    REQUIRE(!store.complete_job(id, "worker-A", 1, t0 + 750));

    RetryPolicy policy;
    auto stale_fail = store.fail_job(id, "worker-A", 1, "stale error", policy, t0 + 750);
    REQUIRE(!stale_fail.accepted);

    // Worker B's state must remain untouched (still RUNNING, epoch 2, retry_count 0)
    auto current = store.get_job(id);
    REQUIRE(current.has_value());
    REQUIRE(current->status == JobStatus::Running);
    REQUIRE_EQ(*current->worker_id, std::string("worker-B"));
    REQUIRE_EQ(current->lease_epoch, int64_t{2});
    REQUIRE_EQ(current->retry_count, 0);
    REQUIRE(!current->last_error.has_value());

    // Valid Worker B completion succeeds
    REQUIRE(store.complete_job(id, "worker-B", 2, t0 + 800));
    auto done = store.get_job(id);
    REQUIRE(done.has_value());
    REQUIRE(done->status == JobStatus::Succeeded);
}

TEST_CASE("leases", "expired_lease_rejects_completion_and_failure_before_reaper") {
    test::TempDbPath db("lf_expired_reject");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    const int64_t t0 = 20000;
    const JobId id = store.submit({"PRINT_MESSAGE", "x", 0, t0, 3, std::nullopt}, t0);
    auto claim = store.claim_next_job("worker-A", std::chrono::milliseconds(100), t0);
    REQUIRE(claim.has_value());

    // At t0 + 100, lease has expired (lease_expires_at == t0 + 100)
    REQUIRE(!store.renew_lease(id, "worker-A", 1, std::chrono::milliseconds(100), t0 + 100));
    REQUIRE(!store.complete_job(id, "worker-A", 1, t0 + 100));

    RetryPolicy policy;
    auto fail_res = store.fail_job(id, "worker-A", 1, "too late", policy, t0 + 100);
    REQUIRE(!fail_res.accepted);

    auto job = store.get_job(id);
    REQUIRE(job.has_value());
    REQUIRE(job->status == JobStatus::Running);
}

TEST_CASE("leases", "heartbeat_vs_recovery_race_safety") {
    test::TempDbPath db("lf_hb_rec_race");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();

    for (int iter = 0; iter < 50; ++iter) {
        const int64_t t0 = 100000 + iter * 1000;
        const JobId id = store.submit({"PRINT_MESSAGE", "race", 0, t0, 3, std::nullopt}, t0);
        auto claim = store.claim_next_job("worker-A", std::chrono::milliseconds(50), t0);
        REQUIRE(claim.has_value());

        std::atomic<bool> hb_ok{false};
        std::atomic<std::size_t> recovered{0};

        std::thread t_hb([&]() {
            hb_ok.store(store.renew_lease(id, "worker-A", claim->lease_epoch,
                                          std::chrono::milliseconds(50), t0 + 50));
        });
        std::thread t_rec([&]() {
            recovered.store(store.recover_expired_leases(t0 + 50));
        });
        t_hb.join();
        t_rec.join();

        // At exact boundary t0 + 50, lease_expires_at > now is false and <= now is true:
        // heartbeat must fail and recovery must recover once (and never corrupt).
        auto j = store.get_job(id);
        REQUIRE(j.has_value());
        REQUIRE(j->status == JobStatus::Pending);
        REQUIRE_EQ(j->retry_count, 0);
        REQUIRE_EQ(recovered.load(), std::size_t{1});
        REQUIRE(!hb_ok.load());

        // Clean up job so next iteration focuses on fresh job
        REQUIRE(store.cancel_job(id, t0 + 51));
    }
}
