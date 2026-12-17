#include "test_harness.hpp"

#include "leaseflow/engine.hpp"
#include "leaseflow/job_store.hpp"
#include "leaseflow/retry_policy.hpp"

#include <atomic>

using namespace leaseflow;

TEST_CASE("retries", "exponential_backoff_and_overflow_safety") {
    RetryPolicy policy(std::chrono::milliseconds(500), std::chrono::milliseconds(30000));

    REQUIRE(policy.should_retry(0, 3));
    REQUIRE(policy.should_retry(1, 3));
    REQUIRE(policy.should_retry(2, 3));
    REQUIRE(!policy.should_retry(3, 3));
    REQUIRE(!policy.should_retry(0, 0));

    REQUIRE_EQ(policy.calculate_backoff(0).count(), int64_t{500});
    REQUIRE_EQ(policy.calculate_backoff(1).count(), int64_t{1000});
    REQUIRE_EQ(policy.calculate_backoff(2).count(), int64_t{2000});
    REQUIRE_EQ(policy.calculate_backoff(3).count(), int64_t{4000});
    REQUIRE_EQ(policy.calculate_backoff(6).count(), int64_t{30000});
    REQUIRE_EQ(policy.calculate_backoff(100).count(), int64_t{30000});
}

TEST_CASE("retries", "handler_failure_vs_lease_recovery_semantics") {
    test::TempDbPath db("lf_retry_sem");
    Config cfg;
    cfg.db_path = db.str();

    JobStore store(cfg);
    store.initialize();
    RetryPolicy policy(std::chrono::milliseconds(100), std::chrono::milliseconds(1000));

    const int64_t t0 = 40000;
    const JobId id = store.submit({"INTENTIONAL_FAILURE", "always", 0, t0, 2, std::nullopt}, t0);

    // Attempt 1 fails (retry_count: 0 -> 1, PENDING)
    auto c1 = store.claim_next_job("w1", std::chrono::milliseconds(500), t0);
    REQUIRE(c1.has_value());
    auto d1 = store.fail_job(id, "w1", c1->lease_epoch, "err-1", policy, t0 + 10);
    REQUIRE(d1.accepted);
    REQUIRE(d1.new_status == JobStatus::Pending);
    REQUIRE_EQ(d1.new_retry_count, 1);
    REQUIRE_EQ(d1.next_run_at_ms, t0 + 10 + 100);

    // Attempt 2 claimed, then worker crashes -> lease recovery must NOT increment retry_count!
    auto c2 = store.claim_next_job("w2", std::chrono::milliseconds(100), d1.next_run_at_ms);
    REQUIRE(c2.has_value());
    REQUIRE_EQ(store.recover_expired_leases(d1.next_run_at_ms + 100), std::size_t{1});

    auto after_crash = store.get_job(id);
    REQUIRE(after_crash.has_value());
    REQUIRE(after_crash->status == JobStatus::Pending);
    REQUIRE_EQ(after_crash->retry_count, 1); // unchanged by lease recovery!

    // Attempt 2 executes again and fails (retry_count: 1 -> 2, PENDING)
    auto c3 = store.claim_next_job("w3", std::chrono::milliseconds(500), d1.next_run_at_ms + 100);
    REQUIRE(c3.has_value());
    auto d2 = store.fail_job(id, "w3", c3->lease_epoch, "err-2", policy, d1.next_run_at_ms + 110);
    REQUIRE(d2.accepted);
    REQUIRE(d2.new_status == JobStatus::Pending);
    REQUIRE_EQ(d2.new_retry_count, 2);
    REQUIRE_EQ(d2.next_run_at_ms, d1.next_run_at_ms + 110 + 200);

    // Attempt 3 fails (retry_count: 2 -> 3 > max_retries=2 -> DEAD)
    auto c4 = store.claim_next_job("w4", std::chrono::milliseconds(500), d2.next_run_at_ms);
    REQUIRE(c4.has_value());
    auto d3 = store.fail_job(id, "w4", c4->lease_epoch, "err-3", policy, d2.next_run_at_ms + 10);
    REQUIRE(d3.accepted);
    REQUIRE(d3.new_status == JobStatus::Dead);
    REQUIRE_EQ(d3.new_retry_count, 3);

    auto final_job = store.get_job(id);
    REQUIRE(final_job.has_value());
    REQUIRE(final_job->status == JobStatus::Dead);
    REQUIRE_EQ(*final_job->last_error, std::string("err-3"));
}

TEST_CASE("retries", "temporary_failure_unknown_type_and_throwing_handler") {
    test::TempDbPath db("lf_retry_int");
    Config cfg;
    cfg.db_path = db.str();
    cfg.worker_count = 2;
    cfg.base_retry_delay = std::chrono::milliseconds(30);
    cfg.max_retry_backoff = std::chrono::milliseconds(100);

    LeaseFlow engine(cfg);
    std::atomic<int> throw_attempts{0};
    engine.register_handler("THROW_ONCE", [&](const std::string&, const JobContext& ctx) -> HandlerResult {
        throw_attempts.fetch_add(1, std::memory_order_acq_rel);
        if (ctx.retry_count() == 0) {
            throw std::runtime_error("boom");
        }
        return HandlerResult::ok();
    });

    engine.start();

    const JobId flaky = engine.submit({"INTENTIONAL_FAILURE", "fail_count=2", 0, std::nullopt, 3, std::nullopt});
    const JobId unknown = engine.submit({"UNKNOWN_TYPE", "{}", 0, std::nullopt, 1, std::nullopt});
    const JobId throwing = engine.submit({"THROW_ONCE", "", 0, std::nullopt, 2, std::nullopt});

    REQUIRE(test::wait_until([&] {
        auto f = engine.get_job(flaky);
        auto u = engine.get_job(unknown);
        auto t = engine.get_job(throwing);
        return f && f->status == JobStatus::Succeeded &&
               u && u->status == JobStatus::Dead &&
               t && t->status == JobStatus::Succeeded;
    }));

    REQUIRE_EQ(engine.get_job(flaky)->retry_count, 2);
    REQUIRE_EQ(engine.get_job(unknown)->retry_count, 2);
    REQUIRE_EQ(throw_attempts.load(), 2);

    engine.stop();
}
