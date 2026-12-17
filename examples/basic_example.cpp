#include "leaseflow/engine.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <iostream>
#include <mutex>

int main() {
    const std::string db_path = "basic_example.db";
    std::remove(db_path.c_str());

    leaseflow::Config config;
    config.db_path = db_path;
    config.worker_count = 2;

    {
        leaseflow::LeaseFlow engine(config);

        std::mutex mutex;
        std::condition_variable cv;
        int finished = 0;

        engine.register_handler("GREET", [&](const std::string& payload, const leaseflow::JobContext& ctx) {
            std::cout << "Worker " << ctx.worker_id() << " greeting: " << payload << "\n";
            {
                std::lock_guard<std::mutex> lock(mutex);
                ++finished;
            }
            cv.notify_all();
            return leaseflow::HandlerResult::ok();
        });

        engine.start();

        const auto id1 = engine.submit({"GREET", "Hello from LeaseFlow", 10, std::nullopt, std::nullopt, "greet-1"});
        const auto id2 = engine.submit({"GREET", "High-priority task", 20, std::nullopt, std::nullopt, "greet-2"});

        {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait_for(lock, std::chrono::seconds(5), [&] { return finished == 2; });
        }

        engine.stop();

        for (const auto& id : {id1, id2}) {
            if (auto job = engine.get_job(id)) {
                std::cout << "Job " << job->id << " status=" << leaseflow::to_string(job->status) << "\n";
            }
        }
    }

    std::remove(db_path.c_str());
    std::remove((db_path + "-wal").c_str());
    std::remove((db_path + "-shm").c_str());
    return 0;
}
