#pragma once

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace leaseflow::test {

struct TestCase {
    std::string suite;
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> cases;
    return cases;
}

struct Registrar {
    Registrar(std::string suite, std::string name, std::function<void()> fn) {
        registry().push_back(TestCase{std::move(suite), std::move(name), std::move(fn)});
    }
};

class AssertionFailure : public std::runtime_error {
public:
    explicit AssertionFailure(const std::string& msg) : std::runtime_error(msg) {}
};

inline void fail(const char* file, int line, const std::string& msg) {
    std::ostringstream oss;
    oss << file << ":" << line << ": " << msg;
    throw AssertionFailure(oss.str());
}

class TempDbPath {
public:
    explicit TempDbPath(const std::string& prefix) {
        static int counter = 0;
        const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        const std::filesystem::path dir = std::filesystem::temp_directory_path();
        path_ = (dir / (prefix + "_" + std::to_string(now) + "_" + std::to_string(++counter) + ".db")).string();
        cleanup();
    }

    ~TempDbPath() {
        cleanup();
    }

    TempDbPath(const TempDbPath&) = delete;
    TempDbPath& operator=(const TempDbPath&) = delete;

    const std::string& str() const noexcept { return path_; }

private:
    void cleanup() const noexcept {
        std::remove(path_.c_str());
        std::remove((path_ + "-wal").c_str());
        std::remove((path_ + "-shm").c_str());
    }

    std::string path_;
};

template <typename Pred>
inline bool wait_until(Pred&& pred,
                       std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

} // namespace leaseflow::test

#define LEASEFLOW_CONCAT_INNER(a, b) a##b
#define LEASEFLOW_CONCAT(a, b) LEASEFLOW_CONCAT_INNER(a, b)

#define TEST_CASE(suite_name, test_name)                                           \
    static void LEASEFLOW_CONCAT(lf_test_fn_, __LINE__)();                         \
    static ::leaseflow::test::Registrar LEASEFLOW_CONCAT(lf_test_reg_, __LINE__)(  \
        suite_name, test_name, &LEASEFLOW_CONCAT(lf_test_fn_, __LINE__));          \
    static void LEASEFLOW_CONCAT(lf_test_fn_, __LINE__)()

#define REQUIRE(cond)                                                              \
    do {                                                                           \
        if (!(cond)) {                                                             \
            ::leaseflow::test::fail(__FILE__, __LINE__, "Assertion failed: " #cond); \
        }                                                                          \
    } while (false)

#define REQUIRE_EQ(lhs, rhs)                                                       \
    do {                                                                           \
        const auto& _lhs = (lhs);                                                  \
        const auto& _rhs = (rhs);                                                  \
        if (!(_lhs == _rhs)) {                                                     \
            std::ostringstream _oss;                                               \
            _oss << "Expected (" #lhs ") == (" #rhs ")";                           \
            ::leaseflow::test::fail(__FILE__, __LINE__, _oss.str());               \
        }                                                                          \
    } while (false)

#define REQUIRE_THROWS(expr, ExcType)                                              \
    do {                                                                           \
        bool _caught = false;                                                      \
        try {                                                                      \
            (void)(expr);                                                          \
        } catch (const ExcType&) {                                                 \
            _caught = true;                                                        \
        }                                                                          \
        if (!_caught) {                                                            \
            ::leaseflow::test::fail(                                               \
                __FILE__, __LINE__, "Expected exception " #ExcType " from " #expr); \
        }                                                                          \
    } while (false)
