#include "test_harness.hpp"

#include <iostream>
#include <optional>
#include <string>

int main(int argc, char* argv[]) {
    std::optional<std::string> suite_filter;
    for (int i = 1; i < argc; ++i) {
        if (std::string(argv[i]) == "--suite" && i + 1 < argc) {
            suite_filter = argv[i + 1];
            ++i;
        }
    }

    int total = 0;
    int passed = 0;
    int failed = 0;

    for (const auto& tc : leaseflow::test::registry()) {
        if (suite_filter.has_value() && tc.suite != *suite_filter) {
            continue;
        }
        ++total;
        try {
            tc.fn();
            ++passed;
            std::cout << "[PASS] " << tc.suite << "." << tc.name << "\n";
        } catch (const std::exception& ex) {
            ++failed;
            std::cerr << "[FAIL] " << tc.suite << "." << tc.name << ": " << ex.what() << "\n";
        } catch (...) {
            ++failed;
            std::cerr << "[FAIL] " << tc.suite << "." << tc.name << ": unknown exception\n";
        }
    }

    std::cout << "Summary: " << passed << "/" << total << " passed";
    if (failed > 0) {
        std::cout << ", " << failed << " failed";
    }
    std::cout << "\n";

    if (total == 0) {
        std::cerr << "No tests matched!\n";
        return 1;
    }
    return failed == 0 ? 0 : 1;
}
