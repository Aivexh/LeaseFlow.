#pragma once

#include <stdexcept>
#include <string>

namespace leaseflow {

class LeaseFlowError : public std::runtime_error {
public:
    explicit LeaseFlowError(const std::string& message)
        : std::runtime_error(message) {}
};

class ValidationError : public LeaseFlowError {
public:
    explicit ValidationError(const std::string& message)
        : LeaseFlowError(message) {}
};

class DatabaseError : public LeaseFlowError {
public:
    DatabaseError(const std::string& message, int sqlite_code = 0)
        : LeaseFlowError(message), sqlite_code_(sqlite_code) {}

    int sqlite_code() const noexcept { return sqlite_code_; }
    bool is_busy() const noexcept { return sqlite_code_ == 5; } // SQLITE_BUSY == 5

private:
    int sqlite_code_;
};

class NotFoundError : public LeaseFlowError {
public:
    explicit NotFoundError(const std::string& message)
        : LeaseFlowError(message) {}
};

class EngineStateError : public LeaseFlowError {
public:
    explicit EngineStateError(const std::string& message)
        : LeaseFlowError(message) {}
};

} // namespace leaseflow
