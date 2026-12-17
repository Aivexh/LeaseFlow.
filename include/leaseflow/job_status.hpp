#pragma once

#include <string>

namespace leaseflow {

enum class JobStatus {
    Pending,
    Running,
    Succeeded,
    Dead,
    Cancelled
};

inline std::string to_string(JobStatus status) {
    switch (status) {
        case JobStatus::Pending:
            return "PENDING";
        case JobStatus::Running:
            return "RUNNING";
        case JobStatus::Succeeded:
            return "SUCCEEDED";
        case JobStatus::Dead:
            return "DEAD";
        case JobStatus::Cancelled:
            return "CANCELLED";
    }
    return "UNKNOWN";
}

inline JobStatus job_status_from_string(const std::string& value) {
    if (value == "PENDING") return JobStatus::Pending;
    if (value == "RUNNING") return JobStatus::Running;
    if (value == "SUCCEEDED") return JobStatus::Succeeded;
    if (value == "DEAD") return JobStatus::Dead;
    if (value == "CANCELLED") return JobStatus::Cancelled;
    return JobStatus::Dead;
}

inline bool is_terminal(JobStatus status) noexcept {
    return status == JobStatus::Succeeded ||
           status == JobStatus::Dead ||
           status == JobStatus::Cancelled;
}

} // namespace leaseflow
