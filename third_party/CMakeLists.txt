cmake_minimum_required(VERSION 3.16)
project(LeaseFlow VERSION 1.0.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(LEASEFLOW_BUILD_TESTS "Build LeaseFlow unit and integration tests" ON)
option(LEASEFLOW_BUILD_EXAMPLES "Build LeaseFlow example executables" ON)
option(LEASEFLOW_ENABLE_TSAN "Enable ThreadSanitizer where supported" OFF)
option(LEASEFLOW_USE_BUNDLED_SQLITE "Use bundled SQLite3 amalgamation if present" OFF)

find_package(Threads REQUIRED)

if(NOT LEASEFLOW_USE_BUNDLED_SQLITE)
    find_package(SQLite3 QUIET)
endif()

if(SQLite3_FOUND AND NOT LEASEFLOW_USE_BUNDLED_SQLITE)
    message(STATUS "LeaseFlow: Using system SQLite3 (${SQLite3_VERSION})")
    set(LEASEFLOW_SQLITE_TARGET SQLite::SQLite3)
elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/sqlite3/sqlite3.c")
    message(STATUS "LeaseFlow: Using bundled SQLite3 amalgamation")
    add_library(leaseflow_sqlite3 STATIC
        third_party/sqlite3/sqlite3.c
    )
    target_include_directories(leaseflow_sqlite3 PUBLIC
        "${CMAKE_CURRENT_SOURCE_DIR}/third_party/sqlite3"
    )
    target_compile_definitions(leaseflow_sqlite3 PRIVATE
        SQLITE_THREADSAFE=1
    )
    if(MSVC)
        target_compile_options(leaseflow_sqlite3 PRIVATE /w)
    else()
        target_compile_options(leaseflow_sqlite3 PRIVATE -w)
    endif()
    set(LEASEFLOW_SQLITE_TARGET leaseflow_sqlite3)
else()
    message(FATAL_ERROR
        "SQLite3 development files were not found and bundled third_party/sqlite3/sqlite3.c is missing."
    )
endif()

add_library(leaseflow_warnings INTERFACE)
if(MSVC)
    target_compile_options(leaseflow_warnings INTERFACE /W4 /permissive- /EHsc)
    target_compile_definitions(leaseflow_warnings INTERFACE NOMINMAX WIN32_LEAN_AND_MEAN)
else()
    target_compile_options(leaseflow_warnings INTERFACE -Wall -Wextra -Wpedantic)
endif()

if(LEASEFLOW_ENABLE_TSAN)
    if(MSVC)
        message(WARNING "ThreadSanitizer is not supported with MSVC; ignoring LEASEFLOW_ENABLE_TSAN=ON")
    else()
        message(STATUS "LeaseFlow: Enabling ThreadSanitizer")
        target_compile_options(leaseflow_warnings INTERFACE -fsanitize=thread -g -O1 -fno-omit-frame-pointer)
        target_link_options(leaseflow_warnings INTERFACE -fsanitize=thread)
    endif()
endif()

add_library(leaseflow_core STATIC
    src/engine.cpp
    src/handlers.cpp
    src/job_store.cpp
    src/lease_manager.cpp
    src/lease_reaper.cpp
    src/retry_policy.cpp
    src/scheduler.cpp
    src/sqlite_connection.cpp
    src/worker.cpp
    src/worker_pool.cpp
)

target_include_directories(leaseflow_core
    PUBLIC
        "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
)

target_link_libraries(leaseflow_core
    PUBLIC
        Threads::Threads
    PRIVATE
        ${LEASEFLOW_SQLITE_TARGET}
        leaseflow_warnings
)

add_executable(leaseflow
    src/main.cpp
)
target_link_libraries(leaseflow PRIVATE leaseflow_core leaseflow_warnings)

if(LEASEFLOW_BUILD_EXAMPLES)
    add_executable(basic_example examples/basic_example.cpp)
    target_link_libraries(basic_example PRIVATE leaseflow_core leaseflow_warnings)

    add_executable(retry_example examples/retry_example.cpp)
    target_link_libraries(retry_example PRIVATE leaseflow_core leaseflow_warnings)
endif()

if(LEASEFLOW_BUILD_TESTS)
    enable_testing()
    add_executable(leaseflow_tests
        tests/test_main.cpp
        tests/test_job_store.cpp
        tests/test_claiming.cpp
        tests/test_leases.cpp
        tests/test_recovery.cpp
        tests/test_retries.cpp
        tests/test_idempotency.cpp
        tests/test_cancellation.cpp
        tests/test_scheduler.cpp
        tests/test_worker_pool.cpp
    )
    target_include_directories(leaseflow_tests PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/tests"
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
    )
    target_link_libraries(leaseflow_tests PRIVATE leaseflow_core ${LEASEFLOW_SQLITE_TARGET} leaseflow_warnings)

    foreach(suite
        job_store
        claiming
        leases
        recovery
        retries
        idempotency
        cancellation
        scheduler
        worker_pool
    )
        add_test(NAME "leaseflow.${suite}" COMMAND leaseflow_tests --suite "${suite}")
    endforeach()
endif()
