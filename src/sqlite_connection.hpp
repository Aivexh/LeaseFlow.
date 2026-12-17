#pragma once

#include "leaseflow/errors.hpp"

#include <sqlite3.h>

#include <cstdint>
#include <optional>
#include <string>

namespace leaseflow {

enum class TransactionMode {
    Deferred,
    Immediate,
    Exclusive
};

class SqliteStatement;

class SqliteConnection {
public:
    SqliteConnection() = default;
    ~SqliteConnection();

    SqliteConnection(const SqliteConnection&) = delete;
    SqliteConnection& operator=(const SqliteConnection&) = delete;

    void open(const std::string& path, int busy_timeout_ms);
    void close() noexcept;
    bool is_open() const noexcept { return db_ != nullptr; }

    void exec(const std::string& sql);
    int changes() const noexcept;
    sqlite3* raw() const noexcept { return db_; }

    SqliteStatement prepare(const std::string& sql) const;

private:
    sqlite3* db_ = nullptr;
};

class SqliteStatement {
public:
    SqliteStatement(sqlite3* db, const std::string& sql);
    ~SqliteStatement();

    SqliteStatement(const SqliteStatement&) = delete;
    SqliteStatement& operator=(const SqliteStatement&) = delete;
    SqliteStatement(SqliteStatement&& other) noexcept;
    SqliteStatement& operator=(SqliteStatement&& other) noexcept;

    void bind_text(int index, const std::string& value);
    void bind_optional_text(int index, const std::optional<std::string>& value);
    void bind_null(int index);
    void bind_int(int index, int value);
    void bind_int64(int index, int64_t value);
    void bind_optional_int64(int index, const std::optional<int64_t>& value);

    // Returns true if SQLITE_ROW, false if SQLITE_DONE. Throws DatabaseError otherwise.
    bool step();
    void reset();

    bool column_is_null(int col) const;
    std::string column_text(int col) const;
    std::optional<std::string> column_optional_text(int col) const;
    int column_int(int col) const;
    int64_t column_int64(int col) const;
    std::optional<int64_t> column_optional_int64(int col) const;

private:
    [[noreturn]] void throw_error(int rc, const char* context) const;

    sqlite3* db_ = nullptr;
    sqlite3_stmt* stmt_ = nullptr;
};

class SqliteTransaction {
public:
    explicit SqliteTransaction(SqliteConnection& conn,
                               TransactionMode mode = TransactionMode::Immediate);
    ~SqliteTransaction();

    SqliteTransaction(const SqliteTransaction&) = delete;
    SqliteTransaction& operator=(const SqliteTransaction&) = delete;

    void commit();
    void rollback() noexcept;

private:
    SqliteConnection& conn_;
    bool active_ = false;
};

} // namespace leaseflow
