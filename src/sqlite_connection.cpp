#include "sqlite_connection.hpp"

#include <utility>

namespace leaseflow {

SqliteConnection::~SqliteConnection() {
    close();
}

void SqliteConnection::open(const std::string& path, int busy_timeout_ms) {
    close();

    sqlite3* raw_db = nullptr;
    const int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;
    const int rc = sqlite3_open_v2(path.c_str(), &raw_db, flags, nullptr);
    if (rc != SQLITE_OK) {
        std::string msg = raw_db != nullptr ? sqlite3_errmsg(raw_db) : "Failed to open SQLite database";
        if (raw_db != nullptr) {
            sqlite3_close_v2(raw_db);
        }
        throw DatabaseError("sqlite3_open_v2 failed: " + msg, rc);
    }

    db_ = raw_db;
    sqlite3_busy_timeout(db_, busy_timeout_ms);

    try {
        exec("PRAGMA journal_mode = WAL;");
        exec("PRAGMA synchronous = NORMAL;");
        exec("PRAGMA foreign_keys = ON;");
    } catch (...) {
        close();
        throw;
    }
}

void SqliteConnection::close() noexcept {
    if (db_ != nullptr) {
        sqlite3_close_v2(db_);
        db_ = nullptr;
    }
}

void SqliteConnection::exec(const std::string& sql) {
    if (db_ == nullptr) {
        throw DatabaseError("Cannot execute SQL on closed connection", SQLITE_MISUSE);
    }

    char* err_msg = nullptr;
    const int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &err_msg);
    if (rc != SQLITE_OK) {
        std::string message = err_msg != nullptr ? err_msg : sqlite3_errmsg(db_);
        if (err_msg != nullptr) {
            sqlite3_free(err_msg);
        }
        throw DatabaseError("sqlite3_exec failed: " + message, rc);
    }
}

int SqliteConnection::changes() const noexcept {
    return db_ != nullptr ? sqlite3_changes(db_) : 0;
}

SqliteStatement SqliteConnection::prepare(const std::string& sql) const {
    if (db_ == nullptr) {
        throw DatabaseError("Cannot prepare SQL on closed connection", SQLITE_MISUSE);
    }
    return SqliteStatement(db_, sql);
}

SqliteStatement::SqliteStatement(sqlite3* db, const std::string& sql)
    : db_(db) {
    const int rc = sqlite3_prepare_v2(db_, sql.c_str(), static_cast<int>(sql.size()), &stmt_, nullptr);
    if (rc != SQLITE_OK) {
        throw_error(rc, "sqlite3_prepare_v2");
    }
}

SqliteStatement::~SqliteStatement() {
    if (stmt_ != nullptr) {
        sqlite3_finalize(stmt_);
        stmt_ = nullptr;
    }
}

SqliteStatement::SqliteStatement(SqliteStatement&& other) noexcept
    : db_(other.db_), stmt_(other.stmt_) {
    other.db_ = nullptr;
    other.stmt_ = nullptr;
}

SqliteStatement& SqliteStatement::operator=(SqliteStatement&& other) noexcept {
    if (this != &other) {
        if (stmt_ != nullptr) {
            sqlite3_finalize(stmt_);
        }
        db_ = other.db_;
        stmt_ = other.stmt_;
        other.db_ = nullptr;
        other.stmt_ = nullptr;
    }
    return *this;
}

void SqliteStatement::bind_text(int index, const std::string& value) {
    const int rc = sqlite3_bind_text(
        stmt_, index, value.data(), static_cast<int>(value.size()), SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        throw_error(rc, "sqlite3_bind_text");
    }
}

void SqliteStatement::bind_optional_text(int index, const std::optional<std::string>& value) {
    if (value.has_value()) {
        bind_text(index, *value);
    } else {
        bind_null(index);
    }
}

void SqliteStatement::bind_null(int index) {
    const int rc = sqlite3_bind_null(stmt_, index);
    if (rc != SQLITE_OK) {
        throw_error(rc, "sqlite3_bind_null");
    }
}

void SqliteStatement::bind_int(int index, int value) {
    const int rc = sqlite3_bind_int(stmt_, index, value);
    if (rc != SQLITE_OK) {
        throw_error(rc, "sqlite3_bind_int");
    }
}

void SqliteStatement::bind_int64(int index, int64_t value) {
    const int rc = sqlite3_bind_int64(stmt_, index, value);
    if (rc != SQLITE_OK) {
        throw_error(rc, "sqlite3_bind_int64");
    }
}

void SqliteStatement::bind_optional_int64(int index, const std::optional<int64_t>& value) {
    if (value.has_value()) {
        bind_int64(index, *value);
    } else {
        bind_null(index);
    }
}

bool SqliteStatement::step() {
    const int rc = sqlite3_step(stmt_);
    if (rc == SQLITE_ROW) {
        return true;
    }
    if (rc == SQLITE_DONE) {
        return false;
    }
    throw_error(rc, "sqlite3_step");
}

void SqliteStatement::reset() {
    sqlite3_reset(stmt_);
    sqlite3_clear_bindings(stmt_);
}

bool SqliteStatement::column_is_null(int col) const {
    return sqlite3_column_type(stmt_, col) == SQLITE_NULL;
}

std::string SqliteStatement::column_text(int col) const {
    const unsigned char* text = sqlite3_column_text(stmt_, col);
    if (text == nullptr) {
        return {};
    }
    const int bytes = sqlite3_column_bytes(stmt_, col);
    return std::string(reinterpret_cast<const char*>(text), static_cast<std::size_t>(bytes));
}

std::optional<std::string> SqliteStatement::column_optional_text(int col) const {
    if (column_is_null(col)) {
        return std::nullopt;
    }
    return column_text(col);
}

int SqliteStatement::column_int(int col) const {
    return sqlite3_column_int(stmt_, col);
}

int64_t SqliteStatement::column_int64(int col) const {
    return sqlite3_column_int64(stmt_, col);
}

std::optional<int64_t> SqliteStatement::column_optional_int64(int col) const {
    if (column_is_null(col)) {
        return std::nullopt;
    }
    return column_int64(col);
}

void SqliteStatement::throw_error(int rc, const char* context) const {
    const char* msg = db_ != nullptr ? sqlite3_errmsg(db_) : "Unknown SQLite error";
    throw DatabaseError(std::string(context) + " failed: " + msg, rc);
}

SqliteTransaction::SqliteTransaction(SqliteConnection& conn, TransactionMode mode)
    : conn_(conn) {
    switch (mode) {
        case TransactionMode::Deferred:
            conn_.exec("BEGIN DEFERRED;");
            break;
        case TransactionMode::Immediate:
            conn_.exec("BEGIN IMMEDIATE;");
            break;
        case TransactionMode::Exclusive:
            conn_.exec("BEGIN EXCLUSIVE;");
            break;
    }
    active_ = true;
}

SqliteTransaction::~SqliteTransaction() {
    if (active_) {
        rollback();
    }
}

void SqliteTransaction::commit() {
    if (!active_) {
        return;
    }
    conn_.exec("COMMIT;");
    active_ = false;
}

void SqliteTransaction::rollback() noexcept {
    if (!active_) {
        return;
    }
    try {
        conn_.exec("ROLLBACK;");
    } catch (...) {
        // Never throw from destructor/rollback cleanup.
    }
    active_ = false;
}

} // namespace leaseflow
