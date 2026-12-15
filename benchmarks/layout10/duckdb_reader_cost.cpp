// Count DuckDB undo pins on the singleton state queries from DuckStore.
// Link a standalone process to the release archive. One DuckDB thread
// runs all measured SQL, so a thread-local counter covers storage calls
// without adding a synchronized counter to every node traversal.
//
// Use a fresh directory and DuckDB v2.0.0 (source d54cbbe3df). INC points
// to duckdb/src/include, LIB to the libduckdb-sys release output directory.
// g++ -std=c++17 -DNDEBUG -O2 -I"$INC" duckdb_reader_cost.cpp -o probe \
//   -Wl,--wrap=_ZNK6duckdb17UndoBufferPointer3PinEv -Wl,--start-group \
//   "$LIB"/libduckdb.a "$LIB"/libduckdb_static_extension_autoregister.a \
//   -Wl,--end-group -ldl -pthread
// ./probe > results.csv
// ./probe fresh.duckdb > disk.csv
// Omit the path for a no-WAL control. The optional file remains on disk.

#include "duckdb.h"
#include "duckdb/transaction/undo_buffer_allocator.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <vector>

using namespace std;
using Clock = chrono::steady_clock;
static thread_local size_t pins;

// GNU ld redirects external calls from storage/table to this wrapper.
// Delegating through __real keeps pin ownership, cleanup and results intact.
extern "C" duckdb::UndoBufferReference __real__ZNK6duckdb17UndoBufferPointer3PinEv(
    const duckdb::UndoBufferPointer *);
extern "C" duckdb::UndoBufferReference __wrap__ZNK6duckdb17UndoBufferPointer3PinEv(
    const duckdb::UndoBufferPointer *p) {
    ++pins;
    return __real__ZNK6duckdb17UndoBufferPointer3PinEv(p);
}

// Execute and materialize one statement. Snapshot checks and UPDATE row
// counts make an unexecuted or stale lookup a failed trial.
static void sql(duckdb_connection c, const string &stmt, int expected = -1) {
    duckdb_result rows;
    if (duckdb_query(c, stmt.c_str(), &rows) != DuckDBSuccess) {
        throw runtime_error(duckdb_result_error(&rows));
    }
    if (expected >= 0 && (duckdb_row_count(&rows) != 1 || duckdb_value_is_null(&rows, 0, 0) ||
                          duckdb_value_int64(&rows, 0, 0) != expected)) {
        throw runtime_error("wrong result for " + stmt);
    }
    duckdb_destroy_result(&rows);
}

static string publish(int epoch, int applied) {
    return "UPDATE store_state SET published=" + to_string(epoch) +
           ", applied=" + to_string(applied) + ", evaluated=" + to_string(epoch - 1) +
           " WHERE published=" + to_string(epoch - 1);
}

// Roll back every probe update so all samples at this depth traverse
// the same committed history. BEGIN and ROLLBACK are outside the timer.
static void sample(duckdb_connection writer, const char *phase, int n, int retained,
                   const char *label, const string &stmt, int expected, size_t expected_pins) {
    vector<double> durations;
    const bool update = stmt.find("UPDATE") == 0;
    for (int i = 0; i < 32; ++i) {
        sql(writer, "BEGIN");
        pins = 0;
        const auto start = Clock::now();
        sql(writer, stmt, expected);
        const auto us = chrono::duration<double, micro>(Clock::now() - start).count();
        if (pins != expected_pins) {
            throw runtime_error(string(label) + " got " + to_string(pins) +
                                " pins, expected " + to_string(expected_pins));
        }
        sql(writer, update ? "ROLLBACK" : "COMMIT");
        if (i) durations.push_back(us);
    }
    sort(durations.begin(), durations.end());
    printf("%s,%d,%d,%s,%zu,%.2f\n", phase, n, retained, label, expected_pins,
           durations[durations.size() / 2]);
}

// Each request commits one log_state update and two store_state updates,
// one source publication followed by one evaluation. Each changed column
// has a base entry plus one undo entry per retained update. The UPDATE
// checks for conflicts as well as fetching the WHERE predicate.
static void measure(duckdb_connection w, const char *phase, int n, int retained) {
    // The initial evaluated=0 assignment does not change its column.
    // Once the first reader leaves this skipped change ages out too.
    const int skipped = retained == n ? 1 : 0;
    // UpdateSegment pins each root twice and pins its first undo node
    // once more to link a new version, only if a previous node exists.
    const int per_column = retained ? 3 : 2;
    sample(w, phase, n, retained, "cold", "SELECT retention FROM store_state", 0, 0);
    sample(w, phase, n, retained, "hot", "SELECT published FROM store_state", 2*n, 2*retained+1);
    sample(w, phase, n, retained, "append_read",
           "SELECT accepted, applied FROM log_state, store_state", n, 3*retained+2);
    sample(w, phase, n, retained, "publish_read",
           "SELECT applied, accepted, evaluated FROM store_state, log_state", n, 5*retained+3-skipped);
    sample(w, phase, n, retained, "append_update",
           "UPDATE log_state SET accepted=" + to_string(n+1), 1, retained+per_column);
    sample(w, phase, n, retained, "publish_update", publish(2*n+1, n), 1,
           8*retained+1+3*per_column-skipped);
    fflush(stdout);
}

int main(int argc, char **argv) {
    const char *path = argc == 2 ? argv[1] : nullptr;
    if (argc > 2 || (path && (filesystem::exists(path) || filesystem::exists(string(path) + ".wal")))) {
        throw runtime_error("expected no argument or a fresh database path");
    }
    duckdb_database db;
    duckdb_config config;
    duckdb_connection writer, old, recent;
    if (duckdb_create_config(&config) || duckdb_set_config(config, "threads", "1") ||
        duckdb_open_ext(path, &db, config, nullptr) || duckdb_connect(db, &writer) ||
        duckdb_connect(db, &old) || duckdb_connect(db, &recent)) {
        throw runtime_error("failed to create database");
    }
    duckdb_destroy_config(&config);
    sql(writer, "SELECT count(*) FROM pragma_version() WHERE library_version='v2.0.0'"
                " AND source_id='d54cbbe3df'", 1);
    sql(writer, "SET checkpoint_threshold='1GiB';"
                "CREATE TABLE store_state(layout INTEGER NOT NULL, published BIGINT NOT NULL,"
                " retention BIGINT NOT NULL, applied BIGINT NOT NULL, evaluated BIGINT NOT NULL);"
                "INSERT INTO store_state VALUES (10,0,0,0,0);"
                "CREATE TABLE log_state(accepted BIGINT NOT NULL); INSERT INTO log_state VALUES (0);"
                "CREATE TABLE unrelated(id INTEGER); INSERT INTO unrelated VALUES(42);");
    // Reading a different table is enough to pin the database's oldest
    // visibility bound. No stream, file-generation lease or query stays open.
    const char *hold = "BEGIN; SELECT id FROM unrelated";
    sql(old, hold, 42);
    puts("phase,writes,retained_writes,statement,pins,median_us");
    for (int i = 1; i <= 2500; ++i) {
        sql(writer, "UPDATE log_state SET accepted=" + to_string(i), 1);
        sql(writer, publish(i*2-1, i), 1);
        sql(writer, publish(i*2, i), 1);
        if (i == 2000) sql(recent, hold, 42);
        if (i == 1 || i % 500 == 0) measure(writer, "held", i, i);
    }
    // Keep the same database, rows, committed writes and WAL. Changing
    // only the oldest reader releases 80% of the retained history first.
    auto wal = [&]() { return path ? filesystem::file_size(string(path) + ".wal") : 0; };
    const auto bytes = wal();
    sql(old, "SELECT published FROM store_state", 0);
    sql(old, "COMMIT");
    measure(writer, "rotated", 2500, 500);
    if (wal() != bytes) throw runtime_error("WAL changed");
    sql(recent, "SELECT published FROM store_state", 4000);
    sql(recent, "COMMIT");
    measure(writer, "released", 2500, 0);
    if (wal() != bytes) throw runtime_error("WAL changed");
    fprintf(stderr, "WAL bytes through release = %zu\n", size_t(bytes));
    duckdb_disconnect(&recent);
    duckdb_disconnect(&old);
    duckdb_disconnect(&writer);
    duckdb_close(&db);
}
