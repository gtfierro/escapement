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
// ./probe --compare > readers.csv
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
    const bool update = stmt.find("SELECT") != 0;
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

// Replay the same writes with one paused transaction, a reader refreshing
// every 16 writes and an append-only metadata table. The append prototype
// assumes a serialized writer. The guard rejects stale publication attempts.
// It deliberately excludes collection, disk durability and restart.
static void compare(duckdb_connection w, duckdb_connection r, const string &policy) {
    const bool append = policy == "append";
    const int refresh = policy == "bounded" ? 16 : 0;
    const string head = append ? "(SELECT * FROM store_state ORDER BY published DESC LIMIT 1)"
                               : "store_state";
    const string log = append ? "(SELECT max(accepted) AS accepted FROM log_state)" : "log_state";
    const string lookup = "SELECT applied, accepted, evaluated FROM " + head + ", " + log;
    const string publish_read = "SELECT published FROM " + head;
    vector<double> costs;
    sql(r, "BEGIN; SELECT id FROM unrelated", 42);
    for (int i = 1; i <= 512; ++i) {
        const auto start = Clock::now();
        sql(w, "BEGIN");
        sql(w, "SELECT accepted, applied FROM " + log + ", " + head, i-1);
        sql(w, append ? "INSERT INTO log_state VALUES (" + to_string(i) + ")"
                      : "UPDATE log_state SET accepted=" + to_string(i), 1);
        sql(w, "COMMIT");
        for (int epoch : {2*i-1, 2*i}) {
            sql(w, "BEGIN");
            sql(w, lookup, epoch/2);
            sql(w, append ? "INSERT INTO store_state SELECT 10," + to_string(epoch) + ",0," +
                           to_string(i) + "," + to_string(epoch-1) + " FROM " + head +
                           " WHERE published=" + to_string(epoch-1)
                         : publish(epoch, i), 1);
            sql(w, "COMMIT");
        }
        costs.push_back(chrono::duration<double, milli>(Clock::now() - start).count());
        if (i % 128 == 0) {
            string label = policy + "_write_ms";
            sort(costs.begin(), costs.end());
            // Keep wall-clock block medians separate from exact pin counts.
            fprintf(stderr, "%s,%d,median_ms=%.3f,p90_ms=%.3f\n", label.c_str(), i,
                    costs[63], costs[115]);
            costs.clear();
        }
        if (refresh && i % refresh == 0 && i < 512) {
            sql(r, publish_read, (i-refresh)*2);
            sql(r, "COMMIT");
            sql(r, "BEGIN; SELECT id FROM unrelated", 42);
        }
    }
    sql(r, publish_read, refresh ? 2*(512-refresh) : 0);
    sql(w, publish_read, 1024);
    if (append) {
        sample(w, "append", 512, 512, "publish_read", lookup, 512, 0);
        sample(w, "append", 512, 512, "publish_insert",
               "INSERT INTO store_state SELECT 10,1025,0,513,1024 FROM " + head +
               " WHERE published=1024", 1, 0);
    } else {
        measure(w, policy.c_str(), 512, refresh ? refresh : 512);
    }
    sql(r, "COMMIT");
    sql(w, publish_read, 1024);
}

// Keep the original held-reader experiment as a check on the update
// chain formulas at increasing depths and through both releases.
static void rotate_readers(duckdb_connection writer, duckdb_connection old,
                           duckdb_connection recent, const char *path) {
    // Reading a different table is enough to pin the database's oldest
    // visibility bound. No stream, file-generation lease or query stays open.
    const char *hold = "BEGIN; SELECT id FROM unrelated";
    sql(old, hold, 42);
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
}

// Use a fresh database for every policy, even in the in-memory run.
static void run(const char *path, const string &policy) {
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
    if (!policy.empty()) {
        compare(writer, old, policy);
    } else {
        rotate_readers(writer, old, recent, path);
    }
    duckdb_disconnect(&recent);
    duckdb_disconnect(&old);
    duckdb_disconnect(&writer);
    duckdb_close(&db);
}

int main(int argc, char **argv) {
    puts("phase,writes,retained_writes,statement,pins,median_us");
    if (argc == 2 && string(argv[1]) == "--compare") {
        for (auto policy : {"held", "bounded", "append"}) run(nullptr, policy);
        return 0;
    }
    const char *path = argc == 2 ? argv[1] : nullptr;
    if (argc > 2 || (path && (filesystem::exists(path) || filesystem::exists(string(path) + ".wal")))) {
        throw runtime_error("expected no argument or a fresh database path");
    }
    run(path, "");
}
