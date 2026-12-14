"""Check DuckDB scan counts for new derived streams without opening the replay store.

Map real plan names to dense output ranks. A single synthetic native span
receives batches in modeled build order, sorted by stream and time within
each batch. Compare allocations on the same readings. The SQL isolates
the native branches of range, publication and settlement, omitting the
history, suffix and Parquet paths. Report work counts only.
"""

import argparse
import json
from pathlib import Path
from statistics import median

import duckdb

from inputs import PLANS, require


def layouts(plan):
    """Pair both ID allocations with the same modeled cleaner schedule.

    In the replacement plan, build roots feeding energy first. Swap adjacent
    blocks of eight remaining cleaners to model out-of-order completion.
    The actual row budgets, concurrent passes and time slices vary.
    """
    instances = sorted(plan["instances"], key=lambda i: (i["template"], i["key"]))
    names = [i["outputs"]["canonical"] for i in instances]
    ranks = {name: i for i, name in enumerate(sorted(names))}
    require(len(ranks) == len(names), "duplicate canonical output")
    priority = {b["stream"] for b in plan["bindings"] if b["template"].startswith("kwh-")}
    early, rest = [], []
    for index, instance in enumerate(instances):
        if instance["template"].endswith("-outliers"):
            group = early if names[index] in priority else rest
            group.append(index)
    require(len(early) == len(priority), "unmatched energy inputs")
    if priority:
        rest = [index for i in range(0, len(rest), 16)
                for index in rest[i+8:i+16] + rest[i:i+8]]
    order = early + rest
    return {"by_output_name": [ranks[names[i]] for i in order], "by_instance": order}


def scans(db, sql):
    """Count rows and groups scanned in native, including zero for a pruned branch."""
    plan = json.loads(db.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql).fetchone()[1])
    nodes = list(plan["operator"])
    rows = groups = 0
    while nodes:
        node = nodes.pop()
        nodes.extend(node.get("children", ()))
        if node["type"] == "TABLE_SCAN" and node["extra_info"].get("Table", "").endswith(".native"):
            rows += node["rows_scanned"]
            groups += node["row_groups_scanned"]
    return {"rows": rows, "groups": groups}


def inspect_keys(db, ids, points, overlap):
    """Probe an insert or correction. Roll back the actual DELETE after checking it."""
    ids_sql = ",".join(map(str, ids))
    db.execute(f"""CREATE OR REPLACE TEMP TABLE delta AS
                   SELECT unnest AS stream, i AS event_time, 2::BIGINT AS first_change
                   FROM unnest([{ids_sql}]) CROSS JOIN range({points}) r(i)""")
    where = f"stream IN ({ids_sql}) AND event_time >= 0 AND event_time < {points}"
    read = f"SELECT * FROM native WHERE {where}"
    validate = f"SELECT count(*) FROM ({read}) v SEMI JOIN delta USING(stream,event_time)"
    end = "SELECT old.*, d.first_change FROM native old JOIN delta d USING(stream,event_time)"
    delete = """DELETE FROM native USING delta d
                WHERE native.stream=d.stream AND native.event_time=d.event_time"""
    expected = overlap * points
    require(db.execute(validate).fetchone()[0] == expected, "wrong number of prior keys")
    # A join on both columns is still required. Test an additional literal
    # stream filter as a pruning hint when the delta contains a distant key.
    filtered = f"stream IN ({ids_sql})"
    bounded_end = f"{end} WHERE old.{filtered}"
    require(db.execute(f"SELECT count(*) FROM ({bounded_end})").fetchone()[0] == expected,
            "stream filter changed the number of old keys")
    result = {"read": scans(db, read), "validate": scans(db, validate),
              "end": scans(db, end), "filtered_end": scans(db, bounded_end)}
    before = db.execute("SELECT count(*) FROM native").fetchone()[0]
    for label, query in (("delete", delete), ("filtered_delete", f"{delete} AND native.{filtered}")):
        db.execute("BEGIN")
        try:
            result[label] = scans(db, query)
            after = db.execute("SELECT count(*) FROM native").fetchone()[0]
            require(before - after == expected, "unexpected delete count")
        finally:
            db.execute("ROLLBACK")
    return result


def probe(ids, sizes=(1024, 8192, 24576), batch=16, points=256):
    """Grow an in-memory native span. Compare the next batch and one correction."""
    require(bool(sizes) and batch > 0 and points > 0 and min(sizes) > 0, "invalid fixture size")
    require(sorted(set(sizes)) == list(sizes) and max(sizes) + batch <= len(ids),
            "expected increasing sizes and enough distinct outputs")
    require(len(set(ids)) == len(ids), "duplicate output ID")
    results = []
    with duckdb.connect(config={"threads": 1, "memory_limit": "512MB"}) as db:
        db.execute("""CREATE TABLE native (
            stream INTEGER NOT NULL, event_time BIGINT NOT NULL, value DOUBLE,
            text VARCHAR, since BIGINT NOT NULL)""")
        db.execute("CREATE TEMP TABLE outputs AS SELECT ordinality - 1 AS pos, unnest AS stream "
                   "FROM unnest(?) WITH ORDINALITY", [ids])
        start = 0
        for size in sizes:
            # Append in the same order as consecutive sorted settlement batches.
            db.execute(f"""INSERT INTO native
                           SELECT stream, i, i::DOUBLE, NULL, 1
                           FROM outputs CROSS JOIN range({points}) r(i)
                           WHERE pos >= {start} AND pos < {size}
                           ORDER BY pos // {batch}, stream, i""")
            fresh = ids[size:size + batch]
            mixed = [ids[size // 2], *fresh[1:]]
            results.append({
                "prior_rows": size * points, "batch_rows": batch * points,
                "fresh": inspect_keys(db, fresh, points, 0),
                "one_existing": inspect_keys(db, mixed, points, 1),
            })
            start = size
    return results


def main():
    """Measure output rank spread and native scans for each archived plan."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plans", type=Path, default=PLANS)
    args = parser.parse_args()
    report = {"duckdb": duckdb.__version__}
    for plan in ("active", "candidate"):
        data = json.loads((args.plans / f"{plan}.json").read_text())
        report[plan] = {}
        for label, ids in layouts(data).items():
            chunks = [ids[i:i+16] for i in range(0, len(ids) - 15, 16)]
            report[plan][label] = {
                "median_rank_fraction": median(
                    (max(group) - min(group) + 1) / len(data["instances"]) for group in chunks
                ),
                "cases": probe(ids),
            }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
