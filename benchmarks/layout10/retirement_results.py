"""Check paired retirement traces and evaluate a candidate on measured samples.

The selector uses known fixture properties. A real implementation would
still need to establish the payload type and reserve workspace. The probe
charge approximates one expired-row count for the entire retirement wave.
"""

from argparse import ArgumentParser
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from inputs import require


def candidate(text, rows, expired):
    """Model the observed dense numeric cases. This is an offline comparison only."""
    return (not text and 1_000_000 <= rows <= 8_000_000
            and expired >= 500_000 and 2 * expired >= rows)


def pairs(files):
    """Group complete pairs by fixture and reject duplicated or mismatched runs."""
    groups = defaultdict(dict)
    for path in files:
        with path.open() as events:
            for line in events:
                event = json.loads(line)
                # The first numeric run predates the text fixture and its flag.
                key = event.get("text", False), event["rows"], event["expired"]
                run = event["repeat"], event["rebuild"]
                require(run not in groups[key], "duplicate trial")
                groups[key][run] = event
    require(groups, "missing trial data")
    for key, trials in sorted(groups.items()):
        require(set(trials) == {(i, method) for i in range(3) for method in (True, False)},
                f"missing paired trials for {key}")
        require(len({tuple(t["fingerprint"]) for t in trials.values()}) == 1,
                f"different survivor fingerprints for {key}")
        for i in range(3):
            require(trials[i, False]["probe_ms"] == trials[i, True]["probe_ms"],
                    f"different count cost for {key}")
        yield key, [(trials[i, False], trials[i, True]) for i in range(3)]


def summarize(files):
    """Emit median elapsed times, paired wins and process and disk peaks per case."""
    for (text, rows, expired), runs in pairs(files):
        result = dict(text=text, rows=rows, expired=expired,
                      candidate=candidate(text, rows, expired),
                      probe_ms=median(d["probe_ms"] for d, _ in runs),
                      wins_after_probe=sum(sum(r["steps_ms"]) + r["probe_ms"] < sum(d["steps_ms"])
                                           for d, r in runs))
        for method, trials in zip(("delete", "rebuild"), zip(*runs)):
            result[method] = dict(
                median_ms=median(sum(t["steps_ms"]) for t in trials),
                max_step_ms=max(max(t["steps_ms"]) for t in trials),
                rss_growth=max(t["rss_peak"] - t["rss_start"] for t in trials),
                disk_growth=max(t["disk_peak"] - t["disk_start"] for t in trials),
                checkpoint_growth=max(t["disk_checkpoint"] - t["disk_start"] for t in trials),
            )
        yield result


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, nargs="+")
    for case in summarize(parser.parse_args().inputs):
        print(json.dumps(case))
