# Sustained sampling with concurrent maintenance

**The bulk frame path kept up at both offered rates.** Each trial admitted
6,000 durable requests over ten minutes of scheduled input. All 72 million
readings and 720,000 means matched exactly after reopening. Each trial
removed 10 million expired rows and preserved 10 million historical rows.
There was no sustained growth in the sampled queue.

**A 500 ms derived freshness requirement would change the decision.**
At 100,000 readings/s, 9.32% of the samples waited longer than that for
their complete mean, including 6.45% before explicit maintenance started.
At 20,000/s, 0.30% exceeded 500 ms. The application needs to specify both
its deadline and how often that deadline may be missed.

## Ten-minute trials

Rates include final catch-up. The evaluation rate counts input samples
reflected by complete means. The transform emits ten means per stream
per second. Latencies are measured from the scheduled sample and include
the buffer. Each column represents one trial.

| Measure | 20,000 samples/s | 100,000 samples/s |
|---|---:|---:|
| Admission transactions / source epochs | 6,000 / 5,995 | 6,000 / 5,848 |
| Admitted samples/s | 19,999 | 99,989 |
| Published samples/s | 19,998 | 99,973 |
| Evaluated samples/s | 19,994 | 99,953 |
| Durable admission p50 / p99, ms | 73 / 127 | 85 / 162 |
| Source p50 / p99, ms | 121 / 208 | 176 / 325 |
| Complete mean p50 / p99, ms | 240 / 373 | 374 / 630 |
| Maximum complete mean delay, ms | 870 | 1,033 |
| Final source / evaluation catch-up, ms | 69 / 172 | 160 / 285 |
| Peak pending requests sampled | 2 | 2 |
| Average CPU cores | 1.78 | 2.39 |
| Peak summed process RSS, MiB | 1,521 | 2,417 |
| Process-tree writes, MiB | 2,363 | 11,215 |

![The oldest outstanding sample spikes during the start of pruning, then returns to the previous range.](sustained-2026-12-15.png)

The most delayed mean in both trials came from samples scheduled
within the first five seconds of pruning. Median freshness shifted less
than the tail. At the higher rate, the oldest outstanding input sampled
during pruning reached one second. The final phase returned to the
initial range without pausing production. [Full phase measurements](sustained-2026-12-15.csv)
include both sample age and elapsed time from the scheduled frame deadline.

| Input rate | Phase | Source p99, ms | Mean p50 / p99, ms | Means over 500 ms, by input |
|---:|---|---:|---:|---:|
| 20k | Normal upkeep | 191 | 232 / 336 | 0.12% |
| 20k | Explicit settlement | 203 | 241 / 344 | 0.05% |
| 20k | Pruning | 252 | 246 / 505 | 1.04% |
| 20k | Normal upkeep after pruning | 193 | 240 / 331 | 0.00% |
| 100k | Normal upkeep | 302 | 359 / 593 | 6.45% |
| 100k | Explicit settlement | 314 | 376 / 591 | 8.87% |
| 100k | Pruning | 371 | 386 / 762 | 12.61% |
| 100k | Normal upkeep after pruning | 311 | 375 / 609 | 9.36% |

At 20k, 147 of 150 explicit flushes settled a safe prefix. At 100k all
150 did. Both final idle flushes drained the log. Of 150 prune calls at
each rate, 141 and 137 advanced retention respectively. Median prune call
time rose from 60 to 106 ms. A call advancing the floor only makes
expired versions eligible. The physical work can continue afterward.

## Event driver comparisons

Acquirium `cdccba8a` starts each buffer's age clock on arrival and limits
each event batch to 10,000 rows by default. A single sender works through
the queued batches in order. Pending, queued and in-flight rows all count
toward the existing memory limit. Retry identity and acknowledgements
stay with each batch. The driver exposes `flush_delay` and `flush_idle`
in seconds and `flush_rows` in rows.

These are separate 20-second, fresh-store trials through the actual
event callback API. The previous measurements come from
[round 2](sampling-2026-12-15.md) on the same machine. All times are
milliseconds. Warm p99 excludes the first two seconds of samples.
[Detailed event measurements](sustained-2026-12-15-events.csv)

| Rate | Setting | Version | Median send interval | Flushes / requests | Source p50 | Mean p50 | Mean p99 full / warm |
|---:|---:|---|---:|---:|---:|---:|---:|
| 20k | 100 | Previous | 132 | 150 / 150 | 142 | 270 | 683 / 481 |
| 20k | 100 | Updated | 102 | 195 / 195 | 126 | 289 | 652 / 438 |
| 20k | 50 | Previous | 77 | 259 / 259 | 107 | 266 | 666 / 389 |
| 20k | 50 | Updated | 51 | 384 / 384 | 118 | 327 | 715 / 471 |
| 100k | 50 | Previous | 129 | 143 / 293 | 226 | 489 | 881 / 811 |
| 100k | 50 | Updated | 55 | 351 / 351 | 169 | 464 | 818 / 640 |
| 100k | 100 | Previous | 218 | 90 / 258 | 297 | 539 | 813 / 772 |
| 100k | 100 | Updated | 100 | 200 / 200 | 184 | 353 | 904 / 601 |
| 100k | 100 | Updated repeat | 100 | 200 / 200 | 184 | 354 | 843 / 761 |

At 100k with a 100 ms deadline, both repeats eliminated the oversized
flushes. Median source and mean delays fell by about a third. Tail
latency was variable, and full-run derived p99 rose in both trials.
At 20k the new sender issued more requests and median mean latency
increased. A shorter timer also raised CPU use at both rates.

Keep 100 ms as the starting point for this calculation. Prefer typed
frames when the source already supplies blocks. The row cap and timer
give callback sources a predictable batch size limit, but cannot promise
query visibility by the deadline. For tighter freshness, measure the
application's actual transform graph and separate time waiting for a live
pass from Polars computation and output publication. The higher rate
already shows long waits outside pruning.

## What the trials covered

On Neutra on December 15, 2026, run two 10-minute workloads against
separate populated layout 10 stores. Both use the release wheel from
[the sampling study](sampling-2026-12-15.md), two engine workers, four
Polars threads and an 8 GB DuckDB memory limit. The client uses the
Acquirium bulk frame API with in-process HTTP. The first trial started
on Acquirium `a3fc51ec`, the second on `cdccba8a`. Both bypass event
buffering. The bulk insert path is unchanged.

- One source, 20 or 100 streams at 1 kHz. The producer owes every sample
  on an absolute clock. Every 100 ms it builds a 2,000 or 10,000-row
  Polars frame and submits it without waiting for publication. The
  captured batched transform publishes a mean per stream per 100 ms
  bucket. Direct comparisons of every timestamp, value and final mean
  run both before closing and after reopening.
- The [retirement fixture](retirement-stabilization.md) seeds 20 million
  native derived rows across 4,000 streams. Half the streams are expired
  but still physically present. As in the short fixture, automatic
  expiration and sealing are disabled. This isolates native reclamation.
  A closed-store audit checks the retained count and two hashes, removal
  of expired rows and the 2,000 retired names. The fixture excludes
  Parquet rewrites, network time and the large production cleaner graph.
- Each phase spans 150 seconds and 1,500 requests. The first and last
  have normal background settlement. The second also requests one
  explicit flush per second. A flush may settle a safe prefix while the
  evaluator is behind. In the third, prune once per second through an
  already observed epoch. The first advance makes all expired streams
  eligible together. Subsequent calls mostly advance the floor. The
  idle flush after readback must empty the log.
- Freshness starts at each sample's scheduled time. It includes buffer
  time, submission, any queueing and the observation wait. The report
  assigns samples to phases by that scheduled time even when publication
  crosses a phase boundary. The chart samples oldest outstanding age
  once per second and can miss shorter stalls. The 500 ms threshold is
  illustrative. Each rate ran once, and samples in a request are
  correlated. This study leaves the [H4 gate](acceptance.md)
  open. Its 20-key commit comparison requires separate paired trials.

### Measuring without blocking retention

The first smoke test verified live rows but failed the retention check.
All five prune calls returned zero. A source-only `snapshot(after=...)`
holds a lease on the current floor while waiting for the request. With
a regular writer, those waits can overlap every scheduled prune.

The sustained probe now polls the applied sequence every 2 ms before
acquiring the source snapshot. This adds observation delay. It leaves the
production API and lease guarantees unchanged. The second smoke test
advanced the floor on four of five calls and removed all expired rows.
The derived observer already acquires its lease after the evaluation wait.
Both long runs use the revised probe.

[Reproduction commands](../../benchmarks/layout10/README.md#sustained-sampling)
