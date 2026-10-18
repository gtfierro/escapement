# Python worker diagnostics

`Engine.python_worker_stats()` reports process-local pool occupancy and bounded
telemetry. The engine owns workers, admission, and publication. These diagnostics
are neither a work ledger nor a durable progress cursor. Counters reset on owner
restart; pool reset discards workers but retains counters for that owner.

`resident` reserves capacity for starting, leased, idle, and retiring processes.
`active = resident - idle` is occupancy, not CPU utilization. `queued` counts
operator jobs currently waiting for a pool slot; it excludes the durable inbox,
not-yet-ready DAG operators, preparation, and jobs already starting. The oldest
waiter gives `oldest_queue_age_ms`; `peak_queued` and `queue_timeouts` are cumulative.
Queue entries are removed on both success and error. A source request can fan
out into several jobs; one job can evaluate many affected groups serially.

`telemetry` contains fixed histograms, cumulative counts/sums/means/maxima, and
`p50_upper_ms`/`p95_upper_ms`. These quantiles are histogram bucket upper bounds,
not exact percentiles. Null means no samples or overflow beyond the final bound;
inspect count/buckets to distinguish them. Histogram storage is constant size.

- `prepare`: artifact read/hash validation and native Arrow/context preparation.
  Counted when requesting a pool lease, so earlier preparation errors are absent.
- `queue_wait`: lease acquisition, including lock/retirement overhead; excludes
  initialization of the newly acquired worker. Includes queue timeouts.
- `cold_start`: process creation, numeric imports, module/model initialization,
  and ready handshake (including failed attempts).
- `execution`: lease grant through native Arrow result decoding and port checks.
- `cold_service` / `warm_service`: preparation plus execution, split by whether
  this job launched a worker. Excludes pool waiting and cold initialization.
- `total`: service + queue wait + cold start for jobs which obtained a lease.
  It excludes scheduler input construction, post-return semantic validation,
  publication, worker retirement, and temporary directory destruction.

Service histograms include successful and failed leased jobs. `returned_jobs`
means decoding/port validation succeeded, not that the epoch published. An epoch
can fail later. `failed_jobs`, `startup_failures`, and `queue_timeouts` distinguish
these phases. Lease requests need not equal returned+failed while jobs are in
flight or when startup/queue failures occur.

`workers` lists only currently registered root worker PIDs (bounded by capacity),
with artifact, starting/busy/idle state, age, completed lease count, cold start,
and one last job's operator, epoch, group count, and timing. There is no unbounded
per-job trace. A worker retiring at its job limit may disappear before sampling.
Worker registry transitions and occupancy are adjacent but not atomic snapshots.

RSS is sampled when stats are requested and before a registered worker is
removed, using kernel APIs on macOS and Linux. It excludes descendants and the
server, includes shared pages separately in each process, and is not unique
physical memory. Per-worker `rss_bytes` is null if unavailable. Aggregate
`rss_bytes` is null unless all resident slots have registered, readable PIDs.
`rss_sampled_bytes` sums known readings; `rss_complete` exposes coverage.
`rss_peak_observed_bytes` is the highest sampled sum, not the OS lifetime peak
and not a memory limit. Sample frequently enough for the workload under study;
short-lived allocations may be missed. Unsupported platforms report no worker
RSS. No external `ps` process is launched on the hot execution path.

Pure functions may retain immutable models and transparent caches. They must
produce identical results across invocation order, replicas, recycling, and
restart. Pool size zero remains the fresh-process diagnostic mode and produces
no pool timing samples. Dependencies still use the configured shared interpreter;
the artifact identity covers one module file, not a hermetic environment bundle.
