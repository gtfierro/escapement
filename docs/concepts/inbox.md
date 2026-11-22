# The durable inbox

The inbox is where the engine stores accepted requests in order. In
[file-backed DuckDB](storage.md#the-durable-log), it uses two tables.

| Table | Contents |
| --- | --- |
| `request_log` | One header per request. The header has its sequence number, caller identity, and request ID. A plan activation includes the plan here. |
| `request_mutations` | One row per reading mutation. The request sequence ties it to the header, and its ordinal gives its position within the request. A put row includes the reading key and its new value. |

For example, the correction in the [walkthrough](epochs.md#accept-the-correction)
is a header at sequence 3 and one mutation row at ordinal 0. That row puts
value 10 at B's key (stream B, 2 s, sample 0).

## Requests and receipts

`ingest(source, request_id, mutations)` writes, corrects, or deletes source
readings. `activate(request_id, plan)` submits a complete plan. Escapement
validates each request and gives it a sequence number on acceptance.
It writes the header and its mutations in one transaction. A **receipt**
acknowledges that transaction. After a restart, accepted requests are
still accounted for.

The engine may commit several incoming mutation requests together.
Each keeps its own receipt. The epoch driver chooses a batch
independently when it is ready to process requests.

## Accepted and applied

**Accepted** is the highest request sequence durably acknowledged.
**Applied** is the highest sequence included in a published epoch. A
request is pending if its sequence is higher than applied. A
[seal](storage.md#sealing) can trim requests already covered by published
history.

## Retries and capacity

A writer can retry using the same `(source, request_id)`. While the identity
is retained, the same payload returns the original receipt. A different
payload under that identity is rejected. Use a fresh request ID to correct
a reading and keep the reading's key the same.

`max_pending_requests` caps the number of accepted requests awaiting
publication. At capacity, a new request fails with `CapacityError` and the
writer can back off and retry. See the [limits](../reference/operations.md#tuning)
for capacity and retry retention.
