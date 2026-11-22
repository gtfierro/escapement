# Read and follow results

[Build a room mean](../tutorials/first-soft-sensor.md) to see how a plan is
activated and how inputs publish. Use these calls to read the result:

| Need | Call |
| --- | --- |
| Read a consistent set of streams now | `engine.snapshot()`, then `snapshot.query(stream)` |
| Wait for one write to publish | `engine.read_after(receipt)` while a driver runs |
| Read a historical publication | `engine.query(stream, epoch=E)` |
| Inspect the versions of a reading | `engine.versions(stream)` |
| Inspect the inputs to a result | `engine.explain(stream, time, epoch=E)` |
| Follow published inserts and retractions | `engine.changes(epoch=E, ordinal=N)` |

A receipt identifies a request. An epoch identifies a publication, which may
include several requests. A timestamp identifies when a reading was measured.
See the [Python API](../reference/api.md) for signatures and
[storage and history](../concepts/storage.md) for recovery and feed cursors.
