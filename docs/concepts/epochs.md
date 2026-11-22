# Execution model

A **gateway** collects thermometer readings and sends them to Escapement.
A **dashboard** reads the results and displays the room temperature.
Escapement already has the room's [plan](model.md), which says to take one
mean for each ten-second bucket.

The dashboard starts with a mean of **25** for the bucket starting at 0 s.
It reads a **snapshot**, a view of the rows from one numbered publication,
or **epoch**. Request 3 corrects thermometer B at 2 s from 30 to 10.
Epoch 2 applies the correction and publishes a mean of **15**.

## How the components work together

Escapement runs inside the host application. Its **store** reads and
writes the DuckDB file. One correction passes through three stages.

1. **Admit.** The store appends the request to the **inbox**, the ordered
   log in DuckDB. The gateway gets a receipt after that write commits.
2. **Evaluate.** The **epoch driver** takes a batch from the inbox and starts
   from the last snapshot. The **scheduler** uses the plan to find affected
   windows and order their operators. The **executor** runs their functions.
   The work updates a **candidate** in memory.
3. **Publish.** The store commits the derived changes and records how far the
   batch got in the inbox. Escapement then makes the new snapshot available.

```{figure} ../_generated/diagrams/execution-architecture.svg
:label: fig-execution-architecture
:alt: In the host process, Escapement's store admits the gateway's correction to the DuckDB inbox. The epoch driver takes the request, the scheduler selects work, and the executor computes the new mean. A second store transaction records epoch 2 and the new mean in the same file. After commit, the dashboard can read the new snapshot.

The same store handles admission and publication. The scheduler and executor work on the candidate between those transactions.
```

[Architecture and data flow](architecture.md) shows the records and state
each component handles.

## Accept the correction

The inbox already holds the plan (request 1) and the first two readings
(request 2). The gateway submits B's correction as request 3.

Escapement gives the gateway **receipt 3** once request 3 is durable. The
dashboard still reads 25.

```{figure} ../_generated/diagrams/inbox-admission.svg
:label: fig-inbox-admission
:alt: The gateway sends a correction. The DuckDB inbox shows request 1 with the room plan, request 2 with the first readings, and the new request 3 correcting B to 10. Escapement returns receipt 3.

Request 3 is stored and ready to process.
```

## Inside one epoch

Call `step()` to process a batch, or use `start()` to let the driver check
for work in the background. For epoch 2, the batch contains request 3.

The candidate starts with epoch 1's rows. Applying request 3 changes B to
10. The scheduler selects the ten-second window containing B. The
executor runs the room mean function on A = 20 and B = 10. The result,
15, becomes the candidate's room mean.

```{figure} ../_generated/diagrams/epoch-evaluation.svg
:label: fig-epoch-evaluation
:alt: The epoch 1 snapshot and request 3 feed the candidate for epoch 2. Escapement applies the request, reads 20 and 10, and computes a candidate mean of 15.

The candidate holds the corrected reading and its new mean. Readers can still open epoch 1.
```

## What gets committed

**Publication** is when the candidate becomes readable. In one DuckDB
transaction, Escapement records the new mean and marks epoch 2 as having
**applied through** request 3. The source correction is already stored in
the inbox. The applied sequence tells Escapement which stored requests
are part of the published result.

```{figure} ../_generated/diagrams/epoch-publication.svg
:label: fig-epoch-publication
:alt: The epoch 2 candidate goes through a DuckDB commit that records the new mean and applies through request 3. The held epoch 1 snapshot still has B equal to 30 and mean 25. A new snapshot has B equal to 10 and mean 15.

A new snapshot sees the corrected reading and its mean together.
```

## What readers see

The dashboard can keep reading its epoch 1 snapshot or take a fresh
snapshot from epoch 2. `read_after(receipt)` waits for a snapshot that
includes the specified request. To consume replacements in order, use
the [change feed](storage.md#following-the-engine).

The driver fixes the batch before evaluation. If request 4 arrives during
epoch 2, the store can admit it while the scheduler and executor work.
Epoch 2 still applies through request 3. The driver can take request 4 in
the next epoch.

## Failure and recovery

If the process exits before publication, the candidate is discarded and the
requests stay pending. After a successful commit, reopening restores the
published state and resumes after the applied sequence.

Under the default failure policy, a function error keeps the last successful
outputs of that operator and its downstream branch. The snapshot records the
failure. The epoch can still publish source changes and healthy results. A
storage commit failure leaves the requests pending. See
[status and reports](../reference/operations.md#status-and-reports).

Next, see how [operators feed one another](plans.md) or how
[DuckDB stores the inbox](inbox.md).
