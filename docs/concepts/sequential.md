# Sequential operators

A running total uses the stored total from the latest earlier group that
produced output. Escapement evaluates these groups in measurement-time
order. The output carries state from one group to the next.

A correction from 2 to 3 adds one to every later total. The engine repairs
the affected group and propagates the change until the state converges
or the history ends. A reset period can limit how far a repair travels.

## Python sequential functions

Declare `PythonFunction.from_file(path, entrypoint, sequential=True)`.
The function receives its group's rows and `context["previous"]` when an
earlier result exists. It returns both the result and any values the next
group needs, as output rows.

Use pointwise or fixed windows. See the
[native sequential functions](../reference/functions.md#sequential-functions)
for totals and integrals, and the
[Python contract](../reference/functions.md#sequential-python-functions)
for the state layout.
