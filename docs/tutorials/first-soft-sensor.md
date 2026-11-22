# A room mean

This example runs the [write walkthrough](../concepts/epochs.md) against
a local DuckDB file. Thermometer A sends **20 at 1 s** and B sends
**30 at 2 s**. Correcting B to **10** changes the first ten-second mean
from **25** to **15**.

From the repository root, install the bindings and run the example:

```sh
uv sync --locked
uv run --locked python examples/first_soft_sensor.py
```

```{literalinclude} ../../examples/first_soft_sensor.py
:language: python
```

```text
First mean: 25.0
Corrected mean: 15.0
Pinned mean: 25.0
```

The plan names both inputs and the output. The window decides which readings
belong to the same mean. Each `step()` publishes an **epoch**, and the first
snapshot still reads 25 after the correction publishes.

[Readings and operators](../concepts/model.md) explains what the engine
stores. [Epochs and snapshots](../concepts/epochs.md) follows the correction
from receipt to a visible result.
