# Build and edit this book

The book uses [Jupyter Book 2](https://jupyterbook.org/stable/get-started/install/)
and its MyST engine. [`myst.yml`](../../myst.yml) is the table of contents and site
configuration. Existing design documents are included directly, so they retain
their original paths and are edited in one place.

## Install the tools

Install `uv`, Node.js, and the Benitoite command-line tool. The documentation uses
its own Python environment and [lockfile](../uv.lock); building the book does not
compile the sensor engine or install documentation packages into its environment.
The checked-in project pins Jupyter Book 2.1.7.

If you have a Benitoite source checkout, install its CLI following that project's
toolchain and Z3 instructions:

```sh
cargo install --path /path/to/benitoite --locked
bon --help
```

You can also point the build at an existing binary:

```sh
BON=/path/to/benitoite make docs
```

`BON` is one executable path, not a shell command. The diagrams use the `.bon`
DSL with typed definitions, flow layouts, named styles, and text-overflow checks.
The local source used while authoring them was Benitoite commit
`8f26d76c527410b8f44027f46c5a41709d4d3710`.

## Build the static book

From the repository root:

```sh
make docs
```

This command runs the same pipeline locally or in a CI job with the prerequisites
installed:

1. `uv` loads the locked documentation environment from `docs/`.
2. Every source in `docs/diagrams/*.bon` is checked for a unique solution. Any
   parse, type, solve, or text-overflow diagnostic stops the build.
3. Benitoite renders the diagrams into `docs/_generated/diagrams/*.svg`.
4. Jupyter Book builds the configured pages into `_build/html/`, using those SVGs.

[`scripts/build_docs.py`](../../scripts/build_docs.py) implements the pipeline.
It renders to a temporary directory before updating the generated figures, and
never launches the book builder after a failed diagram check/render. The static
book build uses `--strict`; it does not execute tutorial code or load experiments.
The first build downloads the book theme and its web dependencies.

Serve the static output to inspect it:

```sh
uv run --project docs --locked python -m http.server 8000 --directory _build/html
```

Open `http://localhost:8000`. Static pages and figures are local build artifacts;
this command does not publish them to a hosting service.

## Preview while writing

```sh
make docs-serve
```

Jupyter Book prints its local preview address and watches Markdown edits. Diagram
sources are rendered at startup. After changing a `.bon` file, run
`make docs-diagrams` in another terminal; the preview can then pick up the changed
SVG. This keeps the diagram renderer explicit and avoids a second watcher service.

## Add a diagram

The existing illustrations have editable sources:

| Figure | Source | Used in |
| --- | --- | --- |
| The system at a glance | [overview.bon](../diagrams/overview.bon) | Overview |
| Before and after snapshots, evaluation, and signed differences | [materialized-function.bon](../diagrams/materialized-function.bon) | The model |
| Event time and epochs as two axes | [two-clocks.bon](../diagrams/two-clocks.bon) | The model |
| Selecting an operator's inputs, grouping, and one function call per group | [operator-evaluation.bon](../diagrams/operator-evaluation.bon) | Operators |
| One set of readings grouped by each window kind | [windows.bon](../diagrams/windows.bon) | Windows and groups |
| Which groups one epoch re-evaluates | [affected-groups.bon](../diagrams/affected-groups.bon) | Incremental evaluation |
| What moving a sensor between rooms re-evaluates | [rebind.bon](../diagrams/rebind.bon) | Incremental evaluation |
| Room means, alarms, and a sum with parallel dependencies | [parallel-dag.bon](../diagrams/parallel-dag.bon) | Plans and scheduling |
| The five stages of one epoch | [epoch-pipeline.bon](../diagrams/epoch-pipeline.bon) | Epochs |
| Requests, private work, and reader snapshots across a commit | [epoch.bon](../diagrams/epoch.bon) | Epochs |
| Structural sharing between snapshots | [snapshots.bon](../diagrams/snapshots.bon) | Storage and history |
| The change log and the views derived from it | [storage.bon](../diagrams/storage.bon) | Storage and history |
| First-sensor update and correction sequence | [correction-sequence.bon](../diagrams/correction-sequence.bon) | First soft sensor |
| Graph versions turned into input spans | [snapshots-to-spans.bon](../diagrams/snapshots-to-spans.bon) | Design and intended use |
| A derived result feeding back through the integrator | [integrator-loop.bon](../diagrams/integrator-loop.bon) | Design and intended use |
| An order-dependent model as a change-feed consumer | [stateful-consumer.bon](../diagrams/stateful-consumer.bon) | Design and intended use |
| One late reading, handled by an operator and by a consumer | [late-reading.bon](../diagrams/late-reading.bon) | Design and intended use |
| Rust modules and the types that cross between them | [modules.bon](../diagrams/modules.bon) | Repository map, walkthrough slides |
| A plan as nested data | [plan.bon](../diagrams/plan.bon) | Walkthrough slides |

Create a descriptive source file under `docs/diagrams/`. Express positions with
relationships, reusable definitions, and one anchor to the canvas. Check and
render it with:

```sh
make docs-diagrams
```

Keep the book's [visual notation](../index.md) consistent: square white boxes
hold data, rounded gray boxes perform operations, cylinders indicate durable
storage, and a heavy dark commit bar marks the publication boundary. Relations
are drawn as `table`s with a shaded header row and monospace cells. Use explicit before/after values and `− REMOVE` / `+ INSERT`
labels for changes. Color does not encode status or data type. Layer enclosures
remain unfilled, and arrows show data movement or dependencies. In a timeline,
keep time horizontal and give private work and reader-visible state separate lanes.

Include the generated SVG from a page with a figure directive and meaningful alt
text, and give it a `label` so prose can cite it as `[](#fig-name)`, which
renders as a numbered figure reference. For example, from `docs/concepts/`:

````md
```{figure} ../_generated/diagrams/epoch.svg
:label: fig-epoch-timeline
:alt: Accepted requests are staged, computed, and published as one epoch.

One applied frontier describes the complete publication.
```
````

Visually inspect the generated figure as well as its solver diagnostics. Labels
are checked for overflow, but the solver cannot judge whether an illustration
explains the right idea. Commit the `.bon` source; generated SVGs and HTML are
ignored and regenerated by the build.

## Keep each page focused

Put an explanation of how the engine works in `docs/concepts/`, a guided tour of
the API in `docs/guide/`, a lesson in `docs/tutorials/`, a task in
`docs/how-to/`, lookup material in `docs/reference/`, and design rationale or
plans in `docs/design/`. Add the page to the appropriate section of `myst.yml`.
The structure follows [Diátaxis](https://diataxis.fr/).

Use `make docs-clean` to remove `_build/` and `docs/_generated/`, then run `make docs`
to verify the complete pipeline from generated-output-free sources. It preserves
source files, the documentation environment, engine databases, and benchmark
results.
