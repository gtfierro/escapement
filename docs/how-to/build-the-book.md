# Build the book

Install `uv`, Node.js, and the Benitoite `bon` CLI. From the repository root, run:

```sh
make docs
```

The build checks and renders the Benitoite figures, then builds the pages in
[`myst.yml`](../../myst.yml) into `_build/html/` using the locked Jupyter Book
environment in `docs/`.

```sh
make docs-serve
```

Open the address printed by Jupyter Book for a preview that updates
as you edit. To test the first example, see [A room mean](../tutorials/first-soft-sensor.md).

Edit the `.bon` files in `docs/diagrams/`. Run `make docs-diagrams` to
check and refresh the SVGs in `docs/_generated/diagrams/` during a preview.
Set `BON` to an executable path if the CLI is outside your shell's search
path. Use an accessible description and a caption when adding a figure.
