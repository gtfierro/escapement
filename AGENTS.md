# Escapement developer guidance

## Source comments and docstrings

Use Redis's source as a model for explaining how the implementation works close to the code. [Redis dictionary source](https://github.com/redis/redis/blob/unstable/src/dict.c) · [Redis networking source](https://github.com/redis/redis/blob/unstable/src/networking.c)

- Give complex modules a short overview of their responsibilities, the data they own, and how work moves through them. Use `//!` for Rust module documentation.
- Use `///` docs for Rust items and docstrings for Python functions and methods. Document public entry points and non-obvious helpers, including relevant preconditions, side effects, ordering guarantees, and failure behavior.
- Put inline comments next to the decisions they explain. Document why a lock spans a block, when a write becomes visible, or what recovery must preserve.
- Use the codebase's terminology and focus each comment on what a reader needs to understand. Update nearby comments and docstrings when the behavior changes.

## Current documentation and history

The chapters listed in `myst.yml` (`docs/index.md` through `docs/api.md`) describe how Escapement works now. Keep them current, and cite them from code by file and section, such as `docs/execution.md`, "Build passes".

The plans, design drafts, experiment reports and agent coordination files behind 0.5 (the scaling plan, the evaluator and change log designs, `IMPLEMENTATION.md`, `docs/layout-10/` and the storage experiments) were removed after commit `08a82cd`. They are history, not instructions. Read one with `git show 08a82cd:<path>`. Where they disagree with the chapters or the code, the chapters and the code are right.

At that commit, layout 10's acceptance gates H0–H3 had passed. H4 (full-scale verification with the corrected cleaner) was open, and H5 (production cutover at Eichler) was on hold. Both concern the Eichler deployment, not the library.
