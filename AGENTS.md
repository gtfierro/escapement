# Escapement developer guidance

## Source comments and docstrings

Use Redis's source as a model for explaining how the implementation works close to the code. [Redis dictionary source](https://github.com/redis/redis/blob/unstable/src/dict.c) · [Redis networking source](https://github.com/redis/redis/blob/unstable/src/networking.c)

- Give complex modules a short overview of their responsibilities, the data they own, and how work moves through them. Use `//!` for Rust module documentation.
- Use `///` docs for Rust items and docstrings for Python functions and methods. Document public entry points and non-obvious helpers, including relevant preconditions, side effects, ordering guarantees, and failure behavior.
- Put inline comments next to the decisions they explain. Document why a lock spans a block, when a write becomes visible, or what recovery must preserve.
- Use the codebase's terminology and focus each comment on what a reader needs to understand. Update nearby comments and docstrings when the behavior changes.
