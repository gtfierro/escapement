---
name: benitoite-diagrams
description: Create or revise constraint-based diagrams in the Benitoite `.bon` DSL. Use for architecture diagrams, data-structure illustrations, pipelines, tables, grids, connected boxes, and other visuals that should be authored as Benitoite source; do not use for the separate low-level Rust API.
---

# Benitoite Diagrams

Turn the requested visual and semantic relationships into a solved Benitoite document. Preserve the user's terminology and intended reading order. Deliver editable `.bon` source, not hand-positioned SVG.

Before authoring or substantially revising a diagram, read the relevant sections of [references/dsl.md](references/dsl.md). Treat the repository's `docs/language.md`, `docs/definitions.md`, parser, and existing `.bon` examples as the source of truth if the local language has changed.

## Workflow

1. Identify the diagram's objects, containment, reading direction, repeated components, connections, and labels. Mark repeated semantic units and shared dimensions before writing them out. Choose a canvas aspect ratio that suits that structure.
2. Express structure relationally. Anchor the composition to `page` exactly once, with `center` or a single pair of coordinates, and derive every other position from another object. Use parameters for dimensions, gaps, and scalar fractions that may need tuning. Every primitive and movable edge endpoint must be fully determined.
3. Reach for a layout relationship before writing position equations. Use `row` or `column` to place a sequence of differently sized objects, `grid` or `table` when rows and columns are genuinely part of the visual semantics and cells should fill their slots, and `pack` to size a container from its contents. Use `contains` only when the outer box is already sized and merely needs to enclose something.
4. Add edges after the shapes are positioned. Prefer a bare cardinal port, which is already its side midpoint and needs no constraint. Use a movable `side(?)` port only where something must place it: `fan` for several arrows leaving one side, or an equation for a deliberate lane.
5. Add restrained styling and labels last. Name each repeated color with a `param name: Color`, each look shared by two or more objects with a `style_set`, and apply them with `use:` on the line that declares the object. Use named `text` when parts of one object need independent formatting.
6. Reuse a typed `define` for every repeated or coherent semantic component. Give it `Text`, `Length`, `Scalar`, `Shape`, `Box`, or `Edge` arguments with useful defaults, then create fresh instances instead of copying declarations and constraints. Compose definitions when a component contains smaller repeated components. Keep small one-off drawings direct.
7. Save the source to the user-requested path. If none is given, choose a descriptive `.bon` filename in the current task's output location without overwriting an existing file.
8. Validate with `bon check`, or the local editor/render path. Fix parse errors, type errors, contradictions, and underconstraint before finishing. Fix every text-overflow warning too: a drawing can solve uniquely and still draw a label outside its box. Then visually inspect the solved result when practical.

## The relational vocabulary in practice

Both snippets below parse and solve uniquely. Read the comments: they say why
each relationship was chosen over the equations it replaces.

Sequences, containers, filler, and a guard:

```text
canvas page 760 420
param gap: Length = 12
param inset: Length = 30

// The look rides on the declaration, so the frame needs no style line.
rectangle frame fill:#f7f8fa stroke:#243b68 stroke-width:2 anchor:top align:left padding:14 font-size:22 font-weight:bold
label frame Page

rectangle used_a
rectangle used_b
rectangle spare
rectangle caption
rectangle footnote

// A row keeps each item's own width. `spare` states no width, so it absorbs
// whatever the others leave once the row itself has been sized.
row body {
  items used_a used_b spare
  gap gap
  align top
}

// One column, but the caption hugs the left edge and the footnote the right.
// Mixing edges means the column's own width has to be stated.
column stack {
  items caption body footnote
  gap gap
  align left
  align right footnote
}

constraint sizes {
  used_a.width == 160
  used_b.width == 120
  same_height(used_a, used_b, spare)
  used_a.height == 60
  caption.width == 200
  footnote.width == 240
  same_height(caption, footnote)
  caption.height == 24
  body.width == 520
  stack.width == body.width
}

constraint frame_and_anchor {
  // The frame is sized by what it holds, not by a literal width and height.
  pack(frame, stack, padding: inset)
  // A guard that states a bound without choosing a coordinate.
  frame.width <= page.width - 40
  // The only absolute placement in the drawing.
  center(frame, page)
}
```

Levels, shared sizes, and several arrows leaving one side:

```text
canvas page 720 340
param level_gap: Length = 70
param child_gap: Length = 40

rectangle root
rectangle a
rectangle b
rectangle c

// The fanned end is movable; the far end is a bare port, already the midpoint.
edge to_a root.south(?) -> a.north
edge to_b root.south(?) -> b.north
edge to_c root.south(?) -> c.north

row children {
  items a b c
  gap child_gap
}
column tree {
  items root children
  gap level_gap
  align center.x
}

constraint shape {
  root.width == 200
  root.height == 60
  // One relationship instead of a pair of equations per child.
  same_size(a, b, c)
  a.width == 140
  a.height == 70
  // Spread the three arrows evenly across the root's lower edge.
  fan(root.south, to_a, to_b, to_c, gap: 60)
  center(tree, page)
}
```

### Choosing between them

| Want | Use | Not |
| --- | --- | --- |
| A sequence of differently sized boxes | `row` / `column` | a chain of `b.left == a.right + gap` |
| Cells that all fill their slot | `grid` / `table` | a flow layout |
| A container sized by its contents | `pack(outer, inner …, padding: p)` | literal width and height plus `contains` |
| A box that takes the leftover space | leave its size unstated, size the layout | `outer.right - item.left - inset` |
| One block left, another right, same column | `align right <item>` | separate equations against the container |
| One property shared across a set | `align(property, …)`, `same_size`, `same_width` | one equation per object |
| Even centre spacing regardless of width | `distribute(center.x, step, …)` | a `row`, which spaces bounds |
| Several arrows off one side | `fan(box.side, …, gap: g)` | one `start.x` equation per arrow |
| A clearance or bound, not a position | `<=` / `>=` | an equality that overdetermines it |
| An arrow meeting the middle of a side | a bare port, `target.north` | `target.north(?)` plus an equation |

Two things a flow layout cannot determine on its own, both of which need the
layout's own size stated: an item that absorbs the leftover space, and items
aligned to different edges.

## Authoring rules

- Keep the top-level document as a composition of shared parameters, definition instances, inter-instance relationships, and final styling. Do not expand a reusable component by hand just to make the file self-contained.
- Put values that vary between instances in a definition signature, and put values shared across the whole drawing in top-level `param` declarations. Pass shared parameters explicitly so spacing and dimensions stay synchronized; do not declare `param` inside a definition.
- Use `grid` for repeated existing shapes and `table` for repeated rectangular cells. Use named `text` declarations when one object needs multiple independently styled annotations rather than duplicating shapes or packing unrelated content into labels.
- Use `center`, `contains`, named constraint blocks, and qualified instance names to express relationships once at the appropriate composition level. A definition should own the geometry of its component; the outer document should place instances and connect them.
- Prefer a short, parameterized source file that explains the diagram's structure over a longer file that repeats equivalent declarations. Remove an abstraction when it only hides a one-off relationship or makes the diagram harder to read.

- Use one declaration or relationship per line, no semicolons, and `//` comments only where they clarify intent.
- Write at most one absolute placement per drawing, the anchor to `page`. Every other position comes from a layout relationship or an equation against another object. A literal in a `left`, `top`, `right`, `bottom`, `center.x`, or `center.y` constraint is a defect to fix, not a shortcut.
- Replace a chain of `b.top == a.bottom + gap` equations with a `column`, and a chain of `b.left == a.right + gap` equations with a `row`. Both keep each item's own size, so they suit sequences of unequal boxes; a `grid` forces every cell to fill its slot.
- Never give a container a literal width, height, and position. `pack(outer, inner …, padding: p)` makes its bounds the tight bounding box of its contents, so the container follows when the contents change.
- To make one item absorb the space the others do not use, constrain the layout's size and leave that item's size along the flow direction unstated. Do not compute it with arithmetic. Several such items share the slack once `same_width` or `same_height` ties them together.
- Within one flow layout, `align edge item …` overrides the default for those items, so a left-hugging block and a right-hugging block can share a column. Mixing edges requires the layout's own cross-axis size to be constrained.
- Use `<=` and `>=` for clearance, bounds, and invariants that should not fix a coordinate. Remember that inequalities alone leave the drawing underconstrained.
- Use `align(property, …)`, `same_size`, `same_width`, `same_height`, and `distribute(property, step, …)` instead of repeating the same equation across a set of objects. `distribute(center.x, …)` spaces centres evenly whatever each object's width is, which a `row` cannot do.
- Use `fan(parent.south, edge_a, edge_b, …, gap: g)` for several arrows leaving one side of a box. Writing one `start.x` equation per arrow is the pattern it replaces. Give the fanned end a movable `parent.south(?)` port and leave the far end as a bare port.
- Give every shape a determined width, height, and position. A circle's diameter determines both dimensions. Sizes still have to be stated, because labels are not measured: allow generous padding for a container's own title, which is drawn inside its top edge.
- Avoid redundant constraints unless they document an important invariant; conflicting redundant equations make the drawing unsatisfiable.
- Remember that labels do not affect geometry. Allocate enough space explicitly and use multiline text or font sizing when necessary. `bon check` measures the result and warns when a label does not fit, so size boxes generously and then let that check confirm it rather than guessing twice.
- Prefer straight edges and plan the layout around them. `style edge routing:orthogonal` routes around shapes when a straight line cannot work, but it does not avoid other arrows or labels, and nothing prevents shapes from overlapping.
- Keep styling out of the way of structure. Put options on the declaration line (`rectangle box use:panel`, `text t in box "…" use:caption`, `code c in box rust "…" use:listing`) rather than a separate `style` line, name repeated colors with `Color` parameters and repeated looks with `style_set`, and reserve `style` lines for edges, layouts, table cells, and per-instance overrides. `use` also applies a relationship-only definition, as in `use Clearance(note, room: 90)`.
- Do not invent unsupported syntax. The text DSL has `==`, `<=`, and `>=`, but not division, powers, arbitrary function calls, automatic graph layout, or automatic text wrapping. Comparisons are relationships, not operators inside an expression.
- Preserve existing source organization, comments, names, and reusable definitions when editing unless the requested change requires restructuring.

## Verification and handoff

`bon check <file>.bon` is the quickest gate: it reports parse, type, solver and uniqueness problems, and prints a warning for every label that does not fit the box it is drawn in. Treat those warnings as defects.

For a visual check, run the editor from the Benitoite checkout with `cargo run -- editor <directory-containing-bon-files>` and open `http://127.0.0.1:8787`. The editor reports the same diagnostics, lists the text-overflow warnings under the source pane, and selects the offending line when one is clicked. A failed solve keeps the last valid preview, so verify the status rather than trusting the image alone.

In the final response, link the created `.bon` file and state whether it was parse/solve checked and visually inspected. Mention any intentional limitation, such as unmeasured labels or straight-line routing, only when it materially affects the result.
