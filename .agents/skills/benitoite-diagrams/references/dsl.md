# Benitoite DSL reference

Use this reference while creating or revising `.bon` diagrams. For implementation-level detail or newer syntax, consult `docs/language.md`, `docs/definitions.md`, and representative files in `examples/`.

## Minimal complete drawing

```text
canvas page 640 360
param gap: Length = 60

rectangle client
rectangle server
label client Client
label server Server
edge request client.east -> server.west

constraint layout {
  client.width == 160
  client.height == 80
  client.left == 80
  client.center.y == page.center.y
  server.width == client.width
  server.height == client.height
  server.left == client.right + gap
  server.center.y == client.center.y
}
```

A document needs one positive-integer canvas, declarations, and enough constraints to produce unique primitive geometry. Canvas dimensions are at most 10,000. The canvas is a rectangular object named by the declaration (`page` above), with normal bounds properties.

## File structure and expressions

- One declaration or relationship per line; no semicolons.
- `//` begins a comment outside quoted strings.
- A block's opening brace stays on its declaration line; its closing brace is alone.
- Identifiers use simple unquoted names. Qualified names such as `card.box` address objects inside definition instances.
- Numeric expressions support decimal literals, references, parentheses, unary `-`, `+`, `-`, and `*` with normal precedence.
- Parameters are `Length`, `Scalar`, or `Color`: `param width: Length = 160`, `param ink: Color = "#243b68"`. A `Color` is a paint value only; it cannot appear in a constraint.
- Shape and layout properties are `width`, `height`, `left`, `right`, `top`, `bottom`, `center.x`, and `center.y`. Circles also expose `diameter`.
- Edge properties are `start.x`, `start.y`, `end.x`, `end.y`, `center.x`, and `center.y`.
- Equality is `==`. Types track length dimensions, so use a `Scalar` for dimensionless ratios.

## Shapes, labels, and text

```text
rectangle box
circle status
diamond decision
database store
label box Cache
text title in box "Buffer pool"
text details in box "page_id: u64\npin_count: u32"
```

Shapes are `rectangle`, `circle`, `triangle`, `diamond`, `ellipse`, and `database` (a cylinder); all but `circle` take independent width and height. `label target ...` attaches simple text to a shape or edge. A literal `\n` makes multiple lines. Quote definition `Text` arguments and named `text` strings; JSON escapes such as `\n`, `\"`, and `\\` are supported.

Named `text` lets independently styled text share one owner. Text and labels are annotations: they follow owner bounds but do not participate in constraints, size measurement, wrapping, or collision avoidance.

## Constraints and relationships

```text
constraint placement {
  center(box, page)
  box.width == 300
  box.height == 160
  status.diameter == 24
  status.right == box.right - 20
  status.top == box.top + 20
}

constraint nesting {
  contains(box, status, 12)
}
```

`center(a, b)` equates both center axes. `contains(outer, inner, padding)` requires the inner bounds to remain inside the outer bounds by at least the padding. It does not create a scene-tree parent, move children automatically, impose exact inset, or size the outer object.

`pack(outer, inner …, padding: expression)` does size the outer object: its bounds equal the tight bounding box of every listed object grown by the padding on all four sides. Prefer it over giving a container a literal width, height, and position. Any number of inner objects is accepted, including layouts. `padding:` is optional and defaults to zero. The outer object may not be the canvas or appear among its own contents.

```text
constraint bands {
  pack(header, page_id, slot_count, free_bytes, padding: 24)
  pack(frame, header, body, padding: 34)
}
```

Set-wide relationships replace a repeated equation:

```text
constraint levels {
  align(top, left.box, middle.box, right.box)
  same_size(left.box, right.box)
  distribute(center.x, 430, left.box, middle.box, right.box)
  middle.box.center.x == root.box.center.x
}
```

`align(property, …)` gives every listed object the same `left`, `right`, `top`, `bottom`, `center.x`, `center.y`, `width`, or `height`. `same_width`, `same_height`, and `same_size` are the dimension shorthands. `distribute(property, step, …)` makes successive objects differ by `step`; distributing `center.x` spaces centres evenly whatever each object's width is, which a `row` cannot express. Anchor one object separately, since these only fix differences.

`fan` places several edge endpoints along one side:

```text
edge left_child parent.south(?) -> a.north
edge right_child parent.south(?) -> b.north
constraint ports {
  fan(parent.south, left_child, right_child, gap: 60)
}
```

Endpoints are spread `gap` apart in order, centred on the side midpoint. `gap:` is required. Each listed edge needs exactly one movable endpoint on that object and side, written `parent.south(?)`; a bare port is already pinned to the midpoint and is rejected. Leave the far end a bare port unless it genuinely needs placing. A spread wider than the side it attaches to is unsatisfiable.

`<=` and `>=` accept the same expressions as `==`:

```text
constraint clearance {
  body.left >= sidebar.right + 24
  body.right <= page.right - 40
}
```

Use an inequality to state a requirement, such as clearance or a bound, without choosing a coordinate, or to document an invariant that other constraints already imply. Inequalities alone leave a drawing underconstrained, which the solver reports as a status rather than an error, so a finished figure still needs the equalities that pin its geometry.

Practical uniqueness checklist:

- Anchor at least one object or layout to `page` in both axes.
- Determine every rectangle's width, height, horizontal position, and vertical position, directly or transitively.
- Determine each circle's diameter and center or equivalent bounds.
- Determine every movable port coordinate.
- Parameters are fixed by their declared value; constraints may reuse them.

### Code blocks

```text
code fetch in box python "page = pool.fetch(id)\nreturn page.data"
code evict in policy from "snippets/clock.rs"
code demo in box from "https://example.com/demo.py"
style evict font-size:12 theme:"Solarized (light)"
```

Style options may follow the source on the declaration line, so a shared listing look is named once:

```text
style_set listing padding:16 dy:26 font-size:13
code fetch in caller python "page = pool.fetch(id)" use:listing
code evict in policy from "snippets/clock.rs" use:listing theme:"Solarized (light)"
```

`code name in owner [language] "source"` or `... from "path or URL"` draws a syntax-highlighted listing. The language is a name or extension (`rust`, `rs`, `python`, `sql`); an included file's extension picks it when omitted. Relative paths resolve against the `.bon` file's directory. Code defaults to monospace, `align:left`, `anchor:top`, and accepts every text option plus `theme` (`InspiredGitHub` default, `Solarized (light)`, `Solarized (dark)`, `base16-ocean.light`, `base16-ocean.dark`, `base16-eighties.dark`, `base16-mocha.dark`). Size the box to the listing: at 13px monospace each character is about 7.8 units wide and each line 17 units tall; overflow is warned about.

## Styles

Options are unordered, and later directives override only supplied fields.

```text
style box fill:#eff6ff stroke:#243b68 stroke-width:2
style title anchor:top align:left padding:20 font-size:24 font-weight:bold
style details align:left padding:24 font-family:monospace color:#52677a
```

Shape options: `fill`, `stroke`, and nonnegative `stroke-width`. The aliases `fill-color`, `stroke-color`, and legacy `stroke_width` are accepted.

Text options: `color`, `font-family`, positive `font-size`, `font-weight`, `font-style`, `text-decoration`, `anchor` (`top`, `center`, `bottom`), `align` (`left`, `center`, `right`), nonnegative `padding`, `dx`, `dy`, and positive `line-height`. Quote values containing spaces. Styles can target shapes, named text, table cells, and edges where supported.

Visual options: nonnegative `corner-radius` (rectangles), `rotation` in clockwise degrees, and `opacity` in `[0, 1]`. Rotation is visual only; constraints and ports keep the unrotated bounds.

A bare word in a paint position must be a color keyword (`navy`, `none`) or a `Color` parameter; a typo is an error. Every measured option takes a parameter instead of a literal: `stroke-width`, `font-size`, `line-height`, `padding`, `dx`, `dy`, and `corner-radius` take a `Length`; `rotation` and `opacity` take a `Scalar`.

### Named looks: Color params, style sets, and `use`

Keep a drawing's palette and repeated looks in one place instead of repeating options on every object:

```text
param ink: Color = "#243b68"
param wash: Color = #eef3fa
param title_size: Length = 17

style_set band fill wash stroke ink stroke_width 2
style_set band_title {
  use band
  anchor:top align:left padding:8 font-size:title_size font-weight:bold
}

rectangle zoom_header use:band_title fill #ffffff
text title in frame "Slotted page" use:band_title font-size:28
```

- `style_set name option …` (one line) or `style_set name { … }` (one option group per line) names a bundle. Sets are top-level only; a set may `use` sets declared above it.
- `use:a,b` applies bundles in order. Options written on the same line win over every set it uses, and a later `style` line still wins over both.
- A shape, `text`, or `code` declaration takes the same options a `style` line takes, so an object that only needs a named look needs no second line. Edges, layouts, and table cells still use separate `style` lines.
- `use` also applies definitions, so it composes geometry as well as style. In a declaration's `use` list a definition receives the declared object as its first argument; with arguments, give it its own line. A definition applied this way may add relationships and styles but not declare objects:

```text
define Clearance(target: Box, room: Length = 40) {
  target.height >= room
}
define Quiet(target: Box, size: Length = 15) {
  style target font-size:size color #65727e
}
rectangle note use:band,Quiet
use Clearance(note, room: 90)
```

- Inside a definition, a body can `use` a set and an argument can supply a whole style value: `style box use:band color tone`.

Prefer a `Color` parameter for any color used more than once, and a `style_set` for any look shared by two or more objects. See `examples/heap_scan.bon`, `examples/slotted_page.bon`, and `examples/code_blocks.bon`.

## Edges and ports

```text
edge request client.east -> server.west
label request request\nrecord
label_side request above
```

Ports are `north`, `south`, `east`, and `west`. For rectangles, layouts, and cells:

- `box.east` uses the side midpoint.
- `box.east(0.25)` uses a fixed fractional position in `[0, 1]`.
- `box.east(fraction)` uses a `Scalar` parameter.
- `box.east(?)` frees the along-side coordinate, which must then be constrained through edge endpoint properties.

Fractions run left-to-right on north/south and top-to-bottom on east/west. Circles support fixed cardinal ports only. Connectors are directed and straight by default. `style link routing:orthogonal` routes horizontal and vertical segments around shapes after solving (it does not avoid other arrows or labels), and `style link via:"120,80 120,200"` gives explicit intermediate points without obstacle checks. `label_side` accepts `left`, `right`, `above`, or `below` and requires a labeled edge.

For parallel vertical lanes:

```text
edge down upper.south(?) -> lower.north(?)
edge up lower.north(?) -> upper.south(?)
constraint lanes {
  down.start.x == upper.center.x - 40
  down.end.x == down.start.x
  up.start.x == lower.center.x + 40
  up.end.x == up.start.x
}
```

## Flow layouts

`row` and `column` place already declared shapes without resizing them and without a stated width or height. Each item keeps its own size, `gap` separates them along the flow direction, `align` chooses the shared cross-axis edge, and the layout's bounds wrap the items.

```text
column stack {
  items header body footer
  gap 16
  align left
}
constraint place {
  center(stack, page)
}
```

A column accepts `align left`, `align center.x`, or `align right` and defaults to `center.x`. A row accepts `align top`, `align center.y`, or `align bottom` and defaults to `center.y`. Give exactly one `items` line per layout, naming existing shapes or other layouts in order. An object may occupy only one layout slot.

Naming items after the edge overrides the default for those items, which is how one block hugs the left edge while another hugs the right:

```text
column body {
  items directory records
  gap 40
  align left
  align right records
}
```

Items align against the layout's own bounds, so mixing edges leaves the cross axis undetermined until the layout's own width (column) or height (row) is constrained.

An item whose size along the flow direction is never constrained absorbs the remaining space once the layout is sized:

```text
row page_body {
  items record_a record_b free_space
  gap 8
}
constraint fill {
  page_body.width == page.width - 48
}
```

`free_space` needs a height but no width. Several such items share the slack once `same_width` or `same_height` ties them together. There is no `fill` keyword: leaving the size unstated is the mechanism.

A flow layout is an ordinary layout, so it has bounds and ports: `center(stack, page)`, `contains(frame, stack, 20)`, `pack(frame, stack)`, and edges to `stack.east` all work. Prefer a `row` or `column` plus a `pack` over a chain of `a.top == b.bottom + gap` equations. See `examples/relative_layout.bon` for a compact case and `examples/heap_scan.bon` or `examples/slotted_page.bon` for full figures.

When a region should reserve room to grow, declare that free space as an invisible spacer and put it in the flow:

```text
define Growth() {
  rectangle box
  style box fill none stroke none
  box.width == 2
}
directory_growth: Growth()
column directory_stack {
  items slot_0.box slot_1.box directory_growth.box
  gap item_gap
  align left
}
```

The spacer then takes part in ordinary relationships, so `directory_stack.height == record_stack.height` asks two bands to match and lets the solver work out the spare room instead of fixing each band's height by hand.

Choose a grid or table when rows and columns are part of the visual semantics and every cell should fill its slot. Choose a row or column when the members should keep their own sizes.

## Grids and tables

A grid arranges already declared shapes or nested layouts:

```text
grid nodes {
  row a b c
  row d e f
  gap 20
  columns 1 2 1
}
constraint grid_bounds {
  center(nodes, page)
  nodes.width == 560
  nodes.height == 240
}
```

Rows must be rectangular. Grid slots share row heights; columns are equal unless positive literal `columns` ratios are provided. Each member fills its slot. A circle therefore requires a square slot.

A table creates its cells; do not predeclare them:

```text
table packet {
  columns 2 3 1
  row field encoding bytes
  row source address size
}
label field Field
constraint table_bounds {
  center(packet, page)
  packet.width == 600
  packet.height == 120
}
```

Tables have zero gap and coincident adjacent borders. Grid and table layout bounds are invisible but expose ordinary bounds and ports. There are no merged cells or empty slots.

## Reusable definitions

Use definitions for repeated semantic units, not merely to shorten a few lines.

```text
define Node(title: Text, width: Length = 180) {
  rectangle box
  label box title
  box.width == width
  box.height == 70
}

reader: Node("Reader")
decoder: Node("Decoder", 220)
```

Argument types are `Box`, `Shape`, `Circle`, `Edge`, `Length`, `Scalar`, and `Text`. Required positional arguments precede named arguments. Each call creates fresh internal identities; `reader.box` names the internal rectangle. Definitions may create objects and relationships, accept references to existing objects, and instantiate other definitions. They may be declared after their use, but cannot recurse. Put reusable parameters in the signature rather than declaring `param` inside a definition.

Definitions do not create an implicit visual group. Internal names remain accessible, and `contains` retains its geometric meaning.

## Resize handles

The supported editing contract is intentionally narrow:

```text
param diameter: Length = 180
circle orb
constraint size {
  orb.diameter == diameter
  center(orb, page)
}
handle orb.resize edits diameter
```

The handle target must be a circle, and the edited `Length` parameter must be directly equated to its diameter. Handles inside definitions are unsupported.

## Text that does not fit

Labels do not participate in solving, so a box can be too small for its text and
still solve uniquely. `bon check` reports each label or named text that does not
fit the box it is drawn in:

```text
warning: line 118: label "record 1" does not fit record_1.box: 126 units wide in a box of 120
```

Treat these as defects and widen the box, shorten the text, or reduce the font
size. Boxes with no fill and no stroke, boxes smaller than their own font size,
and edge labels are not measured. Widths come from a table for the three generic
families; fonts are not embedded, so a viewer with a wider substitute face still
renders wider text.

## Common failure modes

- **Underconstrained:** a free translation, unspecified dimension, or unconstrained `(?)` port remains. Add a meaningful relation to existing geometry rather than an arbitrary coordinate.
- **Unsatisfiable:** two rules disagree, containment padding cannot fit, a layout has nonpositive cell sizes, or a fixed port is constrained inconsistently. Use the editor's reported conflicting rules and source spans.
- **Type error:** length arithmetic has incompatible dimensions, or a `Scalar` is used where a `Length` is required.
- **Unexpected label overlap:** labels are not measured. Increase object size, shorten or split text, lower font size, or adjust anchor/alignment/offsets.
- **Unexpected containment behavior:** `contains` is padded inequality, not ownership or exact inset. Position and size both outer and inner objects explicitly.
- **Messy connectors:** edges are straight unless styled `routing:orthogonal` or given `via` points. Reposition nodes, use different sides, constrain movable ports into separate lanes, or route the edge.
