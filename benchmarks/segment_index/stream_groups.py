"""Plan immutable stream assignments for a bulk source archive.

Choose one ordering and cut it at approximate equal row counts. Never
split a stream between groups. A new plan would apply only to new files.
The read path always uses the published file index, so changing assignments
later would not invalidate a historical lookup.
"""


def assign(counts, groups, method, first_pass=None):
    """Assign streams by ID, rows per archive or first observed build pass.

    Counts must be positive integers. The access order requires a pass for
    every stream and describes a replay with advance knowledge of the trace.
    A large stream may span several target cuts, leaving empty group IDs.
    """
    if groups < 1 or any(n <= 0 for n in counts.values()):
        raise ValueError("positive group count and stream sizes required")
    if method == "id":
        order = sorted(counts)
    elif method == "density":
        order = sorted(counts, key=lambda s: (counts[s], s))
    elif method == "access":
        if first_pass is None or counts.keys() - first_pass.keys():
            raise ValueError("access order requires complete observations")
        order = sorted(counts, key=lambda s: (first_pass[s], s))
    else:
        raise ValueError(method)
    total = sum(counts.values())
    result = {}
    consumed = 0
    for stream in order:
        # Place a run according to its midpoint. Using the first row instead
        # would give the bucket on the left all the weight at a boundary.
        result[stream] = (2 * consumed + counts[stream]) * groups // (2 * total)
        consumed += counts[stream]
    return result


def spans(start, end, width):
    """Preserve the initial sparse prefix and truncate the last interval."""
    if not 0 < start < end or width <= 0:
        raise ValueError("invalid span boundaries")
    yield 0, start
    for lo in range(start, end, width):
        yield lo, min(lo + width, end)
