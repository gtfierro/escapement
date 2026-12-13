"""Check stream routing and configurable half-open windows without the archive."""
import unittest

from stream_groups import assign, spans


class AssignmentTest(unittest.TestCase):
    """Group boundaries must not depend on input scan order or split a stream."""

    def test_id_balances_rows(self):
        """Several light streams can occupy the same space as one dense stream."""
        sizes = {40: 1, 20: 2, 10: 4, 30: 1}
        expected = {10: 0, 20: 1, 30: 1, 40: 1}
        self.assertEqual(assign(sizes, 2, "id"), expected)
        self.assertEqual(assign(dict(reversed(sizes.items())), 2, "id"), expected)

    def test_density_and_access_order(self):
        """IDs break ties when a pass or count does not give a unique order."""
        sizes = {1: 4, 2: 1, 3: 2, 4: 1}
        self.assertEqual(assign(sizes, 2, "density"), {2: 0, 4: 0, 3: 0, 1: 1})
        first = {1: 9, 2: 7, 3: 8, 4: 9}
        self.assertEqual(assign(sizes, 2, "access", first), {2: 0, 3: 0, 1: 1, 4: 1})
        with self.assertRaises(ValueError):
            assign(sizes, 2, "access", {1: 9})

    def test_heavy_stream_and_invalid_sizes(self):
        """A heavy run may span targets but gets one in-range file assignment."""
        self.assertEqual(assign({1: 1, 2: 98, 3: 1}, 8, "id"), {1: 0, 2: 4, 3: 7})
        self.assertEqual(assign({}, 5, "id"), {})
        for sizes, groups, method in [({1: 0}, 1, "id"), ({1: 2}, 0, "id"), ({1: 2}, 2, "other")]:
            with self.assertRaises(ValueError):
                assign(sizes, groups, method)

    def test_spans(self):
        """Cover the sparse prefix and a partial tail exactly once."""
        self.assertEqual(list(spans(7, 19, 5)), [(0, 7), (7, 12), (12, 17), (17, 19)])
        self.assertEqual(list(spans(7, 17, 5)), [(0, 7), (7, 12), (12, 17)])
        with self.assertRaises(ValueError):
            list(spans(7, 17, 0))


if __name__ == "__main__":
    unittest.main()
