"""Check complete CDC windows against independently enumerated states."""

from collections import Counter
from itertools import permutations, product
import unittest


ABSENT = object()


def delta(events):
    changes = Counter()
    for key, image, direction in events:
        changes[key, image] += direction
    return -changes, +changes


class NestedCapture(unittest.TestCase):
    def test_all_capture_orders(self):
        # Extend the earlier per-key model to arbitrary trigger completion
        # order. None is a SQL NULL, distinct from absence.
        for path in product([ABSENT, None, "1.0", "1.00", "88"], repeat=4):
            states = [Counter() if v is ABSENT else Counter({(4, v): 1}) for v in path]
            transactions = [
                [(4, v, sign) for v, sign in ((a, -1), (b, 1)) if v is not ABSENT]
                for a, b in zip(path, path[1:])
            ]
            for start, stop in ((0, 1), (1, 3), (0, 3)):
                old, new = states[start], states[stop]
                events = sum(transactions[start:stop], [])
                expected = old - new, new - old
                for order in set(permutations(events)):
                    self.assertEqual(delta(order), expected)

    def test_move_cross_source_and_rolled_back_subtransaction(self):
        before = Counter({("a", 4): 1, ("b", 4): 2})
        after = Counter({("a", 5): 1, ("b", 4): 1})
        captured = [("a", 5, 1), ("b", 4, -1), ("a", 4, -1)]
        self.assertEqual(delta(captured), (before - after, after - before))
        self.assertNotEqual(delta(captured + [("a", 4, 1)]), delta(captured))


if __name__ == "__main__":
    unittest.main()
