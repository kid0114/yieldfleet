"""Memoization of subschema outcomes within a single evaluation."""


class EvaluationCache(object):
    """Maps evaluation keys to ``Outcome`` objects.

    One cache instance belongs to one top-level evaluation call; the
    evaluator creates a fresh instance for every call so outcomes never
    outlive the instance document they were computed for.
    """

    __slots__ = ("_entries", "hits", "misses")

    def __init__(self):
        self._entries = {}
        self.hits = 0
        self.misses = 0

    def lookup(self, key):
        outcome = self._entries.get(key)
        if outcome is None:
            self.misses += 1
        else:
            self.hits += 1
        return outcome

    def store(self, key, outcome):
        self._entries[key] = outcome

    def clear(self):
        self._entries.clear()

    def __len__(self):
        return len(self._entries)
