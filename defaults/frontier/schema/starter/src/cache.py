"""Memoization of subschema outcomes."""

_SCALARS = (str, int, float, bool)


def instance_key(instance):
    """Hashable identity of an instance value.

    Scalars are keyed by value so equal leaves share one entry; containers
    are keyed by object identity because they are not hashable.
    """
    if instance is None or isinstance(instance, _SCALARS):
        return instance
    return id(instance)


class EvaluationCache(object):
    """Maps ``(node, instance)`` pairs to ``Outcome`` objects.

    A cache is owned by one ``Validator`` and shared by all of its calls, so
    validating the same documents repeatedly does not repeat work.
    """

    __slots__ = ("_entries", "hits", "misses")

    def __init__(self):
        self._entries = {}
        self.hits = 0
        self.misses = 0

    @staticmethod
    def key_for(node, instance):
        return (node.uid, instance_key(instance))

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
