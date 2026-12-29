"""Annotation, error and per-subschema outcome records."""

from collections import namedtuple

from .resolver import format_pointer

#: Keywords whose values are reported as annotations by ``Validator.evaluate``.
ANNOTATION_KEYWORDS = (
    "title", "description", "default", "examples", "deprecated", "readOnly", "writeOnly",
)

Annotation = namedtuple("Annotation", "instance_location keyword schema_location value")
ErrorDetail = namedtuple("ErrorDetail", "instance_location schema_location keyword message")


def instance_pointer(path):
    """Render an instance path (tuple of keys / indexes) as a JSON Pointer."""
    return format_pointer(path)


class Outcome(object):
    """Immutable result of evaluating one subschema at one instance location.

    ``props`` and ``items`` hold the property names / array indexes of the
    instance at that location which were successfully evaluated, ``notes``
    maps ``(path, keyword, schema_location)`` to annotation values.
    """

    __slots__ = ("valid", "props", "items", "notes", "errors")

    def __init__(self, valid, props, items, notes, errors):
        self.valid = valid
        self.props = props
        self.items = items
        self.notes = notes
        self.errors = errors


_EMPTY = frozenset()
VALID = Outcome(True, _EMPTY, _EMPTY, {}, ())


class Collector(object):
    """Mutable accumulator used while a single subschema is being evaluated."""

    __slots__ = ("track", "props", "items", "notes", "cause")

    def __init__(self, track):
        self.track = track
        self.props = set()
        self.items = set()
        self.notes = {}
        self.cause = ()

    def add_prop(self, name):
        if self.track:
            self.props.add(name)

    def add_items(self, indexes):
        if self.track:
            self.items.update(indexes)

    def add_notes(self, notes):
        if self.track and notes:
            self.notes.update(notes)

    def note(self, path, keyword, location, value):
        if self.track:
            self.notes[(path, keyword, location)] = value

    def absorb(self, outcome):
        """Merge the annotations reported by an in-place subschema."""
        if not self.track:
            return
        if outcome.props:
            self.props.update(outcome.props)
        if outcome.items:
            self.items.update(outcome.items)
        if outcome.notes:
            self.notes.update(outcome.notes)

    def finish(self):
        if not (self.props or self.items or self.notes):
            return VALID
        return Outcome(True, frozenset(self.props), frozenset(self.items), self.notes, ())

    def fail(self, path, location, keyword, message):
        detail = ErrorDetail(instance_pointer(path), location, keyword, message)
        return Outcome(False, frozenset(self.props), frozenset(self.items), self.notes,
                       (detail,) + tuple(self.cause))
