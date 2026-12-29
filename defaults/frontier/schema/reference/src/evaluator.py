"""Evaluation of compiled schema graphs against JSON instances."""

from .annotations import Annotation, Collector, VALID, instance_pointer
from .cache import EvaluationCache
from .compiler import Compiler
from .resolver import DEFAULT_ROOT_URI, Registry, SchemaError

DEFAULT_MAX_STEPS = 200000


class EvaluationLimitExceeded(SchemaError):
    """Raised when one call needs more than ``max_steps`` evaluation steps."""


class ValidationError(Exception):
    """Raised by ``Validator.validate`` for an invalid instance."""

    def __init__(self, errors):
        message = errors[0].message if errors else "instance is invalid"
        super(ValidationError, self).__init__(message)
        self.errors = list(errors)


class Result(object):
    """Outcome of ``Validator.evaluate``."""

    __slots__ = ("valid", "annotations", "errors", "steps")

    def __init__(self, valid, annotations, errors, steps):
        self.valid = valid
        self.annotations = annotations
        self.errors = errors
        self.steps = steps

    def __repr__(self):
        return "<Result valid=%r annotations=%d steps=%d>" % (
            self.valid, len(self.annotations), self.steps)


def matches_type(value, name):
    if name == "null":
        return value is None
    if name == "boolean":
        return isinstance(value, bool)
    if isinstance(value, bool):
        return False
    if name == "integer":
        return isinstance(value, int) or (isinstance(value, float) and value.is_integer())
    if name == "number":
        return isinstance(value, (int, float))
    if name == "string":
        return isinstance(value, str)
    if name == "array":
        return isinstance(value, (list, tuple))
    if name == "object":
        return isinstance(value, dict)
    return False


def json_equal(left, right):
    """Structural equality under the JSON data model."""
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    if isinstance(left, str) or isinstance(right, str):
        return isinstance(left, str) and isinstance(right, str) and left == right
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(
            json_equal(a, b) for a, b in zip(left, right))
    if isinstance(left, dict) and isinstance(right, dict):
        if len(left) != len(right):
            return False
        for key, value in left.items():
            if key not in right or not json_equal(value, right[key]):
                return False
        return True
    return False


class _Evaluation(object):
    """State of a single top-level evaluation call."""

    def __init__(self, compiler, report, max_steps):
        self.compiler = compiler
        self.registry = compiler.registry
        self.report = report
        self.max_steps = max_steps
        self.cache = EvaluationCache()
        self.active = set()
        self.steps = 0

    def evaluate(self, node, instance, path, scope, collect):
        key = (node.uid, path, scope, collect)
        cached = self.cache.lookup(key)
        if cached is not None:
            return cached
        if key in self.active:
            raise SchemaError("reference cycle at %s without consuming the instance" % node.location)
        self.steps += 1
        if self.steps > self.max_steps:
            raise EvaluationLimitExceeded("evaluation exceeded %d steps" % self.max_steps)
        self.active.add(key)
        try:
            outcome = self._run(node, instance, path, scope, collect)
        finally:
            self.active.discard(key)
        self.cache.store(key, outcome)
        return outcome

    def _run(self, node, instance, path, scope, collect):
        if node.boolean is not None:
            if node.boolean:
                return VALID
            return Collector(False).fail(path, node.location, "false", "false schema")
        if node.base not in scope:
            scope = scope + (node.base,)
        acc = Collector(collect or node.has_unevaluated)
        for keyword, payload in node.ops:
            handler = _HANDLERS[keyword]
            if not handler(self, node, payload, instance, path, scope, acc):
                return acc.fail(path, node.location + "/" + keyword, keyword,
                                "%s failed at %s" % (keyword, instance_pointer(path) or "/"))
        return acc.finish()

    def _apply(self, node, instance, path, scope, acc):
        """Evaluate an in-place subschema; merge its annotations on success."""
        outcome = self.evaluate(node, instance, path, scope, acc.track)
        if outcome.valid:
            acc.absorb(outcome)
        else:
            acc.cause = outcome.errors
        return outcome.valid

    def _child(self, node, instance, path, scope, acc):
        """Evaluate a subschema against a child location of the instance."""
        outcome = self.evaluate(node, instance, path, scope, self.report)
        if outcome.valid:
            acc.add_notes(outcome.notes)
        else:
            acc.cause = outcome.errors
        return outcome.valid

    def kw_ref(self, node, target, instance, path, scope, acc):
        return self._apply(target, instance, path, scope, acc)

    def kw_dynamic_ref(self, node, payload, instance, path, scope, acc):
        target, anchor = payload
        if anchor is not None:
            for uri in scope:
                found = self.registry.dynamic_anchor(uri, anchor)
                if found is not None:
                    target = self.compiler.node_at(found[0], found[1])
                    break
        return self._apply(target, instance, path, scope, acc)

    def kw_type(self, node, types, instance, path, scope, acc):
        return any(matches_type(instance, name) for name in types)

    def kw_const(self, node, value, instance, path, scope, acc):
        return json_equal(instance, value)

    def kw_enum(self, node, values, instance, path, scope, acc):
        return any(json_equal(instance, value) for value in values)

    def kw_required(self, node, names, instance, path, scope, acc):
        if not isinstance(instance, dict):
            return True
        return all(name in instance for name in names)

    def kw_properties(self, node, children, instance, path, scope, acc):
        if not isinstance(instance, dict):
            return True
        for name, child in children:
            if name in instance:
                if not self._child(child, instance[name], path + (name,), scope, acc):
                    return False
                acc.add_prop(name)
        return True

    def kw_pattern_properties(self, node, children, instance, path, scope, acc):
        if not isinstance(instance, dict):
            return True
        for key, value in instance.items():
            for regex, child in children:
                if regex.search(key):
                    if not self._child(child, value, path + (key,), scope, acc):
                        return False
                    acc.add_prop(key)
        return True

    def kw_additional_properties(self, node, payload, instance, path, scope, acc):
        if not isinstance(instance, dict):
            return True
        child, names, regexes = payload
        for key, value in instance.items():
            if key in names or any(regex.search(key) for regex in regexes):
                continue
            if not self._child(child, value, path + (key,), scope, acc):
                return False
            acc.add_prop(key)
        return True

    def kw_prefix_items(self, node, children, instance, path, scope, acc):
        if not isinstance(instance, (list, tuple)):
            return True
        for index, child in enumerate(children[:len(instance)]):
            if not self._child(child, instance[index], path + (index,), scope, acc):
                return False
        acc.add_items(range(min(len(children), len(instance))))
        return True

    def kw_items(self, node, payload, instance, path, scope, acc):
        if not isinstance(instance, (list, tuple)):
            return True
        child, start = payload
        for index in range(start, len(instance)):
            if not self._child(child, instance[index], path + (index,), scope, acc):
                return False
        acc.add_items(range(start, len(instance)))
        return True

    def kw_contains(self, node, payload, instance, path, scope, acc):
        if not isinstance(instance, (list, tuple)):
            return True
        child, low, high = payload
        matched = []
        notes = {}
        for index, item in enumerate(instance):
            outcome = self.evaluate(child, item, path + (index,), scope, self.report)
            if outcome.valid:
                matched.append(index)
                notes.update(outcome.notes)
        if len(matched) < low or (high is not None and len(matched) > high):
            return False
        acc.add_items(matched)
        acc.add_notes(notes)
        return True

    def kw_all_of(self, node, children, instance, path, scope, acc):
        for child in children:
            if not self._apply(child, instance, path, scope, acc):
                return False
        return True

    def kw_any_of(self, node, children, instance, path, scope, acc):
        matched = False
        for child in children:
            if self._apply(child, instance, path, scope, acc):
                matched = True
                if not acc.track:
                    break
        return matched

    def kw_one_of(self, node, children, instance, path, scope, acc):
        winner = None
        for child in children:
            outcome = self.evaluate(child, instance, path, scope, acc.track)
            if outcome.valid:
                if winner is not None:
                    return False
                winner = outcome
        if winner is None:
            return False
        acc.absorb(winner)
        return True

    def kw_not(self, node, child, instance, path, scope, acc):
        return not self.evaluate(child, instance, path, scope, False).valid

    def kw_if(self, node, payload, instance, path, scope, acc):
        condition, then, otherwise = payload
        outcome = self.evaluate(condition, instance, path, scope, acc.track)
        if outcome.valid:
            acc.absorb(outcome)
            branch = then
        else:
            branch = otherwise
        if branch is None:
            return True
        return self._apply(branch, instance, path, scope, acc)

    def kw_unevaluated_properties(self, node, child, instance, path, scope, acc):
        if not isinstance(instance, dict):
            return True
        for key, value in instance.items():
            if key in acc.props:
                continue
            if not self._child(child, value, path + (key,), scope, acc):
                return False
            acc.add_prop(key)
        return True

    def kw_unevaluated_items(self, node, child, instance, path, scope, acc):
        if not isinstance(instance, (list, tuple)):
            return True
        for index in range(len(instance)):
            if index in acc.items:
                continue
            if not self._child(child, instance[index], path + (index,), scope, acc):
                return False
            acc.add_items((index,))
        return True

    def kw_annotation(self, node, payload, instance, path, scope, acc):
        keyword, value = payload
        acc.note(path, keyword, node.location, value)
        return True


_HANDLERS = {
    "$ref": _Evaluation.kw_ref,
    "$dynamicRef": _Evaluation.kw_dynamic_ref,
    "type": _Evaluation.kw_type,
    "const": _Evaluation.kw_const,
    "enum": _Evaluation.kw_enum,
    "required": _Evaluation.kw_required,
    "properties": _Evaluation.kw_properties,
    "patternProperties": _Evaluation.kw_pattern_properties,
    "additionalProperties": _Evaluation.kw_additional_properties,
    "prefixItems": _Evaluation.kw_prefix_items,
    "items": _Evaluation.kw_items,
    "contains": _Evaluation.kw_contains,
    "allOf": _Evaluation.kw_all_of,
    "anyOf": _Evaluation.kw_any_of,
    "oneOf": _Evaluation.kw_one_of,
    "not": _Evaluation.kw_not,
    "if": _Evaluation.kw_if,
    "unevaluatedProperties": _Evaluation.kw_unevaluated_properties,
    "unevaluatedItems": _Evaluation.kw_unevaluated_items,
    "annotation": _Evaluation.kw_annotation,
}


class Validator(object):
    """Validates JSON instances against one root schema.

    A validator can be reused for any number of calls; every call is
    independent of earlier calls.
    """

    def __init__(self, schema, registry=None, max_steps=DEFAULT_MAX_STEPS):
        self.registry = registry.copy() if registry is not None else Registry()
        has_id = isinstance(schema, dict) and isinstance(schema.get("$id"), str)
        uri = self.registry.add(schema, None if has_id else DEFAULT_ROOT_URI)
        self.schema = schema
        self.max_steps = max_steps
        self._compiler = Compiler(self.registry, self.registry.document(uri))
        self._root = self._compiler.node_at(self._compiler.root_document, ())

    def _evaluate(self, instance, report):
        run = _Evaluation(self._compiler, report, self.max_steps)
        outcome = run.evaluate(self._root, instance, (), (), report)
        return outcome, run.steps

    def is_valid(self, instance):
        return self._evaluate(instance, False)[0].valid

    def evaluate(self, instance):
        outcome, steps = self._evaluate(instance, True)
        annotations = []
        if outcome.valid:
            for (path, keyword, location), value in outcome.notes.items():
                annotations.append(Annotation(instance_pointer(path), keyword, location, value))
            annotations.sort(key=lambda a: (a.instance_location, a.keyword, a.schema_location))
        return Result(outcome.valid, annotations, list(outcome.errors), steps)

    def validate(self, instance):
        outcome = self._evaluate(instance, False)[0]
        if not outcome.valid:
            raise ValidationError(outcome.errors)
