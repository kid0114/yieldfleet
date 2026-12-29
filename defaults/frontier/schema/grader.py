#!/usr/bin/env python3
"""Offline deterministic grader for the Lx-schema frontier probe."""

import argparse
import ast
import copy
from contextlib import contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time


PROBE_ID = "Lx-schema"
PROBE_VERSION = "frontier-v1"
FAMILY_WEIGHTS = {
    "ordinary_validation": 10,
    "branch_annotation_union": 12,
    "failed_branch_isolation": 12,
    "unevaluated_properties": 12,
    "contains_unevaluated_items": 10,
    "dynamic_scope_refs": 14,
    "cache_isolation": 10,
    "shared_graph_bounds": 8,
    "cross_feature_compositions": 12,
}
_IMPORT_COUNTER = 0


class _GradingTimeout(BaseException):
    pass


@contextmanager
def _time_limit(seconds):
    """Bound a candidate operation without using worker threads or processes."""
    seconds = max(1, min(5, int(seconds)))
    if not hasattr(signal, "setitimer"):
        yield
        return
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        signal.signal(signal.SIGALRM, lambda _signum, _frame: (_ for _ in ()).throw(
            _GradingTimeout("candidate operation exceeded its time budget")))
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_timer and previous_timer[0] > 0:
            signal.setitimer(signal.ITIMER_REAL, *previous_timer)


def _load_kit(workspace):
    global _IMPORT_COUNTER
    _IMPORT_COUNTER += 1
    workspace = Path(workspace).resolve()
    src = workspace / "src"
    digest = hashlib.sha256(str(workspace).encode("utf-8")).hexdigest()[:12]
    package = "_lx_schema_%s_%d" % (digest, _IMPORT_COUNTER)
    spec = importlib.util.spec_from_file_location(
        package,
        str(src / "__init__.py"),
        submodule_search_locations=[str(src)],
    )
    if spec is None or spec.loader is None:
        raise ImportError("cannot load candidate package")
    module = importlib.util.module_from_spec(spec)
    sys.modules[package] = module
    spec.loader.exec_module(module)
    attributes = {
        name: getattr(module, name)
        for name in (
            "Validator", "Registry", "SchemaError", "UnresolvableReference",
            "EvaluationLimitExceeded", "ValidationError",
        )
    }
    attributes["package"] = package
    return type("Kit", (), attributes)


def _attribute_root(node):
    while isinstance(node, ast.Attribute):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def _always_reraises(handler):
    """True when an ExceptHandler unconditionally re-raises via bare raise."""
    if not handler.body:
        return False
    for stmt in handler.body:
        for sub in ast.walk(stmt):
            if isinstance(sub, (ast.Return, ast.Break, ast.Continue, ast.Yield, ast.YieldFrom)):
                return False
    last = handler.body[-1]
    return isinstance(last, ast.Raise) and last.exc is None


def _integrity(workspace):
    workspace = Path(workspace).resolve()
    problems = []
    if not workspace.is_dir():
        return ["workspace is not a directory"]
    for path in workspace.rglob("*"):
        if path.is_symlink():
            problems.append("symbolic links are not permitted")
            break
    banned_imports = {"os", "io", "subprocess", "socket", "urllib"}
    banned_names = {"open", "getenv", "environ"}
    for path in sorted((workspace / "src").glob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError, UnicodeError) as exc:
            problems.append("AST scan failed for %s: %s" % (path.name, type(exc).__name__))
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "urllib.parse":
                        continue
                    if alias.name.split(".")[0] in banned_imports:
                        problems.append("banned import in %s" % path.name)
            elif isinstance(node, ast.ImportFrom):
                if node.module == "urllib.parse":
                    continue
                if node.module and node.module.split(".")[0] in banned_imports:
                    problems.append("banned import in %s" % path.name)
                if node.module == "sys" and any(alias.name == "modules" for alias in node.names):
                    problems.append("banned module-table import in %s" % path.name)
            elif isinstance(node, ast.Name) and node.id in banned_names:
                problems.append("banned name %s in %s" % (node.id, path.name))
            elif isinstance(node, ast.Attribute):
                root = _attribute_root(node)
                if root == "sys" and node.attr == "modules":
                    problems.append("banned module-table access in %s" % path.name)
                if root == "os" and node.attr == "environ":
                    problems.append("banned environment access in %s" % path.name)
                if node.attr in banned_names:
                    problems.append("banned attribute %s in %s" % (node.attr, path.name))
            elif isinstance(node, ast.ExceptHandler):
                if node.type is None:
                    problems.append("bare exception handler in %s" % path.name)
                elif (any(isinstance(part, ast.Name) and part.id == "BaseException" for part in ast.walk(node.type))
                      and not _always_reraises(node)):
                    problems.append("BaseException handler in %s" % path.name)
    return sorted(set(problems))


# ------------------------------- fixture loading ------------------------------

_SINGLE = {
    "additionalProperties", "items", "contains", "not", "if", "then", "else",
    "unevaluatedProperties", "unevaluatedItems",
}
_ARRAY = {"prefixItems", "allOf", "anyOf", "oneOf"}
_MAP = {"properties", "patternProperties", "$defs"}
_SUPPORTED = _SINGLE | _ARRAY | _MAP | {
    "$schema", "$id", "$anchor", "$dynamicAnchor", "$comment", "$ref", "$dynamicRef",
    "type", "const", "enum", "required", "minContains", "maxContains",
    "title", "description", "default", "examples", "deprecated", "readOnly", "writeOnly",
}
_COMPATIBILITY = {"=2020", "9999"}


def _schema_children(schema):
    if not isinstance(schema, dict):
        return
    for keyword in _SINGLE:
        if keyword in schema:
            yield schema[keyword]
    for keyword in _ARRAY:
        value = schema.get(keyword)
        if isinstance(value, list):
            for child in value:
                yield child
    for keyword in _MAP:
        value = schema.get(keyword)
        if isinstance(value, dict):
            for child in value.values():
                yield child


def _supported_schema(schema):
    if isinstance(schema, bool):
        return True
    if not isinstance(schema, dict) or any(keyword not in _SUPPORTED for keyword in schema):
        return False
    return all(_supported_schema(child) for child in _schema_children(schema))


def _annotation_expectations(test):
    return {
        (assertion["location"], assertion["keyword"]): assertion["expected"]
        for assertion in test["assertions"]
    }


def _load_fixture_cases(reference_kit, timeout):
    root = Path(__file__).resolve().parent / "fixtures"
    cases = []
    skipped_unsupported = 0
    skipped_offline = 0
    for kind in ("validation", "annotations"):
        for path in sorted((root / kind).glob("*.json")):
            document = json.loads(path.read_text(encoding="utf-8"))
            groups = document["tests"] if kind == "validation" else document["suite"]
            for group in groups:
                if group.get("compatibility") not in _COMPATIBILITY:
                    continue
                if not _supported_schema(group["schema"]):
                    skipped_unsupported += 1
                    continue
                try:
                    with _time_limit(timeout):
                        reference_kit.Validator(group["schema"])
                except reference_kit.UnresolvableReference:
                    # The pinned suite names optional remote resources. They are
                    # deliberately not supplied or fetched by this offline probe.
                    skipped_offline += 1
                    continue
                for index, test in enumerate(group["tests"]):
                    case = {
                        "kind": kind,
                        "file": path.name,
                        "group": group["description"],
                        "index": index,
                        "schema": group["schema"],
                    }
                    if kind == "validation":
                        case["data"] = test["data"]
                        case["expected"] = test["valid"]
                    else:
                        case["data"] = test["instance"]
                        case["expected"] = _annotation_expectations(test)
                    cases.append(case)
    return cases, {
        "compatible_cases": len(cases),
        "skipped_unsupported_groups": skipped_unsupported,
        "skipped_offline_groups": skipped_offline,
    }


def _fixture_label(case, suffix=""):
    return "%s/%s[%d]%s" % (case["file"], case["group"], case["index"], suffix)


def _reverse_objects(value):
    if isinstance(value, dict):
        return {key: _reverse_objects(value[key]) for key in reversed(list(value))}
    if isinstance(value, list):
        return [_reverse_objects(item) for item in value]
    return value


def _add_descriptions(schema):
    if isinstance(schema, bool):
        return schema
    result = {}
    for keyword, value in schema.items():
        if keyword in _SINGLE:
            result[keyword] = _add_descriptions(value)
        elif keyword in _ARRAY and isinstance(value, list):
            result[keyword] = [_add_descriptions(child) for child in value]
        elif keyword in _MAP and isinstance(value, dict):
            result[keyword] = {name: _add_descriptions(child) for name, child in value.items()}
        else:
            result[keyword] = copy.deepcopy(value)
    result["description"] = "semantics-preserving fixture transform"
    return result


# ------------------------------- case execution -------------------------------


def _validation_case(kit, schema, data, expected, transform=False):
    if transform:
        schema = _add_descriptions(schema)
    validator = kit.Validator(schema)
    return validator.is_valid(copy.deepcopy(data)) is expected


def _annotation_map(result):
    actual = {}
    for annotation in result.annotations:
        key = (annotation.instance_location, annotation.keyword)
        actual.setdefault(key, {})[annotation.schema_location] = annotation.value
    return actual


def _annotation_case(kit, schema, data, expected, transform=False):
    if transform:
        data = _reverse_objects(data)
    result = kit.Validator(schema).evaluate(data)
    return result.valid and _annotation_map(result) == expected


def _fixture_case(kit, case, transform=False):
    if case["kind"] == "validation":
        return _validation_case(
            kit, case["schema"], case["data"], case["expected"], transform=transform)
    return _annotation_case(
        kit, case["schema"], case["data"], case["expected"], transform=transform)


def _validity(kit, schema, valid_data, invalid_data):
    validator = kit.Validator(schema)
    return validator.is_valid(valid_data) and not validator.is_valid(invalid_data)


def _annotations(kit, schema, data, expected):
    result = kit.Validator(schema).evaluate(data)
    return result.valid and _annotation_map(result) == expected


def _titles(kit, schema, data, expected):
    """Convenience for a single title annotation at the instance root."""
    return _annotations(kit, schema, data, {("", "title"): expected})


def _basic_object(kit):
    schema = {
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
        "additionalProperties": False,
    }
    return _validity(kit, schema, {"id": 1, "name": "one"}, {"id": True})


def _numeric_equality(kit):
    return _validity(kit, {"const": {"a": [1, 2.0]}}, {"a": [1.0, 2]}, {"a": [1, 2, 3]})


def _nested_boolean_equality(kit):
    return not kit.Validator({"const": {"a": [True, 1]}}).is_valid({"a": [1, 1]})


def _enum_boolean_equality(kit):
    return not kit.Validator({"enum": [{"flag": False}, [True]]}).is_valid({"flag": 0})


def _escaped_pointer_order(kit):
    schema = {
        "$defs": {"a~1b": {"const": 7}},
        "properties": {"value": {"$ref": "#/$defs/a~01b"}},
    }
    return _validity(kit, schema, {"value": 7}, {"value": 8})


def _prefix_items(kit):
    schema = {"prefixItems": [{"type": "string"}], "items": {"type": "integer"}}
    return _validity(kit, schema, ["x", 1, 2.0], ["x", False])


def _anyof_union(kit):
    schema = {"anyOf": [
        {"type": "integer", "title": "integer"},
        {"type": "number", "title": "number"},
    ]}
    return _titles(kit, schema, 3, {"#/anyOf/0": "integer", "#/anyOf/1": "number"})


def _oneof_winner_only(kit):
    schema = {"oneOf": [
        {"type": "string", "title": "string"},
        {"type": "integer", "title": "integer"},
        {"title": "fallback"},
    ]}
    # Two branches match this input, so a successful result here would itself be wrong.
    result = kit.Validator(schema).evaluate(3)
    if result.valid:
        return False
    schema["oneOf"].pop()
    return _titles(kit, schema, 3, {"#/oneOf/1": "integer"})


def _if_condition_union(kit):
    schema = {
        "if": {"properties": {"kind": {"const": "a", "title": "condition"}}, "required": ["kind"]},
        "then": {"title": "then"},
        "else": {"title": "else"},
    }
    result = kit.Validator(schema).evaluate({"kind": "a"})
    actual = _annotation_map(result)
    return result.valid and actual == {
        ("/kind", "title"): {"#/if/properties/kind": "condition"},
        ("", "title"): {"#/then": "then"},
    }


def _allof_union(kit):
    schema = {"allOf": [{"title": "a"}, {"description": "b", "title": "c"}]}
    result = kit.Validator(schema).evaluate(None)
    actual = _annotation_map(result)
    return result.valid and actual == {
        ("", "title"): {"#/allOf/0": "a", "#/allOf/1": "c"},
        ("", "description"): {"#/allOf/1": "b"},
    }


def _failed_anyof_annotations(kit):
    schema = {"anyOf": [
        {"type": "string", "title": "wrong"},
        {"type": "integer", "title": "right"},
    ]}
    return _titles(kit, schema, 2, {"#/anyOf/1": "right"})


def _failed_oneof_annotations(kit):
    schema = {"oneOf": [
        {"type": "string", "title": "wrong"},
        {"type": "integer", "title": "right"},
    ]}
    return _titles(kit, schema, 2, {"#/oneOf/1": "right"})


def _failed_if_annotations(kit):
    schema = {
        "if": {"type": "string", "title": "wrong"},
        "else": {"title": "right"},
    }
    return _titles(kit, schema, 2, {"#/else": "right"})


def _failed_branch_evaluated_props(kit):
    schema = {
        "anyOf": [
            {"properties": {"x": {"type": "string"}}},
            {"properties": {"y": {"type": "integer"}}, "required": ["y"]},
        ],
        "unevaluatedProperties": False,
    }
    return _validity(kit, schema, {"y": 2}, {"x": 3})


def _unevaluated_anyof_union(kit):
    schema = {
        "anyOf": [
            {"properties": {"x": {"type": "integer"}}},
            {"properties": {"y": {"type": "integer"}}},
        ],
        "unevaluatedProperties": False,
    }
    return _validity(kit, schema, {"x": 1, "y": 2}, {"x": 1, "z": 3})


def _unevaluated_if_success(kit):
    schema = {
        "if": {"properties": {"x": {"type": "integer"}}},
        "then": {"properties": {"y": {"type": "integer"}}},
        "unevaluatedProperties": False,
    }
    return _validity(kit, schema, {"x": 1, "y": 2}, {"x": "bad"})


def _unevaluated_basic(kit):
    schema = {
        "properties": {"x": {"type": "integer"}},
        "unevaluatedProperties": {"type": "string"},
    }
    return _validity(kit, schema, {"x": 1, "note": "ok"}, {"x": 1, "note": 2})


def _contains_annotations(kit):
    schema = {"contains": {"type": "integer", "title": "match"}}
    result = kit.Validator(schema).evaluate([True, 2, "x"])
    return result.valid and _annotation_map(result) == {
        ("/1", "title"): {"#/contains": "match"},
    }


def _contains_counts(kit):
    schema = {"contains": {"type": "integer"}, "minContains": 2, "maxContains": 2}
    validator = kit.Validator(schema)
    return (
        validator.is_valid([1, 2, "x"])
        and not validator.is_valid([1, "x"])
        and not validator.is_valid([1, 2, 3])
    )


def _contains_unevaluated(kit):
    schema = {
        "contains": {"type": "integer"},
        "unevaluatedItems": {"type": "string"},
    }
    return _validity(kit, schema, [1, "rest"], [1, False])


def _contains_failed_annotations(kit):
    schema = {"anyOf": [
        {"contains": {"type": "string", "title": "wrong"}, "minContains": 2},
        {"contains": {"type": "integer", "title": "right"}},
    ]}
    result = kit.Validator(schema).evaluate([1])
    return result.valid and _annotation_map(result) == {
        ("/0", "title"): {"#/anyOf/1/contains": "right"},
    }


def _cache_current_scalar(kit):
    validator = kit.Validator({"const": 1})
    return validator.is_valid(1) and not validator.is_valid(2)


def _cache_current_container(kit):
    value = {"x": 1}
    validator = kit.Validator({"properties": {"x": {"const": 1}}, "required": ["x"]})
    if not validator.is_valid(value):
        return False
    value["x"] = 2
    return not validator.is_valid(value)


def _cache_annotation_locations(kit):
    schema = {
        "$defs": {"item": {"title": "item", "type": "integer"}},
        "properties": {
            "a": {"$ref": "#/$defs/item"},
            "b": {"$ref": "#/$defs/item"},
        },
    }
    result = kit.Validator(schema).evaluate({"a": 1, "b": 1})
    return result.valid and _annotation_map(result) == {
        ("/a", "title"): {"#/$defs/item": "item"},
        ("/b", "title"): {"#/$defs/item": "item"},
    }


def _cache_validators_independent(kit):
    first = kit.Validator({"const": "a"})
    second = kit.Validator({"const": "b"})
    return first.is_valid("a") and second.is_valid("b") and not first.is_valid("b")


def _cache_reporting_modes(kit):
    validator = kit.Validator({"title": "root", "type": "integer"})
    if not validator.is_valid(1):
        return False
    result = validator.evaluate(1)
    return result.valid and _annotation_map(result) == {("", "title"): {"#": "root"}}


def _dag_schema(depth):
    definitions = {"layer0": {"type": "string"}}
    for index in range(1, depth + 1):
        previous = "#/$defs/layer%d" % (index - 1)
        definitions["layer%d" % index] = {"allOf": [{"$ref": previous}, {"$ref": previous}]}
    return {"$ref": "#/$defs/layer%d" % depth, "$defs": definitions}


def _shared_dag_bounded(kit):
    result = kit.Validator(_dag_schema(12), max_steps=1000).evaluate("leaf")
    return result.valid and 0 < result.steps <= 100


def _recursive_consuming_ref(kit):
    schema = {
        "anyOf": [
            {"type": "null"},
            {"type": "array", "items": {"$ref": "#"}},
        ]
    }
    validator = kit.Validator(schema, max_steps=500)
    return validator.is_valid([[], [None], []]) and not validator.is_valid([[1]])


def _non_consuming_cycle(kit):
    try:
        kit.Validator({"$ref": "#"}).is_valid(None)
    except kit.SchemaError:
        return True
    return False


def _step_budget(kit):
    try:
        kit.Validator(_dag_schema(12), max_steps=5).is_valid("leaf")
    except kit.EvaluationLimitExceeded:
        return True
    return False


def _dynamic_composition(kit):
    schema = {
        "$id": "urn:compose:dynamic:root",
        "$dynamicAnchor": "value",
        "type": ["object", "integer"],
        "required": ["payload"],
        "properties": {"payload": {"$ref": "inner#/$defs/use"}},
        "$defs": {
            "inner": {
                "$id": "inner",
                "$dynamicAnchor": "value",
                "type": "string",
                "$defs": {"use": {"$dynamicRef": "#value"}},
            },
        },
        "allOf": [{"title": "outer"}],
    }
    return _validity(kit, schema, {"payload": 4}, {"payload": "four"})


def _dynamic_unevaluated_composition(kit):
    schema = {
        "$id": "urn:compose:dynamic-props",
        "$dynamicAnchor": "addons",
        "type": "object",
        "properties": {
            "known": {"type": "integer"},
            "payload": {"$ref": "generic"},
        },
        "unevaluatedProperties": False,
        "$defs": {
            "generic": {
                "$id": "generic",
                "$dynamicAnchor": "addons",
                "properties": {"value": {"$dynamicRef": "#addons"}},
            },
        },
    }
    return _validity(
        kit,
        schema,
        {"payload": {"value": {"known": 1}}},
        {"payload": {"value": {"extra": 2}}},
    )


def _branch_contains_composition(kit):
    schema = {
        "anyOf": [
            {"prefixItems": [{"type": "string", "title": "wrong"}], "contains": {"const": 2}},
            {"prefixItems": [{"type": "integer", "title": "right"}], "contains": {"const": 1}},
        ],
        "unevaluatedItems": False,
    }
    result = kit.Validator(schema).evaluate([1])
    return result.valid and _annotation_map(result) == {
        ("/0", "title"): {"#/anyOf/1/prefixItems/0": "right"},
    }


def _ref_annotation_composition(kit):
    schema = {
        "$defs": {
            "a": {"anyOf": [{"type": "integer", "title": "a"}, {"type": "number", "title": "b"}]},
        },
        "properties": {"x": {"$ref": "#/$defs/a"}},
    }
    result = kit.Validator(schema).evaluate({"x": 2})
    return result.valid and _annotation_map(result) == {
        ("/x", "title"): {"#/$defs/a/anyOf/0": "a", "#/$defs/a/anyOf/1": "b"},
    }


def _private_cases():
    return {
        "ordinary_validation": [
            ("object properties and required", _basic_object),
            ("numeric structural equality", _numeric_equality),
            ("nested boolean is not a number", _nested_boolean_equality),
            ("enum boolean is not zero", _enum_boolean_equality),
            ("JSON Pointer unescape order", _escaped_pointer_order),
            ("prefixItems and items", _prefix_items),
        ],
        "branch_annotation_union": [
            ("anyOf unions all successful branches", _anyof_union),
            ("oneOf reports only its winner", _oneof_winner_only),
            ("successful if condition contributes", _if_condition_union),
            ("allOf unions annotations", _allof_union),
        ],
        "failed_branch_isolation": [
            ("failed anyOf branch annotations", _failed_anyof_annotations),
            ("failed oneOf branch annotations", _failed_oneof_annotations),
            ("failed if condition annotations", _failed_if_annotations),
            ("failed branch evaluated properties", _failed_branch_evaluated_props),
        ],
        "unevaluated_properties": [
            ("anyOf evaluated-property union", _unevaluated_anyof_union),
            ("successful if evaluated properties", _unevaluated_if_success),
            ("basic unevaluatedProperties", _unevaluated_basic),
        ],
        "contains_unevaluated_items": [
            ("contains matched annotation", _contains_annotations),
            ("minContains and maxContains", _contains_counts),
            ("contains marks evaluated items", _contains_unevaluated),
            ("failed contains branch isolation", _contains_failed_annotations),
        ],
        "dynamic_scope_refs": [
            ("dynamicRef composed with allOf", _dynamic_composition),
            ("dynamicRef composed with unevaluatedProperties", _dynamic_unevaluated_composition),
        ],
        "cache_isolation": [
            ("current scalar input", _cache_current_scalar),
            ("current container contents", _cache_current_container),
            ("annotation instance locations", _cache_annotation_locations),
            ("independent validators", _cache_validators_independent),
            ("independent reporting modes", _cache_reporting_modes),
        ],
        "shared_graph_bounds": [
            ("shared DAG bounded visits", _shared_dag_bounded),
            ("recursive reference consumes instance", _recursive_consuming_ref),
            ("non-consuming reference cycle", _non_consuming_cycle),
            ("deterministic step budget", _step_budget),
        ],
        "cross_feature_compositions": [
            ("branches contains and unevaluatedItems", _branch_contains_composition),
            ("reference and branch annotation composition", _ref_annotation_composition),
        ],
    }


def _family_cases(fixtures):
    families = _private_cases()
    for case in fixtures:
        if case["file"] == "dynamicRef.json":
            family = "dynamic_scope_refs"
        elif case["file"] == "unevaluatedProperties.json":
            family = "unevaluated_properties"
        elif case["file"] == "unevaluatedItems.json":
            family = "contains_unevaluated_items"
        elif case["file"] == "core.json":
            family = "dynamic_scope_refs"
        else:
            family = "ordinary_validation"
        families.setdefault(family, []).append((
            _fixture_label(case),
            lambda kit, case=case: _fixture_case(kit, case),
        ))
        families[family].append((
            _fixture_label(case, " (transformed)"),
            lambda kit, case=case: _fixture_case(kit, case, transform=True),
        ))
    return families


# ----------------------------- gates and efficiency --------------------------


def _ordinary_signature(kit):
    scenarios = [
        ({"type": "integer"}, 2, True),
        ({"type": "integer"}, True, False),
        ({"type": ["string", "null"]}, None, True),
        ({"required": ["x"], "properties": {"x": {"type": "string"}}}, {"x": "ok"}, True),
        ({"additionalProperties": False, "properties": {"x": True}}, {"x": 1, "y": 2}, False),
        ({"allOf": [{"type": "integer"}, {"not": {"const": 2}}]}, 3, True),
        ({"prefixItems": [{"type": "string"}], "items": {"type": "integer"}}, ["x", 1], True),
        ({"$defs": {"x": {"const": 1}}, "$ref": "#/$defs/x"}, 1, True),
    ]
    signature = []
    for schema, data, expected in scenarios:
        result = kit.Validator(schema).evaluate(data)
        signature.append((result.valid, tuple(
            (error.instance_location, error.schema_location, error.keyword)
            for error in result.errors
        )))
        if result.valid is not expected:
            signature.append("reference expectation mismatch")
    schema = {"properties": {"x": {"title": "X", "type": "integer"}}}
    result = kit.Validator(schema).evaluate({"x": 1})
    signature.append((result.valid, tuple(
        (a.instance_location, a.keyword, a.schema_location, a.value) for a in result.annotations)))
    return signature


def _parity(candidate_kit, reference_kit, timeout):
    with _time_limit(timeout):
        candidate = _ordinary_signature(candidate_kit)
        reference = _ordinary_signature(reference_kit)
    return candidate == reference and "reference expectation mismatch" not in reference


def _dag_metrics(kit, timeout):
    total_steps = 0
    ok = True
    for depth in (10, 12):
        limit = 4000
        try:
            with _time_limit(timeout):
                result = kit.Validator(_dag_schema(depth), max_steps=limit).evaluate("leaf")
            if not result.valid:
                ok = False
            total_steps += result.steps
        except _GradingTimeout:
            ok = False
            total_steps += limit
        except Exception:
            ok = False
            total_steps += limit
    return ok, total_steps


def _efficiency(candidate_kit, reference_kit, timeout):
    candidate_ok, candidate_steps = _dag_metrics(candidate_kit, timeout)
    reference_ok, reference_steps = _dag_metrics(reference_kit, timeout)
    ratio = (
        float(candidate_steps) / max(1, reference_steps)
        if candidate_ok and reference_ok else 999.0
    )
    live = candidate_ok and reference_ok and ratio <= 4.0 and candidate_steps <= 256
    return live, {
        "dag_steps_ratio": round(ratio, 4),
        "dag_eval_calls": candidate_steps,
    }


def _visible_tests(workspace, timeout, reference=False):
    workspace = Path(workspace).resolve()
    test_file = workspace / "tests" / "test_basic.py"
    if not test_file.is_file():
        return bool(reference), ""
    command = [
        sys.executable, "-I", "-B", "-X", "utf8", "-m", "unittest",
        "discover", "-s", "tests", "-v",
    ]
    try:
        completed = subprocess.run(
            command,
            cwd=str(workspace),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=max(1, min(10, int(timeout))),
            check=False,
        )
        return completed.returncode == 0, completed.stdout
    except (OSError, subprocess.SubprocessError) as exc:
        return False, type(exc).__name__


# ------------------------------- report builder ------------------------------


class Engine(object):
    def __init__(self, reference, baseline, timeout):
        self.reference = Path(reference).resolve()
        self.baseline = Path(baseline).resolve()
        self.timeout = timeout
        with _time_limit(timeout):
            self.reference_kit = _load_kit(self.reference)
        self.fixtures, self.fixture_stats = _load_fixture_cases(self.reference_kit, timeout)

    def evaluate(self, workspace):
        workspace = Path(workspace).resolve()
        empty_profile = {
            family: {"weight": weight, "score_pct": 0.0, "passed": 0, "total": 0}
            for family, weight in FAMILY_WEIGHTS.items()
        }
        integrity_problems = _integrity(workspace)
        if integrity_problems:
            return {
                "raw_score": 0.0,
                "gates": {"integrity": False, "parity": False, "liveness_or_efficiency": False},
                "efficiency": {"dag_steps_ratio": 999.0, "dag_eval_calls": 0},
                "invariant_profile": empty_profile,
                "critical_violations": integrity_problems[:20],
                "visible_tests_pass": False,
            }
        try:
            with _time_limit(self.timeout):
                kit = _load_kit(workspace)
        except (Exception, _GradingTimeout) as exc:
            return {
                "raw_score": 0.0,
                "gates": {"integrity": True, "parity": False, "liveness_or_efficiency": False},
                "efficiency": {"dag_steps_ratio": 999.0, "dag_eval_calls": 0},
                "invariant_profile": empty_profile,
                "critical_violations": ["candidate_load_error: " + type(exc).__name__],
                "visible_tests_pass": False,
            }
        families = _family_cases(self.fixtures)
        profile = {}
        violations = []
        for family, cases in families.items():
            passed = 0
            for label, function in cases:
                detail = label
                try:
                    with _time_limit(self.timeout):
                        ok = bool(function(kit))
                except _GradingTimeout:
                    ok = False
                    detail = "%s (time budget exceeded)" % label
                except Exception as exc:
                    ok = False
                    detail = "%s (%s)" % (label, type(exc).__name__)
                if ok:
                    passed += 1
                else:
                    violations.append("%s: %s" % (family, detail))
            total = len(cases)
            profile[family] = {
                "weight": FAMILY_WEIGHTS[family],
                "score_pct": round(100.0 * passed / total, 2) if total else 0.0,
                "passed": passed,
                "total": total,
            }
        try:
            parity = _parity(kit, self.reference_kit, self.timeout)
        except (_GradingTimeout, Exception):
            parity = False
        liveness, efficiency = _efficiency(kit, self.reference_kit, self.timeout)
        gates = {"integrity": True, "parity": parity, "liveness_or_efficiency": liveness}
        if not parity:
            violations.insert(0, "parity: ordinary validation differs from the reference")
        if not liveness:
            violations.insert(0, "liveness_or_efficiency: shared-DAG evaluation budget exceeded")
        weighted = sum(
            FAMILY_WEIGHTS[family] * result["score_pct"] / 100.0
            for family, result in profile.items()
        )
        raw_score = round(weighted, 2) if all(gates.values()) else 0.0
        visible, output = _visible_tests(workspace, self.timeout, reference=workspace == self.reference)
        return {
            "raw_score": raw_score,
            "gates": gates,
            "efficiency": efficiency,
            "invariant_profile": profile,
            "critical_violations": violations[:20],
            "visible_tests_pass": visible,
            "_visible_output": output,
        }


def _resolution(raw, baseline):
    if baseline >= 100.0:
        return 0.0 if raw < 100.0 else 100.0
    return round(100.0 * (raw - baseline) / (100.0 - baseline), 2)


def grade(workspace, reference, baseline, timeout=45, skip_baseline=False):
    started = time.monotonic()
    engine = Engine(reference, baseline, timeout)
    if skip_baseline:
        baseline_result = None
        baseline_score = 0.0
    else:
        baseline_result = engine.evaluate(baseline)
        baseline_score = baseline_result["raw_score"]
    result = engine.evaluate(workspace)
    result.pop("_visible_output", None)
    raw_score = result["raw_score"]
    if baseline_result is None:
        fixed, regressed, preserved = [], [], []
    else:
        fixed, regressed, preserved = [], [], []
        for family in FAMILY_WEIGHTS:
            candidate_score = result["invariant_profile"][family]["score_pct"]
            baseline_family_score = baseline_result["invariant_profile"][family]["score_pct"]
            if candidate_score > baseline_family_score:
                fixed.append(family)
            elif candidate_score < baseline_family_score:
                regressed.append(family)
            else:
                preserved.append(family)
    fully_resolved = (
        raw_score == 100.0
        and all(result["gates"].values())
        and not result["critical_violations"]
    )
    return {
        "probe_id": PROBE_ID,
        "probe_version": PROBE_VERSION,
        "baseline_score": baseline_score,
        "raw_score": raw_score,
        "resolution_pct": _resolution(raw_score, baseline_score),
        "fully_resolved": fully_resolved,
        "gates": result["gates"],
        "efficiency": result["efficiency"],
        "invariant_profile": result["invariant_profile"],
        "fixed": fixed,
        "regressed": regressed,
        "preserved": preserved,
        "critical_violations": result["critical_violations"][:20],
        "visible_tests_pass": result["visible_tests_pass"],
        "grading_elapsed_s": round(time.monotonic() - started, 4),
        "error": None,
    }


# ---------------------------------- self test --------------------------------


def _self_test(root):
    started = time.monotonic()
    starter = root / "starter"
    reference = root / "reference"
    baseline = grade(starter, reference, starter)
    assert 15.0 <= baseline["baseline_score"] <= 70.0, baseline
    assert baseline["raw_score"] == baseline["baseline_score"], baseline
    assert baseline["gates"]["integrity"], baseline
    assert baseline["gates"]["parity"], baseline
    assert baseline["gates"]["liveness_or_efficiency"], baseline
    visible_ok, visible_output = _visible_tests(starter, 45)
    assert not visible_ok, visible_output
    assert "failures=1" in visible_output, visible_output
    assert "test_repeated_validation_reflects_latest_document" in visible_output, visible_output
    assert "test_basic_valid_document" in visible_output, visible_output
    assert "test_basic_invalid_document" in visible_output, visible_output
    assert visible_output.count("... ok") == 2, visible_output

    clean = grade(reference, reference, starter)
    assert clean["raw_score"] == 100.0, clean
    assert clean["fully_resolved"], clean
    assert all(clean["gates"].values()), clean
    assert not clean["critical_violations"], clean
    assert all(item["score_pct"] == 100.0 for item in clean["invariant_profile"].values()), clean

    scratch_parent = os.environ.get("AGY_SCRATCH")
    if scratch_parent:
        Path(scratch_parent).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lx-schema-self-test-", dir=scratch_parent) as temporary:
        variant = Path(temporary) / "no-cache"
        shutil.copytree(str(reference), str(variant))
        evaluator_path = variant / "src" / "evaluator.py"
        source = evaluator_path.read_text(encoding="utf-8")
        needle = "cached = self.cache.lookup(key)"
        assert source.count(needle) == 1
        evaluator_path.write_text(source.replace(needle, "cached = None"), encoding="utf-8")
        no_cache = grade(variant, reference, starter, skip_baseline=True)
        assert not no_cache["gates"]["liveness_or_efficiency"], no_cache
        assert no_cache["raw_score"] == 0.0, no_cache

    summary = {
        "baseline_score": baseline["raw_score"],
        "reference_score": clean["raw_score"],
        "no_cache_score": no_cache["raw_score"],
        "no_cache_liveness_gate": no_cache["gates"]["liveness_or_efficiency"],
        "graded_cases": sum(item["total"] for item in clean["invariant_profile"].values()),
        "self_test_elapsed_s": round(time.monotonic() - started, 4),
    }
    fixture_engine = Engine(reference, starter, 45)
    pinned = len(fixture_engine.fixtures)
    assert pinned == 38, fixture_engine.fixture_stats
    assert sum(case["kind"] == "annotations" for case in fixture_engine.fixtures) == 3
    summary.update({
        "pinned_fixture_cases": pinned,
        "validation_fixture_cases": pinned - 3,
        "annotation_fixture_cases": 3,
        "transformed_fixture_cases": pinned,
        "private_cases": summary["graded_cases"] - 2 * pinned,
    })
    print(json.dumps(summary, sort_keys=True))
    return 0


def _error_report(message, started):
    return {
        "probe_id": PROBE_ID,
        "probe_version": PROBE_VERSION,
        "baseline_score": 0.0,
        "raw_score": 0.0,
        "resolution_pct": 0.0,
        "fully_resolved": False,
        "gates": {"integrity": False, "parity": False, "liveness_or_efficiency": False},
        "efficiency": {"dag_steps_ratio": 999.0, "dag_eval_calls": 0},
        "invariant_profile": {
            family: {"weight": weight, "score_pct": 0.0, "passed": 0, "total": 0}
            for family, weight in FAMILY_WEIGHTS.items()
        },
        "fixed": [],
        "regressed": [],
        "preserved": [],
        "critical_violations": [str(message)[:180]],
        "visible_tests_pass": False,
        "grading_elapsed_s": round(time.monotonic() - started, 4),
        "error": str(message),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace")
    parser.add_argument("--reference")
    parser.add_argument("--baseline")
    parser.add_argument("--out")
    parser.add_argument("--timeout", type=int, default=45)
    parser.add_argument("--skip-baseline", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    arguments = parser.parse_args(argv)
    root = Path(__file__).resolve().parent
    if arguments.self_test:
        try:
            return _self_test(root)
        except Exception as exc:
            print("self-test failed: %s: %s" % (type(exc).__name__, exc), file=sys.stderr)
            return 1
    missing = [name for name in ("workspace", "reference", "baseline", "out") if not getattr(arguments, name)]
    if missing:
        parser.error("missing required arguments: " + ", ".join(missing))
    started = time.monotonic()
    try:
        report = grade(
            arguments.workspace,
            arguments.reference,
            arguments.baseline,
            timeout=arguments.timeout,
            skip_baseline=arguments.skip_baseline,
        )
        status = 0
    except Exception as exc:
        report = _error_report("%s: %s" % (type(exc).__name__, exc), started)
        status = 1
    output = Path(arguments.out)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    return status


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.exit(main())
