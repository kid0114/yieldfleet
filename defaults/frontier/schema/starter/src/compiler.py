"""Compilation of schema documents into an evaluation graph.

Each distinct schema location (document URI plus JSON Pointer) becomes one
``Node``.  Nodes are created on demand and memoized, so recursive and
shared references compile to a finite graph.
"""

import re

from .annotations import ANNOTATION_KEYWORDS
from .resolver import (
    SchemaError, format_pointer, join_uri, quote_fragment, split_fragment, unquote,
)

JSON_TYPES = ("null", "boolean", "integer", "number", "string", "array", "object")


class Node(object):
    """A compiled subschema."""

    __slots__ = (
        "uid", "document", "tokens", "location", "base", "boolean", "ops",
        "has_unevaluated",
    )

    def __init__(self, uid, document, tokens, location, base):
        self.uid = uid
        self.document = document
        self.tokens = tokens
        self.location = location
        self.base = base
        self.boolean = None
        self.ops = ()
        self.has_unevaluated = False

    def __repr__(self):
        return "<Node %s>" % self.location


class Compiler(object):
    """Turns registered schema documents into ``Node`` graphs."""

    def __init__(self, registry, root_document):
        self.registry = registry
        self.root_document = root_document
        self._nodes = {}

    def location_of(self, document, tokens):
        fragment = "#" + quote_fragment(format_pointer(tokens))
        if document is self.root_document:
            return fragment
        return document.uri + fragment

    def node_at(self, document, tokens, base=None):
        key = (document.uri, tokens)
        node = self._nodes.get(key)
        if node is not None:
            return node
        value = self.registry.contents_at(document, tokens)
        if base is None:
            base = self.registry.base_at(document, tokens)
        elif isinstance(value, dict) and isinstance(value.get("$id"), str):
            base = split_fragment(join_uri(base, value["$id"]))[0]
        node = Node(len(self._nodes), document, tokens, self.location_of(document, tokens), base)
        self._nodes[key] = node
        self._compile(node, value)
        return node

    def node_for_uri(self, uri):
        document, tokens = self.registry.resolve(uri)
        return self.node_at(document, tokens)

    def _child(self, node, *relative):
        return self.node_at(node.document, node.tokens + relative, node.base)

    def _compile(self, node, schema):
        if isinstance(schema, bool):
            node.boolean = schema
            return
        if not isinstance(schema, dict):
            raise SchemaError("schema at %s must be an object or boolean" % node.location)
        ops = []
        if "$ref" in schema:
            ops.append(("$ref", self.node_for_uri(join_uri(node.base, schema["$ref"]))))
        if "$dynamicRef" in schema:
            ops.append(("$dynamicRef", self._compile_dynamic_ref(node, schema["$dynamicRef"])))
        if "type" in schema:
            types = schema["type"]
            types = (types,) if isinstance(types, str) else tuple(types)
            for name in types:
                if name not in JSON_TYPES:
                    raise SchemaError("unknown type %r at %s" % (name, node.location))
            ops.append(("type", types))
        if "const" in schema:
            ops.append(("const", schema["const"]))
        if "enum" in schema:
            if not isinstance(schema["enum"], list):
                raise SchemaError("enum must be an array at %s" % node.location)
            ops.append(("enum", tuple(schema["enum"])))
        if "required" in schema:
            ops.append(("required", tuple(schema["required"])))
        names = ()
        regexes = ()
        if isinstance(schema.get("properties"), dict):
            names = tuple(schema["properties"])
            ops.append(("properties", tuple(
                (name, self._child(node, "properties", name)) for name in names)))
        if isinstance(schema.get("patternProperties"), dict):
            compiled = []
            for pattern in schema["patternProperties"]:
                try:
                    regex = re.compile(pattern)
                except re.error as exc:
                    raise SchemaError("bad pattern %r: %s" % (pattern, exc))
                compiled.append((regex, self._child(node, "patternProperties", pattern)))
            regexes = tuple(regex for regex, _ in compiled)
            ops.append(("patternProperties", tuple(compiled)))
        if "additionalProperties" in schema:
            child = self._child(node, "additionalProperties")
            ops.append(("additionalProperties", (child, frozenset(names), regexes)))
        prefix = 0
        if isinstance(schema.get("prefixItems"), list):
            prefix = len(schema["prefixItems"])
            ops.append(("prefixItems", tuple(
                self._child(node, "prefixItems", str(i)) for i in range(prefix))))
        if "items" in schema:
            ops.append(("items", (self._child(node, "items"), prefix)))
        if "contains" in schema:
            low = schema.get("minContains", 1)
            high = schema.get("maxContains")
            ops.append(("contains", (self._child(node, "contains"), low, high)))
        for keyword in ("allOf", "anyOf", "oneOf"):
            if keyword in schema:
                count = len(schema[keyword])
                ops.append((keyword, tuple(
                    self._child(node, keyword, str(i)) for i in range(count))))
        if "not" in schema:
            ops.append(("not", self._child(node, "not")))
        if "if" in schema:
            then = self._child(node, "then") if "then" in schema else None
            otherwise = self._child(node, "else") if "else" in schema else None
            ops.append(("if", (self._child(node, "if"), then, otherwise)))
        if isinstance(schema.get("$defs"), dict):
            for name in schema["$defs"]:
                self._child(node, "$defs", name)
        if "unevaluatedProperties" in schema:
            ops.append(("unevaluatedProperties", self._child(node, "unevaluatedProperties")))
            node.has_unevaluated = True
        if "unevaluatedItems" in schema:
            ops.append(("unevaluatedItems", self._child(node, "unevaluatedItems")))
            node.has_unevaluated = True
        for keyword in ANNOTATION_KEYWORDS:
            if keyword in schema:
                ops.append(("annotation", (keyword, schema[keyword])))
        node.ops = tuple(ops)

    def _compile_dynamic_ref(self, node, reference):
        uri = join_uri(node.base, reference)
        initial = self.node_for_uri(uri)
        fragment = unquote(split_fragment(uri)[1])
        anchor = None
        if fragment and not fragment.startswith("/"):
            target = self.registry.contents_at(initial.document, initial.tokens)
            if isinstance(target, dict) and target.get("$dynamicAnchor") == fragment:
                anchor = fragment
        return initial, anchor
