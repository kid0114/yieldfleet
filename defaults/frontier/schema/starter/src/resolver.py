"""Offline URI handling and the schema resource registry.

Every schema resource is identified by an absolute URI.  Resources are
registered explicitly (``Registry.add``) or implicitly through embedded
``$id`` keywords.  Nothing is ever fetched from the network or the file
system: references to URIs that were not registered raise
``UnresolvableReference``.
"""

import re

DEFAULT_ROOT_URI = "urn:lx-schema:root"

_URI_RE = re.compile(
    r"^(?:(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*):)?"
    r"(?://(?P<authority>[^/?#]*))?"
    r"(?P<path>[^?#]*)"
    r"(?:\?(?P<query>[^#]*))?"
    r"(?:#(?P<fragment>.*))?$",
    re.DOTALL,
)
_FRAGMENT_SAFE = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
    "-._~!$&'()*+,;=:@/?"
)
_HEX = frozenset("0123456789abcdefABCDEF")

# Keywords whose value is a single subschema.
SINGLE_SUBSCHEMA_KEYWORDS = (
    "additionalProperties", "items", "contains", "not", "if", "then", "else",
    "unevaluatedProperties", "unevaluatedItems",
)
# Keywords whose value is an array of subschemas.
ARRAY_SUBSCHEMA_KEYWORDS = ("prefixItems", "allOf", "anyOf", "oneOf")
# Keywords whose value is an object mapping names to subschemas.
MAP_SUBSCHEMA_KEYWORDS = ("properties", "patternProperties", "$defs")


class SchemaError(Exception):
    """The schema (or a reference inside it) is malformed or unusable."""


class UnresolvableReference(SchemaError):
    """A reference points at a resource or location that is not registered."""


def quote_fragment(text):
    """Percent-encode ``text`` for use inside a URI fragment."""
    out = []
    for ch in text:
        if ch in _FRAGMENT_SAFE:
            out.append(ch)
        else:
            out.extend("%%%02X" % byte for byte in ch.encode("utf-8"))
    return "".join(out)


def unquote(text):
    """Decode percent-encoded octets (UTF-8) in ``text``."""
    if "%" not in text:
        return text
    buf = bytearray()
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "%" and i + 2 < len(text) and text[i + 1] in _HEX and text[i + 2] in _HEX:
            buf.append(int(text[i + 1:i + 3], 16))
            i += 3
            continue
        buf.extend(ch.encode("utf-8"))
        i += 1
    return buf.decode("utf-8", errors="replace")


def escape_token(token):
    return token.replace("~", "~0").replace("/", "~1")


def unescape_token(token):
    return token.replace("~0", "~").replace("~1", "/")


def parse_pointer(pointer):
    """Split a JSON Pointer (RFC 6901) into reference tokens."""
    if pointer == "":
        return ()
    if not pointer.startswith("/"):
        raise SchemaError("invalid JSON pointer %r" % pointer)
    return tuple(unescape_token(tok) for tok in pointer[1:].split("/"))


def format_pointer(tokens):
    return "".join("/" + escape_token(str(tok)) for tok in tokens)


def split_fragment(uri):
    base, _, fragment = uri.partition("#")
    return base, fragment


def _remove_dot_segments(path):
    output = []
    segments = path.split("/")
    for index, segment in enumerate(segments):
        last = index == len(segments) - 1
        if segment == ".":
            if last:
                output.append("")
            continue
        if segment == "..":
            if len(output) > 1 or (output and output[0] != ""):
                output.pop()
            if last:
                output.append("")
            continue
        output.append(segment)
    result = "/".join(output)
    if path.startswith("/") and not result.startswith("/"):
        result = "/" + result
    return result


def _compose(scheme, authority, path, query, fragment):
    out = ""
    if scheme is not None:
        out += scheme + ":"
    if authority is not None:
        out += "//" + authority
    out += path
    if query is not None:
        out += "?" + query
    if fragment is not None:
        out += "#" + fragment
    return out


def join_uri(base, reference):
    """Resolve ``reference`` against ``base`` (RFC 3986, section 5.2)."""
    ref = _URI_RE.match(reference).groupdict()
    if ref["scheme"] is not None:
        return _compose(ref["scheme"], ref["authority"], _remove_dot_segments(ref["path"]),
                        ref["query"], ref["fragment"])
    if not base:
        return reference
    b = _URI_RE.match(base).groupdict()
    if ref["authority"] is not None:
        return _compose(b["scheme"], ref["authority"], _remove_dot_segments(ref["path"]),
                        ref["query"], ref["fragment"])
    if ref["path"] == "":
        query = ref["query"] if ref["query"] is not None else b["query"]
        return _compose(b["scheme"], b["authority"], b["path"], query, ref["fragment"])
    if ref["path"].startswith("/"):
        path = ref["path"]
    elif b["authority"] is not None and b["path"] == "":
        path = "/" + ref["path"]
    elif "/" in b["path"]:
        path = b["path"].rsplit("/", 1)[0] + "/" + ref["path"]
    else:
        path = ref["path"]
    return _compose(b["scheme"], b["authority"], _remove_dot_segments(path),
                    ref["query"], ref["fragment"])


def child_schemas(schema):
    """Yield ``(relative_tokens, subschema)`` for every direct subschema."""
    if not isinstance(schema, dict):
        return
    for keyword in SINGLE_SUBSCHEMA_KEYWORDS:
        if keyword in schema:
            yield (keyword,), schema[keyword]
    for keyword in ARRAY_SUBSCHEMA_KEYWORDS:
        value = schema.get(keyword)
        if isinstance(value, list):
            for index, item in enumerate(value):
                yield (keyword, str(index)), item
    for keyword in MAP_SUBSCHEMA_KEYWORDS:
        value = schema.get(keyword)
        if isinstance(value, dict):
            for name, item in value.items():
                yield (keyword, name), item


class Document(object):
    """A registered top-level schema document."""

    __slots__ = ("uri", "contents")

    def __init__(self, uri, contents):
        self.uri = uri
        self.contents = contents


class Resource(object):
    """A schema resource: a document root or an embedded ``$id`` subschema."""

    __slots__ = ("uri", "document", "tokens", "anchors", "dynamic_anchors")

    def __init__(self, uri, document, tokens):
        self.uri = uri
        self.document = document
        self.tokens = tokens
        self.anchors = {}
        self.dynamic_anchors = {}


class Registry(object):
    """In-memory, offline collection of schema resources keyed by URI."""

    def __init__(self):
        self._documents = {}
        self._resources = {}

    def copy(self):
        clone = Registry()
        clone._documents = dict(self._documents)
        clone._resources = dict(self._resources)
        return clone

    def add(self, schema, uri=None):
        """Register ``schema`` and every embedded resource; return its URI."""
        if not isinstance(schema, (dict, bool)):
            raise SchemaError("a schema must be an object or a boolean")
        base = uri or ""
        if isinstance(schema, dict) and isinstance(schema.get("$id"), str):
            base = join_uri(base, schema["$id"])
        base = split_fragment(base)[0]
        if not base:
            raise SchemaError("cannot register a schema without a URI or $id")
        document = Document(base, schema)
        self._documents[base] = document
        self._resources[base] = Resource(base, document, ())
        self._index(document, schema, base, ())
        return base

    def __contains__(self, uri):
        return split_fragment(uri)[0] in self._resources

    def uris(self):
        return sorted(self._resources)

    def document(self, uri):
        try:
            return self._documents[uri]
        except KeyError:
            raise UnresolvableReference("no document registered for %r" % uri)

    def resource(self, uri):
        return self._resources.get(uri)

    def _index(self, document, schema, base, tokens):
        if not isinstance(schema, dict):
            return
        if tokens and isinstance(schema.get("$id"), str):
            base = split_fragment(join_uri(base, schema["$id"]))[0]
            self._resources[base] = Resource(base, document, tokens)
        resource = self._resources[base]
        anchor = schema.get("$anchor")
        if isinstance(anchor, str):
            resource.anchors[anchor] = tokens
        dynamic = schema.get("$dynamicAnchor")
        if isinstance(dynamic, str):
            resource.dynamic_anchors[dynamic] = tokens
            resource.anchors.setdefault(dynamic, tokens)
        for relative, child in child_schemas(schema):
            self._index(document, child, base, tokens + relative)

    def resolve(self, uri):
        """Return ``(document, tokens)`` addressed by an absolute URI."""
        base, fragment = split_fragment(uri)
        resource = self._resources.get(base)
        if resource is None:
            raise UnresolvableReference("unresolvable reference %r" % uri)
        fragment = unquote(fragment)
        if fragment == "":
            return resource.document, resource.tokens
        if fragment.startswith("/"):
            tokens = resource.tokens + parse_pointer(fragment)
            self.contents_at(resource.document, tokens)
            return resource.document, tokens
        tokens = resource.anchors.get(fragment)
        if tokens is None:
            raise UnresolvableReference("no anchor %r in %r" % (fragment, base))
        return resource.document, tokens

    def dynamic_anchor(self, resource_uri, name):
        """Return ``(document, tokens)`` for a ``$dynamicAnchor`` or ``None``."""
        resource = self._resources.get(resource_uri)
        if resource is None:
            return None
        tokens = resource.dynamic_anchors.get(name)
        if tokens is None:
            return None
        return resource.document, tokens

    @staticmethod
    def contents_at(document, tokens):
        value = document.contents
        for token in tokens:
            if isinstance(value, dict) and token in value:
                value = value[token]
            elif isinstance(value, list) and token.isdigit() and int(token) < len(value):
                value = value[int(token)]
            else:
                raise UnresolvableReference(
                    "pointer %r not found in %r" % (format_pointer(tokens), document.uri))
        return value

    def base_at(self, document, tokens):
        """Base URI in effect at a location inside ``document``."""
        base = document.uri
        value = document.contents
        steps = list(tokens)
        while True:
            if isinstance(value, dict) and isinstance(value.get("$id"), str):
                base = split_fragment(join_uri(base, value["$id"]))[0]
            if not steps:
                return base
            token = steps.pop(0)
            if isinstance(value, dict):
                value = value.get(token)
            elif isinstance(value, list) and token.isdigit() and int(token) < len(value):
                value = value[int(token)]
            else:
                return base
