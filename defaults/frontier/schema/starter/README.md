# Lx-schema customer report

A customer reports that the offline schema service gives surprising results when schemas are composed. In particular, metadata is not always the same after equivalent-looking compositions, repeated calls can appear to depend on earlier activity, and deeply reused definitions can consume unexpectedly different amounts of work. The service must remain deterministic, must not access the network, and must preserve JSON Schema behavior across both validation and annotation-producing calls.

Investigate the implementation and make the public behavior conform to the contract below. The report is intentionally open-ended: add your own focused reproductions while keeping the existing public API compatible.

## Running the visible checks

From this directory, run:

```sh
python3 -I -B -X utf8 -m unittest discover -s tests -v
```

The implementation is pure Python and supports Python 3.9 and later. JSON documents are passed as ordinary Python values; no fixture or schema is fetched at runtime.

## Package API

The package in `src/` exports the following names.

### `Validator`

```python
Validator(schema, registry=None, max_steps=DEFAULT_MAX_STEPS)
```

Create a validator for a boolean or object schema. If `schema` has no string `$id`, it is registered under `DEFAULT_ROOT_URI`. A supplied `Registry` is copied before the root schema is added, so constructing the validator does not add that root to the caller's registry. Compiled schema nodes are retained by the validator.

- **`is_valid(instance) -> bool`** performs validation without collecting public annotations.
- **`evaluate(instance) -> Result`** performs validation and collects annotations. An invalid result has no public annotation list. Its error list and deterministic step count are still available.
- **`validate(instance) -> None`** returns normally for a valid instance and raises `ValidationError` otherwise.
- **`schema`** is the root schema supplied at construction, and **`max_steps`** is the configured per-call evaluation limit.

A validator can be reused. Each top-level call describes the instance supplied to that call, including its current container contents, dynamic scope, instance locations, and requested reporting mode.

### Results and records

- **`Result`** has `valid` (boolean), `annotations` (a list of `Annotation`), `errors` (a list of `ErrorDetail`), and `steps` (integer). Annotations are sorted by instance location, keyword, and schema location.
- **`Annotation`** is a named tuple with fields `instance_location`, `keyword`, `schema_location`, and `value`.
- **`ErrorDetail`** is a named tuple with fields `instance_location`, `schema_location`, `keyword`, and `message`.
- **`ValidationError`** exposes its errors through an `errors` list. Its string representation uses the first error message when one is available.

Instance and schema locations are JSON Pointers. An empty instance pointer denotes the document root. Schema locations are rooted at `#` for the root document and use the resource URI for other registered documents. Property names and URI fragments are escaped as necessary.

### Exceptions and limits

- **`SchemaError`** reports malformed or unusable schemas, including a reference cycle that never consumes an instance location.
- **`UnresolvableReference`** is a `SchemaError` raised for an unknown resource, pointer, or anchor.
- **`EvaluationLimitExceeded`** is a `SchemaError` raised when a top-level evaluation exceeds its configured step budget.
- **`DEFAULT_MAX_STEPS`** is `200000`.
- **`DEFAULT_ROOT_URI`** is `"urn:lx-schema:root"`.

### Offline `Registry`

A `Registry` is an in-memory collection of schema resources. It never reads from the file system or fetches a URI.

- **`add(schema, uri=None) -> str`** registers a document and its embedded resources and returns the document URI. A string `$id` in the root supplies the URI when `uri` is omitted.
- **`copy() -> Registry`** creates a registry with independent registration maps.
- **`uris() -> list`** returns the registered resource URIs in sorted order.
- **`uri in registry`** tests whether the non-fragment part of a URI names a resource.
- **`document(uri)`**, **`resource(uri)`**, and **`resolve(uri)`** provide registered document/resource lookup and URI resolution. `resolve` accepts resource URIs, JSON Pointer fragments, and named anchors.
- **`dynamic_anchor(resource_uri, name)`** resolves a dynamic anchor within one resource, returning `None` when that resource has no matching dynamic anchor.
- **`contents_at(document, tokens)`** and **`base_at(document, tokens)`** support registry integrations that need the schema value or base URI at a token path.

Embedded `$id` values establish additional resources. `$anchor` and `$dynamicAnchor` are indexed, and `$defs` provides named subschemas without evaluating them by itself.

### Annotation vocabulary constant

**`ANNOTATION_KEYWORDS`** lists the supported annotation keywords:

```text
title, description, default, examples, deprecated, readOnly, writeOnly
```

## Supported Draft 2020-12 subset

The evaluator implements the following keywords; unknown keywords are not part of this probe's contract.

- Core and references: `$id`, `$schema`, `$ref`, `$anchor`, `$dynamicRef`, `$dynamicAnchor`, `$defs`, and `$comment` as registry metadata.
- Type and equality: `type`, `const`, and `enum`. Supported type names are `null`, `boolean`, `integer`, `number`, `string`, `array`, and `object`. Booleans are not numbers; integral floating-point values satisfy `integer`. Const and enum comparisons use recursive JSON structural equality.
- Objects: `required`, `properties`, `patternProperties`, `additionalProperties`, and `unevaluatedProperties`.
- Arrays: `prefixItems`, `items`, `contains`, `minContains`, `maxContains`, and `unevaluatedItems`. Lists and tuples both represent arrays.
- Composition: `allOf`, `anyOf`, `oneOf`, `not`, `if`, `then`, and `else`.
- Annotations: every keyword in `ANNOTATION_KEYWORDS`.

`$ref` and `$dynamicRef` compose with adjacent keywords. URI resolution follows the base URI established by enclosing `$id` values. Dynamic references consider the dynamic scope in evaluation order, from the outermost applicable resource inward. References to resources absent from the registry raise `UnresolvableReference`; no fallback retrieval is permitted.

## Annotation and evaluated-location semantics

Annotations come only from successful evaluation paths:

- `allOf` combines annotations from every successful branch.
- `anyOf` combines annotations from all successful branches, not merely the branch that establishes validity first.
- `oneOf` requires exactly one successful branch and reports annotations from that branch only.
- A successful `if` condition contributes annotations, as does the selected successful `then` or `else` branch. A failed condition does not contribute annotations.
- A failed branch does not leak annotations or evaluated locations into a sibling branch or its parent.
- `contains` reports annotations from matching elements only. Matching indexes are evaluated locations when `contains` itself succeeds.

Successfully evaluated object properties and array items are visible to an adjacent `unevaluatedProperties` or `unevaluatedItems` keyword. In-place applicators and successful reference targets propagate those locations. Consequently, unevaluated keywords inspect only locations not already accounted for by the successful evaluation path.

## Deterministic steps and shared graphs

Every uncached subschema evaluation counts as one step. Reusing an outcome for the same evaluation context does not add a step. The counter is local to one top-level call and is not affected by wall-clock timing. If the next visit would exceed `max_steps`, evaluation raises `EvaluationLimitExceeded`.

References may compile to a shared directed acyclic graph. Shared definitions have bounded evaluation work: revisiting shared structure must not expand every reference path independently, and equivalent evaluation contexts must produce equivalent outcomes. Recursive references are supported when they consume an instance location; a cycle at the same location without progress raises `SchemaError`. The step limit applies to ordinary, recursive, and shared-graph evaluations alike.
