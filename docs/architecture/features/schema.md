# Schema Registry Architecture

## Purpose

Schema module provides topic schema registration and compatibility checks to reduce unsafe payload evolution.

## Key Files

- [internal/schema/registry.go](../../../internal/schema/registry.go)
- [internal/schema/ops.go](../../../internal/schema/ops.go) — offline validation, dry-run registration, and schema-directory audit helpers.
- [internal/schema/compatibility.go](../../../internal/schema/compatibility.go)
- [internal/schema/json_schema.go](../../../internal/schema/json_schema.go)
- [internal/schema/legacy_json_schema.go](../../../internal/schema/legacy_json_schema.go)
- [internal/schema/avro.go](../../../internal/schema/avro.go)
- [internal/schema/protobuf.go](../../../internal/schema/protobuf.go)
- [internal/api/admin_handler.go](../../../internal/api/admin_handler.go) & [internal/api/web_handler.go](../../../internal/api/web_handler.go) — `ListSchemas`, `GetSchema`, and HTTP admin schema registration/validation/compatibility endpoints.
- [cmd/admin/schema_cmd.go](../../../cmd/admin/schema_cmd.go) — `cronos-admin schema validate|check-dir|register`.

## Main Flow

1. Schemas are registered per topic and version (library call `Registry.Register`; see "What the server exposes").
2. Compatibility mode validates proposed changes. The default mode is `BACKWARD`; `NONE`, `FORWARD` and `FULL` also exist.
3. `Publish` and `PublishBatch` call `Registry.Validate` on the latest schema of the event's topic. A topic with no schema accepts every payload. Unknown schema types are refused. A refused payload fails with `schema validation failed: ...`.

## What the server exposes

- At startup each node loads `<data-dir>/schemas/<topic>_v<N>.json` into its local registry. At runtime, the HTTP admin API (all requiring global `"admin": true` when auth is enabled) exposes:
  - `GET /api/admin/schemas` and `GET /api/admin/schema?topic=<t>&version=<v>` — read registered schemas (delegates to gRPC `AdminService.ListSchemas` / `GetSchema`, also used by the dashboard and `cronos-admin admin schema-list` / `schema-get`).
  - `POST /api/admin/schemas` — compiles, checks compatibility, and atomically persists a new schema version on this node.
  - `POST /api/admin/schema/validate` — dry-run validates a schema definition, compatibility against the latest registered version, and an optional sample payload without writing to disk.
  - `PUT /api/admin/schema/compatibility` — updates a topic's in-memory compatibility mode on this node (`NONE`, `BACKWARD`, `FORWARD`, `FULL`; defaults to `BACKWARD` on restart).
- `cronos-admin schema` wraps these workflows: `validate` (offline strict compile + optional payload check), `check-dir` (offline audit of `<data-dir>/schemas` flagging legacy fallbacks and invalid files), and `register` (calls `POST /api/admin/schemas` or `--dry-run` against `/api/admin/schema/validate`).
- Schema files are local per node (not Raft-replicated). Keep the same schema files on every node; configuration distribution across cluster nodes is the operator's responsibility.
- Unreadable or malformed schema files, unknown types, missing required envelope
  fields and duplicate topic versions fail startup. A failed reload preserves
  the previous in-memory registry.
- A stored JSON definition that is a JSON object but does not compile under the
  full validator below (for example an ECMAScript lookahead `pattern`, an
  external `$ref` or an empty `enum`, all accepted before v0.15.0) does not
  fail startup. The node logs a warning naming the topic, version and file, and
  enforces only the pre-v0.15.0 subset for that version: `type`, `properties`,
  `required` and `items` (`internal/schema/legacy_json_schema.go`). Correcting
  the definition, or adding a version that compiles, enables full validation.
  `Register` always compiles strictly.

## What JSON validation enforces

`parseJSONSchema` pre-compiles JSON Schemas at `Register`/`Load` time (rejecting malformed keyword types, invalid regexes, negative lengths/counts, non-positive `multipleOf`, unknown type names, and external `$ref` URIs). `validateCompiledJSONSchema` decodes payloads strictly (exact `json.Number` precision, rejecting trailing tokens) and enforces the Draft-07 / Draft 2020-12 core validation keywords:

- **Types & values**: `type` (single string or union array: `object`, `array`, `string`, `number`, `integer`, `boolean`, `null`), `const`, `enum` (with JSON numeric equivalence, e.g. `1 == 1.0`).
- **Strings**: `minLength`, `maxLength` (Unicode code points), and `pattern` (RE2 regex, compiled once at registration/load).
- **Numbers**: `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum` (both numeric Draft-07/2020-12 and boolean Draft-04 forms), and exact decimal `multipleOf`.
- **Objects** (applied whenever the payload value is an object, even without an explicit `"type": "object"`): `required`, `properties`, `patternProperties`, `additionalProperties` (boolean or subschema), `minProperties`, `maxProperties`, `propertyNames`, `dependentRequired`, `dependentSchemas`, and `dependencies`.
- **Arrays**: `items` (subschema or Draft-07 tuple array), `prefixItems`, `additionalItems`, `minItems`, `maxItems`, `uniqueItems`, `contains`, `minContains`, and `maxContains`.
- **Combinators & references**: `allOf`, `anyOf`, `oneOf`, `not`, `if`/`then`/`else`, boolean subschemas, and local JSON Pointer `$ref` (`#`, `#/$defs/...`, `#/definitions/...`) bounded to a nesting depth of 64. External `$ref` URIs are refused to avoid network/file lookups.

Unrecognized and annotation keywords (`format`, `$schema`, `title`, `description`, `default`, etc.) are ignored. Avro payloads must decode against the schema. Protobuf validation covers the well-known `Timestamp`, `Duration`, `Any` and `Struct` types; any other message needs a descriptor, and the dynamic path currently returns an error unless the descriptor's file is registered in the process-wide protobuf registry, so such payloads are refused.

## Production Decisions

- Separate compatibility logic supports policy upgrades without handler rewrites.
- Versioned registry behavior prevents destructive schema drift.
- Multiple schema formats support mixed integration environments.

## Debug Pointers

- Registration failures: [internal/schema/registry.go](../../../internal/schema/registry.go)
- Compatibility rejections: [internal/schema/compatibility.go](../../../internal/schema/compatibility.go)

## Diagrams

### Schema validation

```mermaid
flowchart LR
    Propose[New schema version] --> Parse[Parse schema]
    Parse --> Compat[Compatibility check]
    Compat --> Result{Compatible?}
    Result -- yes --> Register[Register next version]
    Result -- no --> Reject[Reject schema update]
    Register --> PublishValidate[Validate publish payloads]
    PublishValidate --> Accept[Accept request]
    Reject --> Fix[Revise schema]
```

### Related diagrams

- [Publish flow](api.md#publish-flow)
