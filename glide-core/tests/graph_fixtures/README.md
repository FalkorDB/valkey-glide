# Graph reply fixtures

`query_plain_values.json` and `query_entities.json` pin how FalkorDB's compact
query replies decode, in glide-core and in every binding;
`listing_indexes.json` and `listing_constraints.json` pin the index and
constraint listings (their own sections below). glide-core's
`tests/test_graph_query.rs` reads all of both; a binding's fixture test reads
their `cases` and `tagged_errors`. The tagged form itself is specified in
`glide-core/src/graph/value.rs`.

`query_entities.json` holds nodes, edges and paths. Its cases read the graph
that its `setup` queries build, run in order on an empty graph, so their IDs
and property-key order are fixed. Each `server_reply` ends with the schema
element the server sends for `SCHEMA_HASH 0` (every name, RESP2's flat array),
which the case decodes with.

## Top level

- `format_version`: the tagged-form version these fixtures describe
  (`GRAPH_REPLY_FORMAT_VERSION`).
- `setup` (`query_entities.json` only): queries to run in order with
  `GRAPH.QUERY` on an empty graph before the cases.
- `cases`: replies that decode.
- `decode_errors`: server replies that glide-core fails to decode.
- `tagged_errors`: tagged replies that a binding must fail to decode.

## Typed JSON

`server_reply` and `tagged` hold RESP values as one-key objects:
`{"nil": null}`, `{"int": 1}`, `{"bulk": "text"}`, `{"simple": "text"}`,
`{"double": 0.5}`, `{"bool": true}`, `{"array": [...]}` and
`{"map": [[key, value], ...]}` (a map keeps its order).

- An `int` can exceed 2^53 (`9223372036854775807` is in `scalars`): parse it as a
  64-bit integer, not a JSON number.
- A non-finite double is a string: `{"double": "inf"}`, `"-inf"` or `"nan"`.

## `cases`

- `name`, `command` (`GRAPH.QUERY` or `GRAPH.RO_QUERY`) and `query`.
- `server_reply`: the compact reply, captured under RESP2 (plain values from
  FalkorDB 6.2.1, entities from 6.4.0).
  FalkorDB 6.4.1, the version CI runs, sends the same, and so does RESP3,
  except the schema element, which it sends as a map; the server test checks
  both protocols against the running server.
- `tagged`: what glide-core returns the bindings for that reply.
- `expected`: the decoded value every binding must produce:
  - `columns`: the column names.
  - `rows`: plain JSON values. A number with a decimal point or an exponent is
    a double, any other number an integer, so read the number's text: a parser
    that turns every number into a float (JavaScript's `JSON.parse`) loses
    both that and integers past 2^53. A non-finite double is
    `{"double": "inf"}` (or `"-inf"`, `"nan"`); no case has a map that looks
    like that. Maps compare without order (`tagged` pins the order).
    A node is `{"node": {"id", "labels", "properties"}}`, an edge
    `{"edge": {"id", "type", "source", "destination", "properties"}}` and a
    path `{"path": {"nodes": [...], "edges": [...]}}`, its nodes and edges
    without the `node` and `edge` wrappers; no case has a map with a single
    `node`, `edge` or `path` key. Properties compare without order.
  - `statistics` (optional): only the keys listed are checked, by their names
    in the tagged form's statistics map.

The statistics in `server_reply` and `tagged` change on every call, so the
server test compares replies without them.

## `decode_errors`

- `server_reply`: a compact reply.
- `error`: substrings that glide-core's error text must contain. The text names
  the row and column by position and the value's type, never the content.

## `tagged_errors`

- `tagged`: a tagged reply.
- `error`: a substring of the error a binding must raise.

## Updating

- After a change to the tagged form, regenerate every `tagged` field with
  `GRAPH_FIXTURES_BLESS=1 cargo test --features proto --test test_graph_query fixtures`
  and review the diff.
- When the server test reports "the server's reply changed", capture the new
  reply: run the case's `query` with `--compact` under RESP2 (for example
  `redis-cli -p <port> GRAPH.QUERY g "<query>" --compact`; for
  `query_entities.json`, run `setup` on an empty graph first and add
  `SCHEMA_HASH 0` to the query), write it into
  `server_reply` as typed JSON, then bless. A server on x86-64 prints the NaN
  of `0.0/0.0` as `-nan`; the fixtures hold `"nan"`, and the server test
  compares the two as equal.

## `listing_indexes.json`

Pins how an index listing reads, from FalkorDB's `db.indexes()` reply to the
indexes every binding lists. glide-core's `tests/test_graph_query.rs` reads all
of it; a binding's fixture test reads each case's `listing` and `expected`.
The listing form itself is specified in `glide-core/src/graph/ddl.rs`.

- `format_version` and `setup` as above: `setup` builds the graph whose
  indexes the cases list, on an empty graph.
- `cases`, each with:
  - `name`, `command` (`GRAPH.RO_QUERY`) and `query`: the listing query core
    sends for `GraphListIndices`.
  - `server_reply`: its compact reply with `SCHEMA_HASH 0`, captured from
    FalkorDB 6.4.1 under RESP2, so it ends with the schema element (RESP2's
    flat array).
  - `listing`: what glide-core returns the bindings,
    `[format_version, [index…]]`, each index
    `[kind, entity, name, [property…], status, indexed, total, info]`.
  - `expected`: the indexes every binding must list from `listing`, in order,
    each as plain JSON with those field names; `info` is plain JSON as in a
    query case's `rows`.

The server test checks `server_reply` (statistics aside) and `listing`
against the running server, on both protocols. To recapture both after a
server change, run it with `GRAPH_FIXTURES_BLESS=1`
(`cargo test --features proto --test test_graph_query listing_index_fixtures -- --ignored`,
FalkorDB running) and review the diff; `expected` is written by hand.

## `listing_constraints.json`

As `listing_indexes.json`, for `GraphListConstraints`, with these differences:

- Each `setup` entry is a whole command, as an array of its arguments, with
  `<graph>` standing for the graph name: constraints are created with
  `GRAPH.CONSTRAINT`, not with a query.
- FalkorDB checks a new constraint against the data in the background, so the
  server test lists until no constraint is `UNDER_CONSTRUCTION` before it
  compares; one case's constraint fails on the data and lists as `FAILED`.
- Each `listing` constraint is `[kind, entity, name, [property…], status]`,
  and each `expected` one has those field names.
