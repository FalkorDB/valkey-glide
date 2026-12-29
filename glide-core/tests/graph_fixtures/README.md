# Graph reply fixtures

Query replies are below; `GRAPH.EXPLAIN` and `GRAPH.PROFILE` plans are under [Plan fixtures](#plan-fixtures).

`query_plain_values.json` and `query_entities.json` pin how FalkorDB's compact
query replies decode, in glide-core and in every binding. glide-core's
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

# Plan fixtures

`plans.json` pins how `GRAPH.EXPLAIN` and `GRAPH.PROFILE` replies become
plans, in glide-core and in every binding. glide-core's `tests/test_graph_query.rs` reads all of it; a
binding's fixture test reads its `cases` (`tagged` and `expected`) and
`tagged_errors`. The flat form, `[format_version, operations, steps]`, is
specified in `glide-core/src/graph/plan.rs`.

## Top level

- `format_version`: as above.
- `setup`: queries to run in order with `GRAPH.QUERY` on an empty graph
  before the cases. `GRAPH.EXPLAIN` fails on a graph that doesn't exist.
- `cases`: replies that parse.
- `decode_errors`: server replies that glide-core fails to parse.
- `tagged_errors`: flat plans that a binding must refuse.

Every entry has a `name` and a `command` (`GRAPH.EXPLAIN` or `GRAPH.PROFILE`),
which says which operation shape its flat form has.

## `cases`

- `query`: what the case explains or profiles, on the `setup` graph. The
  profiled queries only read, so the graph stays as `setup` left it.
- `server_lines`: the reply, one string per line with its indentation,
  captured from FalkorDB 6.4.1 (the same under RESP2 and RESP3; the server
  test checks both). A bulk string each on the wire. Profile times change on
  every call, so the server test compares lines and `tagged` without them.
- `tagged`: the flat form glide-core returns the bindings for that reply, as
  typed JSON: each operation `[parent, name, args]`, depth-first, `parent` the
  index of an earlier operation or nil for the first. A profile's operation
  adds `records_produced` (an integer) and `execution_time` (a double, in
  milliseconds): `[parent, name, args, records_produced, execution_time]`.
- `expected`: the plan every binding must build from `tagged`:
  - `root`: the root operation, `{"name", "args", "children"}`, `args` a
    string or null, `children` in the server's order. A profiled operation
    adds `records_produced` and `execution_time`, the time in milliseconds
    exactly as the line prints it (`9.332776 ms` is `9.332776`).
  - `steps`: the lines, the same as `server_lines`.

## `decode_errors`

- `server_reply`: a reply, as typed JSON.
- `error`: substrings that glide-core's error text must contain. The text names
  the line by position, never its content. A profile line whose count is past
  `i64::MAX` is refused here, when core builds the flat form, so a binding
  never meets one.

## `tagged_errors`

- `tagged`: a flat plan that glide-core never sends: a wrong version or
  type (a count that isn't an integer, a time that isn't a double), a
  missing or extra field, no operations, or a parent that isn't an
  earlier operation (a cycle or a second root).
- `error`: the substring of the error a binding must raise:
  `graph reply format <n>` for another version, `malformed graph plan` for
  any other shape. The error quotes nothing from the plan, whose names come
  from the query.

## Updating plans

- After a change to the flat form, regenerate every `tagged` field with
  `GRAPH_FIXTURES_BLESS=1 cargo test --features proto --test test_graph_query plan_fixtures`
  and review the diff.
- When the server test reports "the server's lines changed", run `setup` on an
  empty graph, then the case's `query` with its `command`, write the lines into
  `server_lines` and `expected`, then bless.
