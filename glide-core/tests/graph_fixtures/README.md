# Graph reply fixtures

`query_plain_values.json`, `query_entities.json` and
`query_point_vector_temporal.json` pin how FalkorDB's compact query replies
decode, in glide-core and in every binding. glide-core's
`tests/test_graph_query.rs` reads all of them; a binding's fixture test reads
their `cases` and `tagged_errors`. The tagged form itself is specified in
`glide-core/src/graph/value.rs`. A case may also hold `server_reply_resp3`,
the reply under RESP3 where it differs from RESP2's (see `cases`).

`query_entities.json` holds nodes, edges and paths, among them nodes and an
edge whose properties are points, vectors and temporal values. Its cases read the graph
that its `setup` queries build, run in order on an empty graph, so their IDs
and property-key order are fixed. Each `server_reply` ends with the schema
element the server sends for `SCHEMA_HASH 0` (every name, RESP2's flat array),
which the case decodes with.

`query_point_vector_temporal.json` holds points, vectors and temporal values,
captured from FalkorDB 6.4.1. A binding reads it from the change that teaches
it those tags; until then its fixture test skips the file.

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
  FalkorDB 6.2.1; entities, points, vectors and temporal values from 6.4.1).
  FalkorDB 6.4.1, the version CI runs, sends the same reply under RESP2.
  Under RESP3 it differs in two ways only: the schema element is a map (the
  server test turns it into RESP2's flat array before comparing), and vector
  elements are doubles rather than strings (`server_reply_resp3`). The server
  test checks both protocols against the running server.
- `server_reply_resp3` (optional, in any file): the RESP3 reply of a case
  whose cells differ under RESP3, with RESP2's statistics and schema element
  form. It decodes to the same `tagged` and `expected`.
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
    without the `node` and `edge` wrappers. A point is
    `{"point": {"latitude", "longitude"}}` (doubles, each exactly the `f32`
    the server stores), a vector `{"vector_f32": [...]}` (doubles, each
    exactly an `f32`; a non-finite one as above), and a temporal value `{"datetime": s}`, `{"date": s}`,
    `{"time": s}` or `{"duration": s}`, the integer seconds of the tagged form
    (see `value.rs` for each unit). No case has a map with a single key
    named like one of these wrappers. Properties compare without order.
  - `statistics` (optional): only the keys listed are checked, by their names
    in the tagged form's statistics map.

The statistics in `server_reply` and `tagged` change on every call, so the
server test compares replies without them.

In `tagged`, a vector (tag 12) is an array of doubles on purpose: every
binding already converts that. It costs about 56 bytes per element in core's
`Value` against 4 packed, about 224 KiB for a 4096-dimension vector; packed
`f32` bytes would change tag 12's payload, so they would need a new format
version.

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
