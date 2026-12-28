# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Types and the reply decoder for FalkorDB graph commands, shared by the async
and sync `glide_graph` modules.

glide-core builds every graph server command and decodes FalkorDB's compact
reply into a versioned tagged form, `[1, columns, rows, statistics]`, with each
cell a `[tag, payload]` pair. This module turns that into Python values.
"""

from dataclasses import dataclass, field, fields
from itertools import islice
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple, Union, cast

from glide_shared.constants import TClusterResponse, TEncodable
from glide_shared.exceptions import RequestError
from glide_shared.request_type import RequestType

# The tagged reply format this client decodes.
_GRAPH_REPLY_FORMAT_VERSION = 1

_NULL = 1
_STRING = 2
_INTEGER = 3
_BOOLEAN = 4
_DOUBLE = 5
_LIST = 6
_EDGE = 7
_NODE = 8
_PATH = 9
_MAP = 10

# The tags whose payload is already the Python value: None, int, bool, float.
_AS_SENT = frozenset((_NULL, _INTEGER, _BOOLEAN, _DOUBLE))

# Parameters nest at most this deep. glide-core refuses the level past it with
# this same message; the encoder stops one level later still, so that a list
# holding itself can't recurse forever.
_MAX_PARAM_DEPTH = 100

_COUNTERS = (
    "labels_added",
    "labels_removed",
    "nodes_created",
    "nodes_deleted",
    "properties_set",
    "properties_removed",
    "relationships_created",
    "relationships_deleted",
    "indices_created",
    "indices_deleted",
)
_COUNTER_KEYS = tuple((name, name.encode()) for name in _COUNTERS)
# A `GRAPH.UDF LIST` entry's keys, as str and as bytes.
_LIBRARY_NAME, _FUNCTIONS, _LIBRARY_CODE = (
    (name, name.encode()) for name in ("library_name", "functions", "library_code")
)


@dataclass(frozen=True)
class _GraphRequest:
    """Internal: a typed graph request (`GRAPH.QUERY`, `GRAPH.RO_QUERY`,
    `GRAPH.LIST`, `GRAPH.CONFIG GET` or `SET`, `GRAPH.UDF LOAD`, `LIST`,
    `DELETE` or `FLUSH`) and nothing else, so a client's
    `_graph_command` sends only a graph request. Not part of the public API,
    and free to change. Its repr shows no argument: queries, parameters,
    library names and scripts can be private."""

    request_type: int
    args: List[TEncodable] = field(repr=False)

    def __post_init__(self) -> None:
        if self.request_type not in (
            RequestType.GraphQuery,
            RequestType.GraphRoQuery,
            RequestType.GraphList,
            RequestType.GraphConfigGet,
            RequestType.GraphConfigSet,
            RequestType.GraphUdfLoad,
            RequestType.GraphUdfList,
            RequestType.GraphUdfDelete,
            RequestType.GraphUdfFlush,
        ):
            raise ValueError("not a graph request type")

    @classmethod
    def query(
        cls,
        graph: TEncodable,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        server_timeout: Optional[int] = None,
    ) -> "_GraphRequest":
        """`GRAPH.QUERY graph query`, with glide-core's tokens for the options."""
        return cls(
            RequestType.GraphQuery, _request_args(graph, query, params, server_timeout)
        )

    @classmethod
    def ro_query(
        cls,
        graph: TEncodable,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        server_timeout: Optional[int] = None,
    ) -> "_GraphRequest":
        """`GRAPH.RO_QUERY graph query`, with glide-core's tokens for the options."""
        return cls(
            RequestType.GraphRoQuery,
            _request_args(graph, query, params, server_timeout),
        )

    @classmethod
    def list_graphs(cls) -> "_GraphRequest":
        """`GRAPH.LIST`."""
        return cls(RequestType.GraphList, [])

    @classmethod
    def config_get(cls, name: TEncodable) -> "_GraphRequest":
        """`GRAPH.CONFIG GET name`; `*` reads every setting."""
        return cls(RequestType.GraphConfigGet, [name])

    @classmethod
    def config_set(
        cls, name: TEncodable, value: Union[int, TEncodable]
    ) -> "_GraphRequest":
        """`GRAPH.CONFIG SET name value`, an int sent as its decimal text."""
        # bool is an int; refuse it rather than send 1 or 0.
        if isinstance(value, bool) or not isinstance(
            value, (int, str, bytes, bytearray, memoryview)
        ):
            raise TypeError(
                f"a graph config value must be an int or a str, bytes, bytearray "
                f"or memoryview, not {type(value).__name__}"
            )
        # int() first: an int subclass such as an IntEnum may print its name.
        sent = str(int(value)) if isinstance(value, int) else value
        return cls(RequestType.GraphConfigSet, [name, sent])

    @classmethod
    def udf_load(
        cls, library: TEncodable, script: TEncodable, replace: bool
    ) -> "_GraphRequest":
        """`GRAPH.UDF LOAD [REPLACE] library script`."""
        _check_text(library, "library")
        _check_text(script, "script")
        _check_flag(replace, "replace")
        args: List[TEncodable] = ["REPLACE"] if replace else []
        return cls(RequestType.GraphUdfLoad, args + [library, script])

    @classmethod
    def udf_list(
        cls, library: Optional[TEncodable], with_code: bool
    ) -> "_GraphRequest":
        """glide-core's `GRAPH.UDF LIST [LIBRARY library] [WITHCODE]`: the
        `LIBRARY` keyword lets core tell a library named `WITHCODE` from the
        flag."""
        args: List[TEncodable] = []
        if library is not None:
            _check_text(library, "library")
            args += ["LIBRARY", library]
        _check_flag(with_code, "with_code")
        if with_code:
            args.append("WITHCODE")
        return cls(RequestType.GraphUdfList, args)

    @classmethod
    def udf_delete(cls, library: TEncodable) -> "_GraphRequest":
        """`GRAPH.UDF DELETE library`."""
        _check_text(library, "library")
        return cls(RequestType.GraphUdfDelete, [library])

    @classmethod
    def udf_flush(cls) -> "_GraphRequest":
        """`GRAPH.UDF FLUSH`."""
        return cls(RequestType.GraphUdfFlush, [])


# The UDF calls check their arguments' types here, so a wrong one fails
# before sending, and the message names the type, never the value.
def _check_text(value: Any, what: str) -> None:
    if not isinstance(value, (str, bytes, bytearray, memoryview)):
        raise TypeError(
            f"{what} must be a str, bytes, bytearray or memoryview, "
            f"not {type(value).__name__}"
        )


def _check_flag(value: Any, what: str) -> None:
    if not isinstance(value, bool):
        raise TypeError(f"{what} must be a bool, not {type(value).__name__}")


TConfigValue = Union[int, bytes]
"""A FalkorDB setting's value: an int, or bytes for a text setting."""


def _per_node(reply: Any) -> bool:
    """Whether a `GRAPH.CONFIG GET` reply is per node: glide-core returns one
    node's `{name: value}`, or under a multi-node route `{address: {name:
    value}}`. A setting's value is never a dict."""
    return (
        isinstance(reply, dict)
        and len(reply) > 0
        and all(isinstance(v, dict) for v in reply.values())
    )


def _one_config_value(reply: Any) -> TConfigValue:
    """The value of a one-setting `{name: value}` reply."""
    if not isinstance(reply, dict):
        raise RequestError(f"unexpected GRAPH.CONFIG GET reply: {type(reply).__name__}")
    if len(reply) != 1:
        raise RequestError(
            f"config_get reads one setting, got {len(reply)}; "
            "use config_get_all for every setting"
        )
    return cast(TConfigValue, next(iter(reply.values())))


def _config_get_reply(reply: Any) -> TClusterResponse[TConfigValue]:
    """`config_get`'s value, or one per node under a multi-node route."""
    if _per_node(reply):
        return {address: _one_config_value(fields) for address, fields in reply.items()}
    return _one_config_value(reply)


def _request_args(
    graph: TEncodable,
    query: str,
    params: Optional[Mapping[str, Any]],
    server_timeout: Optional[int],
) -> List[TEncodable]:
    """The graph, the query, then glide-core's tokens for the options."""
    args: List[TEncodable] = [graph, query]
    if server_timeout is not None:
        # bool is an int; refuse it rather than send TIMEOUT 1.
        if type(server_timeout) is bool or not isinstance(server_timeout, int):
            raise TypeError(
                "server_timeout must be an int (milliseconds), got "
                f"{type(server_timeout).__name__}"
            )
        args += ["TIMEOUT", _int_text(server_timeout, "the server timeout")]
    if params is not None:
        _encode_params(params, args)
    return args


def _encode_params(params: Mapping[str, Any], out: List[TEncodable]) -> None:
    """Appends one `PARAM name <value>` group per parameter, in glide-core's
    internal token form. Types are checked here, and nesting so that a list
    holding itself can't recurse forever; glide-core checks names and values
    (NaN, integer range, duplicates, nesting) and refuses by position. Errors
    never hold a value."""
    if not isinstance(params, Mapping):
        raise TypeError(
            f"params must be a mapping of names to values, got {type(params).__name__}"
        )
    for position, (name, value) in enumerate(params.items(), 1):
        if not isinstance(name, str):
            raise TypeError(
                f"graph parameter {position}: the name must be a str, "
                f"got {type(name).__name__}"
            )
        out += ["PARAM", _utf8(name, position, "the name")]
        _encode_param(value, out, position, 0)


def _utf8(text: str, position: int, what: str) -> bytes:
    # Encoded here so a lone surrogate fails with the parameter's position and
    # without the text: a UnicodeEncodeError keeps the whole string in its
    # `object` attribute. The TypeError is raised after the handler, so the
    # UnicodeEncodeError isn't kept as its `__context__` either.
    try:
        return str.encode(text, "utf-8")  # the value, never a subclass's override
    except UnicodeEncodeError:
        pass
    raise TypeError(f"graph parameter {position}: {what} must be valid UTF-8")


def _int_text(value: int, what: str) -> str:
    try:
        return int.__repr__(value)
    except ValueError:  # Python's digit limit: far outside the 64-bit range
        raise RequestError(f"{what} is malformed or outside the 64-bit range") from None


def _encode_param(value: Any, out: List[TEncodable], position: int, depth: int) -> None:
    kind = type(value)
    # Exact types first: the common case, without the isinstance chain.
    if kind is str:
        out += ["S", _utf8(value, position, "a str")]
    elif kind is int:
        out += ["I", _int_text(value, f"parameter {position}: an integer")]
    elif kind is float:
        out += ["D", repr(value)]
    elif value is None:
        out.append("N")
    elif isinstance(value, bool):  # before int: every bool is an int
        out += ["B", "1" if value else "0"]
    # Subclasses (IntEnum, numpy-like) by their value: the base type's own
    # methods, never an override of __str__, __repr__, __int__ or __float__.
    elif isinstance(value, int):
        out += ["I", _int_text(value, f"parameter {position}: an integer")]
    elif isinstance(value, float):
        out += ["D", float.__repr__(value)]
    elif isinstance(value, str):
        out += ["S", _utf8(value, position, "a str")]
    elif isinstance(value, (list, tuple, Mapping)):
        _encode_container(value, out, position, depth)
    else:
        raise TypeError(
            f"graph parameter {position}: {type(value).__name__} can't be sent; "
            "use None, bool, int, float, str, list, tuple or a mapping with str keys"
        )


def _encode_container(
    value: Any, out: List[TEncodable], position: int, depth: int
) -> None:
    if depth > _MAX_PARAM_DEPTH:
        raise RequestError(
            f"parameter {position}: a list or map is nested more than "
            f"{_MAX_PARAM_DEPTH} levels"
        )
    # Snapshot first, so the count written always matches the items that
    # follow, even if the container changes or its len() is wrong.
    if isinstance(value, Mapping):
        entries = list(value.items())
        out += ["M", str(len(entries))]
        for key, item in entries:
            if not isinstance(key, str):
                raise TypeError(
                    f"graph parameter {position}: a map key must be a str, "
                    f"got {type(key).__name__}"
                )
            out.append(_utf8(key, position, "a map key"))
            _encode_param(item, out, position, depth + 1)
    else:
        items = list(value)
        out += ["L", str(len(items))]
        for item in items:
            _encode_param(item, out, position, depth + 1)


class GraphStatistics:
    """Query statistics: the counters FalkorDB reports, each 0 when the server
    didn't send its line, and every line as the server sent it.

    Built by `glide_graph`; the constructor's argument is glide-core's internal
    reply format and can change."""

    __slots__ = _COUNTERS + ("cached_execution", "internal_execution_time", "lines")

    #: `Labels added`.
    labels_added: int
    #: `Labels removed`.
    labels_removed: int
    #: `Nodes created`.
    nodes_created: int
    #: `Nodes deleted`.
    nodes_deleted: int
    #: `Properties set`.
    properties_set: int
    #: `Properties removed`.
    properties_removed: int
    #: `Relationships created`.
    relationships_created: int
    #: `Relationships deleted`.
    relationships_deleted: int
    #: `Indices created`.
    indices_created: int
    #: `Indices deleted`.
    indices_deleted: int
    #: Whether the server reused a cached execution plan.
    cached_execution: bool
    #: `Query internal execution time`, in milliseconds.
    internal_execution_time: float
    #: Every statistics line, unchanged.
    lines: List[str]

    def __init__(self, raw: Dict[bytes, Any]) -> None:
        # Core always sends every key, with its documented type, and fills in
        # the ones the server didn't report; keys this client doesn't know
        # are ignored.
        for name, key in _COUNTER_KEYS:
            setattr(self, name, raw[key])
        self.cached_execution = raw[b"cached_execution"]
        self.internal_execution_time = raw[b"internal_execution_time"]
        self.lines = [line.decode() for line in raw[b"lines"]]

    def __repr__(self) -> str:
        return f"GraphStatistics({self.lines!r})"


class _FrozenSlots:
    """Copy and pickle support for the frozen, slotted entities: the default
    restores slots with `setattr`, which a frozen dataclass refuses. The state
    is every dataclass field, so a dataclass subclass keeps its own fields and
    its parents' (`__slots__` names only the class's own)."""

    __slots__: Tuple[str, ...] = ()

    def __getstate__(self) -> Tuple[Any, ...]:
        return tuple(getattr(self, f.name) for f in fields(self))  # type: ignore[arg-type]

    def __setstate__(self, state: Tuple[Any, ...]) -> None:
        for f, value in zip(fields(self), state):  # type: ignore[arg-type]
            object.__setattr__(self, f.name, value)


@dataclass(frozen=True)
class Node(_FrozenSlots):
    """A graph node.

    `properties` keeps the graph's property-key order: the order in which each
    key first appeared anywhere in the graph, not the order the query wrote
    them. The server reuses the IDs of deleted nodes. Nodes compare by value;
    they aren't hashable (their fields are a list and a dict).
    """

    # Slots without defaults work on every supported Python (`slots=True`
    # needs 3.10): 56 bytes a node instead of 144.
    __slots__ = ("id", "labels", "properties")

    #: The node's ID, which a query can match with `id(n) = $id`.
    id: int
    #: The node's labels.
    labels: List[str]
    #: The node's properties, by name.
    properties: Dict[str, Any]


@dataclass(frozen=True)
class Edge(_FrozenSlots):
    """A graph edge (a relationship), from `source` to `destination`, the
    IDs of its nodes. `properties` keeps the graph's property-key order, as a
    node's do. Edges compare by value and aren't hashable."""

    __slots__ = ("id", "relationship_type", "source", "destination", "properties")

    #: The edge's ID, which a query can match with `id(r) = $id`.
    id: int
    #: The edge's relationship type.
    relationship_type: str
    #: The ID of the node the edge starts at.
    source: int
    #: The ID of the node the edge ends at.
    destination: int
    #: The edge's properties, by name.
    properties: Dict[str, Any]


@dataclass(frozen=True)
class Path(_FrozenSlots):
    """A path: `nodes`, joined by `edges`, one fewer. Edge `i` joins nodes `i`
    and `i + 1`, in either direction: a path can follow an edge backwards.
    Paths compare by value and aren't hashable."""

    __slots__ = ("nodes", "edges")

    #: The path's nodes, in order.
    nodes: List[Node]
    #: The path's edges, in order.
    edges: List[Edge]

    def segments(self) -> Iterator[Tuple[Node, Edge, Node]]:
        """Each edge with the nodes it joins in the path:
        `(nodes[i], edges[i], nodes[i + 1])`."""
        return zip(self.nodes, self.edges, islice(self.nodes, 1, None))


_SCHEMA_CACHE_COUNTS = ("hits", "misses", "replacements", "evictions", "entries")


@dataclass(frozen=True)
class GraphSchemaCacheMetrics(_FrozenSlots):
    """A snapshot of a client's graph schema cache, from
    `get_graph_schema_cache_metrics`.

    Typed graph queries send the hash of the label, relationship type and
    property key names the client holds for the graph, and the server sends
    the names only when they changed. The counts are totals since the client
    was created; each is read on its own, so a snapshot taken while queries
    run may mix counts from slightly different moments.
    """

    __slots__ = _SCHEMA_CACHE_COUNTS

    #: Replies decoded with the names the client already held: the server
    #: sent only the hash the query sent.
    hits: int
    #: Replies that brought the names, because the client held none for the
    #: graph or held stale ones. A graph without any names answers with a hash
    #: of 0; while the client holds no names for it, every query to it is a
    #: miss. A reply holding a server error counts as neither a hit nor a miss
    #: (the connection fails it first), nor does one whose schema element can't
    #: be read, such as a hash alone that differs from the one sent. A reply
    #: that fails only because this client can't decode a row still counts.
    misses: int
    #: Misses that replaced the names held for their graph.
    replacements: int
    #: Graph names dropped because the cache was full, each with its names in
    #: every database.
    evictions: int
    #: The graphs whose names the client holds now; a graph name used in
    #: several databases counts once.
    entries: int


def _graph_schema_cache_metrics(reply: Any) -> GraphSchemaCacheMetrics:
    """Reads the map of counts glide-core returns for
    `CacheMetricsType.GraphSchemaCache`; its keys may arrive as bytes or str."""
    if isinstance(reply, dict):
        # Each name is looked up as str and as bytes, so no key is decoded: a
        # key that isn't UTF-8 can't be a count, and is ignored like any extra
        # key. Exact ints, so that `True` isn't taken for a count.
        values = [
            reply.get(name, reply.get(name.encode())) for name in _SCHEMA_CACHE_COUNTS
        ]
        if all(type(value) is int for value in values):
            return GraphSchemaCacheMetrics(*cast(List[int], values))
    raise RequestError(
        "unexpected graph schema cache metrics reply: expected a map of "
        + ", ".join(_SCHEMA_CACHE_COUNTS)
        + " to integers"
    )


@dataclass(frozen=True)
class GraphUdfLibrary(_FrozenSlots):
    """A UDF library, as `glide_graph.udf_list` lists it. Libraries compare by
    value and aren't hashable (`functions` is a list)."""

    __slots__ = ("name", "functions", "code")

    #: The library's name.
    name: str
    #: The names of the functions the library registers, as FalkorDB lists them.
    functions: List[str]
    #: The library's script, with `with_code=True` only.
    code: Optional[str]


def _udf_error(what: str) -> RequestError:
    # Says what was wrong, never a value: names and scripts can be private.
    return RequestError(f"unexpected GRAPH.UDF LIST reply: {what}")


def _decoded(value: bytes) -> Optional[str]:
    try:
        return value.decode()
    except UnicodeDecodeError:
        return None


def _udf_text(value: Any, what: str) -> str:
    if isinstance(value, str):
        return value
    if not isinstance(value, bytes):
        raise _udf_error(f"{what} is not a string")
    text = _decoded(value)
    # Raised outside the `except`, so no UnicodeDecodeError, which holds the
    # bytes, is chained to it.
    if text is None:
        raise _udf_error(f"{what} is not UTF-8")
    return text


_MISSING = object()


def _udf_field(entry: Dict[Any, Any], key: Tuple[str, bytes]) -> Any:
    """The value of `key`, as bytes or str. Looked up, not decoded, so a key
    that isn't UTF-8 is ignored like any key this client doesn't know."""
    return entry.get(key[1], entry.get(key[0], _MISSING))


def _udf_library(entry: Any) -> GraphUdfLibrary:
    if not isinstance(entry, dict):
        raise _udf_error("a library is not a map")
    name = _udf_field(entry, _LIBRARY_NAME)
    functions = _udf_field(entry, _FUNCTIONS)
    if name is _MISSING or functions is _MISSING:
        raise _udf_error("a library has no library_name or functions")
    if not isinstance(functions, list):
        raise _udf_error("a library's functions are not a list")
    code = _udf_field(entry, _LIBRARY_CODE)
    return GraphUdfLibrary(
        _udf_text(name, "a library name"),
        [_udf_text(f, "a function name") for f in functions],
        None if code is _MISSING else _udf_text(code, "a library's code"),
    )


def _udf_list_reply(reply: Any) -> List[GraphUdfLibrary]:
    """glide-core's `GRAPH.UDF LIST` reply: a list with one map per library,
    keys `library_name`, `functions` and, with `WITHCODE`, `library_code`."""
    if not isinstance(reply, list):
        raise _udf_error("not a list")
    return [_udf_library(entry) for entry in reply]


class GraphResult:
    """A query result: column names, rows and statistics.

    Values are `None`, `str`, `int`, `bool`, `float`, `list`, `dict` (a dict
    keeps the server's key order), `Node`, `Edge` and `Path`. Every row is
    converted before the query call returns. Iterating a result iterates
    `rows`. A result is always truthy, even with no rows: count rows with
    `len(result.rows)`.

    A query that returns a value this client version can't decode, such as a
    point, fails when it is called, with a `RequestError` naming the row and
    column by position (from 1). Errors never quote values or column names,
    which can hold user data.

    Built by `glide_graph`; the constructor's arguments can change.
    """

    __slots__ = ("columns", "rows", "statistics")

    #: The column names, in the order of the `RETURN` clause.
    columns: List[str]
    #: Every row, as a list of values in column order.
    rows: List[List[Any]]
    #: The query statistics.
    statistics: GraphStatistics

    def __init__(
        self, columns: List[str], rows: List[List[Any]], statistics: GraphStatistics
    ) -> None:
        self.columns = columns
        self.rows = rows
        self.statistics = statistics

    def __iter__(self) -> Iterator[List[Any]]:
        return iter(self.rows)

    def as_dicts(self) -> List[Dict[str, Any]]:
        """Every row as a dict from column name to value."""
        return [dict(zip(self.columns, row)) for row in self.rows]

    def __repr__(self) -> str:
        return f"GraphResult(columns={self.columns!r}, rows={len(self.rows)})"


class _UnknownTag(Exception):
    """A cell tag this client doesn't know. `_decode_query_reply` turns it into
    the `RequestError` that names the cell's position."""

    def __init__(self, tag: Any) -> None:
        super().__init__()
        self.tag = tag


def _decode(tag: Any, payload: Any) -> Any:
    """One cell's value, decoded as core's tagged form specifies it. A shape
    core never sends fails here with a TypeError, ValueError, AttributeError
    or KeyError, which `_decode_query_reply` reports as a malformed reply."""
    if tag in _AS_SENT:
        return payload
    if tag == _STRING:
        return payload.decode()
    if tag == _LIST:
        return [_decode(*cell) for cell in payload]
    if tag == _MAP:
        return _properties(payload)
    if tag == _NODE:
        return _node(payload)
    if tag == _EDGE:
        return _edge(payload)
    if tag == _PATH:
        nodes, edges = payload
        return Path(
            [_node(_payload(cell, _NODE)) for cell in nodes],
            [_edge(_payload(cell, _EDGE)) for cell in edges],
        )
    raise _UnknownTag(tag)


def _properties(payload: Any) -> Dict[str, Any]:
    return {key.decode(): _decode(*cell) for key, cell in payload.items()}


def _node(payload: Any) -> Node:
    node_id, labels, properties = payload
    return Node(
        _int(node_id), [label.decode() for label in labels], _properties(properties)
    )


def _edge(payload: Any) -> Edge:
    edge_id, relationship_type, source, destination, properties = payload
    return Edge(
        _int(edge_id),
        relationship_type.decode(),
        _int(source),
        _int(destination),
        _properties(properties),
    )


def _int(value: Any) -> int:
    # Exact, so that `True` isn't taken for an ID.
    if type(value) is not int:
        raise TypeError
    return value


def _payload(cell: Any, tag: int) -> Any:
    """The payload of a path's node or edge cell, which must have `tag`."""
    cell_tag, payload = cell
    if cell_tag != tag:
        raise TypeError
    return payload


def _decode_query_reply(reply: Any) -> GraphResult:
    """Decodes the tagged query reply glide-core returns, as the tagged form in
    `glide-core/src/graph/value.rs` specifies it: it fails a format version or
    a tag it doesn't know, and relies on core for the rest. Each row is
    converted where it sits in the reply's list, so an undecoded row is
    released as its converted row replaces it."""
    row = column = 0
    try:
        version, columns, rows, statistics = reply
        # Exact, so that `True` isn't taken for 1. Not echoed: a malformed
        # reply may hold data in this slot.
        if type(version) is not int:
            raise TypeError
        if version != _GRAPH_REPLY_FORMAT_VERSION:
            raise RequestError(
                f"graph reply format {version}; this client supports "
                f"{_GRAPH_REPLY_FORMAT_VERSION}"
            )
        names = [name.decode() for name in columns]
        for row, cells in enumerate(rows, start=1):
            for column, (tag, payload) in enumerate(cells, start=1):
                # Inline for the common scalar cells; `_decode` for the rest.
                if tag in _AS_SENT:
                    value = payload
                elif tag == _STRING:
                    value = payload.decode()
                else:
                    value = _decode(tag, payload)
                cells[column - 1] = value
        return GraphResult(names, rows, GraphStatistics(statistics))
    except _UnknownTag as e:
        message = (
            f"graph row {row}, column {column}: unknown graph value tag {e.tag}"
            # A tag that isn't an integer is a malformed reply, and may be data.
            if type(e.tag) is int
            else "malformed graph reply"
        )
    except (TypeError, ValueError, AttributeError, KeyError):
        # Any shape core never sends. The message never holds the exception's
        # text, and the error is raised below the `except` blocks, so it has
        # no `__context__`: the exception can hold a value (a
        # UnicodeDecodeError's `object`), and `from None` would only hide it.
        message = "malformed graph reply"
    raise RequestError(message)
