# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Types and the reply decoder for FalkorDB graph commands, shared by the async
and sync `glide_graph` modules.

glide-core builds every graph server command and decodes FalkorDB's compact
reply into a versioned tagged form, `[1, columns, rows, statistics]`, with each
cell a `[tag, payload]` pair. This module turns that into Python values.
"""

from dataclasses import dataclass, field, fields
from enum import Enum
from itertools import islice
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple, Union

from glide_shared.constants import TEncodable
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


@dataclass(frozen=True)
class _GraphRequest:
    """Internal: a typed graph request, one whose request type is a `Graph*`
    one and nothing else, so a client's `_graph_command` sends only a graph
    request. Each command adds a classmethod that builds its request. Not part
    of the public API, and free to change. Its repr shows no argument:
    queries, parameters and schema names can be private."""

    request_type: int
    args: List[TEncodable] = field(repr=False)

    def __post_init__(self) -> None:
        try:
            name = RequestType.Name(self.request_type)
        except (TypeError, ValueError):
            name = ""
        if not name.startswith("Graph"):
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
    def create_index(cls, graph: TEncodable, index: "TIndex") -> "_GraphRequest":
        """glide-core's `graph RANGE NODE|EDGE name property…`."""
        _check_graph(graph)
        return cls(RequestType.GraphCreateIndex, [graph] + _index_tokens(index))

    @classmethod
    def drop_index(cls, graph: TEncodable, index: "TIndex") -> "_GraphRequest":
        """As `create_index`. A listed unsupported index keeps its kind word,
        which glide-core refuses before sending."""
        _check_graph(graph)
        return cls(RequestType.GraphDropIndex, [graph] + _index_tokens(index))

    @classmethod
    def list_indices(cls, graph: TEncodable) -> "_GraphRequest":
        """glide-core's `graph`."""
        _check_graph(graph)
        return cls(RequestType.GraphListIndices, [graph])

    @classmethod
    def create_constraint(
        cls, graph: TEncodable, constraint: "TConstraint"
    ) -> "_GraphRequest":
        """glide-core's `graph UNIQUE|MANDATORY NODE|EDGE name property…`."""
        _check_graph(graph)
        return cls(
            RequestType.GraphCreateConstraint,
            [graph] + _constraint_tokens(constraint),
        )

    @classmethod
    def drop_constraint(
        cls, graph: TEncodable, constraint: "TConstraint"
    ) -> "_GraphRequest":
        """As `create_constraint`. A listed unsupported constraint keeps the
        server's words, which glide-core refuses before sending."""
        _check_graph(graph)
        return cls(
            RequestType.GraphDropConstraint,
            [graph] + _constraint_tokens(constraint),
        )

    @classmethod
    def list_constraints(cls, graph: TEncodable) -> "_GraphRequest":
        """glide-core's `graph`."""
        _check_graph(graph)
        return cls(RequestType.GraphListConstraints, [graph])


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
    """Copy and pickle support for the frozen, slotted graph types (entities,
    indexes and the like): the default restores slots with `setattr`, which a
    frozen dataclass refuses. The state is every dataclass field, so a
    dataclass subclass keeps its own fields and its parents' (`__slots__`
    names only the class's own)."""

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


# ---- Indexes ---------------------------------------------------------------


@dataclass(frozen=True)
class Entity(_FrozenSlots):
    """What an index is on: the nodes with a label, built with `node(label)`,
    or the relationships of a type, built with `edge(relationship_type)`."""

    # Slots without defaults work on every supported Python (`slots=True`
    # needs 3.10).
    __slots__ = ("kind", "name")

    #: `"NODE"` or `"EDGE"`.
    kind: str
    #: The label or relationship type.
    name: str


def node(label: str) -> Entity:
    """The nodes with `label`, as an index is on them.

    A name can't be empty, or hold a backtick or a NUL byte; glide-core
    refuses one when the index is created or dropped, before sending, with a
    `RequestError` that never shows the name."""
    return Entity("NODE", label)


def edge(relationship_type: str) -> Entity:
    """The relationships of `relationship_type`, as an index is on them.
    Names are checked as `node` says."""
    return Entity("EDGE", relationship_type)


@dataclass(frozen=True)
class RangeIndex(_FrozenSlots):
    """A range index on one or more `properties` of `on`, in this order:
    `RangeIndex(node("Person"), ["name", "age"])`.

    glide-core checks it when it is created or dropped, before sending: no
    properties, one given twice, or a name it can't write raises
    `RequestError`, by position. Indexes compare by value: `properties` is
    kept as a tuple, so an index built from a list equals one built from a
    tuple and the listed one, and an index is hashable."""

    __slots__ = ("on", "properties")

    #: The label or relationship type.
    on: Entity
    #: The property keys, in order: given as a list or a tuple, kept as a
    #: tuple.
    properties: Union[List[str], Tuple[str, ...]]

    def __post_init__(self) -> None:
        # Another type is left as given, for `create_index` and `drop_index`
        # to refuse with a TypeError.
        if isinstance(self.properties, list):
            object.__setattr__(self, "properties", tuple(self.properties))


@dataclass(frozen=True)
class UnsupportedIndex(_FrozenSlots):
    """A listed index this client can't create or drop yet: a full-text,
    vector or unknown kind, or one on an entity type it doesn't know. Only
    `list_indices` returns it; dropping it raises glide-core's
    `RequestError` before sending. A hand-built one with kind `"RANGE"` on
    `"NODE"` or `"EDGE"` raises `TypeError` before sending: build a
    `RangeIndex` instead. `properties` is kept as a tuple, as in `RangeIndex`,
    so an index is hashable."""

    __slots__ = ("kind", "entity_type", "name", "properties")

    #: The server's kind name, such as `"FULLTEXT"` or `"VECTOR"`.
    kind: str
    #: `"NODE"`, `"EDGE"`, or the server's word for an entity type this
    #: client doesn't know.
    entity_type: str
    #: The label or relationship type.
    name: str
    #: The properties with an index of this kind, kept as a tuple.
    properties: Union[List[str], Tuple[str, ...]]

    def __post_init__(self) -> None:
        if isinstance(self.properties, list):
            object.__setattr__(self, "properties", tuple(self.properties))


class IndexState(Enum):
    """Whether an index is built."""

    #: Built; queries use it.
    OPERATIONAL = "OPERATIONAL"
    #: Being built: `IndexStatus.indexed` of `IndexStatus.total` done.
    UNDER_CONSTRUCTION = "UNDER_CONSTRUCTION"
    #: A status this client doesn't know. The server's text isn't kept:
    #: glide-core's bindings form doesn't carry it (the Rust client's does).
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class IndexStatus(_FrozenSlots):
    """An index's build status. FalkorDB reports it per label or type."""

    __slots__ = ("state", "indexed", "total")

    #: Whether it is built.
    state: IndexState
    #: Entities indexed so far, while under construction; otherwise None.
    indexed: Optional[int]
    #: Entities to index, while under construction; otherwise None.
    total: Optional[int]


@dataclass(frozen=True)
class GraphIndex(_FrozenSlots):
    """A listed index: the index, the build status of its label or type, and
    the server's `info` map for the label or type. It passes to `drop_index`
    as is. It isn't hashable, because `info` is a dict; its `index` is."""

    __slots__ = ("index", "status", "info")

    #: The index. A range index holds every range-indexed property of its
    #: label or type.
    index: Union[RangeIndex, UnsupportedIndex]
    #: Whether it is built.
    status: IndexStatus
    #: The server's info map, decoded as query values are.
    info: Any


TIndex = Union[RangeIndex, UnsupportedIndex, GraphIndex]
"""An index `create_index` and `drop_index` take: a `RangeIndex`, or a listed
`GraphIndex` (or its `UnsupportedIndex`, which glide-core refuses)."""


def _check_graph(graph: Any) -> None:
    if not isinstance(graph, (str, bytes, bytearray, memoryview)):
        raise TypeError(
            "graph must be a str, bytes, bytearray or memoryview, "
            f"not {type(graph).__name__}"
        )


def _schema_name(name: Any, what: str) -> bytes:
    """`name` as UTF-8. The errors name the type, never the text, and are
    raised outside the `except`: a UnicodeEncodeError keeps the string."""
    if not isinstance(name, str):
        raise TypeError(f"{what} must be a str, not {type(name).__name__}")
    try:
        return str.encode(name, "utf-8")
    except UnicodeEncodeError:
        pass
    raise TypeError(f"{what} must be valid UTF-8")


def _property_tokens(properties: Any) -> List[bytes]:
    # A str is a sequence too: refuse it rather than index each character.
    if not isinstance(properties, (list, tuple)):
        raise TypeError(
            "properties must be a list or tuple of str, "
            f"not {type(properties).__name__}"
        )
    return [_schema_name(key, "a property") for key in properties]


def _entity_tokens(on: Any, properties: Any) -> List[TEncodable]:
    """`NODE|EDGE name property…`, for a range index or a constraint."""
    if not isinstance(on, Entity):
        raise TypeError(
            "on must be an Entity, from node() or edge(), " f"not {type(on).__name__}"
        )
    if on.kind not in ("NODE", "EDGE"):
        raise TypeError('an Entity\'s kind must be "NODE" or "EDGE"')
    name = _schema_name(on.name, "a label or relationship type")
    return [on.kind, name, *_property_tokens(properties)]


def _index_tokens(index: Any) -> List[TEncodable]:
    """glide-core's tokens for `index`, after the graph name. Types are checked
    here; glide-core checks the names, the properties and the kind."""
    if isinstance(index, GraphIndex):
        index = index.index
    if isinstance(index, RangeIndex):
        return ["RANGE", *_entity_tokens(index.on, index.properties)]
    if isinstance(index, UnsupportedIndex):
        if index.kind == "RANGE" and index.entity_type in ("NODE", "EDGE"):
            raise TypeError("an UnsupportedIndex comes only from list_indices")
        return [
            _schema_name(index.kind, "kind"),
            _schema_name(index.entity_type, "entity_type"),
            _schema_name(index.name, "name"),
            *_property_tokens(index.properties),
        ]
    raise TypeError(
        "index must be a RangeIndex or a listed GraphIndex, "
        f"not {type(index).__name__}"
    )


_INDEX_STATES = {state.value.encode(): state for state in IndexState}


def _graph_index(entry: Any) -> GraphIndex:
    """One listed index: `[kind, entity, name, [property…], status, indexed,
    total, info]`. Raises TypeError, ValueError, AttributeError or KeyError
    for a shape core never sends."""
    kind, entity, name, properties, status, indexed, total, info = entry
    # Looked up as bytes, so an unknown status word isn't decoded.
    state = _INDEX_STATES[status]
    counts = (indexed, total)
    if state is IndexState.UNDER_CONSTRUCTION:
        if not all(type(n) is int for n in counts):
            raise TypeError
    elif counts != (None, None):
        raise TypeError
    names = [p.decode() for p in properties]
    if kind == b"RANGE" and entity in (b"NODE", b"EDGE"):
        index: Union[RangeIndex, UnsupportedIndex] = RangeIndex(
            Entity(entity.decode(), name.decode()), tuple(names)
        )
    else:
        index = UnsupportedIndex(kind.decode(), entity.decode(), name.decode(), names)
    return GraphIndex(index, IndexStatus(state, indexed, total), _decode(*info))


def _list_indices_reply(reply: Any) -> List[GraphIndex]:
    """glide-core's listing: `[format version, [index…]]`, as
    `glide-core/src/graph/ddl.rs` specifies it. A shape core never sends
    raises one `RequestError` that quotes nothing and chains nothing: names
    can be private."""
    try:
        version, entries = reply
        if type(version) is not int:
            raise TypeError
        if version != _GRAPH_REPLY_FORMAT_VERSION:
            raise RequestError(
                f"graph reply format {version}; this client supports "
                f"{_GRAPH_REPLY_FORMAT_VERSION}"
            )
        return [_graph_index(entry) for entry in entries]
    except (_UnknownTag, TypeError, ValueError, AttributeError, KeyError):
        pass
    raise RequestError("malformed graph index listing")


# ---- Constraints -----------------------------------------------------------

_CONSTRAINT_KINDS = ("UNIQUE", "MANDATORY")
_CONSTRAINT_KIND_BYTES = tuple(kind.encode() for kind in _CONSTRAINT_KINDS)


@dataclass(frozen=True)
class Constraint(_FrozenSlots):
    """A unique or mandatory constraint on one or more `properties` of `on`,
    in this order: `Constraint.unique(node("Person"), ["email"])` or
    `Constraint.mandatory(edge("KNOWS"), ["since"])`.

    glide-core checks it when it is created or dropped, before sending: no
    properties, one given twice, or a name it can't write raises
    `RequestError`, by position. A `kind` other than `"UNIQUE"` or
    `"MANDATORY"` raises `TypeError` when the constraint is built.
    `properties` is kept as a tuple, as in `RangeIndex`, so a constraint
    compares by value and is hashable."""

    __slots__ = ("kind", "on", "properties")

    #: `"UNIQUE"` or `"MANDATORY"`.
    kind: str
    #: The label or relationship type.
    on: Entity
    #: The property keys, in order: given as a list or a tuple, kept as a
    #: tuple.
    properties: Union[List[str], Tuple[str, ...]]

    def __post_init__(self) -> None:
        # The value isn't shown: a misplaced name could be private.
        if self.kind not in _CONSTRAINT_KINDS:
            raise TypeError('a Constraint\'s kind must be "UNIQUE" or "MANDATORY"')
        if isinstance(self.properties, list):
            object.__setattr__(self, "properties", tuple(self.properties))

    @classmethod
    def unique(
        cls, on: Entity, properties: Union[List[str], Tuple[str, ...]]
    ) -> "Constraint":
        """No two nodes with the label, or relationships of the type, have the
        same values for all of `properties`. FalkorDB needs a range index on
        the same properties first, and refuses to drop that index while the
        constraint stands."""
        return cls("UNIQUE", on, properties)

    @classmethod
    def mandatory(
        cls, on: Entity, properties: Union[List[str], Tuple[str, ...]]
    ) -> "Constraint":
        """Every node with the label, or relationship of the type, has all of
        `properties`."""
        return cls("MANDATORY", on, properties)


@dataclass(frozen=True)
class UnsupportedConstraint(_FrozenSlots):
    """A listed constraint this client doesn't know: an unknown kind, or one
    on an entity type it doesn't know. Only `list_constraints` returns it;
    dropping it raises glide-core's `RequestError` before sending. A
    hand-built one with kind `"UNIQUE"` or `"MANDATORY"` on `"NODE"` or
    `"EDGE"` raises `TypeError` before sending: build a `Constraint` instead.
    `properties` is kept as a tuple, so a constraint is hashable."""

    __slots__ = ("kind", "entity_type", "name", "properties")

    #: The server's kind name.
    kind: str
    #: `"NODE"`, `"EDGE"`, or the server's word for an entity type this
    #: client doesn't know.
    entity_type: str
    #: The label or relationship type.
    name: str
    #: The properties, kept as a tuple.
    properties: Union[List[str], Tuple[str, ...]]

    def __post_init__(self) -> None:
        if isinstance(self.properties, list):
            object.__setattr__(self, "properties", tuple(self.properties))


class ConstraintStatus(Enum):
    """A constraint's status. A create returns `PENDING`; the listing shows
    `UNDER_CONSTRUCTION` while FalkorDB checks the existing data, then
    `OPERATIONAL` or `FAILED`."""

    #: What every create returns, even one the data will fail or the
    #: re-create of a failed constraint (which stays `FAILED`). The listing
    #: doesn't show it.
    PENDING = "PENDING"
    #: FalkorDB is checking the existing data.
    UNDER_CONSTRUCTION = "UNDER_CONSTRUCTION"
    #: Holds; writes that break it fail.
    OPERATIONAL = "OPERATIONAL"
    #: The existing data breaks it. It stays listed until dropped.
    FAILED = "FAILED"
    #: A status this client doesn't know. The server's text isn't kept:
    #: glide-core's bindings form doesn't carry it (the Rust client's does).
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class GraphConstraint(_FrozenSlots):
    """A listed constraint and its status. It passes to `drop_constraint` as
    is, whatever its status."""

    __slots__ = ("constraint", "status")

    #: The constraint.
    constraint: Union[Constraint, UnsupportedConstraint]
    #: Whether it holds yet.
    status: ConstraintStatus


TConstraint = Union[Constraint, UnsupportedConstraint, GraphConstraint]
"""A constraint `create_constraint` and `drop_constraint` take: a
`Constraint`, or a listed `GraphConstraint` (or its `UnsupportedConstraint`,
which glide-core refuses)."""


def _constraint_tokens(constraint: Any) -> List[TEncodable]:
    """glide-core's tokens for `constraint`, after the graph name. Types are
    checked here; glide-core checks the names, the properties and the kind."""
    if isinstance(constraint, GraphConstraint):
        constraint = constraint.constraint
    if isinstance(constraint, Constraint):
        # Its kind was checked when it was built.
        return [constraint.kind, *_entity_tokens(constraint.on, constraint.properties)]
    if isinstance(constraint, UnsupportedConstraint):
        if constraint.kind in _CONSTRAINT_KINDS and constraint.entity_type in (
            "NODE",
            "EDGE",
        ):
            raise TypeError("an UnsupportedConstraint comes only from list_constraints")
        return [
            _schema_name(constraint.kind, "kind"),
            _schema_name(constraint.entity_type, "entity_type"),
            _schema_name(constraint.name, "name"),
            *_property_tokens(constraint.properties),
        ]
    raise TypeError(
        "constraint must be a Constraint or a listed GraphConstraint, "
        f"not {type(constraint).__name__}"
    )


_CONSTRAINT_STATUSES = {status.value.encode(): status for status in ConstraintStatus}


def _created_constraint_status(reply: Any) -> ConstraintStatus:
    """A create's reply, glide-core's status word. A reply core never sends
    raises a `RequestError` that quotes nothing."""
    try:
        return _CONSTRAINT_STATUSES[reply]
    except (KeyError, TypeError):
        pass
    raise RequestError("malformed graph constraint status")


def _graph_constraint(entry: Any) -> GraphConstraint:
    """One listed constraint: `[kind, entity, name, [property…], status]`.
    Raises TypeError, ValueError, AttributeError or KeyError for a shape core
    never sends."""
    kind, entity, name, properties, status = entry
    # Looked up as bytes, so an unknown status word isn't decoded.
    state = _CONSTRAINT_STATUSES[status]
    names = tuple(p.decode() for p in properties)
    if kind in _CONSTRAINT_KIND_BYTES and entity in (b"NODE", b"EDGE"):
        listed: Union[Constraint, UnsupportedConstraint] = Constraint(
            kind.decode(), Entity(entity.decode(), name.decode()), names
        )
    else:
        listed = UnsupportedConstraint(
            kind.decode(), entity.decode(), name.decode(), names
        )
    return GraphConstraint(listed, state)


def _list_constraints_reply(reply: Any) -> List[GraphConstraint]:
    """glide-core's listing: `[format version, [constraint…]]`, as
    `glide-core/src/graph/ddl.rs` specifies it. A shape core never sends
    raises one `RequestError` that quotes nothing and chains nothing: names
    can be private."""
    try:
        version, entries = reply
        if type(version) is not int:
            raise TypeError
        if version != _GRAPH_REPLY_FORMAT_VERSION:
            raise RequestError(
                f"graph reply format {version}; this client supports "
                f"{_GRAPH_REPLY_FORMAT_VERSION}"
            )
        return [_graph_constraint(entry) for entry in entries]
    except (TypeError, ValueError, AttributeError, KeyError):
        pass
    raise RequestError("malformed graph constraint listing")
