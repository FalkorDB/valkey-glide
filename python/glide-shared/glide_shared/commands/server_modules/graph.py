# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Types and the reply decoder for FalkorDB graph commands, shared by the async
and sync `glide_graph` modules.

glide-core builds every graph server command and decodes FalkorDB's compact
reply into a versioned tagged form, `[1, columns, rows, statistics]`, with each
cell a `[tag, payload]` pair. This module turns that into Python values.
"""

from dataclasses import dataclass, fields
from itertools import islice
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
    Type,
    TypeVar,
)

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
    of the public API, and free to change."""

    request_type: int
    args: List[TEncodable]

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
    def explain(
        cls,
        graph: TEncodable,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
    ) -> "_GraphRequest":
        """`GRAPH.EXPLAIN graph query`, with its parameters: it takes no
        server timeout."""
        return cls(RequestType.GraphExplain, _request_args(graph, query, params, None))

    @classmethod
    def profile(
        cls,
        graph: TEncodable,
        query: str,
        params: Optional[Mapping[str, Any]] = None,
        server_timeout: Optional[int] = None,
    ) -> "_GraphRequest":
        """`GRAPH.PROFILE graph query`, with glide-core's tokens for the
        options."""
        return cls(
            RequestType.GraphProfile,
            _request_args(graph, query, params, server_timeout),
        )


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


class _PlanNode:
    """Internal: what `Operation` and `ProfiledOperation` share, without
    recursion (their docstrings say why). `_FIELDS` names the fields besides
    `children`, in constructor order."""

    __slots__: Tuple[str, ...] = ()

    _FIELDS: Tuple[str, ...] = ()

    children: Tuple[Any, ...]

    def __init__(self, *values: Any) -> None:
        names = self._FIELDS + ("children",)
        if len(values) != len(names):
            raise TypeError(
                f"{type(self).__name__} takes {len(names)} arguments ({', '.join(names)})"
            )
        for name, value in zip(self._FIELDS, values):
            object.__setattr__(self, name, value)
        object.__setattr__(self, "children", tuple(values[-1]))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def _values(self) -> Tuple[Any, ...]:
        return tuple(getattr(self, name) for name in self._FIELDS)

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        # Walked together: the same fields and as many children at every
        # step means the same shape, so the walks end together.
        stack: List[Tuple[_PlanNode, _PlanNode]] = [(self, other)]  # type: ignore[list-item]
        while stack:
            a, b = stack.pop()
            if a._values() != b._values() or len(a.children) != len(b.children):
                return False
            stack.extend(zip(a.children, b.children))
        return True

    def __repr__(self) -> str:
        values = ", ".join(f"{name}={getattr(self, name)!r}" for name in self._FIELDS)
        return f"{type(self).__name__}({values}, children={len(self.children)})"

    def __copy__(self) -> Any:
        # Immutable, so a shallow copy shares the children.
        return type(self)(*self._values(), self.children)

    def __reduce__(self) -> Tuple[Any, ...]:
        # Also what `copy.deepcopy` uses: the subtree, flat.
        return (_from_flat, (type(self), _to_flat(self)))


_N = TypeVar("_N", bound=_PlanNode)


def _to_flat(root: _PlanNode) -> List[Tuple[Any, ...]]:
    """The subtree as glide-core sends a plan: depth-first, each operation's
    parent index first (`None` for the root), then its fields."""
    out: List[Tuple[Any, ...]] = []
    stack: List[Tuple[_PlanNode, Optional[int]]] = [(root, None)]
    while stack:
        op, parent = stack.pop()
        index = len(out)
        out.append((parent,) + op._values())
        stack.extend((child, index) for child in reversed(op.children))
    return out


def _from_flat(kind: Type[_N], flat: List[Tuple[Any, ...]]) -> _N:
    """Rebuilds what `_to_flat` took apart."""
    return _build(kind, [entry[0] for entry in flat], [entry[1:] for entry in flat])


def _build(
    kind: Type[_N], parents: List[Optional[int]], values: List[Tuple[Any, ...]]
) -> _N:
    """The tree of `kind` operations whose fields are `values` and whose
    parents are `parents` (each an earlier index, `None` for the first), in
    one pass without recursion: from the last operation back, so each one's
    children are built before it, as the tuple it keeps."""
    children: List[List[int]] = [[] for _ in parents]
    for index, parent in enumerate(parents):
        if parent is not None:
            children[parent].append(index)
    built: List[Any] = [None] * len(parents)
    for index in range(len(parents) - 1, -1, -1):
        built[index] = kind(*values[index], [built[c] for c in children[index]])
    return built[0]


class Operation(_PlanNode):
    """One operation of a `Plan`, such as `Conditional Traverse | (a)->(b)`:
    `Operation(name, args, children)`, reached as `glide_graph.Operation`.

    A plan is as deep as its query is nested, up to FalkorDB's 10,000 levels,
    while Python recurses about 1,000 levels deep, so nothing here recurses:
    `==` walks both trees with a list as the stack, `repr` shows the number of
    children rather than the children, and `pickle` and `copy.deepcopy` copy
    the subtree as a flat list. Operations shared between pickled objects
    come back as separate copies.

    Operations are immutable: the fields can't be set or deleted, and
    `children` is a tuple, so a tree can't hold a cycle. They compare by
    value and aren't hashable."""

    __slots__ = ("name", "args", "children")
    _FIELDS = ("name", "args")

    #: The operation, such as `Conditional Traverse`.
    name: str
    #: What it works on, such as `(a)->(b)`, as the server wrote it, or None.
    #: It is kept whole: FalkorDB writes names without backticks, so a `|`
    #: in it can belong to a name.
    args: Optional[str]
    #: The operations it reads from, in the server's order.
    children: Tuple["Operation", ...]

    def __init__(
        self, name: str, args: Optional[str], children: Iterable["Operation"]
    ) -> None:
        super().__init__(name, args, children)


class ProfiledOperation(_PlanNode):
    """One operation of a `Profile`: an `Operation` with what it did,
    `ProfiledOperation(name, args, records_produced, execution_time,
    children)`, reached as `glide_graph.ProfiledOperation`.

    As for `Operation`: nothing recurses (`==`, `repr` with a child count,
    `pickle` and `copy.deepcopy` as a flat list), it is immutable with a
    tuple of children, compares by value and isn't hashable."""

    __slots__ = ("name", "args", "records_produced", "execution_time", "children")
    _FIELDS = ("name", "args", "records_produced", "execution_time")

    #: The operation, such as `Conditional Traverse`.
    name: str
    #: What it works on, as the server wrote it, or None.
    args: Optional[str]
    #: The records it produced.
    records_produced: int
    #: The time it took, in milliseconds, as falkordb-py gives it.
    execution_time: float
    #: The operations it reads from, in the server's order.
    children: Tuple["ProfiledOperation", ...]

    def __init__(
        self,
        name: str,
        args: Optional[str],
        records_produced: int,
        execution_time: float,
        children: Iterable["ProfiledOperation"],
    ) -> None:
        super().__init__(name, args, records_produced, execution_time, children)


def _depth_first(root: _N) -> Iterator[_N]:
    stack = [root]
    while stack:
        op = stack.pop()
        yield op
        stack.extend(reversed(op.children))


class _PlanBase(Generic[_N]):
    """What `Plan` and `Profile` share: the root, the server's lines (a
    tuple), and a walk. They are immutable, compare by value (the operations
    without recursion) and aren't hashable. `repr` gives the number of lines,
    not the lines: a 10,000-level plan's lines hold about 200 MB of
    indentation. `str` gives the lines, the tree indented four spaces per
    level."""

    __slots__ = ("root", "steps")

    #: The first operation, which returns the query's result.
    root: _N
    #: The server's lines, one per operation, with their indentation.
    steps: Tuple[str, ...]

    def __init__(self, root: _N, steps: Iterable[str]) -> None:
        object.__setattr__(self, "root", root)
        object.__setattr__(self, "steps", tuple(steps))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        return self.steps == other.steps and self.root == other.root  # type: ignore[attr-defined]

    def operations(self) -> Iterator[_N]:
        """Every operation, depth-first from the root, children in the
        server's order."""
        return _depth_first(self.root)

    def __str__(self) -> str:
        return "\n".join(self.steps)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(steps={len(self.steps)})"

    def __reduce__(self) -> Tuple[Any, ...]:
        # The root pickles flat (`_PlanNode.__reduce__`).
        return (type(self), (self.root, self.steps))


class Plan(_PlanBase[Operation]):
    """The plan `GRAPH.EXPLAIN` gives for a query, which it doesn't run:
    `Plan(root, steps)`, a tree of `Operation`s.

    Built by `glide_graph.explain`."""

    __slots__ = ()


class Profile(_PlanBase[ProfiledOperation]):
    """What `GRAPH.PROFILE` reports after running a query: `Profile(root,
    steps)`, its plan as a tree of `ProfiledOperation`s, with the records
    each operation produced and the time it took.

    Built by `glide_graph.profile`."""

    __slots__ = ()


def _text(value: Any) -> str:
    # Anything but bytes fails: AttributeError.
    return value.decode()


def _operation(entry: Any) -> Tuple[Any, Tuple[Any, ...]]:
    parent, name, args = entry
    return parent, (_text(name), None if args is None else _text(args))


def _profiled_operation(entry: Any) -> Tuple[Any, Tuple[Any, ...]]:
    parent, name, args, records, time = entry
    # Exact, so that `True` isn't taken for a count.
    if type(records) is not int or type(time) is not float:
        raise TypeError
    return parent, (_text(name), None if args is None else _text(args), records, time)


def _plan_tree(
    reply: Any,
    kind: Type[_N],
    operation: Callable[[Any], Tuple[Any, Tuple[Any, ...]]],
) -> Tuple[_N, List[str]]:
    """The root and the lines of glide-core's flat plan,
    `[format version, operations, steps]`, as
    `glide-core/src/graph/plan.rs` specifies it: each operation
    `[parent, …]`, depth-first, `parent` the index of an earlier operation or
    nil for the first. The tree is built from the indexes, without recursion.
    A shape core never sends raises one `RequestError` that quotes nothing
    and chains nothing: names and arguments come from the query."""
    try:
        version, entries, lines = reply
        if type(version) is not int:
            raise TypeError
        if version != _GRAPH_REPLY_FORMAT_VERSION:
            raise RequestError(
                f"graph reply format {version}; this client supports "
                f"{_GRAPH_REPLY_FORMAT_VERSION}"
            )
        parents: List[Optional[int]] = []
        values: List[Tuple[Any, ...]] = []
        for parent, fields_ in map(operation, entries):
            if not parents:
                if parent is not None:
                    raise ValueError
            # Exact, so that `True` isn't taken for 1; earlier, so a cycle
            # can't be made.
            elif type(parent) is not int or not 0 <= parent < len(parents):
                raise ValueError
            parents.append(parent)
            values.append(fields_)
        if not parents:
            raise ValueError
        return _build(kind, parents, values), [_text(line) for line in lines]
    except (TypeError, ValueError, AttributeError):
        pass
    raise RequestError("malformed graph plan")


def _plan_reply(reply: Any) -> Plan:
    """glide-core's flat `GRAPH.EXPLAIN` plan as a `Plan`."""
    return Plan(*_plan_tree(reply, Operation, _operation))


def _profile_reply(reply: Any) -> Profile:
    """glide-core's flat `GRAPH.PROFILE` plan as a `Profile`."""
    return Profile(*_plan_tree(reply, ProfiledOperation, _profiled_operation))
