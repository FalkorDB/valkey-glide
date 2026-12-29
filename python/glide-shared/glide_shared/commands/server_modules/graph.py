# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Types and the reply decoder for FalkorDB graph commands, shared by the async
and sync `glide_graph` modules.

glide-core builds every graph server command and decodes FalkorDB's compact
reply into a versioned tagged form, `[1, columns, rows, statistics]`, with each
cell a `[tag, payload]` pair. This module turns that into Python values.
"""

import importlib
from dataclasses import dataclass, fields
from datetime import date, datetime, time, timedelta, timezone
from itertools import islice
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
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
_POINT = 11
_VECTOR_F32 = 12
_DATETIME = 13
_DATE = 14
_TIME = 15
_DURATION = 16

_DAY = 86400
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATE = date(1970, 1, 1)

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


@dataclass(frozen=True)
class Point(_FrozenSlots):
    """A geographic point, in degrees. The server stores each coordinate as a
    32-bit float, so `point({latitude: 32.0705, ...})` reads back as
    32.070499420166016. Points compare by value and are hashable."""

    __slots__ = ("latitude", "longitude")

    #: The latitude, from -90 to 90.
    latitude: float
    #: The longitude, from -180 to 180.
    longitude: float


@dataclass(frozen=True, order=True)
class GraphDuration(_FrozenSlots):
    """A signed duration in whole seconds, exact as the server sent it.

    The server counts months and years from 1970-01-01 when it builds a
    duration, so `duration({months: 1})` arrives as 31 days, the same as
    `duration('P31D')`. `years` to `seconds` split it as falkordb-py does
    (`relativedelta` from 1970-01-01): whole calendar months from the epoch,
    then days, hours, minutes and seconds, each with the duration's sign:
    -86400 seconds is -1 day, and 31 days is 1 month. Durations compare and
    order by `total_seconds`, and are hashable.
    """

    __slots__ = ("total_seconds",)

    #: The duration in seconds, negative for a negative duration.
    total_seconds: int

    def __post_init__(self) -> None:
        # Exact, so that `True` isn't taken for one second.
        if type(self.total_seconds) is not int:
            raise TypeError("total_seconds must be an int")

    @property
    def years(self) -> int:
        """The whole years of the split."""
        return self._split()[0]

    @property
    def months(self) -> int:
        """The months of the split after the years, -11 to 11."""
        return self._split()[1]

    @property
    def days(self) -> int:
        """The days of the split after the months, -30 to 30."""
        return self._split()[2]

    @property
    def hours(self) -> int:
        """The hours of the split after the days, -23 to 23."""
        return self._split()[3]

    @property
    def minutes(self) -> int:
        """The minutes of the split after the hours, -59 to 59."""
        return self._split()[4]

    @property
    def seconds(self) -> int:
        """The seconds of the split after the minutes, -59 to 59."""
        return self._split()[5]

    def to_timedelta(self) -> timedelta:
        """The duration as a `timedelta`, exact. Raises `OverflowError` past
        timedelta's range of 999999999 days."""
        return timedelta(seconds=self.total_seconds)

    def to_relativedelta(self) -> Any:
        """The split as a `dateutil.relativedelta.relativedelta`, as
        falkordb-py returns it. Needs python-dateutil, which this package
        doesn't depend on: it is imported only here."""
        try:
            # importlib, not an import statement, so that mypy needs no
            # dateutil stubs.
            module = importlib.import_module("dateutil.relativedelta")
        except ImportError:
            raise ImportError(
                "GraphDuration.to_relativedelta needs python-dateutil: "
                "pip install python-dateutil"
            ) from None
        years, months, days, hours, minutes, seconds = self._split()
        return module.relativedelta(
            years=years,
            months=months,
            days=days,
            hours=hours,
            minutes=minutes,
            seconds=seconds,
        )

    def _split(self) -> Tuple[int, int, int, int, int, int]:
        """(years, months, days, hours, minutes, seconds), each rounded toward
        zero, so each keeps the duration's sign, as relativedelta's do."""
        months, rest = self._months_and_rest()
        years, months = _trunc_divmod(months, 12)
        days, rest = _trunc_divmod(rest, _DAY)
        hours, rest = _trunc_divmod(rest, 3600)
        minutes, seconds = _trunc_divmod(rest, 60)
        return years, months, days, hours, minutes, seconds

    def _months_and_rest(self) -> Tuple[int, int]:
        """The whole calendar months from 1970-01-01 toward the end of the
        duration, and the seconds left, with the same sign."""
        seconds = self.total_seconds
        year, month = _civil_year_month(seconds // _DAY)
        months = (year - 1970) * 12 + month - 1
        # That month starts at or before the end. relativedelta counts a
        # negative duration's months toward the epoch: a month later, unless
        # the end is that month's first second.
        if seconds < 0 and seconds > _month_start(months):
            months += 1
        return months, seconds - _month_start(months)


def _trunc_divmod(a: int, b: int) -> Tuple[int, int]:
    """`divmod` rounding toward zero, so both parts keep `a`'s sign."""
    q = abs(a) // b
    q = -q if a < 0 else q
    return q, a - q * b


def _month_start(months: int) -> int:
    """The Unix seconds at which month `months` after January 1970 starts."""
    year, month = 1970 + months // 12, months % 12 + 1
    # H. Hinnant's days_from_civil, for any year.
    if month <= 2:
        year -= 1
    era = year // 400
    year_of_era = year - era * 400
    day_of_year = (153 * ((month + 9) % 12) + 2) // 5
    day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
    return (era * 146097 + day_of_era - 719468) * _DAY


def _civil_year_month(days: int) -> Tuple[int, int]:
    """The proleptic Gregorian year and month of a day count since
    1970-01-01, for any year (H. Hinnant's civil_from_days)."""
    days += 719468
    era = days // 146097
    day_of_era = days - era * 146097
    year_of_era = (
        day_of_era - day_of_era // 1460 + day_of_era // 36524 - day_of_era // 146096
    ) // 365
    day_of_year = day_of_era - (
        365 * year_of_era + year_of_era // 4 - year_of_era // 100
    )
    shifted_month = (5 * day_of_year + 2) // 153
    month = shifted_month + 3 if shifted_month < 10 else shifted_month - 9
    return year_of_era + era * 400 + (month <= 2), month


class GraphResult:
    """A query result: column names, rows and statistics.

    Values are `None`, `str`, `int`, `bool`, `float`, `list`, `dict` (a dict
    keeps the server's key order), `Node`, `Edge`, `Path`, `Point`, a vector
    as a `list` of `float`, `datetime.datetime` (in UTC), `datetime.date`,
    `datetime.time` and `GraphDuration`. Every row is converted before the
    query call returns. Iterating a result iterates `rows`. A result is always
    truthy, even with no rows: count rows with `len(result.rows)`.

    A query that returns a value this client version can't decode, such as a
    date or a datetime outside years 1 to 9999, fails when it is called, with a `RequestError` naming
    the row and column by position (from 1). Errors never quote values or
    column names, which can hold user data.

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


_RAN_BUT_UNDECODABLE = (
    "The graph command ran on the server, but its reply could not be decoded"
)


class _OutOfRange(Exception):
    """A datetime or a date outside Python's years 1 to 9999.
    `_decode_query_reply` turns it into the `RequestError` that names the
    cell's position."""

    def __init__(self, what: str) -> None:
        super().__init__()
        self.what = what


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
    leaf = _LEAVES.get(tag)
    if leaf is None:
        raise _UnknownTag(tag)
    return leaf(payload)


def _point(payload: Any) -> Point:
    if type(payload) is not list:
        raise TypeError
    latitude, longitude = payload
    return Point(latitude, longitude)


def _vector(payload: Any) -> List[float]:
    # Core sends a list of floats, each a 32-bit float widened exactly.
    if type(payload) is not list:
        raise TypeError
    return payload


def _datetime(payload: Any) -> datetime:
    try:
        return _EPOCH + timedelta(seconds=_int(payload))
    except OverflowError:
        raise _OutOfRange("a datetime") from None


def _date(payload: Any) -> date:
    # A date off midnight is the day it falls on, as in falkordb-py.
    try:
        return _EPOCH_DATE + timedelta(days=_int(payload) // _DAY)
    except OverflowError:
        raise _OutOfRange("a date") from None


def _time(payload: Any) -> time:
    # Core checks 0 to 86399; checked again here so that no value reaches
    # time() out of range.
    seconds = _int(payload)
    if not 0 <= seconds < _DAY:
        raise ValueError
    hour, rest = divmod(seconds, 3600)
    minute, second = divmod(rest, 60)
    return time(hour, minute, second)


_LEAVES: Dict[int, Callable[[Any], Any]] = {
    _POINT: _point,
    _VECTOR_F32: _vector,
    _DATETIME: _datetime,
    _DATE: _date,
    _TIME: _time,
    # GraphDuration refuses anything but an int.
    _DURATION: GraphDuration,
}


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
    except _OutOfRange as e:
        # Python's dates end at year 9999; the server's don't.
        message = (
            f"{_RAN_BUT_UNDECODABLE} - graph row {row}, column {column}: "
            f"{e.what} outside Python's years 1 to 9999"
        )
    except _UnknownTag as e:
        message = (
            # Core's wording for a reply it can't decode: the query has run,
            # so a write is not undone, whichever tag this client lacks.
            f"{_RAN_BUT_UNDECODABLE} - graph row {row}, column {column}: "
            f"unknown graph value tag {e.tag}"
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
