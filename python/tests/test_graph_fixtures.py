# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Decodes glide-core's shared graph reply fixtures with the Python converter,
so it can't drift from core's tagged form or from the other bindings."""

import copy
import dataclasses
import json
import math
import pickle
import sys
import types
from datetime import date, datetime, time, timedelta, timezone
from enum import IntEnum
from pathlib import Path
from typing import Any

import pytest
from glide_shared.commands.server_modules.graph import (
    Edge,
    GraphDuration,
    GraphResult,
    Node,
)
from glide_shared.commands.server_modules.graph import Path as GraphPath
from glide_shared.commands.server_modules.graph import (
    Point,
    _decode_query_reply,
    _GraphRequest,
    _month_start,
)
from glide_shared.exceptions import RequestError
from glide_shared.request_type import RequestType

FIXTURES = (
    Path(__file__).resolve().parents[2] / "glide-core" / "tests" / "graph_fixtures"
)


def _load_fixtures() -> dict:
    # Every fixture file, so one added for a new value type reaches this decoder
    # without a change here.
    files = sorted(FIXTURES.glob("*.json"))
    assert files, f"no graph fixtures in {FIXTURES}"
    merged: dict = {"cases": [], "tagged_errors": []}
    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))
        for key in merged:
            merged[key] += [
                {**case, "name": f"{path.stem}/{case['name']}"}
                for case in data.get(key, [])
            ]
    return merged


CASES = _load_fixtures()


def to_python(typed: Any) -> Any:
    """A fixture value as the FFI hands it to Python: bulk strings as bytes,
    maps as dicts."""
    ((kind, value),) = typed.items()
    if kind == "nil":
        return None
    if kind == "bulk":
        return value.encode()
    if kind == "double":
        # A non-finite double is "inf", "-inf" or "nan", which float() reads.
        return float(value)
    if kind in ("int", "bool", "simple"):
        return value
    if kind == "array":
        return [to_python(v) for v in value]
    if kind == "map":
        return {to_python(k): to_python(v) for k, v in value}
    raise AssertionError(f"unknown typed value kind {kind}")


def same_node(actual: Any, expected: dict) -> bool:
    return (
        isinstance(actual, Node)
        and same(actual.id, expected["id"])
        and same(actual.labels, expected["labels"])
        and same(actual.properties, expected["properties"])
    )


def same_edge(actual: Any, expected: dict) -> bool:
    return (
        isinstance(actual, Edge)
        and same(actual.id, expected["id"])
        and same(actual.relationship_type, expected["type"])
        and same(actual.source, expected["source"])
        and same(actual.destination, expected["destination"])
        and same(actual.properties, expected["properties"])
    )


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# The expected seconds of a temporal value, as the Python value it decodes to.
_TEMPORAL = {
    "datetime": lambda s: _EPOCH + timedelta(seconds=s),
    "date": lambda s: date(1970, 1, 1) + timedelta(days=s // 86400),
    "time": lambda s: time(s // 3600, s % 3600 // 60, s % 60),
    "duration": GraphDuration,
}

# Fixture cases this binding fails on purpose: Python's dates end at year 9999.
_PAST_PYTHON_DATES = {"query_point_vector_temporal/far_dates"}


# The kinds of value `expected` writes as {kind: value}.
_TAGGED = ("node", "edge", "path", "point", "vector_f32", *_TEMPORAL)


def same_tagged(actual: Any, kind: str, value: Any) -> bool:
    if kind == "node":
        return same_node(actual, value)
    if kind == "edge":
        return same_edge(actual, value)
    if kind == "path":
        return (
            isinstance(actual, GraphPath)
            and len(actual.nodes) == len(value["nodes"])
            and len(actual.edges) == len(value["edges"])
            and all(same_node(a, e) for a, e in zip(actual.nodes, value["nodes"]))
            and all(same_edge(a, e) for a, e in zip(actual.edges, value["edges"]))
        )
    if kind == "point":
        return (
            type(actual) is Point
            and same(actual.latitude, value["latitude"])
            and same(actual.longitude, value["longitude"])
        )
    if kind == "vector_f32":
        return same(actual, value)
    want = _TEMPORAL[kind](value)
    # A datetime is in UTC; == alone would match any time zone.
    return (
        type(actual) is type(want)
        and actual == want
        and getattr(actual, "tzinfo", None) is getattr(want, "tzinfo", None)
    )


def same(actual: Any, expected: Any) -> bool:
    """Equal values of the same types: 1 and 1.0 and True differ here, and so
    do 0.0 and -0.0. An expected non-finite double is {"double": "inf"} (or
    "-inf", "nan"); an entity is {"node": …}, {"edge": …} or {"path": …}; a
    point, a vector and a temporal value are {"point": …}, {"vector_f32": …},
    {"datetime": seconds} and so on (see the fixtures' README)."""
    if (
        isinstance(expected, dict)
        and len(expected) == 1
        and not isinstance(actual, dict)
    ):
        ((kind, value),) = expected.items()
        if kind in _TAGGED:
            return same_tagged(actual, kind, value)
    if isinstance(expected, dict) and set(expected) == {"double"}:
        expected = float(expected["double"])
        if math.isnan(expected):
            return isinstance(actual, float) and math.isnan(actual)
    if type(actual) is not type(expected):
        return False
    if isinstance(actual, list):
        return len(actual) == len(expected) and all(
            same(a, e) for a, e in zip(actual, expected)
        )
    if isinstance(actual, dict):
        # The expected JSON doesn't keep key order; the test below checks it.
        return set(actual) == set(expected) and all(
            same(actual[k], expected[k]) for k in actual
        )
    if isinstance(actual, float):
        return actual == expected and math.copysign(1, actual) == math.copysign(
            1, expected
        )
    return actual == expected


@pytest.mark.parametrize(
    "case",
    [c for c in CASES["cases"] if c["name"] not in _PAST_PYTHON_DATES],
    ids=lambda c: c["name"],
)
def test_graph_fixture_decodes_to_its_expected_value(case):
    result = _decode_query_reply(to_python(case["tagged"]))
    expected = case["expected"]
    assert result.columns == expected["columns"]
    assert same(result.rows, expected["rows"]), result.rows
    assert same(list(result), expected["rows"])
    assert same(
        result.as_dicts(),
        [dict(zip(expected["columns"], row)) for row in expected["rows"]],
    )
    stats = expected.get("statistics")
    if stats:
        # Every key the case lists, by its name in the tagged form.
        for key, value in stats.items():
            assert getattr(result.statistics, key) == value, key
            assert type(getattr(result.statistics, key)) is type(value), key
        assert all(isinstance(line, str) for line in result.statistics.lines)


def test_graph_date_past_year_9999_fails_naming_its_position():
    # FalkorDB keeps date('99999-01-01'); Python's date can't hold it. The
    # error says the query ran and never quotes the value.
    (case,) = [c for c in CASES["cases"] if c["name"] in _PAST_PYTHON_DATES]
    with pytest.raises(RequestError) as raised:
        _decode_query_reply(to_python(case["tagged"]))
    assert str(raised.value) == (
        "The graph command ran on the server, but its reply could not be decoded"
        " - graph row 1, column 1: a date outside Python's years 1 to 9999"
    )
    assert raised.value.__context__ is None


@pytest.mark.parametrize(
    "cell, what",
    [
        pytest.param([13, 253402300800], "a datetime", id="datetime-year-10000"),
        pytest.param([13, -62135596801], "a datetime", id="datetime-before-year-1"),
        pytest.param([13, -(2**63)], "a datetime", id="datetime-i64-min"),
        pytest.param([14, 253402300800], "a date", id="date-year-10000"),
        pytest.param([14, -62135596801], "a date", id="date-before-year-1"),
        pytest.param([14, 2**63 - 1], "a date", id="date-i64-max"),
    ],
)
def test_graph_temporal_value_past_python_years_fails(cell, what):
    with pytest.raises(RequestError, match=f"column 1: {what} outside Python's years"):
        _decode_query_reply([1, [b"c"], [[cell]], statistics()])


@pytest.mark.parametrize(
    "cell, expected",
    [
        pytest.param(
            [13, 253402300799],
            datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
            id="datetime-last-second",
        ),
        pytest.param(
            [13, -62135596800],
            datetime(1, 1, 1, tzinfo=timezone.utc),
            id="datetime-first-second",
        ),
        pytest.param([14, -1], date(1969, 12, 31), id="date-off-midnight-before-1970"),
        pytest.param([14, -62135596800], date(1, 1, 1), id="date-first-day"),
        pytest.param([15, 0], time(0, 0, 0), id="time-midnight"),
        pytest.param([15, 86399], time(23, 59, 59), id="time-last-second"),
        pytest.param([12, []], [], id="vector-empty"),
    ],
)
def test_graph_point_vector_temporal_edges_decode(cell, expected):
    ((value,),) = _decode_query_reply([1, [b"c"], [[cell]], statistics()]).rows
    assert value == expected
    assert type(value) is type(expected)
    assert getattr(value, "tzinfo", None) is getattr(expected, "tzinfo", None)


@pytest.mark.parametrize(
    "cell",
    [
        pytest.param([11, [1.0]], id="point-one-coordinate"),
        pytest.param([11, (1.0, 2.0)], id="point-not-a-list"),
        pytest.param([12, (1.0,)], id="vector-not-a-list"),
        pytest.param([13, True], id="datetime-a-bool"),
        pytest.param([14, 1.0], id="date-a-float"),
        pytest.param([15, True], id="time-a-bool"),
        pytest.param([15, 86400], id="time-past-a-day"),
        pytest.param([15, -1], id="time-negative"),
        pytest.param([15, 2**63 - 1], id="time-i64-max"),
        pytest.param([15, -(2**63)], id="time-i64-min"),
        pytest.param([16, b"1"], id="duration-bytes"),
    ],
)
def test_graph_malformed_point_vector_temporal_is_one_request_error(cell):
    with pytest.raises(RequestError, match="^malformed graph reply$"):
        _decode_query_reply([1, [b"c"], [[cell]], statistics()])


# (seconds, (years, months, days, hours, minutes, seconds)): falkordb-py's
# relativedelta(datetime.fromtimestamp(s, timezone.utc), epoch), python-dateutil 2.9.
_SPLITS = [
    (0, (0, 0, 0, 0, 0, 0)),
    (-1, (0, 0, 0, 0, 0, -1)),
    (-86400, (0, 0, -1, 0, 0, 0)),
    (3661, (0, 0, 0, 1, 1, 1)),
    (2678400, (0, 1, 0, 0, 0, 0)),  # P1M and P31D arrive alike
    (2592000, (0, 0, 30, 0, 0, 0)),  # P30D stays days
    (5097600, (0, 2, 0, 0, 0, 0)),  # February 1970 has 28 days
    (31536000, (1, 0, 0, 0, 0, 0)),
    (1577874030, (50, 0, 0, 10, 20, 30)),
    (-2678400, (0, -1, 0, 0, 0, 0)),  # December 1969 has 31 days
    (-2678401, (0, -1, 0, 0, 0, -1)),
    (-2592000, (0, 0, -30, 0, 0, 0)),
    (-31536000, (-1, 0, 0, 0, 0, 0)),
    (-2208988800, (-70, 0, 0, 0, 0, 0)),
    (-2208988801, (-70, 0, 0, 0, 0, -1)),
]


@pytest.mark.parametrize("seconds, parts", _SPLITS, ids=[str(s) for s, _ in _SPLITS])
def test_graph_duration_splits_as_falkordb_py_does(seconds, parts):
    d = GraphDuration(seconds)
    assert (d.years, d.months, d.days, d.hours, d.minutes, d.seconds) == parts


@pytest.mark.parametrize("seconds", [-(2**63), 2**63 - 1], ids=["i64-min", "i64-max"])
def test_graph_extreme_duration_splits_and_adds_back_up(seconds):
    # Past datetime's range: the split is integer arithmetic.
    d = GraphDuration(seconds)
    rest = ((d.days * 24 + d.hours) * 60 + d.minutes) * 60 + d.seconds
    assert abs(d.months) <= 11 and abs(d.days) <= 30
    months = d.years * 12 + d.months
    assert _month_start(months) + rest == seconds


def test_graph_duration_converts_to_timedelta_exactly():
    assert GraphDuration(-86401).to_timedelta() == timedelta(days=-1, seconds=-1)


def test_graph_duration_past_timedelta_range_raises_overflow():
    with pytest.raises(OverflowError):
        GraphDuration(2**63 - 1).to_timedelta()


# 1971-03-04T04:05:06: every part of the split differs.
_ONE_TO_SIX = 36907506


def test_graph_duration_passes_its_split_to_relativedelta(monkeypatch):
    # python-dateutil isn't a dependency: a stand-in module records the call.
    module = types.ModuleType("dateutil.relativedelta")
    module.relativedelta = lambda **parts: parts  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "dateutil", types.ModuleType("dateutil"))
    monkeypatch.setitem(sys.modules, "dateutil.relativedelta", module)
    assert GraphDuration(_ONE_TO_SIX).to_relativedelta() == {
        "years": 1,
        "months": 2,
        "days": 3,
        "hours": 4,
        "minutes": 5,
        "seconds": 6,
    }


@pytest.mark.parametrize("seconds", [_ONE_TO_SIX, -2678401], ids=["1-to-6", "negative"])
def test_graph_duration_relativedelta_matches_falkordb_py(seconds):
    relativedelta = pytest.importorskip("dateutil.relativedelta").relativedelta
    epoch = datetime.fromtimestamp(0, timezone.utc)
    falkordb_py = relativedelta(datetime.fromtimestamp(seconds, timezone.utc), epoch)
    assert GraphDuration(seconds).to_relativedelta() == falkordb_py


def test_graph_duration_without_dateutil_says_how_to_install_it(monkeypatch):
    # None in sys.modules makes the import fail.
    monkeypatch.setitem(sys.modules, "dateutil.relativedelta", None)
    with pytest.raises(ImportError, match="pip install python-dateutil"):
        GraphDuration(1).to_relativedelta()


def test_graph_point_and_duration_hash_by_value():
    assert hash(Point(1.5, -2.25)) == hash(Point(1.5, -2.25))
    assert len({GraphDuration(60), GraphDuration(60)}) == 1


def test_graph_durations_order_by_total_seconds():
    assert GraphDuration(-1) < GraphDuration(0) < GraphDuration(2678400)
    assert sorted([GraphDuration(5), GraphDuration(-5)]) == [
        GraphDuration(-5),
        GraphDuration(5),
    ]


@pytest.mark.parametrize("seconds", [True, 1.0, "1"], ids=["bool", "float", "str"])
def test_graph_duration_refuses_anything_but_an_int(seconds):
    with pytest.raises(TypeError, match="total_seconds must be an int"):
        GraphDuration(seconds)


@pytest.mark.parametrize("case", CASES["tagged_errors"], ids=lambda c: c["name"])
def test_graph_fixture_tagged_error(case):
    with pytest.raises(RequestError, match=case["error"]):
        _decode_query_reply(to_python(case["tagged"]))


def test_graph_maps_keep_the_server_key_order():
    # RETURN {b: 1, a: 'c', ...}: the server and core keep insertion order.
    (case,) = [c for c in CASES["cases"] if c["name"].endswith("/collections")]
    m = _decode_query_reply(to_python(case["tagged"])).rows[0][2]
    assert list(m) == ["b", "a", "n"]


def test_graph_properties_keep_the_graph_key_order():
    # Keys z, a, q were created in that order, before node B set a, q, z.
    (case,) = [
        c for c in CASES["cases"] if c["name"].endswith("/properties_in_key_order")
    ]
    node = _decode_query_reply(to_python(case["tagged"])).rows[0][0]
    assert list(node.properties) == ["z", "a", "q"]


def _path() -> GraphPath:
    (case,) = [c for c in CASES["cases"] if c["name"].endswith("entities/path")]
    return _decode_query_reply(to_python(case["tagged"])).rows[0][0]


def test_graph_path_segments_pair_each_edge_with_its_nodes():
    path = _path()
    assert list(path.segments()) == [(path.nodes[0], path.edges[0], path.nodes[1])]


def test_graph_entities_compare_by_value_and_are_frozen():
    assert _path() == _path()
    assert Point(1.5, -2.25) == Point(1.5, -2.25)
    assert GraphDuration(-1) == GraphDuration(-1)
    node = _path().nodes[0]
    for value, field in [
        (node, "id"),
        (Point(1.5, -2.25), "latitude"),
        (GraphDuration(-1), "total_seconds"),
    ]:
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(value, field, 5)
        assert not hasattr(value, "__dict__")


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, pickle.loads])
def test_graph_entities_copy_and_pickle(clone):
    path = _path()
    for value in [
        path,
        path.nodes[0],
        path.edges[0],
        Point(1.5, -2.25),
        GraphDuration(-1),
    ]:
        arg = pickle.dumps(value) if clone is pickle.loads else value
        assert clone(arg) == value


@dataclasses.dataclass(frozen=True)
class _TaggedNode(Node):
    tag: str = ""


@dataclasses.dataclass(frozen=True)
class _SlottedNode(Node):
    __slots__ = ("tag",)
    tag: str


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, pickle.loads])
@pytest.mark.parametrize("cls", [_TaggedNode, _SlottedNode], ids=["dict", "slots"])
def test_graph_entity_subclass_copy_and_pickle_keep_every_field(clone, cls):
    node = cls(1, ["L"], {"a": 1}, "t")
    arg = pickle.dumps(node) if clone is pickle.loads else node
    assert clone(arg) == node


def test_graph_one_node_path_is_truthy():
    path = GraphPath([_path().nodes[0]], [])
    assert path
    assert list(path.segments()) == []


def _node_cell(node_id: Any) -> list:
    return [8, [node_id, [b"A"], {}]]


@pytest.mark.parametrize(
    "cell",
    [
        pytest.param(_node_cell(True), id="node-id-a-bool"),
        pytest.param([8, [0, [b"A"]]], id="node-missing-properties"),
        pytest.param([7, [0, b"R", 0, 1]], id="edge-missing-properties"),
        pytest.param([7, [0, b"R", False, 1, {}]], id="edge-source-a-bool"),
        pytest.param([9, [[[7, [0, b"R", 0, 1, {}]]], []]], id="path-edge-as-node"),
        pytest.param([9, [[_node_cell(0)], [_node_cell(1)]]], id="path-node-as-edge"),
        # A well-formed node, but tagged as an edge: only the tag check fails it.
        pytest.param([9, [[[7, [0, [b"A"], {}]]], []]], id="path-node-tagged-edge"),
    ],
)
def test_graph_malformed_entity_is_one_request_error(cell):
    with pytest.raises(RequestError, match="^malformed graph reply$"):
        _decode_query_reply([1, [b"c"], [[cell]], statistics()])


def statistics(**values: Any) -> dict:
    """A statistics map as core sends it: every key, with its type."""
    raw: dict = {key.encode(): 0 for key in _COUNTER_NAMES}
    raw[b"cached_execution"] = False
    raw[b"internal_execution_time"] = 0.0
    raw[b"lines"] = []
    raw.update({key.encode(): value for key, value in values.items()})
    return raw


_COUNTER_NAMES = (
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


def test_graph_rows_are_converted_in_place_when_decoded():
    # Each row is converted where it sits in the reply, and the result holds
    # only the converted values: no undecoded reply, one state.
    raw_rows = [[[3, 1], [2, b"a"]], [[6, [[5, 0.5]]], [10, {b"k": [1, None]}]]]
    result = _decode_query_reply([1, [b"x", b"y"], raw_rows, statistics()])
    assert result.rows is raw_rows
    assert raw_rows == [[1, "a"], [[0.5], {"k": None}]]
    assert list(result) == raw_rows
    assert GraphResult.__slots__ == ("columns", "rows", "statistics")


def test_graph_unknown_tag_fails_the_call_naming_its_position():
    # The error comes from the query call, not from reading the rows later,
    # and says, as core's does, that the query ran.
    with pytest.raises(RequestError) as raised:
        _decode_query_reply(
            [1, [b"user_secret_column"], [[[3, 1]], [[99, None]]], statistics()]
        )
    assert str(raised.value) == (
        "The graph command ran on the server, but its reply could not be decoded"
        " - graph row 2, column 1: unknown graph value tag 99"
    )


def test_graph_result_is_truthy_without_rows():
    # A write that returned no rows still changed the graph.
    result = _decode_query_reply([1, [], [], statistics(nodes_created=2)])
    assert result
    assert len(result.rows) == 0
    with pytest.raises(TypeError):
        len(result)  # type: ignore[arg-type]
    assert repr(result) == "GraphResult(columns=[], rows=0)"


@pytest.mark.parametrize(
    "reply",
    [
        # One case per way decoding can raise: each exception type the decoder
        # catches, and a tag that isn't an integer.
        pytest.param(None, id="not-a-list"),
        pytest.param(
            [1, [b"c"], [[[2, b"user_secret\xff"]]], statistics()],
            id="string-not-utf8",
        ),
        pytest.param([1, ["user_secret"], [], statistics()], id="column-not-bytes"),
        pytest.param(
            [
                1,
                [],
                [],
                {k: v for k, v in statistics().items() if k != b"nodes_created"},
            ],
            id="statistics-key-missing",
        ),
        # Not echoed as an unknown tag.
        pytest.param(
            [1, [b"c"], [[[b"user_secret", None]]], statistics()],
            id="tag-not-integer",
        ),
    ],
)
def test_graph_malformed_reply_is_one_request_error(reply):
    with pytest.raises(RequestError) as raised:
        _decode_query_reply(reply)
    assert str(raised.value) == "malformed graph reply"
    assert raised.value.__context__ is None
    assert raised.value.__cause__ is None


def test_graph_statistics_read_as_core_sends_them():
    raw = statistics(
        nodes_created=2,
        cached_execution=True,
        internal_execution_time=0.25,
        lines=[b"Nodes created: 2"],
    )
    # A key this client doesn't know is ignored.
    raw[b"a_later_key"] = 7
    stats = _decode_query_reply([1, [], [], raw]).statistics
    assert stats.nodes_created == 2
    assert stats.labels_added == 0
    assert stats.cached_execution is True
    assert stats.internal_execution_time == 0.25
    assert stats.lines == ["Nodes created: 2"]


def test_graph_request_builds_queries_and_cannot_become_a_non_graph_request():
    query = _GraphRequest.query(b"g", "RETURN 1")
    assert (query.request_type, query.args) == (
        RequestType.GraphQuery,
        [b"g", "RETURN 1"],
    )
    ro = _GraphRequest.ro_query("g", "RETURN 1")
    assert (ro.request_type, ro.args) == (RequestType.GraphRoQuery, ["g", "RETURN 1"])
    with pytest.raises(ValueError, match="not a graph request type"):
        dataclasses.replace(query, request_type=RequestType.FlushAll)
    with pytest.raises(dataclasses.FrozenInstanceError):
        query.request_type = RequestType.FlushAll  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        query.args = ["g", "RETURN 2"]  # type: ignore[misc]


_GRAPH_REQUEST_TYPES = sorted(
    name for name in vars(RequestType) if name.startswith("Graph")
)


@pytest.mark.parametrize("name", _GRAPH_REQUEST_TYPES, ids=_GRAPH_REQUEST_TYPES)
def test_graph_request_accepts_every_graph_request_type(name):
    request = _GraphRequest(getattr(RequestType, name), [])
    assert request.request_type == getattr(RequestType, name)


def test_graph_request_accepts_a_graph_request_type_added_later(monkeypatch):
    # A later branch's Graph* type, by an unused number, so the check reads the
    # name instead of listing today's types.
    future, name = 99998, RequestType.Name
    monkeypatch.setattr(
        RequestType, "Name", lambda v: "GraphFuture" if v == future else name(v)
    )
    assert _GraphRequest(future, []).request_type == future


@pytest.mark.parametrize(
    "request_type",
    [RequestType.FlushAll, RequestType.LatencyGraph, 99999, None],
    ids=["non-graph", "graph-not-a-prefix", "unknown-number", "not-an-int"],
)
def test_graph_request_refuses_a_non_graph_request_type(request_type):
    with pytest.raises(ValueError, match="not a graph request type"):
        _GraphRequest(request_type, [])


def test_graph_format_version_must_be_the_integer_one():
    for version in (True, 1.0, b"1"):
        with pytest.raises(RequestError, match="^malformed graph reply$"):
            _decode_query_reply([version, [], [], statistics()])
    with pytest.raises(RequestError, match="graph reply format 2;"):
        _decode_query_reply([2, [], [], statistics()])


def test_graph_non_integer_format_version_is_not_echoed():
    for version in (b"user_secret_value", [b"user_secret_value"], "user_secret_value"):
        with pytest.raises(RequestError) as raised:
            _decode_query_reply([version, [], [], statistics()])
        assert "user_secret_value" not in str(raised.value)


def test_graph_request_writes_options_as_core_tokens():
    request = _GraphRequest.query(
        "g",
        "RETURN $a",
        params={
            "n": None,
            "t": True,
            "f": False,
            "i": -42,
            "d": 1.0,
            "s": "x",
            "l": [1, ("a", None)],
            "m": {"k": {"z": 0.5}},
        },
        server_timeout=1500,
    )
    assert request.request_type == RequestType.GraphQuery
    assert request.args == [
        "g",
        "RETURN $a",
        "TIMEOUT", "1500",
        "PARAM", b"n", "N",
        "PARAM", b"t", "B", "1",
        "PARAM", b"f", "B", "0",
        "PARAM", b"i", "I", "-42",
        "PARAM", b"d", "D", "1.0",
        "PARAM", b"s", "S", b"x",
        "PARAM", b"l", "L", "2", "I", "1", "L", "2", "S", b"a", "N",
        "PARAM", b"m", "M", "1", b"k", "M", "1", b"z", "D", "0.5",
    ]  # fmt: skip
    ro = _GraphRequest.ro_query("g", "RETURN 1", params={})
    assert (ro.request_type, ro.args) == (RequestType.GraphRoQuery, ["g", "RETURN 1"])
    ro = _GraphRequest.ro_query("g", "RETURN $a", params={"a": 1}, server_timeout=5)
    assert ro.args == ["g", "RETURN $a", "TIMEOUT", "5", "PARAM", b"a", "I", "1"]


def test_graph_request_writes_doubles_in_their_round_trip_form():
    for value in (0.1, 1e300, -0.0, 5e-324, math.inf, math.nan):
        args = _GraphRequest.query("g", "RETURN $d", params={"d": value}).args
        assert args[-1] == repr(value)


def test_graph_request_encodes_subclasses_by_value():
    class Level(IntEnum):
        HIGH = 3

    class Shown(float):
        def __repr__(self) -> str:
            return "bad"

    class Ms(int):
        def __str__(self) -> str:
            return "bad"

        def __int__(self) -> int:
            return 99

    class Text(str):
        def __str__(self) -> str:
            return "bad"

    args = _GraphRequest.query(
        "g",
        "RETURN 1",
        params={"e": Level.HIGH, "m": Ms(9), "f": Shown(1.5), "t": Text("x")},
        server_timeout=Ms(7),
    ).args
    assert args == ["g", "RETURN 1", "TIMEOUT", "7", "PARAM", b"e", "I", "3", "PARAM", b"m", "I", "9",
                    "PARAM", b"f", "D", "1.5", "PARAM", b"t", "S", b"x"]  # fmt: skip


def test_graph_request_refuses_huge_ints_as_core_would():
    for params, timeout in [({"x": 10**5000}, None), (None, 10**5000)]:
        with pytest.raises(RequestError, match="outside the 64-bit range") as info:
            _GraphRequest.query("g", "RETURN 1", params=params, server_timeout=timeout)
        assert info.value.__cause__ is None and info.value.__suppress_context__


def test_graph_request_counts_what_it_writes():
    class WrongLen(dict):
        def __len__(self) -> int:
            return 2

    args = _GraphRequest.query(
        "g", "RETURN 1", params={"a": WrongLen(x=1), "b": "s"}
    ).args
    assert args[2:] == [
        "PARAM",
        b"a",
        "M",
        "1",
        b"x",
        "I",
        "1",
        "PARAM",
        b"b",
        "S",
        b"s",
    ]


def test_graph_request_refuses_invalid_utf8_without_the_text():
    secret = "secret-value-7f3a\ud800"
    for params, what in [
        ({"p": secret}, "a str"),
        ({"p": {secret: 1}}, "a map key"),
        ({secret: 1}, "the name"),
    ]:
        with pytest.raises(TypeError) as info:
            _GraphRequest.query("g", "RETURN 1", params=params)
        assert str(info.value) == f"graph parameter 1: {what} must be valid UTF-8"
        # Nothing chained: a UnicodeEncodeError would hold the text.
        assert info.value.__cause__ is None and info.value.__context__ is None


def test_graph_request_refuses_types_it_cannot_encode_without_the_value():
    secret = "secret-value-7f3a"
    for params, expected in [
        ({"p": b"secret-value-7f3a"}, "graph parameter 1: bytes can't be sent"),
        ({"a": 1, "p": {secret}}, "graph parameter 2: set can't be sent"),
        ({"p": [object()]}, "graph parameter 1: object can't be sent"),
        ({1: secret}, "graph parameter 1: the name must be a str, got int"),
        ({"p": {2: secret}}, "graph parameter 1: a map key must be a str, got int"),
        ([("p", secret)], "params must be a mapping"),
    ]:
        with pytest.raises(TypeError) as info:
            _GraphRequest.query("g", "RETURN 1", params=params)  # type: ignore[arg-type]
        assert expected in str(info.value)
        assert secret not in str(info.value)


def test_graph_request_checks_the_server_timeout_type_only():
    for bad in (True, 1.5, "100"):
        with pytest.raises(TypeError, match="server_timeout must be an int"):
            _GraphRequest.query("g", "RETURN 1", server_timeout=bad)  # type: ignore[arg-type]
    # Range checks are glide-core's: these are sent, and core refuses them.
    for value in (0, -1, 2**70):
        args = _GraphRequest.query("g", "RETURN 1", server_timeout=value).args
        assert args[2:] == ["TIMEOUT", str(value)]


def test_graph_request_leaves_nesting_to_core_and_stops_runaway_recursion():
    value: Any = None
    for _ in range(101):  # one level past core's limit: core refuses it
        value = [value]
    args = _GraphRequest.query("g", "RETURN $p", params={"p": value}).args
    assert args.count("L") == 101
    with pytest.raises(RequestError, match="parameter 1: .*nested more than 100"):
        _GraphRequest.query("g", "RETURN $p", params={"p": [value]})
    looped: list = []
    looped.append(looped)
    with pytest.raises(RequestError, match="^parameter 1: .*nested more than 100"):
        _GraphRequest.query("g", "RETURN $p", params={"p": looped})
