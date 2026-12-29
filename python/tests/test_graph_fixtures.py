# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Decodes glide-core's shared graph reply fixtures with the Python converter,
so it can't drift from core's tagged form or from the other bindings."""

import copy
import dataclasses
import json
import math
import pickle
from enum import IntEnum
from pathlib import Path
from typing import Any

import pytest
from glide_shared.commands.server_modules.graph import (
    Constraint,
    ConstraintStatus,
    Edge,
    Entity,
    GraphConstraint,
    GraphIndex,
    GraphResult,
    IndexState,
    IndexStatus,
    Node,
)
from glide_shared.commands.server_modules.graph import Path as GraphPath
from glide_shared.commands.server_modules.graph import (
    RangeIndex,
    UnsupportedConstraint,
    UnsupportedIndex,
    _created_constraint_status,
    _decode_query_reply,
    _GraphRequest,
    _list_constraints_reply,
    _list_indices_reply,
    edge,
    node,
)
from glide_shared.exceptions import RequestError
from glide_shared.request_type import RequestType

FIXTURES = (
    Path(__file__).resolve().parents[2] / "glide-core" / "tests" / "graph_fixtures"
)


def _load_fixtures() -> dict:
    # Every query fixture file, so one added for a new value type reaches this
    # decoder without a change here.
    files = sorted(FIXTURES.glob("query_*.json"))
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


def same(actual: Any, expected: Any) -> bool:
    """Equal values of the same types: 1 and 1.0 and True differ here. An
    expected non-finite double is {"double": "inf"} (or "-inf", "nan"),
    and an entity is {"node": …}, {"edge": …} or {"path": …} (see the
    fixtures' README)."""
    if isinstance(actual, Node):
        return isinstance(expected, dict) and same_node(actual, expected["node"])
    if isinstance(actual, Edge):
        return isinstance(expected, dict) and same_edge(actual, expected["edge"])
    if isinstance(actual, GraphPath):
        if not isinstance(expected, dict):
            return False
        path = expected["path"]
        return (
            len(actual.nodes) == len(path["nodes"])
            and len(actual.edges) == len(path["edges"])
            and all(same_node(a, e) for a, e in zip(actual.nodes, path["nodes"]))
            and all(same_edge(a, e) for a, e in zip(actual.edges, path["edges"]))
        )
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
    return actual == expected


@pytest.mark.parametrize("case", CASES["cases"], ids=lambda c: c["name"])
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
    node = _path().nodes[0]
    with pytest.raises(dataclasses.FrozenInstanceError):
        node.id = 5  # type: ignore[misc]
    assert not hasattr(node, "__dict__")


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, pickle.loads])
def test_graph_entities_copy_and_pickle(clone):
    path = _path()
    for value in [path, path.nodes[0], path.edges[0]]:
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
    # The error comes from the query call, not from reading the rows later.
    with pytest.raises(
        RequestError, match="graph row 2, column 1: unknown graph value tag 99"
    ) as raised:
        _decode_query_reply(
            [1, [b"user_secret_column"], [[[3, 1]], [[99, None]]], statistics()]
        )
    assert "user_secret_column" not in str(raised.value)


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


# ---- Indexes ---------------------------------------------------------------


def test_graph_request_repr_shows_no_argument():
    for request in (
        _GraphRequest.create_index("secret_graph", RangeIndex(node("secret"), ["p"])),
        _GraphRequest.query("secret_graph", "RETURN $p", params={"p": "secret_param"}),
    ):
        assert "secret" not in repr(request)


# A listed range index on a node and an unsupported one on an edge, in
# glide-core's listing form: `[1, [index…]]`, info in the tagged form.
INFO = [10, {b"k": [2, b"v"]}]
LISTED_RANGE = [
    b"RANGE",
    b"NODE",
    b"P",
    [b"a", b"b"],
    b"UNDER_CONSTRUCTION",
    1,
    3,
    INFO,
]
LISTED_FULLTEXT = [b"FULLTEXT", b"EDGE", b"R", [b"t"], b"OPERATIONAL", None, None, INFO]


@pytest.mark.parametrize(
    "build, args, sent",
    [
        (_GraphRequest.create_index, ("g", RangeIndex(node("My Label"), ["a", "ß"])),
         ["g", "RANGE", "NODE", b"My Label", b"a", "ß".encode()]),
        (_GraphRequest.drop_index, (b"g", RangeIndex(edge("T"), ("w",))),
         [b"g", "RANGE", "EDGE", b"T", b"w"]),
        (_GraphRequest.drop_index, ("g", UnsupportedIndex("FULLTEXT", "EDGE", "R", ["t"])),
         ["g", b"FULLTEXT", b"EDGE", b"R", b"t"]),
        (_GraphRequest.list_indices, (memoryview(b"g"),), [memoryview(b"g")]),
    ],
    ids=["create_node", "drop_edge_tuple", "drop_unsupported", "list"],
)  # fmt: skip
def test_graph_index_requests_write_core_tokens(build, args, sent):
    assert build(*args).args == sent


@pytest.mark.parametrize(
    "request_, request_type",
    [
        (_GraphRequest.create_index("g", RangeIndex(node("L"), ["p"])), RequestType.GraphCreateIndex),
        (_GraphRequest.drop_index("g", RangeIndex(node("L"), ["p"])), RequestType.GraphDropIndex),
        (_GraphRequest.list_indices("g"), RequestType.GraphListIndices),
    ],
    ids=["create", "drop", "list"],
)  # fmt: skip
def test_graph_index_request_has_its_request_type(request_, request_type):
    assert request_.request_type == request_type


@pytest.mark.parametrize(
    "build, args, message",
    [
        (_GraphRequest.list_indices, (1,), "^graph must be a str"),
        (_GraphRequest.create_index, (1, RangeIndex(node("L"), ["p"])), "^graph must be a str"),
        (_GraphRequest.drop_index, (1, RangeIndex(node("L"), ["p"])), "^graph must be a str"),
        (_GraphRequest.create_index, ("g", "secret"), "^index must be a RangeIndex or a listed GraphIndex, not str$"),
        (_GraphRequest.create_index, ("g", RangeIndex("secret", ["p"])), "^on must be an Entity"),  # type: ignore[arg-type]
        (_GraphRequest.create_index, ("g", RangeIndex(Entity("VERTEX", "L"), ["p"])), "^an Entity's kind must be"),
        (_GraphRequest.create_index, ("g", RangeIndex(node(b"secret"), ["p"]))  # type: ignore[arg-type]
         , "^a label or relationship type must be a str, not bytes$"),
        (_GraphRequest.drop_index, ("g", RangeIndex(node("L"), "secret")), "^properties must be a list or tuple of str, not str$"),  # type: ignore[arg-type]
        (_GraphRequest.drop_index, ("g", RangeIndex(node("L"), [1])), "^a property must be a str, not int$"),  # type: ignore[list-item]
        (_GraphRequest.drop_index, ("g", RangeIndex(node("L"), ["secret\ud800"])), "^a property must be valid UTF-8$"),
        (_GraphRequest.drop_index, ("g", UnsupportedIndex(None, "NODE", "L", ["p"])), "^kind must be a str"),  # type: ignore[arg-type]
    ],
    ids=["list_graph", "create_graph", "drop_graph", "index", "on", "kind", "label", "properties", "property",
         "surrogate", "unsupported_kind"],
)  # fmt: skip
def test_graph_index_requests_refuse_arguments_of_the_wrong_type(build, args, message):
    with pytest.raises(TypeError, match=message) as info:
        build(*args)
    assert "secret" not in str(info.value)
    # Nothing chained: a UnicodeEncodeError would hold the text.
    assert info.value.__context__ is None


def test_graph_index_listing_becomes_graph_indexes():
    on_edge = [b"RANGE", b"EDGE", b"R", [b"w"], b"OPERATIONAL", None, None, INFO]
    unknown = [b"RANGE", b"HYPEREDGE", b"H", [b"v"], b"UNKNOWN", None, None, INFO]
    listed = _list_indices_reply([1, [LISTED_RANGE, on_edge, LISTED_FULLTEXT, unknown]])
    assert listed == [
        GraphIndex(
            RangeIndex(node("P"), ["a", "b"]),
            IndexStatus(IndexState.UNDER_CONSTRUCTION, 1, 3),
            {"k": "v"},
        ),
        GraphIndex(
            RangeIndex(edge("R"), ["w"]),
            IndexStatus(IndexState.OPERATIONAL, None, None),
            {"k": "v"},
        ),
        GraphIndex(
            UnsupportedIndex("FULLTEXT", "EDGE", "R", ["t"]),
            IndexStatus(IndexState.OPERATIONAL, None, None),
            {"k": "v"},
        ),
        GraphIndex(
            UnsupportedIndex("RANGE", "HYPEREDGE", "H", ["v"]),
            IndexStatus(IndexState.UNKNOWN, None, None),
            {"k": "v"},
        ),
    ]
    assert _list_indices_reply([1, []]) == []


@pytest.mark.parametrize(
    "entry", [LISTED_RANGE, LISTED_FULLTEXT], ids=["range", "unsupported"]
)
def test_a_listed_graph_index_drops_as_is(entry):
    (listed,) = _list_indices_reply([1, [entry]])
    sent = _GraphRequest.drop_index("g", listed).args
    assert [t.encode() if isinstance(t, str) else t for t in sent[1:4]] == entry[:3]
    assert sent[4:] == entry[3]


def test_graph_range_index_keeps_its_properties_as_a_tuple():
    from_list = RangeIndex(node("P"), ["a", "b"])
    from_tuple = RangeIndex(node("P"), ("a", "b"))
    (listed,) = _list_indices_reply([1, [LISTED_RANGE]])
    assert from_list.properties == ("a", "b")
    assert from_list == from_tuple == listed.index
    assert hash(from_list) == hash(from_tuple)


def test_graph_unsupported_index_keeps_its_properties_as_a_tuple():
    from_list = UnsupportedIndex("FULLTEXT", "NODE", "P", ["a", "b"])
    from_tuple = UnsupportedIndex("FULLTEXT", "NODE", "P", ("a", "b"))
    assert from_list.properties == ("a", "b")
    assert from_list == from_tuple
    assert hash(from_list) == hash(from_tuple)


@pytest.mark.parametrize("entity", ["NODE", "EDGE"])
def test_graph_hand_built_unsupported_range_index_is_refused_before_sending(entity):
    index = UnsupportedIndex("RANGE", entity, "L", ["p"])
    for build in (_GraphRequest.create_index, _GraphRequest.drop_index):
        with pytest.raises(
            TypeError, match="^an UnsupportedIndex comes only from list_indices$"
        ):
            build("g", index)


def _with(entry, i, value):
    changed = list(entry)
    changed[i] = value
    return changed


@pytest.mark.parametrize(
    "reply",
    [
        {b"secret": 1},
        [True, []],
        [1, [LISTED_RANGE[:7]]],
        [1, [_with(LISTED_RANGE, 4, b"secret")]],
        [1, [_with(LISTED_FULLTEXT, 5, 7)]],
        [1, [_with(LISTED_RANGE, 6, None)]],
        [1, [_with(LISTED_RANGE, 2, "secret")]],
        [1, [_with(LISTED_RANGE, 2, b"secret\xff")]],
        [1, [_with(LISTED_RANGE, 3, [b"secret\xff"])]],
        [1, [_with(LISTED_RANGE, 7, [99, b"secret"])]],
    ],
    ids=["not_list", "version_bool", "short_entry", "unknown_status",
         "counts_when_operational", "no_total_under_construction",
         "name_not_bytes", "name_not_utf8", "property_not_utf8", "unknown_info_tag"],
)  # fmt: skip
def test_graph_index_listing_of_another_shape_names_no_value(reply):
    with pytest.raises(RequestError) as info:
        _list_indices_reply(reply)
    assert str(info.value) == "malformed graph index listing"
    assert info.value.__cause__ is None and info.value.__context__ is None


def test_graph_index_listing_of_another_format_version_names_it():
    with pytest.raises(
        RequestError, match="^graph reply format 2; this client supports 1$"
    ):
        _list_indices_reply([2, []])


INDEX_VALUES = [
    node("P"),
    RangeIndex(edge("T"), ["w"]),
    UnsupportedIndex("VECTOR", "NODE", "D", ["e"]),
    IndexStatus(IndexState.UNDER_CONSTRUCTION, 1, 2),
    GraphIndex(RangeIndex(node("P"), ["a"]), IndexStatus(IndexState.OPERATIONAL, None, None), {}),
]  # fmt: skip


@pytest.mark.parametrize("value", INDEX_VALUES, ids=lambda v: type(v).__name__)
def test_graph_index_types_are_frozen_slotted_and_copy(value):
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(value, dataclasses.fields(value)[0].name, None)
    assert not hasattr(value, "__dict__")
    for clone in (
        copy.copy(value),
        copy.deepcopy(value),
        pickle.loads(pickle.dumps(value)),
    ):
        assert clone == value


def _listing_cases(name: str) -> list:
    data = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return data["cases"]


def _listed_index(listed: GraphIndex) -> dict:
    index = listed.index
    if isinstance(index, RangeIndex):
        kind, entity, name = "RANGE", index.on.kind, index.on.name
    else:
        kind, entity, name = index.kind, index.entity_type, index.name
    return {
        "kind": kind,
        "entity": entity,
        "name": name,
        "properties": list(index.properties),
        "status": listed.status.state.value,
        "indexed": listed.status.indexed,
        "total": listed.status.total,
        "info": listed.info,
    }


@pytest.mark.parametrize(
    "case",
    _listing_cases("listing_indexes.json"),
    ids=lambda case: case["name"],
)
def test_graph_index_listing_fixtures_read_as_their_expected_indexes(case):
    listed = _list_indices_reply(to_python(case["listing"]))
    assert [_listed_index(index) for index in listed] == case["expected"]


# ---- Constraints -----------------------------------------------------------


# A listed unique constraint on a node and an unsupported one, in glide-core's
# listing form: `[1, [constraint…]]`.
LISTED_UNIQUE = [b"UNIQUE", b"NODE", b"P", [b"a", b"b"], b"OPERATIONAL"]
LISTED_UNKNOWN_KIND = [b"EXISTS", b"EDGE", b"R", [b"t"], b"FAILED"]


@pytest.mark.parametrize(
    "build, args, sent",
    [
        (_GraphRequest.create_constraint, ("g", Constraint.unique(node("P"), ["a", "b"])),
         ["g", "UNIQUE", "NODE", b"P", b"a", b"b"]),
        (_GraphRequest.drop_constraint, (b"g", Constraint.mandatory(edge("T"), ("w",))),
         [b"g", "MANDATORY", "EDGE", b"T", b"w"]),
        (_GraphRequest.drop_constraint, ("g", UnsupportedConstraint("EXISTS", "EDGE", "R", ["t"])),
         ["g", b"EXISTS", b"EDGE", b"R", b"t"]),
        (_GraphRequest.list_constraints, (memoryview(b"g"),), [memoryview(b"g")]),
    ],
    ids=["create_unique_node", "drop_mandatory_edge_tuple", "drop_unsupported", "list"],
)  # fmt: skip
def test_graph_constraint_requests_write_core_tokens(build, args, sent):
    assert build(*args).args == sent


@pytest.mark.parametrize(
    "request_, request_type",
    [
        (_GraphRequest.create_constraint("g", Constraint.unique(node("L"), ["p"])), RequestType.GraphCreateConstraint),
        (_GraphRequest.drop_constraint("g", Constraint.unique(node("L"), ["p"])), RequestType.GraphDropConstraint),
        (_GraphRequest.list_constraints("g"), RequestType.GraphListConstraints),
    ],
    ids=["create", "drop", "list"],
)  # fmt: skip
def test_graph_constraint_request_has_its_request_type(request_, request_type):
    assert request_.request_type == request_type


@pytest.mark.parametrize(
    "build, args, message",
    [
        (_GraphRequest.list_constraints, (1,), "^graph must be a str"),
        (_GraphRequest.create_constraint, (1, Constraint.unique(node("L"), ["p"])), "^graph must be a str"),
        (_GraphRequest.drop_constraint, (1, Constraint.unique(node("L"), ["p"])), "^graph must be a str"),
        (_GraphRequest.create_constraint, ("g", "secret"),
         "^constraint must be a Constraint or a listed GraphConstraint, not str$"),
        (_GraphRequest.create_constraint, ("g", Constraint.unique("secret", ["p"])), "^on must be an Entity"),  # type: ignore[arg-type]
        (_GraphRequest.drop_constraint, ("g", Constraint.mandatory(node("L"), "secret")),  # type: ignore[arg-type]
         "^properties must be a list or tuple of str, not str$"),
        (_GraphRequest.drop_constraint, ("g", UnsupportedConstraint(None, "NODE", "L", ["p"])), "^kind must be a str"),  # type: ignore[arg-type]
    ],
    ids=["list_graph", "create_graph", "drop_graph", "constraint", "on", "properties", "unsupported_kind"],
)  # fmt: skip
def test_graph_constraint_requests_refuse_arguments_of_the_wrong_type(
    build, args, message
):
    with pytest.raises(TypeError, match=message) as info:
        build(*args)
    assert "secret" not in str(info.value)


@pytest.mark.parametrize("kind", ["secret", "unique", b"UNIQUE", None])
def test_graph_constraint_of_another_kind_is_refused_when_built(kind):
    with pytest.raises(
        TypeError, match="""^a Constraint's kind must be "UNIQUE" or "MANDATORY"$"""
    ):
        Constraint(kind, node("L"), ["p"])


@pytest.mark.parametrize(
    "build",
    [_GraphRequest.create_constraint, _GraphRequest.drop_constraint],
    ids=["create", "drop"],
)
@pytest.mark.parametrize("kind", ["UNIQUE", "MANDATORY"])
@pytest.mark.parametrize("entity", ["NODE", "EDGE"])
def test_graph_hand_built_unsupported_constraint_is_refused_before_sending(
    build, kind, entity
):
    with pytest.raises(
        TypeError,
        match="^an UnsupportedConstraint comes only from list_constraints$",
    ):
        build("g", UnsupportedConstraint(kind, entity, "L", ["p"]))


@pytest.mark.parametrize(
    "reply, status",
    [(b"PENDING", ConstraintStatus.PENDING), (b"UNKNOWN", ConstraintStatus.UNKNOWN)],
    ids=["pending", "unknown"],
)
def test_graph_constraint_create_reply_is_its_status(reply, status):
    assert _created_constraint_status(reply) is status


@pytest.mark.parametrize(
    "reply",
    [b"secret", "PENDING", None, [b"PENDING"]],
    ids=["word", "str", "none", "list"],
)
def test_graph_constraint_create_reply_of_another_shape_names_no_value(reply):
    with pytest.raises(RequestError) as info:
        _created_constraint_status(reply)
    assert str(info.value) == "malformed graph constraint status"
    assert info.value.__context__ is None


def test_graph_constraint_listing_becomes_graph_constraints():
    mandatory = [b"MANDATORY", b"EDGE", b"R", [b"w"], b"UNDER_CONSTRUCTION"]
    unknown_entity = [b"UNIQUE", b"HYPEREDGE", b"H", [b"v"], b"UNKNOWN"]
    listed = _list_constraints_reply(
        [1, [LISTED_UNIQUE, mandatory, LISTED_UNKNOWN_KIND, unknown_entity]]
    )
    assert listed == [
        GraphConstraint(Constraint.unique(node("P"), ["a", "b"]), ConstraintStatus.OPERATIONAL),
        GraphConstraint(Constraint.mandatory(edge("R"), ["w"]), ConstraintStatus.UNDER_CONSTRUCTION),
        GraphConstraint(UnsupportedConstraint("EXISTS", "EDGE", "R", ["t"]), ConstraintStatus.FAILED),
        GraphConstraint(UnsupportedConstraint("UNIQUE", "HYPEREDGE", "H", ["v"]), ConstraintStatus.UNKNOWN),
    ]  # fmt: skip


def test_graph_empty_constraint_listing_is_empty():
    assert _list_constraints_reply([1, []]) == []


@pytest.mark.parametrize(
    "entry", [LISTED_UNIQUE, LISTED_UNKNOWN_KIND], ids=["unique", "unsupported"]
)
def test_a_listed_graph_constraint_drops_as_is(entry):
    (listed,) = _list_constraints_reply([1, [entry]])
    sent = _GraphRequest.drop_constraint("g", listed).args
    assert [t.encode() if isinstance(t, str) else t for t in sent[1:4]] == entry[:3]
    assert sent[4:] == entry[3]


def test_graph_constraint_keeps_its_properties_as_a_tuple():
    from_list = Constraint.unique(node("P"), ["a", "b"])
    from_tuple = Constraint.unique(node("P"), ("a", "b"))
    (listed,) = _list_constraints_reply([1, [LISTED_UNIQUE]])
    assert from_list.properties == ("a", "b")
    assert from_list == from_tuple == listed.constraint
    assert hash(from_list) == hash(from_tuple)


def test_graph_unsupported_constraint_keeps_its_properties_as_a_tuple():
    from_list = UnsupportedConstraint("EXISTS", "NODE", "P", ["a", "b"])
    from_tuple = UnsupportedConstraint("EXISTS", "NODE", "P", ("a", "b"))
    assert from_list.properties == ("a", "b")
    assert from_list == from_tuple
    assert hash(from_list) == hash(from_tuple)


@pytest.mark.parametrize(
    "reply",
    [
        {b"secret": 1},
        [True, []],
        [1, [LISTED_UNIQUE[:4]]],
        [1, [_with(LISTED_UNIQUE, 4, b"secret")]],
        [1, [_with(LISTED_UNIQUE, 2, "secret")]],
        [1, [_with(LISTED_UNIQUE, 2, b"secret\xff")]],
        [1, [_with(LISTED_UNIQUE, 3, [b"secret\xff"])]],
    ],
    ids=["not_list", "version_bool", "short_entry", "unknown_status",
         "name_not_bytes", "name_not_utf8", "property_not_utf8"],
)  # fmt: skip
def test_graph_constraint_listing_of_another_shape_names_no_value(reply):
    with pytest.raises(RequestError) as info:
        _list_constraints_reply(reply)
    assert str(info.value) == "malformed graph constraint listing"
    assert info.value.__cause__ is None and info.value.__context__ is None


def test_graph_constraint_listing_of_another_format_version_names_it():
    with pytest.raises(
        RequestError, match="^graph reply format 2; this client supports 1$"
    ):
        _list_constraints_reply([2, []])


CONSTRAINT_VALUES = [
    Constraint.unique(node("P"), ["a"]),
    UnsupportedConstraint("EXISTS", "NODE", "D", ["e"]),
    GraphConstraint(Constraint.mandatory(edge("T"), ["w"]), ConstraintStatus.FAILED),
]


@pytest.mark.parametrize("value", CONSTRAINT_VALUES, ids=lambda v: type(v).__name__)
def test_graph_constraint_types_are_frozen_slotted_and_copy(value):
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(value, dataclasses.fields(value)[0].name, None)
    assert not hasattr(value, "__dict__")
    for clone in (
        copy.copy(value),
        copy.deepcopy(value),
        pickle.loads(pickle.dumps(value)),
    ):
        assert clone == value


def _listed_constraint(listed: GraphConstraint) -> dict:
    constraint = listed.constraint
    if isinstance(constraint, Constraint):
        entity, name = constraint.on.kind, constraint.on.name
    else:
        entity, name = constraint.entity_type, constraint.name
    return {
        "kind": constraint.kind,
        "entity": entity,
        "name": name,
        "properties": list(constraint.properties),
        "status": listed.status.value,
    }


@pytest.mark.parametrize(
    "case",
    _listing_cases("listing_constraints.json"),
    ids=lambda case: case["name"],
)
def test_graph_constraint_listing_fixtures_read_as_their_expected_constraints(case):
    listed = _list_constraints_reply(to_python(case["listing"]))
    assert [_listed_constraint(c) for c in listed] == case["expected"]
