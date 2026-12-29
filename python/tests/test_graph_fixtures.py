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
from glide import glide_graph as async_graph
from glide_shared.commands.server_modules.graph import (
    Edge,
    GraphResult,
    Node,
    Operation,
)
from glide_shared.commands.server_modules.graph import Path as GraphPath
from glide_shared.commands.server_modules.graph import (
    Plan,
    Profile,
    ProfiledOperation,
    _decode_query_reply,
    _GraphRequest,
    _plan_reply,
    _profile_reply,
)
from glide_shared.exceptions import RequestError
from glide_shared.request_type import RequestType
from glide_sync import glide_graph as sync_graph

FIXTURES = (
    Path(__file__).resolve().parents[2] / "glide-core" / "tests" / "graph_fixtures"
)


def _load_fixtures() -> dict:
    # Every query fixture file, so one added for a new value type reaches this
    # decoder without a change here; plans.json holds plans, in another format.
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


# Explain and profile: glide-core's flat plan, `[1, operations, steps]`.


def flat_plan(*ops, steps=None):
    """A flat `GRAPH.EXPLAIN` plan from `(parent, name, args)` tuples; the
    steps default to one line per operation."""
    lines = steps if steps is not None else [op[1] for op in ops]
    return [1, [list(op) for op in ops], lines]


# Project over a cartesian product of two scans: siblings in order.
SAMPLE_PLAN = flat_plan(
    (None, b"Project", None),
    (0, b"Cartesian Product", None),
    (1, b"Node By Label Scan", b"(a:P)"),
    (1, b"Node By Label Scan", b"(b | c:P)"),
    steps=[b"Project", b"    Cartesian Product", b"        Scan a", b"        Scan b"],
)


def sample_shape(plan):
    return [(op.name, op.args, len(op.children)) for op in plan.operations()]


SAMPLE_SHAPE = [
    ("Project", None, 1),
    ("Cartesian Product", None, 2),
    ("Node By Label Scan", "(a:P)", 0),
    ("Node By Label Scan", "(b | c:P)", 0),
]


def test_graph_explain_request_carries_its_parameters():
    explain = _GraphRequest.explain(b"g", "RETURN $a", params={"a": 1})
    assert (explain.request_type, explain.args) == (
        RequestType.GraphExplain,
        [b"g", "RETURN $a", "PARAM", b"a", "I", "1"],
    )


def test_graph_profile_request_carries_its_options():
    profile = _GraphRequest.profile("g", "RETURN $a", params={"a": 1}, server_timeout=5)
    assert (profile.request_type, profile.args) == (
        RequestType.GraphProfile,
        ["g", "RETURN $a", "TIMEOUT", "5", "PARAM", b"a", "I", "1"],
    )


@pytest.mark.parametrize("module", [async_graph, sync_graph], ids=["async", "sync"])
def test_graph_explain_takes_no_server_timeout(module):
    # Refused by Python at the call, before a client is touched: GRAPH.EXPLAIN
    # has no server timeout.
    with pytest.raises(TypeError, match="server_timeout"):
        module.explain(None, "g", "RETURN 1", server_timeout=1)


def test_graph_modules_reexport_the_operations():
    assert async_graph.Operation is Operation
    assert sync_graph.ProfiledOperation is ProfiledOperation
    for module in (async_graph, sync_graph):
        assert {"Operation", "ProfiledOperation", "Plan", "Profile"} <= set(
            module.__all__
        )


def test_graph_plan_is_built_from_the_flat_form():
    plan = _plan_reply(SAMPLE_PLAN)
    assert sample_shape(plan) == SAMPLE_SHAPE
    assert plan.root.children[0].children[1].args == "(b | c:P)"
    assert plan.steps[1] == "    Cartesian Product"
    assert plan == _plan_reply(SAMPLE_PLAN)


def test_graph_plan_str_is_the_servers_lines():
    plan = _plan_reply(SAMPLE_PLAN)
    assert str(plan) == "Project\n    Cartesian Product\n        Scan a\n        Scan b"


def test_graph_plan_repr_gives_counts():
    plan = _plan_reply(SAMPLE_PLAN)
    assert repr(plan) == "Plan(steps=4)"
    assert repr(plan.root) == "Operation(name='Project', args=None, children=1)"


def test_graph_profile_reads_counts_and_times():
    profile = _profile_reply(
        [
            1,
            [[None, b"Project", None, 2, 0.5], [0, b"Scan", b"(a:P)", 2, 1.25]],
            [b"Project | ...", b"    Scan | ..."],
        ]
    )
    scan = profile.root.children[0]
    assert (scan.name, scan.args, scan.records_produced, scan.execution_time) == (
        "Scan",
        "(a:P)",
        2,
        1.25,
    )
    assert repr(scan) == (
        "ProfiledOperation(name='Scan', args='(a:P)', records_produced=2, "
        "execution_time=1.25, children=0)"
    )
    assert repr(profile) == "Profile(steps=2)"


def _changed_plan(change):
    ops = [list(op) for op in SAMPLE_PLAN[1]]
    change(ops)
    return _plan_reply([1, ops, SAMPLE_PLAN[2]])


def _set(index, slot, value):
    def change(ops):
        ops[index][slot] = value

    return change


def _swap_scans(ops):
    ops[2], ops[3] = ops[3], ops[2]


@pytest.mark.parametrize(
    "other",
    [
        pytest.param(lambda: _changed_plan(_set(3, 2, None)).root, id="args"),
        pytest.param(lambda: _changed_plan(_swap_scans).root, id="order"),
        # The second scan under the first: the same walk, other child counts.
        pytest.param(lambda: _changed_plan(_set(3, 0, 2)).root, id="shape"),
        pytest.param(lambda: ProfiledOperation("Project", None, 0, 0.0, []), id="kind"),
    ],
)
def test_graph_operations_differ_in_fields_order_shape_and_kind(other):
    base = _plan_reply(SAMPLE_PLAN).root
    assert base != other()
    assert base == _plan_reply(SAMPLE_PLAN).root


def test_graph_profiled_operations_differ_in_their_records():
    one = ProfiledOperation("Project", None, 0, 0.0, [])
    assert one == ProfiledOperation("Project", None, 0, 0.0, [])
    assert one != ProfiledOperation("Project", None, 1, 0.0, [])


def test_graph_plans_differ_in_their_steps():
    plan = _plan_reply(SAMPLE_PLAN)
    other_steps = _plan_reply([1, SAMPLE_PLAN[1], [b"x"] * 4])
    assert other_steps.root == plan.root
    assert other_steps != plan


def test_graph_plans_differ_in_their_trees():
    plan = _plan_reply(SAMPLE_PLAN)
    other_tree = _changed_plan(_set(3, 2, None))
    assert other_tree.steps == plan.steps
    assert other_tree != plan


def test_graph_plans_and_operations_are_unequal_to_other_types():
    plan = _plan_reply(SAMPLE_PLAN)
    assert plan.root != "Project"
    assert plan != plan.steps


def test_graph_plan_and_operations_are_immutable():
    plan = _plan_reply(SAMPLE_PLAN)
    for target, field in ((plan.root, "name"), (plan, "steps")):
        with pytest.raises(AttributeError, match="immutable"):
            setattr(target, field, "x")
        with pytest.raises(AttributeError, match="immutable"):
            delattr(target, field)
    # Tuples: nothing can be added, so no cycle can be made.
    assert type(plan.root.children) is tuple and type(plan.steps) is tuple
    with pytest.raises(AttributeError):
        plan.root.children.append(plan.root)  # type: ignore[attr-defined]


def test_graph_plan_and_operations_are_unhashable():
    plan = _plan_reply(SAMPLE_PLAN)
    for value in (plan, plan.root):
        with pytest.raises(TypeError, match="unhashable"):
            hash(value)


def test_graph_operation_shallow_copy_shares_children():
    root = _plan_reply(SAMPLE_PLAN).root
    shallow = copy.copy(root)
    assert shallow == root and shallow is not root
    assert shallow.children is root.children


def test_graph_plan_pickles_and_deep_copies_siblings_in_order():
    plan = _plan_reply(SAMPLE_PLAN)
    for copied in (copy.deepcopy(plan), pickle.loads(pickle.dumps(plan))):
        assert sample_shape(copied) == SAMPLE_SHAPE
        assert copied.root is not plan.root


@pytest.mark.parametrize(
    "reply, profiled",
    [
        # One case per check: each shape core never sends, and each
        # exception type the parser catches.
        pytest.param(None, False, id="not-a-list"),
        pytest.param([1, []], False, id="missing-steps"),
        pytest.param([True, SAMPLE_PLAN[1], []], False, id="version-bool"),
        pytest.param([1, [], []], False, id="no-operations"),
        pytest.param(flat_plan((0, b"Root", None)), False, id="root-with-parent"),
        pytest.param(
            flat_plan((None, b"Root", None), (None, b"Second", None)),
            False,
            id="second-root",
        ),
        pytest.param(
            flat_plan((None, b"Root", None), (1, b"Self", None)),
            False,
            id="parent-not-earlier",
        ),
        pytest.param(
            flat_plan((None, b"Root", None), (-1, b"Last", None)),
            False,
            id="parent-negative",
        ),
        # True would pass as index 1, a valid parent here.
        pytest.param(
            flat_plan(
                (None, b"Root", None), (0, b"Child", None), (True, b"Leaf", None)
            ),
            False,
            id="parent-bool",
        ),
        pytest.param(
            flat_plan((None, "user_secret", None)), False, id="name-not-bytes"
        ),
        pytest.param(
            flat_plan((None, b"user_secret\xff", None)), False, id="name-not-utf8"
        ),
        pytest.param(flat_plan((None, b"Root", 7)), False, id="args-not-bytes"),
        pytest.param(flat_plan((None, b"Root")), False, id="field-missing"),
        pytest.param(
            [1, [[None, b"Root", None]], ["user_secret"]], False, id="step-not-bytes"
        ),
        pytest.param(SAMPLE_PLAN, True, id="profile-without-statistics"),
        pytest.param([1, [[None, b"R", None, True, 0.5]], []], True, id="records-bool"),
        pytest.param([1, [[None, b"R", None, 1, 1]], []], True, id="time-not-float"),
    ],
)
def test_graph_malformed_plan_is_one_request_error(reply, profiled):
    with pytest.raises(RequestError) as raised:
        (_profile_reply if profiled else _plan_reply)(reply)
    assert str(raised.value) == "malformed graph plan"
    assert raised.value.__context__ is None
    assert raised.value.__cause__ is None


def test_graph_plan_format_version_must_be_one():
    with pytest.raises(RequestError, match="graph reply format 2;"):
        _plan_reply([2, SAMPLE_PLAN[1], []])


# Twice Python's default recursion limit: anything that recursed once per
# level would raise RecursionError.
DEPTH = 2_000


def chain_plan(profiled: bool):
    """A flat plan `DEPTH` operations deep, each the only child of the one
    before. Its steps are one short line each here; a real reply indents
    line d by 4·d spaces, about 2·d² bytes: 8 MB at 2,000 levels."""
    stats = [3, 0.25] if profiled else []
    ops = [[None, b"Apply", None, *stats]]
    ops += [[d - 1, b"Apply", b"(a)", *stats] for d in range(1, DEPTH)]
    return [1, ops, [b"x"] * DEPTH]


def _build_and_walk(plan, parse, profiled):
    assert sum(1 for _ in plan.operations()) == DEPTH
    *_, leaf = plan.operations()
    assert leaf.args == "(a)" and leaf.children == ()


def _eq(plan, parse, profiled):
    assert plan == parse(chain_plan(profiled))


def _repr(plan, parse, profiled):
    assert repr(plan.root).endswith("children=1)")


def _pickle_plan(plan, parse, profiled):
    assert pickle.loads(pickle.dumps(plan)) == plan


def _pickle_operation(plan, parse, profiled):
    child = plan.root.children[0]
    assert pickle.loads(pickle.dumps(child)) == child


def _deepcopy(plan, parse, profiled):
    deep = copy.deepcopy(plan)
    assert deep == plan
    assert deep.root.children[0] is not plan.root.children[0]


@pytest.mark.parametrize("profiled", [False, True], ids=["explain", "profile"])
@pytest.mark.parametrize(
    "check",
    [
        pytest.param(_build_and_walk, id="build-and-walk"),
        pytest.param(_eq, id="eq"),
        pytest.param(_repr, id="repr"),
        pytest.param(_pickle_plan, id="pickle-plan"),
        pytest.param(_pickle_operation, id="pickle-operation"),
        pytest.param(_deepcopy, id="deepcopy"),
    ],
)
def test_graph_deep_plan_needs_no_recursion(check, profiled):
    parse = _profile_reply if profiled else _plan_reply
    check(parse(chain_plan(profiled)), parse, profiled)


# glide-core's shared plan fixtures (README, "Plan fixtures"): every binding
# turns each case's flat form into the expected tree and refuses each
# tagged error with the same message.
PLANS = json.loads((FIXTURES / "plans.json").read_text(encoding="utf-8"))


def _parse_plan(command: str, flat: Any) -> Any:
    return {"GRAPH.EXPLAIN": _plan_reply, "GRAPH.PROFILE": _profile_reply}[command](
        flat
    )


def _tree_json(op: Any) -> dict:
    """An operation as the fixtures' `expected` writes it (the fixtures'
    trees are a few levels deep)."""
    out = {
        "name": op.name,
        "args": op.args,
        "children": [_tree_json(c) for c in op.children],
    }
    if isinstance(op, ProfiledOperation):
        out["records_produced"] = op.records_produced
        out["execution_time"] = op.execution_time
    return out


def test_graph_plan_fixtures_are_all_read():
    assert PLANS["format_version"] == 1
    assert PLANS["cases"] and PLANS["tagged_errors"]


@pytest.mark.parametrize("case", PLANS["cases"], ids=lambda c: c["name"])
def test_graph_plan_fixture_case(case):
    plan = _parse_plan(case["command"], to_python(case["tagged"]))
    expected_type = Plan if case["command"] == "GRAPH.EXPLAIN" else Profile
    assert type(plan) is expected_type
    # `same` checks types too: a count is an int, a time a float.
    assert same(_tree_json(plan.root), case["expected"]["root"])
    assert list(plan.steps) == case["expected"]["steps"]


@pytest.mark.parametrize("case", PLANS["tagged_errors"], ids=lambda c: c["name"])
def test_graph_plan_fixture_tagged_error(case):
    with pytest.raises(RequestError) as raised:
        _parse_plan(case["command"], to_python(case["tagged"]))
    assert case["error"] in str(raised.value)
    assert raised.value.__context__ is None
