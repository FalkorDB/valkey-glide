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
    Edge,
    GraphResult,
    GraphSchemaCacheMetrics,
    GraphUdfLibrary,
    Node,
)
from glide_shared.commands.server_modules.graph import Path as GraphPath
from glide_shared.commands.server_modules.graph import (
    _config_get_reply,
    _decode_query_reply,
    _graph_schema_cache_metrics,
    _GraphRequest,
    _udf_list_reply,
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


def test_graph_request_is_built_only_for_graph_queries():
    query = _GraphRequest.query(b"g", "RETURN 1")
    assert (query.request_type, query.args) == (
        RequestType.GraphQuery,
        [b"g", "RETURN 1"],
    )
    ro = _GraphRequest.ro_query("g", "RETURN 1")
    assert (ro.request_type, ro.args) == (RequestType.GraphRoQuery, ["g", "RETURN 1"])
    with pytest.raises(ValueError, match="not a graph request type"):
        _GraphRequest(RequestType.FlushAll, ["g", "RETURN 1"])
    with pytest.raises(ValueError, match="not a graph request type"):
        dataclasses.replace(query, request_type=RequestType.FlushAll)
    with pytest.raises(dataclasses.FrozenInstanceError):
        query.request_type = RequestType.FlushAll  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        query.args = ["g", "RETURN 2"]  # type: ignore[misc]


def test_graph_list_and_config_get_requests_carry_their_arguments():
    listing = _GraphRequest.list_graphs()
    assert (listing.request_type, listing.args) == (RequestType.GraphList, [])
    get = _GraphRequest.config_get("TIMEOUT_DEFAULT")
    assert (get.request_type, get.args) == (
        RequestType.GraphConfigGet,
        ["TIMEOUT_DEFAULT"],
    )


class _Labelled(int):
    """An int that prints as a label, as an IntEnum does before Python 3.11."""

    def __str__(self) -> str:
        return "Level.HIGH"


@pytest.mark.parametrize(
    "value, sent",
    [
        (1000, "1000"),
        (-1, "-1"),
        (_Labelled(7), "7"),
        ("yes", "yes"),
        (b"x", b"x"),
        (bytearray(b"x"), bytearray(b"x")),
    ],
    ids=["int", "negative", "int_subclass", "str", "bytes", "bytearray"],
)
def test_graph_config_set_sends_an_int_as_its_text(value, sent):
    request = _GraphRequest.config_set(b"N", value)
    assert (request.request_type, request.args) == (
        RequestType.GraphConfigSet,
        [b"N", sent],
    )


@pytest.mark.parametrize(
    "value", [True, 1.5, None, [1]], ids=["bool", "float", "none", "list"]
)
def test_graph_config_set_refuses_a_value_that_is_not_int_or_text(value):
    with pytest.raises(TypeError, match="must be an int or a str"):
        _GraphRequest.config_set("N", value)


def test_graph_config_get_reply_from_one_node_is_its_value():
    assert _config_get_reply({b"CACHE_SIZE": 25}) == 25
    assert _config_get_reply({b"IMPORT_FOLDER": b"/x/"}) == b"/x/"


def test_graph_config_get_reply_from_several_nodes_is_one_per_node():
    per_node = {b"h:1": {b"CACHE_SIZE": 25}, b"h:2": {b"CACHE_SIZE": 30}}
    assert _config_get_reply(per_node) == {b"h:1": 25, b"h:2": 30}


@pytest.mark.parametrize(
    "reply",
    [{b"A": 1, b"B": 2}, {}, {b"h:1": {b"A": 1, b"B": 2}}],
    ids=["several_fields", "empty", "a_node_with_several_fields"],
)
def test_graph_config_get_reply_with_other_than_one_field_points_to_get_all(reply):
    with pytest.raises(RequestError, match="use config_get_all"):
        _config_get_reply(reply)


def test_graph_config_get_reply_that_is_not_a_dict_names_its_type_only():
    with pytest.raises(RequestError, match="^unexpected GRAPH.CONFIG GET reply: list$"):
        _config_get_reply([b"secret", 25])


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


@pytest.mark.parametrize("as_bytes", [True, False], ids=["bytes_keys", "str_keys"])
def test_graph_schema_cache_metrics_reply_maps_each_count_to_its_field(as_bytes):
    names = ["hits", "misses", "replacements", "evictions", "entries"]
    reply = {
        (name.encode() if as_bytes else name): n for n, name in enumerate(names, 1)
    }
    assert _graph_schema_cache_metrics(reply) == GraphSchemaCacheMetrics(
        hits=1, misses=2, replacements=3, evictions=4, entries=5
    )


@pytest.mark.parametrize(
    "reply",
    [
        None,
        [b"hits", 1],
        {"hits": 1, "misses": 2, "replacements": 3, "evictions": 4},
        {"hits": 1, "misses": 2, "replacements": 3, "evictions": 4, "entries": "5"},
        {"hits": 1, "misses": 2, "replacements": 3, "evictions": 4, "entries": True},
        {b"\xff": 1, b"hits": 1, b"misses": 2, b"replacements": 3, b"evictions": 4},
    ],
    ids=["nil", "list", "missing_count", "text_count", "bool_count", "non_utf8_key"],
)
def test_graph_schema_cache_metrics_reply_of_another_shape_is_a_request_error(reply):
    with pytest.raises(
        RequestError, match="unexpected graph schema cache metrics reply"
    ):
        _graph_schema_cache_metrics(reply)


def test_graph_schema_cache_metrics_are_frozen_and_pickle():
    metrics = GraphSchemaCacheMetrics(1, 2, 3, 4, 5)
    with pytest.raises(dataclasses.FrozenInstanceError):
        metrics.hits = 9  # type: ignore[misc]
    assert not hasattr(metrics, "__dict__")
    assert pickle.loads(pickle.dumps(metrics)) == metrics


def test_graph_request_repr_shows_no_argument():
    for request in (
        _GraphRequest.udf_load("secret_lib", "secret_code", False),
        _GraphRequest.query("secret_graph", "RETURN $p", params={"p": "secret_param"}),
    ):
        assert "secret" not in repr(request)


@pytest.mark.parametrize(
    "build, args, sent",
    [
        (_GraphRequest.udf_load, ("lib", "code", False), ["lib", "code"]),
        (_GraphRequest.udf_load, (b"lib", b"code", True), ["REPLACE", b"lib", b"code"]),
        (_GraphRequest.udf_load, (bytearray(b"lib"), memoryview(b"code"), False),
         [bytearray(b"lib"), memoryview(b"code")]),
        (_GraphRequest.udf_list, (None, False), []),
        (_GraphRequest.udf_list, ("lib", True), ["LIBRARY", "lib", "WITHCODE"]),
        (_GraphRequest.udf_list, (memoryview(b"lib"), False), ["LIBRARY", memoryview(b"lib")]),
        (_GraphRequest.udf_delete, (bytearray(b"lib"),), [bytearray(b"lib")]),
        (_GraphRequest.udf_flush, (), []),
    ],
    ids=["load", "load_replace", "load_bytearray_memoryview", "list", "list_one_with_code",
         "list_memoryview", "delete_bytearray", "flush"],
)  # fmt: skip
def test_graph_udf_requests_write_core_tokens(build, args, sent):
    assert build(*args).args == sent


@pytest.mark.parametrize(
    "request_, request_type",
    [
        (_GraphRequest.udf_load("l", "s", False), RequestType.GraphUdfLoad),
        (_GraphRequest.udf_list(None, False), RequestType.GraphUdfList),
        (_GraphRequest.udf_delete("l"), RequestType.GraphUdfDelete),
        (_GraphRequest.udf_flush(), RequestType.GraphUdfFlush),
    ],
    ids=["load", "list", "delete", "flush"],
)
def test_graph_udf_request_has_its_request_type(request_, request_type):
    assert request_.request_type == request_type


@pytest.mark.parametrize(
    "build, args, message",
    [
        (_GraphRequest.udf_load, (1, "s", False), "^library must be a str"),
        (_GraphRequest.udf_load, ("l", None, False), "^script must be a str"),
        (_GraphRequest.udf_load, ("l", "s", 1), "^replace must be a bool, not int$"),
        (_GraphRequest.udf_list, (["l"], False), "^library must be a str"),
        (_GraphRequest.udf_list, (None, "yes"), "^with_code must be a bool"),
        (_GraphRequest.udf_delete, (None,), "^library must be a str"),
    ],
    ids=[
        "load_library",
        "load_script",
        "load_replace",
        "list_library",
        "list_with_code",
        "delete",
    ],
)
def test_graph_udf_requests_refuse_arguments_of_the_wrong_type(build, args, message):
    with pytest.raises(TypeError, match=message):
        build(*args)


def test_graph_udf_list_reply_becomes_libraries():
    reply = [
        {b"library_name": b"lib1", b"functions": [b"f", b"g"]},
        {"library_name": "lib2", "functions": [], "library_code": "code"},
    ]
    assert _udf_list_reply(reply) == [
        GraphUdfLibrary("lib1", ["f", "g"], None),
        GraphUdfLibrary("lib2", [], "code"),
    ]


def test_graph_udf_list_reply_without_libraries_is_empty():
    assert _udf_list_reply([]) == []


def test_graph_udf_list_reply_ignores_keys_it_does_not_know_without_decoding_them():
    entry = {b"library_name": b"l", b"functions": [], b"\xffkey": 1, b"added": 2}
    assert _udf_list_reply([entry]) == [GraphUdfLibrary("l", [], None)]


@pytest.mark.parametrize(
    "reply, what",
    [
        ({b"secret": 1}, "not a list"),
        ([b"secret"], "a library is not a map"),
        ([{b"library_name": b"secret"}], "a library has no library_name or functions"),
        ([{b"library_name": b"l", b"functions": b"secret"}], "a library's functions are not a list"),
        ([{b"library_name": 7, b"functions": []}], "a library name is not a string"),
        ([{b"library_name": b"secret\xff", b"functions": []}], "a library name is not UTF-8"),
        ([{b"library_name": b"l", b"functions": [b"secret\xff"]}], "a function name is not UTF-8"),
        ([{b"library_name": b"l", b"functions": [], b"library_code": b"secret\xff"}],
         "a library's code is not UTF-8"),
    ],
    ids=["not_list", "not_map", "missing_key", "functions_not_list", "name_not_text",
         "name_not_utf8", "function_not_utf8", "code_not_utf8"],
)  # fmt: skip
def test_graph_udf_list_reply_of_another_shape_names_no_value(reply, what):
    with pytest.raises(RequestError) as info:
        _udf_list_reply(reply)
    assert str(info.value) == f"unexpected GRAPH.UDF LIST reply: {what}"
    # Nothing chained: a UnicodeDecodeError would hold the bytes.
    assert info.value.__cause__ is None and info.value.__context__ is None


def test_graph_udf_library_is_frozen_and_slotted():
    library = GraphUdfLibrary("l", ["f"], "code")
    with pytest.raises(dataclasses.FrozenInstanceError):
        library.code = None  # type: ignore[misc]
    assert not hasattr(library, "__dict__")


@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, pickle.loads])
def test_graph_udf_library_copies_and_pickles(clone):
    library = GraphUdfLibrary("l", ["f"], "code")
    arg = pickle.dumps(library) if clone is pickle.loads else library
    assert clone(arg) == library
