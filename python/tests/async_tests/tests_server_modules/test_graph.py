# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""FalkorDB graph queries. Skipped unless the servers load the graph module, as
the ones `utils/start-falkordb-docker.sh` starts do:

    IMAGE=falkordb/falkordb:6.4.0 utils/start-falkordb-docker.sh
    source utils/.falkordb-endpoints.env
    python3 python/dev.py test --args -k graph \\
        --standalone-endpoints=${GRAPH_STANDALONE_ENDPOINTS%%,*} \\
        --cluster-endpoints=$GRAPH_CLUSTER_ENDPOINTS
"""

import os

import pytest
from glide import (
    Edge,
    GlideClusterClient,
    GraphSchemaCacheMetrics,
    GraphUdfLibrary,
    Node,
    Path,
    glide_graph,
)
from glide.glide_client import TGlideClient
from glide_shared.config import ProtocolVersion
from glide_shared.exceptions import RequestError, TimeoutError
from glide_shared.routes import AllNodes, AllPrimaries, RandomNode

from tests.async_tests.conftest import create_client
from tests.utils.utils import get_random_string


async def require_graph_module(client: TGlideClient) -> None:
    modules = await client.custom_command(["MODULE", "LIST"])
    if b"graph" in repr(modules).encode():
        return
    # Given FalkorDB endpoints (as CI is), a missing module is a failure, so the
    # job can't pass with every test skipped.
    assert not os.environ.get(
        "GRAPH_STANDALONE_ENDPOINTS"
    ), "the FalkorDB servers don't load the graph module"
    pytest.skip("the server doesn't load the FalkorDB graph module")


# Quotes, a backslash, a NUL and Cypher-looking text: sent as data, not query text.
TEXT = 'quote " backslash \\ nul \0 " RETURN 1 //'
SECRET = "secret-value-7f3a"
EVERY_TYPE = {
    "n": None,
    "b": True,
    "min": -(2**63),
    "max": 2**63 - 1,
    "d": 1.0,
    "s": TEXT,
    "l": [1, "a", None],
    "t": (1, "a"),
    "m": {"z": 1, "a b": [2.5], "y": {"x": [None]}},
}
# Refused by glide-core before sending, by position, without the value.
REFUSED = [
    ({"params": {"x": float("nan")}}, "parameter 1: a double must be finite"),
    ({"params": {"x": 2**63}}, "parameter 1: an integer is malformed or outside"),
    ({"server_timeout": 0}, "a server timeout must be a positive"),
]
REFUSED_IDS = ["nan", "past_i64", "zero_timeout"]
# A setting only the config tests change, and its default.
FIELD = "MAX_INFO_QUERIES"
FIELD_DEFAULT = 1000

# About 1.2 s on FalkorDB 6.4: longer than the 200 ms request timeout.
SLOW = "UNWIND range(1, 60000000) AS x RETURN count(x)"

# Scripts that register `f`, and `g`.
SCRIPT_F = "function f(x){return x;} falkor.register('f', f);"
SCRIPT_G = "function g(x){return x;} falkor.register('g', g);"


async def flush_udfs(client: TGlideClient) -> None:
    """Removes every UDF library, raw: a cluster sends it to every primary."""
    await client.custom_command(["GRAPH.UDF", "FLUSH"])


async def impatient_client(request, cluster_mode: bool) -> TGlideClient:
    """A client with a 200 ms request timeout. Setup and cleanup use the
    fixture's patient client, so a slow query still running can't fail them."""
    return await create_client(request, cluster_mode=cluster_mode, request_timeout=200)


@pytest.mark.anyio
class TestGraph:
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_query_returns_values_and_statistics(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        result = await glide_graph.query(
            glide_client,
            graph,
            "CREATE (:P {v: 1}), (:P {v: 2}) WITH 1 AS one "
            "RETURN one, 'x' AS s, 0.5 AS d, true AS b, null AS z, "
            "[1, 'a'] AS l, {k: 2.5, n: {m: []}} AS m",
        )
        assert result.columns == ["one", "s", "d", "b", "z", "l", "m"]
        assert result.rows == [
            [1, "x", 0.5, True, None, [1, "a"], {"k": 2.5, "n": {"m": []}}]
        ]
        assert result.statistics.nodes_created == 2
        assert result.statistics.properties_set == 2
        assert result.statistics.labels_added == 1
        assert any(line.startswith("Nodes created") for line in result.statistics.lines)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_ro_query_reads_the_graph(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {v: 1}), (:P {v: 2})")
        result = await glide_graph.ro_query(
            glide_client, graph, "MATCH (p:P) RETURN p.v AS v ORDER BY v"
        )
        assert result.rows == [[1], [2]]
        assert [row[0] for row in result] == [1, 2]
        assert result.as_dicts() == [{"v": 1}, {"v": 2}]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_nodes_edges_and_paths_come_back_typed(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(
            glide_client, graph, "CREATE (:P:Q {name: 'a', n: 1})-[:K {w: 2}]->(:R)"
        )
        result = await glide_graph.ro_query(
            glide_client, graph, "MATCH p = (a:P)-[k:K]->(b) RETURN a, k, b, p"
        )
        ((a, k, b, p),) = result.rows
        assert a == Node(a.id, ["P", "Q"], {"name": "a", "n": 1})
        assert k == Edge(k.id, "K", a.id, b.id, {"w": 2})
        assert b == Node(b.id, ["R"], {})
        assert p == Path([a, b], [k])

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_node_id_is_a_query_parameter(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {v: 1}), (:P {v: 2})")
        ((node,),) = (
            await glide_graph.ro_query(
                glide_client, graph, "MATCH (p:P {v: 2}) RETURN p"
            )
        ).rows
        result = await glide_graph.ro_query(
            glide_client,
            graph,
            "MATCH (p) WHERE id(p) = $id RETURN p.v",
            params={"id": node.id},
        )
        assert result.rows == [[2]]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    @pytest.mark.parametrize(
        "read_only, name_suffix, query, error",
        [
            # The server's error: the graph exists, so it is the read-only one.
            pytest.param(True, "", "CREATE ()", "read-only", id="server"),
            # Refused before sending: FalkorDB would cut the name at the NUL.
            pytest.param(
                False,
                "\x00x",
                "RETURN 1",
                "graph name can't contain a NUL byte",
                id="refused",
            ),
            # A value core can't decode yet.
            pytest.param(
                False,
                "",
                "CREATE (n:N {p: point({latitude: 1, longitude: 2})}) RETURN n.p",
                "row 1, column 1.*point",
                id="undecodable",
            ),
        ],
    )
    async def test_graph_query_errors(
        self,
        glide_client: TGlideClient,
        read_only: bool,
        name_suffix: str,
        query: str,
        error: str,
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:Seed)")
        call = glide_graph.ro_query if read_only else glide_graph.query
        with pytest.raises(RequestError, match=error):
            await call(glide_client, graph + name_suffix, query)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_raw_command_keeps_its_raw_reply(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        reply = await glide_client.custom_command(
            ["GRAPH.QUERY", graph, "RETURN 1 AS one"]
        )
        assert isinstance(reply, list)
        assert reply[0] == [b"one"]
        assert reply[1] == [[1]]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_bytes_name_and_unicode_values(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        # Not valid UTF-8: a graph name is a key, so any bytes work.
        graph = f"py-graph-{get_random_string(8)}-".encode() + b"\xff\xfe"
        result = await glide_graph.query(
            glide_client,
            graph,
            "CREATE (:P {s: 'h\u00e9llo \u2713'}) RETURN 'h\u00e9llo \u2713' AS s",
        )
        assert result.rows == [["h\u00e9llo \u2713"]]
        result = await glide_graph.ro_query(
            glide_client, graph, "MATCH (p:P) RETURN p.s"
        )
        assert result.rows == [["h\u00e9llo \u2713"]]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_parameters_of_every_type_round_trip(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        result = await glide_graph.query(
            glide_client,
            graph,
            "RETURN $n, $b, $min, $max, $d, $s, $l, $t, $m",
            params=EVERY_TYPE,
        )
        assert result.rows == [
            [None, True, -(2**63), 2**63 - 1, 1.0, TEXT, [1, "a", None]]
            + [[1, "a"], {"z": 1, "a b": [2.5], "y": {"x": [None]}}]
        ]
        assert type(result.rows[0][4]) is float
        assert list(result.rows[0][8]) == ["z", "a b", "y"]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_ro_query_carries_parameters(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {v: 1}), (:P {v: 2})")
        result = await glide_graph.ro_query(
            glide_client, graph, "MATCH (p:P {v: $v}) RETURN p.v", params={"v": 2}
        )
        assert result.rows == [[2]]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_syntax_error_hides_parameter_values(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        with pytest.raises(RequestError) as info:
            await glide_graph.query(
                glide_client, graph, "RETURN $p +", params={"p": SECRET}
            )
        assert SECRET not in str(info.value)
        assert "CYPHER … " in str(info.value)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    @pytest.mark.parametrize("options, error", REFUSED, ids=REFUSED_IDS)
    async def test_graph_refused_option_fails_before_sending_without_its_value(
        self, glide_client: TGlideClient, options: dict, error: str
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        with pytest.raises(RequestError, match=error) as info:
            await glide_graph.query(glide_client, graph, "RETURN $x", **options)
        assert str(2**63) not in str(info.value)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_slow_read_fails_at_the_request_timeout(
        self, request, cluster_mode: bool, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        client = await impatient_client(request, cluster_mode)
        try:
            with pytest.raises(TimeoutError):
                await glide_graph.query(
                    client, f"py-graph-{get_random_string(8)}", SLOW
                )
        finally:
            await client.close()

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    @pytest.mark.parametrize("read_only", [False, True], ids=["query", "ro_query"])
    async def test_graph_server_timeout_extends_the_clients_wait(
        self, request, cluster_mode: bool, read_only: bool, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        call = glide_graph.ro_query if read_only else glide_graph.query
        graph = f"py-graph-{get_random_string(8)}"
        # ro_query needs the graph to exist.
        await glide_graph.query(glide_client, graph, "CREATE (:Seed)")
        client = await impatient_client(request, cluster_mode)
        try:
            result = await call(client, graph, SLOW, server_timeout=10000)
            assert result.rows == [[60000000]]
        finally:
            await client.close()

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_short_server_timeout_ends_in_falkordbs_error(
        self, request, cluster_mode: bool, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        # ro_query needs the graph to exist.
        await glide_graph.query(glide_client, graph, "CREATE (:Seed)")
        client = await impatient_client(request, cluster_mode)
        try:
            # FalkorDB stops the read itself: its error, not the client's timeout.
            with pytest.raises(RequestError, match="timed out") as info:
                await glide_graph.ro_query(client, graph, SLOW, server_timeout=20)
            assert not isinstance(info.value, TimeoutError)
        finally:
            await client.close()

    # ---- Server-wide calls: GRAPH.LIST and GRAPH.CONFIG ----------------------

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_list_includes_every_graph(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        # One graph per hash tag, so a cluster merges several primaries' lists.
        graphs = [f"{{{tag}}}py-graph-{get_random_string(8)}" for tag in "bca"]
        for graph in graphs:
            await glide_graph.query(glide_client, graph, "RETURN 1")
        names = await glide_graph.list(glide_client)
        assert {g.encode() for g in graphs} <= set(names)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    @pytest.mark.parametrize(
        "name, expected_type",
        [("cache_size", int), ("IMPORT_FOLDER", bytes)],
        ids=["integer", "text"],
    )
    async def test_graph_config_get_reads_a_setting(
        self, glide_client: TGlideClient, name: str, expected_type: type
    ):
        await require_graph_module(glide_client)
        value = await glide_graph.config_get(glide_client, name)
        raw = await glide_client.custom_command(["GRAPH.CONFIG", "GET", name])
        assert isinstance(value, expected_type)
        assert isinstance(raw, list) and raw[1] == value

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_config_get_all_reads_every_setting(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        every = await glide_graph.config_get_all(glide_client)
        raw = await glide_client.custom_command(["GRAPH.CONFIG", "GET", "CACHE_SIZE"])
        assert isinstance(every, dict) and isinstance(raw, list)
        assert every[b"CACHE_SIZE"] == raw[1]
        assert isinstance(every[b"IMPORT_FOLDER"], bytes)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_config_get_refuses_star(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        with pytest.raises(RequestError, match="use config_get_all"):
            await glide_graph.config_get(glide_client, "*")

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    @pytest.mark.parametrize(
        "call",
        [
            lambda c: glide_graph.config_get(c, "NO_SUCH_FIELD"),
            lambda c: glide_graph.config_set(c, "NO_SUCH_FIELD", 1),
        ],
        ids=["get", "set"],
    )
    async def test_graph_config_of_an_unknown_setting_is_falkordbs_error(
        self, glide_client: TGlideClient, call
    ):
        await require_graph_module(glide_client)
        with pytest.raises(RequestError, match="configuration field"):
            await call(glide_client)

    @pytest.mark.parametrize("cluster_mode", [True])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_routed_config_get_is_one_value_per_node(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        assert isinstance(glide_client, GlideClusterClient)
        raw = await glide_client.custom_command(
            ["GRAPH.CONFIG", "GET", "CACHE_SIZE"], AllNodes()
        )
        per_node = await glide_graph.config_get(
            glide_client, "CACHE_SIZE", route=AllNodes()
        )
        assert isinstance(raw, dict) and isinstance(per_node, dict)
        assert set(per_node) == set(raw)
        assert all(isinstance(v, int) for v in per_node.values())

    @pytest.mark.parametrize("cluster_mode", [True])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_routed_config_get_to_one_node_is_its_value(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        value = await glide_graph.config_get(
            glide_client, "CACHE_SIZE", route=RandomNode()
        )
        assert isinstance(value, int)

    @pytest.mark.parametrize("cluster_mode", [True])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_routed_config_get_all_is_each_nodes_settings(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        every = await glide_graph.config_get_all(glide_client, route=AllPrimaries())
        assert isinstance(every, dict) and len(every) == 3
        assert all(isinstance(m, dict) and b"CACHE_SIZE" in m for m in every.values())

    @pytest.mark.parametrize("cluster_mode", [False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_standalone_client_ignores_the_route(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        value = await glide_graph.config_get(
            glide_client, "CACHE_SIZE", route=AllNodes()
        )
        assert isinstance(value, int)

    @pytest.mark.xdist_group("graph_config")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_config_set_changes_every_node(
        self, cluster_mode: bool, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        try:
            assert await glide_graph.config_set(glide_client, FIELD, 999) == "OK"
            if cluster_mode:
                seen = await glide_graph.config_get(
                    glide_client, FIELD, route=AllNodes()
                )
                assert isinstance(seen, dict) and len(seen) == 6
                assert set(seen.values()) == {999}
            else:
                assert await glide_graph.config_get(glide_client, FIELD) == 999
        finally:
            await glide_graph.config_set(glide_client, FIELD, FIELD_DEFAULT)

    @pytest.mark.xdist_group("graph_config")
    @pytest.mark.parametrize("cluster_mode", [True])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_routed_config_set_changes_only_those_nodes(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        try:
            await glide_graph.config_set(glide_client, FIELD, 998, route=AllPrimaries())
            seen = await glide_graph.config_get(glide_client, FIELD, route=AllNodes())
            assert isinstance(seen, dict)
            assert sorted(seen.values()) == [998] * 3 + [FIELD_DEFAULT] * 3
        finally:
            await glide_graph.config_set(glide_client, FIELD, FIELD_DEFAULT)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_config_set_of_a_fixed_setting_is_falkordbs_error(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        with pytest.raises(RequestError, match="cannot be set at run-time"):
            await glide_graph.config_set(glide_client, "THREAD_COUNT", 2)

    @pytest.mark.parametrize(
        "cluster_mode", [True, False], ids=["cluster", "standalone"]
    )
    async def test_graph_schema_cache_metrics_start_at_zero(
        self, request, cluster_mode: bool
    ):
        # A client of its own: the fixture's client is shared between tests. No
        # request is sent, so the protocol and the graph module don't matter.
        client = await create_client(request, cluster_mode)
        try:
            assert client.get_graph_schema_cache_metrics() == GraphSchemaCacheMetrics(
                hits=0, misses=0, replacements=0, evictions=0, entries=0
            )
        finally:
            await client.close()

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_schema_cache_counts_a_miss_then_hits(
        self, request, cluster_mode: bool, protocol, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:A)")
        client = await create_client(request, cluster_mode, protocol=protocol)
        try:
            for _ in range(3):
                await glide_graph.ro_query(client, graph, "MATCH (a:A) RETURN a")
            assert client.get_graph_schema_cache_metrics() == GraphSchemaCacheMetrics(
                hits=2, misses=1, replacements=0, evictions=0, entries=1
            )
        finally:
            await client.close()

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_schema_cache_of_one_graph_evicts_the_others(
        self, request, cluster_mode: bool, protocol, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        client = await create_client(
            request, cluster_mode, protocol=protocol, graph_schema_cache_size=1
        )
        try:
            for _ in range(3):
                graph = f"py-graph-{get_random_string(8)}"
                await glide_graph.query(client, graph, "CREATE (:A)")
            assert client.get_graph_schema_cache_metrics() == GraphSchemaCacheMetrics(
                hits=0, misses=3, replacements=0, evictions=2, entries=1
            )
        finally:
            await client.close()

    # ---- UDF libraries: GRAPH.UDF --------------------------------------------
    # Every library is server-wide and each test flushes them all, so the UDF
    # tests run in one xdist group.

    @pytest.mark.xdist_group("graph_udf")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_udf_list_filters_by_name_with_the_code(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        await flush_udfs(glide_client)
        try:
            await glide_graph.udf_load(glide_client, "lib1", SCRIPT_F)
            await glide_graph.udf_load(glide_client, b"lib2", SCRIPT_G)
            listed = await glide_graph.udf_list(
                glide_client, library=b"lib2", with_code=True
            )
            assert listed == [GraphUdfLibrary("lib2", ["g"], SCRIPT_G)]
        finally:
            await flush_udfs(glide_client)

    @pytest.mark.xdist_group("graph_udf")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_udf_load_with_replace_passes_the_flag(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        await flush_udfs(glide_client)
        try:
            await glide_graph.udf_load(glide_client, "lib", SCRIPT_F)
            # Without the flag, FalkorDB refuses to load `lib` again.
            await glide_graph.udf_load(glide_client, "lib", SCRIPT_G, replace=True)
            assert await glide_graph.udf_list(glide_client) == [
                GraphUdfLibrary("lib", ["g"], None)
            ]
        finally:
            await flush_udfs(glide_client)

    @pytest.mark.xdist_group("graph_udf")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_udf_delete_removes_one_library(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        await flush_udfs(glide_client)
        try:
            await glide_graph.udf_load(glide_client, "lib1", SCRIPT_F)
            await glide_graph.udf_load(glide_client, "lib2", SCRIPT_G)
            assert await glide_graph.udf_delete(glide_client, "lib1") == "OK"
            assert await glide_graph.udf_list(glide_client) == [
                GraphUdfLibrary("lib2", ["g"], None)
            ]
        finally:
            await flush_udfs(glide_client)

    @pytest.mark.xdist_group("graph_udf")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_udf_flush_removes_every_library(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        await flush_udfs(glide_client)
        try:
            await glide_graph.udf_load(glide_client, "lib1", SCRIPT_F)
            await glide_graph.udf_load(glide_client, "lib2", SCRIPT_G)
            assert await glide_graph.udf_flush(glide_client) == "OK"
            assert await glide_graph.udf_list(glide_client) == []
        finally:
            await flush_udfs(glide_client)

    @pytest.mark.xdist_group("graph_udf")
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_loading_an_existing_udf_library_is_falkordbs_error(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        await flush_udfs(glide_client)
        try:
            await glide_graph.udf_load(glide_client, "lib", SCRIPT_F)
            with pytest.raises(RequestError, match="already registered"):
                await glide_graph.udf_load(glide_client, "lib", SCRIPT_G)
        finally:
            await flush_udfs(glide_client)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_udf_library_name_glide_refuses_is_not_sent(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        # Sent, FalkorDB would read the name as its flag and list every
        # library.
        with pytest.raises(RequestError, match="can't be listed by name"):
            await glide_graph.udf_list(glide_client, library="withcode")
