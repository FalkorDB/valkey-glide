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
from glide import glide_graph
from glide.glide_client import TGlideClient
from glide_shared.config import ProtocolVersion
from glide_shared.exceptions import RequestError, TimeoutError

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


@pytest.mark.anyio
class TestGraph:
    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_query_plain_values(self, glide_client: TGlideClient):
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

        result = await glide_graph.ro_query(
            glide_client, graph, "MATCH (p:P) RETURN p.v AS v ORDER BY v"
        )
        assert [row[0] for row in result] == [1, 2]
        assert result.as_dicts() == [{"v": 1}, {"v": 2}]
        await glide_client.custom_command(["GRAPH.DELETE", graph])

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_query_errors(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        with pytest.raises(RequestError, match="empty key"):
            await glide_graph.ro_query(glide_client, graph, "RETURN 1")
        # Create the graph explicitly: the checks below need it to exist.
        await glide_graph.query(glide_client, graph, "CREATE (:Seed)")
        with pytest.raises(RequestError, match="by zero"):
            await glide_graph.query(glide_client, graph, "RETURN 1/0")
        with pytest.raises(RequestError, match="read-only"):
            await glide_graph.ro_query(glide_client, graph, "CREATE ()")
        with pytest.raises(RequestError, match="row 1, column 1.*node"):
            await glide_graph.query(glide_client, graph, "CREATE (n:N) RETURN n")
        # FalkorDB would cut either at the NUL; core refuses it before sending.
        with pytest.raises(RequestError, match="graph name can't contain a NUL byte"):
            await glide_graph.query(glide_client, graph + "\x00x", "RETURN 1")
        with pytest.raises(RequestError, match="query can't contain a NUL byte"):
            await glide_graph.query(glide_client, graph, "RETURN '\x00'")
        result = await glide_graph.ro_query(glide_client, graph, "RETURN 1 AS one")
        assert result.rows == [[1]]
        await glide_client.custom_command(["GRAPH.DELETE", graph])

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
        await glide_client.custom_command(["GRAPH.DELETE", graph])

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
        await glide_client.custom_command(["GRAPH.DELETE", graph])

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_parameters_round_trip(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        text = 'quote " backslash \\ nul \0 " RETURN 1 //'
        params = {
            "n": None,
            "b": True,
            "min": -(2**63),
            "max": 2**63 - 1,
            "d": 1.0,
            "s": text,
            "l": [1, "a", None],
            "m": {"z": 1, "a b": [2.5]},
        }
        result = await glide_graph.query(
            glide_client,
            graph,
            "RETURN $n, $b, $min, $max, $d, $s, $l, $m",
            params=params,
        )
        assert result.rows == [list(params.values())]
        assert type(result.rows[0][4]) is float
        assert list(result.rows[0][7]) == ["z", "a b"]

        secret = "secret-value-7f3a"
        with pytest.raises(RequestError) as info:
            await glide_graph.query(
                glide_client, graph, "RETURN $p +", params={"p": secret}
            )
        assert secret not in str(info.value)
        assert "CYPHER … " in str(info.value)
        # Value checks are core's: refused before sending, by position.
        with pytest.raises(RequestError, match="parameter 1: a double must be finite"):
            await glide_graph.query(
                glide_client, graph, "RETURN $x", params={"x": float("nan")}
            )
        with pytest.raises(RequestError) as info:
            await glide_graph.query(
                glide_client, graph, "RETURN $x", params={"x": 2**63}
            )
        assert str(2**63) not in str(info.value)
        result = await glide_graph.ro_query(
            glide_client, graph, "RETURN $x", params={"x": 7}
        )
        assert result.rows == [[7]]
        await glide_client.custom_command(["GRAPH.DELETE", graph])

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_server_timeout_extends_the_clients_wait(
        self, request, cluster_mode: bool, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        # About 1.2 s on FalkorDB 6.4: longer than the 200 ms request timeout.
        slow = "UNWIND range(1, 60000000) AS x RETURN count(x)"
        client = await create_client(
            request, cluster_mode=cluster_mode, request_timeout=200
        )
        try:
            with pytest.raises(TimeoutError):
                await glide_graph.query(client, graph, slow)
            result = await glide_graph.query(client, graph, slow, server_timeout=10000)
            assert result.rows == [[60000000]]
            result = await glide_graph.ro_query(
                client, graph, slow, server_timeout=10000
            )
            assert result.rows == [[60000000]]
            # FalkorDB stops the read itself: its error, not the client's timeout.
            with pytest.raises(RequestError, match="timed out") as info:
                await glide_graph.ro_query(client, graph, slow, server_timeout=20)
            assert not isinstance(info.value, TimeoutError)
            with pytest.raises(RequestError):
                await glide_graph.query(client, graph, "RETURN 1", server_timeout=0)
        finally:
            await glide_client.custom_command(["GRAPH.DELETE", graph])
            await client.close()
