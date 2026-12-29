# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""FalkorDB graph queries. Skipped unless the servers load the graph module, as
the ones `utils/start-falkordb-docker.sh` starts do:

    IMAGE=falkordb/falkordb:6.4.1 utils/start-falkordb-docker.sh
    source utils/.falkordb-endpoints.env
    python3 python/dev.py test --args -k graph \\
        --standalone-endpoints=${GRAPH_STANDALONE_ENDPOINTS%%,*} \\
        --cluster-endpoints=$GRAPH_CLUSTER_ENDPOINTS
"""

import asyncio
import os

import pytest
from glide import Edge, Node, Path, glide_graph
from glide.glide_client import TGlideClient
from glide_shared.config import ProtocolVersion
from glide_shared.constants import TEncodable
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


async def settled(client: TGlideClient, graph: TEncodable, listing, building) -> list:
    """`listing(client, graph)` once no entry is `building`: FalkorDB builds an
    index, and checks a constraint, after the create returns, even on an
    empty graph. Gives up after about 2 s."""
    for _ in range(100):
        listed = await listing(client, graph)
        if not any(building(entry) for entry in listed):
            return listed
        await asyncio.sleep(0.02)
    raise AssertionError(f"still building after 2 s: {listed!r}")


async def settled_indices(client: TGlideClient, graph: TEncodable) -> list:
    return await settled(
        client,
        graph,
        glide_graph.list_indices,
        lambda i: i.status.state == glide_graph.IndexState.UNDER_CONSTRUCTION,
    )


async def settled_constraints(client: TGlideClient, graph: TEncodable) -> list:
    return await settled(
        client,
        graph,
        glide_graph.list_constraints,
        lambda c: c.status == glide_graph.ConstraintStatus.UNDER_CONSTRUCTION,
    )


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
# About 1.2 s on FalkorDB 6.4: longer than the 200 ms request timeout.
SLOW = "UNWIND range(1, 60000000) AS x RETURN count(x)"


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

    # ---- Range indexes -------------------------------------------------------

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_create_index_then_list_shows_it(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        # Names that need quoting, and a property after another.
        on_node = glide_graph.RangeIndex(glide_graph.node("My Label"), ["名前", "age"])
        on_edge = glide_graph.RangeIndex(glide_graph.edge("KNOWS"), ["since"])
        assert await glide_graph.create_index(glide_client, graph, on_node) == "OK"
        assert await glide_graph.create_index(glide_client, graph, on_edge) == "OK"
        listed = await settled_indices(glide_client, graph)
        # Built once FalkorDB finishes, which can be after the create returns.
        operational = glide_graph.IndexStatus(
            glide_graph.IndexState.OPERATIONAL, None, None
        )
        assert [(i.index, i.status) for i in listed] == [
            (on_node, operational),
            (on_edge, operational),
        ]
        assert isinstance(listed[0].info, dict)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_drop_index_removes_it(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}".encode()
        index = glide_graph.RangeIndex(glide_graph.node("P"), ["a"])
        await glide_graph.create_index(glide_client, graph, index)
        assert await glide_graph.drop_index(glide_client, graph, index) == "OK"
        assert await glide_graph.list_indices(glide_client, graph) == []

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_a_listed_index_drops_as_is(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        # Two creates; the listing holds both properties in one index.
        for key in ("a", "b"):
            await glide_graph.create_index(
                glide_client,
                graph,
                glide_graph.RangeIndex(glide_graph.node("P"), [key]),
            )
        (listed,) = await glide_graph.list_indices(glide_client, graph)
        assert listed.index == glide_graph.RangeIndex(glide_graph.node("P"), ["a", "b"])
        await glide_graph.drop_index(glide_client, graph, listed)
        assert await glide_graph.list_indices(glide_client, graph) == []

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_a_duplicate_index_create_is_falkordbs_error(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        index = glide_graph.RangeIndex(glide_graph.node("P"), ["a"])
        await glide_graph.create_index(glide_client, graph, index)
        with pytest.raises(RequestError, match="already indexed"):
            await glide_graph.create_index(glide_client, graph, index)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_a_listed_fulltext_index_is_refused_before_sending(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(
            glide_client, graph, "CREATE FULLTEXT INDEX FOR (d:Doc) ON (d.text)"
        )
        listed = await glide_graph.list_indices(glide_client, graph)
        assert [i.index for i in listed] == [
            glide_graph.UnsupportedIndex("FULLTEXT", "NODE", "Doc", ["text"])
        ]
        with pytest.raises(
            RequestError, match="indexes of kind FULLTEXT can't be created or dropped"
        ) as info:
            await glide_graph.drop_index(glide_client, graph, listed[0])
        assert "Doc" not in str(info.value)
        assert await glide_graph.list_indices(glide_client, graph) == listed

    # ---- Constraints ---------------------------------------------------------

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_create_constraint_returns_pending(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        constraint = glide_graph.Constraint.mandatory(glide_graph.node("P"), ["a"])
        assert (
            await glide_graph.create_constraint(glide_client, graph, constraint)
            == glide_graph.ConstraintStatus.PENDING
        )

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    @pytest.mark.parametrize(
        "constraint",
        [
            glide_graph.Constraint.unique(glide_graph.node("Person"), ["email", "id"]),
            glide_graph.Constraint.mandatory(glide_graph.edge("KNOWS"), ["since"]),
        ],
        ids=["unique_node", "mandatory_edge"],
    )
    async def test_graph_created_constraints_are_listed_operational(
        self, glide_client: TGlideClient, constraint
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        if constraint.kind == "UNIQUE":
            # A unique constraint needs its range index first.
            index = glide_graph.RangeIndex(constraint.on, constraint.properties)
            await glide_graph.create_index(glide_client, graph, index)
        await glide_graph.create_constraint(glide_client, graph, constraint)
        assert await settled_constraints(glide_client, graph) == [
            glide_graph.GraphConstraint(
                constraint, glide_graph.ConstraintStatus.OPERATIONAL
            )
        ]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_drop_constraint_removes_it(self, glide_client: TGlideClient):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        constraint = glide_graph.Constraint.mandatory(glide_graph.node("P"), ["a"])
        await glide_graph.create_constraint(glide_client, graph, constraint)
        await settled_constraints(glide_client, graph)
        assert (
            await glide_graph.drop_constraint(glide_client, graph, constraint) == "OK"
        )
        assert await glide_graph.list_constraints(glide_client, graph) == []

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_a_listed_constraint_drops_as_is(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}".encode()
        constraint = glide_graph.Constraint.mandatory(glide_graph.node("P"), ["a"])
        await glide_graph.create_constraint(glide_client, graph, constraint)
        (listed,) = await settled_constraints(glide_client, graph)
        assert await glide_graph.drop_constraint(glide_client, graph, listed) == "OK"
        assert await glide_graph.list_constraints(glide_client, graph) == []

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_constraint_the_data_breaks_is_pending_then_listed_failed(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {a: 1})")
        constraint = glide_graph.Constraint.mandatory(glide_graph.node("P"), ["b"])
        # Pending all the same: FalkorDB checks the data afterwards.
        assert (
            await glide_graph.create_constraint(glide_client, graph, constraint)
            == glide_graph.ConstraintStatus.PENDING
        )
        assert await settled_constraints(glide_client, graph) == [
            glide_graph.GraphConstraint(constraint, glide_graph.ConstraintStatus.FAILED)
        ]

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_unique_constraint_without_its_index_is_falkordbs_error(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {a: 1})")
        constraint = glide_graph.Constraint.unique(glide_graph.node("P"), ["a"])
        with pytest.raises(RequestError, match="supporting exact-match index"):
            await glide_graph.create_constraint(glide_client, graph, constraint)
        assert await glide_graph.list_constraints(glide_client, graph) == []

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_drop_of_a_missing_constraint_is_falkordbs_error(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        await glide_graph.query(glide_client, graph, "CREATE (:P {a: 1})")
        constraint = glide_graph.Constraint.mandatory(glide_graph.node("P"), ["a"])
        with pytest.raises(RequestError, match="no such constraint"):
            await glide_graph.drop_constraint(glide_client, graph, constraint)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    @pytest.mark.parametrize(
        "kind, entity_type, message",
        [
            ("EXISTS", "NODE", "constraints of kind EXISTS can't be created or dropped by this client yet"),
            ("UNIQUE", "HYPEREDGE", "a constraint on this entity type can't be created or dropped by this client yet"),
        ],
        ids=["kind", "entity_type"],
    )  # fmt: skip
    async def test_graph_a_listed_unsupported_constraint_is_refused_as_on_the_rust_path(
        self, glide_client: TGlideClient, kind, entity_type, message
    ):
        # FalkorDB 6.4 lists no such constraint; this is the shape the
        # listing gives one, which glide-core refuses before sending.
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        listed = glide_graph.UnsupportedConstraint(kind, entity_type, "Doc", ["text"])
        with pytest.raises(RequestError, match=message) as info:
            await glide_graph.drop_constraint(glide_client, graph, listed)
        assert "Doc" not in str(info.value)

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP3])
    async def test_graph_constraint_listing_of_a_missing_graph_fails_and_creates_nothing(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        with pytest.raises(RequestError):
            await glide_graph.list_constraints(glide_client, graph)
        assert await glide_client.exists([graph]) == 0

    @pytest.mark.parametrize("cluster_mode", [True, False])
    @pytest.mark.parametrize("protocol", [ProtocolVersion.RESP2, ProtocolVersion.RESP3])
    async def test_graph_constraint_with_a_repeated_property_is_refused_before_sending(
        self, glide_client: TGlideClient
    ):
        await require_graph_module(glide_client)
        graph = f"py-graph-{get_random_string(8)}"
        constraint = glide_graph.Constraint.unique(
            glide_graph.node("P"), [SECRET, SECRET]
        )
        with pytest.raises(
            RequestError, match="properties 1 and 2 are the same"
        ) as info:
            await glide_graph.create_constraint(glide_client, graph, constraint)
        assert SECRET not in str(info.value)
        # Nothing sent: a create would have created the graph.
        assert await glide_client.exists([graph]) == 0
