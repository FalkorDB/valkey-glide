# Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
"""Glide module for FalkorDB graph commands (`GRAPH.*`).

The graph name is an argument of every call, as a key is for `glide_json`.
glide-core builds each server command and decodes FalkorDB's reply, so results
hold Python values, not raw replies.

Examples:

    >>> from glide import glide_graph
    >>> result = await glide_graph.query(client, "social", "UNWIND range(1, 3) AS n RETURN n")
    >>> [row[0] for row in result]
        [1, 2, 3]
    >>> result.statistics.nodes_created
        0

Raw `GRAPH.*` commands sent with `custom_command` keep FalkorDB's raw replies.

This version decodes null, string, integer, boolean, double, list and map
values, and nodes, edges and paths as `Node`, `Edge` and `Path`. A node's or
an edge's `properties` keep the graph's property-key order: the order in which
each key first appeared in the graph. The server reuses the IDs of deleted
entities. A query that returns a point, a vector or a temporal value fails with
a `RequestError` that gives the cell's row and column by position, counting
from 1. The query still runs on the server, so a write is applied even when its
result can't be decoded: return the value's parts (`p.latitude`) instead.

Example:
    >>> result = await glide_graph.ro_query(client, "social", "MATCH (p:Person) RETURN p")
    >>> node = result.rows[0][0]
    >>> node.labels, node.properties["name"]
        (['Person'], 'Alice')

Typed queries need FalkorDB 6.2.0 or later; on an older server they fail with
"server does not support SCHEMA_HASH" after the query ran.

GLIDE's reply parser caps a reply at 100 nested RESP levels, and a list or map
in the compact reply takes two, so a value can nest at most 48 lists or maps. A
deeper value fails only that call, with a `RequestError`, after the query has
run on the server, so sending it again runs it again.

Parameters are passed as `params=`, a mapping referred to as `$name` in the
query. A FalkorDB syntax error shows the query with `CYPHER … ` in place of
the parameters, so it doesn't quote their values:

    >>> result = await glide_graph.ro_query(
    ...     client, "social", "MATCH (p:Person {name: $name}) RETURN p.age",
    ...     params={"name": "Alice"})

Without `server_timeout=` a call waits for the client's request timeout. With
it, FalkorDB stops a read that runs longer, and the call fails with
FalkorDB's error, a `RequestError`; the client waits for that timeout plus
0.5 s instead of its request timeout. A query that outlasts the client's wait fails with
a `TimeoutError` while it keeps running on the server, so a write's outcome is
then unknown. FalkorDB enforces a write's timeout only when the server sets
`TIMEOUT_DEFAULT` or `TIMEOUT_MAX`, so a write can still commit after the
client gave up.

A graph name or a query that holds a NUL byte is refused before anything is
sent, since FalkorDB would cut it there. While a raw `MULTI` is open on the
client, a graph call fails, normally before it is sent. If the client missed
the `MULTI` and the server queued the query, the call fails all the same, and
`EXEC` runs the query.

Graph queries can't be added to a batch yet; use raw `GRAPH.*` commands there.

Server-wide calls take no graph name: `list` lists the graphs (from every
primary of a cluster), and `config_get`, `config_get_all` and `config_set`
read and change FalkorDB's settings. A cluster client reads a setting from a
random node and changes it on every node, replicas included, since FalkorDB
doesn't replicate it; the config calls take `route=` to pick the nodes.
"""

from typing import Any, Dict, List, Mapping, Optional, Union, cast

from glide_shared.commands.server_modules.graph import (
    GraphResult,
    TConfigValue,
    _config_get_reply,
    _decode_query_reply,
    _GraphRequest,
)
from glide_shared.constants import TOK, TClusterResponse, TEncodable
from glide_shared.routes import Route

from ..glide_client import TGlideClient


async def query(
    client: TGlideClient,
    graph: TEncodable,
    query: str,
    *,
    params: Optional[Mapping[str, Any]] = None,
    server_timeout: Optional[int] = None,
) -> GraphResult:
    """
    Runs a Cypher query on `graph` (`GRAPH.QUERY`), on the primary that owns the
    graph's key.

    A `glide.TimeoutError` or `glide.ConnectionError` after a write was sent
    means its outcome is unknown: check before retrying.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        query (str): The Cypher query. It refers to parameters as `$name`.
        params (Optional[Mapping[str, Any]]): The query's parameters, by name.
            Values may be None, bool, int, float, str, a list or tuple of
            values, or a mapping with str keys; any other type raises
            `TypeError`. glide-core checks names and values: an empty name,
            a backtick or NUL byte in a name or map key, a repeated name or
            map key, a NaN, infinite or subnormal float, an int outside 64
            bits or nesting past 100 levels raises `RequestError`, which
            never holds the value.
        server_timeout (Optional[int]): FalkorDB's `TIMEOUT` for the query,
            in milliseconds. A bool or non-int raises `TypeError`; 0 or
            less raises `RequestError`. The client then waits for it plus
            0.5 s instead of its request timeout. FalkorDB enforces a
            write's timeout only when the server sets `TIMEOUT_DEFAULT` or
            `TIMEOUT_MAX`.

    Returns:
        GraphResult: The columns, rows and statistics.

    Examples:
        >>> result = await glide_graph.query(client, "social", "CREATE (:Person {name: 'Alice'})")
        >>> result.statistics.nodes_created
            1
    """
    reply = await client._graph_command(
        _GraphRequest.query(graph, query, params, server_timeout)
    )
    return _decode_query_reply(reply)


async def ro_query(
    client: TGlideClient,
    graph: TEncodable,
    query: str,
    *,
    params: Optional[Mapping[str, Any]] = None,
    server_timeout: Optional[int] = None,
) -> GraphResult:
    """
    Runs a read-only Cypher query on `graph` (`GRAPH.RO_QUERY`). It follows the
    client's read-from setting, so it may run on a replica. The server rejects a
    query that writes, and a graph that doesn't exist.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        query (str): The Cypher query. It refers to parameters as `$name`.
        params (Optional[Mapping[str, Any]]): The query's parameters, by name.
            Values may be None, bool, int, float, str, a list or tuple of
            values, or a mapping with str keys; any other type raises
            `TypeError`. glide-core checks names and values: an empty name,
            a backtick or NUL byte in a name or map key, a repeated name or
            map key, a NaN, infinite or subnormal float, an int outside 64
            bits or nesting past 100 levels raises `RequestError`, which
            never holds the value.
        server_timeout (Optional[int]): FalkorDB's `TIMEOUT` for the query,
            in milliseconds. A bool or non-int raises `TypeError`; 0 or
            less raises `RequestError`. The client then waits for it plus
            0.5 s instead of its request timeout. FalkorDB enforces a
            write's timeout only when the server sets `TIMEOUT_DEFAULT` or
            `TIMEOUT_MAX`.

    Returns:
        GraphResult: The columns, rows and statistics.

    Examples:
        >>> result = await glide_graph.ro_query(client, "social", "MATCH (p:Person) RETURN p.name AS name")
        >>> result.as_dicts()
            [{'name': 'Alice'}]
    """
    reply = await client._graph_command(
        _GraphRequest.ro_query(graph, query, params, server_timeout)
    )
    return _decode_query_reply(reply)


async def list(client: TGlideClient) -> List[bytes]:
    """
    Lists the graphs (`GRAPH.LIST`). A cluster client asks every primary and
    merges their lists.

    Args:
        client (TGlideClient): The client to execute the command.

    Returns:
        List[bytes]: The graph names.

    Examples:
        >>> await glide_graph.list(client)
            [b'social']
    """
    return cast(List[bytes], await client._graph_command(_GraphRequest.list_graphs()))


async def config_get(
    client: TGlideClient,
    name: TEncodable,
    *,
    route: Optional[Route] = None,
) -> TClusterResponse[TConfigValue]:
    """
    Reads one FalkorDB setting (`GRAPH.CONFIG GET`), from a random node on a
    cluster client unless `route` is given.

    Args:
        client (TGlideClient): The client to execute the command.
        name (TEncodable): The setting, such as `TIMEOUT_DEFAULT`, in any
            case. `*` raises `RequestError`: use `config_get_all`.
        route (Optional[Route]): The nodes to read on a cluster client; a
            standalone client ignores it.

    Returns:
        TClusterResponse[TConfigValue]: The value, an int or bytes for a text
        setting. Under a multi-node route, a dict from each node's address
        (bytes) to its value.

    Examples:
        >>> await glide_graph.config_get(client, "TIMEOUT_DEFAULT")
            0
        >>> await glide_graph.config_get(client, "TIMEOUT_DEFAULT", route=AllNodes())
            {b'127.0.0.1:7000': 0, b'127.0.0.1:7001': 0, ...}
    """
    reply = await client._graph_command(_GraphRequest.config_get(name), route)
    return _config_get_reply(reply)


async def config_get_all(
    client: TGlideClient,
    *,
    route: Optional[Route] = None,
) -> TClusterResponse[Dict[bytes, TConfigValue]]:
    """
    Reads every FalkorDB setting (`GRAPH.CONFIG GET *`), from a random node on
    a cluster client unless `route` is given.

    Args:
        client (TGlideClient): The client to execute the command.
        route (Optional[Route]): The nodes to read on a cluster client; a
            standalone client ignores it.

    Returns:
        TClusterResponse[Dict[bytes, TConfigValue]]: Each setting's value by
        name. Under a multi-node route, a dict from each node's address
        (bytes) to that dict.

    Examples:
        >>> (await glide_graph.config_get_all(client))[b"CACHE_SIZE"]
            25
    """
    reply = await client._graph_command(_GraphRequest.config_get("*"), route)
    return cast(TClusterResponse[Dict[bytes, TConfigValue]], reply)


async def config_set(
    client: TGlideClient,
    name: TEncodable,
    value: Union[int, TEncodable],
    *,
    route: Optional[Route] = None,
) -> TOK:
    """
    Changes a FalkorDB setting (`GRAPH.CONFIG SET`) on every node, replicas
    included, unless `route` is given, because FalkorDB doesn't replicate it
    (a standalone client: the primary and the replicas it knows). If any node
    refuses, the call raises, but the nodes that accepted keep the new value.
    A restarted node goes back to its module arguments.

    Args:
        client (TGlideClient): The client to execute the command.
        name (TEncodable): The setting, such as `TIMEOUT_DEFAULT`.
        value (Union[int, TEncodable]): The new value. A bool or another type
            raises `TypeError`. A setting that can't change at run time, or a
            value FalkorDB can't parse, raises `RequestError`.
        route (Optional[Route]): The nodes to change on a cluster client; a
            standalone client ignores it.

    Returns:
        TOK: "OK".

    Examples:
        >>> await glide_graph.config_set(client, "TIMEOUT_DEFAULT", 1000)
            'OK'
    """
    request = _GraphRequest.config_set(name, value)
    return cast(TOK, await client._graph_command(request, route))
