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

`delete` and `copy` delete and copy whole graphs. On a cluster client a copy's
two names must share a slot, through a hash tag such as `{social}` and
`{social}backup`.
"""

from typing import Any, Mapping, Optional, cast

from glide_shared.commands.server_modules.graph import (
    GraphResult,
    _decode_query_reply,
    _GraphRequest,
)
from glide_shared.constants import TOK, TEncodable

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


async def delete(client: TGlideClient, graph: TEncodable) -> TOK:
    """
    Deletes `graph` (`GRAPH.DELETE`) with its indexes and constraints, on the
    primary that owns its key, then drops the names the client cached for it in
    the selected database.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.

    Returns:
        TOK: A simple "OK" response.

    Raises:
        RequestError: Before anything is sent, for a NUL byte in the name,
            since FalkorDB would cut the name there and delete another graph.
            FalkorDB's error for a graph that doesn't exist ("Invalid graph
            operation on empty key") or a key of another type ("Existing: key
            has wrong Redis type").

    Examples:
        >>> await glide_graph.delete(client, "social")
            'OK'
    """
    return cast(TOK, await client._graph_command(_GraphRequest.delete(graph)))


async def copy(
    client: TGlideClient, source: TEncodable, destination: TEncodable
) -> TOK:
    """
    Copies graph `source` to a new graph `destination` (`GRAPH.COPY`): its
    nodes, edges, indexes and constraints.

    On a cluster client both names must hash to one slot: give them a shared
    hash tag, such as `{social}` and `{social}backup`.

    `GRAPH.COPY` takes no server timeout, so the call waits for the client's
    request timeout. A copy takes about 0.6 s per million nodes on FalkorDB
    6.4.1: copy a large graph on a client with a longer `request_timeout`. On
    a `TimeoutError` GLIDE stops waiting, but the server keeps copying.

    Args:
        client (TGlideClient): The client to execute the command.
        source (TEncodable): The graph to copy.
        destination (TEncodable): The new graph's name.

    Returns:
        TOK: A simple "OK" response.

    Raises:
        RequestError: Before anything is sent, for a NUL byte in either name.
            FalkorDB's error for a `destination` that exists, `source`
            included ("destination: key already exists"), a missing `source`
            ("Invalid graph operation on empty key"), or a key of another
            type, the destination included ("Existing: key has wrong Redis
            type"). On a cluster client, the server's `CROSSSLOT` error for
            names in different slots; nothing is copied.

    Examples:
        >>> await glide_graph.copy(client, "{social}", "{social}backup")
            'OK'
    """
    return cast(
        TOK, await client._graph_command(_GraphRequest.copy(source, destination))
    )
