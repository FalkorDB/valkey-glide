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

`create_index`, `drop_index` and `list_indices` manage range indexes, built
with `glide_graph.RangeIndex(glide_graph.node("Person"), ["name", "age"])` or
`glide_graph.edge("KNOWS")`; the index types live in this module.
Full-text, vector and CCH indexes come in a later version; `list_indices`
shows full-text and vector indexes as `UnsupportedIndex` entries.

`create_constraint`, `drop_constraint` and `list_constraints` manage unique
and mandatory constraints, built with
`glide_graph.Constraint.unique(glide_graph.node("Person"), ["email"])` or
`glide_graph.Constraint.mandatory(...)`; the constraint types live in this
module too. A unique constraint needs a range index on the same properties
first.
"""

from typing import Any, List, Mapping, Optional, cast

from glide_shared.commands.server_modules.graph import (
    Constraint,
    ConstraintStatus,
    Entity,
    GraphConstraint,
    GraphIndex,
    GraphResult,
    IndexState,
    IndexStatus,
    RangeIndex,
    TConstraint,
    TIndex,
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
from glide_shared.constants import TOK, TEncodable

from ..glide_client import TGlideClient

__all__ = [
    "query",
    "ro_query",
    "create_index",
    "drop_index",
    "list_indices",
    "create_constraint",
    "drop_constraint",
    "list_constraints",
    # Index types and builders, here rather than at the package root.
    "Entity",
    "GraphIndex",
    "IndexState",
    "IndexStatus",
    "RangeIndex",
    "TIndex",
    "UnsupportedIndex",
    "edge",
    "node",
    # Constraint types, here rather than at the package root.
    "Constraint",
    "ConstraintStatus",
    "GraphConstraint",
    "TConstraint",
    "UnsupportedConstraint",
]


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


async def create_index(client: TGlideClient, graph: TEncodable, index: TIndex) -> TOK:
    """
    Creates an index on `graph` (`CREATE INDEX` through `GRAPH.QUERY`),
    creating the graph if it doesn't exist. FalkorDB creates the index of every
    property, or none: one that exists already raises FalkorDB's
    `RequestError`, which can name the label and the properties. It returns
    before the index is built; `list_indices` shows its progress.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        index (TIndex): A `RangeIndex`, or a listed `GraphIndex`.

        A value of another type raises `TypeError` before sending.
        glide-core refuses before sending, with a `RequestError` that gives
        positions and never names: a range index with no properties or one
        given twice, an empty name or one with a backtick or a NUL byte, an
        `UnsupportedIndex`, or a graph name with a NUL byte.

    Returns:
        TOK: "OK".

    Examples:
        >>> index = glide_graph.RangeIndex(glide_graph.node("Person"), ["name", "age"])
        >>> await glide_graph.create_index(client, "social", index)
            'OK'
    """
    request = _GraphRequest.create_index(graph, index)
    return cast(TOK, await client._graph_command(request))


async def drop_index(client: TGlideClient, graph: TEncodable, index: TIndex) -> TOK:
    """
    Drops an index from `graph` (`DROP INDEX` through `GRAPH.QUERY`).
    FalkorDB drops the index of every property, or none: one without an index
    raises FalkorDB's `RequestError`. A listed `GraphIndex` drops as is, and
    holds every range index on its label or type. On a graph that doesn't
    exist the call raises, and FalkorDB 6.4 still creates the graph, empty.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        index (TIndex): A `RangeIndex`, or a listed `GraphIndex`. A listed
            `UnsupportedIndex` raises glide-core's `RequestError` before
            sending.

        Refused before sending as `create_index` refuses.

    Returns:
        TOK: "OK".

    Examples:
        >>> for listed in await glide_graph.list_indices(client, "social"):
        ...     if isinstance(listed.index, glide_graph.RangeIndex):
        ...         await glide_graph.drop_index(client, "social", listed)
    """
    request = _GraphRequest.drop_index(graph, index)
    return cast(TOK, await client._graph_command(request))


async def list_indices(client: TGlideClient, graph: TEncodable) -> List[GraphIndex]:
    """
    Lists `graph`'s indexes (`CALL db.indexes()` through `GRAPH.RO_QUERY`):
    one `GraphIndex` per label or type and kind. An index this client can't
    create or drop yet (full-text, vector) is an `UnsupportedIndex`. A graph
    that doesn't exist raises FalkorDB's `RequestError`, and isn't created.
    It follows the client's read-from setting, so a replica may not list an
    index just created.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key. Another type raises
            `TypeError` before sending.

    Returns:
        List[GraphIndex]: The indexes. A reply this client can't read raises
        `RequestError`, which never quotes a name.

    Examples:
        >>> [listed.index for listed in await glide_graph.list_indices(client, "social")]
            [RangeIndex(on=Entity(kind='NODE', name='Person'), properties=('name', 'age'))]
    """
    request = _GraphRequest.list_indices(graph)
    return _list_indices_reply(await client._graph_command(request))


async def create_constraint(
    client: TGlideClient, graph: TEncodable, constraint: TConstraint
) -> ConstraintStatus:
    """
    Creates a unique or mandatory constraint on `graph`
    (`GRAPH.CONSTRAINT CREATE`), creating the graph if it doesn't exist.
    It returns `ConstraintStatus.PENDING` at once, even for a constraint the
    existing data will fail, or the re-create of a failed one (which stays
    `FAILED`): FalkorDB checks the data afterwards, and `list_constraints`
    shows `UNDER_CONSTRUCTION`, then `OPERATIONAL` or `FAILED`.

    A unique constraint needs a range index on the same properties first
    (`create_index`); while the constraint stands, FalkorDB refuses to drop
    that index. FalkorDB's errors pass through as `RequestError` and may
    quote the label, type or property name: a missing index, a constraint
    that exists, a name that isn't an ASCII identifier (FalkorDB 6.4 accepts
    only letters, digits and `_`, not starting with a digit, here, though
    indexes take any name).

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        constraint (TConstraint): A `Constraint`, or a listed
            `GraphConstraint`.

        A value of another type raises `TypeError` before sending.
        glide-core refuses before sending, with a `RequestError` that gives
        positions and never names: no properties or one given twice, an empty
        name or one with a backtick or a NUL byte, an
        `UnsupportedConstraint`, or a graph name with a NUL byte.

    Returns:
        ConstraintStatus: `PENDING`, or `UNKNOWN` for a status this client
        doesn't know.

    Examples:
        >>> person_email = (glide_graph.node("Person"), ["email"])
        >>> await glide_graph.create_index(
        ...     client, "social", glide_graph.RangeIndex(*person_email)
        ... )
            'OK'
        >>> await glide_graph.create_constraint(
        ...     client, "social", glide_graph.Constraint.unique(*person_email)
        ... )
            <ConstraintStatus.PENDING: 'PENDING'>
    """
    request = _GraphRequest.create_constraint(graph, constraint)
    return _created_constraint_status(await client._graph_command(request))


async def drop_constraint(
    client: TGlideClient, graph: TEncodable, constraint: TConstraint
) -> TOK:
    """
    Drops a constraint from `graph` (`GRAPH.CONSTRAINT DROP`). A listed
    `GraphConstraint` drops as is, whatever its status. One that doesn't
    exist raises FalkorDB's `RequestError`; on a graph that doesn't exist the
    call raises and creates nothing.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key.
        constraint (TConstraint): A `Constraint`, or a listed
            `GraphConstraint`. A listed `UnsupportedConstraint` raises
            glide-core's `RequestError` before sending.

        Refused before sending as `create_constraint` refuses.

    Returns:
        TOK: "OK".

    Examples:
        >>> for listed in await glide_graph.list_constraints(client, "social"):
        ...     if listed.status == glide_graph.ConstraintStatus.FAILED:
        ...         await glide_graph.drop_constraint(client, "social", listed)
    """
    request = _GraphRequest.drop_constraint(graph, constraint)
    return cast(TOK, await client._graph_command(request))


async def list_constraints(
    client: TGlideClient, graph: TEncodable
) -> List[GraphConstraint]:
    """
    Lists `graph`'s constraints (`CALL db.constraints()` through
    `GRAPH.RO_QUERY`), with their status. A constraint of a kind, or on an
    entity type, this client doesn't know is an `UnsupportedConstraint`. A
    graph that doesn't exist raises FalkorDB's `RequestError`, and isn't
    created. It follows the client's read-from setting, so a replica may not
    list a constraint just created.

    Args:
        client (TGlideClient): The client to execute the command.
        graph (TEncodable): The graph name, a key. Another type raises
            `TypeError` before sending.

    Returns:
        List[GraphConstraint]: The constraints. A reply this client can't
        read raises `RequestError`, which never quotes a name.

    Examples:
        >>> await glide_graph.list_constraints(client, "social")
            [GraphConstraint(constraint=Constraint(kind='UNIQUE', on=Entity(kind='NODE', name='Person'), properties=('email',)), status=<ConstraintStatus.OPERATIONAL: 'OPERATIONAL'>)]
    """
    request = _GraphRequest.list_constraints(graph)
    return _list_constraints_reply(await client._graph_command(request))
