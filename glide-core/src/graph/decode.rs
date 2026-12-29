// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Decodes FalkorDB's compact query replies into [`GraphReply`].

use std::sync::Arc;

use super::error::{GraphError, GraphResult};
use super::schema::{NameKind, SchemaNames, resolve_names, take_schema_element};
use super::value::{
    DUPLICATE_KEY, GraphDate, GraphDateTime, GraphDuration, GraphEdge, GraphMap, GraphNode,
    GraphPath, GraphPoint, GraphReply, GraphStatistics, GraphString, GraphTime, GraphValue, tag,
};
use redis::{RedisResult, Value};

/// The deepest nesting of lists and maps the decoder follows. The parser
/// already caps a reply at 100 levels, two per compact list or map, so this
/// only bounds a `Value` built outside the parser.
const MAX_DEPTH: usize = 128;

/// A reply that doesn't decode. The server has run the query by then, as
/// [`GraphError::Undecodable`]'s message says: a write is not undone, and
/// sending it again repeats it.
fn decode_error(detail: String) -> GraphError {
    GraphError::Undecodable(detail)
}

/// `value`'s elements, its server error, or a decode error naming `what`.
fn array(value: Value, what: &str) -> GraphResult<Vec<Value>> {
    match value {
        Value::Array(items) => Ok(items),
        Value::ServerError(err) => Err(err.into()),
        other => Err(decode_error(format!(
            "expected {what} to be an array, got {}",
            kind(&other)
        ))),
    }
}

/// Decodes a compact `GRAPH.QUERY` or `GRAPH.RO_QUERY` reply:
/// `[header, rows, statistics]`, or `[statistics]` when the query has no
/// `RETURN` clause, each followed by the schema element when the query sent
/// `SCHEMA_HASH`. String values keep the reply's buffers: they are checked
/// for UTF-8 in place, not copied.
///
/// Nodes, edges and paths decode with the names in the reply's schema
/// element, so here only a reply that carries every name (or the hash 0 of
/// a graph without names) decodes them.
///
/// A server error in place of a header entry, a column name or type, a row, a
/// cell, a tag, a value, a map key or a statistics line fails the call with
/// that error.
///
/// Errors found here never quote the reply's content, which can hold user
/// data: they name the row and column by position, and the value's type.
pub fn decode_query_reply(reply: Value) -> RedisResult<GraphReply> {
    decode_reply(reply, false, None, |_| {}).map_err(Into::into)
}

/// [`decode_query_reply`], with the graph module's own error, for a query
/// that sent `sent`'s hash (none: 0). With `schema_required`, for a query
/// that sent `SCHEMA_HASH`, a reply without the schema element fails: it
/// comes from a server older than FalkorDB 6.2.0, which ignores the argument. A reply that confirms that hash decodes
/// with `sent`'s names. `store` gets the names to cache when the reply
/// carried them. A reply holding a server error fails and changes nothing, as
/// the RFC says; a reply that fails only because this client can't decode a
/// row (an unknown tag, say) still stores them, so the cache doesn't keep a
/// stale hash. The connection fails a reply holding a server error anywhere before
/// it gets here (`Value::extract_error`), so the decoder meets one only in a
/// value passed to it directly, and reports the first error it reaches.
pub(crate) fn decode_reply(
    reply: Value,
    schema_required: bool,
    sent: Option<&Arc<SchemaNames>>,
    store: impl FnOnce(Arc<SchemaNames>),
) -> GraphResult<GraphReply> {
    let mut parts = array(reply, "the reply")?;
    // A run-time error arrives as the whole reply, so `send_command` has
    // already returned it; an error element inside the array is treated the
    // same way, should a server send one.
    if let Some(i) = parts
        .iter()
        .position(|p| matches!(p, Value::ServerError(_)))
        && let Value::ServerError(err) = parts.swap_remove(i)
    {
        return Err(err.into());
    }
    let (names, new) = match take_schema_element(&mut parts)? {
        Some(element) => {
            let (names, new) = resolve_names(element, sent)?;
            (Some(names), new)
        }
        None if schema_required => return Err(decode_error(NO_SCHEMA_HASH.to_string())),
        None => (None, None),
    };
    let reply = decode_parts(parts, names.as_deref());
    if let Some(new) = new
        && !matches!(reply, Err(GraphError::Server(_)))
    {
        store(new);
    }
    reply
}

/// The header, rows and statistics of a reply whose schema element is gone.
fn decode_parts(parts: Vec<Value>, names: Option<&SchemaNames>) -> GraphResult<GraphReply> {
    let len = parts.len();
    let mut parts = parts.into_iter();
    let reply = match (len, parts.next(), parts.next(), parts.next()) {
        (1, Some(stats), None, None) => {
            GraphReply::new(Vec::new(), Vec::new(), decode_statistics(stats)?)
        }
        (3, Some(header), Some(rows), Some(stats)) => {
            let columns = decode_header(header)?;
            let rows = decode_rows(rows, columns.len(), names)?;
            GraphReply::new(columns, rows, decode_statistics(stats)?)
        }
        _ => {
            return Err(decode_error(format!(
                "expected 1 or 3 elements before the schema, got {len}"
            )));
        }
    };
    Ok(reply)
}

fn decode_header(header: Value) -> GraphResult<Vec<String>> {
    array(header, "the header")?
        .into_iter()
        .enumerate()
        .map(|(i, entry)| {
            let column = i + 1;
            // [column type, name]; FalkorDB always sends type 1.
            let [column_type, name]: [Value; 2] = match entry {
                Value::Array(pair) => pair.try_into().map_err(|pair: Vec<Value>| {
                    decode_error(format!(
                        "header entry {column}: expected [type, name], got {} elements",
                        pair.len()
                    ))
                })?,
                Value::ServerError(err) => return Err(err.into()),
                other => {
                    return Err(decode_error(format!(
                        "header entry {column}: expected [type, name], got {}",
                        kind(&other)
                    )));
                }
            };
            match (column_type, name) {
                (Value::ServerError(err), _) | (_, Value::ServerError(err)) => Err(err.into()),
                (_, name) => text(name)
                    .map_err(|e| decode_error(format!("header entry {column}: name: {e}"))),
            }
        })
        .collect()
}

fn decode_rows(
    rows: Value,
    columns: usize,
    names: Option<&SchemaNames>,
) -> GraphResult<Vec<Vec<GraphValue>>> {
    decode_each(array(rows, "the rows")?, |i, row| {
        decode_row(row, i + 1, columns, names)
    })
}

/// Decodes each of `items` (with its index, from 0) into a vector sized up
/// front, stopping at the first error. Collecting an iterator of results
/// can't see its length, so it grows the vector as it goes, and the compiler
/// kept that collect out of line. With this loop, a reply of one-integer rows
/// decodes in 19% fewer instructions per value and a reply of nodes in 8%
/// fewer (counted with `perf stat`'s instructions, release build).
fn decode_each<T>(
    items: Vec<Value>,
    mut decode: impl FnMut(usize, Value) -> GraphResult<T>,
) -> GraphResult<Vec<T>> {
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.into_iter().enumerate() {
        out.push(decode(i, item)?);
    }
    Ok(out)
}

/// Decodes row number `row` (from 1).
fn decode_row(
    row_value: Value,
    row: usize,
    columns: usize,
    names: Option<&SchemaNames>,
) -> GraphResult<Vec<GraphValue>> {
    let mut cells = match row_value {
        Value::Array(cells) => cells,
        Value::ServerError(err) => return Err(err.into()),
        other => {
            return Err(decode_error(format!(
                "row {row}: expected an array, got {}",
                kind(&other)
            )));
        }
    };
    if cells.len() != columns {
        return Err(decode_error(format!(
            "row {row}: {} cells for {columns} columns",
            cells.len()
        )));
    }
    // Each cell is decoded where it lies, through a reference, and the
    // emptied cells are dropped with the row. Moving each cell out first
    // copied it onto the stack with a layout the next load couldn't read
    // straight from the pending stores: 3 scalars per row took 233 cycles
    // per value, this loop takes 179 (perf stat, release build).
    let mut out = Vec::with_capacity(cells.len());
    for (i, cell) in cells.iter_mut().enumerate() {
        let at = Position { row, column: i + 1 };
        let [tag, payload] = take_cell_parts(cell, at)?;
        out.push(decode_tagged(tag, payload, 0, at, Scope::Cell(names))?);
    }
    Ok(out)
}

/// Takes one `[tag, payload]` cell's two parts out of `cell`, which the caller
/// then drops; anything else goes to [`cell_parts`] for its error. Nested
/// cells share the cell's position `at`; a server error in the cell's place
/// fails the call with that error, as a whole-reply error does.
#[inline(always)]
fn take_cell_parts(cell: &mut Value, at: Position) -> GraphResult<[Value; 2]> {
    match cell {
        Value::Array(pair) => std::mem::take(pair).try_into().map_err(|pair: Vec<Value>| {
            at.error(format_args!(
                "expected a [tag, payload] cell, got {} elements",
                pair.len()
            ))
        }),
        _ => cell_parts(std::mem::replace(cell, Value::Nil), at),
    }
}

/// A cell's row and column, from 1 (columns in `RETURN` order), which its
/// errors name. Not the column's name: a column without an alias is named
/// after its expression, which can hold user data.
#[derive(Clone, Copy)]
struct Position {
    row: usize,
    column: usize,
}

impl Position {
    fn error(self, detail: impl std::fmt::Display) -> GraphError {
        decode_error(format!(
            "row {}, column {}: {detail}",
            self.row, self.column
        ))
    }
}

/// A cell's tag and payload.
///
/// This and [`checked`] run once per value, from three callers each; left
/// to the compiler they weren't inlined, and the payload was copied through
/// memory twice per value (measured with `perf stat` on a reply of plain
/// values).
#[inline(always)]
fn cell_parts(cell: Value, at: Position) -> GraphResult<[Value; 2]> {
    match cell {
        Value::Array(pair) => pair.try_into().map_err(|pair: Vec<Value>| {
            at.error(format_args!(
                "expected a [tag, payload] cell, got {} elements",
                pair.len()
            ))
        }),
        Value::ServerError(err) => Err(err.into()),
        other => Err(at.error(format_args!(
            "expected a [tag, payload] cell, got {}",
            kind(&other)
        ))),
    }
}

/// Where a value sits, which decides whether it may be a node, an edge or a
/// path.
#[derive(Clone, Copy)]
enum Scope<'a> {
    /// In a row's cell, inside any lists and maps; `names` names the IDs in
    /// its nodes and edges.
    Cell(Option<&'a SchemaNames>),
    /// In a node's or an edge's property, inside any lists and maps. The
    /// server stores no entity there, and refusing one keeps the calls between
    /// entities and their properties bounded: see [`decode_tagged`].
    Property,
}

/// Decodes a value given as its tag and payload: a cell's two elements, or a
/// property's last two.
///
/// Lists and maps are decoded with a loop over the open ones, kept in a
/// vector, not by a call per level: a sync client decodes on the caller's
/// thread, whose stack can be small, and a value nests up to [`MAX_DEPTH`]
/// levels. Nodes, edges and paths have a fixed shape and call this again for
/// each property's value; a property can't hold a node, an edge or a path
/// ([`Scope::Property`]), so the chain of calls is bounded whatever the
/// nesting: at most a path, its node, the node's properties, and one property
/// value's loop. Dropping a decoded value still recurses per level, in the
/// standard library's drop code, with small frames.
fn decode_tagged(
    tag: Value,
    payload: Value,
    depth: usize,
    at: Position,
    scope: Scope<'_>,
) -> GraphResult<GraphValue> {
    let (tag, payload) = checked(tag, payload, depth, at)?;
    // Errors found at this level name the tag; nested cells name their own.
    let here = |m: String| at.error(format_args!("tag {tag}: {m}"));
    match tag {
        tag::NULL => match payload {
            Value::Nil => Ok(GraphValue::Null),
            other => Err(here(expected("a nil", &other))),
        },
        tag::STRING => graph_string(payload).map(GraphValue::String).map_err(here),
        tag::INTEGER => match payload {
            Value::Int(i) => Ok(GraphValue::Integer(i)),
            other => Err(here(expected("an integer", &other))),
        },
        tag::BOOLEAN => match payload {
            Value::Boolean(b) => Ok(GraphValue::Boolean(b)),
            other => match borrowed_text(&other).map_err(here)? {
                "true" => Ok(GraphValue::Boolean(true)),
                "false" => Ok(GraphValue::Boolean(false)),
                _ => Err(here("expected \"true\" or \"false\"".to_string())),
            },
        },
        tag::DOUBLE => double(payload, here).map(GraphValue::Double),
        tag::LIST | tag::MAP => decode_container(tag, payload, depth, at, scope),
        tag::NODE | tag::EDGE | tag::PATH => {
            let Scope::Cell(names) = scope else {
                return Err(here(
                    "a property value can't be a node, an edge or a path".to_string(),
                ));
            };
            match tag {
                tag::NODE => decode_node(payload, depth, at, names, &here).map(GraphValue::Node),
                tag::EDGE => decode_edge(payload, depth, at, names, &here).map(GraphValue::Edge),
                _ => decode_path(payload, depth, at, names, &here).map(GraphValue::Path),
            }
        }
        tag::POINT => decode_point(payload, &here).map(GraphValue::Point),
        tag::VECTOR_F32 => decode_vector(payload, &here).map(GraphValue::VectorF32),
        tag::DATETIME => integer(payload, "the seconds", &here)
            .map(|s| GraphValue::DateTime(GraphDateTime::from_unix_seconds(s))),
        tag::DATE => integer(payload, "the seconds", &here)
            .map(|s| GraphValue::Date(GraphDate::from_unix_seconds(s))),
        tag::TIME => {
            GraphTime::from_seconds_since_midnight(integer(payload, "the seconds", &here)?)
                .map(GraphValue::Time)
                .ok_or_else(|| here("a time must be 0 to 86399 seconds since midnight".into()))
        }
        tag::DURATION => integer(payload, "the seconds", &here)
            .map(|s| GraphValue::Duration(GraphDuration::from_seconds(s))),
        _ => Err(at.error(format_args!("unknown graph value tag {tag}"))),
    }
}

/// A point: `[latitude, longitude]`, each a string with 15 significant digits
/// of the `f32` the server stores, under both protocols (a RESP3 double is
/// accepted too). Each must lie in the server's bounds as sent, then is
/// narrowed to `f32` and widened back, which gives the stored value exactly,
/// as for a vector's elements. The bounds are checked first: `90.000001`
/// narrows to `90.0`. A value in bounds stays in bounds, as they are `f32`
/// values themselves.
fn decode_point(payload: Value, here: Here) -> GraphResult<GraphPoint> {
    let [latitude, longitude] = fixed(payload, "[latitude, longitude]", here)?;
    let latitude = double(latitude, |m| here(format!("the latitude: {m}")))?;
    let longitude = double(longitude, |m| here(format!("the longitude: {m}")))?;
    let out_of_bounds =
        || here("a point needs a latitude in -90 to 90 and a longitude in -180 to 180".to_string());
    GraphPoint::new(latitude, longitude).ok_or_else(out_of_bounds)?;
    let stored = |value: f64| f64::from(value as f32);
    GraphPoint::new(stored(latitude), stored(longitude)).ok_or_else(out_of_bounds)
}

/// A vector: its elements are strings under RESP2 and doubles under RESP3,
/// each an `f32` widened to `f64`, so narrowing gives back the stored value
/// exactly. An element that parses finite but narrows to infinity is refused:
/// the server sends only `f32` values. (Text such as `1e400` parses to
/// infinity already, and is kept as the infinity it reads as.)
fn decode_vector(payload: Value, here: Here) -> GraphResult<Vec<f32>> {
    let items = array_of(payload, "the elements", here)?;
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.into_iter().enumerate() {
        let wide = double(item, |m| here(format!("element {}: {m}", i + 1)))?;
        let narrow = wide as f32;
        if narrow.is_infinite() && wide.is_finite() {
            return Err(here(format!(
                "element {}: a finite value outside the 32-bit float range",
                i + 1
            )));
        }
        out.push(narrow);
    }
    Ok(out)
}

/// A double sent as a RESP3 double or as the text the server printed it as
/// (`inf`, `-inf` and `nan`, of either sign, included): tag 5's payload, a
/// point's coordinates and a vector's elements. `error` builds the error from
/// its detail, only on failure.
#[inline(always)]
fn double(value: Value, error: impl FnOnce(String) -> GraphError) -> GraphResult<f64> {
    match value {
        Value::Double(d) => Ok(d),
        Value::ServerError(err) => Err(err.into()),
        Value::BulkString(_) | Value::SimpleString(_) | Value::VerbatimString { .. } => {
            match borrowed_text(&value) {
                Ok(text) => text.parse().map_err(|_| {
                    error("expected a double, got a string that isn't one".to_string())
                }),
                Err(detail) => Err(error(detail)),
            }
        }
        other => Err(error(expected("a double or a string", &other))),
    }
}

/// Decodes a list or map, checked by [`checked`], and everything in it.
fn decode_container(
    tag: i64,
    payload: Value,
    depth: usize,
    at: Position,
    scope: Scope<'_>,
) -> GraphResult<GraphValue> {
    // The innermost open list or map, and the ones around it, outermost
    // first. The vector stays empty, unallocated, unless lists and maps nest.
    let mut top = open_container(tag, payload, depth, at)?;
    let mut outer: Vec<Open> = Vec::new();
    loop {
        match top.decode_until_container(at, scope)? {
            Some((tag, payload)) => {
                let inner = open_container(tag, payload, top.depth + 1, at)?;
                outer.push(std::mem::replace(&mut top, inner));
            }
            None => {
                let Some(parent) = outer.pop() else {
                    return top.finish(at);
                };
                let finished = std::mem::replace(&mut top, parent).finish(at)?;
                top.push(finished);
            }
        }
    }
}

/// Whether a cell's tag is a list's or a map's, which the loop in
/// [`decode_container`] opens itself.
fn is_container(tag: &Value) -> bool {
    matches!(*tag, Value::Int(tag::LIST | tag::MAP))
}

/// The checks every value gets first: its depth, an integer tag, and no
/// server error in the payload's place. Inlined, as [`cell_parts`] says.
#[inline(always)]
fn checked(tag: Value, payload: Value, depth: usize, at: Position) -> GraphResult<(i64, Value)> {
    if depth > MAX_DEPTH {
        return Err(at.error(format_args!("a value nests deeper than {MAX_DEPTH} levels")));
    }
    let tag = match tag {
        Value::Int(tag) => tag,
        Value::ServerError(err) => return Err(err.into()),
        other => {
            return Err(at.error(format_args!(
                "expected an integer tag, got {}",
                kind(&other)
            )));
        }
    };
    if let Value::ServerError(err) = payload {
        return Err(err.into());
    }
    Ok((tag, payload))
}

/// A list or map whose items the caller's loop decodes.
fn open_container(tag: i64, payload: Value, depth: usize, at: Position) -> GraphResult<Open> {
    let here = |m: String| at.error(format_args!("tag {tag}: {m}"));
    if tag == tag::MAP {
        return open_map(tag, payload, depth, &here);
    }
    match payload {
        Value::Array(items) => Ok(Open {
            tag,
            depth,
            items: Items::List {
                out: Vec::with_capacity(items.len()),
                items: items.into_iter(),
            },
        }),
        other => Err(here(expected("a list", &other))),
    }
}

/// A list or map being decoded: its own tag (for its errors), its depth, and
/// its items still to decode with the values decoded so far.
struct Open {
    tag: i64,
    depth: usize,
    items: Items,
}

enum Items {
    List {
        items: std::vec::IntoIter<Value>,
        out: Vec<GraphValue>,
    },
    Map {
        entries: MapEntries,
        /// The key of the value being decoded.
        key: Option<String>,
        out: Vec<(String, GraphValue)>,
    },
}

/// A map's entries: a flat `[key, cell, …]` array, or a RESP3 map.
enum MapEntries {
    Flat(std::vec::IntoIter<Value>),
    Pairs(std::vec::IntoIter<(Value, Value)>),
}

/// A flat `[key, cell, …]` array's entries, as pairs.
struct FlatPairs<'a>(&'a mut std::vec::IntoIter<Value>);

impl Iterator for FlatPairs<'_> {
    type Item = (Value, Value);
    fn next(&mut self) -> Option<(Value, Value)> {
        Some((self.0.next()?, self.0.next()?))
    }
}

/// A map is a flat `[key, cell, key, cell, …]` array; its keys are plain
/// strings. FalkorDB 6.2 sends that form under RESP2 and RESP3 alike (the
/// fixture test checks the raw reply); a RESP3 map is accepted as well, should
/// a later server send one. A key that appears twice is an error: Cypher maps
/// have unique keys, and the bindings' map types would keep only one value.
fn open_map(tag: i64, payload: Value, depth: usize, here: Here) -> GraphResult<Open> {
    let (entries, len) = match payload {
        Value::Array(flat) => {
            if flat.len() % 2 != 0 {
                return Err(here(format!(
                    "expected a map of key and value pairs, got {} elements",
                    flat.len()
                )));
            }
            let len = flat.len() / 2;
            (MapEntries::Flat(flat.into_iter()), len)
        }
        Value::Map(pairs) => {
            let len = pairs.len();
            (MapEntries::Pairs(pairs.into_iter()), len)
        }
        other => return Err(here(expected("a map", &other))),
    };
    Ok(Open {
        tag,
        depth,
        items: Items::Map {
            entries,
            key: None,
            out: Vec::with_capacity(len),
        },
    })
}

impl Open {
    /// Stores a finished list or map: the item `decode_until_container`
    /// stopped at.
    fn push(&mut self, value: GraphValue) {
        match &mut self.items {
            Items::List { out, .. } => out.push(value),
            Items::Map { key, out, .. } => {
                out.push((key.take().expect("a key before its value"), value));
            }
        }
    }

    /// Decodes the items in order until one is a list or a map, and returns
    /// that one's checked tag and payload for the caller to open; `None` once
    /// every item is decoded. A map's key is checked before its value, as it
    /// comes first, and kept for `push`.
    fn decode_until_container(
        &mut self,
        at: Position,
        scope: Scope<'_>,
    ) -> GraphResult<Option<(i64, Value)>> {
        let (own_tag, depth) = (self.tag, self.depth + 1);
        match &mut self.items {
            Items::List { items, out } => {
                for cell in items.by_ref() {
                    let [tag, payload] = cell_parts(cell, at)?;
                    if is_container(&tag) {
                        return checked(tag, payload, depth, at).map(Some);
                    }
                    out.push(decode_tagged(tag, payload, depth, at, scope)?);
                }
                Ok(None)
            }
            Items::Map { entries, key, out } => match entries {
                MapEntries::Flat(flat) => {
                    map_items(FlatPairs(flat), key, out, own_tag, depth, at, scope)
                }
                MapEntries::Pairs(pairs) => map_items(pairs, key, out, own_tag, depth, at, scope),
            },
        }
    }

    /// The list or map, once every item is decoded.
    fn finish(self, at: Position) -> GraphResult<GraphValue> {
        match self.items {
            Items::List { out, .. } => Ok(GraphValue::List(out)),
            Items::Map { out, .. } => GraphMap::new(out)
                .map(GraphValue::Map)
                .map_err(|_| at.error(format_args!("tag {}: {DUPLICATE_KEY}", self.tag))),
        }
    }
}

/// [`Open::decode_until_container`] for a map's entries, one loop per form.
fn map_items(
    mut entries: impl Iterator<Item = (Value, Value)>,
    key: &mut Option<String>,
    out: &mut Vec<(String, GraphValue)>,
    own_tag: i64,
    depth: usize,
    at: Position,
    scope: Scope<'_>,
) -> GraphResult<Option<(i64, Value)>> {
    for (k, cell) in entries.by_ref() {
        let k = match k {
            Value::ServerError(err) => return Err(err.into()),
            k => text(k).map_err(|m| at.error(format_args!("tag {own_tag}: map key: {m}")))?,
        };
        let [tag, payload] = cell_parts(cell, at)?;
        if is_container(&tag) {
            *key = Some(k);
            return checked(tag, payload, depth, at).map(Some);
        }
        out.push((k, decode_tagged(tag, payload, depth, at, scope)?));
    }
    Ok(None)
}

/// The error builder of the cell being decoded, which names its tag. Called
/// only on errors, so dynamic dispatch costs nothing on the way through.
type Here<'a> = &'a dyn Fn(String) -> GraphError;

/// A node: `[id, [label IDs], properties]`.
fn decode_node(
    payload: Value,
    depth: usize,
    at: Position,
    names: Option<&SchemaNames>,
    here: Here,
) -> GraphResult<GraphNode> {
    let [id, labels, properties] = fixed(payload, "[id, labels, properties]", here)?;
    let names = need_names(names, here)?;
    let id = integer(id, "the ID", here)?;
    let labels = decode_each(array_of(labels, "the labels", here)?, |_, label| {
        name(names, NameKind::Label, label, here)
    })?;
    let properties = decode_properties(properties, depth, at, names, here)?;
    Ok(GraphNode::new(id, labels, properties))
}

/// An edge: `[id, type ID, source ID, destination ID, properties]`.
fn decode_edge(
    payload: Value,
    depth: usize,
    at: Position,
    names: Option<&SchemaNames>,
    here: Here,
) -> GraphResult<GraphEdge> {
    let [id, relationship_type, source, destination, properties] =
        fixed(payload, "[id, type, source, destination, properties]", here)?;
    let names = need_names(names, here)?;
    Ok(GraphEdge::new(
        integer(id, "the ID", here)?,
        name(names, NameKind::RelationshipType, relationship_type, here)?,
        integer(source, "the source", here)?,
        integer(destination, "the destination", here)?,
        decode_properties(properties, depth, at, names, here)?,
    ))
}

/// A path: `[[6, [node cells]], [6, [edge cells]]]`, two compact lists, with
/// one edge fewer than nodes, edge `i` joining nodes `i` and `i + 1` in either
/// direction (a path can follow an edge backwards).
fn decode_path(
    payload: Value,
    depth: usize,
    at: Position,
    names: Option<&SchemaNames>,
    here: Here,
) -> GraphResult<GraphPath> {
    let [nodes, edges] = fixed(payload, "[nodes, edges]", here)?;
    // The entities sit two levels down: in a list, in the path.
    let depth = depth + 2;
    let nodes = path_list(nodes, "nodes", tag::NODE, here, |node| {
        decode_node(node, depth, at, names, here)
    })?;
    let edges = path_list(edges, "edges", tag::EDGE, here, |edge| {
        decode_edge(edge, depth, at, names, here)
    })?;
    if nodes.len() != edges.len() + 1 {
        return Err(here(format!(
            "a path has {} nodes and {} edges; it needs one node more than edges",
            nodes.len(),
            edges.len()
        )));
    }
    for (i, edge) in edges.iter().enumerate() {
        let ends = (edge.source(), edge.destination());
        let (a, b) = (nodes[i].id(), nodes[i + 1].id());
        if ends != (a, b) && ends != (b, a) {
            return Err(here(format!(
                "edge {} of the path doesn't join its nodes {} and {}",
                i + 1,
                i + 1,
                i + 2
            )));
        }
    }
    Ok(GraphPath::new(nodes, edges))
}

/// A path's nodes or edges: a compact list, `[6, [[want, payload], …]]`, each
/// payload decoded straight into its type.
fn path_list<T>(
    list: Value,
    what: &str,
    want: i64,
    here: Here,
    mut decode: impl FnMut(Value) -> GraphResult<T>,
) -> GraphResult<Vec<T>> {
    let [list_tag, items] = fixed(list, &format!("the {what} as a [tag, list] cell"), here)?;
    if integer(list_tag, "a list's tag", here)? != tag::LIST {
        return Err(here(format!("expected the {what} to be a list")));
    }
    let items = array_of(items, &format!("the {what}"), here)?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let [item_tag, payload] = fixed(item, "a [tag, payload] cell", here)?;
        if integer(item_tag, "a tag", here)? != want {
            return Err(here(format!("expected only {what} in the {what}")));
        }
        out.push(decode(payload)?);
    }
    Ok(out)
}

/// Properties: `[[key ID, tag, payload], …]`, with unique keys (a [`GraphMap`]).
fn decode_properties(
    properties: Value,
    depth: usize,
    at: Position,
    names: &SchemaNames,
    here: Here,
) -> GraphResult<GraphMap> {
    let properties = decode_each(
        array_of(properties, "the properties", here)?,
        |_, property| {
            let [key, tag, payload] = fixed(property, "a [key, type, value] property", here)?;
            let key = name(names, NameKind::PropertyKey, key, here)?;
            Ok((
                key,
                decode_tagged(tag, payload, depth + 1, at, Scope::Property)?,
            ))
        },
    )?;
    GraphMap::new(properties).map_err(|_| here("a property key appears twice".to_string()))
}

/// `payload` as exactly `N` values, described as `what`.
fn fixed<const N: usize>(payload: Value, what: &str, here: Here) -> GraphResult<[Value; N]> {
    let items = array_of(payload, what, here)?;
    let len = items.len();
    items
        .try_into()
        .map_err(|_| here(format!("expected {what}, got {len} elements")))
}

/// An array's items; a server error in its place is that error.
fn array_of(value: Value, what: &str, here: Here) -> GraphResult<Vec<Value>> {
    match value {
        Value::Array(items) => Ok(items),
        Value::ServerError(err) => Err(err.into()),
        other => Err(here(format!("{what}: {}", expected("an array", &other)))),
    }
}

fn integer(value: Value, what: &str, here: Here) -> GraphResult<i64> {
    match value {
        Value::Int(i) => Ok(i),
        Value::ServerError(err) => Err(err.into()),
        other => Err(here(format!("{what}: {}", expected("an integer", &other)))),
    }
}

/// The name an ID refers to.
fn name(names: &SchemaNames, kind: NameKind, id: Value, here: Here) -> GraphResult<String> {
    let id = integer(id, "a name ID", here)?;
    names.name(kind, id).map(str::to_owned).map_err(here)
}

/// The reply's names, which a node or an edge needs. A reply without a
/// schema element has none: its query was sent without `SCHEMA_HASH`.
fn need_names<'a>(names: Option<&'a SchemaNames>, here: Here) -> GraphResult<&'a SchemaNames> {
    names.ok_or_else(|| {
        here("the reply has no graph schema to name the node's or edge's IDs by".to_string())
    })
}

/// The statistics lines. A line that isn't valid UTF-8 is kept with its
/// invalid bytes replaced, so it can't fail a query that has already run.
fn decode_statistics(stats: Value) -> GraphResult<GraphStatistics> {
    let lines = array(stats, "the statistics")?
        .into_iter()
        .map(|line| match line {
            Value::BulkString(bytes) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
            Value::SimpleString(s) => Ok(s),
            Value::VerbatimString { text, .. } => Ok(text),
            Value::ServerError(err) => Err(err.into()),
            other => Err(decode_error(format!(
                "statistics line: {}",
                expected("a string", &other)
            ))),
        })
        .collect::<GraphResult<_>>()?;
    Ok(GraphStatistics::from_lines(lines))
}

/// The error for a reply without the schema element to a query that sent
/// `SCHEMA_HASH` (the RFC's wording).
pub(crate) const NO_SCHEMA_HASH: &str =
    "server does not support SCHEMA_HASH; FalkorDB 6.2.0 or later is required";

const NOT_UTF8: &str = "a string is not valid UTF-8";

/// A string payload, keeping the reply's buffer. Cypher strings are text, so
/// invalid UTF-8 is an error.
fn graph_string(value: Value) -> Result<GraphString, String> {
    match value {
        Value::BulkString(bytes) => GraphString::from_utf8(bytes).map_err(|_| NOT_UTF8.to_string()),
        Value::SimpleString(s) => Ok(GraphString::from(s)),
        Value::VerbatimString { text, .. } => Ok(GraphString::from(text)),
        other => Err(expected("a string", &other)),
    }
}

/// A string payload as an owned `String`, for column names and map keys.
pub(super) fn text(value: Value) -> Result<String, String> {
    match value {
        Value::SimpleString(s) => Ok(s),
        Value::VerbatimString { text, .. } => Ok(text),
        other => borrowed_text(&other).map(str::to_owned),
    }
}

/// A string payload, borrowed, to parse without allocating.
fn borrowed_text(value: &Value) -> Result<&str, String> {
    match value {
        Value::BulkString(bytes) => std::str::from_utf8(bytes).map_err(|_| NOT_UTF8.to_string()),
        Value::SimpleString(s) => Ok(s),
        Value::VerbatimString { text, .. } => Ok(text),
        other => Err(expected("a string", other)),
    }
}

pub(super) fn expected(what: &str, got: &Value) -> String {
    format!("expected {what}, got {}", kind(got))
}

/// Whether `value` is the string `text`, with no allocation either way.
pub(super) fn is_text(value: &Value, text: &[u8]) -> bool {
    match value {
        Value::BulkString(bytes) => bytes.as_ref() == text,
        Value::SimpleString(s) | Value::VerbatimString { text: s, .. } => s.as_bytes() == text,
        _ => false,
    }
}

/// The value's RESP kind, for error messages; never its content, which can
/// hold user data.
fn kind(value: &Value) -> &'static str {
    match value {
        Value::Nil => "nil",
        Value::Int(_) => "integer",
        Value::BulkString(_) => "bulk string",
        Value::Array(_) => "array",
        Value::SimpleString(_) => "simple string",
        Value::Okay => "OK",
        Value::Map(_) => "map",
        Value::Attribute { .. } => "attribute",
        Value::Set(_) => "set",
        Value::Double(_) => "double",
        Value::Boolean(_) => "boolean",
        Value::VerbatimString { .. } => "verbatim string",
        Value::BigNumber(_) => "big number",
        Value::Push { .. } => "push",
        Value::ServerError(_) => "error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::ErrorKind;
    use std::sync::Arc;

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec().into())
    }
    fn map(entries: Vec<(String, GraphValue)>) -> GraphValue {
        GraphValue::Map(props(entries))
    }
    fn props(entries: Vec<(String, GraphValue)>) -> GraphMap {
        GraphMap::new(entries).unwrap()
    }

    fn cell(tag: i64, payload: Value) -> Value {
        Value::Array(vec![Value::Int(tag), payload])
    }
    fn header(names: &[&str]) -> Value {
        Value::Array(
            names
                .iter()
                .map(|n| Value::Array(vec![Value::Int(1), bulk(n)]))
                .collect(),
        )
    }
    fn stats() -> Value {
        Value::Array(vec![
            bulk("Cached execution: 0"),
            bulk("Query internal execution time: 0.05 milliseconds"),
        ])
    }
    fn reply(names: &[&str], rows: Vec<Vec<Value>>) -> Value {
        Value::Array(vec![
            header(names),
            Value::Array(rows.into_iter().map(Value::Array).collect()),
            stats(),
        ])
    }
    /// A reply with one column and one row holding `cell`.
    fn one_cell_reply(cell: Value) -> Value {
        reply(&["c"], vec![vec![cell]])
    }
    fn one_cell(cell: Value) -> RedisResult<GraphReply> {
        decode_query_reply(one_cell_reply(cell))
    }
    fn server_error() -> Value {
        redis::parse_redis_value(b"-ERR inner failure\r\n").unwrap()
    }

    #[test]
    fn decodes_every_plain_value_as_the_server_sends_it() {
        // RETURN 1, 'x', 0.1+0.2, true, null, [1,'a',[2]], {a:1, b:'c'}, as
        // captured from FalkorDB 6.2.1; RESP2 and RESP3 send the same.
        let got = decode_query_reply(reply(
            &["i", "s", "d", "b", "z", "l", "m"],
            vec![vec![
                cell(3, Value::Int(1)),
                cell(2, bulk("x")),
                cell(5, bulk("0.3")),
                cell(4, bulk("true")),
                cell(1, Value::Nil),
                cell(
                    6,
                    Value::Array(vec![
                        cell(3, Value::Int(1)),
                        cell(2, bulk("a")),
                        cell(6, Value::Array(vec![cell(3, Value::Int(2))])),
                    ]),
                ),
                cell(
                    10,
                    Value::Array(vec![
                        bulk("a"),
                        cell(3, Value::Int(1)),
                        bulk("b"),
                        cell(2, bulk("c")),
                    ]),
                ),
            ]],
        ))
        .unwrap();
        assert_eq!(got.columns(), ["i", "s", "d", "b", "z", "l", "m"]);
        assert_eq!(
            got.rows(),
            vec![vec![
                GraphValue::Integer(1),
                GraphValue::String("x".into()),
                GraphValue::Double(0.3),
                GraphValue::Boolean(true),
                GraphValue::Null,
                GraphValue::List(vec![
                    GraphValue::Integer(1),
                    GraphValue::String("a".into()),
                    GraphValue::List(vec![GraphValue::Integer(2)]),
                ]),
                map(vec![
                    ("a".into(), GraphValue::Integer(1)),
                    ("b".into(), GraphValue::String("c".into())),
                ]),
            ]]
        );
        assert!(!got.statistics().cached_execution());
    }

    #[test]
    fn accepts_resp3_native_booleans_doubles_and_maps() {
        let got = decode_query_reply(reply(
            &["b", "d", "m"],
            vec![vec![
                cell(4, Value::Boolean(false)),
                cell(5, Value::Double(1.5)),
                cell(10, Value::Map(vec![(bulk("k"), cell(1, Value::Nil))])),
            ]],
        ))
        .unwrap();
        assert_eq!(
            got.rows()[0],
            vec![
                GraphValue::Boolean(false),
                GraphValue::Double(1.5),
                map(vec![("k".into(), GraphValue::Null)]),
            ]
        );
    }

    #[test]
    fn non_finite_doubles_decode_with_either_nan_sign() {
        // FalkorDB sends a non-finite double as a string. glibc prints the NaN
        // that x86-64 computes for 0.0/0.0 as "-nan", and ARM's as "nan".
        let got = decode_query_reply(reply(
            &["a", "b", "c", "d"],
            vec![
                ["inf", "-inf", "nan", "-nan"]
                    .map(|s| cell(5, bulk(s)))
                    .to_vec(),
            ],
        ))
        .unwrap();
        let doubles: Vec<f64> = got.rows()[0]
            .iter()
            .map(|v| match v {
                GraphValue::Double(d) => *d,
                other => panic!("a double, got {other:?}"),
            })
            .collect();
        assert_eq!(doubles[..2], [f64::INFINITY, f64::NEG_INFINITY]);
        assert!(doubles[2..].iter().all(|d| d.is_nan()), "{doubles:?}");
    }

    #[test]
    fn a_reply_without_rows_has_only_statistics() {
        let got = decode_query_reply(Value::Array(vec![Value::Array(vec![
            bulk("Nodes created: 2"),
            bulk("Cached execution: 0"),
        ])]))
        .unwrap();
        assert!(got.columns().is_empty());
        assert!(got.rows().is_empty());
        assert_eq!(got.statistics().nodes_created(), 2);
    }

    #[test]
    fn an_empty_result_keeps_its_columns() {
        let got = decode_query_reply(reply(&["n"], vec![])).unwrap();
        assert_eq!(got.columns(), ["n"]);
        assert!(got.rows().is_empty());
    }

    /// FalkorDB 6.4's schema element under RESP2, with every name: labels
    /// `A B C`, type `R`, keys `x y w`.
    fn schema_element() -> Value {
        Value::Array(vec![
            bulk("hash"),
            Value::Int(HASH),
            bulk("labels"),
            Value::Array(vec![bulk("A"), bulk("B"), bulk("C")]),
            bulk("relationshipTypes"),
            Value::Array(vec![bulk("R")]),
            bulk("propertyKeys"),
            Value::Array(vec![bulk("x"), bulk("y"), bulk("w")]),
        ])
    }
    const HASH: i64 = -2547738629620977096;

    /// `reply` with a schema element appended.
    fn with_schema(reply: Value, element: Value) -> Value {
        let Value::Array(mut parts) = reply else {
            panic!("a reply")
        };
        parts.push(element);
        Value::Array(parts)
    }

    fn entity_reply(cells: Vec<Value>) -> Value {
        let names: Vec<String> = (1..=cells.len()).map(|i| format!("c{i}")).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        with_schema(reply(&names, vec![cells]), schema_element())
    }

    fn node_a() -> Value {
        // (:A {x: 1}), node 0.
        cell(
            8,
            Value::Array(vec![
                Value::Int(0),
                Value::Array(vec![Value::Int(0)]),
                Value::Array(vec![Value::Array(vec![
                    Value::Int(0),
                    Value::Int(3),
                    Value::Int(1),
                ])]),
            ]),
        )
    }
    fn node_bc() -> Value {
        // (:B:C {y: 's'}), node 1.
        cell(
            8,
            Value::Array(vec![
                Value::Int(1),
                Value::Array(vec![Value::Int(1), Value::Int(2)]),
                Value::Array(vec![Value::Array(vec![
                    Value::Int(1),
                    Value::Int(2),
                    bulk("s"),
                ])]),
            ]),
        )
    }
    fn edge_r() -> Value {
        // [:R {w: 2}], edge 0 from node 0 to node 1.
        cell(
            7,
            Value::Array(vec![
                Value::Int(0),
                Value::Int(0),
                Value::Int(0),
                Value::Int(1),
                Value::Array(vec![Value::Array(vec![
                    Value::Int(2),
                    Value::Int(3),
                    Value::Int(2),
                ])]),
            ]),
        )
    }
    fn path(nodes: Vec<Value>, edges: Vec<Value>) -> Value {
        cell(
            9,
            Value::Array(vec![
                cell(6, Value::Array(nodes)),
                cell(6, Value::Array(edges)),
            ]),
        )
    }

    fn want_a() -> GraphNode {
        GraphNode::new(
            0,
            vec!["A".into()],
            props(vec![("x".into(), GraphValue::Integer(1))]),
        )
    }
    fn want_bc() -> GraphNode {
        GraphNode::new(
            1,
            vec!["B".into(), "C".into()],
            props(vec![("y".into(), GraphValue::String("s".into()))]),
        )
    }
    fn want_r() -> GraphEdge {
        GraphEdge::new(
            0,
            "R".into(),
            0,
            1,
            props(vec![("w".into(), GraphValue::Integer(2))]),
        )
    }

    /// [`decode_reply`] with what it stores, ignored on an error.
    fn decode_storing(
        reply: Value,
        sent: Option<&Arc<SchemaNames>>,
    ) -> GraphResult<(GraphReply, Option<Arc<SchemaNames>>)> {
        let mut stored = None;
        let got = decode_reply(reply, true, sent, |names| stored = Some(names))?;
        Ok((got, stored))
    }

    #[test]
    fn a_path_follows_an_edge_either_way() {
        // MATCH p = (:B)<-[:R]-(:A): node B first, the edge from A to B.
        let (got, _) = decode_storing(
            entity_reply(vec![path(vec![node_bc(), node_a()], vec![edge_r()])]),
            None,
        )
        .unwrap();
        assert_eq!(
            got.rows()[0],
            vec![GraphValue::Path(GraphPath::new(
                vec![want_bc(), want_a()],
                vec![want_r()]
            ))]
        );
    }

    #[test]
    fn a_reply_stores_its_names_even_when_a_row_fails() {
        let mut stored = None;
        let unknown = cell(99, Value::Nil);
        decode_reply(entity_reply(vec![unknown]), true, None, |names| {
            stored = Some(names)
        })
        .unwrap_err();
        assert_eq!(stored.map(|names| names.hash()), Some(HASH));
    }

    #[test]
    fn a_server_error_in_a_row_leaves_the_cache_alone() {
        let mut stored = None;
        let failure = redis::parse_redis_value(b"-ERR inner failure\r\n").unwrap();
        let err = decode_reply(entity_reply(vec![failure]), true, None, |names| {
            stored = Some(names)
        })
        .unwrap_err();
        assert!(matches!(err, GraphError::Server(_)), "{err:?}");
        assert!(stored.is_none());
    }

    #[test]
    fn nodes_edges_and_paths_decode_with_the_replys_names() {
        // MATCH p = (a)-[r]->(b) RETURN a, r, p, as FalkorDB 6.4 sends it
        // under RESP2 for CREATE (:A {x: 1})-[:R {w: 2}]->(:B:C {y: 's'}).
        let (got, store) = decode_storing(
            entity_reply(vec![
                node_a(),
                edge_r(),
                path(vec![node_a(), node_bc()], vec![edge_r()]),
            ]),
            None,
        )
        .unwrap();
        assert_eq!(
            got.rows()[0],
            vec![
                GraphValue::Node(want_a()),
                GraphValue::Edge(want_r()),
                GraphValue::Path(GraphPath::new(vec![want_a(), want_bc()], vec![want_r()])),
            ]
        );
        // The names the reply carried, for the cache.
        assert_eq!(store.map(|names| names.hash()), Some(HASH));
    }

    #[test]
    fn a_reply_without_rows_still_gives_its_names() {
        let (got, store) =
            decode_storing(Value::Array(vec![stats(), schema_element()]), None).unwrap();
        assert!(got.rows().is_empty());
        assert_eq!(store.map(|names| names.hash()), Some(HASH));
    }

    #[test]
    fn a_hash_alone_decodes_with_the_names_sent() {
        let sent = Arc::new(SchemaNames::for_tests(
            HASH,
            &["A", "B", "C"],
            &["R"],
            &["x", "y", "w"],
        ));
        let hash_only = Value::Array(vec![bulk("hash"), Value::Int(HASH)]);
        let (got, store) = decode_storing(
            with_schema(reply(&["a"], vec![vec![node_bc()]]), hash_only),
            Some(&sent),
        )
        .unwrap();
        assert_eq!(got.rows()[0], vec![GraphValue::Node(want_bc())]);
        assert!(store.is_none(), "nothing new to cache");
    }

    #[test]
    fn a_graph_without_names_decodes_a_node_without_labels_or_properties() {
        let empty = Value::Map(vec![(bulk("hash"), Value::Int(0))]);
        let node = cell(
            8,
            Value::Array(vec![
                Value::Int(3),
                Value::Array(vec![]),
                Value::Array(vec![]),
            ]),
        );
        let (got, _) =
            decode_storing(with_schema(reply(&["n"], vec![vec![node]]), empty), None).unwrap();
        assert_eq!(
            got.rows()[0],
            vec![GraphValue::Node(GraphNode::new(
                3,
                vec![],
                GraphMap::default()
            ))]
        );
    }

    #[test]
    fn property_values_keep_their_types_and_nest() {
        // {x: [1, {y: null}]}
        let node = cell(
            8,
            Value::Array(vec![
                Value::Int(0),
                Value::Array(vec![]),
                Value::Array(vec![Value::Array(vec![
                    Value::Int(0),
                    Value::Int(6),
                    Value::Array(vec![
                        cell(3, Value::Int(1)),
                        cell(10, Value::Array(vec![bulk("y"), cell(1, Value::Nil)])),
                    ]),
                ])]),
            ]),
        );
        let got = decode_query_reply(entity_reply(vec![node])).unwrap();
        assert_eq!(
            got.rows()[0],
            vec![GraphValue::Node(GraphNode::new(
                0,
                vec![],
                props(vec![(
                    "x".into(),
                    GraphValue::List(vec![
                        GraphValue::Integer(1),
                        map(vec![("y".into(), GraphValue::Null)]),
                    ])
                )])
            ))]
        );
    }

    #[test]
    fn malformed_entities_are_errors_that_name_the_position_and_the_problem() {
        let node =
            |id: Value, labels: Value, props: Value| cell(8, Value::Array(vec![id, labels, props]));
        let none = || Value::Array(vec![]);
        let prop = |key: i64| {
            Value::Array(vec![Value::Array(vec![
                Value::Int(key),
                Value::Int(3),
                Value::Int(1),
            ])])
        };
        // Properties holding one value: key 0, then `tag` and `payload`.
        let holding = |tag: i64, payload: Value| {
            Value::Array(vec![Value::Array(vec![
                Value::Int(0),
                Value::Int(tag),
                payload,
            ])])
        };
        let edge = |kind: i64| {
            cell(
                7,
                Value::Array(vec![
                    Value::Int(0),
                    Value::Int(kind),
                    Value::Int(0),
                    Value::Int(1),
                    none(),
                ]),
            )
        };
        for (bad, problem) in [
            (
                cell(8, Value::Int(1)),
                "tag 8: [id, labels, properties]: expected an array",
            ),
            (
                cell(8, Value::Array(vec![Value::Int(0), none()])),
                "tag 8: expected [id, labels, properties], got 2 elements",
            ),
            (
                node(bulk("0"), none(), none()),
                "tag 8: the ID: expected an integer",
            ),
            (node(Value::Int(0), Value::Int(1), none()), "the labels"),
            (
                node(Value::Int(0), Value::Array(vec![Value::Int(3)]), none()),
                "label ID 3 is not among the graph's 3 label names",
            ),
            (
                node(Value::Int(0), none(), prop(3)),
                "property key ID 3 is not among the graph's 3 property key names",
            ),
            (
                node(
                    Value::Int(0),
                    none(),
                    Value::Array(vec![Value::Array(vec![Value::Int(0), Value::Int(3)])]),
                ),
                "a [key, type, value] property, got 2 elements",
            ),
            (
                node(
                    Value::Int(0),
                    none(),
                    Value::Array(vec![
                        Value::Array(vec![Value::Int(0), Value::Int(3), Value::Int(1)]),
                        Value::Array(vec![Value::Int(0), Value::Int(3), Value::Int(2)]),
                    ]),
                ),
                "a property key appears twice",
            ),
            (
                node(
                    Value::Int(0),
                    none(),
                    Value::Array(vec![Value::Array(vec![
                        Value::Int(0),
                        Value::Int(3),
                        bulk("1"),
                    ])]),
                ),
                "tag 3: expected an integer",
            ),
            // The server stores no entity in a property, at any nesting.
            (
                node(
                    Value::Int(0),
                    none(),
                    holding(8, Value::Array(vec![Value::Int(1), none(), none()])),
                ),
                "tag 8: a property value can't be a node, an edge or a path",
            ),
            (
                node(
                    Value::Int(0),
                    none(),
                    holding(6, Value::Array(vec![edge(0)])),
                ),
                "tag 7: a property value can't be a node, an edge or a path",
            ),
            (edge(1), "relationship type ID 1 is not among the graph's 1"),
            (
                cell(7, Value::Array(vec![Value::Int(0)])),
                "tag 7: expected [id, type, source, destination, properties], got 1 elements",
            ),
            (
                path(vec![node_a(), node_bc()], vec![]),
                "a path has 2 nodes and 0 edges",
            ),
            (path(vec![], vec![]), "a path has 0 nodes and 0 edges"),
            (
                path(vec![edge_r()], vec![]),
                "expected only nodes in the nodes",
            ),
            (
                path(vec![node_a(), node_bc()], vec![node_a()]),
                "expected only edges in the edges",
            ),
            (
                cell(9, Value::Array(vec![none(), cell(6, none())])),
                "expected the nodes as a [tag, list] cell, got 0 elements",
            ),
            (
                cell(
                    9,
                    Value::Array(vec![cell(3, Value::Int(1)), cell(6, none())]),
                ),
                "expected the nodes to be a list",
            ),
            (
                // Edge R joins nodes 0 and 1; here they are 0 and 0.
                path(vec![node_a(), node_a()], vec![edge_r()]),
                "edge 1 of the path doesn't join its nodes 1 and 2",
            ),
        ] {
            let err = decode_query_reply(entity_reply(vec![bad.clone()]))
                .expect_err(&format!("{bad:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::TypeError, "{bad:?}");
            let text = err.to_string();
            assert!(text.contains("row 1, column 1"), "{text}");
            assert!(text.contains(problem), "{problem:?} in {text}");
        }
    }

    #[test]
    fn an_entity_without_a_schema_element_is_an_error() {
        // A reply to a query sent without SCHEMA_HASH.
        let err = decode_query_reply(reply(&["a"], vec![vec![node_a()]])).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("row 1, column 1"), "{text}");
        assert!(
            text.contains("tag 8: the reply has no graph schema"),
            "{text}"
        );
        assert!(text.contains("ran on the server"), "{text}");
    }

    #[test]
    fn a_server_error_inside_an_entity_fails_the_call_with_that_error() {
        for bad in [
            cell(8, server_error()),
            cell(
                8,
                Value::Array(vec![
                    server_error(),
                    Value::Array(vec![]),
                    Value::Array(vec![]),
                ]),
            ),
            cell(
                8,
                Value::Array(vec![
                    Value::Int(0),
                    Value::Array(vec![server_error()]),
                    Value::Array(vec![]),
                ]),
            ),
            cell(
                8,
                Value::Array(vec![
                    Value::Int(0),
                    Value::Array(vec![]),
                    Value::Array(vec![server_error()]),
                ]),
            ),
            cell(
                7,
                Value::Array(vec![
                    Value::Int(0),
                    Value::Int(0),
                    server_error(),
                    Value::Int(1),
                    Value::Array(vec![]),
                ]),
            ),
            path(vec![server_error()], vec![]),
        ] {
            let err = decode_query_reply(entity_reply(vec![bad.clone()])).unwrap_err();
            assert!(err.is_server_reply(), "{bad:?}: {err}");
        }
        let err = decode_query_reply(with_schema(
            reply(&["a"], vec![]),
            Value::Map(vec![(bulk("hash"), server_error())]),
        ))
        .unwrap_err();
        assert!(err.is_server_reply(), "{err}");
    }

    #[test]
    fn entity_errors_never_quote_names_or_values() {
        let secret = "s3cr3t";
        let element = Value::Array(vec![
            bulk("hash"),
            Value::Int(1),
            bulk("labels"),
            Value::Array(vec![bulk(secret)]),
            bulk("relationshipTypes"),
            Value::Array(vec![bulk(secret)]),
            bulk("propertyKeys"),
            Value::Array(vec![bulk(secret)]),
        ]);
        let node = cell(
            8,
            Value::Array(vec![
                Value::Int(0),
                Value::Array(vec![Value::Int(0)]),
                Value::Array(vec![Value::Array(vec![
                    Value::Int(0),
                    Value::Int(3),
                    bulk(secret),
                ])]),
            ]),
        );
        let err =
            decode_query_reply(with_schema(reply(&["n"], vec![vec![node]]), element)).unwrap_err();
        assert!(!err.to_string().contains(secret), "{err}");
    }

    #[test]
    fn an_unknown_tag_inside_a_list_names_the_column() {
        let err = decode_query_reply(reply(
            &["l"],
            vec![vec![cell(6, Value::Array(vec![cell(99, Value::Nil)]))]],
        ))
        .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("row 1, column 1"), "{text}");
        assert!(text.contains("unknown graph value tag 99"), "{text}");
    }

    #[test]
    fn malformed_cells_are_errors_that_name_the_position_and_the_problem() {
        for (bad, problem) in [
            (
                bulk("not a cell"),
                "expected a [tag, payload] cell, got bulk string",
            ),
            (Value::Array(vec![Value::Int(3)]), "got 1 elements"),
            (
                Value::Array(vec![Value::Int(3), Value::Int(1), Value::Int(2)]),
                "got 3 elements",
            ),
            (Value::Array(vec![bulk("3"), Value::Int(1)]), "integer tag"),
            (cell(1, Value::Int(0)), "tag 1: expected a nil"),
            (cell(2, Value::Int(1)), "tag 2: expected a string"),
            (
                cell(2, Value::BulkString(vec![0xff, 0xfe].into())),
                "not valid UTF-8",
            ),
            (cell(3, bulk("1")), "tag 3: expected an integer"),
            (cell(4, bulk("yes")), "tag 4"),
            (cell(5, bulk("abc")), "tag 5"),
            (cell(6, Value::Int(1)), "tag 6: expected a list"),
            (cell(6, Value::Array(vec![cell(5, Value::Int(1))])), "tag 5"),
            (
                cell(10, Value::Array(vec![bulk("k")])),
                "key and value pairs",
            ),
            (
                cell(10, Value::Array(vec![Value::Int(1), cell(1, Value::Nil)])),
                "map key",
            ),
            (
                cell(10, Value::Map(vec![(Value::Int(1), cell(1, Value::Nil))])),
                "map key",
            ),
        ] {
            let err = one_cell(bad.clone()).expect_err(&format!("{bad:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::TypeError, "{bad:?}");
            let text = err.to_string();
            assert!(text.contains("row 1, column 1"), "{text}");
            assert!(text.contains(problem), "{problem:?} in {text}");
        }
    }

    #[test]
    fn errors_never_quote_cell_content_or_column_names() {
        let secret = "s3cr3t-value";
        let not_utf8 = [secret.as_bytes(), &[0xff]].concat();
        for bad in [
            cell(3, bulk(secret)),
            cell(4, bulk(secret)),
            cell(5, bulk(secret)),
            cell(2, Value::BulkString(not_utf8.into())),
            cell(10, Value::Array(vec![bulk(secret)])),
            cell(10, Value::Array(vec![bulk(secret), bulk(secret)])),
        ] {
            // A column without an alias is named after its expression.
            let column = format!("'{secret}'");
            let err = decode_query_reply(reply(&[&column], vec![vec![bad]])).unwrap_err();
            assert!(!err.to_string().contains(secret), "{err}");
        }
    }

    #[test]
    fn a_server_error_anywhere_fails_the_call_with_that_error() {
        let rows = || Value::Array(vec![]);
        for bad in [
            // In place of the reply's parts.
            Value::Array(vec![server_error()]),
            Value::Array(vec![header(&["a"]), rows(), server_error()]),
            // In the header: an entry, a column type, a column name.
            Value::Array(vec![Value::Array(vec![server_error()]), rows(), stats()]),
            Value::Array(vec![
                Value::Array(vec![Value::Array(vec![server_error(), bulk("a")])]),
                rows(),
                stats(),
            ]),
            Value::Array(vec![
                Value::Array(vec![Value::Array(vec![Value::Int(1), server_error()])]),
                rows(),
                stats(),
            ]),
            // A row, a statistics line.
            Value::Array(vec![
                header(&["a"]),
                Value::Array(vec![server_error()]),
                stats(),
            ]),
            Value::Array(vec![
                header(&["a"]),
                rows(),
                Value::Array(vec![server_error()]),
            ]),
            // A cell, a tag, a payload, a list item, a map key.
            one_cell_reply(server_error()),
            one_cell_reply(Value::Array(vec![server_error(), Value::Nil])),
            one_cell_reply(cell(3, server_error())),
            one_cell_reply(cell(
                6,
                Value::Array(vec![cell(3, Value::Int(1)), server_error()]),
            )),
            one_cell_reply(cell(
                10,
                Value::Array(vec![server_error(), cell(1, Value::Nil)]),
            )),
        ] {
            let err = decode_query_reply(bad.clone()).unwrap_err();
            assert!(err.is_server_reply(), "{bad:?}: {err}");
            assert!(err.to_string().contains("inner failure"), "{err}");
        }
    }

    #[test]
    fn malformed_replies_are_errors_not_panics() {
        let bad_replies = [
            Value::Nil,
            Value::Okay,
            Value::Array(vec![]),
            Value::Array(vec![header(&["a"]), stats()]),
            Value::Array(vec![header(&["a"]), Value::Array(vec![]), stats(), stats()]),
            Value::Array(vec![Value::Int(1), Value::Array(vec![]), stats()]),
            Value::Array(vec![header(&["a"]), Value::Int(1), stats()]),
            Value::Array(vec![header(&["a"]), Value::Array(vec![]), Value::Int(1)]),
            Value::Array(vec![Value::Array(vec![Value::Int(1)])]),
            reply(&["a", "b"], vec![vec![cell(1, Value::Nil)]]),
            Value::Array(vec![
                header(&["a"]),
                Value::Array(vec![Value::Int(1)]),
                stats(),
            ]),
            Value::Array(vec![
                Value::Array(vec![Value::Array(vec![Value::Int(1), Value::Int(2)])]),
                Value::Array(vec![]),
                stats(),
            ]),
        ];
        for bad in bad_replies {
            let err = decode_query_reply(bad.clone()).expect_err(&format!("{bad:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::TypeError, "{bad:?}");
        }
    }

    #[test]
    fn errors_name_the_row_and_column_by_position() {
        let err = decode_query_reply(reply(
            &["a", "b"],
            vec![
                vec![cell(3, Value::Int(1)), cell(3, Value::Int(2))],
                vec![cell(3, Value::Int(3)), cell(3, bulk("4"))],
            ],
        ))
        .unwrap_err();
        assert!(err.to_string().contains("row 2, column 2"), "{err}");
    }

    #[test]
    fn a_tag_outside_1_to_16_is_unknown() {
        for tag in [0, 17, -1, i64::MAX] {
            let err = one_cell(cell(tag, Value::Nil)).unwrap_err();
            assert!(
                err.to_string()
                    .contains(&format!("unknown graph value tag {tag}")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_map_with_a_duplicate_key_is_an_error() {
        let flat = |keys: &[String]| {
            Value::Array(
                keys.iter()
                    .flat_map(|k| [bulk(k), cell(1, Value::Nil)])
                    .collect(),
            )
        };
        // Pairwise for small maps, through a set for larger ones.
        for size in [2, 40] {
            let mut keys: Vec<String> = (0..size).map(|i| format!("k{i}")).collect();
            assert!(
                decode_query_reply(reply(&["m"], vec![vec![cell(10, flat(&keys))]])).is_ok(),
                "{size} distinct keys"
            );
            keys.push("k0".to_string());
            let err =
                decode_query_reply(reply(&["m"], vec![vec![cell(10, flat(&keys))]])).unwrap_err();
            assert!(err.to_string().contains("duplicate key"), "{err}");
        }
        let resp3 = Value::Map(vec![
            (bulk("k"), cell(1, Value::Nil)),
            (bulk("k"), cell(1, Value::Nil)),
        ]);
        let err = decode_query_reply(reply(&["m"], vec![vec![cell(10, resp3)]])).unwrap_err();
        assert!(err.to_string().contains("duplicate key"), "{err}");
    }

    #[test]
    fn nesting_up_to_the_limit_decodes_through_lists_and_maps() {
        let list = |inner| cell(6, Value::Array(vec![inner]));
        let map = |inner| cell(10, Value::Array(vec![bulk("k"), inner]));
        for wrap in [list, map] {
            let mut value = cell(3, Value::Int(1));
            for _ in 0..MAX_DEPTH {
                value = wrap(value);
            }
            assert!(one_cell(value.clone()).is_ok(), "{MAX_DEPTH} levels");
            let err = one_cell(wrap(value)).unwrap_err();
            assert!(err.to_string().contains("nests deeper"), "{err}");
        }
    }

    /// A sync client decodes on the caller's thread, whose stack can be small
    /// (a Python thread can ask for 32 KiB). Decoding and building the tagged
    /// form must not use stack in proportion to the nesting: this runs both at
    /// the limit, through lists, maps and a node's property, on 64 KiB: a
    /// release build needs under 24 KiB, a debug build more than 32. The input
    /// is built and the outputs dropped on this thread, so only the decoder
    /// and the builder run on the small one.
    #[test]
    fn decoding_at_the_limit_runs_on_a_small_stack() {
        // The input, alternating lists and maps, and what it must decode to
        // and build back into, made level by level here.
        let mut deep = cell(3, Value::Int(1));
        let mut want = GraphValue::Integer(1);
        let mut want_tagged = cell(3, Value::Int(1));
        for level in 0..MAX_DEPTH - 1 {
            if level % 2 == 0 {
                deep = cell(6, Value::Array(vec![deep]));
                want = GraphValue::List(vec![want]);
                want_tagged = cell(6, Value::Array(vec![want_tagged]));
            } else {
                deep = cell(10, Value::Array(vec![bulk("k"), deep]));
                want = map(vec![("k".to_string(), want)]);
                want_tagged = cell(10, Value::Map(vec![(bulk("k"), want_tagged)]));
            }
        }
        let Value::Array(pair) = deep.clone() else {
            unreachable!()
        };
        let [tag, payload]: [Value; 2] = pair.try_into().unwrap();
        // Column 1: the value in one more list. Column 2: a node whose
        // property x holds it.
        let input = with_schema(
            reply(
                &["a", "n"],
                vec![vec![
                    cell(6, Value::Array(vec![deep])),
                    cell(
                        8,
                        Value::Array(vec![
                            Value::Int(0),
                            Value::Array(vec![]),
                            Value::Array(vec![Value::Array(vec![Value::Int(0), tag, payload])]),
                        ]),
                    ),
                ]],
            ),
            schema_element(),
        );
        let want_row = vec![
            GraphValue::List(vec![want.clone()]),
            GraphValue::Node(GraphNode::new(
                0,
                vec![],
                props(vec![("x".to_string(), want)]),
            )),
        ];
        let want_tagged_row = Value::Array(vec![
            cell(6, Value::Array(vec![want_tagged.clone()])),
            cell(
                8,
                Value::Array(vec![
                    Value::Int(0),
                    Value::Array(vec![]),
                    Value::Map(vec![(bulk("x"), want_tagged)]),
                ]),
            ),
        ]);

        // Only the decoder and the builder run on the small stack; the inputs
        // are built and the results compared and dropped on this thread.
        fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
            std::thread::Builder::new()
                .stack_size(64 * 1024)
                .spawn(f)
                .unwrap()
                .join()
                .unwrap()
        }
        let decoded = on_small_stack(move || decode_query_reply(input).unwrap());
        let (_, mut rows, _) = decoded.into_parts();
        let row = rows.pop().unwrap();
        assert!(row == want_row, "decoded value differs");
        let tagged = on_small_stack(move || {
            Value::Array(row.into_iter().map(GraphValue::into_value).collect())
        });
        assert!(tagged == want_tagged_row, "tagged form differs");
    }

    #[test]
    fn string_payloads_of_every_string_kind_decode() {
        for payload in [
            bulk("x"),
            Value::SimpleString("x".to_string()),
            Value::VerbatimString {
                format: redis::VerbatimFormat::Text,
                text: "x".to_string(),
            },
        ] {
            let got = decode_query_reply(reply(&["s"], vec![vec![cell(2, payload)]])).unwrap();
            assert_eq!(got.rows()[0][0], GraphValue::String("x".into()));
        }
    }

    #[test]
    fn a_statistics_line_that_is_not_utf8_is_kept_lossily() {
        let got = decode_query_reply(Value::Array(vec![Value::Array(vec![
            bulk("Nodes created: 1"),
            Value::BulkString(vec![b'N', 0xff, b':', b' ', b'1'].into()),
        ])]))
        .unwrap();
        assert_eq!(got.statistics().nodes_created(), 1);
        assert_eq!(got.statistics().lines()[1], "N\u{fffd}: 1");
    }

    /// The one value a one-cell reply decodes to.
    fn decoded(cell: Value) -> GraphValue {
        let (_, mut rows, _) = one_cell(cell).unwrap().into_parts();
        rows.remove(0).remove(0)
    }

    /// The error text a one-cell reply fails with.
    fn refused(cell: Value) -> String {
        one_cell(cell).unwrap_err().to_string()
    }

    #[test]
    fn decodes_a_point() {
        // `point({latitude: 32.0705, longitude: 34.7818})` from 6.4.1, the same
        // strings under RESP2 and RESP3: the stored f32 values, exactly.
        let point = cell(
            11,
            Value::Array(vec![bulk("32.070499420166"), bulk("34.7817993164062")]),
        );
        let GraphValue::Point(p) = decoded(point) else {
            panic!("a point");
        };
        assert_eq!(
            (p.latitude(), p.longitude()),
            (f64::from(32.0705f32), f64::from(34.7818f32))
        );
    }

    #[test]
    fn a_point_sent_as_resp3_doubles_decodes() {
        let point = cell(
            11,
            Value::Array(vec![Value::Double(1.5), Value::Double(-2.25)]),
        );
        let GraphValue::Point(p) = decoded(point) else {
            panic!("a point");
        };
        assert_eq!((p.latitude(), p.longitude()), (1.5, -2.25));
    }

    #[rstest::rstest]
    #[case::south_west("-90", "-180")]
    #[case::north_east("90", "180")]
    fn a_point_on_the_bounds_decodes(#[case] latitude: &str, #[case] longitude: &str) {
        let GraphValue::Point(p) = decoded(cell(
            11,
            Value::Array(vec![bulk(latitude), bulk(longitude)]),
        )) else {
            panic!("a point");
        };
        let parse = |s: &str| s.parse::<f64>().unwrap();
        assert_eq!(
            (p.latitude(), p.longitude()),
            (parse(latitude), parse(longitude))
        );
    }

    #[rstest::rstest]
    #[case::latitude_north("90.0001", "0")]
    #[case::latitude_south("-90.0001", "0")]
    #[case::longitude_east("0", "180.0001")]
    #[case::longitude_west("0", "-180.0001")]
    // Just past the bounds: each narrows to the bound itself as an `f32`.
    #[case::latitude_north_by_a_millionth("90.000001", "0")]
    #[case::latitude_south_by_a_millionth("-90.000001", "0")]
    #[case::longitude_east_by_a_millionth("0", "180.000001")]
    #[case::longitude_west_by_a_millionth("0", "-180.000001")]
    #[case::nan("nan", "0")]
    #[case::infinite("0", "-inf")]
    fn a_point_past_the_bounds_is_refused(#[case] latitude: &str, #[case] longitude: &str) {
        let err = refused(cell(
            11,
            Value::Array(vec![bulk(latitude), bulk(longitude)]),
        ));
        assert!(
            err.contains("row 1, column 1: tag 11: a point needs a latitude in -90 to 90"),
            "{err}"
        );
        assert!(!err.contains("0001") && !err.contains("nan"), "{err}");
    }

    /// `vecf32([0.1, 1.5, -0.0])` from 6.4.1: strings under RESP2, doubles
    /// under RESP3.
    #[rstest::rstest]
    #[case::resp2(vec![bulk("0.10000000149011612"), bulk("1.5"), bulk("-0")])]
    #[case::resp3(vec![
        Value::Double(0.10000000149011612),
        Value::Double(1.5),
        Value::Double(-0.0),
    ])]
    fn decodes_vector_elements(#[case] elements: Vec<Value>) {
        let GraphValue::VectorF32(v) = decoded(cell(12, Value::Array(elements))) else {
            panic!("a vector");
        };
        assert_eq!(v, [0.1f32, 1.5, -0.0]);
        assert!(v[2].is_sign_negative(), "-0 keeps its sign");
    }

    #[test]
    fn decodes_an_empty_vector() {
        assert_eq!(
            decoded(cell(12, Value::Array(vec![]))),
            GraphValue::VectorF32(vec![])
        );
    }

    /// `vecf32([0.0/0.0, 1.0/0.0, -1.0/0.0, 1e-45, 3.4028234663852886e38])`
    /// from 6.4.1, plus `-nan`, which glibc prints on x86-64 for a NaN with
    /// its sign set.
    #[rstest::rstest]
    #[case::resp2(false)]
    #[case::resp3(true)]
    fn vector_elements_narrow_to_the_stored_f32_and_keep_non_finite_values(#[case] resp3: bool) {
        let elements: Vec<Value> = [
            ("nan", f64::NAN),
            ("-nan", -f64::NAN),
            ("inf", f64::INFINITY),
            ("-inf", f64::NEG_INFINITY),
            ("1.401298464324817e-45", 1.401298464324817e-45),
            ("3.4028234663852886e+38", 3.4028234663852886e38),
        ]
        .into_iter()
        .map(|(text, d)| if resp3 { Value::Double(d) } else { bulk(text) })
        .collect();
        let GraphValue::VectorF32(v) = decoded(cell(12, Value::Array(elements))) else {
            panic!("a vector");
        };
        assert!(v[0].is_nan() && v[1].is_nan());
        assert_eq!(
            v[2..],
            [
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::from_bits(1),
                f32::MAX
            ]
        );
    }

    #[rstest::rstest]
    #[case::resp2(bulk("1e39"))]
    #[case::resp3(Value::Double(-1e39))]
    fn a_finite_vector_element_past_the_f32_range_is_refused(#[case] element: Value) {
        let err = refused(cell(12, Value::Array(vec![bulk("0.5"), element])));
        assert!(
            err.contains("row 1, column 1: tag 12: element 2: a finite value outside"),
            "{err}"
        );
        assert!(!err.contains("1e39"), "{err}");
    }

    #[test]
    fn a_vector_element_whose_text_reads_as_infinity_is_kept() {
        // Past f64's range the text parses to infinity, which the server can
        // send too; only a finite value that narrows to infinity is refused.
        assert_eq!(
            decoded(cell(12, Value::Array(vec![bulk("1e400")]))),
            GraphValue::VectorF32(vec![f32::INFINITY])
        );
    }

    #[rstest::rstest]
    #[case::from_6_4_1(1577874030)]
    #[case::before_1970(-1)]
    fn decodes_a_datetime(#[case] seconds: i64) {
        assert_eq!(
            decoded(cell(13, Value::Int(seconds))),
            GraphValue::DateTime(GraphDateTime::from_unix_seconds(seconds))
        );
    }

    #[rstest::rstest]
    #[case::midnight(1577923200, 18263)]
    #[case::before_1970(-2208988800, -25567)]
    #[case::after_9999(3093496444800, 35804357)]
    // 6.4.1 sends a date plus or minus a duration under a day off midnight.
    #[case::after_midnight(1577923201, 18263)]
    #[case::before_midnight(1577919600, 18262)]
    fn decodes_a_date(#[case] seconds: i64, #[case] days: i64) {
        let GraphValue::Date(d) = decoded(cell(14, Value::Int(seconds))) else {
            panic!("a date");
        };
        assert_eq!((d.unix_seconds(), d.days_since_epoch()), (seconds, days));
    }

    #[rstest::rstest]
    #[case::from_6_4_1(37230)]
    #[case::midnight(0)]
    #[case::last_second(86399)]
    fn decodes_a_time(#[case] seconds: u32) {
        let GraphValue::Time(t) = decoded(cell(15, Value::Int(seconds.into()))) else {
            panic!("a time");
        };
        assert_eq!(t.seconds_since_midnight(), seconds);
    }

    #[rstest::rstest]
    #[case::negative(-86400)]
    #[case::one_month(2678400)]
    fn decodes_a_duration(#[case] seconds: i64) {
        let GraphValue::Duration(d) = decoded(cell(16, Value::Int(seconds))) else {
            panic!("a duration");
        };
        assert_eq!(d.total_seconds(), seconds);
    }

    #[rstest::rstest]
    #[case::negative(-1)]
    #[case::a_day(86400)]
    fn a_time_outside_a_day_is_refused(#[case] seconds: i64) {
        let err = refused(cell(15, Value::Int(seconds)));
        assert!(
            err.contains("row 1, column 1: tag 15: a time must be 0 to 86399"),
            "{err}"
        );
    }

    #[rstest::rstest]
    #[case::point_not_an_array(
        cell(11, bulk("1, 2")),
        "tag 11: [latitude, longitude]: expected an array, got bulk string"
    )]
    #[case::point_one_coordinate(
        cell(11, Value::Array(vec![bulk("1")])),
        "tag 11: expected [latitude, longitude], got 1 elements"
    )]
    #[case::point_three_coordinates(
        cell(11, Value::Array(vec![bulk("1"), bulk("2"), bulk("3")])),
        "tag 11: expected [latitude, longitude], got 3 elements"
    )]
    #[case::point_text_not_a_number(
        cell(11, Value::Array(vec![bulk("north"), bulk("2")])),
        "tag 11: the latitude: expected a double, got a string that isn't one"
    )]
    #[case::point_integer(
        cell(11, Value::Array(vec![bulk("1"), Value::Int(2)])),
        "tag 11: the longitude: expected a double or a string, got integer"
    )]
    #[case::point_not_utf8(
        cell(11, Value::Array(vec![Value::BulkString(vec![0xff].into()), bulk("2")])),
        "tag 11: the latitude: a string is not valid UTF-8"
    )]
    #[case::vector_not_an_array(
        cell(12, Value::Nil),
        "tag 12: the elements: expected an array, got nil"
    )]
    #[case::vector_text_not_a_number(
        cell(12, Value::Array(vec![bulk("1"), bulk("ab%c")])),
        "tag 12: element 2: expected a double, got a string that isn't one"
    )]
    #[case::vector_nested(
        cell(12, Value::Array(vec![Value::Array(vec![])])),
        "tag 12: element 1: expected a double or a string, got array"
    )]
    #[case::datetime_text(
        cell(13, bulk("1577874030")),
        "tag 13: the seconds: expected an integer, got bulk string"
    )]
    #[case::date_double(
        cell(14, Value::Double(0.0)),
        "tag 14: the seconds: expected an integer, got double"
    )]
    #[case::time_nil(
        cell(15, Value::Nil),
        "tag 15: the seconds: expected an integer, got nil"
    )]
    #[case::duration_array(
        cell(16, Value::Array(vec![])),
        "tag 16: the seconds: expected an integer, got array"
    )]
    fn malformed_points_vectors_and_temporal_values_name_the_position(
        #[case] cell: Value,
        #[case] want: &str,
    ) {
        let err = one_cell(cell).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        let text = err.to_string();
        assert!(text.contains(&format!("row 1, column 1: {want}")), "{text}");
        for content in ["north", "ab%c", "1577874030"] {
            assert!(!text.contains(content), "{text}");
        }
    }

    #[rstest::rstest]
    #[case::point_latitude(cell(11, Value::Array(vec![server_error(), bulk("2")])))]
    #[case::point_longitude(cell(11, Value::Array(vec![bulk("1"), server_error()])))]
    #[case::vector_first_element(cell(12, Value::Array(vec![server_error(), bulk("1")])))]
    #[case::vector_later_element(cell(12, Value::Array(vec![bulk("1"), server_error()])))]
    #[case::datetime(cell(13, server_error()))]
    #[case::date(cell(14, server_error()))]
    #[case::time(cell(15, server_error()))]
    #[case::duration(cell(16, server_error()))]
    fn a_server_error_inside_a_new_value_fails_the_call_with_that_error(#[case] cell: Value) {
        let err = one_cell(cell).unwrap_err();
        assert!(err.is_server_reply(), "{err}");
        assert!(err.to_string().contains("inner failure"), "{err}");
    }

    /// One of each new value, decoded and as the tagged form.
    fn one_of_each() -> (Vec<Value>, Vec<GraphValue>, Vec<Value>) {
        let input = vec![
            cell(11, Value::Array(vec![bulk("1.5"), bulk("-2.25")])),
            cell(12, Value::Array(vec![bulk("0.5"), bulk("-1")])),
            cell(13, Value::Int(1577874030)),
            cell(14, Value::Int(-304732800)),
            cell(15, Value::Int(82801)),
            cell(16, Value::Int(-172800)),
        ];
        let want = vec![
            GraphValue::Point(GraphPoint::new(1.5, -2.25).unwrap()),
            GraphValue::VectorF32(vec![0.5, -1.0]),
            GraphValue::DateTime(GraphDateTime::from_unix_seconds(1577874030)),
            GraphValue::Date(GraphDate::from_unix_seconds(-304732800)),
            GraphValue::Time(GraphTime::from_seconds_since_midnight(82801).unwrap()),
            GraphValue::Duration(GraphDuration::from_seconds(-172800)),
        ];
        let tagged = vec![
            cell(
                11,
                Value::Array(vec![Value::Double(1.5), Value::Double(-2.25)]),
            ),
            cell(
                12,
                Value::Array(vec![Value::Double(0.5), Value::Double(-1.0)]),
            ),
            cell(13, Value::Int(1577874030)),
            cell(14, Value::Int(-304732800)),
            cell(15, Value::Int(82801)),
            cell(16, Value::Int(-172800)),
        ];
        (input, want, tagged)
    }

    #[test]
    fn new_values_nest_in_lists_maps_and_node_properties() {
        let (input, want, _) = one_of_each();
        let keys = ["x", "y", "w"];
        // A list of all six; a map of the first three; a node whose
        // properties x, y and w hold the last three, as 6.4.1 sends
        // `[key ID, tag, payload]`.
        let flat: Vec<Value> = keys
            .iter()
            .zip(&input)
            .flat_map(|(k, c)| [bulk(k), c.clone()])
            .collect();
        let properties: Vec<Value> = input[3..]
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let Value::Array(pair) = c.clone() else {
                    unreachable!()
                };
                let mut property = vec![Value::Int(i as i64)];
                property.extend(pair);
                Value::Array(property)
            })
            .collect();
        let node = cell(
            8,
            Value::Array(vec![
                Value::Int(0),
                Value::Array(vec![]),
                Value::Array(properties),
            ]),
        );
        let got = decode_query_reply(entity_reply(vec![
            cell(6, Value::Array(input.clone())),
            cell(10, Value::Array(flat)),
            node,
        ]))
        .unwrap();
        let named = |values: &[GraphValue]| -> Vec<(String, GraphValue)> {
            keys.iter()
                .map(|k| k.to_string())
                .zip(values.iter().cloned())
                .collect()
        };
        assert_eq!(
            got.rows()[0],
            vec![
                GraphValue::List(want.clone()),
                map(named(&want[..3])),
                GraphValue::Node(GraphNode::new(0, vec![], props(named(&want[3..])))),
            ]
        );
    }

    /// The six new values in a list at the deepest level the decoder follows,
    /// decoded and built back on a 64 KiB stack: they are leaves of the loop,
    /// not calls of their own. Cost: MAX_DEPTH (128) one-element lists, a few
    /// KiB in all.
    #[test]
    fn new_values_decode_at_the_deepest_level_on_a_small_stack() {
        let (input, want, tagged) = one_of_each();
        let (mut deep, mut want_deep, mut tagged_deep) = (
            cell(6, Value::Array(input)),
            GraphValue::List(want),
            cell(6, Value::Array(tagged)),
        );
        // The list of six sits at depth MAX_DEPTH - 1, its items at MAX_DEPTH.
        for _ in 0..MAX_DEPTH - 1 {
            deep = cell(6, Value::Array(vec![deep]));
            want_deep = GraphValue::List(vec![want_deep]);
            tagged_deep = cell(6, Value::Array(vec![tagged_deep]));
        }
        let too_deep = one_cell_reply(cell(6, Value::Array(vec![deep.clone()])));
        // Only decoding and building run on the small stack; cloning,
        // comparing and dropping recurse per level, on this thread.
        fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
            std::thread::Builder::new()
                .stack_size(64 * 1024)
                .spawn(f)
                .unwrap()
                .join()
                .unwrap()
        }
        let (_, mut rows, _) =
            on_small_stack(move || decode_query_reply(one_cell_reply(deep)).unwrap()).into_parts();
        let decoded = rows.pop().unwrap().pop().unwrap();
        assert!(decoded == want_deep, "decoded value differs");
        let tagged = on_small_stack(move || decoded.into_value());
        assert!(tagged == tagged_deep, "tagged form differs");
        let err = decode_query_reply(too_deep).unwrap_err().to_string();
        assert!(err.contains("nests deeper than 128 levels"), "{err}");
    }
}
