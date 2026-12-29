// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Graph indexes and constraints: the index model, the Cypher that creates
//! and drops an index, and the split of `CALL db.indexes()` rows into one
//! [`GraphIndex`] per index; the constraint model, its `GRAPH.CONSTRAINT`
//! commands and its listing (see [Constraints](#constraints)).
//!
//! Index commands go through the query path: core writes the Cypher, with
//! every label, relationship type and property key in backticks (the
//! `params` module's quoting rule), and sends it as a typed `GRAPH.QUERY`.
//! The client's own errors give positions and never a name, but FalkorDB's
//! errors (an index that already exists, one that doesn't) pass through
//! unchanged and can name the label and the properties.
//!
//! The listing is `CALL db.indexes()` through `GRAPH.RO_QUERY`, which, unlike
//! `GRAPH.QUERY`, doesn't create the graph when it is missing.
//!
//! Only range indexes can be created and dropped so far. Full-text, vector
//! and CCH indexes come later: the bindings' kind tokens for them are refused
//! before sending, and [`list_indices`] returns them as
//! [`Index::Unsupported`]. When full-text and vector indexes arrive, the
//! listing will split a vector index per property, as each has its own
//! settings.
//!
//! # The bindings' token form
//!
//! After the graph name, `GraphCreateIndex` and `GraphDropIndex` carry
//!
//! ```text
//! RANGE NODE|EDGE <label or relationship type> <property>…
//! ```
//!
//! with at least one property, and return `OK`. `GraphListIndices` carries
//! nothing and returns `[GRAPH_REPLY_FORMAT_VERSION, [index…]]`, each index
//! `[kind, entity, name, [property…], status, indexed, total, info]`:
//!
//! - `entity` is `NODE` or `EDGE`, or FalkorDB's own word for an entity type
//!   this client doesn't know;
//! - `status` is `OPERATIONAL` or `UNKNOWN` (with `indexed` and `total`
//!   null), or `UNDER_CONSTRUCTION`;
//! - `info` is the server's info map in the tagged form.
//!
//! A listed range index's first four fields are its create and drop tokens,
//! the property list flattened.
//! The form is internal between the graph modules and core.
//!
//! # Constraints
//!
//! A [`Constraint`] is unique or mandatory, on one or more properties of a
//! label or relationship type. It goes out as `GRAPH.CONSTRAINT`, with the
//! names as plain arguments rather than Cypher. FalkorDB 6.4 accepts only
//! ASCII identifiers there (letters, digits and `_`, not starting with a
//! digit), though indexes accept any name; it refuses other names with its
//! own error. FalkorDB's errors pass through unchanged and may quote the
//! label, type or property name.
//!
//! A unique constraint needs a range index on the same properties: create it
//! first, or FalkorDB refuses the constraint (`missing supporting exact-match
//! index`). While the constraint stands, FalkorDB refuses to drop that index.
//! A create returns at once with [`ConstraintStatus::Pending`], and FalkorDB
//! then checks the existing data; [`list_constraints`] shows the outcome. A
//! create on a missing graph creates the graph; a drop there fails and
//! creates nothing.
//!
//! The listing is `CALL db.constraints()` through `GRAPH.RO_QUERY`, as for
//! indexes, so listing a missing graph creates nothing.
//!
//! After the graph name, `GraphCreateConstraint` and `GraphDropConstraint`
//! carry
//!
//! ```text
//! UNIQUE|MANDATORY NODE|EDGE <label or relationship type> <property>…
//! ```
//!
//! with at least one property. A create returns its status word, `PENDING`,
//! or `UNKNOWN` for a status this client doesn't know; a drop returns `OK`.
//! `GraphListConstraints` carries nothing and returns
//! `[GRAPH_REPLY_FORMAT_VERSION, [constraint…]]`, each constraint
//! `[kind, entity, name, [property…], status]`:
//!
//! - `kind` and `entity` as in the call, or FalkorDB's own words for a kind
//!   or entity type this client doesn't know (a relationship type is always
//!   `EDGE`);
//! - `status` is `PENDING`, `UNDER_CONSTRUCTION`, `OPERATIONAL`, `FAILED`, or
//!   `UNKNOWN`.
//!
//! An unknown status is the bare `UNKNOWN`, as for indexes: a binding can only
//! wait on it. An unsupported constraint keeps the server's words, which a
//! binding can show. A listed constraint's first four fields are its drop
//! tokens, the property list flattened.

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, RedisResult, Value, cmd};

use super::error::{GraphError, GraphResult};
use super::params::{Label, PropKey, RelType, write_name};
use super::value::GRAPH_REPLY_FORMAT_VERSION;
use super::{
    GraphQuery, GraphQueryKind, GraphReply, GraphValue, argument_error, check_single_node,
    check_text,
};

/// The kind token of a range index.
const RANGE: &str = "RANGE";

/// Kinds FalkorDB has that this client can't create or drop yet.
const LATER_KINDS: [&str; 3] = ["FULLTEXT", "VECTOR", "CCH"];

/// What an index is on: the nodes with a label, or the relationships of a
/// type.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Entity {
    /// Nodes with this label.
    Node(Label),
    /// Relationships of this type.
    Edge(RelType),
}

impl Entity {
    /// The entity's token, also its listing field.
    fn token(&self) -> &'static str {
        match self {
            Entity::Node(_) => "NODE",
            Entity::Edge(_) => "EDGE",
        }
    }

    fn name(&self) -> &str {
        match self {
            Entity::Node(label) => label.as_str(),
            Entity::Edge(rel_type) => rel_type.as_str(),
        }
    }

    /// `(n:`L`)` or `()-[n:`T`]-()`, binding `n`.
    fn write_pattern(&self, out: &mut Vec<u8>) {
        let (open, close): (&[u8], &[u8]) = match self {
            Entity::Node(_) => (b"(n:", b")"),
            Entity::Edge(_) => (b"()-[n:", b"]-()"),
        };
        out.extend_from_slice(open);
        write_name(self.name(), out);
        out.extend_from_slice(close);
    }
}

/// A graph index, built with [`Index::range`] or listed by [`list_indices`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Index {
    /// A range index.
    Range(RangeIndex),
    /// An index this client can't create or drop yet: a full-text, vector or
    /// unknown kind, or one on an entity type it doesn't know. Only
    /// [`list_indices`] returns it.
    Unsupported(UnsupportedIndex),
}

/// A range index on one or more properties of a label or relationship type.
/// Its fields are private and checked when built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeIndex {
    on: Entity,
    properties: Vec<PropKey>,
}

impl RangeIndex {
    fn checked(on: Entity, properties: Vec<PropKey>) -> GraphResult<Self> {
        check_properties("a range index", &properties)?;
        Ok(RangeIndex { on, properties })
    }

    /// The label or relationship type.
    pub fn on(&self) -> &Entity {
        &self.on
    }

    /// The properties, in the order given.
    pub fn properties(&self) -> &[PropKey] {
        &self.properties
    }
}

/// Refuses no properties, or one given twice (by position).
fn check_properties(what: &str, properties: &[PropKey]) -> GraphResult<()> {
    if properties.is_empty() {
        return Err(argument_error(format!(
            "{what} needs at least one property"
        )));
    }
    for (i, key) in properties.iter().enumerate() {
        if let Some(j) = properties[..i].iter().position(|other| other == key) {
            return Err(argument_error(format!(
                "properties {} and {} are the same",
                j + 1,
                i + 1
            )));
        }
    }
    Ok(())
}

/// A listed index this client can't create or drop yet, as FalkorDB lists
/// it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedIndex {
    kind: String,
    entity_type: String,
    name: String,
    properties: Vec<String>,
}

impl UnsupportedIndex {
    /// The server's kind name, such as `FULLTEXT` or `VECTOR`.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// The server's entity type: `NODE`, `RELATIONSHIP` or another.
    pub fn entity_type(&self) -> &str {
        &self.entity_type
    }

    /// The label or relationship type.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The properties with an index of this kind.
    pub fn properties(&self) -> &[String] {
        &self.properties
    }
}

impl Index {
    /// A range index on `properties` of `on`, in this order.
    ///
    /// # Errors
    ///
    /// `ClientError` for no properties, or one given twice (by position).
    pub fn range(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> RedisResult<Index> {
        Ok(Index::Range(RangeIndex::checked(
            on,
            properties.into_iter().collect(),
        )?))
    }

    /// The query that creates this index on `graph`:
    /// ``CREATE INDEX FOR (n:`L`) ON (n.`a`, …)``, or
    /// ``()-[n:`T`]-()`` for a relationship type. FalkorDB creates one index
    /// per property, all or none: if one of them exists already, it creates
    /// none and returns its error. It returns before the index is filled.
    ///
    /// # Errors
    ///
    /// `ClientError` for a graph name with a NUL byte, an
    /// [`Index::Unsupported`] (naming its kind), or a listed name this client
    /// can't write (empty, or with a backtick or a NUL byte; by position).
    pub fn create_query(&self, graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
        Ok(self.query(b"CREATE", graph.into())?)
    }

    /// The query that drops this index from `graph`, written as
    /// [`Self::create_query`] writes it, starting `DROP`. FalkorDB drops the
    /// index of every property, all or none: if one is missing, it drops none
    /// and returns its error. A listed range index holds every range index on
    /// its label or type, so dropping it drops them all, or none (as when a
    /// replica's listing is out of date). While a unique constraint uses one
    /// of these indexes, FalkorDB drops none and returns `Index supports
    /// constraint`; drop the constraint first. On a graph that doesn't exist
    /// it fails, and FalkorDB 6.4 still creates the graph, empty.
    ///
    /// # Errors
    ///
    /// As [`Self::create_query`].
    pub fn drop_query(&self, graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
        Ok(self.query(b"DROP", graph.into())?)
    }

    fn query(&self, verb: &[u8], graph: Vec<u8>) -> GraphResult<GraphQuery> {
        let range = match self {
            Index::Range(range) => range,
            Index::Unsupported(other) => return Err(unsupported(other)),
        };
        // A listed index keeps the names FalkorDB sent.
        check_listed_names(&range.on, &range.properties)?;
        let mut text = Vec::with_capacity(64);
        text.extend_from_slice(verb);
        text.extend_from_slice(b" INDEX FOR ");
        range.on.write_pattern(&mut text);
        text.extend_from_slice(b" ON (");
        for (i, key) in range.properties.iter().enumerate() {
            if i > 0 {
                text.extend_from_slice(b", ");
            }
            text.extend_from_slice(b"n.");
            write_name(key.as_str(), &mut text);
        }
        text.push(b')');
        check_text(&graph, &text)?;
        Ok(GraphQuery::unchecked(GraphQueryKind::Query, graph, text))
    }
}

/// Checks names a listed index or constraint kept as FalkorDB sent them.
fn check_listed_names(on: &Entity, properties: &[PropKey]) -> GraphResult<()> {
    match on {
        Entity::Node(label) => label.check()?,
        Entity::Edge(rel_type) => rel_type.check()?,
    }
    for (i, key) in properties.iter().enumerate() {
        key.check().map_err(|err| match err {
            GraphError::Invalid(detail) => argument_error(format!("property {}: {detail}", i + 1)),
            other => other,
        })?;
    }
    Ok(())
}

fn unsupported(index: &UnsupportedIndex) -> GraphError {
    let detail = if index.kind == RANGE {
        "an index on this entity type can't be created or dropped by this client yet".into()
    } else {
        format!(
            "indexes of kind {} can't be created or dropped by this client yet",
            index.kind
        )
    };
    argument_error(detail)
}

/// A listed index: the index, the build status of its label or type, and
/// the server's `info` map for the label or type.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct GraphIndex {
    /// The index, as [`Index::drop_query`] takes it.
    pub index: Index,
    /// Whether it is built. FalkorDB reports it per label or type.
    pub status: IndexStatus,
    /// The server's `info` map for the label or type, as sent.
    pub info: GraphValue,
}

/// Whether an index is built.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum IndexStatus {
    /// Built; queries use it.
    Operational,
    /// Being built: `indexed` of `total` entities done. Both are at most
    /// `i64::MAX`.
    UnderConstruction {
        /// Entities indexed so far.
        indexed: u64,
        /// Entities to index.
        total: u64,
    },
    /// A status this client doesn't know, as FalkorDB sent it.
    Unknown(String),
}

/// The columns [`list_indices_query`] returns, in this order.
const COLUMNS: [&str; 5] = ["label", "types", "entitytype", "status", "info"];

/// The query that lists `graph`'s indexes, for [`list_indices`]. It is a
/// `GRAPH.RO_QUERY`, so it follows the client's read-from setting: a replica
/// may not list an index just created on the primary yet. A missing graph
/// fails with the server's error.
///
/// # Errors
///
/// `ClientError` for a graph name with a NUL byte.
pub fn list_indices_query(graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
    Ok(list_query(graph.into())?)
}

fn list_query(graph: Vec<u8>) -> GraphResult<GraphQuery> {
    const QUERY: &str = "CALL db.indexes() YIELD label, types, entitytype, status, info \
                         RETURN label, types, entitytype, status, info";
    check_text(&graph, QUERY.as_bytes())?;
    Ok(GraphQuery::unchecked(
        GraphQueryKind::RoQuery,
        graph,
        QUERY.into(),
    ))
}

/// Splits the reply of [`list_indices_query`] into one [`GraphIndex`] per
/// label or type and kind. FalkorDB lists one row per label or type, with
/// each property's index kinds; each kind becomes one index holding its
/// properties in the row's order: range as [`Index::Range`], any other kind,
/// or any kind on an unknown entity type, as [`Index::Unsupported`]. Names are
/// kept as sent, so an index on a name this client can't write is still
/// listed; [`Index::drop_query`] refuses it.
///
/// # Errors
///
/// `TypeError` for a reply whose shape this client can't read: unexpected
/// columns, a row whose fields aren't the expected types, a kind listed twice
/// for a property, or an index count above `i64::MAX`. The error gives the
/// row's position, never a name.
pub fn list_indices(reply: GraphReply) -> RedisResult<Vec<GraphIndex>> {
    Ok(split_rows(reply)?)
}

fn split_rows(reply: GraphReply) -> GraphResult<Vec<GraphIndex>> {
    let (columns, rows, _) = reply.into_parts();
    if columns != COLUMNS {
        return Err(GraphError::Undecodable(
            "db.indexes() returned unexpected columns".into(),
        ));
    }
    let mut indexes = Vec::with_capacity(rows.len());
    for (i, row) in rows.into_iter().enumerate() {
        split_row(row, &mut indexes)
            .map_err(|m| GraphError::Undecodable(format!("index row {}: {m}", i + 1)))?;
    }
    Ok(indexes)
}

fn split_row(row: Vec<GraphValue>, out: &mut Vec<GraphIndex>) -> Result<(), &'static str> {
    let Ok([label, types, entity, status, info]) = <[GraphValue; 5]>::try_from(row) else {
        return Err("expected 5 columns");
    };
    let name = string(label).ok_or("the label or type is not a string")?;
    let entity_type = string(entity).ok_or("the entity type is not a string")?;
    let status = parse_status(string(status).ok_or("the status is not a string")?)?;
    let GraphValue::Map(types) = types else {
        return Err("the index types are not a map");
    };
    // Each kind with its properties, in the order the kinds first appear.
    let mut kinds: Vec<(String, Vec<String>)> = Vec::new();
    for (property, property_kinds) in types.into_entries() {
        let GraphValue::List(property_kinds) = property_kinds else {
            return Err("a property's index kinds are not a list");
        };
        for kind in property_kinds {
            let kind = string(kind).ok_or("an index kind is not a string")?;
            match kinds.iter_mut().find(|(k, _)| *k == kind) {
                Some((_, keys)) if keys.contains(&property) => {
                    return Err("a property lists a kind twice");
                }
                Some((_, keys)) => keys.push(property.clone()),
                None => kinds.push((kind, vec![property.clone()])),
            }
        }
    }
    let on = match entity_type.as_str() {
        "NODE" => Some(Entity::Node(Label::unchecked(name.clone()))),
        "RELATIONSHIP" => Some(Entity::Edge(RelType::unchecked(name.clone()))),
        _ => None,
    };
    for (kind, properties) in kinds {
        let index = match &on {
            Some(on) if kind == RANGE => Index::Range(RangeIndex {
                on: on.clone(),
                properties: properties.into_iter().map(PropKey::unchecked).collect(),
            }),
            _ => Index::Unsupported(UnsupportedIndex {
                kind,
                entity_type: entity_type.clone(),
                name: name.clone(),
                properties,
            }),
        };
        out.push(GraphIndex {
            index,
            status: status.clone(),
            info: info.clone(),
        });
    }
    Ok(())
}

fn string(value: GraphValue) -> Option<String> {
    match value {
        GraphValue::String(s) => Some(s.as_str().to_owned()),
        _ => None,
    }
}

/// `OPERATIONAL`, or `[Indexing] <indexed>/<total>: UNDER CONSTRUCTION` with
/// decimal counts; any other text is [`IndexStatus::Unknown`].
fn parse_status(status: String) -> Result<IndexStatus, &'static str> {
    if status == "OPERATIONAL" {
        return Ok(IndexStatus::Operational);
    }
    let counts = status
        .strip_prefix("[Indexing] ")
        .and_then(|s| s.strip_suffix(": UNDER CONSTRUCTION"))
        .and_then(|s| s.split_once('/'))
        .filter(|(indexed, total)| {
            [indexed, total]
                .iter()
                .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        });
    let Some((indexed, total)) = counts else {
        return Ok(IndexStatus::Unknown(status));
    };
    let count = |n: &str| {
        n.parse::<i64>()
            .ok()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or("an index count is above i64::MAX")
    };
    Ok(IndexStatus::UnderConstruction {
        indexed: count(indexed)?,
        total: count(total)?,
    })
}

/// A typed index call from the bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexCall {
    Create,
    Drop,
    List,
}

impl IndexCall {
    const ALL: [IndexCall; 3] = [IndexCall::Create, IndexCall::Drop, IndexCall::List];

    /// The marked command's name. It is never sent to the server: the graph
    /// hook replaces the command with a `GRAPH.QUERY` or `GRAPH.RO_QUERY`, and batches and scoped
    /// connections refuse a marked command. It does name the bindings'
    /// OpenTelemetry span (ffi's `create_otel_span`).
    fn marker(self) -> &'static str {
        match self {
            IndexCall::Create => "GRAPH.CREATE_INDEX",
            IndexCall::Drop => "GRAPH.DROP_INDEX",
            IndexCall::List => "GRAPH.LIST_INDICES",
        }
    }

    /// The index call a marked command makes, if it is one.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        let name = cmd.arg_idx(0)?;
        Self::ALL
            .into_iter()
            .find(|call| call.marker().as_bytes() == name)
    }

    /// The command `RequestType::get_command` builds for this call.
    pub(crate) fn typed_command(self) -> Cmd {
        let mut cmd = cmd(self.marker());
        cmd.set_typed_graph_call(true);
        cmd
    }

    /// Checks a binding's marked command and replaces its arguments with the
    /// server command, keeping its span and flags. A refused command is left
    /// as given.
    pub(crate) fn prepare(self, cmd: &mut Cmd, routing: Option<&RoutingInfo>) -> GraphResult<()> {
        check_single_node(routing)?;
        let graph = cmd
            .arg_idx(1)
            .ok_or_else(|| argument_error("an index call takes a graph name"))?;
        let tokens: Vec<&[u8]> = (2..cmd.args_iter().len())
            .filter_map(|i| cmd.arg_idx(i))
            .collect();
        let query = match self {
            IndexCall::List if tokens.is_empty() => list_query(graph.to_vec())?,
            IndexCall::List => {
                return Err(argument_error("an index listing takes only a graph name"));
            }
            IndexCall::Create => parse_index(&tokens)?.query(b"CREATE", graph.to_vec())?,
            IndexCall::Drop => parse_index(&tokens)?.query(b"DROP", graph.to_vec())?,
        };
        cmd.replace_args(query.to_cmd());
        Ok(())
    }

    /// What the bindings get: `OK` for create and drop, the listing form for
    /// a listing.
    pub(crate) fn shape_reply(self, reply: GraphReply) -> GraphResult<Value> {
        match self {
            IndexCall::Create | IndexCall::Drop => Ok(Value::Okay),
            IndexCall::List => Ok(Value::Array(vec![
                Value::Int(GRAPH_REPLY_FORMAT_VERSION),
                Value::Array(
                    split_rows(reply)?
                        .into_iter()
                        .map(GraphIndex::into_value)
                        .collect(),
                ),
            ])),
        }
    }
}

/// The refusal of token `i` after the graph name, which is argument `i + 2`.
fn at(i: usize, detail: &str) -> GraphError {
    argument_error(format!("argument {}: {detail}", i + 2))
}

/// Parses `NODE|EDGE <name> <property>…`, the tokens after the kind token.
/// `tokens` holds every token after the graph name, the kind token first.
fn parse_entity_tokens(tokens: &[&[u8]]) -> GraphResult<(Entity, Vec<PropKey>)> {
    let text = |i: usize| -> GraphResult<String> {
        let token = tokens.get(i).ok_or_else(|| at(i, "missing"))?;
        String::from_utf8(token.to_vec()).map_err(|_| at(i, "not valid UTF-8"))
    };
    let named = |i: usize, err: GraphError| match err {
        GraphError::Invalid(detail) => at(i, &detail),
        other => other,
    };
    let name = text(2)?;
    let on = match tokens.get(1).copied() {
        Some(b"NODE") => Entity::Node(Label::checked(name).map_err(|e| named(2, e))?),
        Some(b"EDGE") => Entity::Edge(RelType::checked(name).map_err(|e| named(2, e))?),
        _ => return Err(at(1, "expected NODE or EDGE")),
    };
    let properties = (3..tokens.len().max(4))
        .map(|i| PropKey::checked(text(i)?).map_err(|e| named(i, e)))
        .collect::<GraphResult<Vec<_>>>()?;
    Ok((on, properties))
}

/// Parses `RANGE NODE|EDGE <name> <property>…`, the tokens after the graph
/// name (arguments 2 on). Errors give positions; only a known kind is quoted
/// back, so a misplaced name never shows.
fn parse_index(tokens: &[&[u8]]) -> GraphResult<Index> {
    let kind = tokens.first().copied().unwrap_or_default();
    if kind != RANGE.as_bytes() {
        if let Some(later) = LATER_KINDS.iter().find(|k| k.as_bytes() == kind) {
            return Err(at(
                0,
                &format!("indexes of kind {later} can't be created or dropped by this client yet"),
            ));
        }
        let known = |k: &str| k.as_bytes().eq_ignore_ascii_case(kind);
        if known(RANGE) || LATER_KINDS.iter().any(|k| known(k)) {
            return Err(at(0, "index kinds are uppercase"));
        }
        return Err(at(0, "unknown index kind"));
    }
    let (on, properties) = parse_entity_tokens(tokens)?;
    RangeIndex::checked(on, properties).map(Index::Range)
}

impl GraphIndex {
    /// The bindings' form, as the module docs specify.
    fn into_value(self) -> Value {
        let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
        let strings =
            |items: &mut dyn Iterator<Item = &str>| Value::Array(items.map(bulk).collect());
        let (kind, entity, name, properties) = match &self.index {
            Index::Range(range) => (
                RANGE,
                range.on.token(),
                range.on.name(),
                strings(&mut range.properties.iter().map(PropKey::as_str)),
            ),
            Index::Unsupported(other) => (
                other.kind.as_str(),
                match other.entity_type.as_str() {
                    "RELATIONSHIP" => "EDGE",
                    entity_type => entity_type,
                },
                other.name.as_str(),
                strings(&mut other.properties.iter().map(String::as_str)),
            ),
        };
        // `parse_status` keeps both counts within `i64`.
        let count = |n: u64| Value::Int(i64::try_from(n).unwrap_or(i64::MAX));
        let (status, indexed, total) = match self.status {
            IndexStatus::Operational => (bulk("OPERATIONAL"), Value::Nil, Value::Nil),
            IndexStatus::UnderConstruction { indexed, total } => {
                (bulk("UNDER_CONSTRUCTION"), count(indexed), count(total))
            }
            IndexStatus::Unknown(_) => (bulk("UNKNOWN"), Value::Nil, Value::Nil),
        };
        Value::Array(vec![
            bulk(kind),
            bulk(entity),
            bulk(name),
            properties,
            status,
            indexed,
            total,
            self.info.into_value(),
        ])
    }
}

/// A graph constraint, built with [`Constraint::unique`] or
/// [`Constraint::mandatory`], or listed by [`list_constraints`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Constraint {
    /// No two nodes with the label, or relationships of the type, have the
    /// same values for all of the properties. FalkorDB requires a range index
    /// on the same properties first.
    Unique(EntityConstraint),
    /// Every node with the label, or relationship of the type, has all of the
    /// properties.
    Mandatory(EntityConstraint),
    /// A constraint of a kind, or on an entity type, this client doesn't
    /// know. Only [`list_constraints`] returns it.
    Unsupported(UnsupportedConstraint),
}

/// What a unique or mandatory constraint covers: one or more properties of
/// a label or relationship type. Its fields are private and checked when
/// built; names taken from a listed index, which keeps them as FalkorDB sent
/// them, are checked again when the command is built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityConstraint {
    on: Entity,
    properties: Vec<PropKey>,
}

impl EntityConstraint {
    fn checked(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> GraphResult<Self> {
        let properties: Vec<PropKey> = properties.into_iter().collect();
        check_properties("a constraint", &properties)?;
        Ok(EntityConstraint { on, properties })
    }

    /// The label or relationship type.
    pub fn on(&self) -> &Entity {
        &self.on
    }

    /// The properties, in the order given.
    pub fn properties(&self) -> &[PropKey] {
        &self.properties
    }
}

/// A listed constraint this client doesn't know, as FalkorDB lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedConstraint {
    kind: String,
    entity_type: String,
    name: String,
    properties: Vec<String>,
}

impl UnsupportedConstraint {
    /// The server's kind name.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// The server's entity type: `NODE`, `RELATIONSHIP` or another.
    pub fn entity_type(&self) -> &str {
        &self.entity_type
    }

    /// The label or relationship type.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The properties.
    pub fn properties(&self) -> &[String] {
        &self.properties
    }
}

const UNIQUE: &str = "UNIQUE";
const MANDATORY: &str = "MANDATORY";

impl Constraint {
    /// A unique constraint on `properties` of `on`, in this order.
    ///
    /// # Errors
    ///
    /// `ClientError` for no properties, or one given twice (by position).
    /// FalkorDB refuses more than 255 properties, with its own error.
    pub fn unique(
        on: Entity,
        properties: impl IntoIterator<Item = PropKey>,
    ) -> RedisResult<Constraint> {
        Ok(Constraint::Unique(EntityConstraint::checked(
            on, properties,
        )?))
    }

    /// A mandatory constraint on `properties` of `on`, in this order.
    ///
    /// # Errors
    ///
    /// As [`Self::unique`].
    pub fn mandatory(
        on: Entity,
        properties: impl IntoIterator<Item = PropKey>,
    ) -> RedisResult<Constraint> {
        Ok(Constraint::Mandatory(EntityConstraint::checked(
            on, properties,
        )?))
    }

    /// `GRAPH.CONSTRAINT CREATE <graph> …`, for
    /// `Client::send_graph_create_constraint`.
    pub(crate) fn create_cmd(&self, graph: &[u8]) -> GraphResult<Cmd> {
        self.command("CREATE", graph)
    }

    /// `GRAPH.CONSTRAINT DROP <graph> …`, for
    /// `Client::send_graph_drop_constraint`.
    pub(crate) fn drop_cmd(&self, graph: &[u8]) -> GraphResult<Cmd> {
        self.command("DROP", graph)
    }

    /// `GRAPH.CONSTRAINT <verb> <graph> UNIQUE|MANDATORY NODE|RELATIONSHIP
    /// <name> PROPERTIES <count> <property>…`, the names as plain arguments.
    fn command(&self, verb: &str, graph: &[u8]) -> GraphResult<Cmd> {
        let (kind, covered) = match self {
            Constraint::Unique(covered) => (UNIQUE, covered),
            Constraint::Mandatory(covered) => (MANDATORY, covered),
            Constraint::Unsupported(other) => return Err(unsupported_constraint(other)),
        };
        // A listed constraint, or one built from a listed index, keeps the
        // names FalkorDB sent.
        check_listed_names(&covered.on, &covered.properties)?;
        check_properties("a constraint", &covered.properties)?;
        check_text(graph, b"")?;
        let entity_type = match covered.on {
            Entity::Node(_) => "NODE",
            Entity::Edge(_) => "RELATIONSHIP",
        };
        let mut cmd = cmd("GRAPH.CONSTRAINT");
        cmd.arg(verb)
            .arg(graph)
            .arg(kind)
            .arg(entity_type)
            .arg(covered.on.name())
            .arg("PROPERTIES")
            .arg(covered.properties.len());
        for key in &covered.properties {
            cmd.arg(key.as_str());
        }
        Ok(cmd)
    }
}

fn unsupported_constraint(constraint: &UnsupportedConstraint) -> GraphError {
    let detail = if [UNIQUE, MANDATORY].contains(&constraint.kind.as_str()) {
        UNSUPPORTED_CONSTRAINT_ENTITY.into()
    } else {
        unsupported_constraint_kind(&constraint.kind)
    };
    argument_error(detail)
}

/// Why a constraint on an entity type this client doesn't know is refused,
/// on the Rust path and the bindings' alike.
const UNSUPPORTED_CONSTRAINT_ENTITY: &str =
    "a constraint on this entity type can't be created or dropped by this client yet";

/// Why a constraint of a kind this client doesn't know is refused, on the
/// Rust path and the bindings' alike.
fn unsupported_constraint_kind(kind: &str) -> String {
    format!("constraints of kind {kind} can't be created or dropped by this client yet")
}

/// Whether `token` reads as one of FalkorDB's kind or entity-type words, as
/// a listing keeps them: uppercase ASCII letters and `_`. Only such a word
/// is quoted back in an error.
fn is_server_word(token: &[u8]) -> bool {
    !token.is_empty() && token.iter().all(|b| b.is_ascii_uppercase() || *b == b'_')
}

/// A listed constraint and its status.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GraphConstraint {
    /// The constraint, as `Client::send_graph_drop_constraint` takes it.
    pub constraint: Constraint,
    /// Whether it holds yet.
    pub status: ConstraintStatus,
}

/// A constraint's status. A create returns `Pending`; the listing shows
/// `UnderConstruction` while FalkorDB checks the existing data, then
/// `Operational` or `Failed`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConstraintStatus {
    /// What every create returns, even one the data will fail or the
    /// re-create of a failed constraint (which stays `Failed`). The listing
    /// doesn't show it.
    Pending,
    /// FalkorDB is checking the existing data.
    UnderConstruction,
    /// Holds; writes that break it fail.
    Operational,
    /// The existing data breaks it. It stays listed until dropped.
    Failed,
    /// A status this client doesn't know, as FalkorDB sent it.
    Unknown(String),
}

impl ConstraintStatus {
    fn parse(status: String) -> Self {
        match status.as_str() {
            "PENDING" => ConstraintStatus::Pending,
            "UNDER CONSTRUCTION" => ConstraintStatus::UnderConstruction,
            "OPERATIONAL" => ConstraintStatus::Operational,
            "FAILED" => ConstraintStatus::Failed,
            _ => ConstraintStatus::Unknown(status),
        }
    }

    /// The bindings' word for the status.
    fn token(&self) -> &'static str {
        match self {
            ConstraintStatus::Pending => "PENDING",
            ConstraintStatus::UnderConstruction => "UNDER_CONSTRUCTION",
            ConstraintStatus::Operational => "OPERATIONAL",
            ConstraintStatus::Failed => "FAILED",
            ConstraintStatus::Unknown(_) => "UNKNOWN",
        }
    }
}

/// Reads a create's reply, FalkorDB's status (`PENDING`).
pub(crate) fn created_status(reply: Value) -> GraphResult<ConstraintStatus> {
    let status = match reply {
        Value::SimpleString(status) => status,
        Value::BulkString(bytes) => String::from_utf8(bytes.to_vec()).map_err(|_| {
            GraphError::Undecodable("a constraint create returned a status that isn't UTF-8".into())
        })?,
        _ => {
            return Err(GraphError::Undecodable(
                "a constraint create returned no status".into(),
            ));
        }
    };
    Ok(ConstraintStatus::parse(status))
}

/// Checks a drop's reply, `OK`.
pub(crate) fn check_dropped(reply: Value) -> GraphResult<()> {
    match reply {
        Value::Okay => Ok(()),
        _ => Err(GraphError::Undecodable(
            "a constraint drop returned a reply other than OK".into(),
        )),
    }
}

/// The columns [`list_constraints_query`] returns, in this order.
const CONSTRAINT_COLUMNS: [&str; 5] = ["type", "label", "properties", "entitytype", "status"];

/// The query that lists `graph`'s constraints, for [`list_constraints`]. As
/// [`list_indices_query`], it is a `GRAPH.RO_QUERY`: it follows the client's
/// read-from setting, and on a missing graph it fails with the server's error
/// and creates nothing.
///
/// # Errors
///
/// `ClientError` for a graph name with a NUL byte.
pub fn list_constraints_query(graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
    Ok(list_constraints_query_of(graph.into())?)
}

fn list_constraints_query_of(graph: Vec<u8>) -> GraphResult<GraphQuery> {
    const QUERY: &str = "CALL db.constraints() YIELD type, label, properties, entitytype, status \
                         RETURN type, label, properties, entitytype, status";
    check_text(&graph, QUERY.as_bytes())?;
    Ok(GraphQuery::unchecked(
        GraphQueryKind::RoQuery,
        graph,
        QUERY.into(),
    ))
}

/// Reads the reply of [`list_constraints_query`], one [`GraphConstraint`]
/// per row. A unique or mandatory constraint on a label or relationship type
/// is [`Constraint::Unique`] or [`Constraint::Mandatory`]; any other kind or
/// entity type is [`Constraint::Unsupported`]; a status this client doesn't
/// know is [`ConstraintStatus::Unknown`]. Names are kept as sent, so a
/// constraint on a name this client can't write is still listed; dropping it
/// is refused.
///
/// # Errors
///
/// `TypeError` for a reply whose shape this client can't read: unexpected
/// columns, or a row whose fields aren't the expected types. The error gives
/// the row's position, never a name.
pub fn list_constraints(reply: GraphReply) -> RedisResult<Vec<GraphConstraint>> {
    Ok(constraint_rows(reply)?)
}

fn constraint_rows(reply: GraphReply) -> GraphResult<Vec<GraphConstraint>> {
    let (columns, rows, _) = reply.into_parts();
    if columns != CONSTRAINT_COLUMNS {
        return Err(GraphError::Undecodable(
            "db.constraints() returned unexpected columns".into(),
        ));
    }
    rows.into_iter()
        .enumerate()
        .map(|(i, row)| {
            constraint_row(row)
                .map_err(|m| GraphError::Undecodable(format!("constraint row {}: {m}", i + 1)))
        })
        .collect()
}

fn constraint_row(row: Vec<GraphValue>) -> Result<GraphConstraint, &'static str> {
    let Ok([kind, label, properties, entity, status]) = <[GraphValue; 5]>::try_from(row) else {
        return Err("expected 5 columns");
    };
    let kind = string(kind).ok_or("the kind is not a string")?;
    let name = string(label).ok_or("the label or type is not a string")?;
    let GraphValue::List(properties) = properties else {
        return Err("the properties are not a list");
    };
    let properties = properties
        .into_iter()
        .map(string)
        .collect::<Option<Vec<_>>>()
        .ok_or("a property is not a string")?;
    let entity_type = string(entity).ok_or("the entity type is not a string")?;
    let status = ConstraintStatus::parse(string(status).ok_or("the status is not a string")?);
    let on = match entity_type.as_str() {
        "NODE" => Some(Entity::Node(Label::unchecked(name.clone()))),
        "RELATIONSHIP" => Some(Entity::Edge(RelType::unchecked(name.clone()))),
        _ => None,
    };
    let covered = |on| EntityConstraint {
        on,
        properties: properties.iter().cloned().map(PropKey::unchecked).collect(),
    };
    let constraint = match (kind.as_str(), on) {
        (UNIQUE, Some(on)) => Constraint::Unique(covered(on)),
        (MANDATORY, Some(on)) => Constraint::Mandatory(covered(on)),
        _ => Constraint::Unsupported(UnsupportedConstraint {
            kind,
            entity_type,
            name,
            properties,
        }),
    };
    Ok(GraphConstraint { constraint, status })
}

impl GraphConstraint {
    /// The bindings' form, as the module docs specify.
    fn into_value(self) -> Value {
        let (kind, entity, name, properties) = match &self.constraint {
            Constraint::Unique(c) | Constraint::Mandatory(c) => (
                if matches!(self.constraint, Constraint::Unique(_)) {
                    UNIQUE
                } else {
                    MANDATORY
                },
                c.on.token(),
                c.on.name(),
                c.properties.iter().map(|k| bulk(k.as_str())).collect(),
            ),
            Constraint::Unsupported(other) => (
                other.kind.as_str(),
                match other.entity_type.as_str() {
                    "RELATIONSHIP" => "EDGE",
                    entity_type => entity_type,
                },
                other.name.as_str(),
                other.properties.iter().map(|p| bulk(p)).collect(),
            ),
        };
        Value::Array(vec![
            bulk(kind),
            bulk(entity),
            bulk(name),
            Value::Array(properties),
            bulk(self.status.token()),
        ])
    }
}

/// A typed constraint call from the bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConstraintCall {
    Create,
    Drop,
    List,
}

impl ConstraintCall {
    const ALL: [ConstraintCall; 3] = [
        ConstraintCall::Create,
        ConstraintCall::Drop,
        ConstraintCall::List,
    ];

    /// The marked command's name, never sent: the graph hook replaces the
    /// command with a `GRAPH.CONSTRAINT` or a `GRAPH.RO_QUERY`. It names the bindings'
    /// OpenTelemetry span, as an index call's does.
    fn marker(self) -> &'static str {
        match self {
            ConstraintCall::Create => "GRAPH.CREATE_CONSTRAINT",
            ConstraintCall::Drop => "GRAPH.DROP_CONSTRAINT",
            ConstraintCall::List => "GRAPH.LIST_CONSTRAINTS",
        }
    }

    /// The constraint call a marked command makes, if it is one.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        let name = cmd.arg_idx(0)?;
        Self::ALL
            .into_iter()
            .find(|call| call.marker().as_bytes() == name)
    }

    /// The command `RequestType::get_command` builds for this call.
    pub(crate) fn typed_command(self) -> Cmd {
        let mut cmd = cmd(self.marker());
        cmd.set_typed_graph_call(true);
        cmd
    }

    /// Checks a binding's marked command and replaces its arguments with the
    /// server command, keeping its span and flags. A refused command is left
    /// as given.
    pub(crate) fn prepare(self, cmd: &mut Cmd, routing: Option<&RoutingInfo>) -> GraphResult<()> {
        check_single_node(routing)?;
        let graph = cmd
            .arg_idx(1)
            .ok_or_else(|| argument_error("a constraint call takes a graph name"))?;
        let tokens: Vec<&[u8]> = (2..cmd.args_iter().len())
            .filter_map(|i| cmd.arg_idx(i))
            .collect();
        let server = match self {
            ConstraintCall::List if tokens.is_empty() => {
                list_constraints_query_of(graph.to_vec())?.to_cmd()
            }
            ConstraintCall::List => {
                return Err(argument_error(
                    "a constraint listing takes only a graph name",
                ));
            }
            ConstraintCall::Create => parse_constraint(&tokens)?.create_cmd(graph)?,
            ConstraintCall::Drop => parse_constraint(&tokens)?.drop_cmd(graph)?,
        };
        cmd.replace_args(server);
        Ok(())
    }

    /// The bindings' listing form: `[GRAPH_REPLY_FORMAT_VERSION,
    /// [constraint…]]`.
    pub(crate) fn shape_listing(reply: GraphReply) -> GraphResult<Value> {
        Ok(Value::Array(vec![
            Value::Int(GRAPH_REPLY_FORMAT_VERSION),
            Value::Array(
                constraint_rows(reply)?
                    .into_iter()
                    .map(GraphConstraint::into_value)
                    .collect(),
            ),
        ]))
    }

    /// What the bindings get for a create: its status word.
    pub(crate) fn shape_created(reply: Value) -> GraphResult<Value> {
        Ok(bulk(created_status(reply)?.token()))
    }

    /// What the bindings get for a drop: `OK`.
    pub(crate) fn shape_dropped(reply: Value) -> GraphResult<Value> {
        check_dropped(reply)?;
        Ok(Value::Okay)
    }
}

fn bulk(s: &str) -> Value {
    Value::BulkString(s.as_bytes().to_vec().into())
}

/// Parses `UNIQUE|MANDATORY NODE|EDGE <name> <property>…`, the tokens after
/// the graph name, as [`parse_index`] parses an index's. A listed
/// [`Constraint::Unsupported`] comes back in the server's words, and is
/// refused as on the Rust path. Only the kind and entity-type tokens, which
/// come before the name, are ever quoted, and only when they read as a
/// server word.
fn parse_constraint(tokens: &[&[u8]]) -> GraphResult<Constraint> {
    let kind = tokens.first().copied().unwrap_or_default();
    let unique = match kind {
        b"UNIQUE" => true,
        b"MANDATORY" => false,
        _ => {
            let known = |k: &str| k.as_bytes().eq_ignore_ascii_case(kind);
            if known(UNIQUE) || known(MANDATORY) {
                return Err(at(0, "constraint kinds are uppercase"));
            }
            if is_server_word(kind) {
                // Uppercase ASCII, so the conversion loses nothing.
                let kind = String::from_utf8_lossy(kind);
                return Err(at(0, &unsupported_constraint_kind(&kind)));
            }
            return Err(at(0, "unknown constraint kind"));
        }
    };
    if let Some(entity) = tokens.get(1).copied()
        && is_server_word(entity)
        && ![&b"NODE"[..], b"EDGE", b"RELATIONSHIP"].contains(&entity)
    {
        return Err(at(1, UNSUPPORTED_CONSTRAINT_ENTITY));
    }
    let (on, properties) = parse_entity_tokens(tokens)?;
    let covered = EntityConstraint::checked(on, properties)?;
    Ok(if unique {
        Constraint::Unique(covered)
    } else {
        Constraint::Mandatory(covered)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::{ErrorKind, RedisError};

    fn node(label: &str) -> Entity {
        Entity::Node(Label::new(label).unwrap())
    }

    fn edge(rel_type: &str) -> Entity {
        Entity::Edge(RelType::new(rel_type).unwrap())
    }

    fn keys(names: &[&str]) -> Vec<PropKey> {
        names.iter().map(|n| PropKey::new(*n).unwrap()).collect()
    }

    fn range(on: Entity, names: &[&str]) -> Index {
        Index::range(on, keys(names)).unwrap()
    }

    fn args(cmd: &Cmd) -> Vec<Vec<u8>> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => b.to_vec(),
                redis::Arg::Cursor => b"<cursor>".to_vec(),
            })
            .collect()
    }

    fn text(query: &GraphQuery) -> &str {
        std::str::from_utf8(query.query()).unwrap()
    }

    #[track_caller]
    fn assert_client_error(err: RedisError, detail: &str, hidden: &str) {
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        let shown = err.to_string();
        assert!(shown.contains(detail), "{shown}");
        assert!(hidden.is_empty() || !shown.contains(hidden), "{shown}");
    }

    #[test]
    fn a_range_index_is_written_in_cypher_with_names_in_backticks() {
        let on_node = range(node("My Label"), &["a b", "ß"]);
        let create = on_node.create_query("social").unwrap();
        assert_eq!(create.kind(), GraphQueryKind::Query);
        assert_eq!(create.graph(), b"social");
        assert_eq!(
            text(&create),
            "CREATE INDEX FOR (n:`My Label`) ON (n.`a b`, n.`ß`)"
        );
        assert_eq!(
            text(&on_node.drop_query("social").unwrap()),
            "DROP INDEX FOR (n:`My Label`) ON (n.`a b`, n.`ß`)"
        );
        let on_edge = range(edge("KNOWS"), &["since"]);
        assert_eq!(
            text(&on_edge.create_query("g").unwrap()),
            "CREATE INDEX FOR ()-[n:`KNOWS`]-() ON (n.`since`)"
        );
        assert_eq!(
            text(&on_edge.drop_query("g").unwrap()),
            "DROP INDEX FOR ()-[n:`KNOWS`]-() ON (n.`since`)"
        );
    }

    #[test]
    fn a_name_is_refused_when_empty_or_with_a_backtick_or_nul() {
        for bad in ["", "a`b", "a\0b"] {
            let errors = [
                Label::new(bad).unwrap_err(),
                RelType::new(bad).unwrap_err(),
                PropKey::new(bad).unwrap_err(),
            ];
            for (err, what) in
                errors
                    .into_iter()
                    .zip(["label", "relationship type", "property key"])
            {
                assert_client_error(err, what, if bad.is_empty() { "" } else { bad });
            }
        }
        assert_eq!(Label::new("Person").unwrap().as_str(), "Person");
    }

    #[test]
    fn a_range_index_needs_a_property() {
        let err = Index::range(node("L"), []).unwrap_err();
        assert_client_error(err, "at least one property", "");
    }

    #[test]
    fn a_range_index_refuses_a_repeated_property_by_position() {
        let err = Index::range(node("L"), keys(&["a", "secret", "secret"])).unwrap_err();
        assert_client_error(err, "properties 2 and 3 are the same", "secret");
    }

    #[test]
    fn a_range_index_keeps_its_entity_and_properties() {
        let Index::Range(index) = range(edge("T"), &["b", "a"]) else {
            panic!("a range index");
        };
        assert_eq!(index.on(), &edge("T"));
        assert_eq!(index.properties(), keys(&["b", "a"]));
    }

    #[test]
    fn a_graph_name_with_a_nul_byte_is_refused() {
        let index = range(node("L"), &["a"]);
        for err in [
            index.create_query("g\0x").unwrap_err(),
            index.drop_query("g\0x").unwrap_err(),
        ] {
            assert_client_error(err, "a graph name can't contain a NUL", "");
        }
    }

    #[test]
    fn create_and_drop_return_ok_to_the_bindings() {
        for call in [IndexCall::Create, IndexCall::Drop] {
            assert_eq!(
                call.shape_reply(GraphReply::default()).unwrap(),
                Value::Okay
            );
        }
    }

    fn marked(call: IndexCall, tokens: &[&[u8]]) -> Cmd {
        let mut cmd = call.typed_command();
        for t in tokens {
            cmd.arg(*t);
        }
        cmd
    }

    #[test]
    fn the_bindings_tokens_build_the_rust_paths_query_and_keep_the_marks() {
        let cases: [(IndexCall, &[&[u8]], GraphQuery); 3] = [
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"NODE", b"My Label", b"a", b"b"],
                range(node("My Label"), &["a", "b"])
                    .create_query("g")
                    .unwrap(),
            ),
            (
                IndexCall::Drop,
                &[b"g", b"RANGE", b"EDGE", b"T", b"p"],
                range(edge("T"), &["p"]).drop_query("g").unwrap(),
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"EDGE", b"T", b"p"],
                range(edge("T"), &["p"]).create_query("g").unwrap(),
            ),
        ];
        for (call, tokens, query) in cases {
            let mut cmd = marked(call, tokens);
            cmd.set_is_blocking(true);
            assert_eq!(IndexCall::of(&cmd), Some(call));
            call.prepare(&mut cmd, None).unwrap();
            assert_eq!(args(&cmd), args(&query.to_cmd()), "{call:?}");
            assert!(cmd.is_typed_graph_call() && cmd.is_blocking(), "marks kept");
        }
    }

    #[test]
    fn only_a_marked_command_with_a_marker_name_is_an_index_call() {
        assert_eq!(IndexCall::of(&cmd("GRAPH.CREATE_INDEX")), None);
        let mut query = cmd("GRAPH.QUERY");
        query.set_typed_graph_call(true);
        assert_eq!(IndexCall::of(&query), None);
        let mut lower = cmd("graph.drop_index");
        lower.set_typed_graph_call(true);
        assert_eq!(IndexCall::of(&lower), None);
    }

    #[test]
    fn the_bindings_tokens_are_checked_by_position() {
        let long = [b'K'; 33];
        let cases: [(IndexCall, &[&[u8]], &str); 15] = [
            (IndexCall::Create, &[], "takes a graph name"),
            (IndexCall::Create, &[b"g"], "argument 2: unknown index kind"),
            (
                IndexCall::Create,
                &[b"g", b""],
                "argument 2: unknown index kind",
            ),
            (
                IndexCall::Create,
                &[b"g", &long],
                "argument 2: unknown index kind",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"NODE", b"L"],
                "argument 5: missing",
            ),
            (
                IndexCall::Drop,
                &[b"g", b"VECTOR", b"NODE", b"L", b"p"],
                "argument 2: indexes of kind VECTOR can't be created or dropped",
            ),
            (
                IndexCall::Create,
                &[b"g", b"CCH", b"EDGE", b"T", b"p"],
                "argument 2: indexes of kind CCH can't be created or dropped",
            ),
            (
                IndexCall::Create,
                &[b"g", b"range", b"NODE", b"L", b"p"],
                "argument 2: index kinds are uppercase",
            ),
            (
                IndexCall::Create,
                &[b"g", b"secret", b"NODE", b"L", b"p"],
                "argument 2: unknown index kind",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"VERTEX", b"L", b"p"],
                "argument 3: expected NODE or EDGE",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"NODE", b"se`cret", b"p"],
                "argument 4: label: a name can't contain a backtick",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"NODE", b"", b"p"],
                "argument 4: label: a name can't be empty",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"EDGE", b"T", b"secret\0"],
                "argument 5: property key: a name can't contain a NUL",
            ),
            (
                IndexCall::Create,
                &[b"g", b"RANGE", b"EDGE", b"T", b"p", b"\xff"],
                "argument 6: not valid UTF-8",
            ),
            (
                IndexCall::Drop,
                &[b"g", b"RANGE", b"NODE", b"L", b"secret", b"secret"],
                "properties 1 and 2 are the same",
            ),
        ];
        for (call, tokens, detail) in cases {
            let mut cmd = marked(call, tokens);
            let err = RedisError::from(call.prepare(&mut cmd, None).unwrap_err());
            assert_client_error(err, detail, "secret");
            assert_eq!(args(&cmd).len(), tokens.len() + 1, "left as given");
        }
    }

    #[test]
    fn a_misplaced_name_in_the_kind_token_is_not_shown() {
        let mut cmd = marked(IndexCall::Create, &[b"g", b"Person", b"NODE", b"L", b"p"]);
        let err = RedisError::from(IndexCall::Create.prepare(&mut cmd, None).unwrap_err());
        assert_client_error(err, "argument 2: unknown index kind", "Person");
    }

    #[test]
    fn the_bindings_graph_name_with_a_nul_byte_is_refused() {
        let mut cmd = marked(IndexCall::Drop, &[b"g\0x", b"RANGE", b"NODE", b"L", b"p"]);
        let err = RedisError::from(IndexCall::Drop.prepare(&mut cmd, None).unwrap_err());
        assert_client_error(err, "a graph name can't contain a NUL", "");
    }

    #[test]
    fn the_listing_is_a_read_only_query_of_fixed_columns() {
        let query = list_indices_query("social").unwrap();
        assert_eq!(query.kind(), GraphQueryKind::RoQuery);
        assert_eq!(
            text(&query),
            "CALL db.indexes() YIELD label, types, entitytype, status, info \
             RETURN label, types, entitytype, status, info"
        );
        let err = list_indices_query("g\0x").unwrap_err();
        assert_client_error(err, "a graph name can't contain a NUL", "");
    }

    // A compact reply, as FalkorDB 6.4.1 sends `list_indices_query`'s; RESP2
    // and RESP3 send the same arrays.
    fn s(text: &str) -> Value {
        Value::Array(vec![
            Value::Int(2),
            Value::BulkString(text.as_bytes().to_vec().into()),
        ])
    }

    fn list(items: Vec<Value>) -> Value {
        Value::Array(vec![Value::Int(6), Value::Array(items)])
    }

    fn map(entries: Vec<(&str, Value)>) -> Value {
        let flat = entries
            .into_iter()
            .flat_map(|(k, v)| [Value::BulkString(k.as_bytes().to_vec().into()), v])
            .collect();
        Value::Array(vec![Value::Int(10), Value::Array(flat)])
    }

    fn kinds(names: &[&str]) -> Value {
        list(names.iter().map(|k| s(k)).collect())
    }

    fn row(label: &str, types: Value, entity: &str, status: &str) -> Value {
        let info = map(vec![("fields", list(vec![map(vec![("name", s("f"))])]))]);
        Value::Array(vec![s(label), types, s(entity), s(status), info])
    }

    fn listing(rows: Vec<Value>) -> GraphReply {
        listing_with(&COLUMNS, rows)
    }

    fn listing_with(columns: &[&str], rows: Vec<Value>) -> GraphReply {
        let header = columns
            .iter()
            .map(|c| {
                Value::Array(vec![
                    Value::Int(1),
                    Value::BulkString(c.as_bytes().to_vec().into()),
                ])
            })
            .collect();
        crate::graph::decode_reply(
            Value::Array(vec![
                Value::Array(header),
                Value::Array(rows),
                Value::Array(vec![]),
            ]),
            false,
            None,
            |_| {},
        )
        .unwrap()
    }

    fn one_row(label: &str, types: Value, entity: &str, status: &str) -> Vec<GraphIndex> {
        list_indices(listing(vec![row(label, types, entity, status)])).unwrap()
    }

    /// The captured listing: range on `P.a` and `P.b`, full-text on `P.b`,
    /// range on the relationship type `R`'s `w`.
    fn captured() -> GraphReply {
        listing(vec![
            row(
                "P",
                map(vec![
                    ("a", kinds(&["RANGE"])),
                    ("b", kinds(&["RANGE", "FULLTEXT"])),
                ]),
                "NODE",
                "OPERATIONAL",
            ),
            row(
                "R",
                map(vec![("w", kinds(&["RANGE"]))]),
                "RELATIONSHIP",
                "OPERATIONAL",
            ),
        ])
    }

    fn info_value() -> GraphValue {
        let map = |entries| GraphValue::Map(crate::graph::GraphMap::new(entries).unwrap());
        map(vec![(
            "fields".into(),
            GraphValue::List(vec![map(vec![(
                "name".into(),
                GraphValue::String("f".into()),
            )])]),
        )])
    }

    fn unsupported(kind: &str, entity_type: &str, name: &str, properties: &[&str]) -> Index {
        Index::Unsupported(UnsupportedIndex {
            kind: kind.into(),
            entity_type: entity_type.into(),
            name: name.into(),
            properties: properties.iter().map(|p| p.to_string()).collect(),
        })
    }

    #[test]
    fn the_listing_splits_each_row_into_one_index_per_kind() {
        let indexes = list_indices(captured()).unwrap();
        let expected = [
            range(node("P"), &["a", "b"]),
            unsupported("FULLTEXT", "NODE", "P", &["b"]),
            range(edge("R"), &["w"]),
        ];
        assert_eq!(indexes.len(), expected.len());
        for (listed, index) in indexes.iter().zip(expected) {
            assert_eq!(listed.index, index);
            assert_eq!(listed.status, IndexStatus::Operational);
            assert_eq!(listed.info, info_value());
        }
    }

    #[test]
    fn the_listing_reads_an_index_under_construction() {
        let types = || map(vec![("v", kinds(&["RANGE"]))]);
        let indexes = one_row(
            "P",
            types(),
            "NODE",
            "[Indexing] 40000/2000000: UNDER CONSTRUCTION",
        );
        assert_eq!(
            indexes[0].status,
            IndexStatus::UnderConstruction {
                indexed: 40000,
                total: 2000000
            }
        );
    }

    #[test]
    fn a_status_the_client_does_not_know_is_listed_as_unknown() {
        for status in [
            "PAUSED",
            "[Indexing] +1/2: UNDER CONSTRUCTION",
            "[Indexing] x/2: UNDER CONSTRUCTION",
            "[Indexing] 1/: UNDER CONSTRUCTION",
        ] {
            let indexes = one_row("P", map(vec![("v", kinds(&["RANGE"]))]), "NODE", status);
            assert_eq!(indexes[0].status, IndexStatus::Unknown(status.into()));
            assert_eq!(indexes[0].index, range(node("P"), &["v"]));
        }
    }

    #[test]
    fn an_index_count_above_i64_max_fails_the_row() {
        let status = "[Indexing] 1/9223372036854775808: UNDER CONSTRUCTION";
        let reply = listing(vec![row(
            "P",
            map(vec![("v", kinds(&["RANGE"]))]),
            "NODE",
            status,
        )]);
        let err = list_indices(reply).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        assert!(
            err.to_string().contains("index row 1: an index count"),
            "{err}"
        );
    }

    #[test]
    fn an_index_on_an_unknown_entity_type_is_listed_as_unsupported() {
        let types = map(vec![("v", kinds(&["RANGE"]))]);
        let indexes = one_row("H", types, "HYPEREDGE", "OPERATIONAL");
        assert_eq!(
            indexes[0].index,
            unsupported("RANGE", "HYPEREDGE", "H", &["v"])
        );
        let err = indexes[0].index.drop_query("g").unwrap_err();
        assert_client_error(
            err,
            "an index on this entity type can't be created or dropped",
            "H",
        );
    }

    #[test]
    fn an_unsupported_index_is_refused_naming_its_kind() {
        let index = unsupported("FULLTEXT", "NODE", "Doc", &["text"]);
        for err in [
            index.create_query("g").unwrap_err(),
            index.drop_query("g").unwrap_err(),
        ] {
            assert_client_error(
                err,
                "indexes of kind FULLTEXT can't be created or dropped",
                "Doc",
            );
        }
    }

    #[test]
    fn a_listed_name_the_client_cannot_write_is_listed_and_refused_on_drop() {
        let types = map(vec![("a", kinds(&["RANGE"])), ("", kinds(&["RANGE"]))]);
        let index = &one_row("P", types, "NODE", "OPERATIONAL")[0].index;
        let Index::Range(range) = index else {
            panic!("a range index, got {index:?}");
        };
        assert_eq!(range.properties()[1].as_str(), "");
        let err = index.drop_query("g").unwrap_err();
        assert_client_error(err, "property 2: property key: a name can't be empty", "");
        let types = map(vec![("a", kinds(&["RANGE"]))]);
        let index = &one_row("se`cret", types, "RELATIONSHIP", "OPERATIONAL")[0].index;
        let err = index.drop_query("g").unwrap_err();
        assert_client_error(
            err,
            "relationship type: a name can't contain a backtick",
            "secret",
        );
    }

    #[test]
    fn the_listing_fails_on_unexpected_columns() {
        let err = list_indices(listing_with(&["label"], vec![])).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        assert!(err.to_string().contains("unexpected columns"), "{err}");
    }

    #[test]
    fn the_listing_fails_on_a_row_it_cannot_read_by_position() {
        let ok_types = || map(vec![("secret", kinds(&["RANGE"]))]);
        let replace = |i: usize, value: Value| {
            let mut fields = match row("secret", ok_types(), "NODE", "OPERATIONAL") {
                Value::Array(fields) => fields,
                _ => unreachable!(),
            };
            fields[i] = value;
            Value::Array(fields)
        };
        let int = || Value::Array(vec![Value::Int(3), Value::Int(1)]);
        let cases = [
            (replace(0, int()), "the label or type is not a string"),
            (replace(2, int()), "the entity type is not a string"),
            (replace(3, int()), "the status is not a string"),
            (replace(1, list(vec![])), "the index types are not a map"),
            (
                replace(1, map(vec![("secret", s("RANGE"))])),
                "a property's index kinds are not a list",
            ),
            (
                replace(1, map(vec![("secret", list(vec![int()]))])),
                "an index kind is not a string",
            ),
            (
                replace(1, map(vec![("secret", kinds(&["RANGE", "RANGE"]))])),
                "a property lists a kind twice",
            ),
        ];
        for (bad, detail) in cases {
            let good = row("P", ok_types(), "NODE", "OPERATIONAL");
            let err = list_indices(listing(vec![good, bad])).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
            assert!(
                err.to_string().contains(&format!("index row 2: {detail}")),
                "{err}"
            );
            assert!(!err.to_string().contains("secret"), "{err}");
        }
    }

    #[test]
    fn a_row_without_five_fields_is_refused() {
        let row = vec![GraphValue::Null; 4];
        assert_eq!(split_row(row, &mut Vec::new()), Err("expected 5 columns"));
    }

    #[test]
    fn a_listed_range_index_drops_as_is() {
        let indexes = list_indices(captured()).unwrap();
        assert_eq!(
            text(&indexes[0].index.drop_query("g").unwrap()),
            "DROP INDEX FOR (n:`P`) ON (n.`a`, n.`b`)"
        );
    }

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec().into())
    }

    fn entry(fields: [Value; 7]) -> Value {
        let mut fields = fields.to_vec();
        fields.push(info_value().into_value());
        Value::Array(fields)
    }

    #[test]
    fn the_bindings_listing_form_holds_the_version_and_an_index_under_construction() {
        let reply = listing(vec![row(
            "P",
            map(vec![("v", kinds(&["RANGE"]))]),
            "NODE",
            "[Indexing] 1/3: UNDER CONSTRUCTION",
        )]);
        assert_eq!(
            IndexCall::List.shape_reply(reply).unwrap(),
            Value::Array(vec![
                Value::Int(GRAPH_REPLY_FORMAT_VERSION),
                Value::Array(vec![entry([
                    bulk("RANGE"),
                    bulk("NODE"),
                    bulk("P"),
                    Value::Array(vec![bulk("v")]),
                    bulk("UNDER_CONSTRUCTION"),
                    Value::Int(1),
                    Value::Int(3),
                ])]),
            ])
        );
    }

    #[test]
    fn the_bindings_listing_form_holds_an_operational_edge_index() {
        let listed = list_indices(captured()).unwrap().remove(2).into_value();
        assert_eq!(
            listed,
            entry([
                bulk("RANGE"),
                bulk("EDGE"),
                bulk("R"),
                Value::Array(vec![bulk("w")]),
                bulk("OPERATIONAL"),
                Value::Nil,
                Value::Nil,
            ])
        );
    }

    #[test]
    fn the_bindings_listing_form_holds_an_unsupported_index_with_an_unknown_status() {
        let types = map(vec![("t", kinds(&["FULLTEXT"]))]);
        let listed = one_row("H", types, "HYPEREDGE", "PAUSED")
            .remove(0)
            .into_value();
        assert_eq!(
            listed,
            entry([
                bulk("FULLTEXT"),
                bulk("HYPEREDGE"),
                bulk("H"),
                Value::Array(vec![bulk("t")]),
                bulk("UNKNOWN"),
                Value::Nil,
                Value::Nil,
            ])
        );
    }

    #[test]
    fn the_bindings_listing_form_names_a_relationship_type_edge_for_any_kind() {
        let types = map(vec![("t", kinds(&["FULLTEXT"]))]);
        let listed = one_row("R", types, "RELATIONSHIP", "OPERATIONAL")
            .remove(0)
            .into_value();
        assert_eq!(
            listed,
            entry([
                bulk("FULLTEXT"),
                bulk("EDGE"),
                bulk("R"),
                Value::Array(vec![bulk("t")]),
                bulk("OPERATIONAL"),
                Value::Nil,
                Value::Nil,
            ])
        );
    }

    #[test]
    fn the_bindings_list_token_builds_the_rust_paths_query() {
        let mut cmd = marked(IndexCall::List, &[b"g"]);
        assert_eq!(IndexCall::of(&cmd), Some(IndexCall::List));
        IndexCall::List.prepare(&mut cmd, None).unwrap();
        assert_eq!(args(&cmd), args(&list_indices_query("g").unwrap().to_cmd()));
        assert!(cmd.is_typed_graph_call(), "mark kept");
    }

    #[test]
    fn the_bindings_listing_takes_only_a_graph_name() {
        let mut cmd = marked(IndexCall::List, &[b"g", b"secret"]);
        let err = RedisError::from(IndexCall::List.prepare(&mut cmd, None).unwrap_err());
        assert_client_error(err, "takes only a graph name", "secret");
        assert_eq!(args(&cmd).len(), 3, "left as given");
    }

    fn unique(on: Entity, names: &[&str]) -> Constraint {
        Constraint::unique(on, keys(names)).unwrap()
    }

    fn mandatory(on: Entity, names: &[&str]) -> Constraint {
        Constraint::mandatory(on, keys(names)).unwrap()
    }

    fn strings(cmd: &Cmd) -> Vec<String> {
        args(cmd)
            .into_iter()
            .map(|a| String::from_utf8(a).unwrap())
            .collect()
    }

    #[test]
    fn a_constraint_is_sent_as_graph_constraint_with_plain_names() {
        let constraint = unique(node("Person"), &["email", "tenant"]);
        assert_eq!(
            strings(&constraint.create_cmd(b"social").unwrap()),
            [
                "GRAPH.CONSTRAINT",
                "CREATE",
                "social",
                "UNIQUE",
                "NODE",
                "Person",
                "PROPERTIES",
                "2",
                "email",
                "tenant"
            ]
        );
        let dropped = strings(&mandatory(node("P"), &["a"]).drop_cmd(b"g").unwrap());
        assert_eq!(dropped[..4], ["GRAPH.CONSTRAINT", "DROP", "g", "MANDATORY"]);
    }

    #[test]
    fn a_constraint_on_a_relationship_type_is_sent_as_relationship() {
        let constraint = mandatory(edge("KNOWS"), &["since"]);
        assert_eq!(
            strings(&constraint.create_cmd(b"g").unwrap())[4..6],
            ["RELATIONSHIP", "KNOWS"]
        );
    }

    #[test]
    fn a_constraint_refuses_no_property_or_a_repeated_one_by_position() {
        let err = Constraint::mandatory(node("L"), []).unwrap_err();
        assert_client_error(err, "a constraint needs at least one property", "");
        let err = Constraint::unique(node("L"), keys(&["a", "secret", "secret"])).unwrap_err();
        assert_client_error(err, "properties 2 and 3 are the same", "secret");
    }

    #[test]
    fn a_constraint_keeps_its_entity_and_properties() {
        let Constraint::Mandatory(covered) = mandatory(edge("T"), &["b", "a"]) else {
            panic!("a mandatory constraint");
        };
        assert_eq!(covered.on(), &edge("T"));
        assert_eq!(covered.properties(), keys(&["b", "a"]));
    }

    #[test]
    fn a_constraint_on_names_from_a_listed_index_the_client_cannot_write_is_refused() {
        let listed = |label: &str, props: &[&str]| {
            let types = map(props.iter().map(|p| (*p, kinds(&["RANGE"]))).collect());
            let Index::Range(range) = one_row(label, types, "NODE", "OPERATIONAL").remove(0).index
            else {
                panic!("a range index");
            };
            range
        };
        for (range, detail, hidden) in [
            (
                listed("se`cret", &["a"]),
                "label: a name can't contain a backtick",
                "secret",
            ),
            (
                listed("L", &["a", ""]),
                "property 2: property key: a name can't be empty",
                "",
            ),
            (
                listed("L", &["secret\0"]),
                "property 1: property key: a name can't contain a NUL",
                "secret",
            ),
        ] {
            let on = range.on().clone();
            let properties = range.properties().to_vec();
            for constraint in [
                Constraint::unique(on.clone(), properties.clone()).unwrap(),
                Constraint::mandatory(on, properties).unwrap(),
            ] {
                for err in [constraint.create_cmd(b"g"), constraint.drop_cmd(b"g")] {
                    assert_client_error(err.unwrap_err().into(), detail, hidden);
                }
            }
        }
    }

    #[test]
    fn a_constraint_on_a_graph_name_with_a_nul_byte_is_refused() {
        let constraint = mandatory(node("L"), &["a"]);
        for err in [
            constraint.create_cmd(b"g\0x").unwrap_err(),
            constraint.drop_cmd(b"g\0x").unwrap_err(),
        ] {
            assert_client_error(err.into(), "a graph name can't contain a NUL", "");
        }
    }

    fn marked_constraint(call: ConstraintCall, tokens: &[&[u8]]) -> Cmd {
        let mut cmd = call.typed_command();
        for t in tokens {
            cmd.arg(*t);
        }
        cmd
    }

    #[test]
    fn the_bindings_constraint_tokens_build_the_rust_paths_command_and_keep_the_marks() {
        let cases: [(ConstraintCall, &[&[u8]], Cmd); 2] = [
            (
                ConstraintCall::Create,
                &[b"g", b"UNIQUE", b"NODE", b"Person", b"email", b"tenant"],
                unique(node("Person"), &["email", "tenant"])
                    .create_cmd(b"g")
                    .unwrap(),
            ),
            (
                ConstraintCall::Drop,
                &[b"g", b"MANDATORY", b"EDGE", b"T", b"p"],
                mandatory(edge("T"), &["p"]).drop_cmd(b"g").unwrap(),
            ),
        ];
        for (call, tokens, server) in cases {
            let mut cmd = marked_constraint(call, tokens);
            cmd.set_is_blocking(true);
            assert_eq!(ConstraintCall::of(&cmd), Some(call));
            call.prepare(&mut cmd, None).unwrap();
            assert_eq!(args(&cmd), args(&server), "{call:?}");
            assert!(cmd.is_typed_graph_call() && cmd.is_blocking(), "marks kept");
        }
    }

    #[test]
    fn only_a_marked_command_with_a_marker_name_is_a_constraint_call() {
        assert_eq!(ConstraintCall::of(&cmd("GRAPH.CREATE_CONSTRAINT")), None);
        let mut lower = cmd("graph.drop_constraint");
        lower.set_typed_graph_call(true);
        assert_eq!(ConstraintCall::of(&lower), None);
        assert_eq!(ConstraintCall::of(&IndexCall::List.typed_command()), None);
    }

    #[test]
    fn the_bindings_constraint_tokens_are_checked_by_position() {
        let cases: [(ConstraintCall, &[&[u8]], &str); 9] = [
            (ConstraintCall::Create, &[], "takes a graph name"),
            (
                ConstraintCall::Create,
                &[b"g"],
                "argument 2: unknown constraint kind",
            ),
            (
                ConstraintCall::Create,
                &[b"g", b"unique", b"NODE", b"L", b"p"],
                "argument 2: constraint kinds are uppercase",
            ),
            (
                ConstraintCall::Drop,
                &[b"g", b"secret", b"NODE", b"L", b"p"],
                "argument 2: unknown constraint kind",
            ),
            (
                ConstraintCall::Create,
                &[b"g", b"MANDATORY", b"RELATIONSHIP", b"L", b"p"],
                "argument 3: expected NODE or EDGE",
            ),
            (
                ConstraintCall::Create,
                &[b"g", b"UNIQUE", b"NODE", b"se`cret", b"p"],
                "argument 4: label: a name can't contain a backtick",
            ),
            (
                ConstraintCall::Create,
                &[b"g", b"UNIQUE", b"NODE", b"L"],
                "argument 5: missing",
            ),
            (
                ConstraintCall::Drop,
                &[b"g", b"MANDATORY", b"EDGE", b"T", b"p", b"\xff"],
                "argument 6: not valid UTF-8",
            ),
            (
                ConstraintCall::Drop,
                &[b"g", b"MANDATORY", b"NODE", b"L", b"secret", b"secret"],
                "properties 1 and 2 are the same",
            ),
        ];
        for (call, tokens, detail) in cases {
            let mut cmd = marked_constraint(call, tokens);
            let err = RedisError::from(call.prepare(&mut cmd, None).unwrap_err());
            assert_client_error(err, detail, "secret");
            assert_eq!(args(&cmd).len(), tokens.len() + 1, "left as given");
        }
    }

    #[test]
    fn the_bindings_constraint_graph_name_with_a_nul_byte_is_refused() {
        let mut cmd = marked_constraint(
            ConstraintCall::Create,
            &[b"g\0x", b"MANDATORY", b"NODE", b"L", b"p"],
        );
        let err = RedisError::from(ConstraintCall::Create.prepare(&mut cmd, None).unwrap_err());
        assert_client_error(err, "a graph name can't contain a NUL", "");
    }

    #[test]
    fn a_create_reply_is_read_as_a_status() {
        let pending = created_status(Value::SimpleString("PENDING".into())).unwrap();
        assert_eq!(pending, ConstraintStatus::Pending);
        assert_eq!(
            created_status(bulk("PENDING")).unwrap(),
            ConstraintStatus::Pending
        );
        assert_eq!(
            created_status(Value::SimpleString("LATER".into())).unwrap(),
            ConstraintStatus::Unknown("LATER".into())
        );
    }

    #[test]
    fn a_create_reply_without_a_status_fails() {
        for bad in [
            Value::Int(1),
            Value::Okay,
            Value::BulkString(vec![0xff].into()),
        ] {
            let err = RedisError::from(created_status(bad).unwrap_err());
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        }
    }

    #[test]
    fn a_drop_reply_must_be_ok() {
        assert!(check_dropped(Value::Okay).is_ok());
        let err =
            RedisError::from(check_dropped(Value::SimpleString("PENDING".into())).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
    }

    #[test]
    fn the_bindings_get_a_creates_status_word() {
        assert_eq!(
            ConstraintCall::shape_created(Value::SimpleString("PENDING".into())).unwrap(),
            bulk("PENDING")
        );
        assert_eq!(
            ConstraintCall::shape_created(Value::SimpleString("LATER".into())).unwrap(),
            bulk("UNKNOWN")
        );
    }

    #[test]
    fn the_bindings_get_ok_for_a_drop() {
        assert_eq!(
            ConstraintCall::shape_dropped(Value::Okay).unwrap(),
            Value::Okay
        );
    }

    #[test]
    fn the_constraint_listing_is_a_read_only_query_of_fixed_columns() {
        let query = list_constraints_query("social").unwrap();
        assert_eq!(query.kind(), GraphQueryKind::RoQuery);
        assert_eq!(
            text(&query),
            "CALL db.constraints() YIELD type, label, properties, entitytype, status \
             RETURN type, label, properties, entitytype, status"
        );
        let err = list_constraints_query("g\0x").unwrap_err();
        assert_client_error(err, "a graph name can't contain a NUL", "");
    }

    /// A `db.constraints()` row, as FalkorDB 6.4.1 sends it.
    fn listed_row(kind: &str, label: &str, props: &[&str], entity: &str, status: &str) -> Value {
        Value::Array(vec![s(kind), s(label), kinds(props), s(entity), s(status)])
    }

    fn constraint_listing(rows: Vec<Value>) -> GraphReply {
        listing_with(&CONSTRAINT_COLUMNS, rows)
    }

    fn one_listed(row: Value) -> GraphConstraint {
        list_constraints(constraint_listing(vec![row]))
            .unwrap()
            .remove(0)
    }

    #[test]
    fn the_constraint_listing_reads_a_constraint_on_several_properties() {
        let row = listed_row(
            "UNIQUE",
            "Person",
            &["email", "tenant"],
            "NODE",
            "OPERATIONAL",
        );
        assert_eq!(
            one_listed(row).constraint,
            unique(node("Person"), &["email", "tenant"])
        );
    }

    #[test]
    fn the_constraint_listing_reads_a_relationship_type() {
        let row = listed_row(
            "MANDATORY",
            "KNOWS",
            &["since"],
            "RELATIONSHIP",
            "OPERATIONAL",
        );
        assert_eq!(
            one_listed(row).constraint,
            mandatory(edge("KNOWS"), &["since"])
        );
    }

    #[test]
    fn the_constraint_listing_reads_every_status_and_keeps_an_unknown_one() {
        for (status, expected) in [
            ("PENDING", ConstraintStatus::Pending),
            ("UNDER CONSTRUCTION", ConstraintStatus::UnderConstruction),
            ("OPERATIONAL", ConstraintStatus::Operational),
            ("FAILED", ConstraintStatus::Failed),
            (
                "UNDER_CONSTRUCTION",
                ConstraintStatus::Unknown("UNDER_CONSTRUCTION".into()),
            ),
            ("PAUSED", ConstraintStatus::Unknown("PAUSED".into())),
        ] {
            let row = listed_row("UNIQUE", "P", &["v"], "NODE", status);
            assert_eq!(one_listed(row).status, expected, "{status}");
        }
    }

    fn unsupported_constraint(
        kind: &str,
        entity_type: &str,
        name: &str,
        props: &[&str],
    ) -> Constraint {
        Constraint::Unsupported(UnsupportedConstraint {
            kind: kind.into(),
            entity_type: entity_type.into(),
            name: name.into(),
            properties: props.iter().map(|p| p.to_string()).collect(),
        })
    }

    #[test]
    fn a_constraint_of_an_unknown_kind_or_entity_type_is_listed_as_unsupported() {
        let reply = constraint_listing(vec![
            listed_row("EXISTS", "P", &["v"], "NODE", "OPERATIONAL"),
            listed_row("UNIQUE", "H", &["w"], "HYPEREDGE", "OPERATIONAL"),
        ]);
        let listed: Vec<Constraint> = list_constraints(reply)
            .unwrap()
            .into_iter()
            .map(|c| c.constraint)
            .collect();
        assert_eq!(
            listed,
            [
                unsupported_constraint("EXISTS", "NODE", "P", &["v"]),
                unsupported_constraint("UNIQUE", "HYPEREDGE", "H", &["w"]),
            ]
        );
    }

    #[test]
    fn an_unsupported_constraint_is_refused_naming_only_its_kind() {
        let other_kind = unsupported_constraint("EXISTS", "NODE", "Doc", &["text"]);
        for err in [
            other_kind.create_cmd(b"g").unwrap_err(),
            other_kind.drop_cmd(b"g").unwrap_err(),
        ] {
            assert_client_error(
                err.into(),
                "constraints of kind EXISTS can't be created or dropped by this client yet",
                "Doc",
            );
        }
        let other_entity = unsupported_constraint("UNIQUE", "HYPEREDGE", "Doc", &["text"]);
        let err = other_entity.drop_cmd(b"g").unwrap_err();
        assert_client_error(
            err.into(),
            "a constraint on this entity type can't be created or dropped",
            "Doc",
        );
    }

    /// A listed constraint's drop tokens, as a binding sends them back: the
    /// first four fields of its bindings form, the properties flattened.
    fn bindings_drop_tokens(listed: GraphConstraint) -> Vec<Vec<u8>> {
        let Value::Array(fields) = listed.into_value() else {
            panic!("the bindings form is an array");
        };
        let mut tokens = Vec::new();
        for field in fields.into_iter().take(4) {
            match field {
                Value::BulkString(b) => tokens.push(b.to_vec()),
                Value::Array(props) => tokens.extend(props.into_iter().map(|p| match p {
                    Value::BulkString(b) => b.to_vec(),
                    other => panic!("{other:?}"),
                })),
                other => panic!("{other:?}"),
            }
        }
        tokens
    }

    #[test]
    fn the_bindings_drop_of_a_listed_unsupported_constraint_reads_as_the_rust_paths() {
        let reply = constraint_listing(vec![
            listed_row("EXISTS", "Doc", &["text"], "NODE", "OPERATIONAL"),
            listed_row("NOT_NULL", "Doc", &["text"], "RELATIONSHIP", "FAILED"),
            listed_row("EXISTS", "Doc", &["text"], "HYPEREDGE", "OPERATIONAL"),
            listed_row("UNIQUE", "Doc", &["text"], "HYPEREDGE", "OPERATIONAL"),
            listed_row("MANDATORY", "Doc", &["text"], "PATH", "OPERATIONAL"),
        ]);
        let listed = list_constraints(reply).unwrap();
        assert_eq!(listed.len(), 5);
        for listed in listed {
            assert!(matches!(listed.constraint, Constraint::Unsupported(_)));
            let GraphError::Invalid(rust) = listed.constraint.drop_cmd(b"g").unwrap_err() else {
                panic!("the Rust path refuses it as an argument error");
            };
            let mut tokens = vec![b"g".to_vec()];
            tokens.extend(bindings_drop_tokens(listed));
            let tokens: Vec<&[u8]> = tokens.iter().map(Vec::as_slice).collect();
            let mut cmd = marked_constraint(ConstraintCall::Drop, &tokens);
            let err = ConstraintCall::Drop.prepare(&mut cmd, None).unwrap_err();
            let position = if rust.starts_with("constraints of kind") {
                "argument 2: "
            } else {
                "argument 3: "
            };
            assert_client_error(err.into(), &format!("{position}{rust}"), "Doc");
        }
    }

    #[test]
    fn the_bindings_constraint_kind_or_entity_type_is_quoted_only_as_a_server_word() {
        let cases: [(&[u8], &[u8], &str); 8] = [
            (b"Exists", b"NODE", "argument 2: unknown constraint kind"),
            (b"EXISTS1", b"NODE", "argument 2: unknown constraint kind"),
            (b"EX ISTS", b"NODE", "argument 2: unknown constraint kind"),
            (
                b"EXISTS\xff",
                b"NODE",
                "argument 2: unknown constraint kind",
            ),
            (b"UNIQUE", b"Hyperedge", "argument 3: expected NODE or EDGE"),
            (
                b"UNIQUE",
                b"HYPER-EDGE",
                "argument 3: expected NODE or EDGE",
            ),
            (b"UNIQUE", b"node", "argument 3: expected NODE or EDGE"),
            (b"MANDATORY", b"", "argument 3: expected NODE or EDGE"),
        ];
        for (kind, entity, detail) in cases {
            let mut cmd =
                marked_constraint(ConstraintCall::Drop, &[b"g", kind, entity, b"L", b"p"]);
            let err = RedisError::from(ConstraintCall::Drop.prepare(&mut cmd, None).unwrap_err());
            let quoted = if detail.starts_with("argument 2") {
                kind
            } else {
                entity
            };
            assert_client_error(err, detail, &String::from_utf8_lossy(quoted));
        }
    }

    #[test]
    fn a_listed_constraint_name_the_client_cannot_write_is_refused_on_drop() {
        let row = listed_row("MANDATORY", "P", &["a", ""], "NODE", "OPERATIONAL");
        let err = one_listed(row).constraint.drop_cmd(b"g").unwrap_err();
        assert_client_error(
            err.into(),
            "property 2: property key: a name can't be empty",
            "",
        );
    }

    #[test]
    fn a_listed_constraint_without_properties_or_with_one_twice_is_refused_on_drop() {
        for (props, detail) in [
            (&[][..], "a constraint needs at least one property"),
            (&["a", "a"], "properties 1 and 2 are the same"),
        ] {
            let row = listed_row("MANDATORY", "P", props, "NODE", "OPERATIONAL");
            let err = one_listed(row).constraint.drop_cmd(b"g").unwrap_err();
            assert_client_error(err.into(), detail, "");
        }
    }

    #[test]
    fn a_listed_constraint_drops_as_is() {
        let row = listed_row("MANDATORY", "KNOWS", &["since"], "RELATIONSHIP", "FAILED");
        let listed = one_listed(row).constraint;
        assert_eq!(
            args(&listed.drop_cmd(b"g").unwrap()),
            args(&mandatory(edge("KNOWS"), &["since"]).drop_cmd(b"g").unwrap())
        );
    }

    #[test]
    fn the_constraint_listing_fails_on_unexpected_columns() {
        let err = list_constraints(listing_with(&["type"], vec![])).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        assert!(err.to_string().contains("unexpected columns"), "{err}");
    }

    #[test]
    fn the_constraint_listing_fails_on_a_row_it_cannot_read_by_position() {
        let replace = |i: usize, value: Value| {
            let Value::Array(mut fields) =
                listed_row("UNIQUE", "secret", &["secret"], "NODE", "OPERATIONAL")
            else {
                unreachable!()
            };
            fields[i] = value;
            Value::Array(fields)
        };
        let int = || Value::Array(vec![Value::Int(3), Value::Int(1)]);
        let cases = [
            (replace(0, int()), "the kind is not a string"),
            (replace(1, int()), "the label or type is not a string"),
            (replace(2, s("secret")), "the properties are not a list"),
            (replace(2, list(vec![int()])), "a property is not a string"),
            (replace(3, int()), "the entity type is not a string"),
            (replace(4, int()), "the status is not a string"),
        ];
        for (bad, detail) in cases {
            let good = listed_row("UNIQUE", "P", &["v"], "NODE", "OPERATIONAL");
            let err = list_constraints(constraint_listing(vec![good, bad])).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
            assert!(
                err.to_string()
                    .contains(&format!("constraint row 2: {detail}")),
                "{err}"
            );
            assert!(!err.to_string().contains("secret"), "{err}");
        }
    }

    #[test]
    fn a_constraint_row_without_five_fields_is_refused() {
        let row = vec![GraphValue::Null; 4];
        assert_eq!(constraint_row(row), Err("expected 5 columns"));
    }

    fn constraint_entry(fields: [&str; 4], properties: &[&str]) -> Value {
        let [kind, entity, name, status] = fields;
        Value::Array(vec![
            bulk(kind),
            bulk(entity),
            bulk(name),
            Value::Array(properties.iter().map(|p| bulk(p)).collect()),
            bulk(status),
        ])
    }

    #[test]
    fn the_bindings_constraint_listing_form_holds_the_version_and_each_constraint() {
        let reply = constraint_listing(vec![
            listed_row(
                "UNIQUE",
                "Person",
                &["email", "tenant"],
                "NODE",
                "OPERATIONAL",
            ),
            listed_row("MANDATORY", "KNOWS", &["since"], "RELATIONSHIP", "FAILED"),
        ]);
        assert_eq!(
            ConstraintCall::shape_listing(reply).unwrap(),
            Value::Array(vec![
                Value::Int(GRAPH_REPLY_FORMAT_VERSION),
                Value::Array(vec![
                    constraint_entry(
                        ["UNIQUE", "NODE", "Person", "OPERATIONAL"],
                        &["email", "tenant"]
                    ),
                    constraint_entry(["MANDATORY", "EDGE", "KNOWS", "FAILED"], &["since"]),
                ]),
            ])
        );
    }

    #[test]
    fn the_bindings_constraint_listing_form_writes_status_words_and_server_words() {
        let reply = constraint_listing(vec![
            listed_row("UNIQUE", "P", &["v"], "NODE", "UNDER CONSTRUCTION"),
            listed_row("UNIQUE", "P", &["v"], "NODE", "PENDING"),
            listed_row("EXISTS", "R", &["w"], "RELATIONSHIP", "PAUSED"),
            listed_row("UNIQUE", "H", &["w"], "HYPEREDGE", "OPERATIONAL"),
        ]);
        let Value::Array(parts) = ConstraintCall::shape_listing(reply).unwrap() else {
            panic!("a listing");
        };
        assert_eq!(
            parts[1],
            Value::Array(vec![
                constraint_entry(["UNIQUE", "NODE", "P", "UNDER_CONSTRUCTION"], &["v"]),
                constraint_entry(["UNIQUE", "NODE", "P", "PENDING"], &["v"]),
                constraint_entry(["EXISTS", "EDGE", "R", "UNKNOWN"], &["w"]),
                constraint_entry(["UNIQUE", "HYPEREDGE", "H", "OPERATIONAL"], &["w"]),
            ])
        );
    }

    #[test]
    fn the_bindings_constraint_list_token_builds_the_rust_paths_query() {
        let mut cmd = marked_constraint(ConstraintCall::List, &[b"g"]);
        assert_eq!(ConstraintCall::of(&cmd), Some(ConstraintCall::List));
        ConstraintCall::List.prepare(&mut cmd, None).unwrap();
        assert_eq!(
            args(&cmd),
            args(&list_constraints_query("g").unwrap().to_cmd())
        );
        assert!(cmd.is_typed_graph_call(), "mark kept");
    }

    #[test]
    fn the_bindings_constraint_listing_takes_only_a_graph_name() {
        let mut cmd = marked_constraint(ConstraintCall::List, &[b"g", b"secret"]);
        let err = RedisError::from(ConstraintCall::List.prepare(&mut cmd, None).unwrap_err());
        assert_client_error(err, "takes only a graph name", "secret");
        assert_eq!(args(&cmd).len(), 3, "left as given");
    }
}
