// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Decoded graph values, and the versioned tagged form core sends the bindings.
//!
//! # The tagged form
//!
//! For a typed graph call, `Client::send_command` returns this `Value`, which
//! every binding decodes the same way (the shared fixtures in
//! `glide-core/tests/graph_fixtures/` pin it). It is the same for RESP2 and
//! RESP3 clients: booleans, doubles and maps are always those `Value` types.
//!
//! ```text
//! [version, columns, rows, statistics]
//! ```
//!
//! - `version`: an integer, [`GRAPH_REPLY_FORMAT_VERSION`]. A binding fails a
//!   reply whose version it doesn't know.
//! - `columns`: an array of bulk strings (valid UTF-8), the column names in
//!   `RETURN` order. Empty, as are `rows`, for a query without `RETURN`.
//! - `rows`: an array of rows; a row is an array of cells, one per column.
//! - `statistics`: a map, keyed by bulk strings:
//!   - `labels_added`, `labels_removed`, `nodes_created`, `nodes_deleted`,
//!     `properties_set`, `properties_removed`, `relationships_created`,
//!     `relationships_deleted`, `indices_created`, `indices_deleted`:
//!     non-negative integers (saturating at `i64::MAX`), 0 when the server
//!     didn't report the counter;
//!   - `cached_execution`: a boolean, false when not reported;
//!   - `internal_execution_time`: a double, in milliseconds, 0.0 when not
//!     reported;
//!   - `lines`: an array of bulk strings, every statistics line as the server
//!     sent it (invalid UTF-8 replaced with U+FFFD).
//!
//!   Every key is always present. A binding ignores keys it doesn't know.
//!
//! A cell is an array `[tag, payload]`:
//!
//! | Tag | Type | Payload |
//! |---|---|---|
//! | 1 | null | nil |
//! | 2 | string | bulk string, valid UTF-8 |
//! | 3 | integer | integer (signed 64-bit) |
//! | 4 | boolean | boolean |
//! | 5 | double | double; may be infinite or NaN (of either sign) |
//! | 6 | list | array of cells |
//! | 7 | edge | array `[id, type, source, destination, properties]` |
//! | 8 | node | array `[id, labels, properties]` |
//! | 9 | path | array `[nodes, edges]` |
//! | 10 | map | map of bulk-string keys (valid UTF-8, unique) to cells, in the server's key order |
//! | 11 | point | array `[latitude, longitude]` of two doubles, in degrees |
//! | 12 | vector_f32 | array of doubles, each a 32-bit float widened exactly; may be infinite or NaN (see below) |
//! | 13 | datetime | integer: seconds since the Unix epoch, UTC |
//! | 14 | date | integer: seconds since the Unix epoch at midnight UTC, not days; see below |
//! | 15 | time | integer: seconds since midnight, 0 to 86399 |
//! | 16 | duration | integer: signed seconds |
//!
//! In a node, an edge and a path:
//!
//! - `id`, `source`, `destination`: integers, the server's entity IDs. An ID
//!   names an entity only until it is deleted: the server reuses it.
//! - `labels`: an array of bulk strings (valid UTF-8), the node's labels.
//! - `type`: a bulk string (valid UTF-8), the edge's relationship type.
//! - `properties`: a map of bulk-string keys (valid UTF-8, unique) to cells,
//!   in the graph's property-key order: the order in which each key first
//!   appeared anywhere in the graph, not the order the query wrote them.
//! - `nodes`: an array of node cells (tag 8); `edges`: an array of edge cells
//!   (tag 7), one fewer than the nodes. Edge `i` joins nodes `i` and `i + 1`,
//!   in either direction.
//!
//! Points, vectors and temporal values:
//!
//! - A point's latitude is in -90 to 90 and its longitude in -180 to 180,
//!   both finite. The server stores each as a 32-bit float and sends 15
//!   significant digits of it, which core passes on as it reads them.
//! - A point's coordinates are the `f32` values the server stores, widened
//!   exactly: core narrows the 15 digits it reads and widens them back.
//! - A vector's elements narrow back to `f32` exactly. They are sent as an
//!   array of doubles on purpose: every binding already converts that, with
//!   no new type at the boundary. It costs about 56 bytes per element in core's
//!   `Value` against 4 packed, about 224 KiB for a 4096-dimension vector;
//!   switching to packed `f32` bytes would change tag 12's payload, so it
//!   would need a new format version.
//! - Temporal values are whole seconds: the server drops fractions. A datetime
//!   is a UTC instant (FalkorDB's `localdatetime` arrives as UTC). A duration's
//!   months and years were counted from 1970-01-01 when it was built, so one
//!   month arrives as 31 days and can't be told apart from `P31D`; a binding
//!   that splits it into years, months and days does so from 1970-01-01, as
//!   falkordb-py does. A date can lie past year 9999: the server accepts
//!   `date('99999-01-01')`. A date plus a duration of less than a day comes
//!   back off midnight (`date('2020-01-02') + duration({seconds: 1})` is
//!   1577923201), which a binding reads as the day it falls on.
//!
//! A binding checks the format version and fails an unknown tag; it relies
//! on everything else this section guarantees (the layout, each payload's
//! type, one cell per column, every statistics key with its type) and checks
//! none of it again. It decodes each known tag as core sends it. A reply
//! that breaks a guarantee is a bug in core. When decoding it raises, the
//! binding reports one malformed-reply error, raised where the reply is
//! decoded, that holds no value; a reply that breaks a guarantee without
//! raising can give wrong values. An unknown tag's error names its cell's
//! row and column, from 1.
//!
//! A failed call never returns this form: a server error, a `ClientError`, or
//! a `TypeError` for a reply that doesn't decode (the query has run by then)
//! is the command's error.
//!
//! The tags are GLIDE's contract with the bindings; their numbers happen to
//! equal FalkorDB's compact-reply tags. [`GRAPH_REPLY_FORMAT_VERSION`] changes
//! only when an existing tag's payload, a statistics key's type or the outer
//! layout changes meaning. Adding a tag or a statistics key needs no change:
//! a binding already fails a tag it doesn't know and ignores an unknown key,
//! and a binding ships with the core that sends the new tag. The fixtures'
//! `tagged_errors` give the errors a binding raises.

use std::fmt;

use bytes::Bytes;
use bytes_utils::Str;
use redis::{ErrorKind, RedisError, Value};

/// The version of the tagged reply format that [`GraphReply::into_value`]
/// produces; see the module docs for what changes it.
pub const GRAPH_REPLY_FORMAT_VERSION: i64 = 1;

/// The tags of the tagged form, which equal FalkorDB's compact-reply tags.
pub(crate) mod tag {
    pub(crate) const NULL: i64 = 1;
    pub(crate) const STRING: i64 = 2;
    pub(crate) const INTEGER: i64 = 3;
    pub(crate) const BOOLEAN: i64 = 4;
    pub(crate) const DOUBLE: i64 = 5;
    pub(crate) const LIST: i64 = 6;
    pub(crate) const EDGE: i64 = 7;
    pub(crate) const NODE: i64 = 8;
    pub(crate) const PATH: i64 = 9;
    pub(crate) const MAP: i64 = 10;
    pub(crate) const POINT: i64 = 11;
    pub(crate) const VECTOR_F32: i64 = 12;
    pub(crate) const DATETIME: i64 = 13;
    pub(crate) const DATE: i64 = 14;
    pub(crate) const TIME: i64 = 15;
    pub(crate) const DURATION: i64 = 16;
}

/// One decoded cell of a graph reply.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum GraphValue {
    /// Cypher `null`.
    Null,
    /// A string. It keeps the reply's buffer rather than copying it.
    String(GraphString),
    /// A 64-bit integer.
    Integer(i64),
    /// A boolean.
    Boolean(bool),
    /// A double. The server rounds it to 15 significant digits.
    Double(f64),
    /// A list; each item keeps its own type.
    List(Vec<GraphValue>),
    /// A map; a decoded one keeps the order the server sent its keys in.
    Map(GraphMap),
    /// A node.
    Node(GraphNode),
    /// An edge (a relationship).
    Edge(GraphEdge),
    /// A path: nodes joined by edges.
    Path(GraphPath),
    /// A geographic point.
    Point(GraphPoint),
    /// A vector of 32-bit floats, as `vecf32` builds; elements can be
    /// infinite or NaN.
    VectorF32(Vec<f32>),
    /// A point in time, UTC, in whole seconds.
    DateTime(GraphDateTime),
    /// A calendar date.
    Date(GraphDate),
    /// A time of day, in whole seconds.
    Time(GraphTime),
    /// A signed duration, in whole seconds.
    Duration(GraphDuration),
}

/// A geographic point: latitude and longitude in degrees, both finite and in
/// range, as the decoder checks. The server stores each as a 32-bit float and
/// sends 15 significant digits of it; the decoder narrows those back to the
/// stored `f32`, so `point({latitude: 32.0705, …})` reads as
/// `32.0705f32 as f64` (32.070499420166016). Only the decoder builds one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GraphPoint {
    latitude: f64,
    longitude: f64,
}

impl GraphPoint {
    /// A point, if `latitude` is in -90 to 90 and `longitude` in -180 to 180
    /// (neither NaN), the server's own bounds.
    pub(crate) fn new(latitude: f64, longitude: f64) -> Option<Self> {
        ((-90.0..=90.0).contains(&latitude) && (-180.0..=180.0).contains(&longitude)).then_some(
            GraphPoint {
                latitude,
                longitude,
            },
        )
    }
    /// The latitude, in degrees, from -90 to 90.
    pub fn latitude(&self) -> f64 {
        self.latitude
    }
    /// The longitude, in degrees, from -180 to 180.
    pub fn longitude(&self) -> f64 {
        self.longitude
    }
}

/// A point in time, UTC: seconds since the Unix epoch, negative before 1970.
/// FalkorDB's `localdatetime` arrives as this, read as UTC. Only the decoder
/// builds one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDateTime(i64);

impl GraphDateTime {
    pub(crate) fn from_unix_seconds(seconds: i64) -> Self {
        GraphDateTime(seconds)
    }
    /// Seconds since 1970-01-01T00:00:00 UTC.
    pub fn unix_seconds(&self) -> i64 {
        self.0
    }
}

/// Seconds in a day.
const DAY: i64 = 86_400;

/// A date: the server sends the Unix seconds of its midnight UTC, not days,
/// so `date('2020-01-02')` arrives as 1577923200. A date isn't always a
/// midnight: FalkorDB 6.4.1 sends a date plus or minus a duration of less
/// than a day off midnight, `date('2020-01-02') + duration({seconds: 1})` as
/// 1577923201, and core keeps it as sent. `Eq`, `Hash` and `Ord` compare those
/// seconds, so two values of the same calendar day can differ; compare
/// [`Self::days_since_epoch`] for calendar equality. Only the decoder builds
/// one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDate(i64);

impl GraphDate {
    pub(crate) fn from_unix_seconds(seconds: i64) -> Self {
        GraphDate(seconds)
    }
    /// The Unix seconds the server sent: the date's midnight UTC, except
    /// as the type's docs say.
    pub fn unix_seconds(&self) -> i64 {
        self.0
    }
    /// Days since 1970-01-01, negative before it: 18263 for 2020-01-02. A
    /// value that isn't a midnight counts as the day it falls on.
    pub fn days_since_epoch(&self) -> i64 {
        self.0.div_euclid(DAY)
    }
}

/// A time of day: seconds since midnight, 0 to 86399. FalkorDB's `localtime`
/// arrives as this. Only the decoder builds one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphTime(u32);

impl GraphTime {
    /// A time, if `seconds` is in 0 to 86399.
    pub(crate) fn from_seconds_since_midnight(seconds: i64) -> Option<Self> {
        u32::try_from(seconds)
            .ok()
            .filter(|&s| i64::from(s) < DAY)
            .map(GraphTime)
    }
    /// Seconds since midnight, 0 to 86399.
    pub fn seconds_since_midnight(&self) -> u32 {
        self.0
    }
}

/// A signed duration in seconds, exact as the server sent it. The server
/// counts a duration's months and years from 1970-01-01 when it builds it, so
/// `duration({months: 1})` arrives as 2678400 (31 days), the same as
/// `duration('P31D')`. Only the decoder builds one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GraphDuration(i64);

impl GraphDuration {
    pub(crate) fn from_seconds(seconds: i64) -> Self {
        GraphDuration(seconds)
    }
    /// The duration in seconds, negative for a negative duration.
    pub fn total_seconds(&self) -> i64 {
        self.0
    }
}

/// A graph string: UTF-8, checked once when it is built, over the [`Bytes`]
/// buffer it is built from. Its field is private, so a `GraphString` is valid
/// UTF-8 however it was built; this doesn't compile:
///
/// ```compile_fail
/// let s = glide_core::graph::GraphString(Default::default());
/// ```
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct GraphString(Str);

impl GraphString {
    /// Checks that `bytes` is UTF-8, keeping the buffer. The error says where
    /// the UTF-8 breaks; the bytes are dropped with it.
    pub fn from_utf8(bytes: Bytes) -> Result<Self, std::str::Utf8Error> {
        Str::from_inner(bytes)
            .map(GraphString)
            .map_err(|err| err.utf8_error())
    }

    /// The string, with no further check.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The UTF-8 bytes, moved out.
    pub fn into_bytes(self) -> Bytes {
        self.0.into_inner()
    }
}

impl From<String> for GraphString {
    fn from(s: String) -> Self {
        GraphString(Str::from(s))
    }
}

impl From<&str> for GraphString {
    fn from(s: &str) -> Self {
        GraphString(Str::from(s))
    }
}

impl AsRef<str> for GraphString {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Debug for GraphString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for GraphString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The detail of a duplicate-key error, from [`GraphMap::new`] and from the
/// decoder.
pub(crate) const DUPLICATE_KEY: &str = "a map has a duplicate key";

/// A graph map: entries with unique keys, checked when it is built, in the
/// order given (for a decoded map, the server's key order). Its field is
/// private; this doesn't compile:
///
/// ```compile_fail
/// let m = glide_core::graph::GraphMap(Vec::new());
/// ```
///
/// Keys are `String`, not [`GraphString`]: they are short field names, and
/// the Rust client wants `String` keys, so it moves them instead of copying.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GraphMap(Vec<(String, GraphValue)>);

impl GraphMap {
    /// A map of `entries`, in their order. A key that appears twice is a
    /// `ClientError`: Cypher maps have unique keys, and the bindings' map
    /// types would keep only one value. The error doesn't name the key, as
    /// graph errors never quote a reply's data: keys can be user data, and
    /// errors get logged.
    pub fn new(entries: Vec<(String, GraphValue)>) -> Result<Self, RedisError> {
        if has_duplicate_key(&entries) {
            return Err(RedisError::from((
                ErrorKind::ClientError,
                "Invalid graph map",
                DUPLICATE_KEY.to_string(),
            )));
        }
        Ok(GraphMap(entries))
    }

    /// The entries, in the order the map was built with.
    pub fn entries(&self) -> &[(String, GraphValue)] {
        &self.0
    }

    /// The entries, moved out.
    pub fn into_entries(self) -> Vec<(String, GraphValue)> {
        self.0
    }
}

/// Whether two entries share a key. Small maps are compared pairwise, with no
/// allocation; larger ones through a set.
fn has_duplicate_key(entries: &[(String, GraphValue)]) -> bool {
    const PAIRWISE_UP_TO: usize = 16;
    if entries.len() <= PAIRWISE_UP_TO {
        return entries
            .iter()
            .enumerate()
            .any(|(i, (key, _))| entries[i + 1..].iter().any(|(other, _)| other == key));
    }
    let mut seen = std::collections::HashSet::with_capacity(entries.len());
    !entries.iter().all(|(key, _)| seen.insert(key.as_str()))
}

/// A node, as a reply returned it. Only the decoder builds one.
#[derive(Clone, Debug, PartialEq)]
pub struct GraphNode {
    id: i64,
    labels: Vec<String>,
    properties: GraphMap,
}

impl GraphNode {
    pub(crate) fn new(id: i64, labels: Vec<String>, properties: GraphMap) -> Self {
        GraphNode {
            id,
            labels,
            properties,
        }
    }
    /// The node's ID. The server reuses the ID of a deleted node.
    pub fn id(&self) -> i64 {
        self.id
    }
    /// The node's labels.
    pub fn labels(&self) -> &[String] {
        &self.labels
    }
    /// The node's properties, in the graph's property-key order.
    pub fn properties(&self) -> &GraphMap {
        &self.properties
    }
    /// The ID, labels and properties, moved out.
    pub fn into_parts(self) -> (i64, Vec<String>, GraphMap) {
        (self.id, self.labels, self.properties)
    }

    fn into_value(self) -> Value {
        Value::Array(vec![
            Value::Int(self.id),
            Value::Array(self.labels.into_iter().map(owned_bulk).collect()),
            map_value(self.properties),
        ])
    }
}

/// An edge, as a reply returned it. Only the decoder builds one.
#[derive(Clone, Debug, PartialEq)]
pub struct GraphEdge {
    id: i64,
    relationship_type: String,
    source: i64,
    destination: i64,
    properties: GraphMap,
}

impl GraphEdge {
    pub(crate) fn new(
        id: i64,
        relationship_type: String,
        source: i64,
        destination: i64,
        properties: GraphMap,
    ) -> Self {
        GraphEdge {
            id,
            relationship_type,
            source,
            destination,
            properties,
        }
    }
    /// The edge's ID. The server reuses the ID of a deleted edge.
    pub fn id(&self) -> i64 {
        self.id
    }
    /// The edge's relationship type.
    pub fn relationship_type(&self) -> &str {
        &self.relationship_type
    }
    /// The ID of the node the edge starts at.
    pub fn source(&self) -> i64 {
        self.source
    }
    /// The ID of the node the edge ends at.
    pub fn destination(&self) -> i64 {
        self.destination
    }
    /// The edge's properties, in the graph's property-key order.
    pub fn properties(&self) -> &GraphMap {
        &self.properties
    }
    /// The ID, relationship type, source, destination and properties, moved
    /// out.
    pub fn into_parts(self) -> (i64, String, i64, i64, GraphMap) {
        (
            self.id,
            self.relationship_type,
            self.source,
            self.destination,
            self.properties,
        )
    }

    fn into_value(self) -> Value {
        Value::Array(vec![
            Value::Int(self.id),
            owned_bulk(self.relationship_type),
            Value::Int(self.source),
            Value::Int(self.destination),
            map_value(self.properties),
        ])
    }
}

/// A path: its nodes in order, and the edges between them, one fewer. Edge
/// `i` joins nodes `i` and `i + 1`, in either direction. Only the decoder
/// builds one, and checks those counts.
#[derive(Clone, Debug, PartialEq)]
pub struct GraphPath {
    nodes: Vec<GraphNode>,
    edges: Vec<GraphEdge>,
}

impl GraphPath {
    pub(crate) fn new(nodes: Vec<GraphNode>, edges: Vec<GraphEdge>) -> Self {
        debug_assert_eq!(nodes.len(), edges.len() + 1);
        GraphPath { nodes, edges }
    }
    /// The nodes, from the path's start to its end.
    pub fn nodes(&self) -> &[GraphNode] {
        &self.nodes
    }
    /// The edges, one fewer than the nodes.
    pub fn edges(&self) -> &[GraphEdge] {
        &self.edges
    }
    /// The nodes and the edges, moved out.
    pub fn into_parts(self) -> (Vec<GraphNode>, Vec<GraphEdge>) {
        (self.nodes, self.edges)
    }

    fn into_value(self) -> Value {
        let cell = |tag: i64, payload: Value| Value::Array(vec![Value::Int(tag), payload]);
        Value::Array(vec![
            Value::Array(
                self.nodes
                    .into_iter()
                    .map(|n| cell(tag::NODE, n.into_value()))
                    .collect(),
            ),
            Value::Array(
                self.edges
                    .into_iter()
                    .map(|e| cell(tag::EDGE, e.into_value()))
                    .collect(),
            ),
        ])
    }
}

fn map_value(map: GraphMap) -> Value {
    Value::Map(
        map.into_entries()
            .into_iter()
            .map(|(k, v)| (owned_bulk(k), v.into_value()))
            .collect(),
    )
}

/// A decoded query reply: the column names, the rows and the statistics.
///
/// Only the decoder builds one (or [`Default`], which is empty), so every row
/// holds one value per column. Its fields are private, read through the
/// methods below; this doesn't compile:
///
/// ```compile_fail
/// let reply = glide_core::graph::GraphReply {
///     columns: vec!["a".to_string()],
///     rows: vec![vec![]],
///     statistics: Default::default(),
/// };
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GraphReply {
    columns: Vec<String>,
    rows: Vec<Vec<GraphValue>>,
    statistics: GraphStatistics,
}

/// Query statistics: every line the server sent, plus the known counters.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GraphStatistics {
    counters: [u64; COUNTERS.len()],
    cached_execution: bool,
    internal_execution_time: f64,
    lines: Vec<String>,
}

impl GraphStatistics {
    /// Parses the statistics lines. A line it doesn't know, or whose value
    /// doesn't parse, is kept in [`Self::lines`] only, so a server that adds
    /// or changes a line doesn't fail the query.
    pub(crate) fn from_lines(lines: Vec<String>) -> Self {
        let mut stats = GraphStatistics::default();
        for line in &lines {
            let Some((name, value)) = line.split_once(": ") else {
                continue;
            };
            if let Some(i) = COUNTERS.iter().position(|&(line, _)| line == name) {
                if let Ok(v) = value.parse() {
                    stats.counters[i] = v;
                }
            } else if name == "Cached execution" {
                stats.cached_execution = value == "1";
            } else if name == "Query internal execution time"
                && let Some(ms) = value.strip_suffix(" milliseconds")
                && let Ok(ms) = ms.parse()
            {
                stats.internal_execution_time = ms;
            }
        }
        stats.lines = lines;
        stats
    }

    /// Whether the server reused a cached execution plan.
    pub fn cached_execution(&self) -> bool {
        self.cached_execution
    }
    /// `Query internal execution time`, in milliseconds, or 0.
    pub fn internal_execution_time(&self) -> f64 {
        self.internal_execution_time
    }
    /// Every statistics line, as the server sent it, with invalid UTF-8
    /// replaced with U+FFFD.
    pub fn lines(&self) -> &[String] {
        &self.lines
    }

    fn into_value(self) -> Value {
        let mut map = Vec::with_capacity(COUNTERS.len() + 3);
        for (&(_, key), count) in COUNTERS.iter().zip(self.counters) {
            // Saturates: the server sends far smaller counts.
            map.push((
                bulk(key),
                Value::Int(i64::try_from(count).unwrap_or(i64::MAX)),
            ));
        }
        map.push((
            bulk("cached_execution"),
            Value::Boolean(self.cached_execution),
        ));
        map.push((
            bulk("internal_execution_time"),
            Value::Double(self.internal_execution_time),
        ));
        map.push((
            bulk("lines"),
            Value::Array(self.lines.into_iter().map(owned_bulk).collect()),
        ));
        Value::Map(map)
    }
}

/// Declares the counters FalkorDB reports as `Name: value` statistics lines:
/// each one's getter on [`GraphStatistics`], whose name is also its key in the
/// tagged form, and its name in the server's line.
macro_rules! counters {
    ($($variant:ident $getter:ident $line:literal,)*) => {
        /// A counter's index in [`GraphStatistics`]'s array and in [`COUNTERS`].
        #[derive(Clone, Copy)]
        enum Counter { $($variant),* }

        /// Each counter's statistics-line name and tagged-form key.
        const COUNTERS: &[(&str, &str)] = &[$(($line, stringify!($getter))),*];

        impl GraphStatistics {
            $(
                #[doc = concat!("`", $line, "`, or 0 when the server didn't send the line.")]
                pub fn $getter(&self) -> u64 {
                    self.counters[Counter::$variant as usize]
                }
            )*
        }
    };
}

counters! {
    LabelsAdded labels_added "Labels added",
    LabelsRemoved labels_removed "Labels removed",
    NodesCreated nodes_created "Nodes created",
    NodesDeleted nodes_deleted "Nodes deleted",
    PropertiesSet properties_set "Properties set",
    PropertiesRemoved properties_removed "Properties removed",
    RelationshipsCreated relationships_created "Relationships created",
    RelationshipsDeleted relationships_deleted "Relationships deleted",
    IndicesCreated indices_created "Indices created",
    IndicesDeleted indices_deleted "Indices deleted",
}

fn bulk(s: &'static str) -> Value {
    Value::BulkString(Bytes::from_static(s.as_bytes()))
}

fn owned_bulk(s: String) -> Value {
    Value::BulkString(s.into_bytes().into())
}

impl GraphValue {
    /// The tagged form: `[tag, payload]`, with the server's tag.
    ///
    /// Lists and maps are built with a loop over the open ones, not a call per
    /// level, as the decoder does: a sync client builds this on the caller's
    /// thread. A node's or an edge's properties call this again for each
    /// value; a property holds no node, edge or path (the decoder refuses
    /// one), so the chain of calls is bounded: at most a path, its node, and
    /// one property value's loop.
    pub fn into_value(self) -> Value {
        // The innermost list or map being built, and the ones around it,
        // outermost first; the vector allocates only if lists and maps nest.
        let mut top = match self {
            GraphValue::List(items) => Building::list(items),
            GraphValue::Map(entries) => Building::map(entries),
            leaf => return leaf.leaf_value(),
        };
        let mut outer: Vec<Building> = Vec::new();
        loop {
            match top.next_item() {
                Some(GraphValue::List(items)) => {
                    outer.push(std::mem::replace(&mut top, Building::list(items)));
                }
                Some(GraphValue::Map(entries)) => {
                    outer.push(std::mem::replace(&mut top, Building::map(entries)));
                }
                Some(leaf) => top.push(leaf.leaf_value()),
                None => {
                    let Some(parent) = outer.pop() else {
                        return top.finish();
                    };
                    let finished = std::mem::replace(&mut top, parent).finish();
                    top.push(finished);
                }
            }
        }
    }

    /// The tagged form of a value that isn't a list or a map.
    fn leaf_value(self) -> Value {
        let (tag, payload) = match self {
            GraphValue::Null => (tag::NULL, Value::Nil),
            GraphValue::String(s) => (tag::STRING, Value::BulkString(s.into_bytes())),
            GraphValue::Integer(i) => (tag::INTEGER, Value::Int(i)),
            GraphValue::Boolean(b) => (tag::BOOLEAN, Value::Boolean(b)),
            GraphValue::Double(d) => (tag::DOUBLE, Value::Double(d)),
            GraphValue::Node(node) => (tag::NODE, node.into_value()),
            GraphValue::Edge(edge) => (tag::EDGE, edge.into_value()),
            GraphValue::Path(path) => (tag::PATH, path.into_value()),
            GraphValue::Point(p) => (
                tag::POINT,
                Value::Array(vec![Value::Double(p.latitude), Value::Double(p.longitude)]),
            ),
            GraphValue::VectorF32(v) => (
                tag::VECTOR_F32,
                Value::Array(v.into_iter().map(|x| Value::Double(x.into())).collect()),
            ),
            GraphValue::DateTime(t) => (tag::DATETIME, Value::Int(t.unix_seconds())),
            GraphValue::Date(d) => (tag::DATE, Value::Int(d.unix_seconds())),
            GraphValue::Time(t) => (tag::TIME, Value::Int(t.seconds_since_midnight().into())),
            GraphValue::Duration(d) => (tag::DURATION, Value::Int(d.total_seconds())),
            GraphValue::List(_) | GraphValue::Map(_) => {
                unreachable!("into_value builds lists and maps")
            }
        };
        tagged(tag, payload)
    }
}

/// `[tag, payload]`.
fn tagged(tag: i64, payload: Value) -> Value {
    Value::Array(vec![Value::Int(tag), payload])
}

/// A list or map being built into the tagged form, with its items still to
/// build and the values built so far.
enum Building {
    List {
        items: std::vec::IntoIter<GraphValue>,
        out: Vec<Value>,
    },
    Map {
        entries: std::vec::IntoIter<(String, GraphValue)>,
        /// The key of the value being built.
        key: Option<Value>,
        out: Vec<(Value, Value)>,
    },
}

impl Building {
    fn list(items: Vec<GraphValue>) -> Self {
        Building::List {
            out: Vec::with_capacity(items.len()),
            items: items.into_iter(),
        }
    }

    fn map(map: GraphMap) -> Self {
        let entries = map.into_entries();
        Building::Map {
            out: Vec::with_capacity(entries.len()),
            entries: entries.into_iter(),
            key: None,
        }
    }

    /// The next item to build; a map's key is kept for `push`.
    fn next_item(&mut self) -> Option<GraphValue> {
        match self {
            Building::List { items, .. } => items.next(),
            Building::Map { entries, key, .. } => {
                let (k, value) = entries.next()?;
                *key = Some(owned_bulk(k));
                Some(value)
            }
        }
    }

    /// Stores the built item `next_item` gave last.
    fn push(&mut self, value: Value) {
        match self {
            Building::List { out, .. } => out.push(value),
            Building::Map { key, out, .. } => {
                out.push((key.take().expect("a key before its value"), value));
            }
        }
    }

    fn finish(self) -> Value {
        match self {
            Building::List { out, .. } => tagged(tag::LIST, Value::Array(out)),
            Building::Map { out, .. } => tagged(tag::MAP, Value::Map(out)),
        }
    }
}

impl GraphReply {
    /// A reply of `rows` under `columns`, each row one value per column, as the
    /// decoder checks.
    pub(crate) fn new(
        columns: Vec<String>,
        rows: Vec<Vec<GraphValue>>,
        statistics: GraphStatistics,
    ) -> Self {
        debug_assert!(rows.iter().all(|row| row.len() == columns.len()));
        GraphReply {
            columns,
            rows,
            statistics,
        }
    }

    /// The column names, in the order of the `RETURN` clause.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The rows; each holds one value per column.
    pub fn rows(&self) -> &[Vec<GraphValue>] {
        &self.rows
    }

    /// The query statistics.
    pub fn statistics(&self) -> &GraphStatistics {
        &self.statistics
    }

    /// The columns, rows and statistics, moved out.
    pub fn into_parts(self) -> (Vec<String>, Vec<Vec<GraphValue>>, GraphStatistics) {
        (self.columns, self.rows, self.statistics)
    }

    /// The versioned tagged form the bindings decode:
    /// `[GRAPH_REPLY_FORMAT_VERSION, columns, rows, statistics]`, as the module
    /// docs specify. Strings are moved, not copied.
    pub fn into_value(self) -> Value {
        Value::Array(vec![
            Value::Int(GRAPH_REPLY_FORMAT_VERSION),
            Value::Array(self.columns.into_iter().map(owned_bulk).collect()),
            Value::Array(
                self.rows
                    .into_iter()
                    .map(|row| Value::Array(row.into_iter().map(GraphValue::into_value).collect()))
                    .collect(),
            ),
            self.statistics.into_value(),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statistics_parse_known_lines_and_keep_every_line() {
        let lines: Vec<String> = [
            "Labels added: 2",
            "Nodes created: 3",
            "Relationships created: 1",
            "Cached execution: 1",
            "Query internal execution time: 0.419292 milliseconds",
            "Graph version: 7",
            "Nodes deleted: not-a-number",
        ]
        .map(String::from)
        .to_vec();
        let stats = GraphStatistics::from_lines(lines.clone());
        assert_eq!(stats.labels_added(), 2);
        assert_eq!(stats.nodes_created(), 3);
        assert_eq!(stats.relationships_created(), 1);
        assert_eq!(stats.nodes_deleted(), 0);
        assert_eq!(stats.properties_set(), 0);
        assert!(stats.cached_execution());
        assert_eq!(stats.internal_execution_time(), 0.419292);
        assert_eq!(stats.lines(), lines.as_slice());
    }

    #[test]
    fn statistics_without_lines_are_zero() {
        let stats = GraphStatistics::from_lines(Vec::new());
        assert_eq!(stats.nodes_created(), 0);
        assert!(!stats.cached_execution());
        assert_eq!(stats.internal_execution_time(), 0.0);
        assert!(stats.lines().is_empty());
    }

    #[test]
    fn tagged_form_keeps_the_server_tags() {
        let value = GraphValue::List(vec![
            GraphValue::Null,
            GraphValue::String("a".into()),
            GraphValue::Integer(-1),
            GraphValue::Boolean(true),
            GraphValue::Double(0.5),
            GraphValue::Map(GraphMap::new(vec![("k".into(), GraphValue::Integer(1))]).unwrap()),
        ]);
        let pair = |t: i64, p: Value| Value::Array(vec![Value::Int(t), p]);
        assert_eq!(
            value.into_value(),
            pair(
                6,
                Value::Array(vec![
                    pair(1, Value::Nil),
                    pair(2, Value::BulkString(b"a".to_vec().into())),
                    pair(3, Value::Int(-1)),
                    pair(4, Value::Boolean(true)),
                    pair(5, Value::Double(0.5)),
                    pair(
                        10,
                        Value::Map(vec![(
                            Value::BulkString(b"k".to_vec().into()),
                            pair(3, Value::Int(1))
                        )])
                    ),
                ])
            )
        );
    }

    #[test]
    fn a_string_from_utf8_keeps_the_buffer() {
        let bytes = Bytes::from(b"caf\xc3\xa9".to_vec());
        let ptr = bytes.as_ptr();
        let s = GraphString::from_utf8(bytes).unwrap();
        assert_eq!(s.as_str(), "café");
        assert_eq!(format!("{s:?}"), "\"café\"");
        assert_eq!(s.into_bytes().as_ptr(), ptr, "not copied");
    }

    #[test]
    fn a_string_from_rust_text_keeps_it() {
        let s = GraphString::from("é".to_string());
        assert_eq!(s.as_str(), "é");
        assert_eq!(s.to_string(), "é");
        assert_eq!(GraphString::from("é").as_ref(), "é");
    }

    #[test]
    fn a_string_from_utf8_rejects_invalid_utf8() {
        let err = GraphString::from_utf8(Bytes::from_static(b"\xff\xfe")).unwrap_err();
        assert_eq!(err.valid_up_to(), 0);
        // A string cut inside a character is invalid too.
        assert!(GraphString::from_utf8(Bytes::from_static(b"caf\xc3")).is_err());
    }

    #[test]
    fn a_map_keeps_its_key_order() {
        let entries = vec![
            ("b".to_string(), GraphValue::Integer(1)),
            ("a".to_string(), GraphValue::Null),
        ];
        let map = GraphMap::new(entries.clone()).unwrap();
        assert_eq!(map.entries(), entries.as_slice());
        assert_eq!(map.into_entries(), entries);
    }

    #[test]
    fn a_map_rejects_a_duplicate_key_without_naming_it() {
        // Both sides of the pairwise / set threshold (16 entries).
        for len in [2, 16, 17, 64] {
            let mut entries: Vec<(String, GraphValue)> = (0..len - 1)
                .map(|i| (format!("key{i}"), GraphValue::Integer(i)))
                .collect();
            assert!(GraphMap::new(entries.clone()).is_ok(), "{len}");
            entries.push(("key0".to_string(), GraphValue::Null));
            let err = GraphMap::new(entries).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError, "{len}");
            assert!(!err.to_string().contains("key0"), "{err}");
        }
    }

    #[test]
    fn tagged_form_of_nodes_edges_and_paths() {
        let props = || GraphMap::new(vec![("x".to_string(), GraphValue::Integer(1))]).unwrap();
        let node = |id| GraphNode::new(id, vec!["A".into(), "B".into()], props());
        let edge = GraphEdge::new(5, "R".into(), 0, 1, props());
        let pair = |t: i64, p: Value| Value::Array(vec![Value::Int(t), p]);
        let b = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
        let props_value = || Value::Map(vec![(b("x"), pair(3, Value::Int(1)))]);
        let node_value = |id| {
            Value::Array(vec![
                Value::Int(id),
                Value::Array(vec![b("A"), b("B")]),
                props_value(),
            ])
        };
        let edge_value = || {
            Value::Array(vec![
                Value::Int(5),
                b("R"),
                Value::Int(0),
                Value::Int(1),
                props_value(),
            ])
        };
        assert_eq!(
            GraphValue::Node(node(0)).into_value(),
            pair(8, node_value(0))
        );
        assert_eq!(
            GraphValue::Edge(edge.clone()).into_value(),
            pair(7, edge_value())
        );
        assert_eq!(
            GraphValue::Path(GraphPath::new(vec![node(0), node(1)], vec![edge])).into_value(),
            pair(
                9,
                Value::Array(vec![
                    Value::Array(vec![pair(8, node_value(0)), pair(8, node_value(1))]),
                    Value::Array(vec![pair(7, edge_value())]),
                ])
            )
        );
    }

    #[test]
    fn entities_give_back_their_parts() {
        let node = GraphNode::new(2, vec!["A".into()], GraphMap::default());
        assert_eq!((node.id(), node.labels()), (2, &["A".to_string()][..]));
        assert_eq!(
            node.clone().into_parts(),
            (2, vec!["A".to_string()], GraphMap::default())
        );
        let edge = GraphEdge::new(3, "R".into(), 4, 5, GraphMap::default());
        assert_eq!(
            (
                edge.id(),
                edge.relationship_type(),
                edge.source(),
                edge.destination()
            ),
            (3, "R", 4, 5)
        );
        assert!(edge.properties().entries().is_empty());
        let path = GraphPath::new(vec![node.clone(), node.clone()], vec![edge.clone()]);
        assert_eq!((path.nodes().len(), path.edges().len()), (2, 1));
        assert_eq!(path.into_parts(), (vec![node.clone(), node], vec![edge]));
    }

    #[test]
    fn a_reply_reads_and_gives_back_its_parts() {
        let row = vec![GraphValue::Integer(1)];
        let reply = GraphReply::new(
            vec!["x".into()],
            vec![row.clone()],
            GraphStatistics::from_lines(vec!["Nodes created: 1".into()]),
        );
        assert_eq!(reply.columns(), ["x"]);
        assert_eq!(reply.rows(), std::slice::from_ref(&row));
        assert_eq!(reply.statistics().nodes_created(), 1);
        let (columns, rows, statistics) = reply.into_parts();
        assert_eq!(columns, ["x"]);
        assert_eq!(rows, [row]);
        assert_eq!(statistics.nodes_created(), 1);
    }

    #[test]
    fn reply_tagged_form_starts_with_the_format_version() {
        let reply = GraphReply::new(
            vec!["x".into()],
            vec![vec![GraphValue::Integer(1)]],
            GraphStatistics::from_lines(vec!["Nodes created: 1".into()]),
        );
        let Value::Array(parts) = reply.into_value() else {
            panic!("an array");
        };
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], Value::Int(1));
        assert_eq!(
            parts[1],
            Value::Array(vec![Value::BulkString(b"x".to_vec().into())])
        );
        let Value::Map(stats) = &parts[3] else {
            panic!("statistics are a map");
        };
        assert!(stats.contains(&(bulk("nodes_created"), Value::Int(1))));
        assert!(stats.contains(&(bulk("cached_execution"), Value::Boolean(false))));
    }

    #[test]
    fn every_counter_reads_its_own_line_and_key() {
        let lines: Vec<String> = COUNTERS
            .iter()
            .enumerate()
            .map(|(i, (line, _))| format!("{line}: {}", 100 + i))
            .chain(["No separator here".to_string()])
            .collect();
        let stats = GraphStatistics::from_lines(lines);
        assert_eq!(stats.labels_added(), 100);
        assert_eq!(stats.indices_deleted(), 109);
        assert_eq!(stats.lines().len(), COUNTERS.len() + 1);
        let Value::Map(map) = stats.into_value() else {
            panic!("statistics are a map");
        };
        for (i, &(_, key)) in COUNTERS.iter().enumerate() {
            assert!(
                map.contains(&(bulk(key), Value::Int(100 + i as i64))),
                "{key}"
            );
        }
    }

    #[test]
    fn a_counter_too_large_for_the_tagged_form_saturates() {
        let stats = GraphStatistics::from_lines(vec![format!("Nodes created: {}", u64::MAX)]);
        assert_eq!(stats.nodes_created(), u64::MAX);
        let Value::Map(map) = stats.into_value() else {
            panic!("statistics are a map");
        };
        assert!(map.contains(&(bulk("nodes_created"), Value::Int(i64::MAX))));
    }

    fn pair(tag: i64, payload: Value) -> Value {
        Value::Array(vec![Value::Int(tag), payload])
    }

    #[rstest::rstest]
    #[case::point(
        GraphValue::Point(GraphPoint::new(f64::from(32.0705f32), -180.0).unwrap()),
        pair(11, Value::Array(vec![Value::Double(f64::from(32.0705f32)), Value::Double(-180.0)]))
    )]
    // Widened exactly: 0.1f32 is 0.10000000149011612.
    #[case::vector(
        GraphValue::VectorF32(vec![0.1, f32::NEG_INFINITY, f32::MAX]),
        pair(12, Value::Array(vec![
            Value::Double(0.10000000149011612),
            Value::Double(f64::NEG_INFINITY),
            Value::Double(3.4028234663852886e38),
        ]))
    )]
    #[case::empty_vector(GraphValue::VectorF32(vec![]), pair(12, Value::Array(vec![])))]
    #[case::datetime_min(
        GraphValue::DateTime(GraphDateTime::from_unix_seconds(i64::MIN)),
        pair(13, Value::Int(i64::MIN))
    )]
    #[case::datetime_max(
        GraphValue::DateTime(GraphDateTime::from_unix_seconds(i64::MAX)),
        pair(13, Value::Int(i64::MAX))
    )]
    #[case::date_min(
        GraphValue::Date(GraphDate::from_unix_seconds(i64::MIN)),
        pair(14, Value::Int(i64::MIN))
    )]
    #[case::date_max(
        GraphValue::Date(GraphDate::from_unix_seconds(i64::MAX)),
        pair(14, Value::Int(i64::MAX))
    )]
    #[case::time_last_second(
        GraphValue::Time(GraphTime::from_seconds_since_midnight(86399).unwrap()),
        pair(15, Value::Int(86399))
    )]
    #[case::duration_min(
        GraphValue::Duration(GraphDuration::from_seconds(i64::MIN)),
        pair(16, Value::Int(i64::MIN))
    )]
    #[case::duration_max(
        GraphValue::Duration(GraphDuration::from_seconds(i64::MAX)),
        pair(16, Value::Int(i64::MAX))
    )]
    fn tagged_form_of_a_new_value(#[case] value: GraphValue, #[case] want: Value) {
        assert_eq!(value.into_value(), want);
    }

    /// The single double of a one-element vector's tagged form.
    fn tagged_element(x: f32) -> f64 {
        let Value::Array(pair) = GraphValue::VectorF32(vec![x]).into_value() else {
            panic!("a pair");
        };
        match &pair[..] {
            [Value::Int(12), Value::Array(items)] => match items[..] {
                [Value::Double(d)] => d,
                _ => panic!("one double"),
            },
            _ => panic!("a vector cell"),
        }
    }

    #[test]
    fn a_nan_vector_element_stays_nan_in_the_tagged_form() {
        // NaN != NaN, so the case table above can't compare it.
        assert!(tagged_element(f32::NAN).is_nan());
    }

    #[test]
    fn a_negative_zero_vector_element_keeps_its_sign_in_the_tagged_form() {
        // -0.0 == 0.0, so the case table above can't tell them apart.
        let d = tagged_element(-0.0);
        assert!(d == 0.0 && d.is_sign_negative());
    }

    #[rstest::rstest]
    #[case::south_west(-90.0, -180.0, true)]
    #[case::north_east(90.0, 180.0, true)]
    #[case::latitude_north(90.000001, 0.0, false)]
    #[case::latitude_south(-90.000001, 0.0, false)]
    #[case::longitude_east(0.0, 180.000001, false)]
    #[case::longitude_west(0.0, -180.000001, false)]
    #[case::latitude_nan(f64::NAN, 0.0, false)]
    #[case::longitude_nan(0.0, f64::NAN, false)]
    #[case::infinite(f64::INFINITY, 0.0, false)]
    fn a_point_holds_only_coordinates_in_the_servers_bounds(
        #[case] latitude: f64,
        #[case] longitude: f64,
        #[case] valid: bool,
    ) {
        assert_eq!(GraphPoint::new(latitude, longitude).is_some(), valid);
    }

    #[rstest::rstest]
    #[case::midnight(0, true)]
    #[case::last_second(86399, true)]
    #[case::negative(-1, false)]
    #[case::a_day(86400, false)]
    #[case::past_u32(i64::from(u32::MAX) + 1, false)]
    #[case::u32_max(i64::from(u32::MAX), false)]
    #[case::i64_min(i64::MIN, false)]
    #[case::i64_max(i64::MAX, false)]
    fn a_time_holds_only_seconds_within_a_day(#[case] seconds: i64, #[case] valid: bool) {
        let time = GraphTime::from_seconds_since_midnight(seconds);
        assert_eq!(time.is_some(), valid);
        if let Some(t) = time {
            assert_eq!(i64::from(t.seconds_since_midnight()), seconds);
        }
    }

    #[rstest::rstest]
    #[case::epoch(0, 0)]
    #[case::end_of_first_day(86399, 0)]
    #[case::day_before(-86400, -1)]
    #[case::second_before(-1, -1)]
    #[case::off_midnight(1577923201, 18263)]
    #[case::i64_min(i64::MIN, -106751991167301)]
    #[case::i64_max(i64::MAX, 106751991167300)]
    fn a_date_counts_the_day_its_seconds_fall_on(#[case] seconds: i64, #[case] days: i64) {
        let date = GraphDate::from_unix_seconds(seconds);
        assert_eq!(
            (date.unix_seconds(), date.days_since_epoch()),
            (seconds, days)
        );
    }
}
