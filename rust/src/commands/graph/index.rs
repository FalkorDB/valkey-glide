// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Graph indexes: the names ([`Label`], [`RelType`], [`PropKey`]), what an
//! index is on ([`Entity`]), the index ([`Index`]) and a listed index
//! ([`GraphIndex`]), with the conversions to and from glide-core's types,
//! which check them and write the Cypher.

use super::{GraphClient, GraphRequest, GraphValue, NO_CLIENT_TYPE, undecodable};
use crate::ValkeyResult;
use crate::error::GlideError;
use glide_core::graph as core_graph;
use std::borrow::Cow;

/// Fails, at compile time when called in a `const`, for a name glide-core
/// would refuse: empty, or holding a backtick or NUL byte.
const fn check_static_name(name: &str) {
    let bytes = name.as_bytes();
    assert!(!bytes.is_empty(), "a graph schema name can't be empty");
    let mut i = 0;
    while i < bytes.len() {
        assert!(
            bytes[i] != b'`' && bytes[i] != 0,
            "a graph schema name can't hold a backtick or a NUL byte"
        );
        i += 1;
    }
}

/// Defines a checked schema name type. Its field is private: a name is
/// built checked, except one read back from the server's listing.
macro_rules! schema_name {
    ($(#[$doc:meta])* $name:ident, $core:ident, $macro_doc:literal) => {
        $(#[$doc])*
        ///
        /// A name can't be empty, or hold a backtick (Cypher can't escape one)
        /// or a NUL byte.
        #[doc = $macro_doc]
        /// A name in a listed index is kept as FalkorDB sent it, and checked
        /// when that index is created or dropped.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub struct $name(Cow<'static, str>);

        impl $name {
            /// A name known at compile time.
            ///
            /// # Panics
            ///
            /// For an empty name, or one with a backtick or a NUL byte. In a
            /// `const`, as the macros call it, that is a compile error.
            pub const fn from_static(name: &'static str) -> Self {
                check_static_name(name);
                $name(Cow::Borrowed(name))
            }

            /// A name known only at run time.
            ///
            /// # Errors
            ///
            /// [`GlideError::Request`] for an empty name, or one with a
            /// backtick or a NUL byte. The error never shows the name;
            /// FalkorDB's own errors pass through unchanged and can name it.
            pub fn new(name: impl Into<String>) -> ValkeyResult<Self> {
                let name = name.into();
                core_graph::$core::new(name.as_str()).map_err(GlideError::from_redis_error)?;
                Ok($name(Cow::Owned(name)))
            }

            /// The name, as given.
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// glide-core's name, checked again: a listed name may be one
            /// core refuses.
            pub(super) fn to_core(&self) -> redis::RedisResult<core_graph::$core> {
                core_graph::$core::new(self.as_str())
            }

            pub(super) fn from_core(name: &core_graph::$core) -> Self {
                $name(Cow::Owned(name.as_str().to_owned()))
            }
        }
    };
}

schema_name!(
    /// A node label, as an index is on it: build one with
    /// [`node!`](crate::node), [`Label::from_static`] or [`Label::new`].
    Label,
    Label,
    "[`node!`](crate::node) checks a literal name at compile time."
);
schema_name!(
    /// A relationship type, as an index is on it: build one with
    /// [`edge!`](crate::edge), [`RelType::from_static`] or [`RelType::new`].
    RelType,
    RelType,
    "[`edge!`](crate::edge) checks a literal name at compile time."
);
schema_name!(
    /// A property key in an index: build one with [`prop!`](crate::prop) or
    /// [`props!`](crate::props), [`PropKey::from_static`] or [`PropKey::new`].
    PropKey,
    PropKey,
    "[`prop!`](crate::prop) and [`props!`](crate::props) check literal names at compile time."
);

/// What an index is on: the nodes with a label, or the relationships of a
/// type. [`node!`](crate::node) and [`edge!`](crate::edge) build one from a
/// literal name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Entity {
    /// Nodes with this label.
    Node(Label),
    /// Relationships of this type.
    Edge(RelType),
}

impl Entity {
    /// The nodes with `label`.
    pub fn node(label: Label) -> Entity {
        Entity::Node(label)
    }

    /// The relationships of `relationship_type`.
    pub fn edge(relationship_type: RelType) -> Entity {
        Entity::Edge(relationship_type)
    }

    pub(super) fn to_core(&self) -> redis::RedisResult<core_graph::Entity> {
        Ok(match self {
            Entity::Node(label) => core_graph::Entity::Node(label.to_core()?),
            Entity::Edge(rel_type) => core_graph::Entity::Edge(rel_type.to_core()?),
        })
    }

    pub(super) fn from_core(entity: &core_graph::Entity) -> Entity {
        match entity {
            core_graph::Entity::Node(label) => Entity::Node(Label::from_core(label)),
            core_graph::Entity::Edge(rel_type) => Entity::Edge(RelType::from_core(rel_type)),
        }
    }
}

/// A graph index: build a range index with [`Index::range`]; the others come
/// from [`GraphCommands::graph_list_indices`](super::GraphCommands::graph_list_indices).
///
/// Only range indexes can be created and dropped so far. Full-text, vector
/// and CCH indexes come in a later version.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Index {
    /// A range index.
    Range(RangeIndex),
    /// An index this client can't create or drop yet: a full-text, vector or
    /// unknown kind, or one on an entity type it doesn't know. Only the
    /// listing returns it, and creating or dropping it fails before sending.
    Unsupported(UnsupportedIndex),
}

impl Index {
    /// A range index on `properties` of `on`, in this order.
    /// [`props!`](crate::props) builds the properties from literal names.
    ///
    /// ```
    /// use glide::commands::graph::Index;
    /// use glide::{node, props};
    /// let index = Index::range(node!("Person"), props!["name", "age"]);
    /// assert_eq!(index.properties().len(), 2);
    /// ```
    ///
    /// It is checked when it is created or dropped, before anything is sent:
    /// no properties, or one given twice, fails that call with a
    /// [`GlideError::Request`] that gives positions, never names.
    pub fn range(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> RangeIndex {
        RangeIndex {
            on,
            properties: properties.into_iter().collect(),
        }
    }

    /// glide-core's index, for the create and drop queries. Core checks the
    /// properties, and refuses an unsupported index naming its kind.
    pub(super) fn into_core(self) -> ValkeyResult<core_graph::Index> {
        match self {
            Index::Range(range) => range.to_core(),
            Index::Unsupported(other) => Ok(core_graph::Index::Unsupported(other.inner)),
        }
    }

    fn from_core(index: core_graph::Index) -> ValkeyResult<Index> {
        Ok(match index {
            core_graph::Index::Range(range) => Index::Range(RangeIndex {
                on: Entity::from_core(range.on()),
                properties: range.properties().iter().map(PropKey::from_core).collect(),
            }),
            core_graph::Index::Unsupported(inner) => Index::Unsupported(UnsupportedIndex { inner }),
            // Core's enum is non-exhaustive: a kind it adds later fails the
            // listing until this client has a type for it.
            _ => return Err(listing_error(NO_CLIENT_TYPE)),
        })
    }
}

/// A range index on one or more properties of a label or relationship type,
/// built with [`Index::range`]. Its fields are private.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeIndex {
    on: Entity,
    properties: Vec<PropKey>,
}

impl RangeIndex {
    /// The label or relationship type.
    pub fn on(&self) -> &Entity {
        &self.on
    }

    /// The properties, in the order given.
    pub fn properties(&self) -> &[PropKey] {
        &self.properties
    }

    fn to_core(&self) -> ValkeyResult<core_graph::Index> {
        let (on, properties) = core_parts(&self.on, &self.properties)?;
        core_graph::Index::range(on, properties).map_err(GlideError::from_redis_error)
    }
}

/// glide-core's entity and property keys, each name checked again (a listed
/// name may be one core refuses); a property's refusal gives its position.
pub(super) fn core_parts(
    on: &Entity,
    properties: &[PropKey],
) -> ValkeyResult<(core_graph::Entity, Vec<core_graph::PropKey>)> {
    let on = on.to_core().map_err(GlideError::from_redis_error)?;
    let properties = properties
        .iter()
        .enumerate()
        .map(|(i, key)| key.to_core().map_err(|err| at_property(i + 1, err)))
        .collect::<ValkeyResult<Vec<_>>>()?;
    Ok((on, properties))
}

/// Core's refusal of a property name, with the property's position, as core
/// words it for a listed index.
fn at_property(position: usize, err: redis::RedisError) -> GlideError {
    GlideError::from_redis_error(err.map_detail(|detail| format!("property {position}: {detail}")))
}

/// A listed index this client can't create or drop yet, as FalkorDB lists
/// it. Only the listing builds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedIndex {
    inner: core_graph::UnsupportedIndex,
}

impl UnsupportedIndex {
    /// The server's kind name, such as `FULLTEXT` or `VECTOR`.
    pub fn kind(&self) -> &str {
        self.inner.kind()
    }

    /// The entity type: `NODE`, `EDGE` (FalkorDB's `RELATIONSHIP`, as the
    /// other bindings name it), or the server's word for one this client
    /// doesn't know.
    pub fn entity_type(&self) -> &str {
        match self.inner.entity_type() {
            "RELATIONSHIP" => "EDGE",
            other => other,
        }
    }

    /// The label or relationship type.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// The properties with an index of this kind.
    pub fn properties(&self) -> &[String] {
        self.inner.properties()
    }
}

/// What [`Index::range`] builds.
impl From<RangeIndex> for Index {
    fn from(index: RangeIndex) -> Index {
        Index::Range(index)
    }
}

/// A range index kept for reuse, such as one created and later dropped.
impl From<&RangeIndex> for Index {
    fn from(index: &RangeIndex) -> Index {
        Index::Range(index.clone())
    }
}

/// An index kept for reuse, such as a listed one's `&listed.index`.
impl From<&Index> for Index {
    fn from(index: &Index) -> Index {
        index.clone()
    }
}

/// A listed index drops as is, taken by value from the listing.
impl From<GraphIndex> for Index {
    fn from(listed: GraphIndex) -> Index {
        listed.index
    }
}

/// A listed index drops as is: `client.graph_drop_index(graph, &listed)`.
impl From<&GraphIndex> for Index {
    fn from(listed: &GraphIndex) -> Index {
        listed.index.clone()
    }
}

/// A listed index: the index, the build status of its label or type, and
/// the server's `info` map for the label or type.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct GraphIndex {
    /// The index, as [`GraphCommands::graph_drop_index`](super::GraphCommands::graph_drop_index)
    /// takes it.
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
    /// Being built: `indexed` of `total` entities done.
    UnderConstruction {
        /// Entities indexed so far.
        indexed: u64,
        /// Entities to index.
        total: u64,
    },
    /// A status this client doesn't know, as FalkorDB sent it. The other
    /// bindings get only `UNKNOWN`: core's bindings form doesn't carry the text.
    Unknown(String),
}

impl IndexStatus {
    fn from_core(status: core_graph::IndexStatus) -> ValkeyResult<Self> {
        Ok(match status {
            core_graph::IndexStatus::Operational => IndexStatus::Operational,
            core_graph::IndexStatus::UnderConstruction { indexed, total } => {
                IndexStatus::UnderConstruction { indexed, total }
            }
            core_graph::IndexStatus::Unknown(text) => IndexStatus::Unknown(text),
            _ => return Err(listing_error(NO_CLIENT_TYPE)),
        })
    }
}

impl GraphClient {
    /// Sends `request` and returns core's reply undecoded: the index listing
    /// reads it with core's own reader, and create and drop discard it.
    pub(crate) async fn reply(
        mut self,
        request: GraphRequest,
    ) -> ValkeyResult<core_graph::GraphReply> {
        self.0
            .send_graph_command(&request.into_query(), None)
            .await
            .map_err(GlideError::from_redis_error)
    }
}

/// Reads an index listing's reply with core's reader and converts it to this
/// crate's types.
pub(super) fn indexes_from_reply(reply: core_graph::GraphReply) -> ValkeyResult<Vec<GraphIndex>> {
    indexes_from_core(core_graph::list_indices(reply).map_err(GlideError::from_redis_error)?)
}

/// Converts core's listing, in its order.
pub(super) fn indexes_from_core(
    listed: Vec<core_graph::GraphIndex>,
) -> ValkeyResult<Vec<GraphIndex>> {
    listed
        .into_iter()
        .map(|listed| {
            Ok(GraphIndex {
                index: Index::from_core(listed.index)?,
                status: IndexStatus::from_core(listed.status)?,
                info: GraphValue::from_core(listed.info).map_err(listing_error)?,
            })
        })
        .collect()
}

/// A listed value this client has no type for, as the shared
/// [`undecodable`] error naming the listing. Never a value: names can hold
/// user data.
fn listing_error(detail: &str) -> GlideError {
    undecodable(format!("the index listing: {detail}"))
}

/// The nodes with a label, checked at compile time: `node!("Person")` is
/// `Entity::node(Label::from_static("Person"))` in a `const`.
///
/// ```
/// let on = glide::node!("Person");
/// use glide::commands::graph::{Entity, Label};
/// assert_eq!(on, Entity::node(Label::new("Person").unwrap()));
/// ```
///
/// An empty name, or one with a backtick or a NUL byte, doesn't compile:
///
/// ```compile_fail
/// let on = glide::node!("");
/// ```
///
/// For a name known only at run time, use [`Label::new`].
#[macro_export]
macro_rules! node {
    ($label:literal) => {
        $crate::commands::graph::Entity::node(
            const { $crate::commands::graph::Label::from_static($label) },
        )
    };
}

/// The relationships of a type, checked at compile time: `edge!("KNOWS")` is
/// `Entity::edge(RelType::from_static("KNOWS"))` in a `const`.
///
/// ```compile_fail
/// let on = glide::edge!("KNO`WS");
/// ```
///
/// For a name known only at run time, use [`RelType::new`].
#[macro_export]
macro_rules! edge {
    ($relationship_type:literal) => {
        $crate::commands::graph::Entity::edge(
            const { $crate::commands::graph::RelType::from_static($relationship_type) },
        )
    };
}

/// A property key, checked at compile time: `prop!("name")` is
/// `PropKey::from_static("name")` in a `const`.
///
/// ```compile_fail
/// let key = glide::prop!("a\0b");
/// ```
///
/// For a name known only at run time, use [`PropKey::new`].
#[macro_export]
macro_rules! prop {
    ($key:literal) => {
        const { $crate::commands::graph::PropKey::from_static($key) }
    };
}

/// Property keys, each checked at compile time: `props!["name", "age"]` is
/// an array of [`prop!`](crate::prop)s, as [`Index::range`] takes them.
///
/// ```compile_fail
/// let keys = glide::props!["name", ""];
/// ```
#[macro_export]
macro_rules! props {
    ($($key:literal),+ $(,)?) => {
        [$($crate::prop!($key)),+]
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A listed value as the plain JSON of `listing_indexes.json`'s `info`.
    fn plain(value: &GraphValue) -> serde_json::Value {
        use serde_json::json;
        match value {
            GraphValue::Null => json!(null),
            GraphValue::Boolean(b) => json!(b),
            GraphValue::Integer(i) => json!(i),
            GraphValue::String(s) => json!(s),
            GraphValue::List(items) => items.iter().map(plain).collect(),
            GraphValue::Map(entries) => serde_json::Value::Object(
                entries.iter().map(|(k, v)| (k.clone(), plain(v))).collect(),
            ),
            other => panic!("no plain JSON for {other:?} in an index listing"),
        }
    }

    /// Every case of the shared `listing_indexes.json`: core's reply to the
    /// listing reads as the expected indexes, in order, with their status
    /// and info.
    #[test]
    fn listing_fixtures_read_as_their_expected_indexes() {
        use serde_json::{Value as Json, json};
        let Some(paths) = super::super::tests::fixture_files("listing_indexes") else {
            return;
        };
        for path in paths {
            let fixtures: Json =
                serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            for case in fixtures["cases"].as_array().unwrap() {
                let name = case["name"].as_str().unwrap();
                let reply = core_graph::decode_query_reply(super::super::tests::resp(
                    &case["server_reply"],
                ))
                .unwrap_or_else(|e| panic!("{name}: core decode: {e}"));
                let listed = indexes_from_reply(reply).unwrap_or_else(|e| panic!("{name}: {e}"));
                let got: Vec<Json> = listed
                    .iter()
                    .map(|listed| {
                        let (kind, entity, name, properties): (&str, &str, &str, Vec<&str>) =
                            match &listed.index {
                                Index::Range(range) => {
                                    let (entity, name) = match range.on() {
                                        Entity::Node(label) => ("NODE", label.as_str()),
                                        Entity::Edge(rel_type) => ("EDGE", rel_type.as_str()),
                                    };
                                    let properties =
                                        range.properties().iter().map(PropKey::as_str).collect();
                                    ("RANGE", entity, name, properties)
                                }
                                Index::Unsupported(other) => (
                                    other.kind(),
                                    other.entity_type(),
                                    other.name(),
                                    other.properties().iter().map(String::as_str).collect(),
                                ),
                            };
                        let (status, indexed, total) = match &listed.status {
                            IndexStatus::Operational => {
                                (json!("OPERATIONAL"), json!(null), json!(null))
                            }
                            IndexStatus::UnderConstruction { indexed, total } => {
                                (json!("UNDER_CONSTRUCTION"), json!(indexed), json!(total))
                            }
                            IndexStatus::Unknown(_) => (json!("UNKNOWN"), json!(null), json!(null)),
                        };
                        json!({
                            "kind": kind,
                            "entity": entity,
                            "name": name,
                            "properties": properties,
                            "status": status,
                            "indexed": indexed,
                            "total": total,
                            "info": plain(&listed.info),
                        })
                    })
                    .collect();
                assert_eq!(Json::Array(got), case["expected"], "{name}: indexes");
            }
        }
    }

    fn request_error(result: ValkeyResult<impl std::fmt::Debug>) -> String {
        match result {
            Err(GlideError::Request(m)) => m,
            other => panic!("expected a request error, got {other:?}"),
        }
    }

    #[test]
    fn node_builds_a_label_entity() {
        assert_eq!(
            crate::node!("Person"),
            Entity::Node(Label::new("Person").unwrap())
        );
    }

    #[test]
    fn edge_builds_a_relationship_type_entity() {
        assert_eq!(
            crate::edge!("KNOWS"),
            Entity::Edge(RelType::new("KNOWS").unwrap())
        );
    }

    #[test]
    fn prop_builds_a_property_key() {
        assert_eq!(crate::prop!("a b"), PropKey::new("a b").unwrap());
    }

    #[test]
    fn props_builds_property_keys_in_order() {
        assert_eq!(
            crate::props!["x", "y",],
            [PropKey::new("x").unwrap(), PropKey::new("y").unwrap()]
        );
    }

    /// A bad name passed to `from_static` outside a `const` panics.
    #[test]
    #[should_panic(expected = "can't hold a backtick or a NUL byte")]
    fn from_static_panics_on_a_bad_name_at_run_time() {
        let name = std::hint::black_box("a`b");
        // Leaked only to get a `'static` str from a value the compiler can't see.
        let _ = PropKey::from_static(Box::leak(name.to_owned().into_boxed_str()));
    }

    /// A runtime name core refuses is a request error that hides the name.
    #[test]
    fn a_runtime_name_core_refuses_is_a_request_error_without_the_name() {
        let m = request_error(PropKey::new("secret`"));
        assert!(!m.contains("secret"), "{m}");
    }

    /// A range index converts to core's, the node or relationship type kept.
    #[test]
    fn a_range_index_converts_to_cores_on_a_node_and_an_edge() {
        let core_key = || [core_graph::PropKey::new("a").unwrap()];
        for (ours, on) in [
            (
                crate::node!("L"),
                core_graph::Entity::Node(core_graph::Label::new("L").unwrap()),
            ),
            (
                crate::edge!("L"),
                core_graph::Entity::Edge(core_graph::RelType::new("L").unwrap()),
            ),
        ] {
            let index: Index = Index::range(ours, crate::props!["a"]).into();
            assert_eq!(
                index.into_core().unwrap(),
                core_graph::Index::range(on, core_key()).unwrap()
            );
        }
    }

    // A listing reply, as core decodes FalkorDB 6.4.1's.
    fn listing(rows: Vec<redis::Value>) -> core_graph::GraphReply {
        use redis::Value;
        let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
        let header = ["label", "types", "entitytype", "status", "info"]
            .iter()
            .map(|c| Value::Array(vec![Value::Int(1), bulk(c)]))
            .collect();
        core_graph::decode_query_reply(Value::Array(vec![
            Value::Array(header),
            Value::Array(rows),
            Value::Array(vec![]),
        ]))
        .unwrap()
    }

    fn s(text: &str) -> redis::Value {
        redis::Value::Array(vec![
            redis::Value::Int(2),
            redis::Value::BulkString(text.as_bytes().to_vec().into()),
        ])
    }

    fn tagged(tag: i64, items: Vec<redis::Value>) -> redis::Value {
        redis::Value::Array(vec![redis::Value::Int(tag), redis::Value::Array(items)])
    }

    /// A row: `label` with properties and their kinds.
    fn row(label: &str, entity: &str, status: &str, kinds: &[(&str, &[&str])]) -> redis::Value {
        let types = kinds
            .iter()
            .flat_map(|(key, kinds)| {
                [
                    redis::Value::BulkString(key.as_bytes().to_vec().into()),
                    tagged(6, kinds.iter().map(|k| s(k)).collect()),
                ]
            })
            .collect();
        let info = tagged(
            10,
            vec![redis::Value::BulkString(b"k".to_vec().into()), s("v")],
        );
        redis::Value::Array(vec![
            s(label),
            tagged(10, types),
            s(entity),
            s(status),
            info,
        ])
    }

    fn listed(rows: Vec<redis::Value>) -> Vec<GraphIndex> {
        let core = core_graph::list_indices(listing(rows)).unwrap();
        indexes_from_core(core).unwrap()
    }

    fn one(label: &str, entity: &str, status: &str, kinds: &[(&str, &[&str])]) -> GraphIndex {
        let mut indexes = listed(vec![row(label, entity, status, kinds)]);
        assert_eq!(indexes.len(), 1, "{indexes:?}");
        indexes.remove(0)
    }

    #[test]
    fn a_listed_range_index_converts_with_its_properties_in_order() {
        let listed = one(
            "P",
            "NODE",
            "OPERATIONAL",
            &[("b", &["RANGE"]), ("a", &["RANGE"])],
        );
        assert_eq!(
            listed.index,
            Index::range(crate::node!("P"), crate::props!["b", "a"]).into()
        );
    }

    #[test]
    fn an_operational_status_converts() {
        let listed = one("P", "NODE", "OPERATIONAL", &[("a", &["RANGE"])]);
        assert_eq!(listed.status, IndexStatus::Operational);
    }

    #[test]
    fn an_under_construction_status_converts_with_its_counts() {
        let status = "[Indexing] 1/3: UNDER CONSTRUCTION";
        let listed = one("P", "NODE", status, &[("a", &["RANGE"])]);
        assert_eq!(
            listed.status,
            IndexStatus::UnderConstruction {
                indexed: 1,
                total: 3
            }
        );
    }

    #[test]
    fn an_unknown_status_keeps_the_servers_text() {
        let listed = one("P", "NODE", "PAUSED", &[("a", &["RANGE"])]);
        assert_eq!(listed.status, IndexStatus::Unknown("PAUSED".into()));
    }

    #[test]
    fn the_info_map_converts() {
        let listed = one("P", "NODE", "OPERATIONAL", &[("a", &["RANGE"])]);
        assert_eq!(
            listed.info,
            GraphValue::Map(vec![("k".into(), GraphValue::String("v".into()))])
        );
    }

    #[test]
    fn a_listed_fulltext_index_converts_as_unsupported() {
        let listed = one("P", "NODE", "OPERATIONAL", &[("b", &["FULLTEXT"])]);
        let Index::Unsupported(fulltext) = &listed.index else {
            panic!("an unsupported index, got {:?}", listed.index);
        };
        assert_eq!(
            (
                fulltext.kind(),
                fulltext.entity_type(),
                fulltext.name(),
                fulltext.properties()
            ),
            ("FULLTEXT", "NODE", "P", ["b".to_string()].as_slice())
        );
    }

    #[test]
    fn an_unsupported_index_on_a_relationship_type_is_on_an_edge() {
        let listed = one("R", "RELATIONSHIP", "OPERATIONAL", &[("t", &["FULLTEXT"])]);
        let Index::Unsupported(fulltext) = &listed.index else {
            panic!("an unsupported index, got {:?}", listed.index);
        };
        assert_eq!(fulltext.entity_type(), "EDGE");
        let unknown = one("H", "HYPEREDGE", "OPERATIONAL", &[("t", &["RANGE"])]);
        let Index::Unsupported(unknown) = &unknown.index else {
            panic!("an unsupported index, got {:?}", unknown.index);
        };
        assert_eq!(unknown.entity_type(), "HYPEREDGE");
    }

    /// A listed range index converts back to the query that drops it.
    #[test]
    fn a_listed_range_index_drops_as_is() {
        let listed = listed(vec![row(
            "P",
            "NODE",
            "OPERATIONAL",
            &[("a", &["RANGE"]), ("b", &["RANGE"])],
        )]);
        let query = Index::from(&listed[0])
            .into_core()
            .unwrap()
            .drop_query("g")
            .unwrap();
        assert_eq!(
            query.query(),
            b"DROP INDEX FOR (n:`P`) ON (n.`a`, n.`b`)".as_slice()
        );
    }

    /// Core refuses a listed full-text index, naming its kind only.
    #[test]
    fn a_listed_unsupported_index_is_refused_with_cores_error() {
        let listed = listed(vec![row(
            "Secret",
            "NODE",
            "OPERATIONAL",
            &[("t", &["FULLTEXT"])],
        )]);
        let m = request_error(
            Index::from(listed[0].clone())
                .into_core()
                .and_then(|i| i.drop_query("g").map_err(GlideError::from_redis_error)),
        );
        assert!(
            m.contains("indexes of kind FULLTEXT can't be created or dropped"),
            "{m}"
        );
        assert!(!m.contains("Secret"), "{m}");
    }

    /// A listed name core can't write is refused by position, never shown.
    #[test]
    fn a_listed_name_core_cannot_write_is_refused_by_position() {
        let listed = listed(vec![row(
            "P",
            "NODE",
            "OPERATIONAL",
            &[("a", &["RANGE"]), ("se`cret", &["RANGE"])],
        )]);
        let m = request_error(Index::from(&listed[0]).into_core());
        assert!(
            m.contains("property 2: property key: a name can't contain a backtick"),
            "{m}"
        );
        assert!(!m.contains("se`cret"), "{m}");
    }
}
