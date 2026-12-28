// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Graph constraints: the constraint ([`Constraint`]), a listed constraint
//! ([`GraphConstraint`]) and its status ([`ConstraintStatus`]), with the
//! conversions to and from glide-core's types, which check them and build
//! the `GRAPH.CONSTRAINT` commands.

use super::index::{Entity, PropKey, core_parts};
use super::{GraphClient, NO_CLIENT_TYPE, single_arg, undecodable};
use crate::ValkeyResult;
use crate::error::GlideError;
use crate::write::ToSingleValkeyArg;
use glide_core::graph as core_graph;

/// A graph constraint: build one with [`Constraint::unique`] or
/// [`Constraint::mandatory`]; [`Constraint::Unsupported`] comes only from
/// [`GraphCommands::graph_list_constraints`](super::GraphCommands::graph_list_constraints).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Constraint {
    /// No two nodes with the label, or relationships of the type, have the
    /// same values for all of the properties. FalkorDB requires a range
    /// index on the same properties first, and refuses to drop that index
    /// while the constraint stands.
    Unique(EntityConstraint),
    /// Every node with the label, or relationship of the type, has all of
    /// the properties.
    Mandatory(EntityConstraint),
    /// A constraint of a kind, or on an entity type, this client doesn't
    /// know. Only the listing returns it, and dropping it fails before
    /// sending.
    Unsupported(UnsupportedConstraint),
}

impl Constraint {
    /// A unique constraint on `properties` of `on`, in this order.
    ///
    /// ```
    /// use glide::commands::graph::Constraint;
    /// use glide::{node, props};
    /// let constraint = Constraint::unique(node!("Person"), props!["email"]);
    /// ```
    ///
    /// It is checked when it is created or dropped, before anything is sent:
    /// no properties, or one given twice, fails that call with a
    /// [`GlideError::Request`] that gives positions, never names.
    pub fn unique(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> Constraint {
        Constraint::Unique(EntityConstraint::new(on, properties))
    }

    /// A mandatory constraint on `properties` of `on`, in this order,
    /// checked as [`Self::unique`] is.
    pub fn mandatory(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> Constraint {
        Constraint::Mandatory(EntityConstraint::new(on, properties))
    }

    /// glide-core's constraint, for the create and drop commands. Core checks
    /// the properties, and refuses an unsupported constraint naming its kind.
    pub(super) fn into_core(self) -> ValkeyResult<core_graph::Constraint> {
        let constraint = match self {
            Constraint::Unique(covered) => {
                let (on, properties) = core_parts(&covered.on, &covered.properties)?;
                core_graph::Constraint::unique(on, properties)
            }
            Constraint::Mandatory(covered) => {
                let (on, properties) = core_parts(&covered.on, &covered.properties)?;
                core_graph::Constraint::mandatory(on, properties)
            }
            Constraint::Unsupported(other) => Ok(core_graph::Constraint::Unsupported(other.inner)),
        };
        constraint.map_err(GlideError::from_redis_error)
    }

    fn from_core(constraint: core_graph::Constraint) -> ValkeyResult<Constraint> {
        Ok(match constraint {
            core_graph::Constraint::Unique(covered) => {
                Constraint::Unique(EntityConstraint::from_core(&covered))
            }
            core_graph::Constraint::Mandatory(covered) => {
                Constraint::Mandatory(EntityConstraint::from_core(&covered))
            }
            core_graph::Constraint::Unsupported(inner) => {
                Constraint::Unsupported(UnsupportedConstraint { inner })
            }
            // Core's enum is non-exhaustive: a kind it adds later fails the
            // listing until this client has a type for it.
            _ => return Err(listing_error(NO_CLIENT_TYPE)),
        })
    }
}

/// What a unique or mandatory constraint covers: one or more properties of
/// a label or relationship type. Its fields are private.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityConstraint {
    on: Entity,
    properties: Vec<PropKey>,
}

impl EntityConstraint {
    fn new(on: Entity, properties: impl IntoIterator<Item = PropKey>) -> Self {
        EntityConstraint {
            on,
            properties: properties.into_iter().collect(),
        }
    }

    /// The label or relationship type.
    pub fn on(&self) -> &Entity {
        &self.on
    }

    /// The properties, in the order given.
    pub fn properties(&self) -> &[PropKey] {
        &self.properties
    }

    fn from_core(covered: &core_graph::EntityConstraint) -> Self {
        EntityConstraint {
            on: Entity::from_core(covered.on()),
            properties: covered
                .properties()
                .iter()
                .map(PropKey::from_core)
                .collect(),
        }
    }
}

/// A listed constraint this client doesn't know, as FalkorDB lists it. Only
/// the listing builds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedConstraint {
    inner: core_graph::UnsupportedConstraint,
}

impl UnsupportedConstraint {
    /// The server's kind name.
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

    /// The properties.
    pub fn properties(&self) -> &[String] {
        self.inner.properties()
    }
}

/// A constraint kept for reuse, such as one created and later dropped.
impl From<&Constraint> for Constraint {
    fn from(constraint: &Constraint) -> Constraint {
        constraint.clone()
    }
}

/// A listed constraint drops as is, taken by value from the listing.
impl From<GraphConstraint> for Constraint {
    fn from(listed: GraphConstraint) -> Constraint {
        listed.constraint
    }
}

/// A listed constraint drops as is:
/// `client.graph_drop_constraint(graph, &listed)`.
impl From<&GraphConstraint> for Constraint {
    fn from(listed: &GraphConstraint) -> Constraint {
        listed.constraint.clone()
    }
}

/// A listed constraint and its status.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GraphConstraint {
    /// The constraint, as [`GraphCommands::graph_drop_constraint`](super::GraphCommands::graph_drop_constraint)
    /// takes it.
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
    /// A status this client doesn't know, as FalkorDB sent it. The other
    /// bindings get only `UNKNOWN`: core's bindings form doesn't carry the text.
    Unknown(String),
}

impl ConstraintStatus {
    /// Converts core's status, from a create's reply or a listing.
    pub(crate) fn from_core(status: core_graph::ConstraintStatus) -> ValkeyResult<Self> {
        Ok(match status {
            core_graph::ConstraintStatus::Pending => ConstraintStatus::Pending,
            core_graph::ConstraintStatus::UnderConstruction => ConstraintStatus::UnderConstruction,
            core_graph::ConstraintStatus::Operational => ConstraintStatus::Operational,
            core_graph::ConstraintStatus::Failed => ConstraintStatus::Failed,
            core_graph::ConstraintStatus::Unknown(text) => ConstraintStatus::Unknown(text),
            _ => {
                return Err(undecodable(format!(
                    "the constraint status: {NO_CLIENT_TYPE}"
                )));
            }
        })
    }
}

/// A constraint create or drop: the graph name and glide-core's constraint,
/// its names and properties already checked.
pub(crate) struct ConstraintRequest {
    graph: Vec<u8>,
    constraint: core_graph::Constraint,
}

impl ConstraintRequest {
    /// Core refuses an unsupported constraint, and a NUL byte in the graph
    /// name, when it builds the command, before sending.
    pub(super) fn new<K: ToSingleValkeyArg>(
        graph: K,
        constraint: Constraint,
    ) -> ValkeyResult<Self> {
        Ok(ConstraintRequest {
            graph: single_arg(graph)?,
            constraint: constraint.into_core()?,
        })
    }
}

impl GraphClient {
    /// Creates the constraint through core's `send_graph_create_constraint`.
    pub(crate) async fn create_constraint(
        mut self,
        request: ConstraintRequest,
    ) -> ValkeyResult<ConstraintStatus> {
        let status = self
            .0
            .send_graph_create_constraint(request.graph, &request.constraint, None)
            .await
            .map_err(GlideError::from_redis_error)?;
        ConstraintStatus::from_core(status)
    }

    /// Drops the constraint through core's `send_graph_drop_constraint`.
    pub(crate) async fn drop_constraint(mut self, request: ConstraintRequest) -> ValkeyResult<()> {
        self.0
            .send_graph_drop_constraint(request.graph, &request.constraint, None)
            .await
            .map_err(GlideError::from_redis_error)
    }
}

/// Reads a constraint listing's reply with core's reader and converts it to
/// this crate's types.
pub(super) fn constraints_from_reply(
    reply: core_graph::GraphReply,
) -> ValkeyResult<Vec<GraphConstraint>> {
    constraints_from_core(
        core_graph::list_constraints(reply).map_err(GlideError::from_redis_error)?,
    )
}

/// Converts core's listing, in its order.
pub(super) fn constraints_from_core(
    listed: Vec<core_graph::GraphConstraint>,
) -> ValkeyResult<Vec<GraphConstraint>> {
    listed
        .into_iter()
        .map(|listed| {
            Ok(GraphConstraint {
                constraint: Constraint::from_core(listed.constraint)?,
                status: ConstraintStatus::from_core(listed.status)?,
            })
        })
        .collect()
}

/// A listed value this client has no type for, as the shared
/// [`undecodable`] error naming the listing. Never a value: names can hold
/// user data.
fn listing_error(detail: &str) -> GlideError {
    undecodable(format!("the constraint listing: {detail}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::Value;

    /// Every case of the shared `listing_constraints.json`: core's reply to
    /// the listing reads as the expected constraints, in order, with their
    /// status.
    #[test]
    fn listing_fixtures_read_as_their_expected_constraints() {
        use serde_json::{Value as Json, json};
        let Some(paths) = super::super::tests::fixture_files("listing_constraints") else {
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
                let listed =
                    constraints_from_reply(reply).unwrap_or_else(|e| panic!("{name}: {e}"));
                let got: Vec<Json> = listed
                    .iter()
                    .map(|listed| {
                        let (kind, entity, name, properties): (&str, &str, &str, Vec<&str>) =
                            match &listed.constraint {
                                Constraint::Unique(c) | Constraint::Mandatory(c) => {
                                    let kind = if matches!(listed.constraint, Constraint::Unique(_))
                                    {
                                        "UNIQUE"
                                    } else {
                                        "MANDATORY"
                                    };
                                    let (entity, name) = match c.on() {
                                        Entity::Node(label) => ("NODE", label.as_str()),
                                        Entity::Edge(rel_type) => ("EDGE", rel_type.as_str()),
                                    };
                                    let properties =
                                        c.properties().iter().map(PropKey::as_str).collect();
                                    (kind, entity, name, properties)
                                }
                                Constraint::Unsupported(other) => (
                                    other.kind(),
                                    other.entity_type(),
                                    other.name(),
                                    other.properties().iter().map(String::as_str).collect(),
                                ),
                            };
                        let status = match &listed.status {
                            ConstraintStatus::Pending => "PENDING",
                            ConstraintStatus::UnderConstruction => "UNDER_CONSTRUCTION",
                            ConstraintStatus::Operational => "OPERATIONAL",
                            ConstraintStatus::Failed => "FAILED",
                            ConstraintStatus::Unknown(_) => "UNKNOWN",
                        };
                        json!({
                            "kind": kind,
                            "entity": entity,
                            "name": name,
                            "properties": properties,
                            "status": status,
                        })
                    })
                    .collect();
                assert_eq!(Json::Array(got), case["expected"], "{name}: constraints");
            }
        }
    }

    fn request_error(result: ValkeyResult<impl std::fmt::Debug>) -> String {
        match result {
            Err(GlideError::Request(m)) => m,
            other => panic!("expected a request error, got {other:?}"),
        }
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec().into())
    }

    /// A string in the compact reply.
    fn s(text: &str) -> Value {
        Value::Array(vec![Value::Int(2), bulk(text)])
    }

    /// A `db.constraints()` row, as FalkorDB 6.4.1 sends it.
    fn row(kind: &str, label: &str, properties: &[&str], entity: &str, status: &str) -> Value {
        let properties = properties.iter().map(|p| s(p)).collect();
        Value::Array(vec![
            s(kind),
            s(label),
            Value::Array(vec![Value::Int(6), Value::Array(properties)]),
            s(entity),
            s(status),
        ])
    }

    fn listed(rows: Vec<Value>) -> Vec<GraphConstraint> {
        let header = ["type", "label", "properties", "entitytype", "status"]
            .iter()
            .map(|c| Value::Array(vec![Value::Int(1), bulk(c)]))
            .collect();
        let reply = core_graph::decode_query_reply(Value::Array(vec![
            Value::Array(header),
            Value::Array(rows),
            Value::Array(vec![]),
        ]))
        .unwrap();
        constraints_from_core(core_graph::list_constraints(reply).unwrap()).unwrap()
    }

    fn one(kind: &str, label: &str, properties: &[&str], entity: &str) -> GraphConstraint {
        let mut listed = listed(vec![row(kind, label, properties, entity, "OPERATIONAL")]);
        assert_eq!(listed.len(), 1, "{listed:?}");
        listed.remove(0)
    }

    fn core_key() -> [core_graph::PropKey; 1] {
        [core_graph::PropKey::new("a").unwrap()]
    }

    #[test]
    fn a_unique_constraint_on_a_node_converts_to_cores() {
        let on = core_graph::Entity::Node(core_graph::Label::new("L").unwrap());
        assert_eq!(
            Constraint::unique(crate::node!("L"), crate::props!["a"])
                .into_core()
                .unwrap(),
            core_graph::Constraint::unique(on, core_key()).unwrap()
        );
    }

    #[test]
    fn a_mandatory_constraint_on_an_edge_converts_to_cores() {
        let on = core_graph::Entity::Edge(core_graph::RelType::new("T").unwrap());
        assert_eq!(
            Constraint::mandatory(crate::edge!("T"), crate::props!["a"])
                .into_core()
                .unwrap(),
            core_graph::Constraint::mandatory(on, core_key()).unwrap()
        );
    }

    /// Core refuses a property given twice, by position, before sending.
    #[test]
    fn a_repeated_property_is_refused_by_position() {
        let constraint = Constraint::unique(crate::node!("L"), crate::props!["secret", "secret"]);
        let m = request_error(constraint.into_core());
        assert!(m.contains("properties 1 and 2 are the same"), "{m}");
        assert!(!m.contains("secret"), "{m}");
    }

    #[test]
    fn a_listed_unique_constraint_converts_with_its_properties_in_order() {
        let listed = one("UNIQUE", "P", &["b", "a"], "NODE");
        assert_eq!(
            listed.constraint,
            Constraint::unique(crate::node!("P"), crate::props!["b", "a"])
        );
    }

    #[test]
    fn a_listed_mandatory_constraint_on_a_relationship_type_converts() {
        let listed = one("MANDATORY", "T", &["w"], "RELATIONSHIP");
        assert_eq!(
            listed.constraint,
            Constraint::mandatory(crate::edge!("T"), crate::props!["w"])
        );
    }

    /// The status of one listed constraint with FalkorDB's `status` word.
    fn status(status: &str) -> ConstraintStatus {
        let mut listed = listed(vec![row("UNIQUE", "P", &["a"], "NODE", status)]);
        assert_eq!(listed.len(), 1, "{listed:?}");
        listed.remove(0).status
    }

    #[test]
    fn an_under_construction_status_converts() {
        assert_eq!(
            status("UNDER CONSTRUCTION"),
            ConstraintStatus::UnderConstruction
        );
    }

    #[test]
    fn an_operational_status_converts() {
        assert_eq!(status("OPERATIONAL"), ConstraintStatus::Operational);
    }

    #[test]
    fn a_failed_status_converts() {
        assert_eq!(status("FAILED"), ConstraintStatus::Failed);
    }

    #[test]
    fn an_unknown_status_keeps_the_servers_text() {
        assert_eq!(status("PAUSED"), ConstraintStatus::Unknown("PAUSED".into()));
    }

    #[test]
    fn a_pending_status_converts() {
        assert_eq!(
            ConstraintStatus::from_core(core_graph::ConstraintStatus::Pending).unwrap(),
            ConstraintStatus::Pending
        );
    }

    #[test]
    fn a_listed_constraint_of_an_unknown_kind_is_unsupported() {
        let listed = one("EXISTS", "R", &["t"], "RELATIONSHIP");
        let Constraint::Unsupported(other) = &listed.constraint else {
            panic!("an unsupported constraint, got {:?}", listed.constraint);
        };
        assert_eq!(
            (
                other.kind(),
                other.entity_type(),
                other.name(),
                other.properties()
            ),
            ("EXISTS", "EDGE", "R", ["t".to_string()].as_slice())
        );
    }

    /// A listed constraint converts back to core's, as the drop takes it.
    #[test]
    fn a_listed_constraint_drops_as_is() {
        let listed = listed(vec![row("UNIQUE", "P", &["a", "b"], "NODE", "FAILED")]);
        assert_eq!(
            Constraint::from(&listed[0]).into_core().unwrap(),
            core_graph::Constraint::unique(
                core_graph::Entity::Node(core_graph::Label::new("P").unwrap()),
                [
                    core_graph::PropKey::new("a").unwrap(),
                    core_graph::PropKey::new("b").unwrap()
                ]
            )
            .unwrap()
        );
    }

    /// A listed unsupported constraint goes to core as is: core refuses it
    /// before sending, naming only its kind.
    #[test]
    fn a_listed_unsupported_constraint_goes_to_core_as_is() {
        let listed = listed(vec![row("EXISTS", "Secret", &["t"], "NODE", "OPERATIONAL")]);
        let core = Constraint::from(listed[0].clone()).into_core().unwrap();
        assert!(
            matches!(core, core_graph::Constraint::Unsupported(_)),
            "{core:?}"
        );
    }

    /// A listed name core can't write is refused by position, never shown.
    #[test]
    fn a_listed_name_core_cannot_write_is_refused_by_position() {
        let listed = listed(vec![row(
            "MANDATORY",
            "P",
            &["a", "se`cret"],
            "NODE",
            "OPERATIONAL",
        )]);
        let m = request_error(Constraint::from(&listed[0]).into_core());
        assert!(
            m.contains("property 2: property key: a name can't contain a backtick"),
            "{m}"
        );
        assert!(!m.contains("se`cret"), "{m}");
    }
}
