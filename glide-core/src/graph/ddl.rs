// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Graph indexes: the index model and the Cypher that creates and drops an
//! index.
//!
//! Index commands go through the query path: core writes the Cypher, with
//! every label, relationship type and property key in backticks (the
//! `params` module's quoting rule), and sends it as a typed `GRAPH.QUERY`.
//! The client's own errors give positions and never a name, but FalkorDB's
//! errors (an index that already exists, one that doesn't) pass through
//! unchanged and can name the label and the properties.
//!
//! Only range indexes so far. Full-text, vector and CCH indexes come later:
//! the bindings' kind tokens for them are refused before sending.
//!
//! # The bindings' token form
//!
//! After the graph name, `GraphCreateIndex` and `GraphDropIndex` carry
//!
//! ```text
//! RANGE NODE|EDGE <label or relationship type> <property>…
//! ```
//!
//! with at least one property, and return `OK`. The form is internal between
//! the graph modules and core.

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, RedisResult, Value, cmd};

use super::error::{GraphError, GraphResult};
use super::params::{Label, PropKey, RelType, write_name};
use super::{
    GraphQuery, GraphQueryKind, GraphReply, argument_error, check_single_node, check_text,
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

/// A graph index, built with [`Index::range`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Index {
    /// A range index.
    Range(RangeIndex),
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
        if properties.is_empty() {
            return Err(argument_error("a range index needs at least one property"));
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
    /// `ClientError` for a graph name with a NUL byte.
    pub fn create_query(&self, graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
        Ok(self.query(b"CREATE", graph.into())?)
    }

    /// The query that drops this index from `graph`, written as
    /// [`Self::create_query`] writes it, starting `DROP`. FalkorDB drops the
    /// index of every property, all or none: if one is missing, it drops none
    /// and returns its error. On a graph that doesn't exist it fails, and
    /// FalkorDB 6.4 still creates the graph, empty.
    ///
    /// # Errors
    ///
    /// As [`Self::create_query`].
    pub fn drop_query(&self, graph: impl Into<Vec<u8>>) -> RedisResult<GraphQuery> {
        Ok(self.query(b"DROP", graph.into())?)
    }

    fn query(&self, verb: &[u8], graph: Vec<u8>) -> GraphResult<GraphQuery> {
        let Index::Range(range) = self;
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

/// A typed index call from the bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexCall {
    Create,
    Drop,
}

impl IndexCall {
    const ALL: [IndexCall; 2] = [IndexCall::Create, IndexCall::Drop];

    /// The marked command's name. It is never sent to the server: the graph
    /// hook replaces the command with a `GRAPH.QUERY`, and batches and scoped
    /// connections refuse a marked command. It does name the bindings'
    /// OpenTelemetry span (ffi's `create_otel_span`).
    fn marker(self) -> &'static str {
        match self {
            IndexCall::Create => "GRAPH.CREATE_INDEX",
            IndexCall::Drop => "GRAPH.DROP_INDEX",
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
        let verb: &[u8] = match self {
            IndexCall::Create => b"CREATE",
            IndexCall::Drop => b"DROP",
        };
        let query = parse_index(&tokens)?.query(verb, graph.to_vec())?;
        cmd.replace_args(query.to_cmd());
        Ok(())
    }

    /// What the bindings get: `OK`.
    pub(crate) fn shape_reply(self, _reply: GraphReply) -> GraphResult<Value> {
        Ok(Value::Okay)
    }
}

/// Parses `RANGE NODE|EDGE <name> <property>…`, the tokens after the graph
/// name (arguments 2 on). Errors give positions; only a known kind is quoted
/// back, so a misplaced name never shows.
fn parse_index(tokens: &[&[u8]]) -> GraphResult<Index> {
    const FIRST: usize = 2;
    let at = |i: usize, detail: &str| argument_error(format!("argument {}: {detail}", FIRST + i));
    let text = |i: usize| -> GraphResult<String> {
        let token = tokens.get(i).ok_or_else(|| at(i, "missing"))?;
        String::from_utf8(token.to_vec()).map_err(|_| at(i, "not valid UTF-8"))
    };
    let named = |i: usize, err: GraphError| match err {
        GraphError::Invalid(detail) => at(i, &detail),
        other => other,
    };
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
    let name = text(2)?;
    let on = match tokens.get(1).copied() {
        Some(b"NODE") => Entity::Node(Label::checked(name).map_err(|e| named(2, e))?),
        Some(b"EDGE") => Entity::Edge(RelType::checked(name).map_err(|e| named(2, e))?),
        _ => return Err(at(1, "expected NODE or EDGE")),
    };
    let properties = (3..tokens.len().max(4))
        .map(|i| PropKey::checked(text(i)?).map_err(|e| named(i, e)))
        .collect::<GraphResult<Vec<_>>>()?;
    RangeIndex::checked(on, properties).map(Index::Range)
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
        let Index::Range(index) = range(edge("T"), &["b", "a"]);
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
        for call in IndexCall::ALL {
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
}
