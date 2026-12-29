// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Nodes, edges and paths a graph query returns.

use std::fmt;

use super::{FromGraphValue, GraphParam, GraphValue, mismatch};
use crate::ValkeyResult;

/// A node's ID, as the server gave it. The server reuses the ID of a deleted
/// node, so an ID names a node only until it is deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct NodeId(i64);

/// An edge's ID, as the server gave it. A separate type, so an edge ID can't
/// stand in for a node ID. The server reuses the ID of a deleted edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct EdgeId(i64);

macro_rules! entity_id {
    ($id:ident, $what:literal) => {
        impl $id {
            #[doc = concat!("The ", $what, " ID `id`, to build a ", $what, " in a test.")]
            pub const fn new(id: i64) -> Self {
                $id(id)
            }

            #[doc = concat!("The ", $what, " ID as an integer, as Cypher's `id()` returns it.")]
            pub const fn get(self) -> i64 {
                self.0
            }
        }

        impl fmt::Display for $id {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        /// The ID as an integer parameter, for `WHERE id(n) = $id`.
        impl From<$id> for GraphParam {
            fn from(id: $id) -> Self {
                GraphParam::Integer(id.0)
            }
        }
    };
}

entity_id!(NodeId, "node");
entity_id!(EdgeId, "edge");

/// A node's or an edge's properties: name and value, in the graph's
/// property-key order. That is the order in which each key first appeared
/// anywhere in the graph, not the order the query wrote them in. Names are
/// unique. Collect them into a map when the order doesn't matter.
pub type Properties = Vec<(String, GraphValue)>;

/// The property `key` in `properties`, converted to `T`. A property the
/// entity doesn't have reads as null, as it does in Cypher.
fn property<T: FromGraphValue>(properties: &Properties, key: &str) -> ValkeyResult<T> {
    match properties.iter().find(|(name, _)| name == key) {
        Some((_, value)) => T::from_graph_value(value),
        None => T::from_graph_value(&GraphValue::Null),
    }
}

/// A node, as a query returned it: a snapshot, not a live handle. Two nodes
/// are equal when their IDs, labels and properties are. Displays in Cypher
/// form, `(:Person {name: "Alice"})`, which FalkorDB reads back (except a
/// subnormal double such as `5e-324`, which it refuses).
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// The node's ID.
    pub id: NodeId,
    /// The node's labels.
    pub labels: Vec<String>,
    /// The node's properties, in the graph's property-key order.
    pub properties: Properties,
}

impl Node {
    /// The property `key` converted to `T`. A property the node doesn't have
    /// reads as null, as in Cypher: ask for an `Option<T>` to get `None`.
    ///
    /// # Errors
    ///
    /// [`crate::GlideError::Request`] when the value isn't a `T` (null isn't,
    /// unless `T` is an `Option`).
    pub fn get<T: FromGraphValue>(&self, key: &str) -> ValkeyResult<T> {
        property(&self.properties, key)
    }

    /// Whether the node has the label `label`.
    pub fn has_label(&self, label: &str) -> bool {
        self.labels.iter().any(|l| l == label)
    }
}

/// An edge (a relationship), as a query returned it: a snapshot, not a live
/// handle. Two edges are equal when all their fields are. Displays in Cypher
/// form, `[:KNOWS {since: 2020}]`.
#[derive(Clone, Debug, PartialEq)]
pub struct Edge {
    /// The edge's ID.
    pub id: EdgeId,
    /// The edge's relationship type.
    pub relationship_type: String,
    /// The node the edge starts at.
    pub source: NodeId,
    /// The node the edge ends at.
    pub destination: NodeId,
    /// The edge's properties, in the graph's property-key order.
    pub properties: Properties,
}

impl Edge {
    /// The property `key` converted to `T`. A property the edge doesn't have
    /// reads as null, as in Cypher: ask for an `Option<T>` to get `None`.
    ///
    /// # Errors
    ///
    /// [`crate::GlideError::Request`] when the value isn't a `T` (null isn't,
    /// unless `T` is an `Option`).
    pub fn get<T: FromGraphValue>(&self, key: &str) -> ValkeyResult<T> {
        property(&self.properties, key)
    }

    /// The IDs of the nodes the edge joins: `(source, destination)`.
    pub fn endpoints(&self) -> (NodeId, NodeId) {
        (self.source, self.destination)
    }
}

/// A path: its nodes from start to end, and the edges between them. In a
/// path a query returned there is one edge fewer than nodes, and edge `i`
/// joins nodes `i` and `i + 1` in either direction (compare its `source` with
/// the nodes' IDs). Displays in Cypher form, `(:A)-[:R]->(:B)`.
#[derive(Clone, Debug, PartialEq)]
pub struct Path {
    /// The nodes, from the path's start to its end.
    pub nodes: Vec<Node>,
    /// The edges, in order along the path.
    pub edges: Vec<Edge>,
}

impl Path {
    /// Each edge with the nodes before and after it on the path, in order.
    pub fn segments(&self) -> impl Iterator<Item = (&Node, &Edge, &Node)> {
        self.nodes
            .iter()
            .zip(&self.edges)
            .zip(self.nodes.iter().skip(1))
            .map(|((from, edge), to)| (from, edge, to))
    }
}

/// Writes `name` as a Cypher name: bare when it is a plain identifier,
/// otherwise in backticks, with a backtick doubled.
fn cypher_name(f: &mut fmt::Formatter<'_>, name: &str) -> fmt::Result {
    let mut chars = name.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        f.write_str(name)
    } else {
        write!(f, "`{}`", name.replace('`', "``"))
    }
}

/// Writes `s` as a double-quoted Cypher string: a quote, a backslash and the
/// common controls escaped by letter, other controls as `\uXXXX`.
fn cypher_string(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_str("\"")?;
    for c in s.chars() {
        match c {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if c.is_control() => write!(f, "\\u{:04X}", c as u32)?,
            c => fmt::Write::write_char(f, c)?,
        }
    }
    f.write_str("\"")
}

/// Writes `value` as a Cypher literal.
fn cypher_value(f: &mut fmt::Formatter<'_>, value: &GraphValue) -> fmt::Result {
    match value {
        GraphValue::Null => f.write_str("null"),
        GraphValue::String(s) => cypher_string(f, s),
        GraphValue::Integer(i) => write!(f, "{i}"),
        GraphValue::Boolean(b) => write!(f, "{b}"),
        // Cypher has no NaN or infinity literals; these expressions give them.
        GraphValue::Double(d) if d.is_nan() => f.write_str("0.0 / 0.0"),
        GraphValue::Double(d) if d.is_infinite() => {
            f.write_str(if *d > 0.0 { "1.0 / 0.0" } else { "-1.0 / 0.0" })
        }
        GraphValue::Double(d) => write!(f, "{d:?}"),
        GraphValue::List(items) => {
            f.write_str("[")?;
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                cypher_value(f, item)?;
            }
            f.write_str("]")
        }
        GraphValue::Map(entries) => cypher_map(f, entries),
        GraphValue::Node(node) => fmt::Display::fmt(node, f),
        GraphValue::Edge(edge) => fmt::Display::fmt(edge, f),
        GraphValue::Path(path) => fmt::Display::fmt(path, f),
        GraphValue::Point(p) => write!(
            f,
            "point({{latitude: {:?}, longitude: {:?}}})",
            p.latitude(),
            p.longitude()
        ),
        GraphValue::VectorF32(items) => {
            f.write_str("vecf32([")?;
            for (i, &x) in items.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                cypher_value(f, &GraphValue::Double(x.into()))?;
            }
            f.write_str("])")
        }
        GraphValue::DateTime(_)
        | GraphValue::Date(_)
        | GraphValue::Time(_)
        | GraphValue::Duration(_) => super::values::cypher_temporal(f, value),
    }
}

fn cypher_map(f: &mut fmt::Formatter<'_>, entries: &[(String, GraphValue)]) -> fmt::Result {
    f.write_str("{")?;
    for (i, (key, value)) in entries.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        cypher_name(f, key)?;
        f.write_str(": ")?;
        cypher_value(f, value)?;
    }
    f.write_str("}")
}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(")?;
        for label in &self.labels {
            f.write_str(":")?;
            cypher_name(f, label)?;
        }
        if !self.properties.is_empty() {
            if !self.labels.is_empty() {
                f.write_str(" ")?;
            }
            cypher_map(f, &self.properties)?;
        }
        f.write_str(")")
    }
}

impl fmt::Display for Edge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[:")?;
        cypher_name(f, &self.relationship_type)?;
        if !self.properties.is_empty() {
            f.write_str(" ")?;
            cypher_map(f, &self.properties)?;
        }
        f.write_str("]")
    }
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(first) = self.nodes.first() else {
            return Ok(());
        };
        fmt::Display::fmt(first, f)?;
        for (from, edge, to) in self.segments() {
            if edge.source == from.id && edge.destination == to.id {
                write!(f, "-{edge}->{to}")?;
            } else {
                // The path follows this edge backwards.
                write!(f, "<-{edge}-{to}")?;
            }
        }
        Ok(())
    }
}

impl FromGraphValue for Node {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        match value {
            GraphValue::Node(node) => Ok(node.clone()),
            other => mismatch("a node", other),
        }
    }
}

impl FromGraphValue for Edge {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        match value {
            GraphValue::Edge(edge) => Ok(edge.clone()),
            other => mismatch("an edge", other),
        }
    }
}

impl FromGraphValue for Path {
    fn from_graph_value(value: &GraphValue) -> ValkeyResult<Self> {
        match value {
            GraphValue::Path(path) => Ok(path.clone()),
            other => mismatch("a path", other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: i64) -> Node {
        Node {
            id: NodeId::new(id),
            labels: vec!["A".into(), "B".into()],
            properties: vec![
                ("name".into(), GraphValue::String("n".into())),
                ("age".into(), GraphValue::Integer(3)),
            ],
        }
    }

    fn bare(id: i64) -> Node {
        Node {
            id: NodeId::new(id),
            labels: vec![],
            properties: vec![],
        }
    }

    fn edge(id: i64, source: i64, destination: i64) -> Edge {
        Edge {
            id: EdgeId::new(id),
            relationship_type: "R".into(),
            source: NodeId::new(source),
            destination: NodeId::new(destination),
            properties: vec![("w".into(), GraphValue::Double(0.5))],
        }
    }

    #[test]
    fn a_node_reads_its_labels_and_properties() {
        let n = node(7);
        assert!(n.has_label("B"));
        assert!(!n.has_label("C"));
        assert_eq!(n.get::<String>("name").unwrap(), "n");
        assert_eq!(n.get::<Option<i64>>("age").unwrap(), Some(3));
        // A missing property is null.
        assert_eq!(n.get::<Option<i64>>("missing").unwrap(), None);
        let err = n.get::<i64>("missing").unwrap_err();
        assert!(err.to_string().contains("null"), "{err}");
        let err = n.get::<i64>("name").unwrap_err();
        assert!(err.to_string().contains("an integer"), "{err}");
    }

    #[test]
    fn an_edge_reads_its_endpoints_and_properties() {
        let e = edge(4, 1, 2);
        assert_eq!(e.endpoints(), (NodeId::new(1), NodeId::new(2)));
        assert_eq!(e.get::<f64>("w").unwrap(), 0.5);
        assert_eq!(e.get::<Option<f64>>("missing").unwrap(), None);
    }

    #[test]
    fn a_path_walks_its_segments_in_order() {
        let p = Path {
            nodes: vec![node(0), node(1), node(2)],
            edges: vec![edge(10, 0, 1), edge(11, 2, 1)],
        };
        let segments: Vec<(i64, i64, i64)> = p
            .segments()
            .map(|(a, e, b)| (a.id.get(), e.id.get(), b.id.get()))
            .collect();
        assert_eq!(segments, [(0, 10, 1), (1, 11, 2)]);
        let single = Path {
            nodes: vec![node(5)],
            edges: vec![],
        };
        assert_eq!(single.segments().count(), 0);
    }

    #[test]
    fn entities_compare_by_value() {
        assert_eq!(node(1), node(1));
        // The same ID with other properties: another snapshot, or a node
        // created after the first was deleted.
        let changed = Node {
            properties: vec![],
            ..node(1)
        };
        assert_ne!(node(1), changed);
    }

    #[test]
    fn ids_are_integer_parameters() {
        assert_eq!(GraphParam::from(NodeId::new(3)), GraphParam::Integer(3));
        assert_eq!(GraphParam::from(EdgeId::new(4)), GraphParam::Integer(4));
        assert_eq!(NodeId::new(3).get(), 3);
        assert_eq!(NodeId::new(3).to_string(), "3");
    }

    #[test]
    fn entities_read_from_their_own_values_only() {
        let n = GraphValue::Node(node(1));
        let e = GraphValue::Edge(edge(2, 0, 1));
        for (got, want) in [
            (Node::from_graph_value(&e).map(drop), "a node, got edge"),
            (Edge::from_graph_value(&n).map(drop), "an edge, got node"),
            (Path::from_graph_value(&n).map(drop), "a path, got node"),
            (i64::from_graph_value(&e).map(drop), "got edge"),
        ] {
            let err = got.unwrap_err();
            assert!(err.to_string().contains(want), "{want}: {err}");
        }
    }

    #[test]
    fn entities_display_in_cypher_form() {
        assert_eq!(node(1).to_string(), r#"(:A:B {name: "n", age: 3})"#);
        assert_eq!(bare(0).to_string(), "()");
        let quoted = Node {
            labels: vec!["two words".into()],
            properties: vec![
                (
                    "a`b".into(),
                    GraphValue::List(vec![GraphValue::Null, GraphValue::Boolean(true)]),
                ),
                (
                    "m".into(),
                    GraphValue::Map(vec![("x".into(), GraphValue::Double(1.0))]),
                ),
                ("q".into(), GraphValue::String(r#"say "hi""#.into())),
            ],
            ..bare(0)
        };
        assert_eq!(
            quoted.to_string(),
            r#"(:`two words` {`a``b`: [null, true], m: {x: 1.0}, q: "say \"hi\""})"#
        );
        let unlabelled = Node {
            properties: vec![("v".into(), GraphValue::Integer(1))],
            ..bare(0)
        };
        assert_eq!(unlabelled.to_string(), "({v: 1})");
        assert_eq!(edge(2, 0, 1).to_string(), "[:R {w: 0.5}]");
        // The second edge runs from node 2 back to node 1: it points left.
        let plain = |id, source, destination| Edge {
            properties: vec![],
            ..edge(id, source, destination)
        };
        let path = Path {
            nodes: vec![bare(0), bare(1), bare(2)],
            edges: vec![plain(10, 0, 1), plain(11, 2, 1)],
        };
        assert_eq!(path.to_string(), "()-[:R]->()<-[:R]-()");
    }

    /// Strings and doubles print as Cypher reads them back (checked on
    /// FalkorDB 6.4.0), not with Rust's `\u{..}` escapes or `NaN`.
    #[test]
    fn values_display_as_cypher_literals() {
        let node = Node {
            properties: vec![
                (
                    "s".into(),
                    GraphValue::String("a\"b\\c\nd\u{1}e\u{85}f\tg\u{301}".into()),
                ),
                ("nan".into(), GraphValue::Double(f64::NAN)),
                ("inf".into(), GraphValue::Double(f64::INFINITY)),
                ("ninf".into(), GraphValue::Double(f64::NEG_INFINITY)),
                ("big".into(), GraphValue::Double(1e300)),
            ],
            ..bare(0)
        };
        assert_eq!(
            node.to_string(),
            "({s: \"a\\\"b\\\\c\\nd\\u0001e\\u0085f\\tg\u{301}\", nan: 0.0 / 0.0, \
             inf: 1.0 / 0.0, ninf: -1.0 / 0.0, big: 1e300})"
        );
    }

    /// Points, vectors and temporal values print as the calls that build
    /// them; the live test sends them back to the server.
    #[test]
    fn new_values_display_as_cypher_calls() {
        use super::super::{GraphDate, GraphDateTime, GraphDuration, GraphTime, Point};
        let node = Node {
            properties: vec![
                (
                    "p".into(),
                    GraphValue::Point(Point::new(-33.5, 151.25).unwrap()),
                ),
                (
                    "v".into(),
                    GraphValue::VectorF32(vec![0.5, f32::NAN, f32::NEG_INFINITY]),
                ),
                (
                    "dt".into(),
                    GraphValue::DateTime(GraphDateTime::from_unix_seconds(-1)),
                ),
                (
                    "d".into(),
                    GraphValue::Date(GraphDate::from_unix_seconds(1_577_923_201)),
                ),
                (
                    "t".into(),
                    GraphValue::Time(GraphTime::from_seconds_since_midnight(3723).unwrap()),
                ),
                (
                    "du".into(),
                    GraphValue::Duration(GraphDuration::from_seconds(-86_400)),
                ),
            ],
            ..bare(0)
        };
        assert_eq!(
            node.to_string(),
            "({p: point({latitude: -33.5, longitude: 151.25}), \
             v: vecf32([0.5, 0.0 / 0.0, -1.0 / 0.0]), \
             dt: localdatetime({year: 1969, month: 12, day: 31, hour: 23, minute: 59, second: 59}), \
             d: date({year: 2020, month: 1, day: 2}), \
             t: localtime({hour: 1, minute: 2, second: 3}), \
             du: duration({seconds: -86400})})"
        );
    }
}
