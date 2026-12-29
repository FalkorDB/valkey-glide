// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! [`Plan`] and [`Profile`], from [`GraphCommands::graph_explain`] and
//! [`GraphCommands::graph_profile`]: glide-core parses the server's lines
//! into a tree, and this module gives it this crate's types.
//!
//! A plan is as deep as its query is nested, up to FalkorDB's limit of
//! 10,000 levels, so nothing here recurses: converting, walking, cloning,
//! comparing and dropping a tree use an explicit stack.
//!
//! [`GraphCommands::graph_explain`]: super::GraphCommands::graph_explain
//! [`GraphCommands::graph_profile`]: super::GraphCommands::graph_profile

use super::{GraphClient, GraphRequest};
use crate::ValkeyResult;
use crate::error::GlideError;
use glide_core::graph as core_graph;
use std::fmt;
use std::mem;
use std::time::Duration;

/// One operation of a [`Plan`], such as `Conditional Traverse | (a)->(b)`.
/// It is `glide::commands::graph::Operation`, not re-exported at the crate
/// root.
///
/// A plan can be 10,000 levels deep, so cloning, comparing and dropping an
/// operation walk its subtree with a stack instead of recursing, and its
/// `Debug` shows how many children it has rather than the children. Because
/// it implements `Drop`, a field can't be moved out by destructuring: take it
/// with [`std::mem::take`].
#[non_exhaustive]
pub struct Operation {
    /// The operation, such as `Conditional Traverse`.
    pub name: String,
    /// What it works on, such as `(a)->(b)`, as the server wrote it, `None`
    /// without one. It is kept whole: FalkorDB writes names without
    /// backticks, so a `|` in it can belong to a name.
    pub args: Option<String>,
    /// The operations it reads from, in the server's order.
    pub children: Vec<Operation>,
}

/// One operation of a [`Profile`]: an [`Operation`] with what it did. It is
/// `glide::commands::graph::ProfiledOperation`, not re-exported at the crate
/// root. As for [`Operation`], clone, compare and drop don't recurse, `Debug`
/// is shallow, and a field is moved out with [`std::mem::take`].
#[non_exhaustive]
pub struct ProfiledOperation {
    /// The operation, such as `Conditional Traverse`.
    pub name: String,
    /// What it works on, such as `(a)->(b)`, as the server wrote it.
    pub args: Option<String>,
    /// The records it produced.
    pub records_produced: u64,
    /// The time it took, as the server measured it (FalkorDB writes
    /// milliseconds with six decimals).
    pub execution_time: Duration,
    /// The operations it reads from, in the server's order.
    pub children: Vec<ProfiledOperation>,
}

/// The plan `GRAPH.EXPLAIN` gives for a query, which it doesn't run.
///
/// ```rust,no_run
/// use glide::{ExplainOptions, GraphCommands, params};
/// # async fn demo(client: glide::GlideClient) -> glide::ValkeyResult<()> {
/// let plan = client
///     .graph_explain(
///         "social",
///         "MATCH (p:Person {name: $name})-[:KNOWS]->(f) RETURN f",
///         ExplainOptions::default().params(params! { "name" => "Alice" }),
///     )
///     .await?;
/// for step in plan.steps() {
///     println!("{step}"); // the server's lines, indented
/// }
/// let scans = plan.operations().filter(|op| op.name == "Node By Label Scan");
/// # let _ = scans;
/// # Ok(()) }
/// ```
///
/// Two plans are equal when their trees and their lines are.
#[derive(Clone, PartialEq, Eq)]
pub struct Plan {
    root: Operation,
    steps: Vec<String>,
}

/// What `GRAPH.PROFILE` reports after running a query: its plan, with the
/// records each operation produced and the time it took.
///
/// ```rust,no_run
/// use glide::{GraphCommands, GraphQueryOptions};
/// # async fn demo(client: glide::GlideClient) -> glide::ValkeyResult<()> {
/// let profile = client
///     .graph_profile(
///         "social",
///         "MATCH (p:Person) RETURN count(p)",
///         GraphQueryOptions::default(),
///     )
///     .await?;
/// let slowest = profile.operations().max_by_key(|op| op.execution_time);
/// # let _ = slowest;
/// # Ok(()) }
/// ```
///
/// Two profiles are equal when their trees, statistics included, and their
/// lines are.
#[derive(Clone, PartialEq, Eq)]
pub struct Profile {
    root: ProfiledOperation,
    steps: Vec<String>,
}

impl GraphClient {
    /// Sends an explain to glide-core's `Client::send_graph_explain` and
    /// converts the plan.
    pub(crate) async fn explain(mut self, request: GraphRequest) -> ValkeyResult<Plan> {
        let plan = self
            .0
            .send_graph_explain(&request.into_query(), None)
            .await
            .map_err(GlideError::from_redis_error)?;
        Ok(Plan::from_core(plan))
    }

    /// Sends a profile to glide-core's `Client::send_graph_profile` and
    /// converts the profile.
    pub(crate) async fn profile(mut self, request: GraphRequest) -> ValkeyResult<Profile> {
        let profile = self
            .0
            .send_graph_profile(&request.into_query(), None)
            .await
            .map_err(GlideError::from_redis_error)?;
        Ok(Profile::from_core(profile))
    }
}

impl Plan {
    /// The first operation, which returns the query's result.
    pub fn root(&self) -> &Operation {
        &self.root
    }

    /// Every operation, depth-first from the root, children in the server's
    /// order.
    pub fn operations(&self) -> impl Iterator<Item = &Operation> {
        depth_first(&self.root).map(|(op, _)| op)
    }

    /// The server's lines, one per operation, with their indentation.
    pub fn steps(&self) -> &[String] {
        &self.steps
    }

    /// glide-core's plan, taken apart: its names, arguments and lines are
    /// moved, not copied.
    pub(crate) fn from_core(core: core_graph::Plan) -> Self {
        let (root, steps) = core.into_parts();
        let root = convert(
            root,
            |op| mem::take(&mut op.children),
            |op| Operation {
                name: mem::take(&mut op.name),
                args: op.args.take(),
                children: Vec::new(),
            },
        );
        Plan { root, steps }
    }
}

impl Profile {
    /// The first operation, which returns the query's result.
    pub fn root(&self) -> &ProfiledOperation {
        &self.root
    }

    /// Every operation, depth-first from the root, children in the server's
    /// order.
    pub fn operations(&self) -> impl Iterator<Item = &ProfiledOperation> {
        depth_first(&self.root).map(|(op, _)| op)
    }

    /// The server's lines, one per operation, with their indentation and
    /// statistics.
    pub fn steps(&self) -> &[String] {
        &self.steps
    }

    /// As [`Plan::from_core`].
    pub(crate) fn from_core(core: core_graph::Profile) -> Self {
        let (root, steps) = core.into_parts();
        let root = convert(
            root,
            |op| mem::take(&mut op.children),
            |op| ProfiledOperation {
                name: mem::take(&mut op.name),
                args: op.args.take(),
                records_produced: op.records_produced,
                execution_time: op.execution_time,
                children: Vec::new(),
            },
        );
        Profile { root, steps }
    }
}

/// Shallow: the number of steps and the root's own `Debug`, not the lines,
/// which hold about 200 MB of indentation at 10,000 levels.
impl fmt::Debug for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Plan")
            .field("steps", &self.steps().len())
            .field("root", &self.root)
            .finish()
    }
}

/// As for [`Plan`].
impl fmt::Debug for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Profile")
            .field("steps", &self.steps().len())
            .field("root", &self.root)
            .finish()
    }
}

/// The server's lines, one per line: the tree, indented four spaces per
/// level.
impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_lines(f, self.steps())
    }
}

/// As for [`Plan`], with each operation's statistics.
impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_lines(f, self.steps())
    }
}

fn write_lines(f: &mut fmt::Formatter<'_>, lines: &[String]) -> fmt::Result {
    for (i, line) in lines.iter().enumerate() {
        if i > 0 {
            f.write_str("\n")?;
        }
        f.write_str(line)?;
    }
    Ok(())
}

/// A tree the walks below can read.
trait Tree {
    fn children(&self) -> &[Self]
    where
        Self: Sized;
}

/// What the rebuild, the comparison and the drop need from this crate's
/// operations.
trait Node: Tree + Sized {
    fn children_mut(&mut self) -> &mut Vec<Self>;
    /// A copy of the operation without its children.
    fn without_children(&self) -> Self;
    /// Whether the two operations' own fields (not their children) are equal.
    fn same_fields(&self, other: &Self) -> bool;
}

macro_rules! node {
    ($type:ident { $($field:ident),* }) => {
        impl Tree for $type {
            fn children(&self) -> &[Self] {
                &self.children
            }
        }

        impl Node for $type {
            fn children_mut(&mut self) -> &mut Vec<Self> {
                &mut self.children
            }
            fn without_children(&self) -> Self {
                $type { $($field: self.$field.clone(),)* children: Vec::new() }
            }
            fn same_fields(&self, other: &Self) -> bool {
                true $(&& self.$field == other.$field)*
            }
        }

        /// Clones the subtree with a stack, so a deep plan can't overflow it.
        impl Clone for $type {
            fn clone(&self) -> Self {
                rebuild(self, Node::without_children)
            }
        }

        /// Compares the subtrees with a stack, so a deep plan can't overflow
        /// it.
        impl PartialEq for $type {
            fn eq(&self, other: &Self) -> bool {
                same_tree(self, other)
            }
        }

        impl Eq for $type {}

        /// Drops the subtree with a stack, so a deep plan can't overflow it.
        impl Drop for $type {
            fn drop(&mut self) {
                let mut stack = mem::take(&mut self.children);
                while let Some(mut op) = stack.pop() {
                    stack.append(&mut op.children);
                }
            }
        }
    };
}
node!(Operation { name, args });
node!(ProfiledOperation {
    name,
    args,
    records_produced,
    execution_time
});

impl fmt::Debug for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Operation")
            .field("name", &self.name)
            .field("args", &self.args)
            .field("children", &self.children.len())
            .finish()
    }
}

impl fmt::Debug for ProfiledOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProfiledOperation")
            .field("name", &self.name)
            .field("args", &self.args)
            .field("records_produced", &self.records_produced)
            .field("execution_time", &self.execution_time)
            .field("children", &self.children.len())
            .finish()
    }
}

/// The subtree depth-first from `root`, each operation with its depth, the
/// root's 0.
fn depth_first<T: Tree>(root: &T) -> impl Iterator<Item = (&T, usize)> {
    let mut stack = vec![(root, 0)];
    std::iter::from_fn(move || {
        let (op, depth) = stack.pop()?;
        stack.extend(op.children().iter().rev().map(|child| (child, depth + 1)));
        Some((op, depth))
    })
}

/// Two trees are equal when, walked together, every pair of operations has
/// the same fields and the same number of children: the shapes then match,
/// so the walks end together.
fn same_tree<T: Node>(a: &T, b: &T) -> bool {
    depth_first(a)
        .zip(depth_first(b))
        .all(|((a, _), (b, _))| a.same_fields(b) && a.children().len() == b.children().len())
}

/// Takes glide-core's tree apart into a tree of `T`s, depth-first with a
/// stack: `children` takes an operation's children, `node` makes its `T`
/// (moving its fields out), and `path` collects the `T`s as [`rebuild`]
/// does.
fn convert<S, T: Node>(
    mut root: S,
    children: impl Fn(&mut S) -> Vec<S>,
    node: impl Fn(&mut S) -> T,
) -> T {
    let mut path = vec![node(&mut root)];
    // Each entry: the children still to visit, in reverse, and their depth.
    let mut stack = vec![(reversed(children(&mut root)), 1)];
    while let Some((pending, depth)) = stack.last_mut() {
        let depth = *depth;
        let Some(mut op) = pending.pop() else {
            stack.pop();
            continue;
        };
        close(&mut path, depth);
        path.push(node(&mut op));
        stack.push((reversed(children(&mut op)), depth + 1));
    }
    close(&mut path, 1);
    path.pop().expect("the root is first")
}

fn reversed<S>(mut items: Vec<S>) -> Vec<S> {
    items.reverse();
    items
}

/// Builds a tree of `T`s with `root`'s shape, `node` making each operation
/// without its children. `path` holds the operations from the root to the
/// one last made, each still collecting its children: an operation at depth
/// `d` first closes the deeper ones into their parents.
fn rebuild<T: Node>(root: &T, node: impl Fn(&T) -> T) -> T {
    let mut path: Vec<T> = Vec::new();
    for (op, depth) in depth_first(root) {
        close(&mut path, depth);
        path.push(node(op));
    }
    close(&mut path, 1);
    path.pop().expect("the walk starts at the root")
}

/// Moves each operation of `path` past its first `depth` into its parent's
/// children.
fn close<T: Node>(path: &mut Vec<T>, depth: usize) {
    while path.len() > depth {
        let op = path.pop().expect("longer than depth");
        path.last_mut()
            .expect("depth is at least 1 here")
            .children_mut()
            .push(op);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(name: &str, args: Option<&str>, children: Vec<Operation>) -> Operation {
        Operation {
            name: name.to_string(),
            args: args.map(str::to_string),
            children,
        }
    }

    fn profiled(name: &str, records: u64, children: Vec<ProfiledOperation>) -> ProfiledOperation {
        ProfiledOperation {
            name: name.to_string(),
            args: None,
            records_produced: records,
            execution_time: Duration::from_micros(500),
            children,
        }
    }

    /// `Results` over a `Project` with two scans: three levels, siblings in
    /// order.
    fn sample() -> Operation {
        op(
            "Results",
            None,
            vec![op(
                "Project",
                None,
                vec![
                    op("Node By Label Scan", Some("(a:A)"), vec![]),
                    op("Node By Label Scan", Some("(b | c:B)"), vec![]),
                ],
            )],
        )
    }

    /// A chain `depth` operations deep, built and taken apart without
    /// recursion.
    fn chain(depth: usize) -> Operation {
        let mut op = op("Leaf", None, vec![]);
        for _ in 1..depth {
            op = Operation {
                name: "Apply".to_string(),
                args: None,
                children: vec![op],
            };
        }
        op
    }

    /// A server reply: one bulk string per line.
    fn reply(lines: &[String]) -> redis::Value {
        redis::Value::Array(
            lines
                .iter()
                .map(|l| redis::Value::BulkString(l.as_bytes().to_vec().into()))
                .collect(),
        )
    }

    fn lines(text: &[&str]) -> Vec<String> {
        text.iter().map(|l| l.to_string()).collect()
    }

    /// A core plan, parsed by glide-core's hidden `decode_explain_reply`:
    /// the only way to build one outside glide-core.
    fn core_plan(text: &[&str]) -> core_graph::Plan {
        core_graph::decode_explain_reply(reply(&lines(text))).unwrap()
    }

    const SAMPLE_LINES: [&str; 4] = [
        "Project",
        "    Cartesian Product",
        "        Node By Label Scan | (a:P)",
        "        Node By Label Scan | (b | c:P)",
    ];

    /// glide-core's plan converts with its tree, its siblings' order, its
    /// arguments and its lines.
    #[test]
    fn a_core_plan_converts_with_its_tree_and_lines() {
        let plan = Plan::from_core(core_plan(&SAMPLE_LINES));
        let ops: Vec<(&str, Option<&str>, usize)> = plan
            .operations()
            .map(|op| (op.name.as_str(), op.args.as_deref(), op.children.len()))
            .collect();
        assert_eq!(
            ops,
            [
                ("Project", None, 1),
                ("Cartesian Product", None, 2),
                ("Node By Label Scan", Some("(a:P)"), 0),
                ("Node By Label Scan", Some("(b | c:P)"), 0),
            ]
        );
        assert_eq!(plan.steps(), SAMPLE_LINES);
    }

    /// A core profile converts with each operation's statistics.
    #[test]
    fn a_core_profile_converts_with_its_statistics() {
        let text = lines(&[
            "Project | Records produced: 2, Execution time: 0.500000 ms",
            "    Node By Label Scan | (a:P) | Records produced: 3, Execution time: 1.250000 ms",
        ]);
        let profile = Profile::from_core(core_graph::decode_profile_reply(reply(&text)).unwrap());
        let scan = &profile.root().children[0];
        assert_eq!(
            (
                scan.name.as_str(),
                scan.args.as_deref(),
                scan.records_produced
            ),
            ("Node By Label Scan", Some("(a:P)"), 3)
        );
        assert_eq!(scan.execution_time, Duration::from_micros(1250));
        assert_eq!(profile.root().records_produced, 2);
        assert_eq!(profile.steps(), text);
    }

    /// A 2,000-level core plan converts on a 256 KiB stack: one frame per
    /// level would overflow it. Its lines hold about 2·d² = 8 MB of
    /// indentation.
    #[test]
    fn a_deep_core_plan_converts_without_recursion() {
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let text: Vec<String> = (0..2_000)
                    .map(|d| format!("{}Apply", " ".repeat(4 * d)))
                    .collect();
                let core = core_graph::decode_explain_reply(reply(&text)).unwrap();
                let plan = Plan::from_core(core);
                assert_eq!(plan.operations().count(), 2_000);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Two plans with the same tree differ when their lines do.
    #[test]
    fn plans_differ_in_their_steps() {
        let plan = Plan {
            root: sample(),
            steps: lines(&SAMPLE_LINES),
        };
        assert_eq!(plan, plan.clone());
        let other = Plan {
            root: sample(),
            steps: lines(&["x"; 4]),
        };
        assert_ne!(plan, other);
    }

    /// Two profiles with the same tree differ when their lines do.
    #[test]
    fn profiles_differ_in_their_steps() {
        let root = || profiled("Results", 1, vec![profiled("Scan", 2, vec![])]);
        let profile = Profile {
            root: root(),
            steps: lines(&["a", "    b"]),
        };
        assert_eq!(profile, profile.clone());
        let other = Profile {
            root: root(),
            steps: lines(&["a", "    c"]),
        };
        assert_ne!(profile, other);
    }

    /// `Display` gives the lines; `Debug` the step count and the root's
    /// shallow `Debug`.
    #[test]
    fn a_plan_displays_its_lines_and_debugs_shallowly() {
        let plan = Plan::from_core(core_plan(&SAMPLE_LINES));
        assert_eq!(plan.to_string(), SAMPLE_LINES.join("\n"));
        assert_eq!(
            format!("{plan:?}"),
            r#"Plan { steps: 4, root: Operation { name: "Project", args: None, children: 1 } }"#
        );
    }

    /// A clone keeps every field, the children's order and the shape.
    #[test]
    fn a_clone_keeps_the_tree() {
        let tree = sample();
        let copy = tree.clone();
        let names = |root: &Operation| -> Vec<(String, Option<String>, usize, usize)> {
            depth_first(root)
                .map(|(o, d)| (o.name.clone(), o.args.clone(), o.children.len(), d))
                .collect()
        };
        assert_eq!(names(&copy), names(&tree));
        assert_eq!(
            names(&tree)[3],
            (
                "Node By Label Scan".to_string(),
                Some("(b | c:B)".to_string()),
                0,
                2
            )
        );
    }

    /// Equality looks at every field, the children's order and the shape.
    #[test]
    fn trees_differ_in_a_field_an_order_or_a_shape() {
        let base = sample();
        let mut args = sample();
        args.children[0].children[1].args = None;
        let mut order = sample();
        order.children[0].children.swap(0, 1);
        let mut shape = sample();
        let leaf = shape.children[0].children.pop().unwrap();
        shape.children[0].children[0].children.push(leaf);
        for other in [args, order, shape] {
            assert_ne!(base, other);
        }
        assert_eq!(base, sample());
    }

    /// Profiled operations also differ in their statistics.
    #[test]
    fn profiled_operations_differ_in_their_records() {
        let mut records = profiled("Results", 1, vec![profiled("Scan", 2, vec![])]);
        assert_eq!(records, records.clone());
        let before = records.clone();
        records.children[0].records_produced = 3;
        assert_ne!(records, before);
    }

    /// `Debug` shows an operation's child count, not its children.
    #[test]
    fn debug_is_shallow() {
        let text = format!("{:?}", sample());
        assert_eq!(
            text,
            r#"Operation { name: "Results", args: None, children: 1 }"#
        );
    }

    /// Runs `check` on a chain at FalkorDB's 10,000-level limit, on a
    /// 256 KiB stack that one stack frame per level would overflow; the
    /// chain is also dropped there. About 1 MB of operations.
    fn on_a_small_stack(check: fn(Operation)) {
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || check(chain(10_000)))
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn a_deep_tree_clones_without_recursion() {
        on_a_small_stack(|deep| {
            let copy = deep.clone();
            assert_eq!(copy.children.len(), 1);
        });
    }

    #[test]
    fn a_deep_tree_compares_without_recursion() {
        on_a_small_stack(|deep| {
            assert!(deep == chain(10_000));
            // The same shape, the deepest operation renamed.
            let mut other = op("Other", None, vec![]);
            for _ in 1..10_000 {
                other = op("Apply", None, vec![other]);
            }
            assert!(deep != other);
        });
    }

    #[test]
    fn a_deep_tree_walks_without_recursion() {
        on_a_small_stack(|deep| {
            assert_eq!(depth_first(&deep).count(), 10_000);
            assert_eq!(depth_first(&deep).last().unwrap().1, 9_999);
        });
    }

    #[test]
    fn a_deep_tree_shows_without_recursion() {
        on_a_small_stack(|deep| {
            assert!(format!("{deep:?}").ends_with("children: 1 }"));
        });
    }
}
