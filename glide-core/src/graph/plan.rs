// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! `GRAPH.EXPLAIN` and `GRAPH.PROFILE` replies, parsed into a [`Plan`] and a
//! [`Profile`].
//!
//! Both commands take a query as `GRAPH.QUERY` does, with its parameters;
//! `GRAPH.PROFILE` also takes the server timeout, and runs the query, writes
//! included. They reply with one bulk string per operation, root first, each
//! child under its parent, indented four spaces per level, the same under
//! RESP2 and RESP3 (FalkorDB 6.4.1):
//!
//! ```text
//! Aggregate | Records produced: 1, Execution time: 0.028645 ms
//!     Conditional Traverse | (a)->(b) | Records produced: 1, Execution time: 1.556102 ms
//!         Node By Label Scan | (a:A) | Records produced: 1, Execution time: 0.048365 ms
//! ```
//!
//! # Parsing
//!
//! - The depth is the leading spaces divided by four. The first line is the
//!   root, at depth 0; every other line is deeper, at most one level below
//!   the line before it. Anything else fails the call: FalkorDB never sends
//!   it, and guessing the tree would give a wrong one.
//! - The name is the text before the first ` | `, the arguments the text
//!   after it, `None` without one. The arguments are kept whole, since
//!   FalkorDB prints names without backticks: ``MATCH (`x | y`:A)`` gives
//!   `Node By Label Scan | (x | y:A)`.
//! - A `GRAPH.PROFILE` line ends with ` | Records produced: N, Execution
//!   time: X ms`, taken from the last ` | Records produced: `. A line without
//!   it, or with a count or a time it can't read, fails the call. The count
//!   is decimal digits that fit in a `u64`. The time, in milliseconds, is
//!   parsed as a Rust `f64` (so `1e3` is accepted; FalkorDB prints six
//!   decimals), and NaN, infinite, negative or past `Duration` are refused.
//! - Invalid UTF-8 is replaced with U+FFFD, as in a query's statistics lines.
//!
//! Errors name the line by position, from 1, never its text, which holds the
//! query's labels and names. An explain's error says the server ran nothing.
//!
//! A plan is as deep as its query is nested, up to the server's limit of
//! 10,000 levels, so nothing here recurses: the tree is built, walked,
//! compared, cloned and dropped with explicit stacks, and the bindings get a
//! flat list. Line `d` is indented `4·d` spaces, so the reply grows with the
//! square of the depth: about 200 MB of indentation for 10,000 levels, and
//! the steps keep it.
//!
//! # The bindings' form
//!
//! `GraphExplain` and `GraphProfile` return
//!
//! ```text
//! [GRAPH_REPLY_FORMAT_VERSION, operations, steps]
//! ```
//!
//! - `operations`: the operations depth-first, root first, each
//!   `[parent, name, args]` for `GraphExplain` and `[parent, name, args,
//!   records_produced, execution_time]` for `GraphProfile`. `parent` is the
//!   index of the parent operation in this array, always smaller than the
//!   operation's own, and nil for the root; children follow in the server's
//!   order. `name` is a bulk string, `args` a bulk string or nil,
//!   `records_produced` an integer and `execution_time` a double in
//!   milliseconds. A count past `i64::MAX` fails the call, naming its line.
//! - `steps`: the server's lines, as bulk strings.
//!
//! The form crosses from core to each binding's graph module, which turns it
//! into that language's plan types. It is not a public contract: it can
//! change between releases, with [`GRAPH_REPLY_FORMAT_VERSION`].

use std::fmt;
use std::mem;
use std::time::Duration;

use redis::{RedisResult, Value};

use super::error::{GraphError, GraphResult};
use super::value::GRAPH_REPLY_FORMAT_VERSION;

const INDENT: usize = 4;
const ARGS: &str = " | ";
const RECORDS: &str = " | Records produced: ";
const TIME: &str = ", Execution time: ";
const MS: &str = " ms";

/// One operation of a [`Plan`].
///
/// A plan can be 10,000 levels deep, so cloning, comparing and dropping one
/// walk the tree with a stack instead of recursing, and its `Debug` shows how
/// many children it has rather than the children themselves. Because it
/// implements `Drop`, a field can't be moved out by destructuring: take it
/// with [`std::mem::take`].
#[non_exhaustive]
pub struct Operation {
    /// The operation, such as `Conditional Traverse`.
    pub name: String,
    /// What it works on, such as `(a)->(b)`, as the server wrote it.
    pub args: Option<String>,
    /// The operations it reads from.
    pub children: Vec<Operation>,
}

/// One operation of a [`Profile`]: an [`Operation`] with what it did. As for
/// [`Operation`], clone, compare and drop don't recurse, `Debug` is shallow,
/// and a field is moved out with [`std::mem::take`].
#[non_exhaustive]
pub struct ProfiledOperation {
    /// The operation, such as `Conditional Traverse`.
    pub name: String,
    /// What it works on, such as `(a)->(b)`, as the server wrote it.
    pub args: Option<String>,
    /// The records it produced.
    pub records_produced: u64,
    /// The time it took, as the server measured it.
    pub execution_time: Duration,
    /// The operations it reads from.
    pub children: Vec<ProfiledOperation>,
}

/// The plan `GRAPH.EXPLAIN` gives for a query, which it doesn't run.
#[derive(Clone, PartialEq, Eq)]
pub struct Plan {
    root: Operation,
    steps: Vec<String>,
}

/// What `GRAPH.PROFILE` reports after running a query: its plan, with the
/// records each operation produced and the time it took.
#[derive(Clone, PartialEq, Eq)]
pub struct Profile {
    root: ProfiledOperation,
    steps: Vec<String>,
}

impl Plan {
    /// The first operation, which returns the query's result.
    pub fn root(&self) -> &Operation {
        &self.root
    }

    /// Every operation, depth-first from the root, children in the server's
    /// order.
    pub fn operations(&self) -> impl Iterator<Item = &Operation> {
        depth_first(&self.root)
    }

    /// The server's lines, one per operation, with their indentation.
    pub fn steps(&self) -> &[String] {
        &self.steps
    }

    /// The tree and the lines, moved out, so a caller keeps what it needs
    /// without cloning: a client that wants only the steps drops the tree, and
    /// one that builds its own types moves the names out of it. The root comes
    /// out whole, and its iterative `Drop` runs once, when the caller drops it.
    pub fn into_parts(self) -> (Operation, Vec<String>) {
        // `Plan` has no `Drop`, so it can be taken apart by moving its fields.
        let Plan { root, steps } = self;
        (root, steps)
    }

    /// Parses a `GRAPH.EXPLAIN` reply. Its errors say the server ran nothing.
    pub(crate) fn from_reply(reply: Value) -> GraphResult<Self> {
        let syntax = Syntax {
            command: "GRAPH.EXPLAIN",
            error: GraphError::UndecodablePlan,
            // Never used: every line reads as an operation.
            unreadable: "unreadable",
        };
        let (root, steps) = parse(syntax, reply, |text| {
            let (name, args) = split_name(text);
            Some(Operation {
                name,
                args,
                children: Vec::new(),
            })
        })?;
        Ok(Plan { root, steps })
    }

    /// The bindings' form (module docs).
    #[doc(hidden)]
    pub fn into_value(mut self) -> Value {
        let Ok(operations) = flatten(&mut self.root, |op, parent, _| {
            Ok::<_, std::convert::Infallible>(vec![
                parent,
                bulk(mem::take(&mut op.name)),
                args(op.args.take()),
            ])
        });
        tagged(operations, self.steps)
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
        depth_first(&self.root)
    }

    /// The server's lines, one per operation, with their indentation and
    /// statistics.
    pub fn steps(&self) -> &[String] {
        &self.steps
    }

    /// The tree and the lines, moved out, as [`Plan::into_parts`] gives them.
    pub fn into_parts(self) -> (ProfiledOperation, Vec<String>) {
        // `Profile` has no `Drop`, so it can be taken apart by moving its
        // fields.
        let Profile { root, steps } = self;
        (root, steps)
    }

    /// Parses a `GRAPH.PROFILE` reply.
    pub(crate) fn from_reply(reply: Value) -> GraphResult<Self> {
        let syntax = Syntax {
            command: "GRAPH.PROFILE",
            error: GraphError::Undecodable,
            unreadable: "no statistics it can read",
        };
        let (root, steps) = parse(syntax, reply, |text| {
            let at = text.rfind(RECORDS)?;
            let (records_produced, execution_time) = statistics(&text[at + RECORDS.len()..])?;
            let (name, args) = split_name(&text[..at]);
            Some(ProfiledOperation {
                name,
                args,
                records_produced,
                execution_time,
                children: Vec::new(),
            })
        })?;
        Ok(Profile { root, steps })
    }

    /// The bindings' form (module docs).
    ///
    /// # Errors
    ///
    /// A count past `i64::MAX`, which a binding's integer can't hold, naming
    /// the operation's line.
    #[doc(hidden)]
    pub fn into_value(mut self) -> RedisResult<Value> {
        let operations = flatten(&mut self.root, |op, parent, line| {
            let records = i64::try_from(op.records_produced).map_err(|_| {
                GraphError::Undecodable(format!(
                    "GRAPH.PROFILE: line {line}: records produced past {}",
                    i64::MAX
                ))
            })?;
            Ok::<_, GraphError>(vec![
                parent,
                bulk(mem::take(&mut op.name)),
                args(op.args.take()),
                Value::Int(records),
                Value::Double(op.execution_time.as_nanos() as f64 / 1e6),
            ])
        })?;
        Ok(tagged(operations, self.steps))
    }
}

/// Parses a `GRAPH.EXPLAIN` reply, as the client does: for the shared
/// fixtures' test (`tests/graph_fixtures/plans.json`), which checks the plan
/// and its bindings' form ([`Plan::into_value`]) for every case.
#[doc(hidden)]
pub fn decode_explain_reply(reply: Value) -> RedisResult<Plan> {
    Plan::from_reply(reply).map_err(Into::into)
}

/// Parses a `GRAPH.PROFILE` reply, as the client does: for the shared
/// fixtures' test, as [`decode_explain_reply`].
#[doc(hidden)]
pub fn decode_profile_reply(reply: Value) -> RedisResult<Profile> {
    Profile::from_reply(reply).map_err(Into::into)
}

/// What tells the two replies apart when parsing.
struct Syntax {
    /// The command, which starts every error's detail.
    command: &'static str,
    /// The error a reply that doesn't parse gives.
    error: fn(String) -> GraphError,
    /// The detail for a line the operation parser can't read.
    unreadable: &'static str,
}

/// What the parser, the walks and the drop need from an operation type.
trait Node: Sized {
    fn children(&self) -> &[Self];
    fn children_mut(&mut self) -> &mut Vec<Self>;
    /// A copy of the operation without its children.
    fn without_children(&self) -> Self;
    /// Whether the two operations' own fields (not their children) are equal.
    fn same_fields(&self, other: &Self) -> bool;
}

macro_rules! node {
    ($type:ident { $($field:ident),* }) => {
        impl Node for $type {
            fn children(&self) -> &[Self] {
                &self.children
            }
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
                clone_tree(self)
            }
        }

        /// Compares the subtrees with a stack, so a deep plan can't overflow it.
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

impl fmt::Debug for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Plan").field("steps", &self.steps).finish()
    }
}

impl fmt::Debug for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Profile")
            .field("steps", &self.steps)
            .finish()
    }
}

fn depth_first<T: Node>(root: &T) -> impl Iterator<Item = &T> {
    depth_first_with_depth(root).map(|(op, _)| op)
}

/// [`depth_first`], with each operation's depth, the root's 0.
fn depth_first_with_depth<T: Node>(root: &T) -> impl Iterator<Item = (&T, usize)> {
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
        .all(|(a, b)| a.same_fields(b) && a.children().len() == b.children().len())
}

/// Rebuilds the tree from a depth-first walk, as [`parse`] builds it from the
/// lines.
fn clone_tree<T: Node>(root: &T) -> T {
    let mut path: Vec<T> = Vec::new();
    for (op, depth) in depth_first_with_depth(root) {
        close(&mut path, depth);
        path.push(op.without_children());
    }
    close(&mut path, 1);
    path.pop().expect("the walk starts at the root")
}

/// Builds the tree from the reply's lines, with `operation` reading a line
/// past its indentation (`None` for a line it can't read, which fails with
/// `syntax.unreadable`). Returns the root and the lines.
fn parse<T: Node>(
    syntax: Syntax,
    reply: Value,
    operation: impl Fn(&str) -> Option<T>,
) -> GraphResult<(T, Vec<String>)> {
    let Syntax {
        command,
        error,
        unreadable,
    } = syntax;
    let undecodable = |detail: String| error(format!("{command}: {detail}"));
    let Value::Array(lines) = reply else {
        return Err(undecodable("expected an array of lines".into()));
    };
    let steps = lines
        .into_iter()
        .enumerate()
        .map(|(i, line)| match line {
            Value::BulkString(bytes) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
            _ => Err(undecodable(format!("line {} is not a string", i + 1))),
        })
        .collect::<GraphResult<Vec<_>>>()?;
    // The open path from the root to the last line's operation.
    let mut path: Vec<T> = Vec::new();
    for (i, line) in steps.iter().enumerate() {
        let at = |detail: &str| undecodable(format!("line {}: {detail}", i + 1));
        let indent = line.bytes().take_while(|&b| b == b' ').count();
        if indent % INDENT != 0 {
            return Err(at(
                "indented by a number of spaces that isn't a multiple of 4",
            ));
        }
        let depth = indent / INDENT;
        if i > 0 && depth == 0 {
            return Err(at("a second root operation"));
        }
        if depth > path.len() {
            return Err(at("indented more than one level past the line before it"));
        }
        close(&mut path, depth);
        path.push(operation(&line[indent..]).ok_or_else(|| at(unreadable))?);
    }
    close(&mut path, 1);
    let root = path
        .pop()
        .ok_or_else(|| undecodable("no operations".into()))?;
    Ok((root, steps))
}

/// Pops `path` down to `len` operations, each into its parent's children.
/// Only the root has depth 0, and the path is empty then.
fn close<T: Node>(path: &mut Vec<T>, len: usize) {
    while path.len() > len {
        let op = path.pop().expect("longer than len");
        let parent = path.last_mut().expect("len is 0 only for an empty path");
        parent.children_mut().push(op);
    }
}

fn split_name(text: &str) -> (String, Option<String>) {
    match text.split_once(ARGS) {
        Some((name, args)) => (name.to_string(), Some(args.to_string())),
        None => (text.to_string(), None),
    }
}

/// `N, Execution time: X ms`.
fn statistics(text: &str) -> Option<(u64, Duration)> {
    let (records, time) = text.split_once(TIME)?;
    if records.is_empty() || !records.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms: f64 = time.strip_suffix(MS)?.parse().ok()?;
    // The conversion refuses a negative, NaN, infinite or too large time.
    Some((
        records.parse().ok()?,
        Duration::try_from_secs_f64(ms / 1000.0).ok()?,
    ))
}

/// The operations depth-first, each made by `fields` from the operation, its
/// parent's index (nil for the root) and its line in the reply, from 1 (the
/// walk visits the lines in order). Takes the tree apart as it goes.
fn flatten<T: Node, E>(
    root: &mut T,
    fields: impl Fn(&mut T, Value, usize) -> Result<Vec<Value>, E>,
) -> Result<Vec<Value>, E> {
    let mut out = Vec::new();
    let mut stack = vec![(mem::take(root.children_mut()), out.len())];
    out.push(Value::Array(fields(root, Value::Nil, 1)?));
    // Each entry: the children still to visit, in reverse, and their parent.
    stack[0].0.reverse();
    while let Some((children, parent)) = stack.last_mut() {
        let parent = *parent;
        let Some(mut op) = children.pop() else {
            stack.pop();
            continue;
        };
        let index = out.len();
        out.push(Value::Array(fields(
            &mut op,
            Value::Int(parent as i64),
            index + 1,
        )?));
        let mut grandchildren = mem::take(op.children_mut());
        grandchildren.reverse();
        stack.push((grandchildren, index));
    }
    Ok(out)
}

fn bulk(text: String) -> Value {
    Value::BulkString(text.into_bytes().into())
}

fn args(args: Option<String>) -> Value {
    args.map_or(Value::Nil, bulk)
}

fn tagged(operations: Vec<Value>, steps: Vec<String>) -> Value {
    Value::Array(vec![
        Value::Int(GRAPH_REPLY_FORMAT_VERSION),
        Value::Array(operations),
        Value::Array(steps.into_iter().map(bulk).collect()),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::{ErrorKind, RedisError};
    use rstest::rstest;

    fn reply(lines: &[&str]) -> Value {
        Value::Array(
            lines
                .iter()
                .map(|l| Value::BulkString(l.as_bytes().to_vec().into()))
                .collect(),
        )
    }

    /// The message of a decode error, checked to be a `TypeError`.
    fn undecodable(err: impl Into<RedisError>) -> String {
        let err: RedisError = err.into();
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
        err.to_string()
    }

    fn s(text: &str) -> Value {
        bulk(text.to_string())
    }

    /// The operations of a bindings' form, each as its fields, after checking
    /// the version and the steps.
    fn flat(tagged: Value, steps: &[&str]) -> Vec<Vec<Value>> {
        let Value::Array(mut parts) = tagged else {
            panic!("an array, got {tagged:?}");
        };
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], Value::Int(GRAPH_REPLY_FORMAT_VERSION));
        assert_eq!(parts[2], Value::Array(steps.iter().map(|l| s(l)).collect()));
        let Value::Array(ops) = parts.swap_remove(1) else {
            panic!("operations");
        };
        ops.into_iter()
            .map(|op| match op {
                Value::Array(fields) => fields,
                other => panic!("an operation, got {other:?}"),
            })
            .collect()
    }

    /// FalkorDB 6.4.1: `GRAPH.EXPLAIN g "MATCH (a:A) CALL { WITH a MATCH
    /// (a)-[:R]->(b) RETURN b } RETURN a, b"`.
    const CALL_SUBQUERY: [&str; 7] = [
        "Project",
        "    Apply",
        "        Node By Label Scan | (a:A)",
        "        Project",
        "            Conditional Traverse | (a)->(b)",
        "                Project",
        "                    Argument",
    ];

    /// FalkorDB 6.4.1: `GRAPH.PROFILE g "MATCH (a:A) RETURN a.v AS x UNION
    /// MATCH (b:B) RETURN b.v AS x"`.
    const PROFILED_UNION: [&str; 6] = [
        "Distinct | Records produced: 2, Execution time: 0.006048 ms",
        "    Union | Records produced: 2, Execution time: 0.009122 ms",
        "        Project | Records produced: 1, Execution time: 0.009201 ms",
        "            Node By Label Scan | (a:A) | Records produced: 1, Execution time: 0.038224 ms",
        "        Project | Records produced: 1, Execution time: 1.556102 ms",
        "            Node By Label Scan | (b:B) | Records produced: 1, Execution time: 0.017777 ms",
    ];

    #[test]
    fn an_explain_reply_becomes_its_tree() {
        let plan = Plan::from_reply(reply(&CALL_SUBQUERY)).unwrap();
        assert_eq!(plan.steps(), CALL_SUBQUERY);
        let root = plan.root();
        assert_eq!(
            (root.name.as_str(), root.args.as_deref()),
            ("Project", None)
        );
        assert_eq!(root.children.len(), 1);
        let apply = &root.children[0];
        let names: Vec<_> = apply.children.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["Node By Label Scan", "Project"]);
        let walked: Vec<_> = plan
            .operations()
            .map(|op| (op.name.as_str(), op.args.as_deref()))
            .collect();
        assert_eq!(
            walked,
            [
                ("Project", None),
                ("Apply", None),
                ("Node By Label Scan", Some("(a:A)")),
                ("Project", None),
                ("Conditional Traverse", Some("(a)->(b)")),
                ("Project", None),
                ("Argument", None),
            ]
        );
    }

    #[test]
    fn a_profile_reply_becomes_its_tree_with_statistics() {
        let profile = Profile::from_reply(reply(&PROFILED_UNION)).unwrap();
        assert_eq!(profile.steps(), PROFILED_UNION);
        assert_eq!(profile.root().children[0].children.len(), 2);
        let walked: Vec<_> = profile
            .operations()
            .map(|op| (op.name.as_str(), op.args.as_deref(), op.records_produced))
            .collect();
        assert_eq!(
            walked,
            [
                ("Distinct", None, 2),
                ("Union", None, 2),
                ("Project", None, 1),
                ("Node By Label Scan", Some("(a:A)"), 1),
                ("Project", None, 1),
                ("Node By Label Scan", Some("(b:B)"), 1),
            ]
        );
        assert_eq!(profile.root().execution_time, Duration::from_nanos(6_048));
    }

    #[test]
    fn arguments_are_split_from_the_name_once_and_kept_whole() {
        // FalkorDB 6.4.1, `` MATCH (`x | y`:A) ``, a `CREATE` (its trailing
        // ", " kept), a newline inside a backticked name, and an index.
        let plan = Plan::from_reply(reply(&[
            "Project",
            "    Node By Label Scan | (x | y:A)",
            "    Create | (@anon_0:X), ",
            "    Node By Label Scan | (a\nb:A)",
            "    Create Index | :A([\"v\"])",
        ]))
        .unwrap();
        let args: Vec<_> = plan
            .root()
            .children
            .iter()
            .map(|c| c.args.as_deref())
            .collect();
        assert_eq!(
            args,
            [
                Some("(x | y:A)"),
                Some("(@anon_0:X), "),
                Some("(a\nb:A)"),
                Some(":A([\"v\"])")
            ]
        );
    }

    #[test]
    fn profile_statistics_are_taken_from_the_end_of_the_line() {
        // FalkorDB 6.4.1 for `` MATCH (n:`L | M`) `` and a `CREATE`; then a
        // label that holds the statistics text itself, and a time as `1e3`.
        let profile = Profile::from_reply(reply(&[
            "Project | Records produced: 0, Execution time: 0.001174 ms",
            "    Node By Label Scan | (n:L | M) | Records produced: 0, Execution time: 0.005260 ms",
            "    Create | (@anon_0:W),  | Records produced: 1, Execution time: 0.067686 ms",
            "    Scan | (n:x | Records produced: 9, Execution time: 9 ms) | Records produced: 3, Execution time: 1e3 ms",
        ]))
        .unwrap();
        let children = &profile.root().children;
        assert_eq!(children[0].args.as_deref(), Some("(n:L | M)"));
        assert_eq!(children[1].args.as_deref(), Some("(@anon_0:W), "));
        assert_eq!(
            children[2].args.as_deref(),
            Some("(n:x | Records produced: 9, Execution time: 9 ms)")
        );
        assert_eq!(children[2].records_produced, 3);
        assert_eq!(children[2].execution_time, Duration::from_secs(1));
    }

    #[rstest]
    #[case::no_statistics("Scan | (a:A)")]
    #[case::empty_count("Scan | Records produced: , Execution time: 1.0 ms")]
    #[case::signed_count("Scan | Records produced: +1, Execution time: 1.0 ms")]
    #[case::count_past_u64("Scan | Records produced: 18446744073709551616, Execution time: 1.0 ms")]
    #[case::no_unit("Scan | Records produced: 1, Execution time: 1.0")]
    #[case::negative_time("Scan | Records produced: 1, Execution time: -0.5 ms")]
    #[case::nan_time("Scan | Records produced: 1, Execution time: NaN ms")]
    #[case::infinite_time("Scan | Records produced: 1, Execution time: inf ms")]
    #[case::time_past_duration("Scan | Records produced: 1, Execution time: 1e300 ms")]
    #[case::not_a_number("Scan | Records produced: 1, Execution time: x ms")]
    fn a_profile_line_without_readable_statistics_fails_naming_its_position(#[case] bad: &str) {
        let lines = [
            "Project | Records produced: 1, Execution time: 0.1 ms",
            &format!("    {bad}"),
        ];
        let err = undecodable(Profile::from_reply(reply(&lines)).unwrap_err());
        assert!(
            err.contains("GRAPH.PROFILE: line 2: no statistics it can read"),
            "{err}"
        );
        assert!(err.contains("ran on the server"), "a profile ran: {err}");
        assert!(!err.contains("Scan"), "no line text: {err}");
    }

    #[test]
    fn the_largest_count_and_a_large_time_are_read() {
        let profile = Profile::from_reply(reply(&[
            "P | Records produced: 18446744073709551615, Execution time: 1e15 ms",
        ]))
        .unwrap();
        assert_eq!(profile.root().records_produced, u64::MAX);
        assert_eq!(
            profile.root().execution_time,
            Duration::from_secs(1_000_000_000_000)
        );
    }

    /// An explain's decode error says the server ran nothing.
    #[rstest]
    #[case::not_an_array(Value::Okay, "expected an array of lines")]
    #[case::empty(Value::Array(vec![]), "no operations")]
    #[case::not_a_string(
        Value::Array(vec![s("Project"), Value::Int(1)]),
        "line 2 is not a string"
    )]
    #[case::root_indented_by_two(reply(&["  Project"]), "line 1: indented by a number")]
    #[case::child_indented_by_three(reply(&["Project", "   Scan"]), "line 2: indented by a number")]
    #[case::root_indented(reply(&["    Project"]), "line 1: indented more than one level")]
    #[case::depth_jump(
        reply(&["Project", "    A", "            B"]),
        "line 3: indented more than one level"
    )]
    #[case::second_root(reply(&["Project", "Other"]), "line 2: a second root operation")]
    fn a_reply_that_is_not_a_plan_fails_naming_the_position(
        #[case] value: Value,
        #[case] text: &str,
    ) {
        let err = undecodable(Plan::from_reply(value).unwrap_err());
        assert!(err.contains(&format!("GRAPH.EXPLAIN: {text}")), "{err}");
        assert!(err.contains("which ran nothing"), "{err}");
    }

    #[test]
    fn invalid_utf8_is_replaced() {
        let plan = Plan::from_reply(Value::Array(vec![Value::BulkString(
            b"Scan | (a:\xff)".to_vec().into(),
        )]))
        .unwrap();
        assert_eq!(plan.root().args.as_deref(), Some("(a:\u{fffd})"));
        assert_eq!(plan.steps(), ["Scan | (a:\u{fffd})"]);
    }

    #[test]
    fn plans_and_profiles_clone_and_compare_by_value() {
        let plan = Plan::from_reply(reply(&CALL_SUBQUERY)).unwrap();
        assert!(plan.clone() == plan);
        let mut op = plan.root().clone();
        assert!(op == *plan.root());
        op.children[0].children[1].children[0].args = None;
        assert!(op != *plan.root(), "a deep field differs");
        let mut op = plan.root().clone();
        op.children[0].children.pop();
        assert!(op != *plan.root(), "a child is missing");

        let profile = Profile::from_reply(reply(&PROFILED_UNION)).unwrap();
        assert!(profile.clone() == profile);
        let mut op = profile.root().clone();
        op.children[0].children[1].records_produced += 1;
        assert!(op != *profile.root(), "a count differs");
        let mut op = profile.root().clone();
        op.children[0].children[1].execution_time += Duration::from_nanos(1);
        assert!(op != *profile.root(), "a time differs");
    }

    /// The parts are the plan's or the profile's own tree and lines, moved,
    /// not copies: each name keeps its buffer.
    #[test]
    fn into_parts_moves_the_tree_and_the_lines_out() {
        let plan = Plan::from_reply(reply(&CALL_SUBQUERY)).unwrap();
        let expected = plan.clone();
        let names: Vec<*const u8> = plan.operations().map(|op| op.name.as_ptr()).collect();
        let lines: Vec<*const u8> = plan.steps().iter().map(|l| l.as_ptr()).collect();
        let (root, steps) = plan.into_parts();
        assert!(root == *expected.root());
        assert_eq!(steps, expected.steps());
        let moved: Vec<*const u8> = depth_first(&root).map(|op| op.name.as_ptr()).collect();
        assert_eq!(moved, names, "the names were copied");
        let moved: Vec<*const u8> = steps.iter().map(|l| l.as_ptr()).collect();
        assert_eq!(moved, lines, "the lines were copied");

        let profile = Profile::from_reply(reply(&PROFILED_UNION)).unwrap();
        let expected = profile.clone();
        let names: Vec<*const u8> = profile.operations().map(|op| op.name.as_ptr()).collect();
        let lines: Vec<*const u8> = profile.steps().iter().map(|l| l.as_ptr()).collect();
        let (root, steps) = profile.into_parts();
        assert!(root == *expected.root());
        assert_eq!(steps, expected.steps());
        let moved: Vec<*const u8> = depth_first(&root).map(|op| op.name.as_ptr()).collect();
        assert_eq!(moved, names, "the profile's names were copied");
        let moved: Vec<*const u8> = steps.iter().map(|l| l.as_ptr()).collect();
        assert_eq!(moved, lines, "the profile's lines were copied");
    }

    #[test]
    fn debug_shows_the_child_count_not_the_children() {
        let plan = Plan::from_reply(reply(&CALL_SUBQUERY)).unwrap();
        let shown = format!("{:?}", plan.root());
        assert_eq!(
            shown,
            "Operation { name: \"Project\", args: None, children: 1 }"
        );
        let profile = Profile::from_reply(reply(&PROFILED_UNION)).unwrap();
        let shown = format!("{:?}", profile.root().children[0]);
        assert!(
            shown.contains("children: 2") && !shown.contains("Project"),
            "{shown}"
        );
    }

    /// Parsing, walking, cloning, comparing, taking apart, flattening and
    /// dropping a deep plan uses no recursion: on a 64 KiB stack, a
    /// recursive drop overflows at a few hundred levels. Line d is indented
    /// 4·d spaces, so the input grows with the square of the depth: 2,000
    /// levels is about 8 MB per copy, and the test holds about five copies
    /// (40 MB); the deep profile it then takes apart takes the place of
    /// the dropped copy.
    #[test]
    fn a_deep_plan_is_handled_without_recursion() {
        const DEPTH: usize = 2_000;
        let worker = std::thread::Builder::new().stack_size(64 * 1024);
        worker
            .spawn(|| {
                let value = Value::Array(
                    (0..DEPTH)
                        .map(|d| s(&format!("{}Project", " ".repeat(d * INDENT))))
                        .collect(),
                );
                let plan = Plan::from_reply(value).unwrap();
                assert_eq!(plan.operations().count(), DEPTH);
                let copy = plan.clone();
                assert!(copy == plan);
                // The root moved out of a plan drops once, without recursing.
                let (root, steps) = copy.into_parts();
                assert_eq!(depth_first(&root).count(), DEPTH);
                drop(steps);
                drop(root);
                let profile = Profile::from_reply(Value::Array(
                    (0..DEPTH)
                        .map(|d| {
                            let stats = "Records produced: 1, Execution time: 0.001 ms";
                            s(&format!("{}P | {stats}", " ".repeat(d * INDENT)))
                        })
                        .collect(),
                ))
                .unwrap();
                let (root, steps) = profile.into_parts();
                assert_eq!(depth_first(&root).count(), DEPTH);
                drop(steps);
                drop(root);
                let ops = {
                    let Value::Array(mut parts) = plan.into_value() else {
                        panic!("an array");
                    };
                    parts.swap_remove(1)
                };
                let Value::Array(ops) = ops else {
                    panic!("operations");
                };
                assert_eq!(ops.len(), DEPTH);
                assert_eq!(
                    ops[DEPTH - 1],
                    Value::Array(vec![Value::Int(DEPTH as i64 - 2), s("Project"), Value::Nil])
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[rstest]
    #[case::explain(true)]
    #[case::profile(false)]
    fn the_bindings_form_lists_operations_with_their_parent(#[case] explain: bool) {
        if explain {
            let ops = flat(
                Plan::from_reply(reply(&CALL_SUBQUERY))
                    .unwrap()
                    .into_value(),
                &CALL_SUBQUERY,
            );
            let expected: Vec<Vec<Value>> = [
                (Value::Nil, "Project", Value::Nil),
                (Value::Int(0), "Apply", Value::Nil),
                (Value::Int(1), "Node By Label Scan", s("(a:A)")),
                (Value::Int(1), "Project", Value::Nil),
                (Value::Int(3), "Conditional Traverse", s("(a)->(b)")),
                (Value::Int(4), "Project", Value::Nil),
                (Value::Int(5), "Argument", Value::Nil),
            ]
            .into_iter()
            .map(|(parent, name, args)| vec![parent, s(name), args])
            .collect();
            assert_eq!(ops, expected);
        } else {
            let tagged = Profile::from_reply(reply(&PROFILED_UNION))
                .unwrap()
                .into_value()
                .unwrap();
            let ops = flat(tagged, &PROFILED_UNION);
            let int = |n| Value::Int(n);
            let expected: Vec<Vec<Value>> = [
                (Value::Nil, "Distinct", Value::Nil, 2, 0.006048),
                (int(0), "Union", Value::Nil, 2, 0.009122),
                (int(1), "Project", Value::Nil, 1, 0.009201),
                (int(2), "Node By Label Scan", s("(a:A)"), 1, 0.038224),
                (int(1), "Project", Value::Nil, 1, 1.556102),
                (int(4), "Node By Label Scan", s("(b:B)"), 1, 0.017777),
            ]
            .into_iter()
            .map(|(parent, name, args, records, ms)| {
                vec![parent, s(name), args, int(records), Value::Double(ms)]
            })
            .collect();
            // Exact: the time keeps the server's six decimals.
            assert_eq!(ops, expected);
        }
    }

    #[test]
    fn the_bindings_form_keeps_the_roots_children_in_order() {
        let lines = ["Root", "    A", "    B"];
        let ops = flat(
            Plan::from_reply(reply(&lines)).unwrap().into_value(),
            &lines,
        );
        let expected: Vec<Vec<Value>> = [
            (Value::Nil, "Root"),
            (Value::Int(0), "A"),
            (Value::Int(0), "B"),
        ]
        .into_iter()
        .map(|(parent, name)| vec![parent, s(name), Value::Nil])
        .collect();
        assert_eq!(ops, expected);
    }

    #[test]
    fn a_count_past_i64_fails_the_bindings_form_naming_its_line() {
        let profile = Profile::from_reply(reply(&[
            "P | Records produced: 1, Execution time: 0 ms",
            "    Q | Records produced: 9223372036854775808, Execution time: 0 ms",
        ]))
        .unwrap();
        let err = undecodable(profile.into_value().unwrap_err());
        assert!(
            err.contains("GRAPH.PROFILE: line 2: records produced past 9223372036854775807"),
            "{err}"
        );
    }
}
