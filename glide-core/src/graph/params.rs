// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Query parameters: their values, the token form the bindings send them in,
//! and the `CYPHER name=value …` prefix FalkorDB reads them from.
//!
//! # The token form
//!
//! After the graph name and the query, a binding's typed query carries
//!
//! ```text
//! [TIMEOUT <ms>] [PARAM <name> <value>]…
//! value := N | B 0|1 | I <i64> | D <f64> | S <UTF-8> | L <n> <value>… | M <n> (<key> <value>)…
//! ```
//!
//! one token per argument, so the bindings escape nothing. The form is
//! internal between the graph modules and core, and can change between
//! releases.
//!
//! # The prefix
//!
//! FalkorDB reads parameters from a `CYPHER name=value …` prefix of the query,
//! so each value is written as a Cypher literal, by [`GraphParams`] alone:
//! strings in double quotes with `\`, `"` and NUL escaped, doubles in a form
//! that always has a `.` or an exponent (so `1.0` stays a double), names in
//! backticks. Names can't hold a backtick, which Cypher can't escape.

use std::collections::HashSet;
use std::io::Write as _;
use std::num::NonZeroU64;

use redis::{RedisError, RedisResult};

use super::error::{GraphError, GraphResult};

/// The deepest list or map nesting a parameter may have: an input bound, so a
/// bad token list can't recurse without end. It isn't the reply parser's
/// limit, which a value nested past about 49 levels already exceeds.
const MAX_DEPTH: usize = 100;

/// The most entries a list or map reserves before it is filled, so a wrong
/// count in a token list can't reserve a large buffer up front.
const INITIAL_CAPACITY: usize = 64;

/// One query parameter value.
///
/// `S` is the string type: `String` for callers. Core parses a binding's
/// tokens into `GraphParam<&str>`, borrowing the command's arguments, so a
/// large string parameter isn't copied before the prefix is written.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum GraphParam<S = String> {
    /// Cypher `null`.
    Null,
    /// A boolean.
    Boolean(bool),
    /// A 64-bit integer.
    Integer(i64),
    /// A double; NaN and infinity are refused, as Cypher has no literal for
    /// them.
    Double(f64),
    /// A string.
    String(S),
    /// A list; each item keeps its own type.
    List(Vec<GraphParam<S>>),
    /// A map, written in this order; its keys must be distinct.
    Map(Vec<(S, GraphParam<S>)>),
}

/// A query's parameters, checked when built: distinct, valid names and values
/// Cypher can write. Its field is private; this doesn't compile:
///
/// ```compile_fail
/// let p = glide_core::graph::GraphParams(Vec::new());
/// ```
#[derive(Clone, Default, PartialEq)]
pub struct GraphParams<S = String>(Vec<(S, GraphParam<S>)>);

/// Names only: values are hidden, as in error messages.
impl<S: std::fmt::Debug> std::fmt::Debug for GraphParams<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.0.iter().map(|(name, _)| (name, format_args!("?"))))
            .finish()
    }
}

impl GraphParams {
    /// Parameters named `params`, in this order.
    ///
    /// # Errors
    ///
    /// `ClientError` for an empty name, a name or map key with a backtick or
    /// a NUL byte, a name or map key that appears twice, a NaN or infinite
    /// double, or a list or map nested more than 100 levels. The error gives
    /// the parameter's position, never its name or value.
    pub fn new(params: Vec<(String, GraphParam)>) -> RedisResult<Self> {
        if let Err(err) = check(&params) {
            drop_iteratively(params);
            return Err(err.into());
        }
        Ok(GraphParams(params))
    }
}

/// Frees refused parameters with a loop. Dropping them as usual takes a call
/// per level, so a value nested deeper than the thread's stack allows (which
/// `check` refuses past 100 levels) would overflow it while being freed.
/// Accepted parameters are at most 100 levels deep and drop as usual.
fn drop_iteratively<S>(params: Vec<(S, GraphParam<S>)>) {
    let mut pending: Vec<GraphParam<S>> = params.into_iter().map(|(_, value)| value).collect();
    while let Some(value) = pending.pop() {
        match value {
            GraphParam::List(items) => pending.extend(items),
            GraphParam::Map(entries) => pending.extend(entries.into_iter().map(|(_, value)| value)),
            _ => {}
        }
    }
}

impl<S: AsRef<str>> GraphParams<S> {
    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The prefix's length, to size the query's buffer once.
    pub(crate) fn prefix_len_hint(&self) -> usize {
        if self.0.is_empty() {
            return 0;
        }
        // Each entry is `` `name`=value `` and a space.
        self.0
            .iter()
            .map(|(name, value)| name.as_ref().len() + 4 + value_len_hint(value))
            .sum::<usize>()
            + "CYPHER ".len()
    }

    /// Writes `CYPHER name=value … ` (with a trailing space), or nothing when
    /// there are no parameters.
    pub(crate) fn write_prefix(&self, out: &mut Vec<u8>) {
        if self.0.is_empty() {
            return;
        }
        out.extend_from_slice(b"CYPHER ");
        for (name, value) in &self.0 {
            write_name(name.as_ref(), out);
            out.push(b'=');
            write_value(value, out);
            out.push(b' ');
        }
    }
}

fn invalid(detail: String) -> GraphError {
    GraphError::Invalid(detail)
}

/// The checks every parameter list passes, however it was built.
fn check<S: AsRef<str>>(params: &[(S, GraphParam<S>)]) -> GraphResult<()> {
    for (i, (name, value)) in params.iter().enumerate() {
        let at = |m: &str| invalid(format!("parameter {}: {m}", i + 1));
        check_name(name.as_ref()).map_err(&at)?;
        check_value(value, 0).map_err(&at)?;
    }
    if has_duplicate(params) {
        return Err(invalid("two parameters have the same name".to_string()));
    }
    Ok(())
}

fn check_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        Err("a name can't be empty")
    } else if name.contains('`') {
        Err("a name can't contain a backtick")
    } else if name.contains('\0') {
        Err("a name can't contain a NUL byte")
    } else {
        Ok(())
    }
}

fn check_value<S: AsRef<str>>(value: &GraphParam<S>, depth: usize) -> Result<(), &'static str> {
    match value {
        GraphParam::Double(d) if !d.is_finite() => {
            Err("a double must be finite: Cypher has no literal for NaN or infinity")
        }
        // FalkorDB fails to parse a subnormal literal, with an error that names
        // the parameter, so it is refused here, by position.
        GraphParam::Double(d) if d.is_subnormal() => {
            Err("a double must be zero or at least 2.2250738585072014e-308 in magnitude")
        }
        GraphParam::List(items) => {
            check_depth(depth)?;
            items
                .iter()
                .try_for_each(|item| check_value(item, depth + 1))
        }
        GraphParam::Map(entries) => {
            check_depth(depth)?;
            for (key, item) in entries {
                check_name(key.as_ref()).map_err(|_| "a map key must be a valid name")?;
                check_value(item, depth + 1)?;
            }
            if has_duplicate(entries) {
                return Err("a map has a duplicate key");
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_depth(depth: usize) -> Result<(), &'static str> {
    if depth >= MAX_DEPTH {
        return Err("a list or map is nested more than 100 levels");
    }
    Ok(())
}

/// Whether two entries share a name. Small lists are compared pairwise, with
/// no allocation, as the decoder checks map keys; larger ones through a set.
fn has_duplicate<S: AsRef<str>>(entries: &[(S, GraphParam<S>)]) -> bool {
    const PAIRWISE_UP_TO: usize = 16;
    if entries.len() <= PAIRWISE_UP_TO {
        return entries.iter().enumerate().any(|(i, (name, _))| {
            entries[i + 1..]
                .iter()
                .any(|(other, _)| other.as_ref() == name.as_ref())
        });
    }
    let mut seen = HashSet::with_capacity(entries.len());
    !entries.iter().all(|(name, _)| seen.insert(name.as_ref()))
}

/// Hides the parameter values a FalkorDB server error quotes.
///
/// A syntax error's detail ends `errCtx: <the text sent, or a window of it>,
/// pos <offset>`, and the text sent starts with the `prefix_len`-byte
/// parameter prefix, so it can show parameter values; a long text is cut to a
/// window that can still hold the end of one. The context is rebuilt from
/// `query`, the caller's own query: the prefix shown as `CYPHER … `, and `pos`
/// counted from the query's start. A detail without `errCtx: ` is left as it
/// is; one whose position can't be read loses its context. Errors that aren't
/// the server's, and queries without parameters, are left as they are.
pub(crate) fn hide_parameter_values(
    err: RedisError,
    prefix_len: usize,
    query: &[u8],
) -> RedisError {
    if prefix_len == 0 || !err.is_server_reply() {
        return err;
    }
    err.map_detail(|detail| hide_in_detail(detail, prefix_len, query))
}

const SHOWN_PREFIX: &str = "CYPHER … ";
/// Bytes of the query shown on each side of the error's position.
const CONTEXT_RADIUS: usize = 100;

fn hide_in_detail(detail: String, prefix_len: usize, query: &[u8]) -> String {
    const CONTEXT: &str = "errCtx: ";
    const POS: &str = ", pos ";
    let Some(at) = detail.find(CONTEXT) else {
        return detail;
    };
    let (head, rest) = detail.split_at(at + CONTEXT.len());
    let pos = rest
        .rfind(POS)
        .and_then(|i| rest[i + POS.len()..].parse::<usize>().ok())
        .and_then(|pos| pos.checked_sub(prefix_len));
    match pos {
        Some(pos) => {
            let query = String::from_utf8_lossy(query);
            format!("{head}{SHOWN_PREFIX}{}, pos {pos}", window(&query, pos))
        }
        None => format!("{head}{SHOWN_PREFIX}(hidden: the parameters hold values)"),
    }
}

/// `text` around byte `pos`, at most [`CONTEXT_RADIUS`] bytes on each side,
/// with `...` where it is cut.
fn window(text: &str, pos: usize) -> String {
    let floor = |mut i: usize| {
        i = i.min(text.len());
        while !text.is_char_boundary(i) {
            i -= 1;
        }
        i
    };
    let start = floor(pos.saturating_sub(CONTEXT_RADIUS));
    let end = floor(pos.saturating_add(CONTEXT_RADIUS));
    let cut_start = if start > 0 { "..." } else { "" };
    let cut_end = if end < text.len() { "..." } else { "" };
    format!("{cut_start}{}{cut_end}", &text[start..end])
}

/// Parses the arguments after a binding's graph name and query: an optional
/// `TIMEOUT <ms>`, then `PARAM` groups. `first` is the first token's index in
/// the command, for error messages.
pub(crate) fn parse_options<'a>(
    tokens: &[&'a [u8]],
    first: usize,
) -> GraphResult<(Option<NonZeroU64>, GraphParams<&'a str>)> {
    let mut t = Tokens { tokens, pos: 0 };
    let mut server_timeout = None;
    if t.peek() == Some(b"TIMEOUT") {
        t.pos += 1;
        let ms = t
            .next()
            .ok_or_else(|| invalid("TIMEOUT has no value".into()))?;
        server_timeout = Some(parse_timeout(ms)?);
    }
    let mut params = Vec::new();
    while let Some(token) = t.next() {
        if token != b"PARAM" {
            return Err(invalid(format!(
                "unexpected argument {} after the query",
                first + t.pos - 1
            )));
        }
        let at = |m: &str| invalid(format!("parameter {}: {m}", params.len() + 1));
        let name = t
            .next()
            .ok_or("a name is missing")
            .and_then(text)
            .map_err(&at)?;
        let value = parse_value(&mut t, 0).map_err(&at)?;
        params.push((name, value));
    }
    check(&params)?;
    Ok((server_timeout, GraphParams(params)))
}

/// A server timeout in milliseconds: a positive decimal integer.
fn parse_timeout(ms: &[u8]) -> GraphResult<NonZeroU64> {
    std::str::from_utf8(ms)
        .ok()
        .filter(|ms| !ms.is_empty() && ms.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|ms| ms.parse::<u64>().ok())
        .and_then(NonZeroU64::new)
        .ok_or_else(|| invalid("a server timeout must be a positive number of milliseconds".into()))
}

struct Tokens<'t, 'a> {
    tokens: &'t [&'a [u8]],
    pos: usize,
}

impl<'a> Tokens<'_, 'a> {
    fn peek(&self) -> Option<&'a [u8]> {
        self.tokens.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<&'a [u8]> {
        let token = self.peek()?;
        self.pos += 1;
        Some(token)
    }

    fn left(&self) -> usize {
        self.tokens.len() - self.pos
    }

    /// A count of items each taking at least `width` tokens, checked against
    /// the tokens left, so a wrong count can't reserve a large buffer.
    fn count(&mut self, width: usize) -> Result<usize, &'static str> {
        let n = self
            .next()
            .and_then(|n| std::str::from_utf8(n).ok())
            .and_then(|n| n.parse::<usize>().ok())
            .ok_or("a list or map count is malformed")?;
        match n.checked_mul(width) {
            Some(needed) if needed <= self.left() => Ok(n),
            _ => Err("a list or map count exceeds the arguments left"),
        }
    }
}

/// The token as text, borrowed: it is checked as UTF-8 and copied only once,
/// into the prefix.
fn text(bytes: &[u8]) -> Result<&str, &'static str> {
    std::str::from_utf8(bytes).map_err(|_| "a string or name is not valid UTF-8")
}

fn number(token: Option<&[u8]>) -> Option<&str> {
    token.and_then(|n| std::str::from_utf8(n).ok())
}

fn parse_value<'a>(
    t: &mut Tokens<'_, 'a>,
    depth: usize,
) -> Result<GraphParam<&'a str>, &'static str> {
    Ok(match t.next().ok_or("a value is missing")? {
        b"N" => GraphParam::Null,
        b"B" => match t.next() {
            Some(b"1") => GraphParam::Boolean(true),
            Some(b"0") => GraphParam::Boolean(false),
            _ => return Err("a boolean must be 0 or 1"),
        },
        b"I" => GraphParam::Integer(
            number(t.next())
                .and_then(|n| n.parse().ok())
                .ok_or("an integer is malformed or outside the 64-bit range")?,
        ),
        b"D" => GraphParam::Double(
            number(t.next())
                .and_then(|n| n.parse().ok())
                .ok_or("a double is malformed")?,
        ),
        b"S" => GraphParam::String(text(t.next().ok_or("a string is missing")?)?),
        b"L" => {
            check_depth(depth)?;
            let n = t.count(1)?;
            let mut items = Vec::with_capacity(n.min(INITIAL_CAPACITY));
            for _ in 0..n {
                items.push(parse_value(t, depth + 1)?);
            }
            GraphParam::List(items)
        }
        b"M" => {
            check_depth(depth)?;
            let n = t.count(2)?;
            let mut entries = Vec::with_capacity(n.min(INITIAL_CAPACITY));
            for _ in 0..n {
                let key = text(t.next().ok_or("a map key is missing")?)?;
                entries.push((key, parse_value(t, depth + 1)?));
            }
            GraphParam::Map(entries)
        }
        _ => return Err("unknown value type"),
    })
}

fn value_len_hint<S: AsRef<str>>(value: &GraphParam<S>) -> usize {
    match value {
        // Quotes; escapes add more, which grows the buffer.
        GraphParam::String(s) => s.as_ref().len() + 2,
        GraphParam::List(items) => {
            items.iter().map(value_len_hint).sum::<usize>() + 2 * items.len() + 2
        }
        GraphParam::Map(entries) => {
            entries
                .iter()
                .map(|(k, v)| k.as_ref().len() + 6 + value_len_hint(v))
                .sum::<usize>()
                + 2
        }
        // Exact for an integer, so a long list of small ones doesn't reserve
        // (and keep, once the buffer becomes the argument) three times what
        // it writes. A double in `{:?}` form has up to 24 characters.
        GraphParam::Integer(i) => integer_len(*i),
        GraphParam::Double(_) => 24,
        _ => 5,
    }
}

/// The characters `{i}` writes.
fn integer_len(i: i64) -> usize {
    usize::from(i < 0)
        + i.unsigned_abs()
            .checked_ilog10()
            .map_or(1, |d| d as usize + 1)
}

/// Defines a checked schema name type, written in backticks like a parameter
/// name.
macro_rules! schema_name {
    ($(#[$doc:meta])* $name:ident, $what:literal) => {
        $(#[$doc])*
        ///
        /// Checked when built: not empty, and no backtick (Cypher can't escape
        /// one) or NUL byte. A name in a listed index is kept as FalkorDB
        /// sent it, and checked when that index is created or dropped. Its
        /// field is private.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub struct $name(String);

        impl $name {
            #[doc = concat!("The ", $what, " `name`.")]
            ///
            /// # Errors
            ///
            /// `ClientError` for an empty name or one with a backtick or a NUL
            /// byte. This error never shows the name; FalkorDB's own errors
            /// pass through unchanged and can name it.
            pub fn new(name: impl Into<String>) -> RedisResult<Self> {
                Ok(Self::checked(name.into())?)
            }

            pub(crate) fn checked(name: String) -> GraphResult<Self> {
                check_name(&name).map_err(|m| invalid(format!("{}: {m}", $what)))?;
                Ok($name(name))
            }

            /// A name as FalkorDB lists it, kept as sent: creating or
            /// dropping an index checks it again.
            pub(crate) fn unchecked(name: String) -> Self {
                $name(name)
            }

            /// Checks a name built by `unchecked`.
            pub(crate) fn check(&self) -> GraphResult<()> {
                check_name(&self.0).map_err(|m| invalid(format!("{}: {m}", $what)))
            }

            /// The name, as given.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

schema_name!(
    /// A node label in an index.
    Label,
    "label"
);
schema_name!(
    /// A relationship type in an index.
    RelType,
    "relationship type"
);
schema_name!(
    /// A property key in an index.
    PropKey,
    "property key"
);

pub(crate) fn write_name(name: &str, out: &mut Vec<u8>) {
    out.push(b'`');
    out.extend_from_slice(name.as_bytes());
    out.push(b'`');
}

/// Writes `value` as a Cypher literal. Values are checked when built, so the
/// recursion is at most [`MAX_DEPTH`] deep.
fn write_value<S: AsRef<str>>(value: &GraphParam<S>, out: &mut Vec<u8>) {
    match value {
        GraphParam::Null => out.extend_from_slice(b"null"),
        GraphParam::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        // Writing to a `Vec` can't fail.
        GraphParam::Integer(i) => {
            let _ = write!(out, "{i}");
        }
        // `{:?}` is the shortest form that reads back as the same double, and
        // always has a `.` or an exponent: `{}` would write 1.0 as `1`, which
        // Cypher reads as an integer.
        GraphParam::Double(d) => {
            let _ = write!(out, "{d:?}");
        }
        GraphParam::String(s) => {
            out.push(b'"');
            for &b in s.as_ref().as_bytes() {
                match b {
                    b'\\' => out.extend_from_slice(b"\\\\"),
                    b'"' => out.extend_from_slice(b"\\\""),
                    // A raw NUL doesn't parse; FalkorDB reads the escape.
                    0 => out.extend_from_slice(b"\\u0000"),
                    _ => out.push(b),
                }
            }
            out.push(b'"');
        }
        GraphParam::List(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.extend_from_slice(b", ");
                }
                write_value(item, out);
            }
            out.push(b']');
        }
        GraphParam::Map(entries) => {
            out.push(b'{');
            for (i, (key, item)) in entries.iter().enumerate() {
                if i > 0 {
                    out.extend_from_slice(b", ");
                }
                write_name(key.as_ref(), out);
                out.extend_from_slice(b": ");
                write_value(item, out);
            }
            out.push(b'}');
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::{ErrorKind, RedisError};

    fn prefix(params: Vec<(&str, GraphParam)>) -> String {
        let params = GraphParams::new(
            params
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect(),
        )
        .unwrap();
        let mut out = Vec::new();
        params.write_prefix(&mut out);
        String::from_utf8(out).unwrap()
    }

    fn s(value: &str) -> GraphParam {
        GraphParam::String(value.to_string())
    }

    #[test]
    fn every_value_type_is_written_as_a_cypher_literal() {
        let cases: Vec<(GraphParam, &str)> = vec![
            (GraphParam::Null, "null"),
            (GraphParam::Boolean(true), "true"),
            (GraphParam::Boolean(false), "false"),
            (GraphParam::Integer(-42), "-42"),
            (GraphParam::Integer(i64::MIN), "-9223372036854775808"),
            (GraphParam::Integer(i64::MAX), "9223372036854775807"),
            (GraphParam::Double(1.0), "1.0"),
            (GraphParam::Double(0.1), "0.1"),
            (GraphParam::Double(-0.0), "-0.0"),
            (GraphParam::Double(1e300), "1e300"),
            (GraphParam::Double(1.5e-7), "1.5e-7"),
            (s("Alice"), "\"Alice\""),
            (s(r#"a "q" \ b"#), r#""a \"q\" \\ b""#),
            (s("nul\0here"), r#""nul\u0000here""#),
            (s("line\nnext ünï"), "\"line\nnext ünï\""),
            (s("\" RETURN 1 //"), r#""\" RETURN 1 //""#),
            (
                GraphParam::List(vec![
                    GraphParam::Integer(1),
                    s("x"),
                    GraphParam::List(vec![]),
                ]),
                r#"[1, "x", []]"#,
            ),
            (
                GraphParam::Map(vec![
                    ("b".into(), GraphParam::Null),
                    ("a key".into(), GraphParam::Map(vec![])),
                ]),
                "{`b`: null, `a key`: {}}",
            ),
        ];
        for (value, literal) in cases {
            assert_eq!(prefix(vec![("p", value)]), format!("CYPHER `p`={literal} "));
        }
    }

    #[test]
    fn names_are_written_in_backticks_in_their_order() {
        assert_eq!(
            prefix(vec![
                ("z", GraphParam::Integer(1)),
                ("with space", GraphParam::Integer(2)),
                ("dash-@ü", GraphParam::Integer(3)),
                ("1st", GraphParam::Integer(4)),
            ]),
            "CYPHER `z`=1 `with space`=2 `dash-@ü`=3 `1st`=4 "
        );
        assert_eq!(prefix(vec![]), "", "no parameters, no prefix");
    }

    fn rejected(params: Vec<(&str, GraphParam)>) -> String {
        let err = GraphParams::new(
            params
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        err.to_string()
    }

    #[test]
    fn a_refused_value_nested_far_too_deep_is_freed_without_overflowing_the_stack() {
        // Dropped as usual, 100,000 levels take a call each and overflow a
        // 64 KiB stack, aborting the process.
        let refused = std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(|| {
                let deep =
                    (0..100_000).fold(GraphParam::Null, |inner, _| GraphParam::List(vec![inner]));
                GraphParams::new(vec![("p".into(), deep)]).is_err()
            })
            .unwrap()
            .join()
            .unwrap();
        assert!(refused);
    }

    fn nested(depth: usize) -> GraphParam {
        (0..depth).fold(GraphParam::Null, |inner, i| {
            if i % 2 == 0 {
                GraphParam::List(vec![inner])
            } else {
                GraphParam::Map(vec![("k".into(), inner)])
            }
        })
    }

    #[test]
    fn invalid_parameters_are_rejected_by_position_without_their_content() {
        let cases: Vec<(Vec<(&str, GraphParam)>, &str)> = vec![
            (
                vec![("", GraphParam::Null)],
                "parameter 1: a name can't be empty",
            ),
            (
                vec![("ok", GraphParam::Null), ("sec`ret", GraphParam::Null)],
                "parameter 2: a name can't contain a backtick",
            ),
            (
                vec![("sec\0ret", GraphParam::Null)],
                "parameter 1: a name can't contain a NUL",
            ),
            (
                vec![("a", GraphParam::Null), ("a", GraphParam::Null)],
                "two parameters have the same name",
            ),
            (
                vec![("p", GraphParam::Double(f64::NAN))],
                "parameter 1: a double must be finite",
            ),
            (
                vec![(
                    "p",
                    GraphParam::List(vec![GraphParam::Double(f64::INFINITY)]),
                )],
                "a double must be finite",
            ),
            (
                vec![(
                    "p",
                    GraphParam::Map(vec![("sec`ret".into(), GraphParam::Null)]),
                )],
                "a map key must be a valid name",
            ),
            (
                vec![(
                    "p",
                    GraphParam::Map(vec![
                        ("k".into(), GraphParam::Null),
                        ("k".into(), GraphParam::Null),
                    ]),
                )],
                "a map has a duplicate key",
            ),
            (vec![("p", nested(101))], "nested more than 100 levels"),
            (
                vec![("p", GraphParam::Double(5e-324))],
                "a double must be zero or at least",
            ),
            (
                vec![("p", GraphParam::List(vec![GraphParam::Double(-1e-310)]))],
                "a double must be zero or at least",
            ),
        ];
        for (params, message) in cases {
            let err = rejected(params);
            assert!(err.contains(message), "{err} / {message}");
            assert!(!err.contains("sec"), "{err}");
        }
        // The deepest nesting allowed.
        assert!(prefix(vec![("p", nested(100))]).starts_with("CYPHER `p`={`k`: ["));
    }

    fn owned(value: GraphParam<&str>) -> GraphParam {
        match value {
            GraphParam::Null => GraphParam::Null,
            GraphParam::Boolean(b) => GraphParam::Boolean(b),
            GraphParam::Integer(i) => GraphParam::Integer(i),
            GraphParam::Double(d) => GraphParam::Double(d),
            GraphParam::String(s) => GraphParam::String(s.to_string()),
            GraphParam::List(items) => GraphParam::List(items.into_iter().map(owned).collect()),
            GraphParam::Map(entries) => GraphParam::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), owned(v)))
                    .collect(),
            ),
        }
    }

    fn parse(tokens: &[&str]) -> GraphResult<(Option<NonZeroU64>, GraphParams)> {
        let tokens: Vec<&[u8]> = tokens.iter().map(|t| t.as_bytes()).collect();
        let (timeout, params) = parse_options(&tokens, 3)?;
        let params = params.0.into_iter().map(|(n, v)| (n.to_string(), owned(v)));
        Ok((timeout, GraphParams(params.collect())))
    }

    #[test]
    fn parsed_strings_borrow_the_tokens() {
        let tokens: [&[u8]; 6] = [b"PARAM", b"name", b"L", b"1", b"S", b"a long value"];
        let (_, params) = parse_options(&tokens, 3).unwrap();
        let (name, value) = &params.0[0];
        assert_eq!(name.as_ptr(), tokens[1].as_ptr());
        let GraphParam::List(items) = value else {
            panic!("{value:?}")
        };
        let GraphParam::String(s) = &items[0] else {
            panic!("{items:?}")
        };
        assert_eq!(s.as_ptr(), tokens[5].as_ptr());
    }

    #[test]
    fn integers_are_sized_exactly_in_the_prefix_hint() {
        for i in [0, 7, -7, 10, 99, -100, i64::MAX, i64::MIN] {
            assert_eq!(integer_len(i), i.to_string().len(), "{i}");
        }
        let params = GraphParams::new(vec![(
            "l".into(),
            GraphParam::List((0..1000).map(GraphParam::Integer).collect()),
        )])
        .unwrap();
        let mut out = Vec::new();
        params.write_prefix(&mut out);
        let hint = params.prefix_len_hint();
        assert!(
            hint >= out.len() && hint - out.len() <= 8,
            "{hint} vs {}",
            out.len()
        );
    }

    fn parse_err(tokens: &[&str]) -> String {
        let err = RedisError::from(parse(tokens).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        err.to_string()
    }

    #[test]
    fn tokens_parse_into_a_timeout_and_parameters() {
        let (timeout, params) = parse(&[
            "TIMEOUT", "1500", "PARAM", "n", "N", "PARAM", "b", "B", "1", "PARAM", "i", "I", "-7",
            "PARAM", "d", "D", "2.5", "PARAM", "s", "S", "TIMEOUT", "PARAM", "l", "L", "2", "I",
            "1", "S", "x", "PARAM", "m", "M", "1", "k", "B", "0",
        ])
        .unwrap();
        assert_eq!(timeout, NonZeroU64::new(1500));
        assert_eq!(
            params,
            GraphParams(vec![
                ("n".into(), GraphParam::Null),
                ("b".into(), GraphParam::Boolean(true)),
                ("i".into(), GraphParam::Integer(-7)),
                ("d".into(), GraphParam::Double(2.5)),
                ("s".into(), s("TIMEOUT")),
                (
                    "l".into(),
                    GraphParam::List(vec![GraphParam::Integer(1), s("x")])
                ),
                (
                    "m".into(),
                    GraphParam::Map(vec![("k".into(), GraphParam::Boolean(false))])
                ),
            ])
        );
        assert_eq!(parse(&[]).unwrap(), (None, GraphParams::default()));
        assert_eq!(parse(&["TIMEOUT", "1"]).unwrap().0, NonZeroU64::new(1));
    }

    #[test]
    fn malformed_tokens_are_rejected() {
        let cases: &[(&[&str], &str)] = &[
            (&["TIMEOUT"], "TIMEOUT has no value"),
            (&["TIMEOUT", "0"], "a server timeout must be a positive"),
            (&["TIMEOUT", "-5"], "a server timeout must be a positive"),
            (&["TIMEOUT", "1.5"], "a server timeout must be a positive"),
            (&["TIMEOUT", "+5"], "a server timeout must be a positive"),
            (&["TIMEOUT", ""], "a server timeout must be a positive"),
            (
                &["PARAM", "a", "N", "TIMEOUT", "5"],
                "unexpected argument 6",
            ),
            (&["EXTRA"], "unexpected argument 3"),
            (&["PARAM"], "parameter 1: a name is missing"),
            (&["PARAM", "a"], "parameter 1: a value is missing"),
            (&["PARAM", "a", "X"], "unknown value type"),
            (&["PARAM", "a", "B", "true"], "a boolean must be 0 or 1"),
            (
                &["PARAM", "a", "I", "9223372036854775808"],
                "outside the 64-bit range",
            ),
            (&["PARAM", "a", "I", "1.0"], "an integer is malformed"),
            (&["PARAM", "a", "D", "x"], "a double is malformed"),
            (&["PARAM", "a", "D", "inf"], "a double must be finite"),
            (&["PARAM", "a", "D", "NaN"], "a double must be finite"),
            (&["PARAM", "a", "S"], "a string is missing"),
            (&["PARAM", "a", "L", "3", "N"], "exceeds the arguments left"),
            (
                &["PARAM", "a", "L", "18446744073709551615"],
                "exceeds the arguments left",
            ),
            (&["PARAM", "a", "M", "1", "k"], "exceeds the arguments left"),
            (
                &["PARAM", "a", "M", "2", "k", "N", "k", "N"],
                "a map has a duplicate key",
            ),
            (
                &["PARAM", "a", "N", "PARAM", "a", "N"],
                "two parameters have the same name",
            ),
            (&["PARAM", "a`b", "N"], "a name can't contain a backtick"),
        ];
        for (tokens, message) in cases {
            let err = parse_err(tokens);
            assert!(err.contains(message), "{tokens:?}: {err}");
        }
        let bad_utf8: Vec<&[u8]> = vec![b"PARAM", b"a", b"S", b"\xff"];
        let err = RedisError::from(parse_options(&bad_utf8, 3).unwrap_err());
        assert!(err.to_string().contains("not valid UTF-8"), "{err}");
    }

    #[test]
    fn deep_token_nesting_is_rejected_before_it_recurses_further() {
        let mut tokens = vec!["PARAM", "p"];
        tokens.extend(std::iter::repeat_n(["L", "1"], 101).flatten());
        tokens.push("N");
        assert!(parse_err(&tokens).contains("nested more than 100 levels"));
        let mut ok = vec!["PARAM", "p"];
        ok.extend(std::iter::repeat_n(["L", "1"], 100).flatten());
        ok.push("N");
        assert!(parse(&ok).is_ok());
    }

    #[test]
    fn the_length_hint_covers_typical_prefixes() {
        let params = GraphParams::new(vec![
            ("name".into(), s("Alice")),
            ("age".into(), GraphParam::Integer(i64::MIN)),
            ("pi".into(), GraphParam::Double(-1.2345678901234567e-300)),
            ("tags".into(), GraphParam::List(vec![s("a"), s("b")])),
            (
                "m".into(),
                GraphParam::Map(vec![("a".into(), s("x")), ("b".into(), s("y"))]),
            ),
        ])
        .unwrap();
        let mut out = Vec::new();
        params.write_prefix(&mut out);
        assert!(
            params.prefix_len_hint() >= out.len(),
            "{} < {}",
            params.prefix_len_hint(),
            out.len()
        );
    }

    #[test]
    fn debug_shows_names_and_hides_values() {
        let params = GraphParams::new(vec![
            ("user".into(), s("secret-value")),
            ("n".into(), GraphParam::Integer(424242)),
        ])
        .unwrap();
        let shown = format!("{params:?}");
        assert_eq!(shown, r#"{"user": ?, "n": ?}"#);
        assert!(!params.is_empty());
        assert!(GraphParams::<String>::default().is_empty());
    }

    fn server_error(detail: &str) -> RedisError {
        redis::make_extension_error("Invalid".into(), Some(detail.into()))
    }

    #[test]
    fn a_server_error_quoting_the_prefix_shows_the_query_alone() {
        let prefix = r#"CYPHER `pw`="hunter2" "#;
        let query = "RETURN $pw +++ )";
        let detail = format!(
            "input RParen, errCtx: {prefix}{query}, pos {}",
            prefix.len() + 14
        );
        let err = hide_parameter_values(server_error(&detail), prefix.len(), query.as_bytes());
        assert_eq!(err.code(), Some("Invalid"));
        assert!(err.is_server_reply());
        assert_eq!(
            err.detail(),
            Some("input RParen, errCtx: CYPHER … RETURN $pw +++ ), pos 14")
        );

        // A long text is cut by the server to a window that can hold the end
        // of a value; the context is rebuilt from the query either way.
        let window = format!(
            "input RParen, errCtx: ...ter2\" {query}, pos {}",
            prefix.len() + 14
        );
        let err = hide_parameter_values(server_error(&window), prefix.len(), query.as_bytes());
        assert!(!err.to_string().contains("ter2"), "{err}");
        assert!(err.to_string().contains("errCtx: CYPHER … RETURN"), "{err}");
    }

    #[test]
    fn a_server_error_is_hidden_when_its_position_cannot_be_read() {
        for detail in [
            r#"input X, errCtx: CYPHER `pw`="hunter2" RETURN 1"#,
            r#"input X, errCtx: CYPHER `pw`="hunter2" RETURN 1, pos x"#,
            r#"input X, errCtx: CYPHER `pw`="hunter2" RETURN 1, pos 3"#,
        ] {
            let err = hide_parameter_values(server_error(detail), 20, b"RETURN 1");
            assert!(!err.to_string().contains("hunter2"), "{err}");
            assert!(
                err.to_string()
                    .contains("(hidden: the parameters hold values)"),
                "{err}"
            );
        }
    }

    #[test]
    fn other_errors_and_queries_without_parameters_are_left_as_they_are() {
        let detail = "input X, errCtx: RETURN 1 +++, pos 9";
        let err = hide_parameter_values(server_error(detail), 0, b"RETURN 1 +++");
        assert_eq!(err.detail(), Some(detail), "no parameters");
        let other = "Parameter pw not found";
        let err = hide_parameter_values(server_error(other), 10, b"RETURN 1");
        assert_eq!(err.detail(), Some(other), "no errCtx");
        let client = RedisError::from((ErrorKind::ClientError, "x", detail.to_string()));
        let err = hide_parameter_values(client, 10, b"RETURN 1");
        assert_eq!(err.detail(), Some(detail), "not the server's");
    }

    #[test]
    fn a_long_query_is_shown_around_the_error() {
        let query = format!("{}é RETURN 1 +++ ){}", "a".repeat(300), "b".repeat(300));
        let pos = 300 + 15;
        let detail = format!("input X, errCtx: ..., pos {}", 13 + pos);
        let err = hide_parameter_values(server_error(&detail), 13, query.as_bytes());
        let shown = err.detail().unwrap();
        assert!(shown.contains("errCtx: CYPHER … ..."), "{shown}");
        assert!(shown.contains("é RETURN 1 +++ )"), "{shown}");
        assert!(shown.ends_with(&format!("..., pos {pos}")), "{shown}");
        assert!(shown.len() < 300, "{}", shown.len());
    }
}
