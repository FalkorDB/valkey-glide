// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Query parameters: [`GraphParam`], [`GraphParams`] and the conversions into
//! glide-core's types, which check them.

use crate::ValkeyResult;
use crate::error::GlideError;
use glide_core::graph as core_graph;
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;

/// glide-core's nesting limit for a parameter value.
const MAX_DEPTH: usize = 100;

/// One query parameter value.
///
/// The variants are the values FalkorDB takes as parameters, so anything
/// converted into a `GraphParam` can be sent. Values convert with
/// [`From`]: `bool`; `i8` to `i64` and `u8` to `u32`; `f32` (widened
/// exactly) and `f64`; `&str`, `String` and `&String`; `Option<T>`, where
/// `None` is null; `Vec<T>`, `&[T]` and `[T; N]`; and `HashMap` or
/// `BTreeMap` with string keys (a `HashMap` in its iteration order, which
/// varies; use a `BTreeMap` or [`GraphParam::Map`] for a fixed order). There is no conversion from `u64`, `usize`
/// or `i128`, which can exceed FalkorDB's 64-bit integers: convert with
/// `i64::try_from(n)` first.
///
/// An `f32` is sent as its exact value, so `0.1f32` is sent as
/// `0.10000000149011612`. A list of `f32` is how a vector goes into a query:
/// `vecf32($v)`.
///
/// Like any recursive value, a value nested tens of thousands of levels deep
/// can overflow the stack when it is dropped. A call refuses more than 100
/// levels and frees a refused value with a loop.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum GraphParam {
    /// `null`.
    Null,
    /// `true` or `false`.
    Boolean(bool),
    /// A 64-bit integer.
    Integer(i64),
    /// A double. NaN, infinity and subnormal values are refused when the
    /// call is made.
    Double(f64),
    /// A string.
    String(String),
    /// A list.
    List(Vec<GraphParam>),
    /// A map, written in this order. Keys must be distinct.
    Map(Vec<(String, GraphParam)>),
}

/// A query's parameters, in order.
///
/// Built with [`params!`](crate::params), with [`GraphParams::param`], or
/// collected from `(name, value)` pairs:
///
/// ```
/// use glide::{GraphParam, GraphParams, params};
/// let a = params! { "name" => "Alice", "age" => 30 };
/// let b = GraphParams::new().param("name", "Alice").param("age", 30);
/// let c: GraphParams = [("name", GraphParam::from("Alice")), ("age", 30.into())]
///     .into_iter()
///     .collect();
/// assert_eq!(a, b);
/// assert_eq!(a, c);
/// ```
///
/// Parameters are checked when the call is made, before anything is sent:
/// an empty name, a backtick or NUL byte in a name or map key, a repeated
/// name or map key, a double that is NaN, infinite or subnormal, or nesting
/// deeper than 100 levels fails the call with a [`GlideError::Request`] that
/// never holds the value. `Debug` shows names only.
#[derive(Clone, Default, PartialEq)]
pub struct GraphParams(Vec<(String, GraphParam)>);

impl std::fmt::Debug for GraphParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.0.iter().map(|(name, _)| (name, format_args!("?"))))
            .finish()
    }
}

impl GraphParams {
    /// No parameters.
    pub fn new() -> Self {
        Self::default()
    }

    /// These parameters with `name` set to `value`, appended last.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<GraphParam>) -> Self {
        self.0.push((name.into(), value.into()));
        self
    }

    /// Whether there are no parameters.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// glide-core's parameters: the one place they are checked.
    pub(crate) fn into_core(self) -> ValkeyResult<core_graph::GraphParams> {
        let params = self
            .0
            .into_iter()
            .enumerate()
            .map(|(i, (name, value))| {
                let value = value.into_core(0).ok_or_else(|| {
                    GlideError::Request(format!(
                        "parameter {}: a list or map is nested more than {MAX_DEPTH} levels",
                        i + 1
                    ))
                })?;
                Ok((name, value))
            })
            .collect::<ValkeyResult<_>>()?;
        core_graph::GraphParams::new(params).map_err(GlideError::from_redis_error)
    }
}

impl<N: Into<String>, V: Into<GraphParam>> FromIterator<(N, V)> for GraphParams {
    fn from_iter<I: IntoIterator<Item = (N, V)>>(iter: I) -> Self {
        Self(
            iter.into_iter()
                .map(|(name, value)| (name.into(), value.into()))
                .collect(),
        )
    }
}

impl GraphParam {
    /// Core's value, or `None` for a list or map nested deeper than core's
    /// limit allows by more than one level. Core refuses the level just past
    /// its limit with its own message; this bound only keeps the recursion
    /// here from overflowing the stack on a value nested thousands deep.
    fn into_core(self, depth: usize) -> Option<core_graph::GraphParam> {
        Some(match self {
            Self::Null => core_graph::GraphParam::Null,
            Self::Boolean(b) => core_graph::GraphParam::Boolean(b),
            Self::Integer(i) => core_graph::GraphParam::Integer(i),
            Self::Double(d) => core_graph::GraphParam::Double(d),
            Self::String(s) => core_graph::GraphParam::String(s),
            Self::List(_) | Self::Map(_) if depth > MAX_DEPTH => {
                self.drop_iteratively();
                return None;
            }
            Self::Map(_) if depth > MAX_DEPTH => return None,
            Self::List(items) => core_graph::GraphParam::List(
                items
                    .into_iter()
                    .map(|item| item.into_core(depth + 1))
                    .collect::<Option<_>>()?,
            ),
            Self::Map(entries) => core_graph::GraphParam::Map(
                entries
                    .into_iter()
                    .map(|(key, value)| Some((key, value.into_core(depth + 1)?)))
                    .collect::<Option<_>>()?,
            ),
        })
    }

    /// Frees a refused value with a loop: dropped as usual, it takes a call
    /// per level and can overflow the stack.
    fn drop_iteratively(self) {
        let mut pending = vec![self];
        while let Some(value) = pending.pop() {
            match value {
                Self::List(items) => pending.extend(items),
                Self::Map(entries) => pending.extend(entries.into_iter().map(|(_, value)| value)),
                _ => {}
            }
        }
    }
}

impl From<bool> for GraphParam {
    fn from(b: bool) -> Self {
        Self::Boolean(b)
    }
}

macro_rules! from_integer {
    ($($t:ty),*) => {$(
        impl From<$t> for GraphParam {
            fn from(i: $t) -> Self {
                Self::Integer(i64::from(i))
            }
        }
    )*};
}
from_integer!(i8, i16, i32, i64, u8, u16, u32);

impl From<f32> for GraphParam {
    fn from(d: f32) -> Self {
        Self::Double(f64::from(d))
    }
}

impl From<f64> for GraphParam {
    fn from(d: f64) -> Self {
        Self::Double(d)
    }
}

impl From<&str> for GraphParam {
    fn from(s: &str) -> Self {
        Self::String(s.to_owned())
    }
}

impl From<String> for GraphParam {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<&String> for GraphParam {
    fn from(s: &String) -> Self {
        Self::String(s.clone())
    }
}

impl<T: Into<GraphParam>> From<Option<T>> for GraphParam {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

impl<T: Into<GraphParam>> From<Vec<T>> for GraphParam {
    fn from(items: Vec<T>) -> Self {
        Self::List(items.into_iter().map(Into::into).collect())
    }
}

impl<T: Into<GraphParam> + Clone> From<&[T]> for GraphParam {
    fn from(items: &[T]) -> Self {
        Self::List(items.iter().cloned().map(Into::into).collect())
    }
}

impl<T: Into<GraphParam>, const N: usize> From<[T; N]> for GraphParam {
    fn from(items: [T; N]) -> Self {
        Self::List(items.into_iter().map(Into::into).collect())
    }
}

impl<K: Into<String>, V: Into<GraphParam>, S: BuildHasher> From<HashMap<K, V, S>> for GraphParam {
    fn from(map: HashMap<K, V, S>) -> Self {
        Self::Map(map.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

impl<K: Into<String>, V: Into<GraphParam>> From<BTreeMap<K, V>> for GraphParam {
    fn from(map: BTreeMap<K, V>) -> Self {
        Self::Map(map.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

/// Fails to compile, through `params!`'s `const` block, for a name core
/// would refuse: empty, or holding a backtick or NUL byte.
#[doc(hidden)]
pub const fn check_param_name(name: &str) {
    let bytes = name.as_bytes();
    assert!(!bytes.is_empty(), "a graph parameter name can't be empty");
    let mut i = 0;
    while i < bytes.len() {
        assert!(
            bytes[i] != b'`' && bytes[i] != 0,
            "a graph parameter name can't hold a backtick or a NUL byte"
        );
        i += 1;
    }
}

/// Builds [`GraphParams`] from `"name" => value` pairs, in order.
///
/// Each name is a string literal, checked at compile time: an empty name,
/// or one with a backtick or NUL byte, fails to compile. Each value is
/// anything that converts into [`GraphParam`]. For names known only at
/// run time, use [`GraphParams::param`].
///
/// ```
/// use glide::params;
/// let p = params! { "name" => "Alice", "tags" => vec!["a", "b"], "age" => None::<i64> };
/// assert!(!p.is_empty());
/// ```
///
/// ```compile_fail
/// let p = glide::params! { "a`b" => 1 };
/// ```
///
/// ```compile_fail
/// let p = glide::params! { "" => 1 };
/// ```
///
/// ```compile_fail
/// let p = glide::params! { "a\0b" => 1 };
/// ```
#[macro_export]
macro_rules! params {
    () => { $crate::GraphParams::new() };
    ($($name:literal => $value:expr),+ $(,)?) => {
        $crate::GraphParams::new()$(.param(
            {
                const _: () = $crate::commands::graph::check_param_name($name);
                $name
            },
            $value,
        ))+
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_of(value: impl Into<GraphParam>) -> core_graph::GraphParam {
        value.into().into_core(0).unwrap()
    }

    #[test]
    fn every_conversion_builds_its_value() {
        use core_graph::GraphParam as C;
        assert_eq!(core_of(true), C::Boolean(true));
        assert_eq!(core_of(-8i8), C::Integer(-8));
        assert_eq!(core_of(-16i16), C::Integer(-16));
        assert_eq!(core_of(i32::MIN), C::Integer(i32::MIN.into()));
        assert_eq!(core_of(i64::MAX), C::Integer(i64::MAX));
        assert_eq!(core_of(u8::MAX), C::Integer(255));
        assert_eq!(core_of(u16::MAX), C::Integer(65_535));
        assert_eq!(core_of(u32::MAX), C::Integer(4_294_967_295));
        assert_eq!(core_of(0.1f32), C::Double(f64::from(0.1f32)));
        assert_eq!(core_of(0.5f64), C::Double(0.5));
        assert_eq!(core_of("a"), C::String("a".into()));
        assert_eq!(core_of(String::from("b")), C::String("b".into()));
        let s = String::from("c");
        assert_eq!(core_of(&s), C::String(s.clone()));
        assert_eq!(core_of(None::<i64>), C::Null);
        assert_eq!(core_of(Some(1)), C::Integer(1));
        assert_eq!(
            core_of(vec![1, 2]),
            C::List(vec![C::Integer(1), C::Integer(2)])
        );
        assert_eq!(core_of(&["x"][..]), C::List(vec![C::String("x".into())]));
        assert_eq!(core_of([true]), C::List(vec![C::Boolean(true)]));
        assert_eq!(
            core_of(HashMap::from([("k", 1)])),
            C::Map(vec![("k".into(), C::Integer(1))])
        );
        assert_eq!(
            core_of(BTreeMap::from([("b", 2), ("a", 1)])),
            C::Map(vec![
                ("a".into(), C::Integer(1)),
                ("b".into(), C::Integer(2))
            ])
        );
        assert_eq!(
            core_of(GraphParam::Map(vec![(
                "l".into(),
                GraphParam::List(vec![GraphParam::Null])
            )])),
            C::Map(vec![("l".into(), C::List(vec![C::Null]))])
        );
    }

    #[test]
    fn params_keep_their_order_however_they_are_built() {
        let by_macro = crate::params! { "b" => 1, "a" => "x", };
        let by_param = GraphParams::new().param("b", 1).param("a", "x");
        let collected: GraphParams = vec![("b", GraphParam::from(1)), ("a", "x".into())]
            .into_iter()
            .collect();
        assert_eq!(by_macro, by_param);
        assert_eq!(by_macro, collected);
        assert_eq!(
            by_macro
                .0
                .iter()
                .map(|(n, _)| n.as_str())
                .collect::<Vec<_>>(),
            ["b", "a"]
        );
        assert!(crate::params! {}.is_empty());
    }

    #[test]
    fn debug_shows_names_and_hides_values() {
        let p = GraphParams::new()
            .param("name", "secret-value")
            .param("n", 42);
        let text = format!("{p:?}");
        assert_eq!(text, r#"{"name": ?, "n": ?}"#);
    }

    #[test]
    fn core_refuses_bad_parameters_as_a_request_error_without_the_value() {
        for (params, expected) in [
            (
                GraphParams::new().param("a`b", 1),
                "parameter 1: a name can't contain a backtick",
            ),
            (
                GraphParams::new().param("p", 1).param("p", 2),
                "two parameters have the same name",
            ),
            (
                GraphParams::new().param("x", f64::NAN),
                "parameter 1: a double must be finite",
            ),
            (
                GraphParams::new().param(
                    "m",
                    GraphParam::Map(vec![
                        ("k".into(), "secret-value".into()),
                        ("k".into(), "secret-value".into()),
                    ]),
                ),
                "parameter 1: a map has a duplicate key",
            ),
        ] {
            match params.into_core() {
                Err(GlideError::Request(msg)) => {
                    assert!(msg.contains(expected), "{msg}");
                    assert!(!msg.contains("secret-value"), "{msg}");
                }
                other => panic!("expected a request error, got {other:?}"),
            }
        }
        assert!(crate::params! { "ok" => 1 }.into_core().is_ok());
    }

    #[test]
    fn deep_values_are_refused_without_overflowing_the_stack() {
        fn nested(depth: usize) -> GraphParam {
            let mut value = GraphParam::Null;
            for _ in 0..depth {
                value = GraphParam::List(vec![value]);
            }
            value
        }
        // 100 levels pass; 101 are refused by core, deeper ones here, and a
        // value nested thousands deep is refused rather than overflowing the
        // stack while it is converted.
        assert!(
            GraphParams::new()
                .param("ok", nested(100))
                .into_core()
                .is_ok()
        );
        for depth in [101, 102, 5000] {
            match GraphParams::new().param("deep", nested(depth)).into_core() {
                Err(GlideError::Request(msg)) => {
                    assert!(
                        msg.contains("parameter 1: a list or map is nested more than 100 levels"),
                        "{depth}: {msg}"
                    )
                }
                other => panic!("{depth}: expected a request error, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_value_nested_far_too_deep_is_freed_without_overflowing_the_stack() {
        // Dropped as usual, 100,000 levels take a call each and overflow a
        // 256 KiB stack, aborting the process.
        let refused = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let deep =
                    (0..100_000).fold(GraphParam::Null, |inner, _| GraphParam::List(vec![inner]));
                GraphParams::new().param("deep", deep).into_core().is_err()
            })
            .unwrap()
            .join()
            .unwrap();
        assert!(refused);
    }
}
