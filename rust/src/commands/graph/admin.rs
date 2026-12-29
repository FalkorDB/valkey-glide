// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Server-wide graph commands: listing graphs, FalkorDB's configuration and
//! UDF libraries.

use crate::ValkeyResult;
use crate::error::GlideError;
use crate::routes::Route;
use crate::types::ClusterValue;
use crate::value::{FromValkeyValue, ValkeyValue};
use bytes::Bytes;
use glide_core::graph::GraphAdminCommand;
use std::collections::HashMap;

/// A server-wide graph request: glide-core's `GraphAdminCommand`. Only the
/// graph command traits (`GraphCommands`, `GraphCommandsSync`) build one, so
/// nothing else reaches `send_graph_admin_command` through
/// [`super::GraphClient`].
#[doc(hidden)]
pub struct GraphAdminRequest {
    command: GraphAdminCommand,
}

impl GraphAdminRequest {
    pub(super) fn list() -> Self {
        GraphAdminRequest {
            command: GraphAdminCommand::list(),
        }
    }

    pub(super) fn config_get(name: &str) -> Self {
        GraphAdminRequest {
            command: GraphAdminCommand::config_get(name),
        }
    }

    pub(super) fn config_set<V: GraphConfigValue>(name: &str, value: V) -> Self {
        GraphAdminRequest {
            command: GraphAdminCommand::config_set(name, value.into_config_arg()),
        }
    }

    /// `GRAPH.UDF LOAD`. glide-core refuses a library name the server would
    /// misread (a NUL byte, or `REPLACE` without `replace`) before sending.
    pub(super) fn udf_load(
        library: &str,
        script: &str,
        options: UdfLoadOptions,
    ) -> ValkeyResult<Self> {
        // Destructured so that a new option fails to compile until it is sent.
        let UdfLoadOptions { replace } = options;
        GraphAdminCommand::udf_load(library, script, replace)
            .map(|command| GraphAdminRequest { command })
            .map_err(GlideError::from_redis_error)
    }

    /// `GRAPH.UDF LIST`. glide-core refuses a filter the server would misread
    /// (a NUL byte, or a library named `WITHCODE`) before sending.
    pub(super) fn udf_list(options: UdfListOptions) -> ValkeyResult<Self> {
        let UdfListOptions { library, with_code } = options;
        GraphAdminCommand::udf_list(library.as_deref().map(str::as_bytes), with_code)
            .map(|command| GraphAdminRequest { command })
            .map_err(GlideError::from_redis_error)
    }

    /// `GRAPH.UDF DELETE`. glide-core refuses a NUL byte in the name.
    pub(super) fn udf_delete(library: &str) -> ValkeyResult<Self> {
        GraphAdminCommand::udf_delete(library)
            .map(|command| GraphAdminRequest { command })
            .map_err(GlideError::from_redis_error)
    }

    pub(super) fn udf_flush() -> Self {
        GraphAdminRequest {
            command: GraphAdminCommand::udf_flush(),
        }
    }

    pub(crate) fn into_command(self) -> GraphAdminCommand {
        self.command
    }
}

/// Options for [`super::GraphCommands::graph_udf_load`]. Start from
/// `UdfLoadOptions::default()` and set options with its methods:
///
/// ```
/// let options = glide::UdfLoadOptions::default().replace(true);
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct UdfLoadOptions {
    replace: bool,
}

impl UdfLoadOptions {
    /// Replace a library of the same name (`REPLACE`). Without it, loading a
    /// library that exists fails with FalkorDB's error. A script that fails
    /// to load leaves the old library in place.
    pub fn replace(mut self, replace: bool) -> Self {
        self.replace = replace;
        self
    }
}

/// Options for [`super::GraphCommands::graph_udf_list`]. Start from
/// `UdfListOptions::default()`, which lists every library without its code:
///
/// ```
/// let options = glide::UdfListOptions::default().library("mylib").with_code(true);
/// ```
///
/// Debug output hides the library name, which can be private.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct UdfListOptions {
    library: Option<String>,
    with_code: bool,
}

impl std::fmt::Debug for UdfListOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UdfListOptions")
            .field(
                "library",
                &self.library.as_ref().map(|_| format_args!("<redacted>")),
            )
            .field("with_code", &self.with_code)
            .finish()
    }
}

impl UdfListOptions {
    /// List only the library named `library`: none if no library has that
    /// name. A library named `WITHCODE` (any case) can't be listed by name,
    /// as FalkorDB reads the name as its flag; the call fails before sending.
    pub fn library(mut self, library: impl Into<String>) -> Self {
        self.library = Some(library.into());
        self
    }

    /// Include each library's script (`WITHCODE`).
    pub fn with_code(mut self, with_code: bool) -> Self {
        self.with_code = with_code;
        self
    }
}

/// A UDF library, as [`super::GraphCommands::graph_udf_list`] lists it.
/// `#[non_exhaustive]` with public fields: FalkorDB may add fields, and the
/// parser ignores keys it doesn't know until this type carries them.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GraphUdfLibrary {
    /// The library's name.
    pub name: String,
    /// The names of the functions the library registers, as FalkorDB lists
    /// them.
    pub functions: Vec<String>,
    /// The library's script, with [`UdfListOptions::with_code`] only.
    pub code: Option<String>,
}

/// The error for a `GRAPH.UDF LIST` reply glide-core never returns. It says
/// what was wrong, never a value: names and scripts can be private.
fn udf_error(what: &str) -> GlideError {
    GlideError::Request(format!("unexpected GRAPH.UDF LIST reply: {what}"))
}

fn udf_text(value: ValkeyValue, what: &str) -> ValkeyResult<String> {
    match value {
        ValkeyValue::BulkString(bytes) => {
            String::from_utf8(bytes.into()).map_err(|_| udf_error(&format!("{what} is not UTF-8")))
        }
        ValkeyValue::SimpleString(text) => Ok(text),
        _ => Err(udf_error(&format!("{what} is not a string"))),
    }
}

/// One library of a `GRAPH.UDF LIST` reply: glide-core's map with
/// `library_name`, `functions` and, with `WITHCODE`, `library_code`. Keys it
/// doesn't know, strings or not, are ignored, so a field FalkorDB adds later
/// doesn't fail the call.
fn udf_library(entry: ValkeyValue) -> ValkeyResult<GraphUdfLibrary> {
    let ValkeyValue::Map(pairs) = entry else {
        return Err(udf_error("a library is not a map"));
    };
    let (mut name, mut functions, mut code) = (None, None, None);
    for (key, value) in pairs {
        let key = match &key {
            ValkeyValue::BulkString(bytes) => bytes.as_ref(),
            ValkeyValue::SimpleString(text) => text.as_bytes(),
            // Not a key this client knows, like any other.
            _ => continue,
        };
        match key {
            b"library_name" => name = Some(udf_text(value, "a library name")?),
            b"functions" => {
                let ValkeyValue::Array(items) = value else {
                    return Err(udf_error("a library's functions are not an array"));
                };
                functions = Some(
                    items
                        .into_iter()
                        .map(|item| udf_text(item, "a function name"))
                        .collect::<ValkeyResult<Vec<_>>>()?,
                );
            }
            b"library_code" => code = Some(udf_text(value, "a library's code")?),
            _ => {}
        }
    }
    match (name, functions) {
        (Some(name), Some(functions)) => Ok(GraphUdfLibrary {
            name,
            functions,
            code,
        }),
        _ => Err(udf_error("a library has no library_name or functions")),
    }
}

/// A `GRAPH.UDF LIST` reply: glide-core's array with one map per library.
pub(super) fn udf_libraries(reply: ValkeyValue) -> ValkeyResult<Vec<GraphUdfLibrary>> {
    match reply {
        ValkeyValue::Array(entries) => entries.into_iter().map(udf_library).collect(),
        _ => Err(udf_error("not an array")),
    }
}

impl super::GraphClient {
    /// Sends a server-wide request to glide-core's
    /// `Client::send_graph_admin_command` on the nodes `route` names, or by
    /// the command's own routing without one. glide-core checks each node's
    /// reply for `QUEUED`, then merges a multi-node route's replies as the
    /// command's policy would.
    pub(crate) async fn admin(
        mut self,
        request: GraphAdminRequest,
        route: Option<Route>,
    ) -> ValkeyResult<ValkeyValue> {
        let routing = route.map(|r| r.to_routing_info(None));
        let value = self
            .0
            .send_graph_admin_command(&request.into_command(), routing)
            .await
            .map_err(GlideError::from_redis_error)?;
        ValkeyValue::from_redis(value)
    }
}

mod sealed {
    pub trait Sealed {}
}

/// A value [`super::GraphCommands::graph_config_set`] can send: an integer,
/// sent as its decimal text, or text as it is. FalkorDB's settings are
/// integers or text; a `bool` or a float isn't one, so it doesn't compile
/// rather than go as `1` or `0.5`. Sealed: the client implements it.
///
/// ```
/// fn send<V: glide::GraphConfigValue>(_: V) {}
/// send(1_000);
/// send("yes");
/// ```
///
/// ```compile_fail
/// fn send<V: glide::GraphConfigValue>(_: V) {}
/// send(true);
/// ```
pub trait GraphConfigValue: sealed::Sealed {
    #[doc(hidden)]
    fn into_config_arg(self) -> Vec<u8>;
}

macro_rules! integer_config_value {
    ($($t:ty),*) => {$(
        impl sealed::Sealed for $t {}
        impl GraphConfigValue for $t {
            fn into_config_arg(self) -> Vec<u8> {
                self.to_string().into_bytes()
            }
        }
    )*};
}

integer_config_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

macro_rules! text_config_value {
    ($($t:ty),*) => {$(
        impl sealed::Sealed for $t {}
        impl GraphConfigValue for $t {
            fn into_config_arg(self) -> Vec<u8> {
                AsRef::<[u8]>::as_ref(&self).to_vec()
            }
        }
    )*};
}

text_config_value!(&str, String, &String, &[u8], Vec<u8>, Bytes);

/// The error for a reply glide-core never returns for `GRAPH.CONFIG GET`. It
/// names the reply's type only, not its contents.
fn unexpected(reply: &ValkeyValue) -> GlideError {
    let kind = match reply {
        ValkeyValue::Map(_) => "a map",
        ValkeyValue::Array(_) => "an array",
        _ => "a non-map value",
    };
    GlideError::Request(format!("unexpected GRAPH.CONFIG GET reply: {kind}"))
}

/// The one value of a `GRAPH.CONFIG GET` reply for a single field, which
/// glide-core returns as a map from the field's name to its value.
pub(super) fn config_value<T: FromValkeyValue>(reply: ValkeyValue) -> ValkeyResult<T> {
    match reply {
        ValkeyValue::Map(mut entries) if entries.len() == 1 => {
            let (_, value) = entries.pop().expect("one entry");
            T::from_owned_valkey_value(value)
        }
        ValkeyValue::Map(entries) => Err(GlideError::Request(format!(
            "graph_config_get reads one field, got {}; use graph_config_get_all for every field",
            entries.len()
        ))),
        other => Err(unexpected(&other)),
    }
}

/// A routed `GRAPH.CONFIG GET` reply: glide-core returns one node's
/// `{name: value}` map, or under a multi-node route a map from each node's
/// address to such a map. A field's value is never a map, so a non-empty map
/// of maps is the per-node form. `read` turns one node's map into its value.
pub(super) fn routed_config_value<T>(
    reply: ValkeyValue,
    read: fn(ValkeyValue) -> ValkeyResult<T>,
) -> ValkeyResult<ClusterValue<T>> {
    match reply {
        ValkeyValue::Map(entries)
            if !entries.is_empty()
                && entries
                    .iter()
                    .all(|(_, v)| matches!(v, ValkeyValue::Map(_))) =>
        {
            entries
                .into_iter()
                .map(|(address, map)| Ok((String::from_owned_valkey_value(address)?, read(map)?)))
                .collect::<ValkeyResult<HashMap<_, _>>>()
                .map(ClusterValue::PerNode)
        }
        single => read(single).map(ClusterValue::Single),
    }
}

/// Every field of a `GRAPH.CONFIG GET *` reply, by name.
pub(super) fn config_map(reply: ValkeyValue) -> ValkeyResult<HashMap<String, ValkeyValue>> {
    match reply {
        ValkeyValue::Map(_) => HashMap::from_owned_valkey_value(reply),
        other => Err(unexpected(&other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> ValkeyValue {
        ValkeyValue::BulkString(Bytes::copy_from_slice(text.as_bytes()))
    }

    fn one(name: &str, value: ValkeyValue) -> ValkeyValue {
        ValkeyValue::Map(vec![(bulk(name), value)])
    }

    fn request_error(result: ValkeyResult<impl std::fmt::Debug>) -> String {
        match result {
            Err(GlideError::Request(message)) => message,
            other => panic!("expected a request error, got {other:?}"),
        }
    }

    #[test]
    fn a_config_value_is_sent_as_its_text() {
        assert_eq!(1000i64.into_config_arg(), b"1000");
        assert_eq!((-1i32).into_config_arg(), b"-1");
        assert_eq!(u64::MAX.into_config_arg(), u64::MAX.to_string().as_bytes());
        assert_eq!("yes".into_config_arg(), b"yes");
        assert_eq!(Bytes::from_static(b"\xff").into_config_arg(), b"\xff");
    }

    #[test]
    fn a_config_reply_gives_its_one_value() {
        let value: i64 = config_value(one("TIMEOUT", ValkeyValue::Int(5))).unwrap();
        assert_eq!(value, 5);
        let text: String = config_value(one("IMPORT_FOLDER", bulk("/import/"))).unwrap();
        assert_eq!(text, "/import/");
    }

    #[test]
    fn a_config_reply_with_several_fields_points_to_get_all() {
        let all = ValkeyValue::Map(vec![
            (bulk("A"), ValkeyValue::Int(1)),
            (bulk("B"), ValkeyValue::Int(2)),
        ]);
        let message = request_error(config_value::<i64>(all));
        assert!(message.contains("graph_config_get_all"), "{message}");
        let message = request_error(config_value::<i64>(ValkeyValue::Map(vec![])));
        assert!(message.contains("got 0"), "{message}");
    }

    #[test]
    fn an_unexpected_config_reply_names_its_type_only() {
        let reply = ValkeyValue::Array(vec![bulk("secret"), ValkeyValue::Int(1)]);
        let message = request_error(config_value::<i64>(reply.clone()));
        assert_eq!(message, "unexpected GRAPH.CONFIG GET reply: an array");
        let message = request_error(config_map(reply));
        assert!(!message.contains("secret"), "{message}");
    }

    #[test]
    fn a_routed_config_reply_from_one_node_is_single() {
        let single =
            routed_config_value::<i64>(one("TIMEOUT", ValkeyValue::Int(5)), config_value).unwrap();
        assert_eq!(single, ClusterValue::Single(5));
    }

    #[test]
    fn a_routed_config_reply_from_several_nodes_is_per_node() {
        let per_node = ValkeyValue::Map(vec![
            (bulk("10.0.0.1:6379"), one("TIMEOUT", ValkeyValue::Int(5))),
            (bulk("10.0.0.2:6379"), one("TIMEOUT", ValkeyValue::Int(6))),
        ]);
        let expected = HashMap::from([
            ("10.0.0.1:6379".to_string(), 5),
            ("10.0.0.2:6379".to_string(), 6),
        ]);
        assert_eq!(
            routed_config_value::<i64>(per_node, config_value).unwrap(),
            ClusterValue::PerNode(expected)
        );
    }

    #[test]
    fn a_routed_reply_with_a_node_holding_several_fields_fails() {
        let all = ValkeyValue::Map(vec![
            (bulk("A"), ValkeyValue::Int(1)),
            (bulk("B"), ValkeyValue::Int(2)),
        ]);
        let per_node = ValkeyValue::Map(vec![(bulk("10.0.0.1:6379"), all)]);
        let message = request_error(routed_config_value::<i64>(per_node, config_value));
        assert!(message.contains("graph_config_get_all"), "{message}");
    }

    #[test]
    fn an_empty_routed_reply_is_an_error_not_an_empty_per_node_map() {
        let message = request_error(routed_config_value::<i64>(
            ValkeyValue::Map(vec![]),
            config_value,
        ));
        assert!(message.contains("got 0"), "{message}");
    }

    #[test]
    fn a_routed_get_all_reply_is_each_nodes_fields() {
        let fields = || {
            ValkeyValue::Map(vec![
                (bulk("A"), ValkeyValue::Int(1)),
                (bulk("B"), bulk("x")),
            ])
        };
        let single = routed_config_value(fields(), config_map)
            .unwrap()
            .single()
            .unwrap();
        assert_eq!(single.get("B"), Some(&bulk("x")));
        let per_node = ValkeyValue::Map(vec![(bulk("10.0.0.1:6379"), fields())]);
        let by_node = routed_config_value(per_node, config_map)
            .unwrap()
            .per_node()
            .unwrap();
        assert_eq!(
            by_node["10.0.0.1:6379"].get("A"),
            Some(&ValkeyValue::Int(1))
        );
    }
}

#[cfg(test)]
mod udf_tests {
    use super::*;

    fn bulk(text: &str) -> ValkeyValue {
        ValkeyValue::BulkString(Bytes::copy_from_slice(text.as_bytes()))
    }

    fn library(code: Option<&str>) -> ValkeyValue {
        let mut pairs = vec![
            (bulk("library_name"), bulk("lib")),
            (
                ValkeyValue::SimpleString("functions".into()),
                ValkeyValue::Array(vec![bulk("f"), bulk("g")]),
            ),
        ];
        if let Some(code) = code {
            pairs.push((bulk("library_code"), bulk(code)));
        }
        ValkeyValue::Map(pairs)
    }

    fn request_error(result: ValkeyResult<impl std::fmt::Debug>) -> String {
        match result {
            Err(GlideError::Request(message)) => message,
            other => panic!("expected a request error, got {other:?}"),
        }
    }

    #[test]
    fn udf_load_options_set_the_replace_flag() {
        let plain = GraphAdminRequest::udf_load("lib", "code", UdfLoadOptions::default());
        assert_eq!(
            plain.unwrap().into_command(),
            GraphAdminCommand::udf_load("lib", "code", false).unwrap()
        );
        let replace =
            GraphAdminRequest::udf_load("lib", "code", UdfLoadOptions::default().replace(true));
        assert_eq!(
            replace.unwrap().into_command(),
            GraphAdminCommand::udf_load("lib", "code", true).unwrap()
        );
    }

    #[test]
    fn udf_list_options_set_the_filter_and_the_code_flag() {
        let every = GraphAdminRequest::udf_list(UdfListOptions::default());
        assert_eq!(
            every.unwrap().into_command(),
            GraphAdminCommand::udf_list(None, false).unwrap()
        );
        let one = UdfListOptions::default().library("lib").with_code(true);
        assert_eq!(
            GraphAdminRequest::udf_list(one).unwrap().into_command(),
            GraphAdminCommand::udf_list(Some(b"lib"), true).unwrap()
        );
    }

    #[test]
    fn udf_delete_builds_its_command() {
        assert_eq!(
            GraphAdminRequest::udf_delete("lib").unwrap().into_command(),
            GraphAdminCommand::udf_delete("lib").unwrap()
        );
    }

    #[test]
    fn udf_flush_builds_its_command() {
        assert_eq!(
            GraphAdminRequest::udf_flush().into_command(),
            GraphAdminCommand::udf_flush()
        );
    }

    #[test]
    fn a_library_name_core_refuses_is_a_request_error() {
        let list = GraphAdminRequest::udf_list(UdfListOptions::default().library("withcode"));
        assert!(request_error(list.map(|_| ())).contains("WITHCODE"));
        let load = GraphAdminRequest::udf_load("REPLACE", "code", UdfLoadOptions::default());
        assert!(request_error(load.map(|_| ())).contains("REPLACE"));
        let delete = GraphAdminRequest::udf_delete("a\0b");
        assert!(request_error(delete.map(|_| ())).contains("NUL"));
    }

    #[test]
    fn udf_list_options_debug_hides_the_library_name() {
        let options = UdfListOptions::default()
            .library("secret_lib")
            .with_code(true);
        assert_eq!(
            format!("{options:?}"),
            "UdfListOptions { library: Some(<redacted>), with_code: true }"
        );
        assert_eq!(
            format!("{:?}", UdfListOptions::default()),
            "UdfListOptions { library: None, with_code: false }"
        );
    }

    #[test]
    fn a_udf_list_reply_becomes_libraries() {
        let reply = ValkeyValue::Array(vec![library(None), library(Some("code"))]);
        let libraries = udf_libraries(reply).unwrap();
        let expected = |code: Option<&str>| GraphUdfLibrary {
            name: "lib".into(),
            functions: vec!["f".into(), "g".into()],
            code: code.map(String::from),
        };
        assert_eq!(libraries, [expected(None), expected(Some("code"))]);
    }

    #[test]
    fn an_empty_udf_list_reply_has_no_library() {
        assert_eq!(udf_libraries(ValkeyValue::Array(vec![])).unwrap(), []);
    }

    #[test]
    fn a_udf_list_reply_takes_simple_strings_as_text() {
        let entry = ValkeyValue::Map(vec![
            (
                bulk("library_name"),
                ValkeyValue::SimpleString("lib".into()),
            ),
            (bulk("functions"), ValkeyValue::Array(vec![])),
        ]);
        let libraries = udf_libraries(ValkeyValue::Array(vec![entry])).unwrap();
        assert_eq!(libraries[0].name, "lib");
    }

    #[test]
    fn a_udf_list_reply_ignores_keys_it_does_not_know() {
        let ValkeyValue::Map(mut pairs) = library(None) else {
            unreachable!()
        };
        pairs.push((bulk("added_later"), ValkeyValue::Int(1)));
        pairs.push((ValkeyValue::Int(7), bulk("not a string key")));
        let libraries = udf_libraries(ValkeyValue::Array(vec![ValkeyValue::Map(pairs)]));
        assert_eq!(libraries.unwrap()[0].name, "lib");
    }

    #[test]
    fn an_unexpected_udf_list_reply_names_no_value() {
        let secret = || bulk("secret");
        let not_utf8 = || ValkeyValue::BulkString(Bytes::from_static(b"secret\xff"));
        let with = |key: &str, value: ValkeyValue| {
            ValkeyValue::Array(vec![ValkeyValue::Map(vec![
                (bulk("library_name"), secret()),
                (bulk("functions"), ValkeyValue::Array(vec![])),
                (bulk(key), value),
            ])])
        };
        let cases = [
            (secret(), "not an array"),
            (ValkeyValue::Array(vec![secret()]), "a library is not a map"),
            (
                ValkeyValue::Array(vec![ValkeyValue::Map(vec![(
                    bulk("library_name"),
                    secret(),
                )])]),
                "a library has no library_name or functions",
            ),
            (
                with("functions", secret()),
                "a library's functions are not an array",
            ),
            (
                with("library_code", ValkeyValue::Int(1)),
                "a library's code is not a string",
            ),
            (
                with("library_name", ValkeyValue::Int(1)),
                "a library name is not a string",
            ),
            (
                with("functions", ValkeyValue::Array(vec![not_utf8()])),
                "a function name is not UTF-8",
            ),
            (
                with("library_code", not_utf8()),
                "a library's code is not UTF-8",
            ),
            (
                with("library_name", not_utf8()),
                "a library name is not UTF-8",
            ),
        ];
        for (reply, what) in cases {
            let message = request_error(udf_libraries(reply));
            assert_eq!(message, format!("unexpected GRAPH.UDF LIST reply: {what}"));
        }
    }
}
