// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Server-wide graph commands: listing graphs and FalkorDB's configuration.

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

    pub(crate) fn into_command(self) -> GraphAdminCommand {
        self.command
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
