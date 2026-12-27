// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Server-wide graph commands: listing graphs and FalkorDB's configuration.

use crate::ValkeyResult;
use crate::error::GlideError;
use crate::value::{FromValkeyValue, ValkeyValue};
use crate::write::ToSingleValkeyArg;
use glide_core::graph::GraphAdminCommand;
use std::collections::HashMap;

/// A server-wide graph request: glide-core's `GraphAdminCommand`. Only
/// [`super::GraphCommands`] builds one, so nothing else reaches
/// `send_graph_admin_command` through [`super::GraphDispatch`].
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

    pub(super) fn config_set<V: ToSingleValkeyArg>(name: &str, value: V) -> ValkeyResult<Self> {
        let mut args = value.to_valkey_args().into_iter();
        let (Some(value), None) = (args.next(), args.next()) else {
            return Err(GlideError::Request(
                "a config value must be exactly one argument".into(),
            ));
        };
        Ok(GraphAdminRequest {
            command: GraphAdminCommand::config_set(name, value),
        })
    }

    pub(crate) fn into_command(self) -> GraphAdminCommand {
        self.command
    }
}

/// A reply that is one value, or one value per node: what a routed call
/// returns on a cluster client. A route to one node (`RandomNode`, `SlotKey`,
/// `SlotId`, `ByAddress`), or any route on a standalone client, gives
/// `Single`; a route to several (`AllNodes`, `AllPrimaries`) gives `PerNode`,
/// keyed by each node's address (`host:port`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterValue<T> {
    /// The one node's value.
    Single(T),
    /// Each node's value, by address.
    PerNode(HashMap<String, T>),
}

impl<T> ClusterValue<T> {
    /// The value, if the reply came from one node.
    pub fn single(self) -> Option<T> {
        match self {
            ClusterValue::Single(value) => Some(value),
            ClusterValue::PerNode(_) => None,
        }
    }

    /// The values by node address, if the reply came from several.
    pub fn per_node(self) -> Option<HashMap<String, T>> {
        match self {
            ClusterValue::Single(_) => None,
            ClusterValue::PerNode(values) => Some(values),
        }
    }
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
        other => Err(GlideError::Request(format!(
            "unexpected GRAPH.CONFIG GET reply: {other:?}"
        ))),
    }
}

/// A routed `GRAPH.CONFIG GET` reply: glide-core returns one node's
/// `{name: value}` map, or under a multi-node route a map from each node's
/// address to such a map. A field's value is never a map, so a map of maps is
/// the per-node form.
pub(super) fn routed_config_value<T: FromValkeyValue>(
    reply: ValkeyValue,
) -> ValkeyResult<ClusterValue<T>> {
    let per_node = matches!(&reply, ValkeyValue::Map(entries)
        if !entries.is_empty() && entries.iter().all(|(_, v)| matches!(v, ValkeyValue::Map(_))));
    if !per_node {
        return config_value(reply).map(ClusterValue::Single);
    }
    let ValkeyValue::Map(entries) = reply else {
        unreachable!("checked above")
    };
    entries
        .into_iter()
        .map(|(address, map)| {
            Ok((
                String::from_owned_valkey_value(address)?,
                config_value(map)?,
            ))
        })
        .collect::<ValkeyResult<HashMap<_, _>>>()
        .map(ClusterValue::PerNode)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn bulk(text: &str) -> ValkeyValue {
        ValkeyValue::BulkString(Bytes::copy_from_slice(text.as_bytes()))
    }

    fn one(name: &str, value: ValkeyValue) -> ValkeyValue {
        ValkeyValue::Map(vec![(bulk(name), value)])
    }

    #[test]
    fn a_config_reply_gives_its_one_value() {
        let value: i64 = config_value(one("TIMEOUT", ValkeyValue::Int(5))).unwrap();
        assert_eq!(value, 5);
        let text: String = config_value(one("IMPORT_FOLDER", bulk("/import/"))).unwrap();
        assert_eq!(text, "/import/");
        let all = ValkeyValue::Map(vec![
            (bulk("A"), ValkeyValue::Int(1)),
            (bulk("B"), ValkeyValue::Int(2)),
        ]);
        let err = config_value::<i64>(all).unwrap_err();
        assert!(err.to_string().contains("graph_config_get_all"), "{err}");
    }

    #[test]
    fn a_routed_config_reply_is_single_or_per_node() {
        let single = routed_config_value::<i64>(one("TIMEOUT", ValkeyValue::Int(5))).unwrap();
        assert_eq!(single, ClusterValue::Single(5));
        let per_node = ValkeyValue::Map(vec![
            (bulk("10.0.0.1:6379"), one("TIMEOUT", ValkeyValue::Int(5))),
            (bulk("10.0.0.2:6379"), one("TIMEOUT", ValkeyValue::Int(6))),
        ]);
        let expected = HashMap::from([
            ("10.0.0.1:6379".to_string(), 5),
            ("10.0.0.2:6379".to_string(), 6),
        ]);
        assert_eq!(
            routed_config_value::<i64>(per_node).unwrap(),
            ClusterValue::PerNode(expected)
        );
    }
}
