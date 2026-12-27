// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Server-wide graph commands: `GRAPH.LIST`, `GRAPH.CONFIG GET` and
//! `GRAPH.CONFIG SET`.
//!
//! They name no graph. Without a route, the routing table sends them where
//! GLIDE sends its own `KEYS` and `CONFIG GET` / `CONFIG SET`: `GRAPH.LIST` to
//! every primary, merged into one array; `GRAPH.CONFIG GET` to a random node;
//! `GRAPH.CONFIG SET` to every node, replicas included, since FalkorDB neither
//! replicates nor persists it. A route sends them elsewhere, and a multi-node
//! route combines the replies as the command's own policy says.
//!
//! What core returns, the same for every binding:
//!
//! - `GRAPH.LIST`: the graph names, an array of bulk strings.
//! - `GRAPH.CONFIG GET name`: a map from the field's name to its value, an
//!   integer or a bulk string; `*` gives every field. FalkorDB replies with a
//!   `[name, value]` pair, or an array of them for `*`, in both protocols.
//!   With a multi-node route, a map from each node's address to that map.
//! - `GRAPH.CONFIG SET name value`: `OK`.
//!
//! Server errors, such as an unknown field or one that can't be set at run
//! time, are returned unchanged.

use redis::cluster_routing::{ResponsePolicy, Routable, RoutingInfo};
use redis::{Cmd, RedisResult, Value, cmd};

use super::{GraphError, GraphResult, argument_error};
use crate::client::value_conversion::{ExpectedReturnType, convert_to_expected_type};

/// Which server-wide command a typed graph call runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GraphAdminKind {
    /// `GRAPH.LIST`
    List,
    /// `GRAPH.CONFIG GET name`
    ConfigGet,
    /// `GRAPH.CONFIG SET name value`
    ConfigSet,
}

impl GraphAdminKind {
    const ALL: [GraphAdminKind; 3] = [
        GraphAdminKind::List,
        GraphAdminKind::ConfigGet,
        GraphAdminKind::ConfigSet,
    ];

    /// The command and its subcommand word, the one place each is spelled.
    fn words(self) -> &'static [&'static str] {
        match self {
            GraphAdminKind::List => &["GRAPH.LIST"],
            GraphAdminKind::ConfigGet => &["GRAPH.CONFIG", "GET"],
            GraphAdminKind::ConfigSet => &["GRAPH.CONFIG", "SET"],
        }
    }

    /// The arguments the caller adds after the command words.
    fn arguments(self) -> &'static str {
        match self {
            GraphAdminKind::List => "no arguments",
            GraphAdminKind::ConfigGet => "a field name",
            GraphAdminKind::ConfigSet => "a field name and a value",
        }
    }

    fn argument_count(self) -> usize {
        match self {
            GraphAdminKind::List => 0,
            GraphAdminKind::ConfigGet => 1,
            GraphAdminKind::ConfigSet => 2,
        }
    }

    /// The kind of a marked command, matched on its words exactly; `None` for
    /// an unmarked command or a typed query.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        Self::ALL.into_iter().find(|kind| {
            kind.words()
                .iter()
                .enumerate()
                .all(|(i, word)| cmd.arg_idx(i) == Some(word.as_bytes()))
        })
    }
}

/// The command for `kind`, marked as a typed graph call, as
/// `RequestType::get_command` builds the graph request types. The caller adds
/// the arguments; [`check`] counts them.
pub(crate) fn typed_admin_command(kind: GraphAdminKind) -> Cmd {
    let (name, rest) = kind.words().split_first().expect("a command name");
    let mut cmd = cmd(name);
    for word in rest {
        cmd.arg(*word);
    }
    cmd.set_typed_graph_call(true);
    cmd
}

/// A server-wide graph command for `Client::send_graph_admin_command`.
///
/// No argument is checked: FalkorDB compares a field name in full and
/// refuses a value it can't parse, so a NUL byte or an unknown name comes back
/// as the server's error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphAdminCommand {
    kind: GraphAdminKind,
    args: Vec<Vec<u8>>,
}

impl GraphAdminCommand {
    /// `GRAPH.LIST`: the names of the graphs.
    pub fn list() -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::List,
            args: Vec::new(),
        }
    }

    /// `GRAPH.CONFIG GET name`: a field's value, or every field's for `*`.
    pub fn config_get(name: impl Into<Vec<u8>>) -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::ConfigGet,
            args: vec![name.into()],
        }
    }

    /// `GRAPH.CONFIG SET name value`.
    pub fn config_set(name: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::ConfigSet,
            args: vec![name.into(), value.into()],
        }
    }

    pub(crate) fn kind(&self) -> GraphAdminKind {
        self.kind
    }

    /// The server command, unmarked: the caller sends it down the admin path
    /// directly.
    pub(crate) fn to_cmd(&self) -> Cmd {
        let (name, rest) = self.kind.words().split_first().expect("a command name");
        let mut cmd = cmd(name);
        for word in rest {
            cmd.arg(*word);
        }
        for arg in &self.args {
            cmd.arg(arg.as_slice());
        }
        cmd
    }
}

/// Checks that a marked command from the bindings has the arguments its kind
/// takes. The server would refuse a wrong count too; checking first keeps
/// such a call from being sent at all, as for queries.
pub(crate) fn check(kind: GraphAdminKind, cmd: &Cmd) -> GraphResult<()> {
    let given = cmd.args_iter().len() - kind.words().len();
    if given != kind.argument_count() {
        return Err(argument_error(format!(
            "{} takes {}, got {given} arguments",
            kind.words().join(" "),
            kind.arguments()
        )));
    }
    Ok(())
}

/// `routing` with a multi-node route's reply policy set from the command, as
/// the bindings' route conversion sets it, so a Rust caller's route merges
/// `GRAPH.LIST` and checks every node's `GRAPH.CONFIG SET` the same way.
pub(crate) fn with_command_policy(cmd: &Cmd, routing: Option<RoutingInfo>) -> Option<RoutingInfo> {
    match routing {
        Some(RoutingInfo::MultiNode((nodes, _))) => {
            let policy = cmd
                .command()
                .and_then(|name| ResponsePolicy::for_command(&name));
            Some(RoutingInfo::MultiNode((nodes, policy)))
        }
        other => other,
    }
}

/// Shapes the reply of `kind` as the module doc says: a `GRAPH.CONFIG GET`
/// pair, or array of pairs, becomes a map, on each node of a multi-node
/// reply; other replies are returned as they are.
pub(crate) fn shape(kind: GraphAdminKind, reply: Value) -> GraphResult<Value> {
    if kind != GraphAdminKind::ConfigGet {
        return Ok(reply);
    }
    // GLIDE's own `CONFIG GET` conversion: a map of per-node arrays is
    // converted node by node, an array is converted itself.
    let map = ExpectedReturnType::Map {
        key_type: &None,
        value_type: &None,
    };
    let expected = ExpectedReturnType::SingleOrMultiNode(&Some(map), Some(&is_array));
    convert(reply, expected)
}

fn is_array(value: Value) -> bool {
    matches!(value, Value::Array(_))
}

fn convert(reply: Value, expected: ExpectedReturnType) -> GraphResult<Value> {
    let converted: RedisResult<Value> = convert_to_expected_type(reply, Some(expected));
    converted.map_err(|err| GraphError::Undecodable(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::cluster_routing::{MultipleNodeRoutingInfo, SingleNodeRoutingInfo};
    use redis::{ErrorKind, RedisError};

    fn args(cmd: &Cmd) -> Vec<Vec<u8>> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => b.to_vec(),
                redis::Arg::Cursor => b"<cursor>".to_vec(),
            })
            .collect()
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec().into())
    }

    #[test]
    fn an_admin_command_builds_its_server_command() {
        let cases: [(GraphAdminCommand, &[&str]); 3] = [
            (GraphAdminCommand::list(), &["GRAPH.LIST"]),
            (
                GraphAdminCommand::config_get("TIMEOUT"),
                &["GRAPH.CONFIG", "GET", "TIMEOUT"],
            ),
            (
                GraphAdminCommand::config_set("TIMEOUT", "5"),
                &["GRAPH.CONFIG", "SET", "TIMEOUT", "5"],
            ),
        ];
        for (command, expected) in cases {
            let cmd = command.to_cmd();
            let expected: Vec<Vec<u8>> = expected.iter().map(|w| w.as_bytes().to_vec()).collect();
            assert_eq!(args(&cmd), expected);
            assert!(!cmd.is_typed_graph_call(), "{command:?}");
        }
    }

    #[test]
    fn only_a_marked_admin_command_has_an_admin_kind() {
        for kind in GraphAdminKind::ALL {
            let marked = typed_admin_command(kind);
            assert!(marked.is_typed_graph_call());
            assert_eq!(GraphAdminKind::of(&marked), Some(kind));
            let mut unmarked = marked.clone();
            unmarked.set_typed_graph_call(false);
            assert_eq!(GraphAdminKind::of(&unmarked), None, "{kind:?}");
        }
        let mut help = cmd("GRAPH.CONFIG");
        help.arg("HELP").set_typed_graph_call(true);
        assert_eq!(GraphAdminKind::of(&help), None);
        let query = super::super::typed_command(super::super::GraphQueryKind::Query);
        assert_eq!(GraphAdminKind::of(&query), None);
    }

    #[test]
    fn check_counts_the_arguments_of_each_kind() {
        let with = |kind, extra: &[&str]| {
            let mut cmd = typed_admin_command(kind);
            for arg in extra {
                cmd.arg(*arg);
            }
            check(kind, &cmd)
        };
        assert!(with(GraphAdminKind::List, &[]).is_ok());
        assert!(with(GraphAdminKind::ConfigGet, &["TIMEOUT"]).is_ok());
        assert!(with(GraphAdminKind::ConfigSet, &["TIMEOUT", "5"]).is_ok());
        for (kind, extra, text) in [
            (
                GraphAdminKind::List,
                &["x"][..],
                "GRAPH.LIST takes no arguments, got 1",
            ),
            (
                GraphAdminKind::ConfigGet,
                &[],
                "GRAPH.CONFIG GET takes a field name, got 0",
            ),
            (
                GraphAdminKind::ConfigSet,
                &["TIMEOUT"],
                "GRAPH.CONFIG SET takes a field name and a value, got 1",
            ),
        ] {
            let err = RedisError::from(with(kind, extra).unwrap_err());
            assert_eq!(err.kind(), ErrorKind::ClientError);
            assert!(err.to_string().contains(text), "{err}");
        }
    }

    #[test]
    fn a_multi_node_route_takes_the_commands_reply_policy() {
        let all = |policy| RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, policy));
        for (command, policy) in [
            (
                GraphAdminCommand::list(),
                Some(ResponsePolicy::CombineArrays),
            ),
            (GraphAdminCommand::config_get("TIMEOUT"), None),
            (
                GraphAdminCommand::config_set("TIMEOUT", "5"),
                Some(ResponsePolicy::AllSucceeded),
            ),
        ] {
            let routing = with_command_policy(
                &command.to_cmd(),
                Some(all(Some(ResponsePolicy::OneSucceeded))),
            );
            assert_eq!(routing, Some(all(policy)), "{command:?}");
        }
        let single = Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random));
        let cmd = GraphAdminCommand::list().to_cmd();
        assert_eq!(with_command_policy(&cmd, single.clone()), single);
        assert_eq!(with_command_policy(&cmd, None), None);
    }

    #[test]
    fn a_config_get_reply_becomes_a_map() {
        let pair = |name: &str, value: Value| Value::Array(vec![bulk(name), value]);
        let one = pair("TIMEOUT", Value::Int(0));
        let expected_one = Value::Map(vec![(bulk("TIMEOUT"), Value::Int(0))]);
        assert_eq!(
            shape(GraphAdminKind::ConfigGet, one.clone()).unwrap(),
            expected_one
        );

        let all = Value::Array(vec![
            pair("TIMEOUT", Value::Int(0)),
            pair("IMPORT_FOLDER", bulk("/import/")),
        ]);
        assert_eq!(
            shape(GraphAdminKind::ConfigGet, all).unwrap(),
            Value::Map(vec![
                (bulk("TIMEOUT"), Value::Int(0)),
                (bulk("IMPORT_FOLDER"), bulk("/import/")),
            ])
        );

        let per_node = Value::Map(vec![
            (bulk("10.0.0.1:6379"), one.clone()),
            (bulk("10.0.0.2:6379"), one),
        ]);
        assert_eq!(
            shape(GraphAdminKind::ConfigGet, per_node).unwrap(),
            Value::Map(vec![
                (bulk("10.0.0.1:6379"), expected_one.clone()),
                (bulk("10.0.0.2:6379"), expected_one),
            ])
        );

        let err = RedisError::from(shape(GraphAdminKind::ConfigGet, Value::Int(1)).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
    }

    #[test]
    fn list_and_config_set_replies_are_returned_as_they_are() {
        let names = Value::Array(vec![bulk("a"), bulk("b")]);
        assert_eq!(shape(GraphAdminKind::List, names.clone()).unwrap(), names);
        assert_eq!(
            shape(GraphAdminKind::ConfigSet, Value::Okay).unwrap(),
            Value::Okay
        );
    }
}
