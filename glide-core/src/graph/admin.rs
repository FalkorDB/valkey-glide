// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Server-wide graph commands: `GRAPH.LIST`, `GRAPH.CONFIG GET` and
//! `GRAPH.CONFIG SET`. What each returns is documented on
//! [`GraphAdminCommand`]'s constructors, the same for every binding.
//!
//! They name no graph. Without a route, a cluster client's routing table
//! sends them where GLIDE sends `KEYS` and `CONFIG GET` / `CONFIG SET`:
//! `GRAPH.LIST` to every primary, merged into one array; `GRAPH.CONFIG GET` to
//! a random node; `GRAPH.CONFIG SET` to every node, replicas included, since
//! FalkorDB neither replicates nor persists it. A route sends them elsewhere.
//! A cluster client takes a multi-node call's replies one per node, checks
//! each for `QUEUED`, then merges them as the command's own policy would. A
//! standalone client ignores routes: `GRAPH.CONFIG SET` goes to the primary
//! and every replica it knows, and the other two follow its read-from
//! setting.

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, Value, cmd};

use super::{GraphError, GraphResult, argument_error};
use crate::client::convert_config_get_reply;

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

    /// The server command, the one place each name is spelled.
    fn name(self) -> &'static str {
        match self {
            GraphAdminKind::List => "GRAPH.LIST",
            GraphAdminKind::ConfigGet | GraphAdminKind::ConfigSet => "GRAPH.CONFIG",
        }
    }

    /// The subcommand word, for a container command.
    fn subcommand(self) -> Option<&'static str> {
        match self {
            GraphAdminKind::List => None,
            GraphAdminKind::ConfigGet => Some("GET"),
            GraphAdminKind::ConfigSet => Some("SET"),
        }
    }

    /// How many words the command name and its subcommand take.
    fn words(self) -> usize {
        1 + usize::from(self.subcommand().is_some())
    }

    /// The command as written in messages: `GRAPH.CONFIG GET`.
    fn label(self) -> String {
        match self.subcommand() {
            Some(word) => format!("{} {word}", self.name()),
            None => self.name().to_string(),
        }
    }

    /// What the caller adds after the command words, and how many.
    fn arguments(self) -> (&'static str, usize) {
        match self {
            GraphAdminKind::List => ("no arguments", 0),
            GraphAdminKind::ConfigGet => ("a field name", 1),
            GraphAdminKind::ConfigSet => ("a field name and a value", 2),
        }
    }

    /// The command name and subcommand, without arguments.
    fn base_cmd(self) -> Cmd {
        let mut cmd = cmd(self.name());
        if let Some(word) = self.subcommand() {
            cmd.arg(word);
        }
        cmd
    }

    /// The kind of a marked command, matched on its words exactly; `None` for
    /// an unmarked command or a typed query. A kind returned here has its
    /// words in place, so [`check_admin_args`] can count past them.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        Self::ALL.into_iter().find(|kind| {
            cmd.arg_idx(0) == Some(kind.name().as_bytes())
                && kind
                    .subcommand()
                    .is_none_or(|word| cmd.arg_idx(1) == Some(word.as_bytes()))
        })
    }
}

/// The command for `kind`, marked as a typed graph call, as
/// `RequestType::get_command` builds the graph request types. The caller adds
/// the arguments; [`check_admin_args`] counts them.
pub(crate) fn typed_admin_command(kind: GraphAdminKind) -> Cmd {
    let mut cmd = kind.base_cmd();
    cmd.set_typed_graph_call(true);
    cmd
}

/// A server-wide graph command for `Client::send_graph_admin_command`. Each
/// constructor says what the call returns, also under a multi-node route.
///
/// No argument is checked: FalkorDB compares a field name in full and
/// refuses a value it can't parse, so a NUL byte or an unknown name comes back
/// as the server's error (checked on FalkorDB 6.4.0).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphAdminCommand {
    kind: GraphAdminKind,
    args: Vec<Vec<u8>>,
}

impl GraphAdminCommand {
    /// `GRAPH.LIST`: the graph names, an array of bulk strings. A cluster
    /// client asks every primary and merges their arrays; under a multi-node
    /// route, the nodes it names, so a route with replicas lists a graph once
    /// per node that holds it.
    pub fn list() -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::List,
            args: Vec::new(),
        }
    }

    /// `GRAPH.CONFIG GET name`: a map from the field's name, as the server
    /// spells it, to its value, an integer or a bulk string; with `*`, every
    /// field. Under a multi-node route, a map from each node's address to
    /// that node's map. FalkorDB replies with a `[name, value]` pair, or an
    /// array of them for `*`, in both protocols; core turns them into maps.
    pub fn config_get(name: impl Into<Vec<u8>>) -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::ConfigGet,
            args: vec![name.into()],
        }
    }

    /// `GRAPH.CONFIG SET name value`: `OK`. Under a multi-node route, `OK`
    /// when every node accepted it, else the first error; the nodes that
    /// accepted keep the new value.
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
        let mut cmd = self.kind.base_cmd();
        for arg in &self.args {
            cmd.arg(arg.as_slice());
        }
        cmd
    }
}

/// Checks that a marked command from the bindings, whose `kind` came from
/// [`GraphAdminKind::of`], has the arguments its kind takes. The server would
/// refuse a wrong count too; checking first keeps such a call from being sent
/// at all, as for queries.
pub(crate) fn check_admin_args(kind: GraphAdminKind, cmd: &Cmd) -> GraphResult<()> {
    let given = cmd.args_iter().len().saturating_sub(kind.words());
    let (what, count) = kind.arguments();
    if given != count {
        let plural = if given == 1 { "" } else { "s" };
        return Err(argument_error(format!(
            "{} takes {what}, got {given} argument{plural}",
            kind.label()
        )));
    }
    Ok(())
}

/// The route a cluster client sends `cmd` by: `routing`, or the command's
/// own route without one, and whether the reply comes one per node. A
/// multi-node route loses its reply policy, so each node's reply comes back
/// on its own, keyed by address: [`refuse_queued_admin_reply`] then sees a
/// node's `QUEUED` that `GRAPH.LIST`'s `CombineArrays` would turn into a
/// generic error and `GRAPH.CONFIG SET`'s `AllSucceeded` would hide behind
/// another node's `OK`, and [`combine_admin_reply`] merges them after.
///
/// A node's error still fails the call: this clears `cmd`'s partial-results
/// flag, which a binding can set and which a route without a reply policy
/// would honour, putting a node's error inside the per-node map where the
/// merge would replace it with its own. A standalone client ignores routes
/// and sends the call as it is.
pub(crate) fn per_node_routing(
    cmd: &mut Cmd,
    routing: Option<RoutingInfo>,
    is_cluster: bool,
) -> (Option<RoutingInfo>, bool) {
    cmd.set_allow_partial_results(false);
    if !is_cluster {
        return (routing, false);
    }
    match routing.or_else(|| RoutingInfo::for_routable(cmd)) {
        Some(RoutingInfo::MultiNode((nodes, _))) => {
            (Some(RoutingInfo::MultiNode((nodes, None))), true)
        }
        other => (other, false),
    }
}

/// Merges a per-node reply, already checked for `QUEUED`, as the command's
/// own policy would: `GRAPH.LIST`'s arrays into one (`CombineArrays`),
/// `GRAPH.CONFIG SET`'s `OK`s into one (`AllSucceeded`). `GRAPH.CONFIG GET`
/// keeps its map of nodes, as its policy (none) does.
pub(crate) fn combine_admin_reply(
    kind: GraphAdminKind,
    reply: Value,
    per_node: bool,
) -> GraphResult<Value> {
    if !per_node || kind == GraphAdminKind::ConfigGet {
        return Ok(reply);
    }
    let undecodable = |what: &str| GraphError::Undecodable(format!("{}: {what}", kind.label()));
    let Value::Map(per_node) = reply else {
        return Err(undecodable("expected one reply per node"));
    };
    match kind {
        GraphAdminKind::List => {
            let mut names = Vec::new();
            for (_, reply) in per_node {
                let Value::Array(items) = reply else {
                    return Err(undecodable("a node's reply is not an array"));
                };
                names.extend(items);
            }
            Ok(Value::Array(names))
        }
        GraphAdminKind::ConfigSet => {
            if per_node.iter().all(|(_, reply)| *reply == Value::Okay) {
                Ok(Value::Okay)
            } else {
                Err(undecodable("a node's reply is not OK"))
            }
        }
        GraphAdminKind::ConfigGet => unreachable!("returned above"),
    }
}

/// Fails a reply that is, or holds for some node, `QUEUED`: a transaction
/// was open on a connection although the client's tracking said otherwise.
/// A per-node `GRAPH.CONFIG GET` map can hold one node's `QUEUED` beside the
/// others' values.
pub(crate) fn refuse_queued_admin_reply(reply: &Value) -> GraphResult<()> {
    super::refuse_queued(reply)?;
    if let Value::Map(per_node) = reply {
        per_node
            .iter()
            .try_for_each(|(_, value)| super::refuse_queued(value))?;
    }
    Ok(())
}

/// Shapes the reply of `kind` as [`GraphAdminCommand`]'s constructors say: a
/// `GRAPH.CONFIG GET` pair, or array of pairs, becomes a map, on each node of
/// a multi-node reply, through GLIDE's own `CONFIG GET` conversion; other
/// replies are returned as they are.
pub(crate) fn shape_admin_reply(kind: GraphAdminKind, reply: Value) -> GraphResult<Value> {
    if kind != GraphAdminKind::ConfigGet {
        return Ok(reply);
    }
    convert_config_get_reply(reply).map_err(|err| GraphError::Undecodable(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::cluster_routing::{MultipleNodeRoutingInfo, ResponsePolicy, SingleNodeRoutingInfo};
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
            check_admin_args(kind, &cmd)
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
    fn a_cluster_fan_out_returns_each_nodes_reply() {
        let mut cmd = GraphAdminCommand::list().to_cmd();
        let all = |policy| RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, policy));
        // A caller's route, whatever its policy.
        assert_eq!(
            per_node_routing(
                &mut cmd,
                Some(all(Some(ResponsePolicy::OneSucceeded))),
                true
            ),
            (Some(all(None)), true)
        );
        // No route: the command's own, every primary, without CombineArrays.
        assert_eq!(
            per_node_routing(&mut cmd, None, true),
            (
                Some(RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllMasters,
                    None
                ))),
                true
            )
        );
        let mut set = GraphAdminCommand::config_set("TIMEOUT", "5").to_cmd();
        assert_eq!(
            per_node_routing(&mut set, None, true),
            (Some(all(None)), true)
        );
    }

    #[test]
    fn a_typed_admin_call_takes_no_partial_results() {
        for is_cluster in [true, false] {
            let mut cmd = GraphAdminCommand::list().to_cmd();
            cmd.set_allow_partial_results(true);
            per_node_routing(&mut cmd, None, is_cluster);
            assert!(!cmd.allow_partial_results(), "cluster: {is_cluster}");
        }
    }

    #[test]
    fn a_one_node_or_standalone_call_returns_one_reply() {
        let single = Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random));
        let mut list = GraphAdminCommand::list().to_cmd();
        assert_eq!(
            per_node_routing(&mut list, single.clone(), true),
            (single, false)
        );
        let mut get = GraphAdminCommand::config_get("TIMEOUT").to_cmd();
        assert!(!per_node_routing(&mut get, None, true).1);
        assert_eq!(per_node_routing(&mut list, None, false), (None, false));
    }

    #[test]
    fn a_config_get_reply_becomes_a_map() {
        let pair = |name: &str, value: Value| Value::Array(vec![bulk(name), value]);
        let one = pair("TIMEOUT", Value::Int(0));
        let expected_one = Value::Map(vec![(bulk("TIMEOUT"), Value::Int(0))]);
        assert_eq!(
            shape_admin_reply(GraphAdminKind::ConfigGet, one.clone()).unwrap(),
            expected_one
        );

        let all = Value::Array(vec![
            pair("TIMEOUT", Value::Int(0)),
            pair("IMPORT_FOLDER", bulk("/import/")),
        ]);
        assert_eq!(
            shape_admin_reply(GraphAdminKind::ConfigGet, all).unwrap(),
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
            shape_admin_reply(GraphAdminKind::ConfigGet, per_node).unwrap(),
            Value::Map(vec![
                (bulk("10.0.0.1:6379"), expected_one.clone()),
                (bulk("10.0.0.2:6379"), expected_one),
            ])
        );

        let err = RedisError::from(
            shape_admin_reply(GraphAdminKind::ConfigGet, Value::Int(1)).unwrap_err(),
        );
        assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
    }

    #[test]
    fn a_queued_reply_is_refused_also_from_one_node_of_many() {
        let queued = Value::SimpleString("QUEUED".into());
        let pair = Value::Array(vec![bulk("TIMEOUT"), Value::Int(0)]);
        let mixed = Value::Map(vec![
            (bulk("10.0.0.1:6379"), pair.clone()),
            (bulk("10.0.0.2:6379"), queued.clone()),
        ]);
        for reply in [queued, mixed] {
            let err = RedisError::from(refuse_queued_admin_reply(&reply).unwrap_err());
            assert_eq!(err.kind(), ErrorKind::ClientError, "{reply:?}");
        }
        let per_node = Value::Map(vec![(bulk("10.0.0.1:6379"), pair.clone())]);
        for reply in [pair, per_node, Value::Okay] {
            assert!(refuse_queued_admin_reply(&reply).is_ok(), "{reply:?}");
        }
    }

    #[test]
    fn list_and_config_set_replies_are_returned_as_they_are() {
        let names = Value::Array(vec![bulk("a"), bulk("b")]);
        assert_eq!(
            shape_admin_reply(GraphAdminKind::List, names.clone()).unwrap(),
            names
        );
        assert_eq!(
            shape_admin_reply(GraphAdminKind::ConfigSet, Value::Okay).unwrap(),
            Value::Okay
        );
        // One node's reply is returned as it is.
        assert_eq!(
            combine_admin_reply(GraphAdminKind::List, names.clone(), false).unwrap(),
            names
        );
    }

    #[test]
    fn per_node_list_replies_merge_into_one_array() {
        let per_node = Value::Map(vec![
            (bulk("10.0.0.1:6379"), Value::Array(vec![bulk("a")])),
            (bulk("10.0.0.2:6379"), Value::Array(vec![])),
            (
                bulk("10.0.0.3:6379"),
                Value::Array(vec![bulk("b"), bulk("c")]),
            ),
        ]);
        assert_eq!(
            combine_admin_reply(GraphAdminKind::List, per_node, true).unwrap(),
            Value::Array(vec![bulk("a"), bulk("b"), bulk("c")])
        );
    }

    #[test]
    fn per_node_config_set_replies_merge_into_one_ok() {
        let oks = Value::Map(vec![
            (bulk("10.0.0.1:6379"), Value::Okay),
            (bulk("10.0.0.2:6379"), Value::Okay),
        ]);
        assert_eq!(
            combine_admin_reply(GraphAdminKind::ConfigSet, oks, true).unwrap(),
            Value::Okay
        );
    }

    #[test]
    fn a_per_node_config_get_reply_stays_per_node() {
        let per_node = Value::Map(vec![(
            bulk("10.0.0.1:6379"),
            Value::Array(vec![bulk("TIMEOUT"), Value::Int(0)]),
        )]);
        assert_eq!(
            combine_admin_reply(GraphAdminKind::ConfigGet, per_node.clone(), true).unwrap(),
            per_node
        );
    }

    #[test]
    fn an_unexpected_per_node_reply_is_undecodable() {
        for (kind, reply) in [
            (GraphAdminKind::List, Value::Array(vec![])),
            (
                GraphAdminKind::List,
                Value::Map(vec![(bulk("10.0.0.1:6379"), Value::Int(1))]),
            ),
            (
                GraphAdminKind::ConfigSet,
                Value::Map(vec![(bulk("10.0.0.1:6379"), Value::Int(1))]),
            ),
        ] {
            let err = combine_admin_reply(kind, reply, true).unwrap_err();
            assert!(matches!(err, GraphError::Undecodable(_)), "{err:?}");
        }
    }
}
