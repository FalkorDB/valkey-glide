// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Server-wide graph commands: `GRAPH.LIST`, `GRAPH.CONFIG GET` and
//! `GRAPH.CONFIG SET`, and `GRAPH.UDF LOAD`, `LIST`, `DELETE` and `FLUSH`.
//! What each returns is documented on [`GraphAdminCommand`]'s constructors,
//! the same for every binding.
//!
//! They name no graph. Without a route, a cluster client's routing table
//! sends them where GLIDE sends `KEYS`, `CONFIG GET` / `CONFIG SET` and
//! `FUNCTION LOAD`: `GRAPH.LIST` to every primary, merged into one array;
//! `GRAPH.CONFIG GET` to a random node; `GRAPH.CONFIG SET` to every node,
//! replicas included, since FalkorDB neither replicates nor persists it;
//! `GRAPH.UDF LOAD`, `DELETE` and `FLUSH` to every primary, each of which must
//! succeed; `GRAPH.UDF LIST` to a random primary, since FalkorDB flags every
//! `GRAPH.UDF` call a write and replicas refuse it. A route sends them elsewhere.
//! A cluster client takes a multi-node call's replies one per node, checks
//! each for `QUEUED`, then merges them as the command's own policy would. A
//! standalone client ignores routes: `GRAPH.CONFIG SET` goes to the primary
//! and every replica it knows, and the other two follow its read-from
//! setting.

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, RedisResult, Value, cmd};

use super::{GraphError, GraphResult, argument_error};
use crate::client::convert_config_get_reply;

/// `GRAPH.UDF LOAD`'s flag, only read as its first argument.
const REPLACE: &[u8] = b"REPLACE";
/// `GRAPH.UDF LIST`'s flag, which the server reads wherever it stands.
const WITHCODE: &[u8] = b"WITHCODE";
/// The keyword before a library name in the bindings' `GRAPH.UDF LIST` form;
/// core doesn't send it.
const LIBRARY: &[u8] = b"LIBRARY";

/// Which server-wide command a typed graph call runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GraphAdminKind {
    /// `GRAPH.LIST`
    List,
    /// `GRAPH.CONFIG GET name`
    ConfigGet,
    /// `GRAPH.CONFIG SET name value`
    ConfigSet,
    /// `GRAPH.UDF LOAD [REPLACE] library script`
    UdfLoad,
    /// `GRAPH.UDF LIST [library] [WITHCODE]`
    UdfList,
    /// `GRAPH.UDF DELETE library`
    UdfDelete,
    /// `GRAPH.UDF FLUSH`
    UdfFlush,
}

impl GraphAdminKind {
    const ALL: [GraphAdminKind; 7] = [
        GraphAdminKind::List,
        GraphAdminKind::ConfigGet,
        GraphAdminKind::ConfigSet,
        GraphAdminKind::UdfLoad,
        GraphAdminKind::UdfList,
        GraphAdminKind::UdfDelete,
        GraphAdminKind::UdfFlush,
    ];

    /// The server command, the one place each name is spelled.
    fn name(self) -> &'static str {
        match self {
            GraphAdminKind::List => "GRAPH.LIST",
            GraphAdminKind::ConfigGet | GraphAdminKind::ConfigSet => "GRAPH.CONFIG",
            GraphAdminKind::UdfLoad
            | GraphAdminKind::UdfList
            | GraphAdminKind::UdfDelete
            | GraphAdminKind::UdfFlush => "GRAPH.UDF",
        }
    }

    /// The subcommand word, for a container command.
    fn subcommand(self) -> Option<&'static str> {
        match self {
            GraphAdminKind::List => None,
            GraphAdminKind::ConfigGet => Some("GET"),
            GraphAdminKind::ConfigSet => Some("SET"),
            GraphAdminKind::UdfLoad => Some("LOAD"),
            GraphAdminKind::UdfList => Some("LIST"),
            GraphAdminKind::UdfDelete => Some("DELETE"),
            GraphAdminKind::UdfFlush => Some("FLUSH"),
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

    /// What the caller adds after the command words, and the fewest and
    /// most arguments that takes.
    fn arguments(self) -> (&'static str, usize, usize) {
        match self {
            GraphAdminKind::List | GraphAdminKind::UdfFlush => ("no arguments", 0, 0),
            GraphAdminKind::ConfigGet => ("a field name", 1, 1),
            GraphAdminKind::ConfigSet => ("a field name and a value", 2, 2),
            GraphAdminKind::UdfLoad => ("[REPLACE], a library name and a script", 2, 3),
            GraphAdminKind::UdfList => ("[LIBRARY and a library name] [WITHCODE]", 0, 3),
            GraphAdminKind::UdfDelete => ("a library name", 1, 1),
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
    /// words in place, so [`prepare_admin`] can count past them.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        let name = cmd.arg_idx(0)?;
        // A typed query, the common case, matches no kind's name: return
        // before reading the subcommand.
        if super::GraphQueryKind::from_command_name(name).is_some() {
            return None;
        }
        let subcommand = cmd.arg_idx(1);
        Self::ALL.into_iter().find(|kind| {
            name == kind.name().as_bytes()
                && kind
                    .subcommand()
                    .is_none_or(|word| subcommand == Some(word.as_bytes()))
        })
    }
}

/// The command for `kind`, marked as a typed graph call, as
/// `RequestType::get_command` builds the graph request types. The caller adds
/// the arguments; [`prepare_admin`] checks them.
pub(crate) fn typed_admin_command(kind: GraphAdminKind) -> Cmd {
    let mut cmd = kind.base_cmd();
    cmd.set_typed_graph_call(true);
    cmd
}

/// A server-wide graph command for `Client::send_graph_admin_command`. Each
/// constructor says what the call returns, also under a multi-node route.
///
/// `GRAPH.CONFIG`'s arguments aren't checked: FalkorDB compares a field name
/// in full and refuses a value it can't parse, so a NUL byte or an unknown
/// name comes back as the server's error (checked on FalkorDB 6.4.0). The
/// `GRAPH.UDF` constructors refuse what the server would misread: a library
/// name with a NUL byte, and a library named `REPLACE` or `WITHCODE` where
/// the server would read the name as its flag. They leave to the server an
/// empty library name and a script it can't load, a NUL byte in it included:
/// those come back as its errors.
///
/// Debug output shows the kind and the number of arguments, never their
/// values: library names and scripts can be private.
#[derive(Clone, PartialEq, Eq)]
pub struct GraphAdminCommand {
    kind: GraphAdminKind,
    args: Vec<Vec<u8>>,
}

impl std::fmt::Debug for GraphAdminCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphAdminCommand")
            .field("kind", &self.kind)
            .field("args", &format_args!("[?; {}]", self.args.len()))
            .finish()
    }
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

    /// `GRAPH.UDF LOAD [REPLACE] library script`: `OK`. Without `replace`,
    /// loading a library that exists is the server's error; with it, a
    /// script that fails to load leaves the old library in place.
    ///
    /// A cluster client loads it on every primary and returns `OK` when every
    /// one did. Otherwise it returns one node's error, and the primaries that
    /// loaded it keep it: load it again with `replace` to bring them all to
    /// the same script.
    ///
    /// # Errors
    ///
    /// `ClientError`, before sending, for a library name with a NUL byte, or
    /// named `REPLACE` (any case) without `replace`.
    pub fn udf_load(
        library: impl Into<Vec<u8>>,
        script: impl Into<Vec<u8>>,
        replace: bool,
    ) -> RedisResult<Self> {
        let library = library.into();
        let kind = GraphAdminKind::UdfLoad;
        let mut args = Vec::with_capacity(3);
        if replace {
            args.push(REPLACE.to_vec());
        } else if library.eq_ignore_ascii_case(REPLACE) {
            return Err(argument_error(
                "GRAPH.UDF LOAD: a library named REPLACE loads only with replace, as the \
                 server reads the name as its flag",
            )
            .into());
        }
        check_library(kind, args.len() + 1, &library)?;
        args.push(library);
        args.push(script.into());
        Ok(GraphAdminCommand { kind, args })
    }

    /// `GRAPH.UDF LIST [library] [WITHCODE]`: an array with one map per
    /// library, in load order (a replaced library moves to the end), or only
    /// `library`'s, an empty array if none has that name. Each map holds,
    /// keyed by bulk strings in this order, `library_name` (a bulk string),
    /// `functions` (an array of the bulk string names the library registers)
    /// and, with `with_code` only, `library_code` (a bulk string). FalkorDB
    /// replies with flat `[key, value, ...]` arrays in both protocols; core
    /// turns them into maps, and fails the call with `TypeError` on a reply
    /// of any other shape.
    ///
    /// A cluster client asks one primary, chosen at random, so a library that
    /// a partly failed load left on some primaries may or may not be listed.
    /// Under a multi-node route, a map from each node's address to that node's
    /// array.
    ///
    /// # Errors
    ///
    /// `ClientError`, before sending, for a library name with a NUL byte, or
    /// named `WITHCODE` (any case): the server reads that name as the flag,
    /// so it can't filter by it.
    pub fn udf_list(library: Option<&[u8]>, with_code: bool) -> RedisResult<Self> {
        let kind = GraphAdminKind::UdfList;
        let mut args = Vec::with_capacity(2);
        if let Some(library) = library {
            // Argument 2 of the bindings' `LIBRARY name` form.
            check_library(kind, 2, library)?;
            args.push(library.to_vec());
        }
        if with_code {
            args.push(WITHCODE.to_vec());
        }
        Ok(GraphAdminCommand { kind, args })
    }

    /// `GRAPH.UDF DELETE library`: `OK`. A cluster client deletes it on every
    /// primary and returns `OK` when every one did. Otherwise it returns one
    /// node's error, such as a primary that doesn't have the library, and the
    /// primaries that deleted it stay without it: a retried delete then
    /// reports `does not exist` from those.
    ///
    /// # Errors
    ///
    /// `ClientError`, before sending, for a library name with a NUL byte.
    pub fn udf_delete(library: impl Into<Vec<u8>>) -> RedisResult<Self> {
        let library = library.into();
        let kind = GraphAdminKind::UdfDelete;
        check_library(kind, 1, &library)?;
        Ok(GraphAdminCommand {
            kind,
            args: vec![library],
        })
    }

    /// `GRAPH.UDF FLUSH`: `OK`, after removing every library. A cluster client
    /// flushes every primary and returns `OK` when every one did; otherwise one
    /// node's error, and the primaries that flushed stay empty.
    pub fn udf_flush() -> Self {
        GraphAdminCommand {
            kind: GraphAdminKind::UdfFlush,
            args: Vec::new(),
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

/// Checks a marked command from the bindings, whose `kind` came from
/// [`GraphAdminKind::of`], and turns it into the server command. The server
/// would refuse a wrong count too; checking first keeps such a call from
/// being sent at all, as for queries.
///
/// The bindings' token forms, after the command words; keywords in any case:
///
/// - `GRAPH.UDF LOAD [REPLACE] library script`, as the server reads it: with
///   three arguments the first must be `REPLACE`, and with two it can't be.
/// - `GRAPH.UDF LIST [LIBRARY library] [WITHCODE]`, in this order. Core
///   writes the server's `LIST [library] [WITHCODE]`. The `LIBRARY` keyword
///   keeps a library named `WITHCODE` apart from the flag, so core can refuse
///   it: the server would read it as the flag and list every library.
/// - `GRAPH.UDF DELETE library`, `GRAPH.UDF FLUSH`, and `GRAPH.LIST` and
///   `GRAPH.CONFIG GET` / `SET` as the server reads them.
///
/// A library name can't hold a NUL byte. Errors name positions, never the
/// values: library names and scripts can be private.
pub(crate) fn prepare_admin(kind: GraphAdminKind, cmd: &mut Cmd) -> GraphResult<()> {
    let given = cmd.args_iter().len().saturating_sub(kind.words());
    let (what, fewest, most) = kind.arguments();
    if !(fewest..=most).contains(&given) {
        let plural = if given == 1 { "" } else { "s" };
        return Err(argument_error(format!(
            "{} takes {what}, got {given} argument{plural}",
            kind.label()
        )));
    }
    let first = kind.words();
    // The caller's argument at `position`, counted from 1.
    let token = |position: usize| cmd.arg_idx(first + position - 1).unwrap_or_default();
    let is = |position: usize, keyword: &[u8]| token(position).eq_ignore_ascii_case(keyword);
    match kind {
        GraphAdminKind::UdfLoad => {
            if given == 3 && !is(1, REPLACE) {
                return Err(keyword_expected(kind, 1, REPLACE));
            }
            if given == 2 && is(1, REPLACE) {
                return Err(argument_error(
                    "GRAPH.UDF LOAD: argument 1 is REPLACE, so a library name and a script \
                     must follow",
                ));
            }
            check_library(kind, given - 1, token(given - 1))
        }
        GraphAdminKind::UdfDelete => check_library(kind, 1, token(1)),
        GraphAdminKind::UdfList => {
            if given % 2 == 1 && !is(given, WITHCODE) {
                return Err(keyword_expected(kind, given, WITHCODE));
            }
            if given < 2 {
                // No library: the form is already the server's.
                return Ok(());
            }
            if !is(1, LIBRARY) {
                return Err(keyword_expected(kind, 1, LIBRARY));
            }
            check_library(kind, 2, token(2))?;
            let mut server = kind.base_cmd();
            server.arg(token(2));
            if given == 3 {
                server.arg(WITHCODE);
            }
            cmd.replace_args(server);
            Ok(())
        }
        GraphAdminKind::List
        | GraphAdminKind::ConfigGet
        | GraphAdminKind::ConfigSet
        | GraphAdminKind::UdfFlush => Ok(()),
    }
}

/// Refuses a library name the server would misread: one with a NUL byte,
/// and for `GRAPH.UDF LIST` one named `WITHCODE`, which it reads as the flag.
fn check_library(kind: GraphAdminKind, position: usize, name: &[u8]) -> GraphResult<()> {
    if name.contains(&0) {
        return Err(argument_error(format!(
            "{}: argument {position}, the library name, can't contain a NUL byte",
            kind.label()
        )));
    }
    if kind == GraphAdminKind::UdfList && name.eq_ignore_ascii_case(WITHCODE) {
        return Err(argument_error(
            "GRAPH.UDF LIST: a library named WITHCODE can't be listed by name, as the server \
             reads the name as its flag",
        ));
    }
    Ok(())
}

fn keyword_expected(kind: GraphAdminKind, position: usize, keyword: &[u8]) -> GraphError {
    argument_error(format!(
        "{}: argument {position} must be {}",
        kind.label(),
        String::from_utf8_lossy(keyword)
    ))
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
/// `GRAPH.CONFIG SET`'s and `GRAPH.UDF LOAD`, `DELETE` and `FLUSH`'s `OK`s
/// into one (`AllSucceeded`). `GRAPH.CONFIG GET` and `GRAPH.UDF LIST` keep
/// their map of nodes, as their policy (none) does.
pub(crate) fn combine_admin_reply(
    kind: GraphAdminKind,
    reply: Value,
    per_node: bool,
) -> GraphResult<Value> {
    if !per_node || matches!(kind, GraphAdminKind::ConfigGet | GraphAdminKind::UdfList) {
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
        GraphAdminKind::ConfigSet
        | GraphAdminKind::UdfLoad
        | GraphAdminKind::UdfDelete
        | GraphAdminKind::UdfFlush => {
            if per_node.iter().all(|(_, reply)| *reply == Value::Okay) {
                Ok(Value::Okay)
            } else {
                Err(undecodable("a node's reply is not OK"))
            }
        }
        GraphAdminKind::ConfigGet | GraphAdminKind::UdfList => unreachable!("returned above"),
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

/// Shapes the reply of `kind` as [`GraphAdminCommand`]'s constructors say,
/// on each node of a multi-node reply: a `GRAPH.CONFIG GET` pair, or array
/// of pairs, becomes a map, through GLIDE's own `CONFIG GET` conversion;
/// each flat `GRAPH.UDF LIST` entry becomes a map ([`shape_udf_list`]).
/// Other replies are returned as they are.
pub(crate) fn shape_admin_reply(kind: GraphAdminKind, reply: Value) -> GraphResult<Value> {
    match kind {
        GraphAdminKind::ConfigGet => {
            convert_config_get_reply(reply).map_err(|err| GraphError::Undecodable(err.to_string()))
        }
        GraphAdminKind::UdfList => shape_udf_list(reply),
        _ => Ok(reply),
    }
}

/// A `GRAPH.UDF LIST` reply as an array of maps, or under a multi-node route
/// a map from each node to one. Each entry must be a flat array of an even
/// length or a map, all entries the same, with string keys; any other reply
/// fails the call, naming no value.
fn shape_udf_list(reply: Value) -> GraphResult<Value> {
    let undecodable = |what: &str| GraphError::Undecodable(format!("GRAPH.UDF LIST: {what}"));
    match reply {
        Value::Array(entries) => {
            let maps = entries
                .first()
                .is_some_and(|entry| matches!(entry, Value::Map(_)));
            entries
                .into_iter()
                .map(|entry| {
                    let pairs = match entry {
                        Value::Map(pairs) if maps => pairs,
                        Value::Array(flat) if !maps && flat.len() % 2 == 0 => {
                            let mut flat = flat.into_iter();
                            std::iter::from_fn(|| Some((flat.next()?, flat.next()?))).collect()
                        }
                        _ => return Err(undecodable("a library is not a list of keys and values")),
                    };
                    if pairs.iter().all(|(key, _)| {
                        matches!(key, Value::BulkString(_) | Value::SimpleString(_))
                    }) {
                        Ok(Value::Map(pairs))
                    } else {
                        Err(undecodable("a library's key is not a string"))
                    }
                })
                .collect::<GraphResult<_>>()
                .map(Value::Array)
        }
        Value::Map(per_node) => per_node
            .into_iter()
            .map(|(node, reply)| match reply {
                Value::Array(_) => Ok((node, shape_udf_list(reply)?)),
                _ => Err(undecodable("a node's reply is not an array")),
            })
            .collect::<GraphResult<_>>()
            .map(Value::Map),
        _ => Err(undecodable("expected an array of libraries")),
    }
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

    fn words(expected: &[&str]) -> Vec<Vec<u8>> {
        expected.iter().map(|w| w.as_bytes().to_vec()).collect()
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec().into())
    }

    #[test]
    fn an_admin_command_builds_its_server_command() {
        let script = "falkor.register('f', f)";
        let cases: [(GraphAdminCommand, &[&str]); 9] = [
            (GraphAdminCommand::list(), &["GRAPH.LIST"]),
            (
                GraphAdminCommand::udf_load("lib", script, false).unwrap(),
                &["GRAPH.UDF", "LOAD", "lib", script],
            ),
            (
                GraphAdminCommand::udf_load("lib", script, true).unwrap(),
                &["GRAPH.UDF", "LOAD", "REPLACE", "lib", script],
            ),
            (
                GraphAdminCommand::udf_list(None, false).unwrap(),
                &["GRAPH.UDF", "LIST"],
            ),
            (
                GraphAdminCommand::udf_list(Some(b"lib"), true).unwrap(),
                &["GRAPH.UDF", "LIST", "lib", "WITHCODE"],
            ),
            (
                GraphAdminCommand::udf_delete("lib").unwrap(),
                &["GRAPH.UDF", "DELETE", "lib"],
            ),
            (GraphAdminCommand::udf_flush(), &["GRAPH.UDF", "FLUSH"]),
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
            assert_eq!(args(&cmd), words(expected));
            assert!(!cmd.is_typed_graph_call(), "{command:?}");
        }
    }

    #[test]
    fn debug_output_shows_no_argument() {
        let load = GraphAdminCommand::udf_load("secret_lib", "secret_code", true).unwrap();
        assert_eq!(
            format!("{load:?}"),
            "GraphAdminCommand { kind: UdfLoad, args: [?; 3] }"
        );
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
    fn each_admin_request_type_builds_its_own_command() {
        use crate::request_type::RequestType;
        let cases: [(RequestType, GraphAdminKind, &[&str]); 7] = [
            (
                RequestType::GraphList,
                GraphAdminKind::List,
                &["GRAPH.LIST"],
            ),
            (
                RequestType::GraphConfigGet,
                GraphAdminKind::ConfigGet,
                &["GRAPH.CONFIG", "GET"],
            ),
            (
                RequestType::GraphConfigSet,
                GraphAdminKind::ConfigSet,
                &["GRAPH.CONFIG", "SET"],
            ),
            (
                RequestType::GraphUdfLoad,
                GraphAdminKind::UdfLoad,
                &["GRAPH.UDF", "LOAD"],
            ),
            (
                RequestType::GraphUdfList,
                GraphAdminKind::UdfList,
                &["GRAPH.UDF", "LIST"],
            ),
            (
                RequestType::GraphUdfDelete,
                GraphAdminKind::UdfDelete,
                &["GRAPH.UDF", "DELETE"],
            ),
            (
                RequestType::GraphUdfFlush,
                GraphAdminKind::UdfFlush,
                &["GRAPH.UDF", "FLUSH"],
            ),
        ];
        for (request, kind, expected) in cases {
            let cmd = request.get_command().unwrap();
            assert_eq!(args(&cmd), words(expected), "{request:?}");
            assert_eq!(GraphAdminKind::of(&cmd), Some(kind), "{request:?}");
        }
    }

    /// A marked command of `kind` with the binding's `extra` arguments,
    /// after `prepare_admin`, and its result.
    fn prepared(kind: GraphAdminKind, extra: &[&[u8]]) -> (GraphResult<()>, Cmd) {
        let mut cmd = typed_admin_command(kind);
        for arg in extra {
            cmd.arg(*arg);
        }
        (prepare_admin(kind, &mut cmd), cmd)
    }

    #[track_caller]
    fn assert_invalid(result: GraphResult<()>, text: &str) {
        let err = RedisError::from(result.unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        assert!(err.to_string().contains(text), "{err}");
    }

    #[track_caller]
    fn assert_refused(result: RedisResult<GraphAdminCommand>, text: &str) {
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        assert!(err.to_string().contains(text), "{err}");
    }

    #[test]
    fn prepare_counts_the_arguments_of_each_kind() {
        let ok: [(GraphAdminKind, &[&[u8]]); 11] = [
            (GraphAdminKind::List, &[]),
            (GraphAdminKind::ConfigGet, &[b"TIMEOUT"]),
            (GraphAdminKind::ConfigSet, &[b"TIMEOUT", b"5"]),
            (GraphAdminKind::UdfLoad, &[b"lib", b"code"]),
            (GraphAdminKind::UdfLoad, &[b"REPLACE", b"lib", b"code"]),
            (GraphAdminKind::UdfList, &[]),
            (GraphAdminKind::UdfList, &[b"WITHCODE"]),
            (GraphAdminKind::UdfList, &[b"LIBRARY", b"lib"]),
            (GraphAdminKind::UdfList, &[b"LIBRARY", b"lib", b"WITHCODE"]),
            (GraphAdminKind::UdfDelete, &[b"lib"]),
            (GraphAdminKind::UdfFlush, &[]),
        ];
        for (kind, extra) in ok {
            assert!(prepared(kind, extra).0.is_ok(), "{kind:?} {extra:?}");
        }
        let refused: [(GraphAdminKind, &[&[u8]], &str); 8] = [
            (
                GraphAdminKind::List,
                &[b"x"],
                "GRAPH.LIST takes no arguments, got 1",
            ),
            (
                GraphAdminKind::ConfigGet,
                &[],
                "GRAPH.CONFIG GET takes a field name, got 0",
            ),
            (
                GraphAdminKind::ConfigSet,
                &[b"TIMEOUT"],
                "GRAPH.CONFIG SET takes a field name and a value, got 1",
            ),
            (
                GraphAdminKind::UdfLoad,
                &[b"lib"],
                "GRAPH.UDF LOAD takes [REPLACE], a library name and a script, got 1",
            ),
            (
                GraphAdminKind::UdfLoad,
                &[b"REPLACE", b"lib", b"code", b"x"],
                "GRAPH.UDF LOAD takes [REPLACE], a library name and a script, got 4",
            ),
            (
                GraphAdminKind::UdfList,
                &[b"LIBRARY", b"lib", b"WITHCODE", b"x"],
                "GRAPH.UDF LIST takes [LIBRARY and a library name] [WITHCODE], got 4",
            ),
            (
                GraphAdminKind::UdfDelete,
                &[],
                "GRAPH.UDF DELETE takes a library name, got 0",
            ),
            (
                GraphAdminKind::UdfFlush,
                &[b"x"],
                "GRAPH.UDF FLUSH takes no arguments, got 1",
            ),
        ];
        for (kind, extra, text) in refused {
            assert_invalid(prepared(kind, extra).0, text);
        }
    }

    #[test]
    fn a_udf_load_with_three_arguments_starts_with_replace() {
        assert!(
            prepared(GraphAdminKind::UdfLoad, &[b"replace", b"lib", b"code"])
                .0
                .is_ok()
        );
        assert_invalid(
            prepared(GraphAdminKind::UdfLoad, &[b"lib", b"code", b"REPLACE"]).0,
            "GRAPH.UDF LOAD: argument 1 must be REPLACE",
        );
    }

    #[test]
    fn a_udf_load_of_replace_and_one_more_argument_is_refused() {
        assert_invalid(
            prepared(GraphAdminKind::UdfLoad, &[b"Replace", b"code"]).0,
            "GRAPH.UDF LOAD: argument 1 is REPLACE, so a library name and a script must follow",
        );
    }

    #[test]
    fn a_library_named_replace_loads_only_with_replace() {
        assert_refused(
            GraphAdminCommand::udf_load("Replace", "code", false),
            "a library named REPLACE loads only with replace",
        );
        assert!(GraphAdminCommand::udf_load("REPLACE", "code", true).is_ok());
        assert!(GraphAdminCommand::udf_load("WITHCODE", "code", false).is_ok());
    }

    #[test]
    fn a_udf_list_filter_is_written_as_the_server_reads_it() {
        for (extra, expected) in [
            (
                &[&b"LIBRARY"[..], b"lib", b"withcode"][..],
                &["GRAPH.UDF", "LIST", "lib", "WITHCODE"][..],
            ),
            (&[b"library", b"lib"], &["GRAPH.UDF", "LIST", "lib"]),
            (&[b"WITHCODE"], &["GRAPH.UDF", "LIST", "WITHCODE"]),
            (&[], &["GRAPH.UDF", "LIST"]),
        ] {
            let (result, cmd) = prepared(GraphAdminKind::UdfList, extra);
            result.unwrap();
            assert_eq!(args(&cmd), words(expected));
            assert!(cmd.is_typed_graph_call(), "keeps its mark");
        }
    }

    #[test]
    fn a_lone_udf_list_argument_must_be_withcode() {
        assert_invalid(
            prepared(GraphAdminKind::UdfList, &[b"lib"]).0,
            "GRAPH.UDF LIST: argument 1 must be WITHCODE",
        );
    }

    #[test]
    fn a_udf_list_filter_starts_with_library() {
        for extra in [&[&b"lib"[..], b"x"][..], &[b"x", b"lib", b"WITHCODE"]] {
            assert_invalid(
                prepared(GraphAdminKind::UdfList, extra).0,
                "GRAPH.UDF LIST: argument 1 must be LIBRARY",
            );
        }
    }

    #[test]
    fn a_udf_list_filter_ends_with_withcode_or_nothing() {
        assert_invalid(
            prepared(GraphAdminKind::UdfList, &[b"LIBRARY", b"lib", b"x"]).0,
            "GRAPH.UDF LIST: argument 3 must be WITHCODE",
        );
    }

    #[test]
    fn a_library_named_withcode_is_refused_in_a_list_filter() {
        let text = "a library named WITHCODE can't be listed by name";
        for extra in [
            &[&b"LIBRARY"[..], b"withCode"][..],
            &[b"LIBRARY", b"WITHCODE", b"WITHCODE"],
        ] {
            assert_invalid(prepared(GraphAdminKind::UdfList, extra).0, text);
        }
        assert_refused(GraphAdminCommand::udf_list(Some(b"WithCode"), true), text);
        // Where the server reads a name, either keyword is one.
        assert!(GraphAdminCommand::udf_list(Some(b"REPLACE"), false).is_ok());
        assert!(GraphAdminCommand::udf_delete("WITHCODE").is_ok());
    }

    #[test]
    fn a_library_name_with_a_nul_byte_is_refused_by_position() {
        let name = b"secret\0lib";
        let refused = [
            (
                GraphAdminCommand::udf_load(&name[..], "code", false),
                "GRAPH.UDF LOAD: argument 1,",
            ),
            (
                GraphAdminCommand::udf_load(&name[..], "code", true),
                "GRAPH.UDF LOAD: argument 2,",
            ),
            (
                GraphAdminCommand::udf_list(Some(name), false),
                "GRAPH.UDF LIST: argument 2,",
            ),
            (
                GraphAdminCommand::udf_delete(&name[..]),
                "GRAPH.UDF DELETE: argument 1,",
            ),
        ];
        for (result, text) in refused {
            let err = result.unwrap_err();
            assert!(err.to_string().contains(text), "{err}");
            assert!(err.to_string().contains("NUL byte"), "{err}");
            assert!(!err.to_string().contains("secret"), "no value: {err}");
        }
        // The bindings' forms get the same check.
        for (kind, extra, text) in [
            (
                GraphAdminKind::UdfLoad,
                &[&name[..], b"code"][..],
                "argument 1,",
            ),
            (
                GraphAdminKind::UdfLoad,
                &[b"REPLACE", name, b"code"],
                "argument 2,",
            ),
            (GraphAdminKind::UdfList, &[b"LIBRARY", name], "argument 2,"),
            (GraphAdminKind::UdfDelete, &[name], "argument 1,"),
        ] {
            assert_invalid(prepared(kind, extra).0, text);
        }
        // A script is the server's to judge: it refuses a NUL in one.
        assert!(GraphAdminCommand::udf_load("lib", "f\0", false).is_ok());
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
        // UDF writes: every primary, without AllSucceeded.
        let mut load = GraphAdminCommand::udf_load("lib", "code", false)
            .unwrap()
            .to_cmd();
        assert_eq!(
            per_node_routing(&mut load, None, true),
            (
                Some(RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllMasters,
                    None
                ))),
                true
            )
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
        let mut udf_list = GraphAdminCommand::udf_list(None, false).unwrap().to_cmd();
        assert_eq!(
            per_node_routing(&mut udf_list, None, true),
            (
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::RandomPrimary
                )),
                false
            )
        );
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

    /// FalkorDB 6.4.0's `GRAPH.UDF LIST` reply, the same bytes in RESP2 and
    /// RESP3: flat `[key, value, ...]` arrays, `library_code` only with
    /// `WITHCODE`, and an empty `functions` for a library that registers none.
    fn udf_list_reply(with_code: bool) -> Value {
        let entry = |name: &str, functions: &[&str], code: &str| {
            let mut entry = vec![
                bulk("library_name"),
                bulk(name),
                bulk("functions"),
                Value::Array(functions.iter().map(|f| bulk(f)).collect()),
            ];
            if with_code {
                entry.extend([bulk("library_code"), bulk(code)]);
            }
            Value::Array(entry)
        };
        Value::Array(vec![
            entry("mylib", &["f", "g"], "falkor.register('f', f)"),
            entry("empty", &[], "var x = 1;"),
        ])
    }

    fn udf_list_maps(with_code: bool) -> Value {
        let entry = |name: &str, functions: &[&str], code: &str| {
            let mut entry = vec![
                (bulk("library_name"), bulk(name)),
                (
                    bulk("functions"),
                    Value::Array(functions.iter().map(|f| bulk(f)).collect()),
                ),
            ];
            if with_code {
                entry.push((bulk("library_code"), bulk(code)));
            }
            Value::Map(entry)
        };
        Value::Array(vec![
            entry("mylib", &["f", "g"], "falkor.register('f', f)"),
            entry("empty", &[], "var x = 1;"),
        ])
    }

    fn shape_list(reply: Value) -> GraphResult<Value> {
        shape_admin_reply(GraphAdminKind::UdfList, reply)
    }

    #[test]
    fn a_udf_list_reply_becomes_an_array_of_maps() {
        assert_eq!(
            shape_list(udf_list_reply(false)).unwrap(),
            udf_list_maps(false)
        );
    }

    #[test]
    fn a_udf_list_reply_with_code_keeps_it_last() {
        assert_eq!(
            shape_list(udf_list_reply(true)).unwrap(),
            udf_list_maps(true)
        );
    }

    #[test]
    fn an_empty_udf_list_reply_stays_empty() {
        let none = Value::Array(vec![]);
        assert_eq!(shape_list(none.clone()).unwrap(), none);
    }

    #[test]
    fn a_udf_list_reply_of_maps_is_kept() {
        assert_eq!(
            shape_list(udf_list_maps(true)).unwrap(),
            udf_list_maps(true)
        );
    }

    #[test]
    fn a_per_node_udf_list_reply_stays_per_node_and_is_shaped() {
        let per_node = Value::Map(vec![
            (bulk("10.0.0.1:6379"), udf_list_reply(false)),
            (bulk("10.0.0.2:6379"), Value::Array(vec![])),
        ]);
        let per_node = combine_admin_reply(GraphAdminKind::UdfList, per_node, true).unwrap();
        assert_eq!(
            shape_list(per_node).unwrap(),
            Value::Map(vec![
                (bulk("10.0.0.1:6379"), udf_list_maps(false)),
                (bulk("10.0.0.2:6379"), Value::Array(vec![])),
            ])
        );
    }

    #[test]
    fn a_malformed_udf_list_reply_is_undecodable_and_names_no_value() {
        let secret = || bulk("secret");
        let flat = |items: Vec<Value>| Value::Array(items);
        let one = |entry: Value| Value::Array(vec![entry]);
        for reply in [
            Value::Int(1),
            secret(),
            Value::SimpleString("secret".into()),
            Value::Nil,
            // An entry that isn't a list of pairs.
            one(secret()),
            one(flat(vec![
                bulk("library_name"),
                secret(),
                bulk("functions"),
            ])),
            // A key that isn't a string.
            one(flat(vec![Value::Nil, secret()])),
            one(Value::Map(vec![(Value::Int(1), secret())])),
            // Flat arrays and maps mixed.
            Value::Array(vec![flat(vec![bulk("k"), secret()]), Value::Map(vec![])]),
            Value::Array(vec![Value::Map(vec![]), flat(vec![bulk("k"), secret()])]),
            // A node's reply that isn't an array.
            Value::Map(vec![(bulk("10.0.0.1:6379"), secret())]),
        ] {
            let err = shape_list(reply.clone()).unwrap_err();
            assert!(
                matches!(err, GraphError::Undecodable(_)),
                "{reply:?}: {err:?}"
            );
            let err = RedisError::from(err);
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
            assert!(!err.to_string().contains("secret"), "{err}");
        }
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
    fn per_node_write_replies_merge_into_one_ok() {
        let oks = Value::Map(vec![
            (bulk("10.0.0.1:6379"), Value::Okay),
            (bulk("10.0.0.2:6379"), Value::Okay),
        ]);
        for kind in [
            GraphAdminKind::ConfigSet,
            GraphAdminKind::UdfLoad,
            GraphAdminKind::UdfDelete,
            GraphAdminKind::UdfFlush,
        ] {
            assert_eq!(
                combine_admin_reply(kind, oks.clone(), true).unwrap(),
                Value::Okay,
                "{kind:?}"
            );
            assert_eq!(shape_admin_reply(kind, Value::Okay).unwrap(), Value::Okay);
        }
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
            (
                GraphAdminKind::UdfLoad,
                Value::Map(vec![
                    (bulk("10.0.0.1:6379"), Value::Okay),
                    (bulk("10.0.0.2:6379"), Value::Int(1)),
                ]),
            ),
        ] {
            let err = combine_admin_reply(kind, reply, true).unwrap_err();
            assert!(matches!(err, GraphError::Undecodable(_)), "{err:?}");
        }
    }
}
