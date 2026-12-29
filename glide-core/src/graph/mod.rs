// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! FalkorDB graph commands that glide-core builds and decodes.
//!
//! A typed graph call reaches core in one of two ways:
//!
//! - The bindings ask for the graph request types, which
//!   `RequestType::get_command` builds as a [`Cmd`] marked with
//!   [`Cmd::set_typed_graph_call`]. `Client::send_command` sees the mark,
//!   checks the command in `prepare`, sends it and returns
//!   [`GraphReply::into_value`], the versioned tagged form the bindings decode
//!   (specified in the `value` module).
//! - Rust callers build a [`GraphQuery`], checked when built, and pass it to
//!   `Client::send_graph_command`, which returns the [`GraphReply`] itself.
//!
//! Both paths check the graph name and the query in one function, and send
//! the same server command, built in one place: a query's parameters go in
//! FalkorDB's `CYPHER name=value …` prefix, written by the `params` module,
//! and its server timeout in `TIMEOUT <ms>`, which the client also waits for
//! (plus 0.5 s) instead of its request timeout. Raw `GRAPH.*` custom commands
//! are never marked, so they go out unchanged and keep their raw replies.
//!
//! Every typed query also sends `SCHEMA_HASH`, so its reply names the
//! labels, relationship types and property keys of the nodes and edges it
//! returns; the `schema` module keeps those names per client and explains
//! why a stale entry can't give a wrong name.
//!
//! `GRAPH.EXPLAIN` and `GRAPH.PROFILE` are typed calls too, as the
//! [`GraphQueryKind::Explain`] and [`GraphQueryKind::Profile`] queries:
//! built and checked like the others, but sent without `--compact` and
//! `SCHEMA_HASH`, and parsed by the `plan` module into a [`Plan`] or a
//! [`Profile`] (`Client::send_graph_explain` and `send_graph_profile`), or
//! that module's flat form for the bindings (`GraphExplain`, `GraphProfile`).
//!
//! # Limits
//!
//! - Typed calls can't be batched or sent on a scoped connection yet; raw
//!   `GRAPH.*` commands can. While a raw `MULTI` is open a typed call is
//!   refused: close the transaction with `EXEC` or `DISCARD` first.
//! - The reply parser caps a reply at 100 nested RESP levels. A compact list
//!   or map takes two, so a value nested about 49 levels deep exceeds it.
//!   A parameter may be nested up to 100 levels, an input bound only: one
//!   nested past about 49 can be sent but not returned.
//! - Typed queries need FalkorDB 6.2.0 or later, which answers
//!   `SCHEMA_HASH` (checked on 6.2.0 and 6.4.0). An older server ignores the
//!   argument (checked on 4.10.3), and the call fails with "server does not
//!   support SCHEMA_HASH; FalkorDB 6.2.0 or later is required" after the
//!   query ran.
//! - FalkorDB enforces a write's `TIMEOUT` only when the server sets
//!   `TIMEOUT_DEFAULT` or `TIMEOUT_MAX`, so the client can give up on a write
//!   that later finishes.
//! - The bindings path decodes the reply into [`GraphValue`]s and then builds
//!   the tagged form from them: one extra allocation per cell. An in-place
//!   conversion could replace it later without changing the tagged form.

mod decode;
mod error;
mod params;
mod plan;
mod schema;
mod value;

use std::num::NonZeroU64;
use std::time::Duration;

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, RedisResult, Value, cmd};

pub(crate) use decode::decode_reply;
pub(crate) use error::{GraphError, GraphResult, UnsupportedPlace};
pub(crate) use params::hide_parameter_values;
pub(crate) use schema::SchemaCache;

/// Decodes a compact `GRAPH.QUERY` or `GRAPH.RO_QUERY` reply, as the graph
/// hook does. Public only for the shared fixture tests; not a stable API.
#[doc(hidden)]
pub use decode::decode_query_reply;
pub use params::{GraphParam, GraphParams};
pub use plan::{Operation, Plan, Profile, ProfiledOperation};
#[doc(hidden)]
pub use plan::{decode_explain_reply, decode_profile_reply};
pub use value::{
    GRAPH_REPLY_FORMAT_VERSION, GraphEdge, GraphMap, GraphNode, GraphPath, GraphReply,
    GraphStatistics, GraphString, GraphValue,
};

/// Which typed graph query a [`GraphQuery`] runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GraphQueryKind {
    /// `GRAPH.QUERY`: any Cypher query, reads and writes. Without a route it
    /// goes to the graph's primary.
    Query,
    /// `GRAPH.RO_QUERY`: a read-only query; the server rejects a write.
    /// Without a route it follows the client's read-from setting, so it can go
    /// to a replica.
    RoQuery,
    /// `GRAPH.EXPLAIN`: the query's plan, without running it. It takes no
    /// server timeout. It goes to the graph's primary: FalkorDB flags it as a
    /// write, so a replica refuses it. Send it with
    /// `Client::send_graph_explain`.
    Explain,
    /// `GRAPH.PROFILE`: runs the query, writes included, and returns its plan
    /// with what each operation did. It goes to the graph's primary and, like
    /// `GRAPH.QUERY`, creates a graph that doesn't exist. Send it with
    /// `Client::send_graph_profile`.
    Profile,
}

impl GraphQueryKind {
    /// Every kind, for matching a command name back to its kind. A new kind
    /// goes here too, or `prepare` refuses it.
    const ALL: [GraphQueryKind; 4] = [
        GraphQueryKind::Query,
        GraphQueryKind::RoQuery,
        GraphQueryKind::Explain,
        GraphQueryKind::Profile,
    ];

    /// The server command, the one place each name is spelled.
    pub(crate) fn command_name(self) -> &'static str {
        match self {
            GraphQueryKind::Query => "GRAPH.QUERY",
            GraphQueryKind::RoQuery => "GRAPH.RO_QUERY",
            GraphQueryKind::Explain => "GRAPH.EXPLAIN",
            GraphQueryKind::Profile => "GRAPH.PROFILE",
        }
    }

    /// Whether the reply is a plan (the `plan` module) rather than a result
    /// set, decoded from the `--compact` form with the schema cache.
    pub(crate) fn returns_plan(self) -> bool {
        matches!(self, GraphQueryKind::Explain | GraphQueryKind::Profile)
    }

    /// Refuses a server timeout for `GRAPH.EXPLAIN`, which takes none.
    fn check_server_timeout(self, timeout: Option<NonZeroU64>) -> GraphResult<()> {
        if self == GraphQueryKind::Explain && timeout.is_some() {
            return Err(argument_error("GRAPH.EXPLAIN takes no server timeout"));
        }
        Ok(())
    }

    /// The kind whose server command is `name`, matched exactly.
    fn from_command_name(name: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.command_name().as_bytes() == name)
    }
}

/// A typed graph query: the command, the graph name, the query text, its
/// parameters and its server timeout. Each part is checked when it is set,
/// so a `GraphQuery` is always one core can send, through the method for its
/// kind: `Client::send_graph_command` for [`GraphQueryKind::Query`] and
/// [`GraphQueryKind::RoQuery`], `send_graph_explain` for
/// [`GraphQueryKind::Explain`], `send_graph_profile` for
/// [`GraphQueryKind::Profile`]. The others refuse it.
#[derive(Clone, Debug, PartialEq)]
pub struct GraphQuery {
    kind: GraphQueryKind,
    graph: Vec<u8>,
    query: Vec<u8>,
    params: GraphParams,
    server_timeout: Option<NonZeroU64>,
}

impl GraphQuery {
    /// A query of `kind` on `graph`.
    ///
    /// # Errors
    ///
    /// `ClientError` when the graph name or the query holds a NUL byte, which
    /// FalkorDB would cut them at.
    pub fn new(
        kind: GraphQueryKind,
        graph: impl Into<Vec<u8>>,
        query: impl Into<Vec<u8>>,
    ) -> RedisResult<Self> {
        let (graph, query) = (graph.into(), query.into());
        check_text(&graph, &query)?;
        Ok(GraphQuery {
            kind,
            graph,
            query,
            params: GraphParams::default(),
            server_timeout: None,
        })
    }

    /// The query with `params`, sent in FalkorDB's `CYPHER` prefix.
    pub fn with_params(mut self, params: GraphParams) -> Self {
        self.params = params;
        self
    }

    /// The query with a server timeout: FalkorDB's `TIMEOUT`, in whole
    /// milliseconds rounded up. The client then waits for the reply that long
    /// plus 0.5 s, instead of its request timeout. On a write the server
    /// enforces it only when its `TIMEOUT_DEFAULT` or `TIMEOUT_MAX` is set, so a
    /// write can still finish after the client gave up.
    ///
    /// # Errors
    ///
    /// `ClientError` for a zero timeout (leave it unset for none), one
    /// longer than `u64::MAX` milliseconds, or a [`GraphQueryKind::Explain`]
    /// query, which takes none.
    pub fn with_server_timeout(mut self, timeout: Duration) -> RedisResult<Self> {
        let ms = u64::try_from(timeout.as_nanos().div_ceil(1_000_000))
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or_else(|| {
                argument_error("a server timeout must be at least 1 ms and fit in 64 bits")
            })?;
        self.kind.check_server_timeout(Some(ms))?;
        self.server_timeout = Some(ms);
        Ok(self)
    }

    /// Which command the query runs.
    pub fn kind(&self) -> GraphQueryKind {
        self.kind
    }

    /// The graph name.
    pub fn graph(&self) -> &[u8] {
        &self.graph
    }

    /// The query text, without the parameter prefix.
    pub fn query(&self) -> &[u8] {
        &self.query
    }

    /// The parameters.
    pub fn params(&self) -> &GraphParams {
        &self.params
    }

    /// The server timeout, if set.
    pub fn server_timeout(&self) -> Option<Duration> {
        self.server_timeout
            .map(|ms| Duration::from_millis(ms.get()))
    }

    /// The server command: `<command> <graph> [CYPHER …] <query> --compact
    /// [TIMEOUT <ms>]`. `--compact` is the reply form [`decode_query_reply`]
    /// decodes; the client's `get_request_timeout` reads `TIMEOUT`. The
    /// client appends `SCHEMA_HASH <h>` when it sends the command. An
    /// explain or a profile gets neither `--compact` nor `SCHEMA_HASH`.
    pub(crate) fn to_cmd(&self) -> Cmd {
        server_command(
            self.kind,
            &self.graph,
            &self.query,
            &self.params,
            self.server_timeout,
        )
    }
}

/// Builds `<command> <graph> [CYPHER …] <query> --compact [TIMEOUT <ms>]`, the
/// one place the server command is written; without `--compact` for a kind
/// that returns a plan.
///
/// Without parameters the query is copied once, into the command. With them,
/// the prefix and the query are written into one buffer, which the command
/// takes over when it is past the inline limit and copies (once more, cheaply)
/// when it is under.
fn server_command(
    kind: GraphQueryKind,
    graph: &[u8],
    query: &[u8],
    params: &GraphParams<impl AsRef<str>>,
    server_timeout: Option<NonZeroU64>,
) -> Cmd {
    const COMPACT: &str = "--compact";
    // `TIMEOUT` and a value of up to 20 digits.
    const TIMEOUT_ROOM: usize = 32;
    let name = kind.command_name();
    let fixed = name.len() + graph.len() + COMPACT.len() + TIMEOUT_ROOM;
    let mut cmd = if params.is_empty() {
        let mut cmd = Cmd::with_capacity(6, fixed + query.len());
        cmd.arg(name).arg(graph).arg(query);
        cmd
    } else {
        let mut text = Vec::with_capacity(params.prefix_len_hint() + query.len());
        params.write_prefix(&mut text);
        text.extend_from_slice(query);
        let inline = if text.len() <= redis::SHARED_ARG_INLINE_MAX {
            text.len()
        } else {
            0
        };
        let mut cmd = Cmd::with_capacity(6, fixed + inline);
        cmd.arg(name)
            .arg(graph)
            .arg_shared(bytes::Bytes::from(text));
        cmd
    };
    if !kind.returns_plan() {
        cmd.arg(COMPACT);
    }
    if let Some(ms) = server_timeout {
        cmd.arg("TIMEOUT").arg(ms.get());
    }
    cmd
}

/// The server command for `kind`, marked as a typed graph call, as
/// `RequestType::get_command` builds the graph request types. The caller adds
/// the graph name and the query; `prepare` checks them.
pub(crate) fn typed_command(kind: GraphQueryKind) -> Cmd {
    let mut cmd = cmd(kind.command_name());
    cmd.set_typed_graph_call(true);
    cmd
}

fn argument_error(detail: impl Into<String>) -> GraphError {
    GraphError::Invalid(detail.into())
}

/// The check both paths share: FalkorDB cuts the graph name
/// (FalkorDB/FalkorDB#4138) and the query at their first NUL byte, so the
/// query would run on another graph, in a slot this name doesn't hash to, or
/// only its part before the NUL would run. Raw `GRAPH.*` commands are sent as
/// given.
fn check_text(graph: &[u8], query: &[u8]) -> GraphResult<()> {
    for (text, what) in [(graph, "graph name"), (query, "query")] {
        if text.contains(&0) {
            return Err(argument_error(format!("a {what} can't contain a NUL byte")));
        }
    }
    Ok(())
}

/// Checks a marked command from the bindings and turns it into the server
/// command.
///
/// The command takes the graph name and the query text, checked as
/// [`GraphQuery::new`] checks them, then the options in the token form the
/// `params` module specifies. Core adds `--compact`, the reply form
/// [`decode_query_reply`] decodes. Without options it appends that in place,
/// building no second command; with options it builds the command as
/// [`GraphQuery::to_cmd`] does and swaps in its arguments, keeping the
/// binding's span and flags. It goes to one node: a multi-node route would
/// merge the nodes' replies into a form that isn't a query reply.
///
/// An explain or a profile gets no `--compact`, and an explain no server
/// timeout.
///
/// Returns the kind, and the length of the parameter prefix it wrote before
/// the query, 0 for none, for [`hide_parameter_values`].
pub(crate) fn prepare(
    cmd: &mut Cmd,
    routing: Option<&RoutingInfo>,
) -> GraphResult<(GraphQueryKind, usize)> {
    let kind = cmd
        .arg_idx(0)
        .filter(|_| cmd.is_typed_graph_call())
        .and_then(GraphQueryKind::from_command_name)
        .ok_or_else(|| argument_error("not a typed graph command"))?;
    if matches!(routing, Some(RoutingInfo::MultiNode(_))) {
        return Err(argument_error(
            "a graph query goes to one node; route it to a single node",
        ));
    }
    let args = cmd.args_iter().len() - 1;
    let (Some(graph), Some(query)) = (cmd.arg_idx(1), cmd.arg_idx(2)) else {
        return Err(argument_error(format!(
            "a graph query takes a graph name and a query, got {args} arguments"
        )));
    };
    check_text(graph, query)?;
    if args == 2 {
        if !kind.returns_plan() {
            cmd.arg("--compact");
        }
        return Ok((kind, 0));
    }
    const FIRST_OPTION: usize = 3;
    let tokens: Vec<&[u8]> = (FIRST_OPTION..=args)
        .filter_map(|i| cmd.arg_idx(i))
        .collect();
    let (server_timeout, params) = params::parse_options(&tokens, FIRST_OPTION)?;
    kind.check_server_timeout(server_timeout)?;
    let server = server_command(kind, graph, query, &params, server_timeout);
    let prefix_len = server.arg_idx(2).map_or(0, |text| text.len() - query.len());
    cmd.replace_args(server);
    Ok((kind, prefix_len))
}

/// Fails a typed graph call bound for `place`, before anything is sent:
/// batches and scoped connections skip the graph hook, so it would go out
/// without `--compact` and its reply would come back undecoded. Raw `GRAPH.*`
/// commands go there as before. For the places that skip the hook (`Batch`,
/// `ScopedConnection`); the hook refuses `OpenMulti` itself.
pub(crate) fn refuse_typed(cmd: &Cmd, place: UnsupportedPlace) -> GraphResult<()> {
    if cmd.is_typed_graph_call() {
        return Err(GraphError::Unsupported(place));
    }
    Ok(())
}

/// Fails a typed graph call whose reply is `QUEUED`: a transaction was open on
/// the connection although the client's tracking said otherwise (a raw
/// `DISCARD` the server rejected, a `MULTI` that only some nodes accepted). The
/// server queued the query, so `EXEC` will run it and return its raw reply;
/// nothing has run yet.
pub(crate) fn refuse_queued(reply: &Value) -> GraphResult<()> {
    if matches!(reply, Value::SimpleString(status) if status == "QUEUED") {
        return Err(GraphError::Queued);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::{ErrorKind, RedisError};

    fn args(cmd: &Cmd) -> Vec<Vec<u8>> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => b.to_vec(),
                redis::Arg::Cursor => b"<cursor>".to_vec(),
            })
            .collect()
    }

    #[test]
    fn typed_command_is_marked_and_a_raw_one_is_not() {
        assert!(typed_command(GraphQueryKind::Query).is_typed_graph_call());
        assert!(!cmd("GRAPH.QUERY").is_typed_graph_call());
        let mut cloned = typed_command(GraphQueryKind::Query);
        cloned.arg("g");
        assert!(cloned.clone().is_typed_graph_call());
    }

    #[test]
    fn a_graph_query_checks_its_text_when_built() {
        let query = GraphQuery::new(GraphQueryKind::RoQuery, "social", "RETURN 1").unwrap();
        assert_eq!(query.kind(), GraphQueryKind::RoQuery);
        assert_eq!(query.graph(), b"social");
        assert_eq!(query.query(), b"RETURN 1");
        let cases: [(&[u8], &[u8], &str); 2] = [
            (b"victim\0x", b"RETURN 1", "graph name"),
            (b"g", b"MATCH (n) RETURN n\0 CREATE (:N)", "query"),
        ];
        for (graph, text, what) in cases {
            let err = GraphQuery::new(GraphQueryKind::Query, graph, text).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError);
            assert!(
                err.to_string()
                    .contains(&format!("a {what} can't contain a NUL")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_graph_query_builds_its_server_command() {
        for (kind, name) in [
            (GraphQueryKind::Query, "GRAPH.QUERY"),
            (GraphQueryKind::RoQuery, "GRAPH.RO_QUERY"),
        ] {
            let cmd = GraphQuery::new(kind, "social", "RETURN 1")
                .unwrap()
                .to_cmd();
            assert_eq!(
                args(&cmd),
                [
                    name.as_bytes(),
                    b"social".as_slice(),
                    b"RETURN 1",
                    b"--compact"
                ]
            );
        }
    }

    #[test]
    fn prepare_appends_compact_to_a_query() {
        for (kind, name) in [
            (GraphQueryKind::Query, "GRAPH.QUERY"),
            (GraphQueryKind::RoQuery, "GRAPH.RO_QUERY"),
        ] {
            let mut cmd = typed_command(kind);
            cmd.arg("social").arg("RETURN 1");
            prepare(&mut cmd, None).unwrap();
            assert_eq!(
                args(&cmd),
                [
                    name.as_bytes(),
                    b"social".as_slice(),
                    b"RETURN 1",
                    b"--compact"
                ]
            );
        }
    }

    /// An explain or a profile is the query's command without `--compact`,
    /// on both paths.
    #[rstest::rstest]
    #[case::explain(GraphQueryKind::Explain, "GRAPH.EXPLAIN")]
    #[case::profile(GraphQueryKind::Profile, "GRAPH.PROFILE")]
    fn explain_and_profile_are_sent_without_compact(
        #[case] kind: GraphQueryKind,
        #[case] name: &str,
    ) {
        let mut cmd = typed_command(kind);
        cmd.arg("g").arg("RETURN 1");
        assert_eq!(prepare(&mut cmd, None).unwrap(), (kind, 0));
        assert_eq!(args(&cmd), [name.as_bytes(), b"g", b"RETURN 1"]);
        let built = GraphQuery::new(kind, "g", "RETURN 1").unwrap().to_cmd();
        assert_eq!(args(&built), args(&cmd));
    }

    /// Their parameters go in the `CYPHER` prefix, still without `--compact`,
    /// and `prepare` returns the prefix's length.
    #[rstest::rstest]
    #[case::explain(GraphQueryKind::Explain, "GRAPH.EXPLAIN")]
    #[case::profile(GraphQueryKind::Profile, "GRAPH.PROFILE")]
    fn explain_and_profile_send_parameters_in_the_prefix(
        #[case] kind: GraphQueryKind,
        #[case] name: &str,
    ) {
        let mut cmd = typed_command(kind);
        for a in ["g", "RETURN $n", "PARAM", "n", "I", "1"] {
            cmd.arg(a);
        }
        const PREFIX: &str = "CYPHER `n`=1 ";
        assert_eq!(prepare(&mut cmd, None).unwrap(), (kind, PREFIX.len()));
        assert_eq!(
            args(&cmd),
            [name.as_bytes(), b"g", b"CYPHER `n`=1 RETURN $n"]
        );
    }

    #[test]
    fn a_profile_keeps_its_server_timeout() {
        let mut cmd = typed_command(GraphQueryKind::Profile);
        cmd.arg("g").arg("RETURN 1").arg("TIMEOUT").arg("5");
        prepare(&mut cmd, None).unwrap();
        assert_eq!(
            args(&cmd),
            [
                b"GRAPH.PROFILE".as_slice(),
                b"g",
                b"RETURN 1",
                b"TIMEOUT",
                b"5"
            ]
        );
        let profile = GraphQuery::new(GraphQueryKind::Profile, "g", "RETURN 1")
            .unwrap()
            .with_server_timeout(Duration::from_millis(5))
            .unwrap();
        assert_eq!(args(&profile.to_cmd()), args(&cmd));
    }

    /// Each graph request type builds its own command, marked as typed.
    #[rstest::rstest]
    #[case::query(crate::request_type::RequestType::GraphQuery, "GRAPH.QUERY")]
    #[case::ro_query(crate::request_type::RequestType::GraphRoQuery, "GRAPH.RO_QUERY")]
    #[case::explain(crate::request_type::RequestType::GraphExplain, "GRAPH.EXPLAIN")]
    #[case::profile(crate::request_type::RequestType::GraphProfile, "GRAPH.PROFILE")]
    fn each_graph_request_type_builds_its_command(
        #[case] request: crate::request_type::RequestType,
        #[case] name: &str,
    ) {
        let cmd = request.get_command().unwrap();
        assert_eq!(args(&cmd), [name.as_bytes()]);
        assert!(cmd.is_typed_graph_call());
    }

    #[test]
    fn an_explain_takes_no_server_timeout() {
        let mut cmd = typed_command(GraphQueryKind::Explain);
        cmd.arg("g").arg("RETURN 1").arg("TIMEOUT").arg("5");
        let err = RedisError::from(prepare(&mut cmd, None).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError);
        assert!(err.to_string().contains("takes no server timeout"), "{err}");
        assert_eq!(args(&cmd).len(), 5, "left as given");
        let err = GraphQuery::new(GraphQueryKind::Explain, "g", "RETURN 1")
            .unwrap()
            .with_server_timeout(Duration::from_millis(5))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ClientError);
        assert!(err.to_string().contains("takes no server timeout"), "{err}");
    }

    #[test]
    fn compression_never_rebuilds_a_typed_command() {
        // The bindings rebuild a command with `Cmd::new()` to compress its
        // arguments, which would drop the flag. They only do it for names that
        // `from_command_name` knows, so graph names must stay out of it.
        use crate::compression::CommandCompressionBehavior;
        use crate::request_type::RequestType;
        for name in [
            "GRAPH.QUERY",
            "GRAPH.RO_QUERY",
            "graph.query",
            "GRAPH.EXPLAIN",
            "GRAPH.PROFILE",
        ] {
            assert!(RequestType::from_command_name(name).is_none(), "{name}");
        }
        for request in [
            RequestType::GraphQuery,
            RequestType::GraphRoQuery,
            RequestType::GraphExplain,
            RequestType::GraphProfile,
        ] {
            assert!(matches!(
                request.compression_behavior(),
                CommandCompressionBehavior::NoCompression
            ));
            assert!(request.get_command().unwrap().is_typed_graph_call());
        }
    }

    /// The numbers are shared with every binding's protobuf and FFI enums.
    #[cfg(feature = "proto")]
    #[test]
    fn graph_request_types_keep_their_numbers_through_protobuf() {
        use crate::command_request::RequestType as ProtobufRequestType;
        use crate::request_type::RequestType;
        for (number, request) in [
            (2201, RequestType::GraphQuery),
            (2202, RequestType::GraphRoQuery),
            (2218, RequestType::GraphExplain),
            (2219, RequestType::GraphProfile),
        ] {
            assert_eq!(request as u32, number);
            let from_protobuf = RequestType::from(
                ::protobuf::EnumOrUnknown::<ProtobufRequestType>::from_i32(number as i32),
            );
            assert_eq!(from_protobuf as u32, number, "{number}");
        }
    }

    #[test]
    fn prepare_rejects_missing_or_unknown_arguments() {
        // `--compact` after the query is refused: core adds it itself. The
        // token parser's own cases are in the `params` module.
        for extra in [
            &[][..],
            &["g"],
            &["g", "RETURN 1", "--compact"],
            &["g", "RETURN 1", "TIMEOUT", "0"],
        ] {
            let mut cmd = typed_command(GraphQueryKind::Query);
            for a in extra {
                cmd.arg(*a);
            }
            let err = RedisError::from(prepare(&mut cmd, None).unwrap_err());
            assert_eq!(err.kind(), ErrorKind::ClientError, "{extra:?}");
            assert_eq!(args(&cmd).len(), extra.len() + 1, "left as given");
        }
    }

    #[test]
    fn prepare_turns_options_into_the_server_command_and_keeps_the_marks() {
        let mut cmd = typed_command(GraphQueryKind::RoQuery);
        cmd.set_is_blocking(true);
        for a in [
            "social",
            "RETURN $n",
            "TIMEOUT",
            "1500",
            "PARAM",
            "n",
            "S",
            "Al\"ice",
        ] {
            cmd.arg(a);
        }
        prepare(&mut cmd, None).unwrap();
        assert_eq!(
            args(&cmd),
            [
                b"GRAPH.RO_QUERY".as_slice(),
                b"social",
                b"CYPHER `n`=\"Al\\\"ice\" RETURN $n",
                b"--compact",
                b"TIMEOUT",
                b"1500"
            ]
        );
        assert!(cmd.is_typed_graph_call() && cmd.is_blocking(), "marks kept");
        // A timeout alone adds no prefix; the Rust path builds the same command.
        let mut cmd = typed_command(GraphQueryKind::Query);
        cmd.arg("g").arg("RETURN 1").arg("TIMEOUT").arg("20");
        prepare(&mut cmd, None).unwrap();
        let built = GraphQuery::new(GraphQueryKind::Query, "g", "RETURN 1")
            .unwrap()
            .with_server_timeout(Duration::from_millis(20))
            .unwrap()
            .to_cmd();
        assert_eq!(args(&cmd), args(&built));
    }

    #[test]
    fn a_graph_query_carries_parameters_and_a_server_timeout() {
        let params = GraphParams::new(vec![("x".into(), GraphParam::Double(1.0))]).unwrap();
        let query = GraphQuery::new(GraphQueryKind::Query, "g", "RETURN $x")
            .unwrap()
            .with_params(params.clone())
            .with_server_timeout(Duration::from_micros(1500))
            .unwrap();
        assert_eq!(query.params(), &params);
        assert_eq!(query.query(), b"RETURN $x", "without the prefix");
        // Rounded up to whole milliseconds.
        assert_eq!(query.server_timeout(), Some(Duration::from_millis(2)));
        assert_eq!(
            args(&query.to_cmd()),
            [
                b"GRAPH.QUERY".as_slice(),
                b"g",
                b"CYPHER `x`=1.0 RETURN $x",
                b"--compact",
                b"TIMEOUT",
                b"2"
            ]
        );
        for bad in [Duration::ZERO, Duration::MAX] {
            let err = GraphQuery::new(GraphQueryKind::Query, "g", "RETURN 1")
                .unwrap()
                .with_server_timeout(bad)
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError, "{bad:?}");
        }
        assert_eq!(
            GraphQuery::new(GraphQueryKind::Query, "g", "RETURN 1")
                .unwrap()
                .with_server_timeout(Duration::from_nanos(1))
                .unwrap()
                .server_timeout(),
            Some(Duration::from_millis(1))
        );
    }

    #[test]
    fn prepare_keeps_the_span_when_it_rebuilds_the_command() {
        let span = glide_telemetry::GlideOpenTelemetry::new_span("graph");
        let mut cmd = typed_command(GraphQueryKind::Query);
        cmd.set_span(Some(span.clone()));
        cmd.arg("g").arg("RETURN 1").arg("TIMEOUT").arg("5");
        prepare(&mut cmd, None).unwrap();
        assert_eq!(args(&cmd).len(), 6, "rebuilt");
        let kept = cmd.span().expect("the span is kept");
        assert_eq!(kept.id(), span.id());
    }

    #[test]
    fn prepare_rejects_a_command_that_is_not_a_typed_graph_query() {
        // Another graph command, an unmarked query, a lowercase name, a name
        // with the query's name as a prefix or with a trailing space, an empty
        // name.
        let marked = |name| {
            let mut cmd = cmd(name);
            cmd.set_typed_graph_call(true);
            cmd
        };
        for mut cmd in [
            marked("GRAPH.DELETE"),
            cmd("GRAPH.QUERY"),
            marked("graph.query"),
            marked("GRAPH.QUERYX"),
            marked("GRAPH.QUERY "),
            marked(""),
        ] {
            cmd.arg("g").arg("RETURN 1");
            assert_eq!(
                RedisError::from(prepare(&mut cmd, None).unwrap_err()).kind(),
                ErrorKind::ClientError
            );
        }
    }

    #[test]
    fn prepare_rejects_a_nul_byte_in_the_graph_name_or_the_query() {
        let cases: [(&[u8], &[u8], &str); 2] = [
            (b"victim\0x", b"RETURN 1", "graph name"),
            (b"g", b"MATCH (n) RETURN n\0 CREATE (:N)", "query"),
        ];
        for kind in GraphQueryKind::ALL {
            for (graph, query, what) in cases {
                let mut cmd = typed_command(kind);
                cmd.arg(graph).arg(query);
                let err = RedisError::from(prepare(&mut cmd, None).unwrap_err());
                assert_eq!(err.kind(), ErrorKind::ClientError);
                assert!(
                    err.to_string()
                        .contains(&format!("a {what} can't contain a NUL")),
                    "{err}"
                );
                assert_eq!(args(&cmd).len(), 3, "nothing is appended");
            }
        }
    }

    #[test]
    fn prepare_takes_a_single_node_route_and_rejects_a_multi_node_one() {
        use redis::cluster_routing::{
            MultipleNodeRoutingInfo, ResponsePolicy, Route, SingleNodeRoutingInfo, SlotAddr,
        };
        let query = || {
            let mut cmd = typed_command(GraphQueryKind::RoQuery);
            cmd.arg("g").arg("RETURN 1");
            cmd
        };
        let single = RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route::new(
            0,
            SlotAddr::ReplicaOptional,
        )));
        prepare(&mut query(), Some(&single)).unwrap();
        for multi in [
            RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None)),
            RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllNodes,
                Some(ResponsePolicy::AllSucceeded),
            )),
        ] {
            let err = RedisError::from(prepare(&mut query(), Some(&multi)).unwrap_err());
            assert_eq!(err.kind(), ErrorKind::ClientError, "{multi:?}");
        }
    }

    #[test]
    fn a_typed_call_is_refused_where_the_hook_does_not_run() {
        let mut raw = cmd("GRAPH.QUERY");
        raw.arg("g").arg("RETURN 1");
        assert!(refuse_typed(&raw, UnsupportedPlace::Batch).is_ok());
        let err = RedisError::from(
            refuse_typed(
                &typed_command(GraphQueryKind::Query),
                UnsupportedPlace::Batch,
            )
            .unwrap_err(),
        );
        assert_eq!(err.kind(), ErrorKind::ClientError);
        assert!(
            err.to_string().contains("can't be sent in a batch"),
            "{err}"
        );
    }

    #[test]
    fn a_queued_reply_is_refused_and_any_other_reply_is_not() {
        let err =
            RedisError::from(refuse_queued(&Value::SimpleString("QUEUED".into())).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError);
        assert!(err.to_string().contains("EXEC will run it"), "{err}");
        for reply in [
            Value::Okay,
            Value::SimpleString("OK".into()),
            Value::Array(vec![]),
        ] {
            assert!(refuse_queued(&reply).is_ok(), "{reply:?}");
        }
    }
}
