// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Deleting and copying graphs: `GRAPH.DELETE <graph>` and
//! `GRAPH.COPY <source> <destination>` as typed calls.
//!
//! Core sends them as given, without `--compact` or `SCHEMA_HASH`, after
//! checking their arguments, and returns `OK`. FalkorDB's errors pass through
//! unchanged: a missing graph ("Invalid graph operation on empty key"), an
//! existing destination, the source itself included ("destination: key
//! already exists", as GLIDE shows it), and a key of another type, the
//! destination included ("Existing: key has wrong Redis type").
//!
//! A typed delete drops the graph's schema-cache entry for the database it
//! ran on, once the server has replied `OK`. A failed delete leaves the entry:
//! the graph may still be there. Without this the entry would still be safe,
//! since the server checks its hash on every query, but it would hold names
//! of a graph that is gone until the cache evicts it. The database is the one
//! selected when the delete was sent; a `SELECT` on another clone at that
//! moment can leave the entry in place, which the server's hash check still
//! covers. So can a query on another clone whose reply was in flight when the
//! delete ran: its names may come back into the cache afterwards. The client
//! doesn't track that, since a stale entry costs at most one reply with names.
//!
//! A copy carries the source's data, indexes and constraints to a new graph,
//! and leaves the cache alone: the copy gets no entry. Seeding one from the
//! source's entry would save one reply with names, on the copy's first query;
//! not seeding keeps the call simple. A seeded entry would be harmless even if
//! stale, since the server checks its hash, but the saving is small.
//!
//! # Cluster
//!
//! Both keys of `GRAPH.COPY` must hash to one slot. Core doesn't check it:
//! the server rejects the call with its `CROSSSLOT` error, as it does for any
//! multi-key command, and nothing is copied. Put the shared part of the names
//! in braces, a hash tag: `{social}` and `{social}backup` share a slot.
//!
//! # Timeouts
//!
//! `GRAPH.COPY` takes no `TIMEOUT` argument and runs on the server's main
//! thread: about 0.6 s for a million nodes on FalkorDB 6.4.1, and longer for
//! larger graphs. Run it on a client with a larger request
//! timeout. A client that gives up waiting doesn't stop the copy.
//!
//! # The bindings' token form
//!
//! `GraphDelete` carries the graph name; `GraphCopy` the source and the
//! destination graph names. Both return `OK`.

use redis::cluster_routing::RoutingInfo;
use redis::{Cmd, Value, cmd};

use super::decode::kind;
use super::error::{GraphError, GraphResult};
use super::schema::SchemaCache;
use super::{argument_error, check_single_node};

/// A typed delete or copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LifecycleCall {
    /// `GRAPH.DELETE <graph>`.
    Delete,
    /// `GRAPH.COPY <source> <destination>`.
    Copy,
}

impl LifecycleCall {
    const ALL: [LifecycleCall; 2] = [LifecycleCall::Delete, LifecycleCall::Copy];

    /// The server command, also the marked command's name.
    fn command_name(self) -> &'static str {
        match self {
            LifecycleCall::Delete => "GRAPH.DELETE",
            LifecycleCall::Copy => "GRAPH.COPY",
        }
    }

    /// The graph names the call takes, for the argument count and its error.
    fn names(self) -> &'static [&'static str] {
        match self {
            LifecycleCall::Delete => &["a graph name"],
            LifecycleCall::Copy => &["a source graph name", "a destination graph name"],
        }
    }

    /// The lifecycle call a marked command makes, if it is one.
    pub(crate) fn of(cmd: &Cmd) -> Option<Self> {
        if !cmd.is_typed_graph_call() {
            return None;
        }
        let name = cmd.arg_idx(0)?;
        Self::ALL
            .into_iter()
            .find(|call| call.command_name().as_bytes() == name)
    }

    /// The command `RequestType::get_command` builds for this call; the
    /// caller adds the graph names.
    pub(crate) fn typed_command(self) -> Cmd {
        let mut cmd = cmd(self.command_name());
        cmd.set_typed_graph_call(true);
        cmd
    }

    /// Checks the arguments and the route of a marked command, which is then
    /// sent as it is.
    ///
    /// FalkorDB cuts a graph name at its first NUL byte
    /// (FalkorDB/FalkorDB#4138), so the call would delete or copy another
    /// graph, maybe in another slot; it is refused. Errors give positions,
    /// never a name.
    pub(crate) fn check(self, cmd: &Cmd, routing: Option<&RoutingInfo>) -> GraphResult<()> {
        check_single_node(routing)?;
        let names = self.names();
        let args = cmd.args_iter().len() - 1;
        if args != names.len() {
            return Err(argument_error(format!(
                "{} takes {}, got {args} arguments",
                self.command_name(),
                names.join(" and "),
            )));
        }
        for i in 1..=args {
            if cmd.arg_idx(i).is_some_and(|name| name.contains(&0)) {
                return Err(argument_error(format!(
                    "argument {i}: a graph name can't contain a NUL byte"
                )));
            }
        }
        Ok(())
    }

    /// Takes the server's reply to the checked command `cmd`, sent while the
    /// client had `database` selected, and returns what the caller gets: `OK`.
    /// A delete then drops the graph's entry in `schemas`. Any other reply
    /// leaves the cache alone (an error reply returns before this).
    pub(crate) fn finish(
        self,
        reply: Value,
        cmd: &Cmd,
        database: u32,
        schemas: &SchemaCache,
    ) -> GraphResult<Value> {
        match reply {
            Value::Okay => {}
            Value::SimpleString(status) if status == "OK" => {}
            // The reply's kind only: its content could hold user data.
            other => {
                return Err(GraphError::Undecodable(format!(
                    "{}: expected OK, got {}",
                    self.command_name(),
                    kind(&other)
                )));
            }
        }
        if self == LifecycleCall::Delete {
            schemas.remove(database, cmd.arg_idx(1).unwrap_or_default());
        }
        Ok(Value::Okay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::schema::SchemaNames;
    use redis::{ErrorKind, RedisError};
    use std::sync::Arc;

    fn marked(call: LifecycleCall, args: &[&[u8]]) -> Cmd {
        let mut cmd = call.typed_command();
        for arg in args {
            cmd.arg(*arg);
        }
        cmd
    }

    #[track_caller]
    fn refused(call: LifecycleCall, args: &[&[u8]]) -> String {
        let err = RedisError::from(call.check(&marked(call, args), None).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        err.to_string()
    }

    #[test]
    fn only_a_marked_delete_or_copy_is_a_lifecycle_call() {
        assert_eq!(
            LifecycleCall::of(&LifecycleCall::Delete.typed_command()),
            Some(LifecycleCall::Delete)
        );
        assert_eq!(
            LifecycleCall::of(&LifecycleCall::Copy.typed_command()),
            Some(LifecycleCall::Copy)
        );
        let mut lowercase = cmd("graph.delete");
        lowercase.set_typed_graph_call(true);
        for other in [
            cmd("GRAPH.DELETE"),
            lowercase,
            crate::graph::typed_command(crate::graph::GraphQueryKind::Query),
        ] {
            assert_eq!(LifecycleCall::of(&other), None);
        }
    }

    #[test]
    fn each_call_takes_its_graph_names() {
        LifecycleCall::Delete
            .check(&marked(LifecycleCall::Delete, &[b"g"]), None)
            .unwrap();
        LifecycleCall::Copy
            .check(&marked(LifecycleCall::Copy, &[b"g", b"h"]), None)
            .unwrap();
    }

    #[test]
    fn a_graph_name_missing_or_extra_is_refused() {
        for (call, args, want) in [
            (
                LifecycleCall::Delete,
                &[][..],
                "GRAPH.DELETE takes a graph name, got 0 arguments",
            ),
            (
                LifecycleCall::Delete,
                &[b"g".as_slice(), b"h"],
                "got 2 arguments",
            ),
            (
                LifecycleCall::Copy,
                &[b"g"],
                "GRAPH.COPY takes a source graph name and a destination graph name, got 1",
            ),
            (LifecycleCall::Copy, &[b"g", b"h", b"i"], "got 3 arguments"),
        ] {
            let text = refused(call, args);
            assert!(text.contains(want), "{text}");
        }
    }

    #[test]
    fn a_nul_byte_in_a_graph_name_is_refused_by_position() {
        for (call, args, position) in [
            (LifecycleCall::Delete, &[b"secret\0x".as_slice()][..], 1),
            (LifecycleCall::Copy, &[b"secret\0x", b"h"], 1),
            (LifecycleCall::Copy, &[b"g", b"secret\0x"], 2),
        ] {
            let text = refused(call, args);
            assert!(
                text.contains(&format!(
                    "argument {position}: a graph name can't contain a NUL byte"
                )),
                "{text}"
            );
            assert!(!text.contains("secret"), "{text}");
        }
    }

    #[test]
    fn a_multi_node_route_is_refused() {
        use redis::cluster_routing::MultipleNodeRoutingInfo;
        let route = RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None));
        for (call, args) in [
            (LifecycleCall::Delete, &[b"g".as_slice()][..]),
            (LifecycleCall::Copy, &[b"g", b"h"]),
        ] {
            let err = call.check(&marked(call, args), Some(&route)).unwrap_err();
            assert!(
                RedisError::from(err)
                    .to_string()
                    .contains("route it to a single node")
            );
        }
    }

    fn cache_with(entries: &[(u32, &[u8])]) -> SchemaCache {
        let cache = SchemaCache::default();
        for (database, graph) in entries {
            let names = SchemaNames::for_tests(7, &["A"], &[], &[]);
            cache.offer(*database, graph, 0, Arc::new(names));
        }
        cache
    }

    #[test]
    fn a_delete_drops_the_entry_of_its_database_once_the_server_says_ok() {
        let delete = marked(LifecycleCall::Delete, &[b"g"]);
        for ok in [Value::Okay, Value::SimpleString("OK".into())] {
            let cache = cache_with(&[(0, b"g"), (1, b"g"), (1, b"h")]);
            let reply = LifecycleCall::Delete
                .finish(ok, &delete, 1, &cache)
                .unwrap();
            assert_eq!(reply, Value::Okay);
            assert!(cache.get(1, b"g").is_none(), "dropped");
            assert!(cache.get(0, b"g").is_some(), "another database's entry");
            assert!(cache.get(1, b"h").is_some(), "another graph's entry");
        }
    }

    #[test]
    fn a_reply_other_than_ok_fails_and_leaves_the_cache() {
        let cache = cache_with(&[(0, b"g"), (0, b"h")]);
        for (call, args) in [
            (LifecycleCall::Delete, &[b"g".as_slice()][..]),
            (LifecycleCall::Copy, &[b"g", b"h"]),
        ] {
            for reply in [Value::Int(1), Value::SimpleString("PENDING".into())] {
                let err = call
                    .finish(reply, &marked(call, args), 0, &cache)
                    .unwrap_err();
                let err = RedisError::from(err);
                assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
                assert!(err.to_string().contains("expected OK"), "{err}");
            }
        }
        assert!(cache.get(0, b"g").is_some());
        assert!(cache.get(0, b"h").is_some());
    }

    #[test]
    fn an_unexpected_reply_is_named_by_its_kind_not_its_content() {
        let cache = SchemaCache::default();
        for (reply, kind) in [
            (Value::SimpleString("secret".into()), "simple string"),
            (Value::BulkString(b"secret".to_vec().into()), "bulk string"),
            (
                Value::Array(vec![Value::SimpleString("secret".into())]),
                "array",
            ),
        ] {
            let call = LifecycleCall::Copy;
            let err = call
                .finish(reply, &marked(call, &[b"g", b"h"]), 0, &cache)
                .unwrap_err();
            let text = RedisError::from(err).to_string();
            assert!(
                text.contains(&format!("GRAPH.COPY: expected OK, got {kind}")),
                "{text}"
            );
            assert!(!text.contains("secret"), "{text}");
        }
    }

    #[test]
    fn a_copy_leaves_the_cache_alone() {
        let copy = marked(LifecycleCall::Copy, &[b"g", b"h"]);
        let cache = cache_with(&[(0, b"g")]);
        let reply = LifecycleCall::Copy
            .finish(Value::Okay, &copy, 0, &cache)
            .unwrap();
        assert_eq!(reply, Value::Okay);
        assert!(cache.get(0, b"g").is_some(), "the source's entry is kept");
        assert!(cache.get(0, b"h").is_none(), "the copy's isn't seeded");
    }
}
