// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Which typed graph call a marked command from the bindings is.
//!
//! `Client::send_command` sends every marked command through one dispatcher,
//! which asks [`TypedGraphCall::of`] which call it is and runs that call's
//! arm. A new family of typed calls adds a variant, one line in `of` and one
//! arm in the dispatcher.

use redis::Cmd;

use super::{ConstraintCall, GraphQueryKind, GraphResult, IndexCall, argument_error};

/// A marked command, by the call it makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TypedGraphCall {
    /// `GRAPH.QUERY` or `GRAPH.RO_QUERY`: checked and completed by `prepare`,
    /// its reply decoded into rows.
    Query(GraphQueryKind),
    /// `GRAPH.CREATE_INDEX` or `GRAPH.DROP_INDEX`: checked and turned into a
    /// `GRAPH.QUERY` by [`IndexCall::prepare`], its reply shaped by
    /// [`IndexCall::shape_reply`].
    Index(IndexCall),
    /// `GRAPH.CREATE_CONSTRAINT`, `GRAPH.DROP_CONSTRAINT` or
    /// `GRAPH.LIST_CONSTRAINTS`: checked and completed by
    /// [`ConstraintCall::prepare`] (a `GRAPH.CONSTRAINT` command, or the
    /// listing's `GRAPH.RO_QUERY`), its reply shaped by
    /// [`ConstraintCall::shape_created`], [`ConstraintCall::shape_dropped`] or
    /// [`ConstraintCall::shape_listing`].
    Constraint(ConstraintCall),
}

impl TypedGraphCall {
    /// The call `cmd` makes. Matched on the exact command name, and only for a
    /// marked command: a raw `GRAPH.*` command is never a typed call.
    ///
    /// # Errors
    ///
    /// `Invalid` ("not a typed graph command") for an unmarked command or a
    /// name no typed call has.
    pub(crate) fn of(cmd: &Cmd) -> GraphResult<Self> {
        let name = cmd
            .arg_idx(0)
            .filter(|_| cmd.is_typed_graph_call())
            .unwrap_or_default();
        if let Some(kind) = GraphQueryKind::from_command_name(name) {
            return Ok(TypedGraphCall::Query(kind));
        }
        if let Some(call) = IndexCall::of(cmd) {
            return Ok(TypedGraphCall::Index(call));
        }
        if let Some(call) = ConstraintCall::of(cmd) {
            return Ok(TypedGraphCall::Constraint(call));
        }
        Err(argument_error("not a typed graph command"))
    }

    /// Whether a trace shows the call's graph name (its second argument), as
    /// `SET` shows its key. Otherwise the call is masked like the raw command.
    pub(crate) fn shows_graph_name(self) -> bool {
        match self {
            TypedGraphCall::Query(_) | TypedGraphCall::Index(_) | TypedGraphCall::Constraint(_) => {
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::typed_command;
    use redis::{ErrorKind, RedisError, cmd};

    #[test]
    fn a_marked_query_is_a_query_call_of_its_kind() {
        for kind in GraphQueryKind::ALL {
            let mut marked = typed_command(kind);
            marked.arg("g").arg("RETURN 1");
            assert_eq!(
                TypedGraphCall::of(&marked).unwrap(),
                TypedGraphCall::Query(kind)
            );
        }
    }

    /// Only a marked command whose name is exactly a typed call's is one.
    #[rstest::rstest]
    #[case::unmarked_query("GRAPH.QUERY", false)]
    #[case::marked_name_of_no_call("GRAPH.NOPE", true)]
    #[case::lowercase("graph.query", true)]
    #[case::query_name_as_a_prefix("GRAPH.QUERYX", true)]
    #[case::trailing_space("GRAPH.QUERY ", true)]
    #[case::empty_name("", true)]
    fn a_command_that_is_not_a_typed_call_is_refused(#[case] name: &str, #[case] marked: bool) {
        let mut command = cmd(name);
        command.set_typed_graph_call(marked);
        command.arg("g").arg("RETURN 1");
        let err = RedisError::from(TypedGraphCall::of(&command).unwrap_err());
        assert_eq!(err.kind(), ErrorKind::ClientError);
        assert!(
            err.to_string().contains("not a typed graph command"),
            "{err}"
        );
    }
}
