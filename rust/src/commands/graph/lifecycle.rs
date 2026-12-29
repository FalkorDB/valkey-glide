// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! Deleting and copying graphs.

use super::{GraphClient, GraphLifecycleRequest, LifecycleCall};
use crate::ValkeyResult;
use crate::error::GlideError;

impl GraphClient {
    /// Sends a delete or a copy to glide-core's `Client::send_graph_delete`
    /// or `send_graph_copy`, on the primary that owns the graph's key.
    pub(crate) async fn lifecycle(mut self, request: GraphLifecycleRequest) -> ValkeyResult<()> {
        match request.into_call() {
            LifecycleCall::Delete { graph } => self.0.send_graph_delete(&graph, None).await,
            LifecycleCall::Copy {
                source,
                destination,
            } => self.0.send_graph_copy(&source, &destination, None).await,
        }
        .map_err(GlideError::from_redis_error)
    }
}
