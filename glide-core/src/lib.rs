// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

#[cfg(feature = "proto")]
include!(concat!(env!("OUT_DIR"), "/protobuf/mod.rs"));

pub mod client;
pub mod otel_db_semantics;
pub mod pool;
#[cfg(feature = "socket-layer")]
pub mod rotating_buffer;
pub mod scope;
#[cfg(all(feature = "socket-layer", not(windows)))]
mod socket_listener;
#[cfg(all(feature = "socket-layer", not(windows)))]
pub use socket_listener::*;
pub mod worker_pool;
#[cfg(all(feature = "socket-layer", windows))]
mod windows_socket_layer {
    /// Maximum number of arguments sent inline instead of by pointer.
    pub const MAX_REQUEST_ARGS_LENGTH: usize = 2_i32.pow(12) as usize;

    /// The legacy socket transport is unavailable on Windows.
    pub fn start_socket_listener<InitCallback>(init_callback: InitCallback)
    where
        InitCallback: FnOnce(Result<String, String>) + Send + Clone + 'static,
    {
        init_callback(Err(
            "The legacy Unix socket transport is unavailable on Windows.".to_string(),
        ));
    }
}
#[cfg(all(feature = "socket-layer", windows))]
pub use windows_socket_layer::*;
pub mod address_resolver_registry;
pub mod compression;
pub mod credential_provider_registry;
pub mod errors;
pub mod fork_slot;
pub mod graph;
pub mod rdma;
pub mod scripts_container;
pub mod timeout_watchdog;
pub use client::ConnectionRequest;
pub mod cluster_scan_container;
pub mod iam;
pub mod pubsub;
pub mod request_type;
pub mod tls_reload;
pub use glide_telemetry::{
    DEFAULT_FLUSH_SIGNAL_INTERVAL_MS, DEFAULT_TRACE_SAMPLE_PERCENTAGE, GlideOpenTelemetry,
    GlideOpenTelemetryConfigBuilder, GlideOpenTelemetrySignalsExporter, GlideSpan, Telemetry,
};

#[cfg(feature = "proto")]
mod cache_metric_conversion {
    use crate::command_request::CacheMetricsType;
    use protobuf::Enum;
    use redis::{ErrorKind, RedisError, RedisResult, cache::CacheMetricType};

    /// The client-side cache metric a protobuf type names. `GraphSchemaCache`
    /// is an error: it is not a client-side cache metric, and is read with
    /// `Client::graph_schema_cache_metrics`.
    impl TryFrom<CacheMetricsType> for CacheMetricType {
        type Error = RedisError;

        fn try_from(value: CacheMetricsType) -> RedisResult<Self> {
            Ok(match value {
                CacheMetricsType::HitRate => Self::HitRate,
                CacheMetricsType::MissRate => Self::MissRate,
                CacheMetricsType::EntryCount => Self::EntryCount,
                CacheMetricsType::Evictions => Self::Evictions,
                CacheMetricsType::Expirations => Self::Expirations,
                CacheMetricsType::TotalLookups => Self::TotalLookups,
                CacheMetricsType::GraphSchemaCache => {
                    return Err(RedisError::from((
                        ErrorKind::InvalidClientConfig,
                        "Invalid cache metrics type",
                        "GraphSchemaCache is not a client-side cache metric; read it with \
                         Client::graph_schema_cache_metrics"
                            .to_string(),
                    )));
                }
            })
        }
    }

    /// Convert a protobuf CacheMetricsType integer value to a CacheMetricType enum.
    /// Fails for a value that names no type, and for `GraphSchemaCache` (6),
    /// which is not a client-side cache metric: read it with
    /// `Client::graph_schema_cache_metrics`.
    pub fn cache_metric_type_from_proto(value: i32) -> RedisResult<CacheMetricType> {
        CacheMetricsType::from_i32(value)
            .ok_or_else(|| {
                RedisError::from((ErrorKind::InvalidClientConfig, "Invalid cache metrics type"))
            })?
            .try_into()
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_graph_schema_cache_is_not_a_client_side_cache_metric() {
            let err = cache_metric_type_from_proto(6).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidClientConfig);
            assert!(
                err.to_string()
                    .contains("GraphSchemaCache is not a client-side cache metric"),
                "{err}"
            );
            assert!(CacheMetricType::try_from(CacheMetricsType::GraphSchemaCache).is_err());
        }

        #[test]
        fn a_client_side_cache_type_converts() {
            assert!(matches!(
                cache_metric_type_from_proto(5),
                Ok(CacheMetricType::TotalLookups)
            ));
        }
    }
}

#[cfg(feature = "proto")]
pub use cache_metric_conversion::cache_metric_type_from_proto;
