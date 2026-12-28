// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! FalkorDB graph queries (RESP2 + RESP3, standalone + cluster).
//!
//! Ignored by default: they need the FalkorDB servers that
//! `utils/start-falkordb-docker.sh` starts, not the ephemeral Valkey servers
//! the other suites boot:
//!
//! ```sh
//! IMAGE=falkordb/falkordb:6.4.0 utils/start-falkordb-docker.sh
//! source utils/.falkordb-endpoints.env
//! cd rust && cargo test --test it_graph -- --ignored
//! ```

#[cfg(feature = "sync")]
use glide::GraphCommandsSync;
#[cfg(feature = "sync")]
use glide::sync::{SyncGlideClient, SyncGlideClusterClient};
use glide::{
    ClusterValue, CustomCommand, GlideClient, GlideClientConfiguration, GlideClusterClient,
    GlideClusterClientConfiguration, GlideError, ProtocolVersion, Route, ValkeyResult, ValkeyValue,
};
use glide::{
    Edge, GraphCommands, GraphParam, GraphParams, GraphQueryOptions, GraphSchemaCacheMetrics,
    GraphValue, Node, Path, UdfListOptions, UdfLoadOptions, params,
};
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

fn endpoints(variable: &str) -> Vec<(String, u16)> {
    let value = std::env::var(variable).unwrap_or_else(|_| {
        panic!("{variable} is not set: run utils/start-falkordb-docker.sh, then source its endpoints file")
    });
    value
        .split(',')
        .map(|e| {
            let (host, port) = e.rsplit_once(':').expect("host:port");
            (host.to_string(), port.parse().expect("port"))
        })
        .collect()
}

async fn standalone(protocol: ProtocolVersion) -> GlideClient {
    standalone_with(protocol, |config| config).await
}

/// A standalone client whose configuration `configure` changes.
async fn standalone_with(
    protocol: ProtocolVersion,
    configure: impl FnOnce(GlideClientConfiguration) -> GlideClientConfiguration,
) -> GlideClient {
    let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
    let config = GlideClientConfiguration::with_address(&host, port)
        .protocol(protocol)
        .request_timeout(Duration::from_secs(5));
    GlideClient::connect(configure(config))
        .await
        .expect("connect")
}

async fn cluster(protocol: ProtocolVersion) -> GlideClusterClient {
    cluster_with(protocol, |config| config).await
}

/// A cluster client whose configuration `configure` changes.
async fn cluster_with(
    protocol: ProtocolVersion,
    configure: impl FnOnce(GlideClusterClientConfiguration) -> GlideClusterClientConfiguration,
) -> GlideClusterClient {
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    let config = GlideClusterClientConfiguration::with_address(&host, port)
        .protocol(protocol)
        .request_timeout(Duration::from_secs(5));
    GlideClusterClient::connect(configure(config))
        .await
        .expect("connect")
}

/// A graph name no other test uses: the tests of one behaviour run in
/// parallel on the same servers.
fn graph_name(test: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("rust-graph-{test}-{nanos}-{n}")
}

/// Deletes a graph a test created. The FalkorDB servers outlive the tests,
/// so each test removes its graphs.
async fn delete<C: CustomCommand>(client: &C, graph: impl AsRef<[u8]>) {
    client
        .custom_command(&[b"GRAPH.DELETE".as_slice(), graph.as_ref()])
        .await
        .unwrap();
}

/// Creates a graph with two `:P` nodes, `v: 1` and `v: 2`.
async fn two_nodes<C: GraphCommands>(client: &C, graph: &str) {
    client
        .graph_query(
            graph,
            "CREATE (:P {v: 1}), (:P {v: 2})",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
}

/// One test per behaviour, run on standalone and cluster with RESP2 and
/// RESP3, as `common::matrix_test!` does. That macro can't be reused: it
/// starts ephemeral Valkey servers, and these tests need FalkorDB's.
/// `$client = |config| …` builds the client from a changed configuration;
/// the closure is written once and applies to both configuration types.
macro_rules! graph_test {
    ($name:ident, $client:ident, $body:block) => {
        graph_test!($name, $client = |config| config, $body);
    };
    ($name:ident, $client:ident = |$config:ident| $configure:expr, $body:block) => {
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn standalone_resp2() {
                let $client = standalone_with(ProtocolVersion::RESP2, |$config| $configure).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn standalone_resp3() {
                let $client = standalone_with(ProtocolVersion::RESP3, |$config| $configure).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn cluster_resp2() {
                let $client = cluster_with(ProtocolVersion::RESP2, |$config| $configure).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn cluster_resp3() {
                let $client = cluster_with(ProtocolVersion::RESP3, |$config| $configure).await;
                $body
            }
        }
    };
}

graph_test!(query_returns_values_and_statistics, client, {
    let graph = graph_name("values");
    let res = client
        .graph_query(
            graph.as_str(),
            "CREATE (:P {v: 1}), (:P {v: 2}) WITH 1 AS one \
             RETURN one, 'x' AS s, 0.5 AS d, true AS b, null AS z, [1, 'a'] AS l, {k: 2.5} AS m",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(res.columns(), ["one", "s", "d", "b", "z", "l", "m"]);
    assert_eq!(res.len(), 1);
    assert_eq!(res.statistics().nodes_created(), 2);
    assert_eq!(res.statistics().properties_set(), 2);
    let row = res.rows().next().unwrap();
    assert_eq!(row.get::<i64>("one").unwrap(), 1);
    assert_eq!(row.get::<String>("s").unwrap(), "x");
    assert_eq!(row.get::<f64>("d").unwrap(), 0.5);
    assert!(row.get::<bool>("b").unwrap());
    assert_eq!(row.get::<Option<i64>>("z").unwrap(), None);
    assert_eq!(
        row.get::<Vec<GraphValue>>("l").unwrap(),
        [GraphValue::Integer(1), GraphValue::String("a".into())]
    );
    assert_eq!(
        row.get::<HashMap<String, f64>>("m").unwrap(),
        HashMap::from([("k".to_string(), 2.5)])
    );
    delete(&client, &graph).await;
});

graph_test!(ro_query_reads_the_graph, client, {
    let graph = graph_name("ro");
    two_nodes(&client, &graph).await;
    let res = client
        .graph_ro_query(
            graph.as_str(),
            "MATCH (p:P) RETURN p.v AS v ORDER BY v",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    let values: Vec<i64> = res.rows().map(|r| r.get("v").unwrap()).collect();
    assert_eq!(values, [1, 2]);
    delete(&client, &graph).await;
});

graph_test!(nodes_edges_and_paths_come_back_typed, client, {
    let graph = graph_name("entities");
    client
        .graph_query(
            graph.as_str(),
            "CREATE (:P:Q {name: 'a', n: 1})-[:K {w: 2}]->(:R)",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    let res = client
        .graph_ro_query(
            graph.as_str(),
            "MATCH p = (a:P)-[k:K]->(b) RETURN a, k, b, p",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    let row = res.rows().next().unwrap();
    let (a, k, b, p): (Node, Edge, Node, Path) = (
        row.get("a").unwrap(),
        row.get("k").unwrap(),
        row.get("b").unwrap(),
        row.get("p").unwrap(),
    );
    assert_eq!(a.labels, ["P", "Q"]);
    assert_eq!(a.get::<String>("name").unwrap(), "a");
    assert_eq!(a.get::<i64>("n").unwrap(), 1);
    assert_eq!(k.relationship_type, "K");
    assert_eq!(k.endpoints(), (a.id, b.id));
    assert_eq!(k.get::<i64>("w").unwrap(), 2);
    assert_eq!(b.labels, ["R"]);
    let segments: Vec<_> = p.segments().collect();
    assert_eq!(segments, [(&a, &k, &b)]);
    delete(&client, &graph).await;
});

graph_test!(a_node_id_is_a_query_parameter, client, {
    let graph = graph_name("node_id");
    two_nodes(&client, &graph).await;
    let res = client
        .graph_ro_query(
            graph.as_str(),
            "MATCH (p:P {v: 2}) RETURN p",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    let node: Node = res.rows().next().unwrap().get(0).unwrap();
    let res = client
        .graph_ro_query(
            graph.as_str(),
            "MATCH (p) WHERE id(p) = $id RETURN p.v",
            GraphQueryOptions::default().params(params! { "id" => node.id }),
        )
        .await
        .unwrap();
    let v: i64 = res.rows().next().unwrap().get(0).unwrap();
    assert_eq!(v, 2);
    delete(&client, &graph).await;
});

graph_test!(ro_query_passes_the_server_error_for_a_write, client, {
    // The graph exists, so the error is the read-only one, not "empty key".
    let graph = graph_name("ro-write");
    two_nodes(&client, &graph).await;
    let err = client
        .graph_ro_query(graph.as_str(), "CREATE ()", GraphQueryOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, GlideError::Request(m) if m.contains("read-only")),
        "{err:?}"
    );
    delete(&client, &graph).await;
});

graph_test!(a_point_fails_with_its_cell_position, client, {
    // A point can't be decoded yet: core's error gives the cell's position
    // and says that the query ran.
    let graph = graph_name("point");
    two_nodes(&client, &graph).await;
    let err = client
        .graph_ro_query(
            graph.as_str(),
            "RETURN point({latitude: 1, longitude: 2})",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, GlideError::Request(m)
            if m.contains("ran on the server") && m.contains("row 1, column 1") && m.contains("point")),
        "{err:?}"
    );
    delete(&client, &graph).await;
});

graph_test!(a_raw_custom_command_keeps_the_raw_reply, client, {
    // A raw custom command isn't a typed call: no --compact, a raw reply.
    let graph = graph_name("raw");
    two_nodes(&client, &graph).await;
    let raw = client
        .custom_command(&["GRAPH.RO_QUERY", graph.as_str(), "RETURN 1 AS one"])
        .await
        .unwrap();
    let ValkeyValue::Array(parts) = raw else {
        panic!("a raw array reply, got {raw:?}");
    };
    assert_eq!(
        parts[0],
        ValkeyValue::Array(vec![ValkeyValue::BulkString(b"one".to_vec().into())])
    );
    delete(&client, &graph).await;
});

graph_test!(binary_and_hash_tagged_graph_names_are_keys, client, {
    // Holds UTF8_NAMES: the binary name would fail `graph_list` meanwhile.
    let _names = UTF8_NAMES.write().await;
    // Graph names are keys: a binary name and a hash-tagged name work, and an
    // empty result keeps its columns. No NUL byte: FalkorDB cuts a graph name
    // at its first NUL, so the graph would be stored under a shorter key.
    let graph = graph_name("names");
    let tagged = format!("{{{graph}}}-tagged");
    let mut binary = format!("{graph}-bin-").into_bytes();
    binary.extend_from_slice(&[0xff, 0xfe, 0x80]);
    for name in [tagged.into_bytes(), binary] {
        let res = client
            .graph_query(name.as_slice(), "CREATE (:T)", GraphQueryOptions::default())
            .await
            .unwrap();
        assert_eq!(res.statistics().nodes_created(), 1);
        let res = client
            .graph_ro_query(
                name.clone(),
                "MATCH (t:T) WHERE false RETURN t.x AS x",
                GraphQueryOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(res.columns(), ["x"]);
        assert!(res.is_empty());
        delete(&client, &name).await;
    }
});
graph_test!(parameters_of_every_type_round_trip, client, {
    let graph = graph_name("params");
    let text = "quote \" backslash \\ nul \0 \" RETURN 1 //";
    let opts = GraphQueryOptions::default().params(params! {
        "null" => None::<i64>,
        "b" => true,
        "min" => i64::MIN,
        "max" => i64::MAX,
        "d" => 1.0,
        "s" => text,
        "l" => vec![GraphParam::from(1), "a".into(), GraphParam::Null],
        "m" => GraphParam::Map(vec![("z".into(), 1.into()), ("a b".into(), vec![2.5].into())]),
    });
    let res = client
        .graph_query(&graph, "RETURN $null, $b, $min, $max, $d, $s, $l, $m", opts)
        .await
        .expect("query with parameters");
    let row = res.rows().next().expect("one row");
    assert_eq!(row.get::<Option<i64>>(0).unwrap(), None);
    assert!(row.get::<bool>(1).unwrap());
    assert_eq!(row.get::<i64>(2).unwrap(), i64::MIN);
    assert_eq!(row.get::<i64>(3).unwrap(), i64::MAX);
    assert_eq!(row.get::<GraphValue>(4).unwrap(), GraphValue::Double(1.0));
    assert_eq!(row.get::<String>(5).unwrap(), text);
    assert_eq!(
        row.get::<GraphValue>(6).unwrap(),
        GraphValue::List(vec![
            GraphValue::Integer(1),
            GraphValue::String("a".into()),
            GraphValue::Null
        ])
    );
    assert_eq!(
        row.get::<GraphValue>(7).unwrap(),
        GraphValue::Map(vec![
            ("z".into(), GraphValue::Integer(1)),
            (
                "a b".into(),
                GraphValue::List(vec![GraphValue::Double(2.5)])
            ),
        ])
    );
    delete(&client, &graph).await;
});

graph_test!(ro_query_carries_parameters, client, {
    let graph = graph_name("ro-params");
    two_nodes(&client, &graph).await;
    let res = client
        .graph_ro_query(
            &graph,
            "MATCH (p:P {v: $v}) RETURN p.v",
            GraphQueryOptions::default().params(params! { "v" => 2 }),
        )
        .await
        .expect("read-only query with parameters");
    assert_eq!(res.rows().next().unwrap().get::<i64>(0).unwrap(), 2);
    delete(&client, &graph).await;
});

/// A value FalkorDB's syntax error would quote.
const SECRET: &str = "secret-value-7f3a";

graph_test!(a_syntax_error_hides_parameter_values, client, {
    let graph = graph_name("syntax");
    two_nodes(&client, &graph).await;
    match client
        .graph_query(
            &graph,
            "RETURN $p +",
            GraphQueryOptions::default().params(params! { "p" => SECRET }),
        )
        .await
    {
        Err(GlideError::Request(msg)) => {
            assert!(!msg.contains(SECRET), "{msg}");
            assert!(msg.contains("CYPHER … "), "{msg}");
        }
        other => panic!("expected a syntax error, got {other:?}"),
    }
    delete(&client, &graph).await;
});

graph_test!(
    a_refused_parameter_fails_before_sending_without_its_value,
    client,
    {
        // Refused before anything is sent, so no graph is created.
        let refused = GraphParams::new().param(
            "m",
            GraphParam::Map(vec![
                ("k".into(), SECRET.into()),
                ("k".into(), SECRET.into()),
            ]),
        );
        match client
            .graph_query(
                graph_name("refused"),
                "RETURN $m",
                GraphQueryOptions::default().params(refused),
            )
            .await
        {
            Err(GlideError::Request(msg)) => {
                assert!(msg.contains("parameter 1"), "{msg}");
                assert!(!msg.contains(SECRET), "{msg}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        let zero = client
            .graph_query(
                graph_name("zero"),
                "RETURN 1",
                GraphQueryOptions::default().server_timeout(Duration::ZERO),
            )
            .await;
        assert!(matches!(zero, Err(GlideError::Request(_))), "{zero:?}");
    }
);

/// The schema cache counts as `(hits, misses, replacements, evictions,
/// entries)`, so one assertion pins every accessor.
fn counts(m: GraphSchemaCacheMetrics) -> (u64, u64, u64, u64, u64) {
    (
        m.hits(),
        m.misses(),
        m.replacements(),
        m.evictions(),
        m.entries(),
    )
}

graph_test!(
    the_first_query_on_a_graph_misses_and_the_next_ones_hit,
    client,
    {
        let graph = graph_name("schema-hits");
        // A raw command doesn't use the cache, so the typed reads below are the
        // only ones counted.
        client
            .custom_command(&["GRAPH.QUERY", graph.as_str(), "CREATE (:A)"])
            .await
            .unwrap();
        for _ in 0..3 {
            client
                .graph_ro_query(&graph, "MATCH (a:A) RETURN a", GraphQueryOptions::default())
                .await
                .unwrap();
        }
        assert_eq!(counts(client.graph_schema_cache_metrics()), (2, 1, 0, 0, 1));
        delete(&client, &graph).await;
    }
);

graph_test!(
    names_added_by_another_query_replace_the_cached_ones,
    client,
    {
        let graph = graph_name("schema-replace");
        client
            .graph_query(&graph, "CREATE (:A)", GraphQueryOptions::default())
            .await
            .unwrap();
        // A raw command doesn't use the cache: the label it adds makes the
        // cached names stale, so the next typed read gets new ones.
        client
            .custom_command(&["GRAPH.QUERY", graph.as_str(), "CREATE (:B)"])
            .await
            .unwrap();
        client
            .graph_ro_query(&graph, "MATCH (b:B) RETURN b", GraphQueryOptions::default())
            .await
            .unwrap();
        assert_eq!(counts(client.graph_schema_cache_metrics()), (0, 2, 1, 0, 1));
        delete(&client, &graph).await;
    }
);

graph_test!(
    a_schema_cache_of_one_graph_evicts_the_others,
    client = |config| config.graph_schema_cache_size(NonZeroU32::MIN),
    {
        let graphs = [
            graph_name("evict-a"),
            graph_name("evict-b"),
            graph_name("evict-c"),
        ];
        for graph in &graphs {
            client
                .graph_query(graph, "CREATE (:A)", GraphQueryOptions::default())
                .await
                .unwrap();
        }
        assert_eq!(counts(client.graph_schema_cache_metrics()), (0, 3, 0, 2, 1));
        for graph in &graphs {
            delete(&client, graph).await;
        }
    }
);

/// About 1.2 s on FalkorDB 6.4: longer than the 200 ms request timeout of
/// the clients `timeout_test!` builds.
const SLOW: &str = "UNWIND range(1, 60000000) AS x RETURN count(x)";

/// A client whose request timeout (200 ms) is shorter than `SLOW`.
async fn impatient_standalone() -> GlideClient {
    let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
    let config = GlideClientConfiguration::with_address(&host, port)
        .request_timeout(Duration::from_millis(200));
    GlideClient::connect(config).await.expect("connect")
}

async fn impatient_cluster() -> GlideClusterClient {
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    let config = GlideClusterClientConfiguration::with_address(&host, port)
        .request_timeout(Duration::from_millis(200));
    GlideClusterClient::connect(config).await.expect("connect")
}

/// One server-timeout test per behaviour, standalone and cluster, with a
/// 200 ms request timeout. `$patient` has the usual 5 s timeout, for setup
/// and cleanup, which can wait behind a slow query still running. The
/// protocol doesn't change how a timeout is read, so these run on the
/// default, RESP3.
macro_rules! timeout_test {
    ($name:ident, $client:ident, $patient:ident, $body:block) => {
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn standalone() {
                let $client = impatient_standalone().await;
                let $patient = super::standalone(ProtocolVersion::RESP3).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn cluster() {
                let $client = impatient_cluster().await;
                let $patient = super::cluster(ProtocolVersion::RESP3).await;
                $body
            }
        }
    };
}

timeout_test!(a_slow_read_fails_at_the_request_timeout, client, patient, {
    let graph = graph_name("slow");
    two_nodes(&patient, &graph).await;
    let res = client
        .graph_ro_query(&graph, SLOW, GraphQueryOptions::default())
        .await;
    assert!(matches!(res, Err(GlideError::Timeout(_))), "{res:?}");
    delete(&patient, &graph).await;
});

timeout_test!(
    a_server_timeout_extends_the_clients_wait,
    client,
    patient,
    {
        let graph = graph_name("waits");
        two_nodes(&patient, &graph).await;
        let res = client
            .graph_ro_query(
                &graph,
                SLOW,
                GraphQueryOptions::default().server_timeout(Duration::from_secs(10)),
            )
            .await
            .expect("the client waits for the server timeout");
        assert_eq!(
            res.rows().next().unwrap().get::<i64>(0).unwrap(),
            60_000_000
        );
        delete(&patient, &graph).await;
    }
);

timeout_test!(
    a_short_server_timeout_ends_in_falkordbs_error,
    client,
    patient,
    {
        // FalkorDB stops the read itself; its error is a request error, not the
        // client's timeout.
        let graph = graph_name("stopped");
        two_nodes(&patient, &graph).await;
        let res = client
            .graph_ro_query(
                &graph,
                SLOW,
                GraphQueryOptions::default().server_timeout(Duration::from_millis(20)),
            )
            .await;
        match res {
            Err(GlideError::Request(msg)) => assert!(msg.contains("timed out"), "{msg}"),
            other => panic!("expected FalkorDB's timeout, got {other:?}"),
        }
        delete(&patient, &graph).await;
    }
);

/// One blocking-method test per behaviour, on both blocking clients. Plain
/// `#[test]`s: a blocking method panics inside a Tokio runtime.
#[cfg(feature = "sync")]
macro_rules! blocking_test {
    ($name:ident, $client:ident, $body:block) => {
        mod $name {
            use super::*;

            #[test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            fn standalone() {
                let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
                let $client = SyncGlideClient::connect(
                    GlideClientConfiguration::with_address(&host, port)
                        .request_timeout(Duration::from_secs(5)),
                )
                .expect("connect");
                $body
            }

            #[test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            fn cluster() {
                let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
                let $client = SyncGlideClusterClient::connect(
                    GlideClusterClientConfiguration::with_address(&host, port)
                        .request_timeout(Duration::from_secs(5)),
                )
                .expect("connect");
                $body
            }
        }
    };
}

#[cfg(feature = "sync")]
blocking_test!(blocking_query_and_ro_query_take_options, client, {
    let graph = graph_name("sync");
    let res = client
        .graph_query(
            &graph,
            "CREATE (:P {name: $name}) RETURN $n + 1",
            GraphQueryOptions::default().params(params! { "name" => "Alice", "n" => 41 }),
        )
        .expect("blocking query");
    assert_eq!(res.rows().next().unwrap().get::<i64>(0).unwrap(), 42);
    assert_eq!(res.statistics().nodes_created(), 1);
    let res = client
        .graph_ro_query(
            &graph,
            "MATCH (p:P {name: $name}) RETURN count(p)",
            GraphQueryOptions::default()
                .params(params! { "name" => "Alice" })
                .server_timeout(Duration::from_secs(1)),
        )
        .expect("blocking read-only query");
    assert_eq!(res.rows().next().unwrap().get::<i64>(0).unwrap(), 1);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
});

#[cfg(feature = "sync")]
blocking_test!(blocking_refusals_are_request_errors, client, {
    let zero = client.graph_query(
        graph_name("sync-zero"),
        "RETURN 1",
        GraphQueryOptions::default().server_timeout(Duration::ZERO),
    );
    assert!(matches!(zero, Err(GlideError::Request(_))), "{zero:?}");
});

// ---- Server-wide commands: GRAPH.LIST and GRAPH.CONFIG ----------------------

/// `graph_list` fails while any graph name on the server isn't UTF-8. A test
/// that creates such a name holds this for writing; one that reads names as
/// `String` holds it for reading.
static UTF8_NAMES: std::sync::LazyLock<tokio::sync::RwLock<()>> =
    std::sync::LazyLock::new(|| tokio::sync::RwLock::new(()));

/// Serializes the tests that change `FIELD`: every node shares it.
static CONFIG: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

/// `MAX_INFO_QUERIES` only bounds GRAPH.INFO's query log. FalkorDB caps it at
/// 1000, its default, and answers OK to a higher value without applying it,
/// so the tests lower it, and undo the change before asserting anything.
const FIELD: &str = "MAX_INFO_QUERIES";
const FIELD_DEFAULT: i64 = 1000;

/// A setting's value as a raw `GRAPH.CONFIG GET` reads it: `[name, value]`.
async fn raw_setting<C: CustomCommand>(client: &C, name: &str) -> ValkeyValue {
    let reply = client
        .custom_command(&["GRAPH.CONFIG", "GET", name])
        .await
        .unwrap();
    match reply {
        ValkeyValue::Array(mut pair) if pair.len() == 2 => pair.pop().unwrap(),
        other => panic!("unexpected raw reply {other:?}"),
    }
}

/// One cluster test per behaviour, with RESP2 and RESP3.
macro_rules! cluster_test {
    ($name:ident, $client:ident, $body:block) => {
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn cluster_resp2() {
                let $client = cluster(ProtocolVersion::RESP2).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn cluster_resp3() {
                let $client = cluster(ProtocolVersion::RESP3).await;
                $body
            }
        }
    };
}

graph_test!(graph_list_binary_includes_every_graph, client, {
    // One graph per hash tag: {b}, {c} and {a} hash to slots on the three
    // primaries, so a cluster list must merge every primary's.
    let graphs: Vec<String> = ["b", "c", "a"]
        .iter()
        .map(|tag| format!("{{{tag}}}{}", graph_name("list-binary")))
        .collect();
    for graph in &graphs {
        client
            .graph_query(graph.as_str(), "RETURN 1", GraphQueryOptions::default())
            .await
            .unwrap();
    }
    let names = client.graph_list_binary().await.unwrap();
    for graph in &graphs {
        delete(&client, graph).await;
    }
    for graph in &graphs {
        assert!(
            names.iter().any(|name| name.as_ref() == graph.as_bytes()),
            "{graph} in {names:?}"
        );
    }
});

graph_test!(graph_list_returns_utf8_names_as_strings, client, {
    let _names = UTF8_NAMES.read().await;
    let graph = graph_name("list");
    client
        .graph_query(graph.as_str(), "RETURN 1", GraphQueryOptions::default())
        .await
        .unwrap();
    let names = client.graph_list().await;
    delete(&client, &graph).await;
    let names = names.unwrap();
    assert!(names.contains(&graph), "{graph} in {names:?}");
});

graph_test!(graph_list_fails_on_a_name_that_is_not_utf8, client, {
    let _names = UTF8_NAMES.write().await;
    let mut graph = graph_name("list-bin-").into_bytes();
    graph.push(0xff);
    client
        .graph_query(graph.as_slice(), "RETURN 1", GraphQueryOptions::default())
        .await
        .unwrap();
    let names = client.graph_list().await;
    delete(&client, &graph).await;
    assert!(
        matches!(&names, Err(GlideError::Request(m)) if m.contains("UTF-8")),
        "{names:?}"
    );
});

graph_test!(graph_config_get_reads_an_integer_setting, client, {
    let cache: i64 = client.graph_config_get("cache_size").await.unwrap();
    assert_eq!(
        ValkeyValue::Int(cache),
        raw_setting(&client, "CACHE_SIZE").await
    );
});

graph_test!(graph_config_get_reads_a_text_setting, client, {
    let folder: String = client.graph_config_get("IMPORT_FOLDER").await.unwrap();
    assert_eq!(
        ValkeyValue::BulkString(folder.into_bytes().into()),
        raw_setting(&client, "IMPORT_FOLDER").await
    );
});

graph_test!(graph_config_get_all_reads_every_setting, client, {
    let all = client.graph_config_get_all().await.unwrap();
    assert_eq!(
        all.get("CACHE_SIZE"),
        Some(&raw_setting(&client, "CACHE_SIZE").await)
    );
    assert_eq!(
        all.get("IMPORT_FOLDER"),
        Some(&raw_setting(&client, "IMPORT_FOLDER").await)
    );
});

graph_test!(graph_config_get_refuses_star, client, {
    let star = client.graph_config_get::<i64>("*").await;
    assert!(
        matches!(&star, Err(GlideError::Request(m)) if m.contains("graph_config_get_all")),
        "{star:?}"
    );
});

graph_test!(
    graph_config_get_of_an_unknown_setting_is_falkordbs_error,
    client,
    {
        let unknown = client.graph_config_get::<i64>("NO_SUCH_FIELD").await;
        assert!(
            matches!(&unknown, Err(GlideError::Request(m)) if m.contains("configuration field")),
            "{unknown:?}"
        );
    }
);

graph_test!(
    graph_config_set_of_an_unknown_setting_is_falkordbs_error,
    client,
    {
        let unknown = client.graph_config_set("NO_SUCH_FIELD", 1).await;
        assert!(
            matches!(&unknown, Err(GlideError::Request(m)) if m.contains("configuration field")),
            "{unknown:?}"
        );
    }
);

cluster_test!(
    routed_config_get_is_per_node_for_a_multi_node_route,
    client,
    {
        let per_node = client
            .graph_config_get_with_route::<i64>("CACHE_SIZE", Route::AllNodes)
            .await
            .unwrap()
            .per_node()
            .expect("a value per node");
        let mut addresses: Vec<String> = per_node.into_keys().collect();
        addresses.sort();
        let mut expected: Vec<String> = endpoints("GRAPH_CLUSTER_ENDPOINTS")
            .iter()
            .map(|(host, port)| format!("{host}:{port}"))
            .collect();
        expected.sort();
        assert_eq!(addresses, expected);
    }
);

cluster_test!(routed_config_get_is_single_for_a_one_node_route, client, {
    let one = client
        .graph_config_get_with_route::<i64>("CACHE_SIZE", Route::RandomNode)
        .await
        .unwrap();
    assert!(matches!(one, ClusterValue::Single(_)), "{one:?}");
});

cluster_test!(routed_config_get_all_is_each_nodes_settings, client, {
    let per_node = client
        .graph_config_get_all_with_route(Route::AllPrimaries)
        .await
        .unwrap()
        .per_node()
        .expect("settings per node");
    assert_eq!(per_node.len(), 3, "{per_node:?}");
    assert!(per_node.values().all(|all| all.contains_key("CACHE_SIZE")));
});

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn a_standalone_client_ignores_the_route() {
    let client = standalone(ProtocolVersion::RESP3).await;
    let value = client
        .graph_config_get_with_route::<i64>("CACHE_SIZE", Route::AllNodes)
        .await
        .unwrap();
    assert!(matches!(value, ClusterValue::Single(_)), "{value:?}");
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_config_set_changes_a_standalone_server() {
    let _config = CONFIG.lock().await;
    let client = standalone(ProtocolVersion::RESP3).await;
    let set = client.graph_config_set(FIELD, FIELD_DEFAULT - 1).await;
    let read = client.graph_config_get::<i64>(FIELD).await;
    client.graph_config_set(FIELD, FIELD_DEFAULT).await.unwrap();
    set.unwrap();
    assert_eq!(read.unwrap(), FIELD_DEFAULT - 1);
}

/// Every node's value of `FIELD`, by address.
async fn field_per_node(client: &GlideClusterClient) -> ValkeyResult<Option<HashMap<String, i64>>> {
    client
        .graph_config_get_with_route::<i64>(FIELD, Route::AllNodes)
        .await
        .map(ClusterValue::per_node)
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_config_set_changes_every_cluster_node() {
    let _config = CONFIG.lock().await;
    let client = cluster(ProtocolVersion::RESP3).await;
    let set = client.graph_config_set(FIELD, FIELD_DEFAULT - 1).await;
    let seen = field_per_node(&client).await;
    client.graph_config_set(FIELD, FIELD_DEFAULT).await.unwrap();
    set.unwrap();
    let seen = seen.unwrap().expect("a value per node");
    assert_eq!(seen.len(), 6, "{seen:?}");
    assert!(seen.values().all(|&v| v == FIELD_DEFAULT - 1), "{seen:?}");
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_config_set_with_route_changes_only_those_nodes() {
    let _config = CONFIG.lock().await;
    let client = cluster(ProtocolVersion::RESP3).await;
    let set = client
        .graph_config_set_with_route(FIELD, FIELD_DEFAULT - 2, Route::AllPrimaries)
        .await;
    let seen = field_per_node(&client).await;
    client.graph_config_set(FIELD, FIELD_DEFAULT).await.unwrap();
    set.unwrap();
    let mut values: Vec<i64> = seen
        .unwrap()
        .expect("a value per node")
        .into_values()
        .collect();
    values.sort();
    assert_eq!(
        values,
        [
            FIELD_DEFAULT - 2,
            FIELD_DEFAULT - 2,
            FIELD_DEFAULT - 2,
            FIELD_DEFAULT,
            FIELD_DEFAULT,
            FIELD_DEFAULT
        ]
    );
}

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_list_includes_a_graph, client, {
    let _names = UTF8_NAMES.blocking_read();
    let graph = graph_name("sync-list");
    client
        .graph_query(&graph, "RETURN 1", GraphQueryOptions::default())
        .unwrap();
    let names = client.graph_list();
    let binary = client.graph_list_binary();
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
    assert!(names.unwrap().contains(&graph));
    assert!(
        binary
            .unwrap()
            .iter()
            .any(|n| n.as_ref() == graph.as_bytes())
    );
});

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_config_get_reads_a_setting, client, {
    let cache: i64 = client.graph_config_get("CACHE_SIZE").unwrap();
    let all = client.graph_config_get_all().unwrap();
    assert_eq!(all.get("CACHE_SIZE"), Some(&ValkeyValue::Int(cache)));
});

#[cfg(feature = "sync")]
fn blocking_cluster() -> SyncGlideClusterClient {
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    SyncGlideClusterClient::connect(
        GlideClusterClientConfiguration::with_address(&host, port)
            .request_timeout(Duration::from_secs(5)),
    )
    .expect("connect")
}

#[cfg(feature = "sync")]
#[test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
fn blocking_routed_config_get_is_per_node() {
    let client = blocking_cluster();
    let per_node = client
        .graph_config_get_with_route::<i64>("CACHE_SIZE", Route::AllNodes)
        .unwrap()
        .per_node()
        .expect("a value per node");
    assert_eq!(per_node.len(), 6, "{per_node:?}");
    let all = client
        .graph_config_get_all_with_route(Route::AllPrimaries)
        .unwrap()
        .per_node()
        .expect("settings per node");
    assert_eq!(all.len(), 3, "{all:?}");
}

#[cfg(feature = "sync")]
#[test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
fn blocking_graph_config_set_with_and_without_route() {
    let _config = CONFIG.blocking_lock();
    let client = blocking_cluster();
    let routed = client.graph_config_set_with_route(FIELD, FIELD_DEFAULT - 2, Route::AllPrimaries);
    let after_routed = client.graph_config_get_with_route::<i64>(FIELD, Route::AllNodes);
    let everywhere = client.graph_config_set(FIELD, FIELD_DEFAULT);
    let after_all = client.graph_config_get_with_route::<i64>(FIELD, Route::AllNodes);
    client.graph_config_set(FIELD, FIELD_DEFAULT).unwrap();
    routed.unwrap();
    everywhere.unwrap();
    let lowered = after_routed.unwrap().per_node().unwrap();
    assert_eq!(
        lowered
            .values()
            .filter(|&&v| v == FIELD_DEFAULT - 2)
            .count(),
        3
    );
    let restored = after_all.unwrap().per_node().unwrap();
    assert!(
        restored.values().all(|&v| v == FIELD_DEFAULT),
        "{restored:?}"
    );
}

// ---- UDF libraries: GRAPH.UDF ----------------------------------------------

/// Serializes the UDF tests: every library is server-wide, and each test
/// flushes them all.
static UDFS: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Scripts that register `f`, and `g`.
const SCRIPT_F: &str = "function f(x){return x;} falkor.register('f', f);";
const SCRIPT_G: &str = "function g(x){return x;} falkor.register('g', g);";

/// Removes every UDF library, raw: a cluster sends it to every primary. Each
/// UDF test calls it first and before asserting, so it leaves none behind.
async fn flush_udfs<C: CustomCommand>(client: &C) {
    client
        .custom_command(&["GRAPH.UDF", "FLUSH"])
        .await
        .unwrap();
}

/// Each library's name and function names.
fn names_and_functions(libraries: &[glide::GraphUdfLibrary]) -> Vec<(&str, Vec<&str>)> {
    libraries
        .iter()
        .map(|l| {
            let functions = l.functions.iter().map(String::as_str).collect();
            (l.name.as_str(), functions)
        })
        .collect()
}

graph_test!(graph_udf_list_filters_by_name_with_the_code, client, {
    let _udfs = UDFS.lock().await;
    flush_udfs(&client).await;
    for (library, script) in [("lib1", SCRIPT_F), ("lib2", SCRIPT_G)] {
        client
            .graph_udf_load(library, script, UdfLoadOptions::default())
            .await
            .unwrap();
    }
    let options = UdfListOptions::default().library("lib2").with_code(true);
    let listed = client.graph_udf_list(options).await;
    flush_udfs(&client).await;
    let listed = listed.unwrap();
    assert_eq!(names_and_functions(&listed), [("lib2", vec!["g"])]);
    assert_eq!(listed[0].code.as_deref(), Some(SCRIPT_G));
});

graph_test!(
    graph_loading_an_existing_udf_library_is_falkordbs_error,
    client,
    {
        let _udfs = UDFS.lock().await;
        flush_udfs(&client).await;
        client
            .graph_udf_load("lib", SCRIPT_F, UdfLoadOptions::default())
            .await
            .unwrap();
        let again = client
            .graph_udf_load("lib", SCRIPT_G, UdfLoadOptions::default())
            .await;
        flush_udfs(&client).await;
        assert!(
            matches!(&again, Err(GlideError::Request(m)) if m.contains("already registered")),
            "{again:?}"
        );
    }
);

graph_test!(graph_udf_load_with_replace_passes_the_flag, client, {
    let _udfs = UDFS.lock().await;
    flush_udfs(&client).await;
    client
        .graph_udf_load("lib", SCRIPT_F, UdfLoadOptions::default())
        .await
        .unwrap();
    // Without the flag, FalkorDB refuses to load `lib` again.
    let replace = client
        .graph_udf_load("lib", SCRIPT_G, UdfLoadOptions::default().replace(true))
        .await;
    let listed = client.graph_udf_list(UdfListOptions::default()).await;
    flush_udfs(&client).await;
    replace.unwrap();
    assert_eq!(names_and_functions(&listed.unwrap()), [("lib", vec!["g"])]);
});

graph_test!(graph_udf_delete_removes_one_library, client, {
    let _udfs = UDFS.lock().await;
    flush_udfs(&client).await;
    for (library, script) in [("lib1", SCRIPT_F), ("lib2", SCRIPT_G)] {
        client
            .graph_udf_load(library, script, UdfLoadOptions::default())
            .await
            .unwrap();
    }
    let delete = client.graph_udf_delete("lib1").await;
    let listed = client.graph_udf_list(UdfListOptions::default()).await;
    flush_udfs(&client).await;
    delete.unwrap();
    let listed = listed.unwrap();
    assert_eq!(names_and_functions(&listed), [("lib2", vec!["g"])]);
    assert_eq!(listed[0].code, None);
});

graph_test!(graph_udf_flush_removes_every_library, client, {
    let _udfs = UDFS.lock().await;
    flush_udfs(&client).await;
    for (library, script) in [("lib1", SCRIPT_F), ("lib2", SCRIPT_G)] {
        client
            .graph_udf_load(library, script, UdfLoadOptions::default())
            .await
            .unwrap();
    }
    let flush = client.graph_udf_flush().await;
    let listed = client.graph_udf_list(UdfListOptions::default()).await;
    flush_udfs(&client).await;
    flush.unwrap();
    assert_eq!(listed.unwrap(), []);
});

graph_test!(graph_udf_library_name_glide_refuses_is_not_sent, client, {
    // Sent, FalkorDB would read the name as its flag and list every library.
    let options = UdfListOptions::default().library("withcode");
    let refused = client.graph_udf_list(options).await;
    assert!(
        matches!(&refused, Err(GlideError::Request(m)) if m.contains("can't be listed by name")),
        "{refused:?}"
    );
});

#[cfg(feature = "sync")]
blocking_test!(
    blocking_graph_udf_list_shows_a_loaded_library_with_its_code,
    client,
    {
        let _udfs = UDFS.blocking_lock();
        client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
        let loaded = client.graph_udf_load("lib", SCRIPT_F, UdfLoadOptions::default());
        let listed = client.graph_udf_list(UdfListOptions::default().with_code(true));
        client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
        loaded.unwrap();
        let listed = listed.unwrap();
        assert_eq!(names_and_functions(&listed), [("lib", vec!["f"])]);
        assert_eq!(listed[0].code.as_deref(), Some(SCRIPT_F));
    }
);

#[cfg(feature = "sync")]
blocking_test!(
    blocking_graph_udf_load_with_replace_passes_the_flag,
    client,
    {
        let _udfs = UDFS.blocking_lock();
        client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
        client
            .graph_udf_load("lib", SCRIPT_F, UdfLoadOptions::default())
            .unwrap();
        // Without the flag, FalkorDB refuses to load `lib` again.
        let replace =
            client.graph_udf_load("lib", SCRIPT_G, UdfLoadOptions::default().replace(true));
        let listed = client.graph_udf_list(UdfListOptions::default());
        client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
        replace.unwrap();
        assert_eq!(names_and_functions(&listed.unwrap()), [("lib", vec!["g"])]);
    }
);

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_udf_delete_removes_one_library, client, {
    let _udfs = UDFS.blocking_lock();
    client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
    for (library, script) in [("lib1", SCRIPT_F), ("lib2", SCRIPT_G)] {
        client
            .graph_udf_load(library, script, UdfLoadOptions::default())
            .unwrap();
    }
    let deleted = client.graph_udf_delete("lib1");
    let after = client.graph_udf_list(UdfListOptions::default());
    client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
    deleted.unwrap();
    assert_eq!(names_and_functions(&after.unwrap()), [("lib2", vec!["g"])]);
});

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_udf_flush_removes_every_library, client, {
    let _udfs = UDFS.blocking_lock();
    client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
    for (library, script) in [("lib1", SCRIPT_F), ("lib2", SCRIPT_G)] {
        client
            .graph_udf_load(library, script, UdfLoadOptions::default())
            .unwrap();
    }
    let flushed = client.graph_udf_flush();
    let after = client.graph_udf_list(UdfListOptions::default());
    client.custom_command(&["GRAPH.UDF", "FLUSH"]).unwrap();
    flushed.unwrap();
    assert_eq!(after.unwrap(), []);
});
