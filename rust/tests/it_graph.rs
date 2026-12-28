// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0
//! FalkorDB graph queries (RESP2 + RESP3, standalone + cluster).
//!
//! Ignored by default: they need the FalkorDB servers that
//! `utils/start-falkordb-docker.sh` starts, not the ephemeral Valkey servers
//! the other suites boot:
//!
//! ```sh
//! IMAGE=falkordb/falkordb:6.4.1 utils/start-falkordb-docker.sh
//! source utils/.falkordb-endpoints.env
//! cd rust && cargo test --test it_graph -- --ignored
//! ```

#[cfg(feature = "sync")]
use glide::GraphCommandsSync;
use glide::commands::graph::{
    Constraint, ConstraintStatus, Entity, GraphConstraint, GraphIndex, Index, IndexStatus, Label,
};
#[cfg(feature = "sync")]
use glide::sync::{SyncGlideClient, SyncGlideClusterClient};
use glide::{
    CustomCommand, GlideClient, GlideClientConfiguration, GlideClusterClient,
    GlideClusterClientConfiguration, GlideError, ProtocolVersion, ValkeyValue,
};
use glide::{
    Edge, GraphCommands, GraphParam, GraphParams, GraphQueryOptions, GraphValue, Node, Path, edge,
    node, params, props,
};
use std::collections::HashMap;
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
    let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
    let config = GlideClientConfiguration::with_address(&host, port)
        .protocol(protocol)
        .request_timeout(Duration::from_secs(5));
    GlideClient::connect(config).await.expect("connect")
}

async fn cluster(protocol: ProtocolVersion) -> GlideClusterClient {
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    let config = GlideClusterClientConfiguration::with_address(&host, port)
        .protocol(protocol)
        .request_timeout(Duration::from_secs(5));
    GlideClusterClient::connect(config).await.expect("connect")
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
macro_rules! graph_test {
    ($name:ident, $client:ident, $body:block) => {
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn standalone_resp2() {
                let $client = standalone(ProtocolVersion::RESP2).await;
                $body
            }

            #[tokio::test]
            #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
            async fn standalone_resp3() {
                let $client = standalone(ProtocolVersion::RESP3).await;
                $body
            }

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

// ---- Range indexes -----------------------------------------------------------

/// The listed indexes, without their status and info.
fn indexes(listed: &[GraphIndex]) -> Vec<&Index> {
    listed.iter().map(|l| &l.index).collect()
}

/// Lists until no entry is still `building`: FalkorDB builds an index, and
/// checks a constraint's data, after the create returns, even on an empty
/// graph. Gives up after about 2 s.
async fn settled<T, Fut>(
    mut list: impl FnMut() -> Fut,
    building: impl Fn(&T) -> bool,
) -> glide::ValkeyResult<Vec<T>>
where
    Fut: std::future::Future<Output = glide::ValkeyResult<Vec<T>>>,
{
    for _ in 0..100 {
        let listed = list().await?;
        if !listed.iter().any(&building) {
            return Ok(listed);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("still building after 2 s");
}

/// An index FalkorDB is still building.
fn index_building(listed: &GraphIndex) -> bool {
    matches!(listed.status, IndexStatus::UnderConstruction { .. })
}

graph_test!(graph_create_index_then_list_shows_it, client, {
    let graph = graph_name("index-create");
    // A runtime name that needs quoting, and a property after another.
    let label = Label::new(String::from("Ünï Label")).unwrap();
    let index = Index::range(Entity::node(label), props!["name", "age"]);
    let created = client.graph_create_index(&graph, &index).await;
    let listed = settled(|| client.graph_list_indices(&graph), index_building).await;
    delete(&client, &graph).await;
    created.unwrap();
    let listed = listed.unwrap();
    assert_eq!(indexes(&listed), [&Index::from(index)]);
    // Built once FalkorDB finishes, which can be after the create returns.
    assert_eq!(listed[0].status, IndexStatus::Operational);
    assert!(matches!(listed[0].info, GraphValue::Map(_)), "{listed:?}");
});

graph_test!(graph_create_index_on_an_edge, client, {
    let graph = graph_name("index-edge");
    let index = Index::range(edge!("KNOWS"), props!["since"]);
    let created = client.graph_create_index(&graph, index.clone()).await;
    let listed = client.graph_list_indices(&graph).await;
    delete(&client, &graph).await;
    created.unwrap();
    assert_eq!(indexes(&listed.unwrap()), [&Index::from(index)]);
});

graph_test!(graph_drop_index_removes_it, client, {
    let graph = graph_name("index-drop");
    let index = Index::range(node!("P"), props!["a"]);
    client.graph_create_index(&graph, &index).await.unwrap();
    // A borrowed `Index`, as a caller keeping one would pass it.
    let kept = Index::from(index);
    let dropped = client.graph_drop_index(&graph, &kept).await;
    let listed = client.graph_list_indices(&graph).await;
    delete(&client, &graph).await;
    dropped.unwrap();
    assert_eq!(listed.unwrap(), [], "{kept:?} is still listed");
});

graph_test!(graph_a_listed_index_drops_as_is, client, {
    let graph = graph_name("index-listed");
    // Two creates; the listing holds both properties in one index.
    for key in [props!["a"], props!["b"]] {
        client
            .graph_create_index(&graph, Index::range(node!("P"), key))
            .await
            .unwrap();
    }
    let listed = client.graph_list_indices(&graph).await.unwrap();
    let dropped = client.graph_drop_index(&graph, &listed[0]).await;
    let after = client.graph_list_indices(&graph).await;
    delete(&client, &graph).await;
    assert_eq!(
        indexes(&listed),
        [&Index::from(Index::range(node!("P"), props!["a", "b"]))]
    );
    dropped.unwrap();
    assert_eq!(after.unwrap(), []);
});

graph_test!(graph_a_duplicate_index_create_is_falkordbs_error, client, {
    let graph = graph_name("index-duplicate");
    let index = Index::range(node!("P"), props!["a"]);
    client.graph_create_index(&graph, &index).await.unwrap();
    let again = client.graph_create_index(&graph, &index).await;
    delete(&client, &graph).await;
    assert!(
        matches!(&again, Err(GlideError::Request(m)) if m.contains("already indexed")),
        "{again:?}"
    );
});

graph_test!(
    graph_a_listed_fulltext_index_is_refused_before_sending,
    client,
    {
        let graph = graph_name("index-fulltext");
        client
            .graph_query(
                &graph,
                "CREATE FULLTEXT INDEX FOR (d:Doc) ON (d.text)",
                GraphQueryOptions::default(),
            )
            .await
            .unwrap();
        let listed = client.graph_list_indices(&graph).await.unwrap();
        let refused = client.graph_drop_index(&graph, &listed[0]).await;
        let after = client.graph_list_indices(&graph).await;
        delete(&client, &graph).await;
        let Index::Unsupported(fulltext) = &listed[0].index else {
            panic!("an unsupported index, got {listed:?}");
        };
        assert_eq!(
            (fulltext.kind(), fulltext.name(), fulltext.properties()),
            ("FULLTEXT", "Doc", ["text".to_string()].as_slice())
        );
        assert!(
            matches!(&refused, Err(GlideError::Request(m))
                if m.contains("indexes of kind FULLTEXT can't be created or dropped") && !m.contains("Doc")),
            "{refused:?}"
        );
        assert_eq!(after.unwrap(), listed, "still there");
    }
);

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_create_index_then_list_shows_it, client, {
    let graph = graph_name("sync-index-create");
    let index = Index::range(node!("P"), props!["a"]);
    let created = client.graph_create_index(&graph, &index);
    let listed = client.graph_list_indices(&graph);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
    created.unwrap();
    assert_eq!(indexes(&listed.unwrap()), [&Index::from(index)]);
});

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_drop_index_removes_it, client, {
    let graph = graph_name("sync-index-drop");
    let index = Index::range(edge!("T"), props!["w"]);
    client.graph_create_index(&graph, &index).unwrap();
    let dropped = client.graph_drop_index(&graph, &index);
    let listed = client.graph_list_indices(&graph);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
    dropped.unwrap();
    assert_eq!(listed.unwrap(), []);
});

// ---- Constraints -------------------------------------------------------------

/// A constraint whose data FalkorDB is still checking.
fn constraint_building(listed: &GraphConstraint) -> bool {
    listed.status == ConstraintStatus::UnderConstruction
}

/// The constraint listing once FalkorDB has checked every constraint's data.
async fn settled_constraints<C: GraphCommands>(client: &C, graph: &str) -> Vec<GraphConstraint> {
    settled(|| client.graph_list_constraints(graph), constraint_building)
        .await
        .unwrap()
}

/// The listed constraints and their statuses.
fn constraints(listed: &[GraphConstraint]) -> Vec<(&Constraint, &ConstraintStatus)> {
    listed.iter().map(|l| (&l.constraint, &l.status)).collect()
}

graph_test!(graph_create_constraint_then_lists_operational, client, {
    let graph = graph_name("constraint-create");
    // A unique constraint needs its range index first.
    client
        .graph_create_index(&graph, Index::range(node!("Person"), props!["email"]))
        .await
        .unwrap();
    let unique = Constraint::unique(node!("Person"), props!["email"]);
    let created = client.graph_create_constraint(&graph, &unique).await;
    let listed = settled_constraints(&client, &graph).await;
    delete(&client, &graph).await;
    created.unwrap();
    assert_eq!(
        constraints(&listed),
        [(&unique, &ConstraintStatus::Operational)]
    );
});

graph_test!(graph_a_listed_constraint_drops_as_is, client, {
    let graph = graph_name("constraint-drop");
    let mandatory = Constraint::mandatory(edge!("KNOWS"), props!["since", "weight"]);
    client
        .graph_create_constraint(&graph, mandatory)
        .await
        .unwrap();
    let listed = settled_constraints(&client, &graph).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    let dropped = client.graph_drop_constraint(&graph, &listed[0]).await;
    let after = client.graph_list_constraints(&graph).await;
    delete(&client, &graph).await;
    dropped.unwrap();
    assert_eq!(after.unwrap(), []);
});

graph_test!(
    graph_dropping_a_missing_constraint_is_falkordbs_error,
    client,
    {
        let graph = graph_name("constraint-drop-missing");
        let mandatory = Constraint::mandatory(node!("P"), props!["a"]);
        let refused = client.graph_drop_constraint(&graph, mandatory).await;
        assert!(
            matches!(&refused, Err(GlideError::Request(m)) if m.contains("no such constraint")),
            "{refused:?}"
        );
    }
);

graph_test!(
    graph_dropping_a_missing_constraint_on_an_existing_graph_is_falkordbs_error,
    client,
    {
        let graph = graph_name("constraint-drop-missing-on-graph");
        client
            .graph_query(&graph, "CREATE (:P {a: 1})", GraphQueryOptions::default())
            .await
            .unwrap();
        let mandatory = Constraint::mandatory(node!("P"), props!["a"]);
        let refused = client.graph_drop_constraint(&graph, mandatory).await;
        delete(&client, &graph).await;
        assert!(
            matches!(&refused, Err(GlideError::Request(m)) if m.contains("no such constraint")),
            "{refused:?}"
        );
    }
);

graph_test!(
    graph_dropping_a_constraint_on_a_missing_graph_creates_nothing,
    client,
    {
        let graph = graph_name("constraint-drop-no-graph");
        let mandatory = Constraint::mandatory(node!("P"), props!["a"]);
        let _refused = client.graph_drop_constraint(&graph, mandatory).await;
        let exists = client.custom_command(&["EXISTS", graph.as_str()]).await;
        assert_eq!(exists.unwrap(), ValkeyValue::Int(0));
    }
);

graph_test!(
    graph_a_unique_constraint_without_its_index_is_falkordbs_error,
    client,
    {
        let graph = graph_name("constraint-no-index");
        // The graph exists first, so the test doesn't depend on whether
        // FalkorDB leaves a graph behind after the failed create.
        client
            .graph_query(
                &graph,
                "CREATE (:Person {email: 'a'})",
                GraphQueryOptions::default(),
            )
            .await
            .unwrap();
        let unique = Constraint::unique(node!("Person"), props!["email"]);
        let refused = client.graph_create_constraint(&graph, unique).await;
        delete(&client, &graph).await;
        assert!(
            matches!(&refused, Err(GlideError::Request(m)) if m.contains("supporting exact-match index")),
            "{refused:?}"
        );
    }
);

graph_test!(
    graph_a_constraint_without_properties_is_refused_before_sending,
    client,
    {
        let graph = graph_name("constraint-refused");
        let empty = Constraint::mandatory(node!("P"), []);
        let refused = client.graph_create_constraint(&graph, empty).await;
        assert!(
            matches!(&refused, Err(GlideError::Request(m)) if m.contains("needs at least one property")),
            "{refused:?}"
        );
        // A create that reached the server would have created the graph.
        let exists = client.custom_command(&["EXISTS", graph.as_str()]).await;
        assert_eq!(exists.unwrap(), ValkeyValue::Int(0));
    }
);

graph_test!(
    graph_a_constraint_the_data_breaks_lists_as_failed,
    client,
    {
        let graph = graph_name("constraint-failed");
        client
            .graph_query(
                &graph,
                "CREATE (:L {a: 1}), (:L)",
                GraphQueryOptions::default(),
            )
            .await
            .unwrap();
        let mandatory = Constraint::mandatory(node!("L"), props!["a"]);
        let created = client.graph_create_constraint(&graph, &mandatory).await;
        let listed = settled_constraints(&client, &graph).await;
        delete(&client, &graph).await;
        // Pending, though the data fails it.
        assert_eq!(created.unwrap(), ConstraintStatus::Pending);
        assert_eq!(
            constraints(&listed),
            [(&mandatory, &ConstraintStatus::Failed)]
        );
    }
);

graph_test!(
    graph_listing_the_constraints_of_a_missing_graph_fails,
    client,
    {
        let graph = graph_name("constraint-missing");
        let listed = client.graph_list_constraints(&graph).await;
        assert!(
            matches!(&listed, Err(GlideError::Request(m)) if m.contains("empty key")),
            "{listed:?}"
        );
    }
);

/// The blocking constraint listing once FalkorDB has checked the data.
#[cfg(feature = "sync")]
fn settled_sync<C: GraphCommandsSync>(client: &C, graph: &str) -> Vec<GraphConstraint> {
    for _ in 0..100 {
        let listed = client.graph_list_constraints(graph).unwrap();
        if !listed.iter().any(constraint_building) {
            return listed;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("constraints still building on {graph}");
}

#[cfg(feature = "sync")]
blocking_test!(
    blocking_graph_create_constraint_then_list_shows_it,
    client,
    {
        let graph = graph_name("sync-constraint-create");
        let mandatory = Constraint::mandatory(node!("P"), props!["a"]);
        let created = client.graph_create_constraint(&graph, &mandatory);
        let listed = settled_sync(&client, &graph);
        client
            .custom_command(&["GRAPH.DELETE", graph.as_str()])
            .unwrap();
        assert_eq!(created.unwrap(), ConstraintStatus::Pending);
        assert_eq!(
            constraints(&listed),
            [(&mandatory, &ConstraintStatus::Operational)]
        );
    }
);

#[cfg(feature = "sync")]
blocking_test!(blocking_graph_drop_constraint_removes_it, client, {
    let graph = graph_name("sync-constraint-drop");
    let mandatory = Constraint::mandatory(edge!("T"), props!["w"]);
    client.graph_create_constraint(&graph, &mandatory).unwrap();
    let dropped = client.graph_drop_constraint(&graph, &mandatory);
    let listed = client.graph_list_constraints(&graph);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
    dropped.unwrap();
    assert_eq!(listed.unwrap(), []);
});

#[cfg(feature = "sync")]
blocking_test!(
    blocking_graph_dropping_a_missing_constraint_is_falkordbs_error,
    client,
    {
        let graph = graph_name("sync-constraint-drop-missing");
        let mandatory = Constraint::mandatory(node!("P"), props!["a"]);
        let refused = client.graph_drop_constraint(&graph, mandatory);
        assert!(
            matches!(&refused, Err(GlideError::Request(m)) if m.contains("no such constraint")),
            "{refused:?}"
        );
    }
);
