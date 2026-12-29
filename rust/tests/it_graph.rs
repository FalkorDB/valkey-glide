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
#[cfg(feature = "sync")]
use glide::sync::{SyncGlideClient, SyncGlideClusterClient};
use glide::{
    CustomCommand, GlideClient, GlideClientConfiguration, GlideClusterClient,
    GlideClusterClientConfiguration, GlideError, ProtocolVersion, ValkeyValue,
};
use glide::{
    Edge, ExplainOptions, GraphCommands, GraphParam, GraphParams, GraphQueryOptions, GraphValue,
    Node, Path, params,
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

/// The number of keys named `key` (`EXISTS`).
async fn exists<C: CustomCommand>(client: &C, key: &str) -> i64 {
    match client.custom_command(&["EXISTS", key]).await.unwrap() {
        ValkeyValue::Int(n) => n,
        other => panic!("EXISTS replied {other:?}"),
    }
}

/// The number of `:P` nodes in `graph`.
async fn count_p<C: GraphCommands>(client: &C, graph: &str) -> i64 {
    let res = client
        .graph_ro_query(
            graph,
            "MATCH (p:P) RETURN count(p)",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    res.rows().next().unwrap().get(0).unwrap()
}

/// Two node scans under a cartesian product, under a projection: siblings
/// in the server's order. FalkorDB 6.4.1 plans it as
///
/// ```text
/// Project
///     Cartesian Product
///         Node By Label Scan | (a:P)
///         Node By Label Scan | (b:P)
/// ```
const TWO_SCANS: &str = "MATCH (a:P), (b:P) RETURN a.v, b.v";

graph_test!(graph_explain_returns_the_plan, client, {
    let graph = graph_name("explain");
    two_nodes(&client, &graph).await;
    let plan = client
        .graph_explain(graph.as_str(), TWO_SCANS, ExplainOptions::default())
        .await
        .unwrap();
    let ops: Vec<(&str, Option<&str>, usize)> = plan
        .operations()
        .map(|op| (op.name.as_str(), op.args.as_deref(), op.children.len()))
        .collect();
    assert_eq!(
        ops,
        [
            ("Project", None, 1),
            ("Cartesian Product", None, 2),
            ("Node By Label Scan", Some("(a:P)"), 0),
            ("Node By Label Scan", Some("(b:P)"), 0),
        ]
    );
    assert_eq!(plan.root().name, "Project");
    assert_eq!(plan.steps()[2], "        Node By Label Scan | (a:P)");
    assert_eq!(plan.to_string(), plan.steps().join("\n"));
    assert_eq!(
        format!("{plan:?}"),
        r#"Plan { steps: 4, root: Operation { name: "Project", args: None, children: 1 } }"#
    );
    // The same query gives an equal plan, another query a different one.
    let again = client
        .graph_explain(graph.as_str(), TWO_SCANS, ExplainOptions::default())
        .await
        .unwrap();
    assert_eq!(plan, again);
    let other = client
        .graph_explain(
            graph.as_str(),
            "MATCH (a:P) RETURN a",
            ExplainOptions::default(),
        )
        .await
        .unwrap();
    assert_ne!(plan, other);
    delete(&client, &graph).await;
});

graph_test!(graph_explain_of_a_write_runs_nothing, client, {
    let graph = graph_name("explain-write");
    two_nodes(&client, &graph).await;
    let write = client
        .graph_explain(
            graph.as_str(),
            "CREATE (:P {v: 3})",
            ExplainOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(write.root().name, "Commit");
    assert_eq!(count_p(&client, &graph).await, 2);
    delete(&client, &graph).await;
});

/// FalkorDB 6.4.1 folds `WHERE $f` away when `f` is `true`; without the
/// parameter a `Filter` stays. The missing `Filter` proves the parameter
/// was sent.
const FOLDED_FILTER: &str = "MATCH (p:P) WHERE $f RETURN p";

graph_test!(graph_explain_takes_parameters, client, {
    let graph = graph_name("explain-params");
    two_nodes(&client, &graph).await;
    let plan = client
        .graph_explain(
            graph.as_str(),
            FOLDED_FILTER,
            ExplainOptions::default().params(params! { "f" => true }),
        )
        .await
        .unwrap();
    let names: Vec<&str> = plan.operations().map(|op| op.name.as_str()).collect();
    assert_eq!(names, ["Project", "Node By Label Scan"]);
    delete(&client, &graph).await;
});

graph_test!(
    graph_explain_of_a_missing_graph_is_the_servers_error,
    client,
    {
        let graph = graph_name("explain-missing");
        match client
            .graph_explain(graph.as_str(), "RETURN 1", ExplainOptions::default())
            .await
        {
            Err(GlideError::Request(msg)) => assert!(msg.contains("empty key"), "{msg}"),
            other => panic!("expected the server's error, got {other:?}"),
        }
        assert_eq!(exists(&client, &graph).await, 0, "the graph isn't created");
    }
);

graph_test!(graph_profile_returns_what_each_operation_did, client, {
    let graph = graph_name("profile");
    two_nodes(&client, &graph).await;
    let profile = client
        .graph_profile(graph.as_str(), TWO_SCANS, GraphQueryOptions::default())
        .await
        .unwrap();
    let ops: Vec<(&str, Option<&str>, u64)> = profile
        .operations()
        .map(|op| (op.name.as_str(), op.args.as_deref(), op.records_produced))
        .collect();
    assert_eq!(
        ops,
        [
            ("Project", None, 4),
            ("Cartesian Product", None, 4),
            ("Node By Label Scan", Some("(a:P)"), 2),
            ("Node By Label Scan", Some("(b:P)"), 2),
        ]
    );
    assert!(profile.steps()[0].starts_with("Project | Records produced: 4, Execution time: "));
    // The times are the server's, a few microseconds to milliseconds each,
    // and a scan takes some.
    assert!(
        profile
            .operations()
            .all(|op| op.execution_time < Duration::from_secs(5)),
        "{profile:?}"
    );
    assert!(
        profile
            .operations()
            .any(|op| op.execution_time > Duration::ZERO),
        "{profile:?}"
    );
    // Equal to itself, unequal to another query's.
    assert_eq!(profile, profile.clone());
    let second = client
        .graph_profile(
            graph.as_str(),
            "MATCH (a:P) RETURN a",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap();
    assert_ne!(profile, second);
    delete(&client, &graph).await;
});

graph_test!(graph_profile_runs_a_write, client, {
    let graph = graph_name("profile-write");
    let profile = client
        .graph_profile(
            graph.as_str(),
            "CREATE (:P {v: $v})",
            GraphQueryOptions::default().params(params! { "v" => 1 }),
        )
        .await
        .unwrap();
    let create = &profile.root().children[0];
    assert_eq!(
        (create.name.as_str(), create.records_produced),
        ("Create", 1)
    );
    assert_eq!(count_p(&client, &graph).await, 1, "the write ran");
    delete(&client, &graph).await;
});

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

timeout_test!(
    a_profile_past_its_server_timeout_is_falkordbs_error,
    client,
    patient,
    {
        let graph = graph_name("profile-stopped");
        // `SLOW` needs no graph, but the cleanup's delete needs one, and
        // whether a profile that timed out created it isn't known.
        two_nodes(&patient, &graph).await;
        let res = client
            .graph_profile(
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

#[cfg(feature = "sync")]
blocking_test!(blocking_explain_returns_the_plan, client, {
    let graph = graph_name("sync-explain");
    client
        .graph_query(&graph, "CREATE (:P {v: 1})", GraphQueryOptions::default())
        .expect("blocking query");
    let plan = client
        .graph_explain(
            &graph,
            FOLDED_FILTER,
            ExplainOptions::default().params(params! { "f" => true }),
        )
        .expect("blocking explain");
    // No `Filter`: the parameter was sent (`FOLDED_FILTER`).
    let names: Vec<&str> = plan.operations().map(|op| op.name.as_str()).collect();
    assert_eq!(names, ["Project", "Node By Label Scan"]);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
});

#[cfg(feature = "sync")]
blocking_test!(blocking_profile_returns_what_each_operation_did, client, {
    let graph = graph_name("sync-profile");
    client
        .graph_query(&graph, "CREATE (:P {v: 1})", GraphQueryOptions::default())
        .expect("blocking query");
    let profile = client
        .graph_profile(
            &graph,
            "MATCH (p:P) WHERE p.v = $v RETURN p",
            GraphQueryOptions::default()
                .params(params! { "v" => 1 })
                .server_timeout(Duration::from_secs(1)),
        )
        .expect("blocking profile");
    let ops: Vec<(&str, u64)> = profile
        .operations()
        .map(|op| (op.name.as_str(), op.records_produced))
        .collect();
    assert_eq!(
        ops,
        [("Project", 1), ("Filter", 1), ("Node By Label Scan", 1)]
    );
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
});
