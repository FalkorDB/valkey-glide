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
    CustomCommand, GlideClient, GlideClientConfiguration, GlideClusterClient,
    GlideClusterClientConfiguration, GlideError, ProtocolVersion, ValkeyValue,
};
use glide::{GraphCommands, GraphParam, GraphParams, GraphQueryOptions, GraphValue, params};
use std::collections::HashMap;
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

fn graph_name(test: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("rust-graph-{test}-{nanos}")
}

async fn check_query<C: GraphCommands + CustomCommand>(client: &C) {
    let graph = graph_name("query");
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

    // RO_QUERY rejects a write; the server's error passes through.
    let err = client
        .graph_ro_query(graph.as_str(), "CREATE ()", GraphQueryOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, GlideError::Request(m) if m.contains("read-only")),
        "{err:?}"
    );

    // A node can't be decoded yet: an error giving the cell's position.
    let err = client
        .graph_ro_query(
            graph.as_str(),
            "MATCH (p:P) RETURN p LIMIT 1",
            GraphQueryOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, GlideError::Request(m) if m.contains("row 1, column 1") && m.contains("node")),
        "{err:?}"
    );

    // A raw custom command isn't a typed call: no --compact, a raw reply.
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

    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .await
        .unwrap();

    // Graph names are keys: a binary name and a hash-tagged name work, and an
    // empty result keeps its columns. No NUL byte: FalkorDB cuts a graph name
    // at its first NUL, so the graph would be stored under a shorter key.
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
        client
            .custom_command(&[b"GRAPH.DELETE".to_vec(), name])
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_query_standalone() {
    for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
        check_query(&standalone(protocol).await).await;
    }
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_query_cluster() {
    for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
        check_query(&cluster(protocol).await).await;
    }
}

/// Every parameter type comes back as sent; a syntax error hides the values.
async fn check_params<C: GraphCommands + CustomCommand>(client: &C) {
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

    let secret = "secret-value-7f3a";
    match client
        .graph_query(
            &graph,
            "RETURN $p +",
            GraphQueryOptions::default().params(params! { "p" => secret }),
        )
        .await
    {
        Err(GlideError::Request(msg)) => {
            assert!(!msg.contains(secret), "{msg}");
            assert!(msg.contains("CYPHER … "), "{msg}");
        }
        other => panic!("expected a syntax error, got {other:?}"),
    }

    // A parameter core refuses fails before sending, without its value.
    let refused = GraphParams::new().param(
        "m",
        GraphParam::Map(vec![
            ("k".into(), secret.into()),
            ("k".into(), secret.into()),
        ]),
    );
    match client
        .graph_query(
            &graph,
            "RETURN $m",
            GraphQueryOptions::default().params(refused),
        )
        .await
    {
        Err(GlideError::Request(msg)) => {
            assert!(msg.contains("parameter 1"), "{msg}");
            assert!(!msg.contains(secret), "{msg}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }

    // The read-only path carries parameters too.
    let res = client
        .graph_ro_query(
            &graph,
            "RETURN $x",
            GraphQueryOptions::default().params(params! { "x" => 7 }),
        )
        .await
        .expect("read-only query with parameters");
    assert_eq!(res.rows().next().unwrap().get::<i64>(0).unwrap(), 7);
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .await
        .unwrap();
}

/// About 1.2 s on FalkorDB 6.4: longer than the 200 ms request timeout below.
const SLOW: &str = "UNWIND range(1, 60000000) AS x RETURN count(x)";

async fn check_server_timeout<C: GraphCommands + CustomCommand>(client: &C) {
    let graph = graph_name("timeout");
    assert!(matches!(
        client
            .graph_query(&graph, SLOW, GraphQueryOptions::default())
            .await,
        Err(GlideError::Timeout(_))
    ));
    let res = client
        .graph_query(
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
    // A short server timeout: FalkorDB stops the read itself, and its error
    // comes back as a request error, not the client's timeout.
    let stopped = client
        .graph_ro_query(
            &graph,
            SLOW,
            GraphQueryOptions::default().server_timeout(Duration::from_millis(20)),
        )
        .await;
    match stopped {
        Err(GlideError::Request(msg)) => assert!(msg.contains("timed out"), "{msg}"),
        other => panic!("expected FalkorDB's timeout, got {other:?}"),
    }
    // A zero server timeout is refused before sending.
    let zero = client
        .graph_query(
            &graph,
            "RETURN 1",
            GraphQueryOptions::default().server_timeout(Duration::ZERO),
        )
        .await;
    assert!(matches!(zero, Err(GlideError::Request(_))), "{zero:?}");
    client
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_params_and_server_timeout_standalone() {
    for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
        check_params(&standalone(protocol).await).await;
    }
    let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
    let config = GlideClientConfiguration::with_address(&host, port)
        .request_timeout(Duration::from_millis(200));
    check_server_timeout(&GlideClient::connect(config).await.unwrap()).await;
}

#[tokio::test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
async fn graph_params_and_server_timeout_cluster() {
    for protocol in [ProtocolVersion::RESP2, ProtocolVersion::RESP3] {
        check_params(&cluster(protocol).await).await;
    }
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    let config = GlideClusterClientConfiguration::with_address(&host, port)
        .request_timeout(Duration::from_millis(200));
    check_server_timeout(&GlideClusterClient::connect(config).await.unwrap()).await;
}

#[cfg(feature = "sync")]
fn check_sync<C: GraphCommandsSync>(client: &C) -> String {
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
    // Refusals reach blocking callers the same way.
    let zero = client.graph_query(
        &graph,
        "RETURN 1",
        GraphQueryOptions::default().server_timeout(Duration::ZERO),
    );
    assert!(matches!(zero, Err(GlideError::Request(_))), "{zero:?}");
    graph
}

#[cfg(feature = "sync")]
#[test]
#[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
fn graph_blocking_methods() {
    let (host, port) = endpoints("GRAPH_STANDALONE_ENDPOINTS").remove(0);
    let standalone = SyncGlideClient::connect(
        GlideClientConfiguration::with_address(&host, port).request_timeout(Duration::from_secs(5)),
    )
    .unwrap();
    let graph = check_sync(&standalone);
    standalone
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
    let (host, port) = endpoints("GRAPH_CLUSTER_ENDPOINTS").remove(0);
    let cluster = SyncGlideClusterClient::connect(
        GlideClusterClientConfiguration::with_address(&host, port)
            .request_timeout(Duration::from_secs(5)),
    )
    .unwrap();
    let graph = check_sync(&cluster);
    cluster
        .custom_command(&["GRAPH.DELETE", graph.as_str()])
        .unwrap();
}
