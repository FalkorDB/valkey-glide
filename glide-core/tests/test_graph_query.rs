// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Typed graph queries: the shared reply fixtures, and the graph hook against
//! real FalkorDB servers.
//!
//! The fixture tests run everywhere. The server tests are ignored by default:
//! they need the servers that `utils/start-falkordb-docker.sh` starts:
//!
//! ```sh
//! IMAGE=falkordb/falkordb:6.4.1 utils/start-falkordb-docker.sh
//! source utils/.falkordb-endpoints.env
//! cd glide-core && cargo test --features proto --test test_graph_query -- --include-ignored
//! ```
//!
//! `graph_fixtures/query_plain_values.json` holds FalkorDB's compact replies,
//! the tagged form core returns the bindings, and the values every binding
//! must decode; `graph_fixtures/README.md` describes its format. After a
//! change to the tagged form, regenerate its `tagged` fields with
//! `GRAPH_FIXTURES_BLESS=1` and review the diff.

mod constants;
mod utilities;

use glide_core::graph::{
    Constraint, ConstraintStatus, Entity, GRAPH_REPLY_FORMAT_VERSION, GraphEdge, GraphMap,
    GraphNode, GraphParam, GraphParams, GraphQuery, GraphQueryKind, GraphReply, GraphValue, Index,
    Label, PropKey, RelType, decode_query_reply, list_constraints, list_constraints_query,
};
use redis::Value;
use serde_json::{Value as Json, json};

const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/graph_fixtures/query_plain_values.json"
);

/// Nodes, edges and paths: cases that read the graph its `setup` builds.
const ENTITY_FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/graph_fixtures/query_entities.json"
);

const ALL_FIXTURES: [&str; 2] = [FIXTURES, ENTITY_FIXTURES];

/// Index listings: the raw `db.indexes()` reply, the listing form core
/// returns the bindings, and the indexes it lists.
const LISTING_INDEX_FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/graph_fixtures/listing_indexes.json"
);

/// Constraint listings, as `LISTING_INDEX_FIXTURES` for indexes.
const LISTING_CONSTRAINT_FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/graph_fixtures/listing_constraints.json"
);

fn load_fixtures() -> Json {
    load(FIXTURES)
}

fn load(path: &str) -> Json {
    serde_json::from_str(&std::fs::read_to_string(path).expect("read the fixtures"))
        .expect("the fixtures are JSON")
}

/// A `redis::Value` from the fixtures' typed JSON.
fn value_from_json(j: &Json) -> Value {
    let (kind, v) = j
        .as_object()
        .and_then(|o| o.iter().next())
        .unwrap_or_else(|| panic!("not a typed value: {j}"));
    match kind.as_str() {
        "nil" => Value::Nil,
        "int" => Value::Int(v.as_i64().expect("int")),
        "bulk" => Value::BulkString(v.as_str().expect("bulk").as_bytes().to_vec().into()),
        "simple" => Value::SimpleString(v.as_str().expect("simple").to_string()),
        // A non-finite double is a string: "inf", "-inf" or "nan".
        "double" => Value::Double(match v.as_str() {
            Some(text) => text.parse().expect("inf, -inf or nan"),
            None => v.as_f64().expect("double"),
        }),
        "bool" => Value::Boolean(v.as_bool().expect("bool")),
        "array" => Value::Array(
            v.as_array()
                .expect("array")
                .iter()
                .map(value_from_json)
                .collect(),
        ),
        "map" => Value::Map(
            v.as_array()
                .expect("map")
                .iter()
                .map(|pair| {
                    let pair = pair.as_array().expect("[key, value]");
                    (value_from_json(&pair[0]), value_from_json(&pair[1]))
                })
                .collect(),
        ),
        other => panic!("unknown typed value kind {other}"),
    }
}

/// The fixtures' typed JSON for a `redis::Value`.
fn value_to_json(v: &Value) -> Json {
    match v {
        Value::Nil => json!({ "nil": null }),
        Value::Int(i) => json!({ "int": i }),
        Value::BulkString(b) => json!({ "bulk": String::from_utf8(b.to_vec()).expect("UTF-8") }),
        Value::SimpleString(s) => json!({ "simple": s }),
        Value::Double(d) => json!({ "double": double_json(*d) }),
        Value::Boolean(b) => json!({ "bool": b }),
        Value::Array(items) => {
            json!({ "array": items.iter().map(value_to_json).collect::<Vec<_>>() })
        }
        Value::Map(pairs) => json!({
            "map": pairs
                .iter()
                .map(|(k, v)| json!([value_to_json(k), value_to_json(v)]))
                .collect::<Vec<_>>()
        }),
        other => panic!("no typed JSON form for {other:?}"),
    }
}

/// `json` with every "-nan" string replaced by "nan". glibc prints the NaN that
/// x86-64 computes for 0.0/0.0 as "-nan" (its sign bit is set), and ARM's as
/// "nan"; the fixtures hold "nan". Both decode to NaN.
fn without_nan_sign(json: Json) -> Json {
    match json {
        Json::String(s) if s == "-nan" => json!("nan"),
        Json::Array(items) => items.into_iter().map(without_nan_sign).collect(),
        Json::Object(fields) => Json::Object(
            fields
                .into_iter()
                .map(|(k, v)| (k, without_nan_sign(v)))
                .collect(),
        ),
        other => other,
    }
}

/// A double as fixture JSON: a number, or "inf", "-inf" or "nan", which JSON
/// numbers can't hold.
fn double_json(d: f64) -> Json {
    if d.is_nan() {
        json!("nan")
    } else if d.is_infinite() {
        json!(if d > 0.0 { "inf" } else { "-inf" })
    } else {
        json!(d)
    }
}

/// A decoded value as the fixtures' `expected` JSON. Maps compare without
/// order here; the `tagged` comparison checks their order.
fn graph_to_json(v: &GraphValue) -> Json {
    match v {
        GraphValue::Null => Json::Null,
        GraphValue::String(s) => json!(s.as_str()),
        GraphValue::Integer(i) => json!(i),
        GraphValue::Boolean(b) => json!(b),
        GraphValue::Double(d) if !d.is_finite() => json!({ "double": double_json(*d) }),
        GraphValue::Double(d) => json!(d),
        GraphValue::List(items) => Json::Array(items.iter().map(graph_to_json).collect()),
        GraphValue::Map(map) => properties_json(map.entries()),
        GraphValue::Node(node) => json!({ "node": node_json(node) }),
        GraphValue::Edge(edge) => json!({ "edge": edge_json(edge) }),
        GraphValue::Path(path) => json!({ "path": {
            "nodes": path.nodes().iter().map(node_json).collect::<Vec<_>>(),
            "edges": path.edges().iter().map(edge_json).collect::<Vec<_>>(),
        }}),
        other => panic!("no expected form for {other:?}"),
    }
}

fn properties_json(entries: &[(String, GraphValue)]) -> Json {
    Json::Object(
        entries
            .iter()
            .map(|(k, v)| (k.clone(), graph_to_json(v)))
            .collect(),
    )
}

fn node_json(node: &GraphNode) -> Json {
    json!({
        "id": node.id(),
        "labels": node.labels(),
        "properties": properties_json(node.properties().entries()),
    })
}

fn edge_json(edge: &GraphEdge) -> Json {
    json!({
        "id": edge.id(),
        "type": edge.relationship_type(),
        "source": edge.source(),
        "destination": edge.destination(),
        "properties": properties_json(edge.properties().entries()),
    })
}

fn check_expected(name: &str, decoded: &GraphReply, expected: &Json) {
    assert_eq!(
        json!(decoded.columns()),
        expected["columns"],
        "{name}: columns"
    );
    let rows: Vec<Json> = decoded
        .rows()
        .iter()
        .map(|row| Json::Array(row.iter().map(graph_to_json).collect()))
        .collect();
    assert_eq!(Json::Array(rows), expected["rows"], "{name}: rows");
    // Each listed statistics key, through the tagged form's map.
    if let Some(stats) = expected.get("statistics") {
        let tagged = value_to_json(&decoded.clone().into_value());
        let map = tagged["array"][3]["map"]
            .as_array()
            .expect("statistics map");
        for (key, want) in stats.as_object().expect("statistics object") {
            let entry = map
                .iter()
                .find(|entry| entry[0] == json!({ "bulk": key }))
                .unwrap_or_else(|| panic!("{name}: no statistics key {key}"));
            let got = entry[1].as_object().and_then(|v| v.values().next());
            assert_eq!(got, Some(want), "{name}: statistics {key}");
        }
    }
}

/// The reply without its last element, the statistics, which change per call.
fn without_statistics(tagged_or_raw: &Json) -> Json {
    let mut parts = tagged_or_raw["array"].as_array().expect("array").clone();
    parts.pop();
    Json::Array(parts)
}

/// A raw reply that ends with the schema element, without its statistics,
/// the element before it.
fn without_statistics_before_schema(raw: &Json) -> Json {
    let mut parts = raw["array"].as_array().expect("array").clone();
    let schema = parts.pop().expect("a schema element");
    parts.pop();
    parts.push(schema);
    Json::Array(parts)
}

#[test]
fn fixtures_decode_to_their_expected_values_and_tagged_form() {
    for path in ALL_FIXTURES {
        check_fixture_cases(path);
    }
}

fn check_fixture_cases(path: &str) {
    let bless = std::env::var_os("GRAPH_FIXTURES_BLESS").is_some();
    let mut fixtures = load(path);
    for case in fixtures["cases"].as_array_mut().expect("cases") {
        let name = case["name"].as_str().expect("name").to_string();
        let decoded = decode_query_reply(value_from_json(&case["server_reply"]))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        check_expected(&name, &decoded, &case["expected"]);
        let tagged = value_to_json(&decoded.into_value());
        if bless {
            case["tagged"] = tagged;
        } else {
            assert_eq!(
                tagged, case["tagged"],
                "{name}: tagged form; bless it if the change is intended"
            );
        }
    }
    if bless {
        // Through a temporary file and a rename, so a test reading the fixtures
        // meanwhile sees the old file or the new one, never a truncated one.
        let staged = format!("{path}.tmp");
        std::fs::write(&staged, fixtures_text(&fixtures)).expect("write the fixtures");
        std::fs::rename(&staged, path).expect("replace the fixtures");
    }
}

/// The fixtures file: one line per field of each case, so a diff shows which
/// value changed without a line per JSON token.
fn fixtures_text(fixtures: &Json) -> String {
    let compact = |v: &Json| serde_json::to_string(v).expect("serialize");
    let mut out = String::from("{\n");
    let top = fixtures.as_object().expect("an object");
    for (i, (key, value)) in top.iter().enumerate() {
        out += &format!("  {}: ", compact(&json!(key)));
        match value.as_array() {
            Some(items) => {
                out += "[\n";
                for (j, item) in items.iter().enumerate() {
                    let Some(fields) = item.as_object() else {
                        // `setup`: one query per line.
                        let comma = if j + 1 < items.len() { "," } else { "" };
                        out += &format!("    {}{comma}\n", compact(item));
                        continue;
                    };
                    out += "    {\n";
                    for (k, (name, field)) in fields.iter().enumerate() {
                        let comma = if k + 1 < fields.len() { "," } else { "" };
                        out += &format!(
                            "      {}: {}{comma}\n",
                            compact(&json!(name)),
                            compact(field)
                        );
                    }
                    out += if j + 1 < items.len() {
                        "    },\n"
                    } else {
                        "    }\n"
                    };
                }
                out += "  ]";
            }
            None => out += &compact(value),
        }
        out += if i + 1 < top.len() { ",\n" } else { "\n" };
    }
    out + "}\n"
}

#[test]
fn fixture_decode_errors_name_the_position_and_the_tag() {
    let fixtures = load_fixtures();
    for case in fixtures["decode_errors"].as_array().expect("decode_errors") {
        let name = case["name"].as_str().expect("name");
        let err = decode_query_reply(value_from_json(&case["server_reply"]))
            .expect_err(name)
            .to_string();
        for part in case["error"].as_array().expect("error parts") {
            let part = part.as_str().expect("text");
            assert!(err.contains(part), "{name}: {err:?} lacks {part:?}");
        }
    }
}

/// The fixtures describe this core's format version, and every case's tagged
/// form carries it. The bindings check `tagged_errors`; core only checks that
/// they are tagged replies.
#[test]
fn fixtures_match_this_format_version() {
    for path in ALL_FIXTURES {
        let fixtures = load(path);
        assert_eq!(
            fixtures["format_version"],
            json!(GRAPH_REPLY_FORMAT_VERSION),
            "{path}: format_version"
        );
        for case in fixtures["cases"].as_array().expect("cases") {
            assert_eq!(
                case["tagged"]["array"][0],
                json!({ "int": GRAPH_REPLY_FORMAT_VERSION }),
                "{}",
                case["name"]
            );
        }
    }
    let fixtures = load_fixtures();
    for case in fixtures["tagged_errors"].as_array().expect("tagged_errors") {
        let Value::Array(parts) = value_from_json(&case["tagged"]) else {
            panic!("{}: tagged is an array", case["name"]);
        };
        assert_eq!(parts.len(), 4, "{}", case["name"]);
        assert!(case["error"].is_string(), "{}", case["name"]);
    }
}

/// A listed index as plain JSON, as `listing_indexes.json` lists it: its
/// listing-form fields, by name.
fn listed_index_json(listed: &glide_core::graph::GraphIndex) -> Json {
    use glide_core::graph::IndexStatus;
    let (kind, entity, name, properties): (&str, &str, &str, Vec<&str>) = match &listed.index {
        Index::Range(range) => {
            let (entity, name) = match range.on() {
                Entity::Node(label) => ("NODE", label.as_str()),
                Entity::Edge(rel_type) => ("EDGE", rel_type.as_str()),
            };
            let properties = range.properties().iter().map(PropKey::as_str).collect();
            ("RANGE", entity, name, properties)
        }
        Index::Unsupported(other) => {
            let entity = match other.entity_type() {
                "RELATIONSHIP" => "EDGE",
                entity_type => entity_type,
            };
            let properties = other.properties().iter().map(String::as_str).collect();
            (other.kind(), entity, other.name(), properties)
        }
        other => panic!("no expected form for {other:?}"),
    };
    let (status, indexed, total) = match &listed.status {
        IndexStatus::Operational => (json!("OPERATIONAL"), Json::Null, Json::Null),
        IndexStatus::UnderConstruction { indexed, total } => {
            (json!("UNDER_CONSTRUCTION"), json!(indexed), json!(total))
        }
        IndexStatus::Unknown(status) => (json!(status), Json::Null, Json::Null),
        other => panic!("no expected form for {other:?}"),
    };
    json!({
        "kind": kind,
        "entity": entity,
        "name": name,
        "properties": properties,
        "status": status,
        "indexed": indexed,
        "total": total,
        "info": graph_to_json(&listed.info),
    })
}

/// Each listing fixture's raw reply splits into its expected indexes on the
/// Rust path, and its listing form carries this core's format version. The
/// server test checks the raw reply and the listing form against FalkorDB;
/// the bindings check that the listing form reads as the expected indexes.
#[test]
fn listing_index_fixtures_split_into_their_expected_indexes() {
    let fixtures = load(LISTING_INDEX_FIXTURES);
    assert_eq!(
        fixtures["format_version"],
        json!(GRAPH_REPLY_FORMAT_VERSION)
    );
    for case in fixtures["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let reply = decode_query_reply(value_from_json(&case["server_reply"]))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let listed =
            glide_core::graph::list_indices(reply).unwrap_or_else(|e| panic!("{name}: {e}"));
        let listed: Vec<Json> = listed.iter().map(listed_index_json).collect();
        assert_eq!(Json::Array(listed), case["expected"], "{name}: indexes");
        assert_eq!(
            case["listing"]["array"][0],
            json!({ "int": GRAPH_REPLY_FORMAT_VERSION }),
            "{name}: listing format version"
        );
    }
}

/// A listed constraint as plain JSON, as `listing_constraints.json` lists
/// it: its listing-form fields, by name.
fn listed_constraint_json(listed: &glide_core::graph::GraphConstraint) -> Json {
    let (kind, entity, name, properties): (&str, &str, &str, Vec<&str>) = match &listed.constraint {
        Constraint::Unique(covered) | Constraint::Mandatory(covered) => {
            let kind = match listed.constraint {
                Constraint::Unique(_) => "UNIQUE",
                _ => "MANDATORY",
            };
            let (entity, name) = match covered.on() {
                Entity::Node(label) => ("NODE", label.as_str()),
                Entity::Edge(rel_type) => ("EDGE", rel_type.as_str()),
            };
            let properties = covered.properties().iter().map(PropKey::as_str).collect();
            (kind, entity, name, properties)
        }
        Constraint::Unsupported(other) => {
            let entity = match other.entity_type() {
                "RELATIONSHIP" => "EDGE",
                entity_type => entity_type,
            };
            let properties = other.properties().iter().map(String::as_str).collect();
            (other.kind(), entity, other.name(), properties)
        }
        other => panic!("no expected form for {other:?}"),
    };
    let status = match &listed.status {
        ConstraintStatus::Pending => "PENDING",
        ConstraintStatus::UnderConstruction => "UNDER_CONSTRUCTION",
        ConstraintStatus::Operational => "OPERATIONAL",
        ConstraintStatus::Failed => "FAILED",
        ConstraintStatus::Unknown(_) => "UNKNOWN",
        other => panic!("no expected form for {other:?}"),
    };
    json!({
        "kind": kind,
        "entity": entity,
        "name": name,
        "properties": properties,
        "status": status,
    })
}

/// Each constraint listing fixture's raw reply splits into its expected
/// constraints on the Rust path, as for indexes.
#[test]
fn listing_constraint_fixtures_split_into_their_expected_constraints() {
    let fixtures = load(LISTING_CONSTRAINT_FIXTURES);
    assert_eq!(
        fixtures["format_version"],
        json!(GRAPH_REPLY_FORMAT_VERSION)
    );
    for case in fixtures["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let reply = decode_query_reply(value_from_json(&case["server_reply"]))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let listed = list_constraints(reply).unwrap_or_else(|e| panic!("{name}: {e}"));
        let listed: Vec<Json> = listed.iter().map(listed_constraint_json).collect();
        assert_eq!(Json::Array(listed), case["expected"], "{name}: constraints");
        assert_eq!(
            case["listing"]["array"][0],
            json!({ "int": GRAPH_REPLY_FORMAT_VERSION }),
            "{name}: listing format version"
        );
    }
}

#[cfg(test)]
mod graph_query {
    use super::utilities::*;
    use super::*;
    use glide_core::client::Client;
    use glide_core::connection_request::{ProtocolVersion, ReadFrom};
    use glide_core::request_type::RequestType;
    use redis::cluster_routing::{
        MultipleNodeRoutingInfo, Route, RoutingInfo, SingleNodeRoutingInfo, SlotAddr,
    };
    use redis::{Cmd, ConnectionAddr, ErrorKind, RedisResult};
    use rstest::rstest;
    use std::time::Duration;

    const TEST_TIMEOUT: Duration = Duration::from_secs(60);

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Servers {
        Standalone,
        Cluster,
    }

    fn addresses(servers: Servers) -> Vec<ConnectionAddr> {
        let variable = match servers {
            Servers::Standalone => "GRAPH_STANDALONE_ENDPOINTS",
            Servers::Cluster => "GRAPH_CLUSTER_ENDPOINTS",
        };
        let value = std::env::var(variable).unwrap_or_else(|_| {
            panic!("{variable} is not set: run utils/start-falkordb-docker.sh, then source its endpoints file")
        });
        value
            .split(',')
            .map(|endpoint| {
                let (host, port) = endpoint.rsplit_once(':').expect("host:port");
                ConnectionAddr::Tcp(host.to_string(), port.parse().expect("port"))
            })
            .collect()
    }

    async fn connect(servers: Servers, protocol: ProtocolVersion) -> Client {
        connect_with(servers, protocol, None, false).await
    }

    fn configuration(servers: Servers, protocol: ProtocolVersion) -> TestConfiguration {
        TestConfiguration {
            cluster_mode: if servers == Servers::Cluster {
                ClusterMode::Enabled
            } else {
                ClusterMode::Disabled
            },
            protocol,
            request_timeout: Some(5_000),
            ..Default::default()
        }
    }

    async fn connect_with(
        servers: Servers,
        protocol: ProtocolVersion,
        read_from: Option<ReadFrom>,
        read_only: bool,
    ) -> Client {
        let configuration = TestConfiguration {
            read_from,
            ..configuration(servers, protocol)
        };
        let mut request = create_connection_request(&addresses(servers), &configuration);
        if read_only {
            request.read_only = Some(true);
        }
        Client::new(request.into(), None)
            .await
            .expect("connect to the FalkorDB test servers")
    }

    /// A typed call, built as the bindings build it: the request type's
    /// command plus the graph and the query.
    fn typed(request: RequestType, graph: &str, query: &str) -> Cmd {
        let mut cmd = request.get_command().expect("a graph request type");
        cmd.arg(graph).arg(query);
        cmd
    }

    fn raw(args: &[&str]) -> Cmd {
        let mut cmd = redis::cmd(args[0]);
        for arg in &args[1..] {
            cmd.arg(*arg);
        }
        cmd
    }

    async fn send(client: &mut Client, mut cmd: Cmd) -> RedisResult<Value> {
        client.send_command(&mut cmd, None).await
    }

    /// Sends a typed call of `request` on `graph`.
    async fn run(
        client: &mut Client,
        request: RequestType,
        graph: &str,
        query: &str,
    ) -> RedisResult<Value> {
        send(client, typed(request, graph, query)).await
    }

    /// `err` is the client's refusal of a typed call, made before sending it,
    /// because a raw `MULTI` is open. The error for a query the server queued
    /// also names the open `MULTI`; the title is what separates the two.
    #[track_caller]
    fn assert_refused_in_open_multi(err: &redis::RedisError) {
        assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
        let text = err.to_string();
        assert!(
            text.starts_with("Unsupported typed graph command")
                && text.contains("while a raw MULTI is open"),
            "{err}"
        );
    }

    /// The rows of a tagged reply.
    fn rows(reply: Value) -> Value {
        let Value::Array(mut parts) = reply else {
            panic!("a tagged reply, got {reply:?}");
        };
        parts.swap_remove(2)
    }

    /// The rows of a tagged reply holding the one integer `n`.
    fn one_integer(n: i64) -> Value {
        Value::Array(vec![Value::Array(vec![Value::Array(vec![
            Value::Int(3),
            Value::Int(n),
        ])])])
    }

    /// Creates `graph` with one `:A` node, and waits until a replica has it.
    async fn seed(client: &mut Client, graph: &str) {
        run(client, RequestType::GraphQuery, graph, "CREATE (:A)")
            .await
            .unwrap();
        let replicas = send(client, raw(&["WAIT", "1", "1000"])).await.unwrap();
        assert!(
            matches!(replicas, Value::Int(n) if n >= 1),
            "WAIT: {replicas:?}"
        );
    }

    const COUNT_A: &str = "MATCH (a:A) RETURN count(a)";

    /// A write that returns a point, a type this version can't decode yet.
    const CREATE_A_POINT: &str = "CREATE (n:N {p: point({latitude: 1, longitude: 2})}) RETURN n.p";

    fn graph_name(test: &str) -> String {
        format!("r1a-{test}-{}", generate_random_string(8))
    }

    async fn delete(client: &mut Client, graph: &str) {
        let _ = send(client, raw(&["GRAPH.DELETE", graph])).await;
    }

    /// Runs every fixture query, raw with `--compact` and typed, and checks the
    /// server still sends the fixture's reply and core still returns its tagged
    /// form (statistics aside, which change per call).
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_fixtures_match_the_server(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("fixtures");
            // GRAPH.RO_QUERY fails on a graph that doesn't exist yet.
            send(&mut client, raw(&["GRAPH.QUERY", &graph, "RETURN 1"]))
                .await
                .unwrap();
            for case in load_fixtures()["cases"].as_array().unwrap() {
                let name = case["name"].as_str().unwrap();
                let command = case["command"].as_str().unwrap();
                let query = case["query"].as_str().unwrap();

                let raw_reply = send(&mut client, raw(&[command, &graph, query, "--compact"]))
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                let raw_json = without_nan_sign(value_to_json(&raw_reply));
                assert_eq!(
                    without_statistics(&raw_json),
                    without_statistics(&case["server_reply"]),
                    "{name}: the server's reply changed; recapture the fixture"
                );

                let request = match command {
                    "GRAPH.QUERY" => RequestType::GraphQuery,
                    "GRAPH.RO_QUERY" => RequestType::GraphRoQuery,
                    other => panic!("{name}: unexpected command {other}"),
                };
                let tagged = send(&mut client, typed(request, &graph, query))
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(
                    without_statistics(&value_to_json(&tagged)),
                    without_statistics(&case["tagged"]),
                    "{name}: tagged form"
                );
            }
            delete(&mut client, &graph).await;
        });
    }

    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_send_graph_command_returns_the_decoded_reply(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("decoded");
            let query = GraphQuery::new(
                GraphQueryKind::Query,
                graph.as_str(),
                "CREATE (:P {v: 1}), (:P {v: 2}) WITH 1 AS one RETURN one, [0.5, 'x'] AS l",
            )
            .unwrap();
            let reply = client.send_graph_command(&query, None).await.unwrap();
            assert_eq!(reply.columns(), ["one", "l"]);
            assert_eq!(
                reply.rows(),
                vec![vec![
                    GraphValue::Integer(1),
                    GraphValue::List(vec![
                        GraphValue::Double(0.5),
                        GraphValue::String("x".into())
                    ]),
                ]]
            );
            assert_eq!(reply.statistics().nodes_created(), 2);
            assert_eq!(reply.statistics().properties_set(), 2);
            assert_eq!(reply.statistics().labels_added(), 1);

            // The same outcomes as the bindings' path: the server's own error,
            // and a reply that ran but can't be decoded yet.
            let write =
                GraphQuery::new(GraphQueryKind::RoQuery, graph.as_str(), "CREATE ()").unwrap();
            let err = client.send_graph_command(&write, None).await.unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("read-only"), "{err}");
            let point =
                GraphQuery::new(GraphQueryKind::Query, graph.as_str(), CREATE_A_POINT).unwrap();
            let err = client.send_graph_command(&point, None).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
            assert!(err.to_string().contains("ran on the server"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_raw_graph_query_keeps_its_raw_reply(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("raw");
            // Without --compact the server sends the verbose form: the header
            // holds plain column names and the cells plain values.
            let reply = send(
                &mut client,
                raw(&["GRAPH.QUERY", &graph, "RETURN 1 AS one, 'x' AS s"]),
            )
            .await
            .unwrap();
            let Value::Array(parts) = reply else {
                panic!("an array, got {reply:?}");
            };
            assert_eq!(parts.len(), 3, "{parts:?}");
            assert_eq!(
                parts[0],
                Value::Array(vec![
                    Value::BulkString(b"one".to_vec().into()),
                    Value::BulkString(b"s".to_vec().into()),
                ])
            );
            assert_eq!(
                parts[1],
                Value::Array(vec![Value::Array(vec![
                    Value::Int(1),
                    Value::BulkString(b"x".to_vec().into()),
                ])])
            );
            delete(&mut client, &graph).await;
        });
    }

    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_server_errors_fail_only_their_call(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("errors");
            // RO_QUERY on a graph that doesn't exist: the server's error.
            let err = run(&mut client, RequestType::GraphRoQuery, &graph, "RETURN 1")
                .await
                .unwrap_err();
            assert!(err.to_string().contains("empty key"), "{err}");

            // A run-time error is the whole reply.
            let err = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1/0")
                .await
                .unwrap_err();
            assert!(err.to_string().contains("by zero"), "{err}");

            // RO_QUERY rejects a write.
            let err = run(&mut client, RequestType::GraphRoQuery, &graph, "CREATE ()")
                .await
                .unwrap_err();
            assert!(err.to_string().contains("read-only"), "{err}");

            // A point can't be decoded before R3: a decode error naming the
            // position and the tag, and saying the query ran. The write ran, and
            // the connection stays usable.
            let err = run(&mut client, RequestType::GraphQuery, &graph, CREATE_A_POINT)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TypeError);
            assert!(err.to_string().contains("row 1, column 1"), "{err}");
            assert!(err.to_string().contains("point (tag 11)"), "{err}");
            assert!(err.to_string().contains("ran on the server"), "{err}");

            let reply = run(&mut client, RequestType::GraphRoQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1));
            delete(&mut client, &graph).await;
        });
    }

    /// Every parameter type, sent by both paths, comes back as the value
    /// written: core's quoting rule, read by the server. The two paths send
    /// the same command, so their rows are equal.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_parameters_round_trip_on_both_paths(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        let big = "x".repeat(1 << 20);
        let strings = [
            "Alice",
            r#"quote " and backslash \ "#,
            "line\nnext\ttab ünïcödé 😀",
            "\" RETURN 1 //",
            "nul\0inside",
            big.as_str(),
        ];
        let s = |v: &str| GraphParam::String(v.to_string());
        let mut params = vec![
            ("n".to_string(), GraphParam::Null),
            ("t".to_string(), GraphParam::Boolean(true)),
            ("f".to_string(), GraphParam::Boolean(false)),
            ("min".to_string(), GraphParam::Integer(i64::MIN)),
            ("max".to_string(), GraphParam::Integer(i64::MAX)),
            ("one".to_string(), GraphParam::Double(1.0)),
            ("tenth".to_string(), GraphParam::Double(0.1)),
            ("big".to_string(), GraphParam::Double(1e300)),
            (
                "list".to_string(),
                GraphParam::List(vec![
                    GraphParam::Integer(1),
                    s("x"),
                    GraphParam::List(vec![]),
                ]),
            ),
            (
                "map".to_string(),
                GraphParam::Map(vec![
                    ("b key".into(), GraphParam::Null),
                    (
                        "a".into(),
                        GraphParam::Map(vec![("c".into(), GraphParam::Integer(2))]),
                    ),
                ]),
            ),
            ("with space-@ü".to_string(), GraphParam::Integer(7)),
        ];
        for (i, text) in strings.iter().enumerate() {
            params.push((format!("s{i}"), s(text)));
        }
        let names: Vec<String> = params
            .iter()
            .map(|(name, _)| format!("$`{name}`"))
            .collect();
        let query = format!("RETURN {}", names.join(", "));
        let bytes = |v: &str| GraphValue::String(v.into());
        let map = |entries| GraphValue::Map(GraphMap::new(entries).unwrap());
        let mut expected = vec![
            GraphValue::Null,
            GraphValue::Boolean(true),
            GraphValue::Boolean(false),
            GraphValue::Integer(i64::MIN),
            GraphValue::Integer(i64::MAX),
            GraphValue::Double(1.0),
            GraphValue::Double(0.1),
            GraphValue::Double(1e300),
            GraphValue::List(vec![
                GraphValue::Integer(1),
                bytes("x"),
                GraphValue::List(vec![]),
            ]),
            map(vec![
                ("b key".into(), GraphValue::Null),
                ("a".into(), map(vec![("c".into(), GraphValue::Integer(2))])),
            ]),
            GraphValue::Integer(7),
        ];
        expected.extend(strings.iter().map(|text| bytes(text)));

        // The bindings' tokens for the same parameters.
        fn tokens(value: &GraphParam, out: &mut Vec<Vec<u8>>) {
            let mut push = |t: &[u8]| out.push(t.to_vec());
            match value {
                GraphParam::Null => push(b"N"),
                GraphParam::Boolean(b) => {
                    push(b"B");
                    push(if *b { b"1" } else { b"0" });
                }
                GraphParam::Integer(i) => {
                    push(b"I");
                    push(i.to_string().as_bytes());
                }
                GraphParam::Double(d) => {
                    push(b"D");
                    push(format!("{d:?}").as_bytes());
                }
                GraphParam::String(s) => {
                    push(b"S");
                    push(s.as_bytes());
                }
                GraphParam::List(items) => {
                    push(b"L");
                    push(items.len().to_string().as_bytes());
                    for item in items {
                        tokens(item, out);
                    }
                }
                GraphParam::Map(entries) => {
                    push(b"M");
                    push(entries.len().to_string().as_bytes());
                    for (key, item) in entries {
                        out.push(key.as_bytes().to_vec());
                        tokens(item, out);
                    }
                }
                other => panic!("no tokens for {other:?}"),
            }
        }

        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("params");
            let checked = GraphParams::new(params.clone()).unwrap();
            let rust = GraphQuery::new(GraphQueryKind::RoQuery, graph.as_str(), query.as_str())
                .unwrap()
                .with_params(checked);
            // A read on a graph that doesn't exist yet fails, so create it.
            run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            let reply = client.send_graph_command(&rust, None).await.unwrap();
            assert_eq!(reply.rows().len(), 1);
            for (i, (got, want)) in reply.rows()[0].iter().zip(&expected).enumerate() {
                assert_eq!(got, want, "parameter {}", params[i].0);
            }
            assert_eq!(reply.rows()[0].len(), expected.len());

            let mut cmd = typed(RequestType::GraphRoQuery, &graph, &query);
            for (name, value) in &params {
                cmd.arg("PARAM").arg(name.as_str());
                let mut out = Vec::new();
                tokens(value, &mut out);
                for token in out {
                    cmd.arg(token);
                }
            }
            let tagged = send(&mut client, cmd).await.unwrap();
            let (_, rust_rows, _) = reply.into_parts();
            let Value::Array(parts) = tagged else {
                panic!("a tagged reply");
            };
            let decoded: Vec<Value> = rust_rows
                .into_iter()
                .map(|row| Value::Array(row.into_iter().map(GraphValue::into_value).collect()))
                .collect();
            assert_eq!(parts[2], Value::Array(decoded), "both paths, same rows");
            delete(&mut client, &graph).await;
        });
    }

    /// A syntax error quotes the text sent, the parameter prefix included;
    /// core hides the values and counts the position from the query, so the
    /// error reads as it would without parameters.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_syntax_error_hides_parameter_values(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
    ) {
        const BAD: &str = "RETURN $pw +++ )";
        block_on_all(async {
            let mut client = connect(servers, ProtocolVersion::RESP3).await;
            let graph = graph_name("hidden");
            run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            let secret = GraphParams::new(vec![(
                "pw".into(),
                GraphParam::String("hunter2-secret".into()),
            )])
            .unwrap();
            let rust = GraphQuery::new(GraphQueryKind::Query, graph.as_str(), BAD)
                .unwrap()
                .with_params(secret);
            let from_rust = client.send_graph_command(&rust, None).await.unwrap_err();
            let mut cmd = typed(RequestType::GraphQuery, &graph, BAD);
            cmd.arg("PARAM").arg("pw").arg("S").arg("hunter2-secret");
            let from_binding = send(&mut client, cmd).await.unwrap_err();
            let plain = send(&mut client, raw(&["GRAPH.QUERY", &graph, BAD]))
                .await
                .unwrap_err()
                .to_string();
            let pos = |text: &str| text.rsplit(", pos ").next().unwrap().to_string();
            for err in [from_rust, from_binding] {
                assert!(err.is_server_reply(), "{err}");
                let text = err.to_string();
                assert!(!text.contains("hunter2"), "{text}");
                assert!(
                    text.contains(&format!("errCtx: CYPHER … {BAD}, pos ")),
                    "{text}"
                );
                assert_eq!(pos(&text), pos(&plain), "{text} / {plain}");
            }
            delete(&mut client, &graph).await;
        });
    }

    /// `server_timeout` reaches the server as `TIMEOUT`, and the client waits
    /// for it plus 0.5 s instead of its request timeout; raw `TIMEOUT` users
    /// get the same wait.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_server_timeout_extends_the_clients_wait(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
    ) {
        // About 1.2 s on a laptop: six times the request timeout below.
        const SLOW: &str = "UNWIND range(1, 60000000) AS x RETURN count(x)";
        block_on_all(async {
            let configuration = TestConfiguration {
                request_timeout: Some(200),
                ..configuration(servers, ProtocolVersion::RESP3)
            };
            let request = create_connection_request(&addresses(servers), &configuration);
            let mut client = Client::new(request.into(), None).await.unwrap();
            let graph = graph_name("timeout");
            run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            let query = || GraphQuery::new(GraphQueryKind::RoQuery, graph.as_str(), SLOW).unwrap();

            // Without one, the client's 200 ms applies.
            let err = client.send_graph_command(&query(), None).await.unwrap_err();
            assert!(err.is_timeout(), "{err}");

            // With one, the client waits for it: both paths, and a raw query.
            let long = query()
                .with_server_timeout(Duration::from_secs(20))
                .unwrap();
            let reply = client.send_graph_command(&long, None).await.unwrap();
            assert_eq!(reply.rows(), [vec![GraphValue::Integer(60_000_000)]]);
            let mut cmd = typed(RequestType::GraphRoQuery, &graph, SLOW);
            cmd.arg("TIMEOUT").arg("20000");
            assert_eq!(
                rows(send(&mut client, cmd).await.unwrap()),
                one_integer(60_000_000)
            );
            let raw_reply = send(
                &mut client,
                raw(&[
                    "GRAPH.RO_QUERY",
                    &graph,
                    SLOW,
                    "--compact",
                    "TIMEOUT",
                    "20000",
                ]),
            )
            .await;
            assert!(raw_reply.is_ok(), "{raw_reply:?}");

            // The server enforces it: a read stopped at 20 ms is the server's
            // error, long before the client would give up.
            let short = query()
                .with_server_timeout(Duration::from_millis(20))
                .unwrap();
            let err = client.send_graph_command(&short, None).await.unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(
                err.to_string().to_lowercase().contains("timed out"),
                "{err}"
            );
            delete(&mut client, &graph).await;
        });
    }

    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_batch_with_a_typed_call_is_refused_before_sending(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
        #[values(false, true)] atomic: bool,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("batch");
            let key = format!("{{{graph}}}-marker");

            let mut batch = if atomic {
                let mut p = redis::pipe();
                p.atomic();
                p
            } else {
                redis::pipe()
            };
            batch.cmd("SET").arg(&key).arg("sent");
            batch.add_command(typed(RequestType::GraphQuery, &graph, "RETURN 1"));
            let err = if atomic {
                client.send_transaction(&batch, None, None, true).await
            } else {
                client
                    .send_pipeline(&batch, None, true, None, Default::default())
                    .await
            }
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError);
            assert!(
                err.to_string().contains("can't be sent in a batch"),
                "{err}"
            );
            // Nothing was sent.
            assert_eq!(
                send(&mut client, raw(&["GET", &key])).await.unwrap(),
                Value::Nil
            );

            // Raw graph commands still batch, with raw replies.
            let mut batch = redis::pipe();
            batch
                .cmd("GRAPH.QUERY")
                .arg(&graph)
                .arg("RETURN 1")
                .arg("--compact");
            let reply = client
                .send_pipeline(&batch, None, true, None, Default::default())
                .await
                .unwrap();
            let Value::Array(replies) = reply else {
                panic!("an array");
            };
            assert_eq!(replies.len(), 1);
            // The raw compact reply, statistics aside: header [[1, "1"]] and
            // one row [[3, 1]].
            assert_eq!(
                without_statistics(&value_to_json(&replies[0])),
                json!([
                    { "array": [{ "array": [{ "int": 1 }, { "bulk": "1" }] }] },
                    { "array": [{ "array": [{ "array": [{ "int": 3 }, { "int": 1 }] }] }] }
                ])
            );
            delete(&mut client, &graph).await;
        });
    }

    fn node(addr: &ConnectionAddr) -> redis::Client {
        let ConnectionAddr::Tcp(host, port) = addr else {
            panic!("a TCP address");
        };
        redis::Client::open(format!("redis://{host}:{port}/")).unwrap()
    }

    /// Sends `args` straight to one node, over a connection of its own.
    fn send_to(addr: &ConnectionAddr, args: &[&str]) -> Value {
        let node = node(addr);
        let mut connection = node.get_connection(None).unwrap();
        raw(args).query(&mut connection).unwrap()
    }

    fn info_text(value: Value) -> String {
        match value {
            Value::BulkString(b) => String::from_utf8_lossy(&b).into_owned(),
            Value::VerbatimString { text, .. } => text,
            other => panic!("INFO: unexpected {other:?}"),
        }
    }

    /// `calls` plus `rejected_calls` of `command` on the primaries and on the
    /// replicas of `servers`.
    fn calls_by_role(servers: Servers, command: &str) -> (u64, u64) {
        let prefix = format!("cmdstat_{}:", command.to_ascii_lowercase());
        let (mut primary, mut replica) = (0, 0);
        for addr in addresses(servers) {
            let role = match send_to(&addr, &["ROLE"]) {
                Value::Array(parts) => info_text(parts.into_iter().next().unwrap()),
                other => panic!("ROLE: unexpected {other:?}"),
            };
            let stats = info_text(send_to(&addr, &["INFO", "commandstats"]));
            let count: u64 = stats
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with(&prefix))
                .map(|line| {
                    line[prefix.len()..]
                        .split(',')
                        .filter_map(|pair| {
                            let (name, value) = pair.split_once('=')?;
                            matches!(name, "calls" | "rejected_calls")
                                .then(|| value.parse::<u64>().unwrap())
                        })
                        .sum()
                })
                .unwrap_or(0);
            if role == "master" {
                primary += count;
            } else {
                replica += count;
            }
        }
        (primary, replica)
    }

    fn reset_stats(servers: Servers) {
        for addr in addresses(servers) {
            send_to(&addr, &["CONFIG", "RESETSTAT"]);
        }
    }

    /// A typed RO_QUERY follows the read-from setting, as a raw one does: the
    /// routing table sees the same command name.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_typed_ro_query_follows_read_from(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut writer = connect(servers, protocol).await;
            let graph = graph_name("read-from");
            seed(&mut writer, &graph).await;
            for (read_from, expected) in [(None, (5, 0)), (Some(ReadFrom::PreferReplica), (0, 5))] {
                let mut reader = connect_with(servers, protocol, read_from, false).await;
                reset_stats(servers);
                for _ in 0..5 {
                    run(&mut reader, RequestType::GraphRoQuery, &graph, COUNT_A)
                        .await
                        .unwrap();
                }
                assert_eq!(
                    calls_by_role(servers, "graph.RO_QUERY"),
                    expected,
                    "read_from {read_from:?}: (primary, replica) calls"
                );
                // A typed QUERY can write, so it stays on the primary.
                for _ in 0..5 {
                    run(&mut reader, RequestType::GraphQuery, &graph, COUNT_A)
                        .await
                        .unwrap();
                }
                assert_eq!(
                    calls_by_role(servers, "graph.QUERY"),
                    (5, 0),
                    "read_from {read_from:?}: GRAPH.QUERY (primary, replica) calls"
                );
            }
            delete(&mut writer, &graph).await;
        });
    }

    /// A read-only client accepts a typed RO_QUERY and rejects a typed QUERY
    /// before sending it, as for raw commands.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_typed_calls_on_a_read_only_client(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Standalone;
            let mut writer = connect(servers, protocol).await;
            let graph = graph_name("read-only");
            seed(&mut writer, &graph).await;

            let mut reader = connect_with(servers, protocol, None, true).await;
            run(&mut reader, RequestType::GraphRoQuery, &graph, COUNT_A)
                .await
                .unwrap();
            reset_stats(servers);
            let err = run(&mut reader, RequestType::GraphQuery, &graph, "CREATE (:A)")
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ReadOnly, "{err}");
            assert_eq!(calls_by_role(servers, "graph.QUERY"), (0, 0));
            delete(&mut writer, &graph).await;
        });
    }

    /// A typed call goes where its route says, like any command; a route to
    /// several nodes is refused before sending, since the nodes' replies would
    /// be merged into something that isn't a query reply. The client reads
    /// from replicas: otherwise its replica connections aren't `READONLY`, and
    /// a replica redirects the query to its primary, as for a raw command.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_typed_calls_follow_an_explicit_route(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Cluster;
            let mut client =
                connect_with(servers, protocol, Some(ReadFrom::PreferReplica), false).await;
            let graph = graph_name("route");
            seed(&mut client, &graph).await;

            let slot = redis::cluster_topology::get_slot(graph.as_bytes());
            let to_replica = RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(
                Route::new(slot, SlotAddr::ReplicaRequired),
            ));
            reset_stats(servers);
            for _ in 0..3 {
                let mut cmd = typed(RequestType::GraphRoQuery, &graph, COUNT_A);
                let reply = client
                    .send_command(&mut cmd, Some(to_replica.clone()))
                    .await
                    .unwrap();
                assert_eq!(rows(reply), one_integer(1));
            }
            assert_eq!(calls_by_role(servers, "graph.RO_QUERY"), (0, 3));

            // `send_graph_command` follows its route too: to the primary, which
            // read-from alone wouldn't pick.
            let count = GraphQuery::new(GraphQueryKind::RoQuery, graph.as_str(), COUNT_A).unwrap();
            let primary = SingleNodeRoutingInfo::SpecificNode(Route::new(slot, SlotAddr::Master));
            reset_stats(servers);
            for _ in 0..3 {
                let reply = client
                    .send_graph_command(&count, Some(primary.clone()))
                    .await
                    .unwrap();
                assert_eq!(reply.rows(), [vec![GraphValue::Integer(1)]]);
            }
            assert_eq!(calls_by_role(servers, "graph.RO_QUERY"), (3, 0));

            for multi in [
                RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None)),
                RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllNodes, None)),
            ] {
                let mut cmd = typed(RequestType::GraphRoQuery, &graph, "RETURN 1");
                let err = client
                    .send_command(&mut cmd, Some(multi.clone()))
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::ClientError, "{multi:?}");
            }
            assert_eq!(
                calls_by_role(servers, "graph.RO_QUERY"),
                (3, 0),
                "none sent"
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A typed call with the wrong arguments, or with a NUL byte in its graph
    /// name or query, fails with a `ClientError` and never reaches a server.
    /// FalkorDB cuts both at their first NUL, so `victim\0x` would otherwise
    /// run on, and here replace, graph `victim` (FalkorDB/FalkorDB#4138), and
    /// only the part of a query before its NUL would run.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_invalid_typed_calls_fail_before_sending(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let victim = graph_name("victim");
            // `seed` waits for a replica, so the replicated write is counted
            // before the reset, not after it.
            seed(&mut client, &victim).await;
            reset_stats(servers);

            let with_args = |request: RequestType, args: &[&[u8]]| {
                let mut cmd = request.get_command().unwrap();
                for arg in args {
                    cmd.arg(*arg);
                }
                cmd
            };
            let nul_name = format!("{victim}\0x");
            for request in [RequestType::GraphQuery, RequestType::GraphRoQuery] {
                for cmd in [
                    with_args(request, &[victim.as_bytes()]),
                    with_args(request, &[victim.as_bytes(), b"RETURN 1", b"TIMEOUT"]),
                    with_args(request, &[nul_name.as_bytes(), b"MATCH (n) DELETE n"]),
                    with_args(
                        request,
                        &[victim.as_bytes(), b"RETURN 1\0 MATCH (n) DELETE n"],
                    ),
                ] {
                    let err = send(&mut client, cmd).await.unwrap_err();
                    assert_eq!(err.kind(), ErrorKind::ClientError, "{request:?}: {err}");
                }
            }
            assert_eq!(calls_by_role(servers, "graph.QUERY"), (0, 0));
            assert_eq!(calls_by_role(servers, "graph.RO_QUERY"), (0, 0));

            let reply = run(&mut client, RequestType::GraphRoQuery, &victim, COUNT_A)
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1), "graph {victim} is untouched");
            delete(&mut client, &victim).await;
        });
    }

    /// A typed call can't be sent on a scoped connection, which skips the
    /// graph hook; nothing reaches the server. A raw `GRAPH.QUERY` still can.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_typed_call_is_refused_on_a_scoped_connection(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Standalone;
            let mut client = connect(servers, protocol).await;
            let mut connection = node(&addresses(servers)[0])
                .get_multiplexed_async_connection(redis::GlideConnectionOptions::default())
                .await
                .unwrap();
            let mut auth_generation = glide_core::client::AuthGeneration::NEVER;
            let graph = graph_name("scoped");
            reset_stats(servers);

            let index = index_call(
                RequestType::GraphCreateIndex,
                &[&graph, "RANGE", "NODE", "L", "p"],
            );
            let constraint = index_call(
                RequestType::GraphCreateConstraint,
                &[&graph, "MANDATORY", "NODE", "L", "p"],
            );
            for cmd in [
                typed(RequestType::GraphQuery, &graph, "RETURN 1"),
                index,
                constraint,
            ] {
                let err = client
                    .send_command_on_connection(&cmd, &mut connection, &mut auth_generation, false)
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
                assert!(err.to_string().contains("scoped connection"), "{err}");
            }
            assert_eq!(calls_by_role(servers, "graph.QUERY"), (0, 0));
            assert_eq!(calls_by_role(servers, "graph.CONSTRAINT"), (0, 0));

            client
                .send_command_on_connection(
                    &raw(&["GRAPH.QUERY", &graph, "RETURN 1"]),
                    &mut connection,
                    &mut auth_generation,
                    false,
                )
                .await
                .unwrap();
            assert_eq!(calls_by_role(servers, "graph.QUERY"), (1, 0));
            delete(&mut client, &graph).await;
        });
    }

    /// A raw `MULTI` the server rejects opens no transaction, so typed calls
    /// still work after it. A `MULTI` sent inside an open one is rejected too,
    /// but the first transaction stays open, and so does the refusal.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_rejected_multi_does_not_block_typed_calls(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(Servers::Standalone, protocol).await;
            let graph = graph_name("rejected-multi");
            let err = send(&mut client, raw(&["MULTI", "extra"]))
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("wrong number of arguments"),
                "{err}"
            );
            let reply = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1));

            assert_eq!(
                send(&mut client, raw(&["MULTI"])).await.unwrap(),
                Value::Okay
            );
            // Rejected ("not allowed inside a transaction"), with the first
            // transaction still open.
            send(&mut client, raw(&["MULTI"])).await.unwrap_err();
            let err = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap_err();
            assert_refused_in_open_multi(&err);
            assert_eq!(
                send(&mut client, raw(&["DISCARD"])).await.unwrap(),
                Value::Okay
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A `MULTI` the server rejects leaves no transaction tracked, so every
    /// later command sees none, not only typed calls: a non-atomic read-only
    /// batch after it still follows read-from, where a tracked transaction
    /// would pin it to the primary.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_batch_after_a_rejected_multi_follows_read_from(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Standalone;
            let mut client =
                connect_with(servers, protocol, Some(ReadFrom::PreferReplica), false).await;
            send(&mut client, raw(&["MULTI", "extra"]))
                .await
                .unwrap_err();
            reset_stats(servers);
            let mut batch = redis::pipe();
            batch.cmd("GET").arg("rejected-multi-batch");
            client
                .send_pipeline(&batch, None, true, None, Default::default())
                .await
                .unwrap();
            assert_eq!(
                calls_by_role(servers, "GET"),
                (0, 1),
                "(primary, replica) GET calls"
            );
        });
    }

    /// The client's transaction tracking can miss an open transaction: here a
    /// `DISCARD` the server rejects clears it although the transaction stays
    /// open. The server then answers the typed call `QUEUED`, and the call
    /// fails with an error that says so, not as a reply that didn't decode.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_typed_call_queued_in_an_untracked_transaction_is_reported(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(Servers::Standalone, protocol).await;
            let graph = graph_name("queued");
            assert_eq!(
                send(&mut client, raw(&["MULTI"])).await.unwrap(),
                Value::Okay
            );
            send(&mut client, raw(&["DISCARD", "extra"]))
                .await
                .unwrap_err();
            let err = run(&mut client, RequestType::GraphQuery, &graph, "CREATE (:A)")
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
            assert!(err.to_string().contains("queued the command"), "{err}");
            // The transaction was still open, and discarding it drops the query.
            assert_eq!(
                send(&mut client, raw(&["DISCARD"])).await.unwrap(),
                Value::Okay
            );
            let reply = run(&mut client, RequestType::GraphQuery, &graph, COUNT_A)
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(0));
            delete(&mut client, &graph).await;
        });
    }

    /// A standalone client sends a `MULTI` once whatever its routing says, so a
    /// rejected one routed to all nodes opens no transaction and leaves typed
    /// calls working.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_rejected_multi_routed_to_all_nodes_on_standalone_is_not_tracked(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(Servers::Standalone, protocol).await;
            let graph = graph_name("standalone-all-nodes-multi");
            let err = client
                .send_command(
                    &mut raw(&["MULTI", "extra"]),
                    Some(RoutingInfo::MultiNode((
                        MultipleNodeRoutingInfo::AllNodes,
                        None,
                    ))),
                )
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("wrong number of arguments"),
                "{err}"
            );
            let reply = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1));
            delete(&mut client, &graph).await;
        });
    }

    /// A `MULTI` sent to several nodes that comes back as an error keeps the
    /// transaction tracked: one node's error can hide another that accepted it.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_rejected_multi_node_multi_stays_tracked(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(Servers::Cluster, protocol).await;
            let graph = graph_name("multi-node");
            client
                .send_command(
                    &mut raw(&["MULTI", "extra"]),
                    Some(RoutingInfo::MultiNode((
                        MultipleNodeRoutingInfo::AllNodes,
                        None,
                    ))),
                )
                .await
                .unwrap_err();
            let err = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap_err();
            assert_refused_in_open_multi(&err);
            // The server had none open; a DISCARD clears the tracking.
            send(&mut client, raw(&["DISCARD"])).await.unwrap_err();
            let reply = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1));
            delete(&mut client, &graph).await;
        });
    }

    /// A typed call is refused while a raw `MULTI` is open: the server would
    /// only queue it, and `EXEC` would return its reply undecoded. Nothing is
    /// queued.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_typed_call_is_refused_inside_a_raw_multi(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(Servers::Standalone, protocol).await;
            let graph = graph_name("multi");
            assert_eq!(
                send(&mut client, raw(&["MULTI"])).await.unwrap(),
                Value::Okay
            );
            let err = run(&mut client, RequestType::GraphQuery, &graph, "CREATE (:A)")
                .await
                .unwrap_err();
            assert_refused_in_open_multi(&err);
            assert_eq!(
                send(&mut client, raw(&["EXEC"])).await.unwrap(),
                Value::Array(vec![]),
                "nothing was queued"
            );
            // Once the transaction is closed, typed calls work again.
            let reply = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap();
            assert_eq!(rows(reply), one_integer(1));
            delete(&mut client, &graph).await;
        });
    }

    /// A typed call has the client's request timeout, like any command.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_typed_call_times_out_like_any_command(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Standalone;
            let configuration = TestConfiguration {
                request_timeout: Some(300),
                ..configuration(servers, protocol)
            };
            let request = create_connection_request(&addresses(servers), &configuration);
            let mut client = Client::new(request.into(), None).await.unwrap();
            let graph = graph_name("timeout");
            let primary = &addresses(servers)[0];
            send_to(primary, &["CLIENT", "PAUSE", "2000", "ALL"]);
            let err = run(&mut client, RequestType::GraphQuery, &graph, "RETURN 1")
                .await
                .unwrap_err();
            send_to(primary, &["CLIENT", "UNPAUSE"]);
            assert!(err.is_timeout(), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// Builds the entity fixtures' graph, then runs every case raw (with
    /// `--compact SCHEMA_HASH 0`, so the reply carries every name) and typed,
    /// and checks the server still sends the fixture's reply and core still
    /// returns its tagged form (statistics aside).
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_entity_fixtures_match_the_server(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("entities");
            let fixtures = load(ENTITY_FIXTURES);
            for query in fixtures["setup"].as_array().unwrap() {
                send(
                    &mut client,
                    raw(&["GRAPH.QUERY", &graph, query.as_str().unwrap(), "--compact"]),
                )
                .await
                .unwrap();
            }
            for case in fixtures["cases"].as_array().unwrap() {
                let name = case["name"].as_str().unwrap();
                let query = case["query"].as_str().unwrap();
                let raw_reply = send(
                    &mut client,
                    raw(&[
                        "GRAPH.RO_QUERY",
                        &graph,
                        query,
                        "--compact",
                        "SCHEMA_HASH",
                        "0",
                    ]),
                )
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
                let raw_json = value_to_json(&raw_reply);
                // RESP3 sends the schema element as a map; the fixture holds
                // RESP2's flat array.
                let raw_json = match protocol {
                    ProtocolVersion::RESP3 => resp2_schema(raw_json),
                    _ => raw_json,
                };
                assert_eq!(
                    without_statistics_before_schema(&raw_json),
                    without_statistics_before_schema(&case["server_reply"]),
                    "{name}: the server's reply changed; recapture the fixture"
                );
                let tagged = run(&mut client, RequestType::GraphRoQuery, &graph, query)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(
                    without_statistics(&value_to_json(&tagged)),
                    without_statistics(&case["tagged"]),
                    "{name}: tagged form"
                );
            }
            delete(&mut client, &graph).await;
        });
    }

    /// A raw reply's last element, a RESP3 map, as RESP2's flat array.
    fn resp2_schema(mut raw: Json) -> Json {
        let parts = raw["array"].as_array_mut().unwrap();
        let last = parts.pop().unwrap();
        let flat: Vec<Json> = last["map"]
            .as_array()
            .expect("a RESP3 schema map")
            .iter()
            .flat_map(|pair| [pair[0].clone(), pair[1].clone()])
            .collect();
        parts.push(json!({ "array": flat }));
        raw
    }

    /// What a typed query's first column holds, one row each: a node's labels
    /// joined by `:`, or an edge's relationship type.
    async fn names(client: &mut Client, graph: &str, query: &str) -> Vec<String> {
        let query = GraphQuery::new(GraphQueryKind::Query, graph, query).unwrap();
        let reply = client.send_graph_command(&query, None).await.unwrap();
        reply
            .rows()
            .iter()
            .map(|row| match &row[0] {
                GraphValue::Node(node) => node.labels().join(":"),
                GraphValue::Edge(edge) => edge.relationship_type().to_string(),
                other => panic!("a node or an edge, got {other:?}"),
            })
            .collect()
    }

    /// A graph deleted and created again, out of the client's sight (raw
    /// commands, which don't touch its names), with names much like the old
    /// ones: the client sends the old names' hash, and the server sees they
    /// are stale. Each case is one way a weak hash could confuse the two.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_graph_recreated_with_similar_names_decodes_with_its_own(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("recreated");
            let nodes = "MATCH (n) RETURN n ORDER BY id(n)";
            for (old, new, query, want) in [
                // Label ID 0 named another way.
                ("CREATE (:Old)", "CREATE (:New)", nodes, vec!["New"]),
                // Two names, then the two joined.
                ("CREATE (:A), (:B)", "CREATE (:AB)", nodes, vec!["AB"]),
                // The same names in the other order.
                (
                    "CREATE (:A), (:B)",
                    "CREATE (:B), (:A)",
                    nodes,
                    vec!["B", "A"],
                ),
                // A prefix of the old names, which an older version of the
                // graph would also have.
                ("CREATE (:A), (:B)", "CREATE (:A)", nodes, vec!["A"]),
                // One name, moved from the labels to the relationship types.
                (
                    "CREATE (:X)",
                    "CREATE ()-[:X]->()",
                    "MATCH ()-[r]->() RETURN r",
                    vec!["X"],
                ),
            ] {
                send(&mut client, raw(&["GRAPH.QUERY", &graph, old]))
                    .await
                    .unwrap();
                // The client now holds the old names.
                names(&mut client, &graph, nodes).await;
                delete(&mut client, &graph).await;
                send(&mut client, raw(&["GRAPH.QUERY", &graph, new]))
                    .await
                    .unwrap();
                assert_eq!(
                    names(&mut client, &graph, query).await,
                    want,
                    "{old} then {new}"
                );
                delete(&mut client, &graph).await;
            }
        });
    }

    /// Queries that run while another client deletes the graph and creates
    /// it again, with the label `X` at ID 0 or 1 in turn, each decode with
    /// the names of the graph they ran on: every node read is an `X`.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_concurrent_queries_decode_with_the_names_of_the_graph_they_ran_on(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
    ) {
        block_on_all(async {
            let protocol = ProtocolVersion::RESP3;
            let mut writer = connect(servers, protocol).await;
            let reader = connect(servers, protocol).await;
            let graph = graph_name("concurrent");
            run(&mut writer, RequestType::GraphQuery, &graph, "CREATE (:X)")
                .await
                .unwrap();
            const ROUNDS: usize = 30;
            let readers: Vec<_> = (0..4)
                .map(|_| {
                    let mut reader = reader.clone();
                    let graph = graph.clone();
                    tokio::spawn(async move {
                        let mut read = 0;
                        for _ in 0..ROUNDS * 3 {
                            let query = GraphQuery::new(
                                GraphQueryKind::Query,
                                graph.as_str(),
                                "MATCH (n:X) RETURN n",
                            )
                            .unwrap();
                            // A query between a delete and a create reads an
                            // empty graph; any error is a failure.
                            let reply = reader.send_graph_command(&query, None).await.unwrap();
                            for row in reply.rows() {
                                match &row[0] {
                                    GraphValue::Node(node) => {
                                        assert_eq!(node.labels(), ["X"]);
                                        read += 1;
                                    }
                                    other => panic!("a node, got {other:?}"),
                                }
                            }
                        }
                        read
                    })
                })
                .collect();
            for round in 0..ROUNDS {
                delete(&mut writer, &graph).await;
                let create = if round % 2 == 0 {
                    "CREATE (:Y), (:X)"
                } else {
                    "CREATE (:X), (:Y)"
                };
                run(&mut writer, RequestType::GraphQuery, &graph, create)
                    .await
                    .unwrap();
            }
            let mut read = 0;
            for reader in readers {
                read += reader.await.unwrap();
            }
            assert!(read > 0, "no query read a node");
            delete(&mut writer, &graph).await;
        });
    }

    /// A typed index call, built as the bindings build it.
    fn index_call(request: RequestType, args: &[&str]) -> Cmd {
        let mut cmd = request.get_command().expect("a graph request type");
        for arg in args {
            cmd.arg(*arg);
        }
        cmd
    }

    /// `graph`'s range indexes, read with a typed query: each label or type
    /// with its range-indexed properties, sorted.
    async fn range_indexes(client: &mut Client, graph: &str) -> Vec<(String, Vec<String>)> {
        let query = GraphQuery::new(
            GraphQueryKind::Query,
            graph,
            "CALL db.indexes() YIELD label, types RETURN label, types",
        )
        .unwrap();
        let reply = client.send_graph_command(&query, None).await.unwrap();
        let text = |v: &GraphValue| match v {
            GraphValue::String(s) => s.as_str().to_string(),
            other => panic!("a string, got {other:?}"),
        };
        let mut indexes: Vec<(String, Vec<String>)> = reply
            .rows()
            .iter()
            .filter_map(|row| {
                let GraphValue::Map(types) = &row[1] else {
                    panic!("a map, got {:?}", row[1]);
                };
                let properties: Vec<String> = types
                    .entries()
                    .iter()
                    .filter(|(_, kinds)| {
                        matches!(kinds, GraphValue::List(k) if k.iter().any(|k| text(k) == "RANGE"))
                    })
                    .map(|(property, _)| property.clone())
                    .collect();
                (!properties.is_empty()).then(|| (text(&row[0]), properties))
            })
            .collect();
        indexes.sort();
        indexes
    }

    fn indexed(label: &str, properties: &[&str]) -> (String, Vec<String>) {
        (
            label.to_string(),
            properties.iter().map(|p| p.to_string()).collect(),
        )
    }

    /// Creates `graph`, with no indexes.
    async fn create_graph(client: &mut Client, graph: &str) {
        run(client, RequestType::GraphQuery, graph, "RETURN 1")
            .await
            .unwrap();
    }

    /// Range indexes on a node label and a relationship type, with names that
    /// need backticks, are created and dropped through the bindings' path.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_bindings_range_indexes_are_created_and_dropped(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("bindings-index");
            let on_node = &[graph.as_str(), "RANGE", "NODE", "My Label", "a b", "c"][..];
            let on_edge = &[graph.as_str(), "RANGE", "EDGE", "KNOWS", "since"][..];
            for args in [on_node, on_edge] {
                let reply = send(&mut client, index_call(RequestType::GraphCreateIndex, args))
                    .await
                    .unwrap();
                assert_eq!(reply, Value::Okay);
            }
            assert_eq!(
                range_indexes(&mut client, &graph).await,
                [
                    indexed("KNOWS", &["since"]),
                    indexed("My Label", &["a b", "c"])
                ]
            );
            for args in [on_node, on_edge] {
                let reply = send(&mut client, index_call(RequestType::GraphDropIndex, args))
                    .await
                    .unwrap();
                assert_eq!(reply, Value::Okay);
            }
            assert_eq!(range_indexes(&mut client, &graph).await, []);
            delete(&mut client, &graph).await;
        });
    }

    /// The same through the Rust path, whose replies count the indexes.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_rust_range_indexes_are_created_and_dropped(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("rust-index");
            let on_node = Index::range(
                Entity::Node(Label::new("My Label").unwrap()),
                [PropKey::new("a b").unwrap(), PropKey::new("c").unwrap()],
            )
            .unwrap();
            let on_edge = Index::range(
                Entity::Edge(RelType::new("KNOWS").unwrap()),
                [PropKey::new("since").unwrap()],
            )
            .unwrap();
            for (index, count) in [(&on_node, 2), (&on_edge, 1)] {
                let query = index.create_query(graph.as_str()).unwrap();
                let reply = client.send_graph_command(&query, None).await.unwrap();
                assert_eq!(reply.statistics().indices_created(), count);
            }
            assert_eq!(
                range_indexes(&mut client, &graph).await,
                [
                    indexed("KNOWS", &["since"]),
                    indexed("My Label", &["a b", "c"])
                ]
            );
            for (index, count) in [(&on_node, 2), (&on_edge, 1)] {
                let query = index.drop_query(graph.as_str()).unwrap();
                let reply = client.send_graph_command(&query, None).await.unwrap();
                assert_eq!(reply.statistics().indices_deleted(), count);
            }
            assert_eq!(range_indexes(&mut client, &graph).await, []);
            delete(&mut client, &graph).await;
        });
    }

    /// Creating an index that exists returns FalkorDB's error unchanged.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_duplicate_range_index_create_fails(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("duplicate-index");
            let index = [graph.as_str(), "RANGE", "NODE", "L", "a"];
            send(
                &mut client,
                index_call(RequestType::GraphCreateIndex, &index),
            )
            .await
            .unwrap();
            let err = send(
                &mut client,
                index_call(RequestType::GraphCreateIndex, &index),
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("already indexed"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// Dropping an index that doesn't exist returns FalkorDB's error
    /// unchanged.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_dropping_a_missing_range_index_fails(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("missing-index");
            create_graph(&mut client, &graph).await;
            let missing = [graph.as_str(), "RANGE", "NODE", "L", "b"];
            let err = send(
                &mut client,
                index_call(RequestType::GraphDropIndex, &missing),
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("no such index"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// A multi-property create with one property already indexed creates
    /// none of the others.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_multi_property_create_with_one_existing_creates_none(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("create-none");
            let a = [graph.as_str(), "RANGE", "NODE", "L", "a"];
            send(&mut client, index_call(RequestType::GraphCreateIndex, &a))
                .await
                .unwrap();
            let both = [graph.as_str(), "RANGE", "NODE", "L", "b", "a"];
            let err = send(
                &mut client,
                index_call(RequestType::GraphCreateIndex, &both),
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert_eq!(
                range_indexes(&mut client, &graph).await,
                [indexed("L", &["a"])]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A multi-property drop with one property not indexed drops none of the
    /// others.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_multi_property_drop_with_one_missing_drops_none(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("drop-none");
            let a = [graph.as_str(), "RANGE", "NODE", "L", "a"];
            send(&mut client, index_call(RequestType::GraphCreateIndex, &a))
                .await
                .unwrap();
            let both = [graph.as_str(), "RANGE", "NODE", "L", "a", "b"];
            let err = send(&mut client, index_call(RequestType::GraphDropIndex, &both))
                .await
                .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert_eq!(
                range_indexes(&mut client, &graph).await,
                [indexed("L", &["a"])]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// The bindings' listing as text: each index's kind, entity, name and
    /// properties, the tokens a drop takes back; sorted.
    fn listed(reply: Value) -> Vec<Vec<String>> {
        let text = |v: &Value| match v {
            Value::BulkString(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("a string, got {other:?}"),
        };
        let Value::Array(parts) = reply else {
            panic!("a listing, got {reply:?}");
        };
        assert_eq!(parts[0], Value::Int(GRAPH_REPLY_FORMAT_VERSION));
        let Value::Array(entries) = &parts[1] else {
            panic!("entries, got {:?}", parts[1]);
        };
        let mut indexes: Vec<Vec<String>> = entries
            .iter()
            .map(|entry| {
                let Value::Array(fields) = entry else {
                    panic!("an entry, got {entry:?}");
                };
                assert_eq!(fields.len(), 8, "{fields:?}");
                let Value::Array(properties) = &fields[3] else {
                    panic!("properties, got {:?}", fields[3]);
                };
                let mut tokens: Vec<String> = fields[..3].iter().map(text).collect();
                tokens.extend(properties.iter().map(text));
                tokens
            })
            .collect();
        indexes.sort();
        indexes
    }

    async fn list_tokens(client: &mut Client, graph: &str) -> Vec<Vec<String>> {
        listed(
            send(client, index_call(RequestType::GraphListIndices, &[graph]))
                .await
                .unwrap(),
        )
    }

    fn tokens(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    /// Drops an index through the bindings, passing its listed tokens back.
    async fn drop_listed(
        client: &mut Client,
        graph: &str,
        listed: &[String],
    ) -> RedisResult<Value> {
        let mut args = vec![graph];
        args.extend(listed.iter().map(String::as_str));
        send(client, index_call(RequestType::GraphDropIndex, &args)).await
    }

    async fn create_range(
        client: &mut Client,
        graph: &str,
        entity: &str,
        name: &str,
        properties: &[&str],
    ) {
        let mut args = vec![graph, "RANGE", entity, name];
        args.extend(properties);
        send(client, index_call(RequestType::GraphCreateIndex, &args))
            .await
            .unwrap();
    }

    fn range(on: Entity, properties: &[&str]) -> Index {
        Index::range(on, properties.iter().map(|p| PropKey::new(*p).unwrap())).unwrap()
    }

    async fn rust_list(client: &mut Client, graph: &str) -> Vec<glide_core::graph::GraphIndex> {
        let query = glide_core::graph::list_indices_query(graph).unwrap();
        glide_core::graph::list_indices(client.send_graph_command(&query, None).await.unwrap())
            .unwrap()
    }

    /// As `test_listing_index_fixtures_match_the_server`, for constraints.
    /// Each `setup` entry is a command with its arguments, `<graph>` standing
    /// for the graph name. FalkorDB checks a new constraint against the data in the
    /// background, so the test lists until none is under construction.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_listing_constraint_fixtures_match_the_server(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        let bless = std::env::var_os("GRAPH_FIXTURES_BLESS").is_some()
            && servers == Servers::Standalone
            && protocol == ProtocolVersion::RESP2;
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let mut fixtures = load(LISTING_CONSTRAINT_FIXTURES);
            let setup = fixtures["setup"].as_array().unwrap().clone();
            for case in fixtures["cases"].as_array_mut().unwrap() {
                let name = case["name"].as_str().unwrap().to_string();
                let graph = graph_name("constraint-listing");
                for command in &setup {
                    let args: Vec<&str> = command
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|a| match a.as_str().unwrap() {
                            "<graph>" => graph.as_str(),
                            arg => arg,
                        })
                        .collect();
                    send(&mut client, raw(&args)).await.unwrap();
                }
                let mut listing = Value::Nil;
                for _ in 0..50 {
                    listing = send(
                        &mut client,
                        index_call(RequestType::GraphListConstraints, &[&graph]),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                    if !value_to_json(&listing)
                        .to_string()
                        .contains("UNDER_CONSTRUCTION")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let raw_reply = send(
                    &mut client,
                    raw(&[
                        case["command"].as_str().unwrap(),
                        &graph,
                        case["query"].as_str().unwrap(),
                        "--compact",
                        "SCHEMA_HASH",
                        "0",
                    ]),
                )
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
                let raw_json = match protocol {
                    ProtocolVersion::RESP3 => resp2_schema(value_to_json(&raw_reply)),
                    _ => value_to_json(&raw_reply),
                };
                delete(&mut client, &graph).await;
                if bless {
                    case["server_reply"] = raw_json;
                    case["listing"] = value_to_json(&listing);
                    continue;
                }
                assert_eq!(
                    without_statistics_before_schema(&raw_json),
                    without_statistics_before_schema(&case["server_reply"]),
                    "{name}: the server's reply changed; recapture the fixture"
                );
                assert_eq!(
                    value_to_json(&listing),
                    case["listing"],
                    "{name}: listing form"
                );
            }
            if bless {
                std::fs::write(LISTING_CONSTRAINT_FIXTURES, fixtures_text(&fixtures))
                    .expect("write the fixture");
            }
        });
    }

    /// Builds each listing fixture's graph, then lists its indexes raw (with
    /// `--compact SCHEMA_HASH 0`, as the typed call sends them) and typed,
    /// once no index is still being built, and checks the server still sends
    /// the fixture's reply (statistics aside) and core still returns its
    /// listing form. With
    /// `GRAPH_FIXTURES_BLESS=1`, the standalone RESP2 run writes both into
    /// the fixture instead.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_listing_index_fixtures_match_the_server(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        let bless = std::env::var_os("GRAPH_FIXTURES_BLESS").is_some()
            && servers == Servers::Standalone
            && protocol == ProtocolVersion::RESP2;
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let mut fixtures = load(LISTING_INDEX_FIXTURES);
            let setup = fixtures["setup"].as_array().unwrap().clone();
            for case in fixtures["cases"].as_array_mut().unwrap() {
                let name = case["name"].as_str().unwrap().to_string();
                let graph = graph_name("listing");
                for query in &setup {
                    send(
                        &mut client,
                        raw(&["GRAPH.QUERY", &graph, query.as_str().unwrap(), "--compact"]),
                    )
                    .await
                    .unwrap();
                }
                // FalkorDB builds an index after the create returns: list
                // until none is under construction.
                let mut listing = Value::Nil;
                for _ in 0..50 {
                    listing = send(
                        &mut client,
                        index_call(RequestType::GraphListIndices, &[&graph]),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                    if !value_to_json(&listing)
                        .to_string()
                        .contains("UNDER_CONSTRUCTION")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let raw_reply = send(
                    &mut client,
                    raw(&[
                        case["command"].as_str().unwrap(),
                        &graph,
                        case["query"].as_str().unwrap(),
                        "--compact",
                        "SCHEMA_HASH",
                        "0",
                    ]),
                )
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
                let raw_json = match protocol {
                    ProtocolVersion::RESP3 => resp2_schema(value_to_json(&raw_reply)),
                    _ => value_to_json(&raw_reply),
                };
                delete(&mut client, &graph).await;
                if bless {
                    case["server_reply"] = raw_json;
                    case["listing"] = value_to_json(&listing);
                    continue;
                }
                assert_eq!(
                    without_statistics_before_schema(&raw_json),
                    without_statistics_before_schema(&case["server_reply"]),
                    "{name}: the server's reply changed; recapture the fixture"
                );
                assert_eq!(
                    value_to_json(&listing),
                    case["listing"],
                    "{name}: listing form"
                );
            }
            if bless {
                std::fs::write(LISTING_INDEX_FIXTURES, fixtures_text(&fixtures))
                    .expect("write the fixture");
            }
        });
    }

    /// Range indexes on a node label and a relationship type, with names that
    /// need backticks, are listed on both paths.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_range_indexes_are_listed_on_both_paths(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list");
            create_range(&mut client, &graph, "NODE", "My Label", &["a b", "c"]).await;
            create_range(&mut client, &graph, "EDGE", "KNOWS", &["since"]).await;
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                [
                    tokens(&["RANGE", "EDGE", "KNOWS", "since"]),
                    tokens(&["RANGE", "NODE", "My Label", "a b", "c"]),
                ]
            );
            let mut indexes: Vec<String> = rust_list(&mut client, &graph)
                .await
                .into_iter()
                .map(|listed| format!("{:?}", listed.index))
                .collect();
            indexes.sort();
            let mut expected = vec![
                format!(
                    "{:?}",
                    range(Entity::Edge(RelType::new("KNOWS").unwrap()), &["since"])
                ),
                format!(
                    "{:?}",
                    range(Entity::Node(Label::new("My Label").unwrap()), &["a b", "c"])
                ),
            ];
            expected.sort();
            assert_eq!(indexes, expected);
            delete(&mut client, &graph).await;
        });
    }

    /// A listed range index drops as listed: its tokens through the bindings,
    /// the listed value through the Rust path.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_listed_range_index_drops_as_listed(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-drop");
            create_range(&mut client, &graph, "NODE", "My Label", &["a b", "c"]).await;
            create_range(&mut client, &graph, "EDGE", "KNOWS", &["since"]).await;
            for listed in list_tokens(&mut client, &graph).await {
                assert_eq!(
                    drop_listed(&mut client, &graph, &listed).await.unwrap(),
                    Value::Okay
                );
            }
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                Vec::<Vec<String>>::new()
            );

            create_range(&mut client, &graph, "NODE", "My Label", &["a b", "c"]).await;
            create_range(&mut client, &graph, "EDGE", "KNOWS", &["since"]).await;
            for listed in rust_list(&mut client, &graph).await {
                let query = listed.index.drop_query(graph.as_str()).unwrap();
                client.send_graph_command(&query, None).await.unwrap();
            }
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                Vec::<Vec<String>>::new()
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A full-text index lists as unsupported; dropping it is refused before
    /// sending on both paths, so it stays.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_listed_fulltext_index_is_refused_on_drop_and_stays(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-fulltext");
            for query in [
                "CREATE FULLTEXT INDEX FOR (d:Doc) ON (d.text)",
                "CREATE FULLTEXT INDEX FOR ()-[r:REVIEWED]-() ON (r.text)",
            ] {
                run(&mut client, RequestType::GraphQuery, &graph, query)
                    .await
                    .unwrap();
            }
            // A relationship type lists as EDGE, as for a range index.
            let fulltext = [
                tokens(&["FULLTEXT", "EDGE", "REVIEWED", "text"]),
                tokens(&["FULLTEXT", "NODE", "Doc", "text"]),
            ];
            assert_eq!(list_tokens(&mut client, &graph).await, fulltext);
            for listed in &fulltext {
                let err = drop_listed(&mut client, &graph, listed).await.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
                assert!(
                    err.to_string().contains("indexes of kind FULLTEXT can't"),
                    "{err}"
                );
            }
            for listed in rust_list(&mut client, &graph).await {
                let err = listed.index.drop_query(graph.as_str()).unwrap_err();
                assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
            }
            assert_eq!(list_tokens(&mut client, &graph).await, fulltext);
            delete(&mut client, &graph).await;
        });
    }

    /// Listing a graph that doesn't exist returns the server's error, and,
    /// unlike `GRAPH.QUERY`, leaves no empty graph behind.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_listing_a_missing_graph_fails_without_creating_it(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-missing");
            let err = send(
                &mut client,
                index_call(RequestType::GraphListIndices, &[&graph]),
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("empty key"), "{err}");
            let exists = send(&mut client, raw(&["EXISTS", &graph])).await.unwrap();
            assert_eq!(exists, Value::Int(0));
        });
    }

    /// Range indexes created one property at a time list as one index, which
    /// drops as listed.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_range_index_built_in_two_creates_drops_as_listed(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-two");
            create_range(&mut client, &graph, "NODE", "L", &["a"]).await;
            create_range(&mut client, &graph, "NODE", "L", &["b"]).await;
            let listing = list_tokens(&mut client, &graph).await;
            assert_eq!(listing, [tokens(&["RANGE", "NODE", "L", "a", "b"])]);
            assert_eq!(
                drop_listed(&mut client, &graph, &listing[0]).await.unwrap(),
                Value::Okay
            );
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                Vec::<Vec<String>>::new()
            );
            delete(&mut client, &graph).await;
        });
    }

    /// Dropping a range index leaves a full-text index on the same property.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_dropping_a_range_index_keeps_a_fulltext_index_on_the_same_property(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-both");
            create_range(&mut client, &graph, "NODE", "L", &["p"]).await;
            run(
                &mut client,
                RequestType::GraphQuery,
                &graph,
                "CREATE FULLTEXT INDEX FOR (n:L) ON (n.p)",
            )
            .await
            .unwrap();
            let range = tokens(&["RANGE", "NODE", "L", "p"]);
            let fulltext = tokens(&["FULLTEXT", "NODE", "L", "p"]);
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                [fulltext.clone(), range.clone()]
            );
            drop_listed(&mut client, &graph, &range).await.unwrap();
            assert_eq!(list_tokens(&mut client, &graph).await, [fulltext]);
            delete(&mut client, &graph).await;
        });
    }

    /// FalkorDB accepts an index on the empty property name, which the client
    /// can't write: the listing still lists it, and dropping it is refused
    /// before sending.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_an_index_on_the_empty_property_name_is_listed_and_refused_on_drop(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("list-empty-name");
            create_range(&mut client, &graph, "NODE", "Other", &["a"]).await;
            run(
                &mut client,
                RequestType::GraphQuery,
                &graph,
                "CREATE INDEX FOR (n:L) ON (n.``)",
            )
            .await
            .unwrap();
            let empty = tokens(&["RANGE", "NODE", "L", ""]);
            let other = tokens(&["RANGE", "NODE", "Other", "a"]);
            assert_eq!(
                list_tokens(&mut client, &graph).await,
                [empty.clone(), other]
            );
            let err = drop_listed(&mut client, &graph, &empty).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
            assert!(err.to_string().contains("a name can't be empty"), "{err}");
            for listed in rust_list(&mut client, &graph).await {
                let Index::Range(range) = &listed.index else {
                    panic!("{listed:?}");
                };
                let result = listed.index.drop_query(graph.as_str());
                if range.properties()[0].as_str().is_empty() {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::ClientError);
                } else {
                    client
                        .send_graph_command(&result.unwrap(), None)
                        .await
                        .unwrap();
                }
            }
            assert_eq!(list_tokens(&mut client, &graph).await, [empty]);
            delete(&mut client, &graph).await;
        });
    }

    /// The bindings' listing is a `GRAPH.RO_QUERY`, so it follows the
    /// read-from setting.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_typed_list_indices_follows_read_from(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut writer = connect(servers, protocol).await;
            let graph = graph_name("list-read-from");
            seed(&mut writer, &graph).await;
            for (read_from, expected) in [(None, (5, 0)), (Some(ReadFrom::PreferReplica), (0, 5))] {
                let mut reader = connect_with(servers, protocol, read_from, false).await;
                reset_stats(servers);
                for _ in 0..5 {
                    send(
                        &mut reader,
                        index_call(RequestType::GraphListIndices, &[&graph]),
                    )
                    .await
                    .unwrap();
                }
                assert_eq!(
                    calls_by_role(servers, "graph.RO_QUERY"),
                    expected,
                    "read_from {read_from:?}: (primary, replica) calls"
                );
            }
            delete(&mut writer, &graph).await;
        });
    }

    /// `graph`'s constraints, read with a typed query: each one's kind,
    /// entity type, label or type and properties, sorted.
    async fn constraints(client: &mut Client, graph: &str) -> Vec<Vec<String>> {
        let query = GraphQuery::new(
            GraphQueryKind::Query,
            graph,
            "CALL db.constraints() YIELD type, entitytype, label, properties \
             RETURN type, entitytype, label, properties",
        )
        .unwrap();
        let reply = client.send_graph_command(&query, None).await.unwrap();
        let text = |v: &GraphValue| match v {
            GraphValue::String(s) => s.as_str().to_string(),
            other => panic!("a string, got {other:?}"),
        };
        let mut listed: Vec<Vec<String>> = reply
            .rows()
            .iter()
            .map(|row| {
                let mut fields: Vec<String> = row[..3].iter().map(text).collect();
                let GraphValue::List(properties) = &row[3] else {
                    panic!("a list, got {:?}", row[3]);
                };
                fields.extend(properties.iter().map(text));
                fields
            })
            .collect();
        listed.sort();
        listed
    }

    fn texts(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    /// Sends a bindings' constraint call: `graph`, then `tokens`.
    async fn constraint(
        client: &mut Client,
        request: RequestType,
        graph: &str,
        tokens: &[&str],
    ) -> RedisResult<Value> {
        let mut args = vec![graph];
        args.extend(tokens);
        send(client, index_call(request, &args)).await
    }

    fn pending() -> Value {
        Value::BulkString(b"PENDING".to_vec().into())
    }

    fn person_email() -> Constraint {
        Constraint::unique(
            Entity::Node(Label::new("Person").unwrap()),
            [PropKey::new("email").unwrap()],
        )
        .unwrap()
    }

    fn knows_since() -> Constraint {
        Constraint::mandatory(
            Entity::Edge(RelType::new("KNOWS").unwrap()),
            [PropKey::new("since").unwrap()],
        )
        .unwrap()
    }

    /// Which way a test sends a constraint call.
    #[derive(Clone, Copy, Debug)]
    enum Path {
        Bindings,
        Rust,
    }

    /// `KIND NODE|EDGE name property…` as a Rust constraint.
    fn from_tokens(tokens: &[&str]) -> Constraint {
        let name = tokens[2].to_string();
        let on = match tokens[1] {
            "NODE" => Entity::Node(Label::new(name).unwrap()),
            _ => Entity::Edge(RelType::new(name).unwrap()),
        };
        let properties = tokens[3..].iter().map(|p| PropKey::new(*p).unwrap());
        match tokens[0] {
            "UNIQUE" => Constraint::unique(on, properties),
            _ => Constraint::mandatory(on, properties),
        }
        .unwrap()
    }

    /// Creates a constraint on `path`, checking it returns `PENDING`.
    async fn create_on(path: Path, client: &mut Client, graph: &str, tokens: &[&str]) {
        match path {
            Path::Bindings => {
                let reply = constraint(client, RequestType::GraphCreateConstraint, graph, tokens);
                assert_eq!(reply.await.unwrap(), pending());
            }
            Path::Rust => {
                let constraint = from_tokens(tokens);
                let status = client.send_graph_create_constraint(graph, &constraint, None);
                assert_eq!(status.await.unwrap(), ConstraintStatus::Pending);
            }
        }
    }

    async fn drop_on(path: Path, client: &mut Client, graph: &str, tokens: &[&str]) {
        match path {
            Path::Bindings => {
                let reply = constraint(client, RequestType::GraphDropConstraint, graph, tokens);
                assert_eq!(reply.await.unwrap(), Value::Okay);
            }
            Path::Rust => {
                let constraint = from_tokens(tokens);
                let dropped = client.send_graph_drop_constraint(graph, &constraint, None);
                dropped.await.unwrap();
            }
        }
    }

    /// A unique constraint after its range index, and a mandatory one on two
    /// properties of a relationship type, are created, each returning
    /// `PENDING`.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_constraints_are_created_pending(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
        #[values(Path::Bindings, Path::Rust)] path: Path,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint");
            create_range(&mut client, &graph, "NODE", "Person", &["email"]).await;
            for tokens in [
                &["UNIQUE", "NODE", "Person", "email"][..],
                &["MANDATORY", "EDGE", "KNOWS", "since", "weight"],
            ] {
                create_on(path, &mut client, &graph, tokens).await;
            }
            assert_eq!(
                constraints(&mut client, &graph).await,
                [
                    texts(&["MANDATORY", "RELATIONSHIP", "KNOWS", "since", "weight"]),
                    texts(&["UNIQUE", "NODE", "Person", "email"]),
                ]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A unique constraint on a relationship type is created after a range
    /// index on the same property.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_unique_constraint_on_a_relationship_type_is_created(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-edge");
            create_range(&mut client, &graph, "EDGE", "KNOWS", &["since"]).await;
            let tokens = ["UNIQUE", "EDGE", "KNOWS", "since"];
            let created = constraint(
                &mut client,
                RequestType::GraphCreateConstraint,
                &graph,
                &tokens,
            );
            assert_eq!(created.await.unwrap(), pending());
            assert_eq!(
                constraints(&mut client, &graph).await,
                [texts(&["UNIQUE", "RELATIONSHIP", "KNOWS", "since"])]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A dropped constraint is gone, and can be created again.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_constraints_are_dropped(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
        #[values(Path::Bindings, Path::Rust)] path: Path,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-drop");
            let tokens = ["MANDATORY", "EDGE", "KNOWS", "since"];
            create_on(path, &mut client, &graph, &tokens).await;
            drop_on(path, &mut client, &graph, &tokens).await;
            assert_eq!(
                constraints(&mut client, &graph).await,
                Vec::<Vec<String>>::new()
            );
            create_on(path, &mut client, &graph, &tokens).await;
            delete(&mut client, &graph).await;
        });
    }

    /// Create and drop follow an explicit route on both paths: sent to a
    /// replica, which redirects them to the primary.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_constraint_calls_follow_an_explicit_route(
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let servers = Servers::Cluster;
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-route");
            create_graph(&mut client, &graph).await;
            let slot = redis::cluster_topology::get_slot(graph.as_bytes());
            let to_replica =
                SingleNodeRoutingInfo::SpecificNode(Route::new(slot, SlotAddr::ReplicaRequired));
            reset_stats(servers);
            let constraint = knows_since();
            client
                .send_graph_create_constraint(graph.as_str(), &constraint, Some(to_replica.clone()))
                .await
                .unwrap();
            client
                .send_graph_drop_constraint(graph.as_str(), &constraint, Some(to_replica.clone()))
                .await
                .unwrap();
            for request in [
                RequestType::GraphCreateConstraint,
                RequestType::GraphDropConstraint,
            ] {
                let mut args = vec![graph.as_str()];
                args.extend(["MANDATORY", "EDGE", "KNOWS", "since"]);
                let route = RoutingInfo::SingleNode(to_replica.clone());
                let mut cmd = index_call(request, &args);
                client.send_command(&mut cmd, Some(route)).await.unwrap();
            }
            assert_eq!(calls_by_role(servers, "graph.CONSTRAINT"), (4, 4));
            delete(&mut client, &graph).await;
        });
    }

    /// A unique constraint without a range index on its properties returns
    /// FalkorDB's error unchanged; GLIDE doesn't create the index.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_unique_constraint_without_its_range_index_fails(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-no-index");
            create_graph(&mut client, &graph).await;
            let err = client
                .send_graph_create_constraint(graph.as_str(), &person_email(), None)
                .await
                .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(
                err.to_string().contains("supporting exact-match index"),
                "{err}"
            );
            assert_eq!(range_indexes(&mut client, &graph).await, []);
            delete(&mut client, &graph).await;
        });
    }

    /// While a unique constraint uses a range index, dropping the index fails
    /// with FalkorDB's error and drops nothing.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_range_index_used_by_a_unique_constraint_cannot_be_dropped(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-index");
            create_range(&mut client, &graph, "NODE", "Person", &["email"]).await;
            client
                .send_graph_create_constraint(graph.as_str(), &person_email(), None)
                .await
                .unwrap();
            let index = [graph.as_str(), "RANGE", "NODE", "Person", "email"];
            let err = send(&mut client, index_call(RequestType::GraphDropIndex, &index))
                .await
                .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("supports constraint"), "{err}");
            assert_eq!(
                range_indexes(&mut client, &graph).await,
                [indexed("Person", &["email"])]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// Creating a constraint that exists returns FalkorDB's error unchanged.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_duplicate_constraint_create_fails(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-duplicate");
            let tokens = ["MANDATORY", "NODE", "L", "a"];
            constraint(
                &mut client,
                RequestType::GraphCreateConstraint,
                &graph,
                &tokens,
            )
            .await
            .unwrap();
            let err = constraint(
                &mut client,
                RequestType::GraphCreateConstraint,
                &graph,
                &tokens,
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("already exists"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// Dropping a constraint that doesn't exist returns FalkorDB's error
    /// unchanged.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_dropping_a_missing_constraint_fails(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-missing");
            create_graph(&mut client, &graph).await;
            let err = client
                .send_graph_drop_constraint(graph.as_str(), &knows_since(), None)
                .await
                .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("no such constraint"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// On a graph that doesn't exist, a drop fails and creates nothing, and a
    /// create creates the graph.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_constraint_calls_on_a_missing_graph(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-no-graph");
            let tokens = ["MANDATORY", "NODE", "L", "a"];
            let err = constraint(
                &mut client,
                RequestType::GraphDropConstraint,
                &graph,
                &tokens,
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains("no such constraint"), "{err}");
            let exists = || raw(&["EXISTS", graph.as_str()]);
            assert_eq!(send(&mut client, exists()).await.unwrap(), Value::Int(0));
            constraint(
                &mut client,
                RequestType::GraphCreateConstraint,
                &graph,
                &tokens,
            )
            .await
            .unwrap();
            assert_eq!(send(&mut client, exists()).await.unwrap(), Value::Int(1));
            delete(&mut client, &graph).await;
        });
    }

    /// A name that isn't an ASCII identifier, which indexes accept, returns
    /// FalkorDB's error for a constraint: the client doesn't check it.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_constraint_on_a_name_that_is_not_an_identifier_is_the_servers_error(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-name");
            create_graph(&mut client, &graph).await;
            let tokens = ["MANDATORY", "NODE", "My Label", "a"];
            let err = constraint(
                &mut client,
                RequestType::GraphCreateConstraint,
                &graph,
                &tokens,
            )
            .await
            .unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("is invalid"), "{err}");
            delete(&mut client, &graph).await;
        });
    }

    /// A constraint call with wrong tokens fails with a `ClientError` and
    /// never reaches a server.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_invalid_constraint_tokens_fail_before_sending(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-tokens");
            reset_stats(servers);
            for tokens in [
                &["UNIQUE", "RELATIONSHIP", "R", "p"][..],
                &["mandatory", "NODE", "L", "p"],
            ] {
                for request in [
                    RequestType::GraphCreateConstraint,
                    RequestType::GraphDropConstraint,
                ] {
                    let err = constraint(&mut client, request, &graph, tokens)
                        .await
                        .unwrap_err();
                    assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
                }
            }
            assert_eq!(calls_by_role(servers, "graph.CONSTRAINT"), (0, 0));
        });
    }

    /// A constraint call on a graph name with a NUL byte fails with a
    /// `ClientError` on both paths and never reaches a server, which would
    /// cut the name there and create that graph.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_constraint_on_a_graph_name_with_a_nul_byte_fails_before_sending(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-nul");
            let nul_name = format!("{graph}\0x");
            reset_stats(servers);
            let tokens = ["MANDATORY", "NODE", "L", "p"];
            let errors = [
                constraint(
                    &mut client,
                    RequestType::GraphCreateConstraint,
                    &nul_name,
                    &tokens,
                )
                .await
                .unwrap_err(),
                client
                    .send_graph_create_constraint(nul_name.as_str(), &knows_since(), None)
                    .await
                    .unwrap_err(),
            ];
            for err in errors {
                assert_eq!(err.kind(), ErrorKind::ClientError, "{err}");
            }
            assert_eq!(calls_by_role(servers, "graph.CONSTRAINT"), (0, 0));
            let exists = send(&mut client, raw(&["EXISTS", &graph])).await.unwrap();
            assert_eq!(exists, Value::Int(0));
        });
    }

    /// `graph`'s constraints listed on `path`: each one's drop tokens, then
    /// its status word; sorted.
    async fn listed_on(path: Path, client: &mut Client, graph: &str) -> Vec<Vec<String>> {
        let text = |v: &Value| match v {
            Value::BulkString(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("a string, got {other:?}"),
        };
        let mut listed: Vec<Vec<String>> = match path {
            Path::Bindings => {
                let call = index_call(RequestType::GraphListConstraints, &[graph]);
                let Value::Array(parts) = send(client, call).await.unwrap() else {
                    panic!("a listing");
                };
                assert_eq!(parts[0], Value::Int(GRAPH_REPLY_FORMAT_VERSION));
                let Value::Array(entries) = &parts[1] else {
                    panic!("entries, got {:?}", parts[1]);
                };
                entries
                    .iter()
                    .map(|entry| {
                        let Value::Array(fields) = entry else {
                            panic!("an entry, got {entry:?}");
                        };
                        let Value::Array(properties) = &fields[3] else {
                            panic!("properties, got {:?}", fields[3]);
                        };
                        let mut tokens: Vec<String> = fields[..3].iter().map(text).collect();
                        tokens.extend(properties.iter().map(text));
                        tokens.push(text(&fields[4]));
                        tokens
                    })
                    .collect()
            }
            Path::Rust => {
                let query = list_constraints_query(graph).unwrap();
                let reply = client.send_graph_command(&query, None).await.unwrap();
                list_constraints(reply)
                    .unwrap()
                    .into_iter()
                    .map(|listed| {
                        let (kind, covered) = match &listed.constraint {
                            Constraint::Unique(c) => ("UNIQUE", c),
                            Constraint::Mandatory(c) => ("MANDATORY", c),
                            other => panic!("{other:?}"),
                        };
                        let (entity, name) = match covered.on() {
                            Entity::Node(label) => ("NODE", label.as_str()),
                            Entity::Edge(rel_type) => ("EDGE", rel_type.as_str()),
                        };
                        let mut tokens = texts(&[kind, entity, name]);
                        tokens.extend(covered.properties().iter().map(|p| p.as_str().into()));
                        tokens.push(
                            match listed.status {
                                ConstraintStatus::Operational => "OPERATIONAL",
                                ConstraintStatus::Failed => "FAILED",
                                ConstraintStatus::UnderConstruction => "UNDER_CONSTRUCTION",
                                ref other => panic!("{other:?}"),
                            }
                            .into(),
                        );
                        tokens
                    })
                    .collect()
            }
        };
        listed.sort();
        listed
    }

    /// The listing once FalkorDB has checked every constraint's data.
    async fn settled_on(path: Path, client: &mut Client, graph: &str) -> Vec<Vec<String>> {
        for _ in 0..100 {
            let listing = listed_on(path, client, graph).await;
            if listing
                .iter()
                .all(|c| c.last().unwrap() != "UNDER_CONSTRUCTION")
            {
                return listing;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("constraints still building on {graph}");
    }

    /// Created constraints are listed operational, with their drop tokens.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_constraints_are_listed_operational(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
        #[values(Path::Bindings, Path::Rust)] path: Path,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-list");
            create_range(&mut client, &graph, "NODE", "Person", &["email"]).await;
            let unique = ["UNIQUE", "NODE", "Person", "email"];
            let mandatory = ["MANDATORY", "EDGE", "KNOWS", "since", "weight"];
            for tokens in [&unique[..], &mandatory] {
                create_on(Path::Bindings, &mut client, &graph, tokens).await;
            }
            assert_eq!(
                settled_on(path, &mut client, &graph).await,
                [
                    texts(&[
                        "MANDATORY",
                        "EDGE",
                        "KNOWS",
                        "since",
                        "weight",
                        "OPERATIONAL"
                    ]),
                    texts(&["UNIQUE", "NODE", "Person", "email", "OPERATIONAL"]),
                ]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// Listed constraints drop as listed: their tokens through the bindings,
    /// the listed values through the Rust path.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_listed_constraints_drop_as_listed(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
        #[values(Path::Bindings, Path::Rust)] path: Path,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-list-drop");
            create_range(&mut client, &graph, "NODE", "Person", &["email"]).await;
            for tokens in [
                &["UNIQUE", "NODE", "Person", "email"][..],
                &["MANDATORY", "EDGE", "KNOWS", "since"],
            ] {
                create_on(Path::Bindings, &mut client, &graph, tokens).await;
            }
            match path {
                Path::Bindings => {
                    for mut listed in settled_on(path, &mut client, &graph).await {
                        listed.pop();
                        let tokens: Vec<&str> = listed.iter().map(String::as_str).collect();
                        drop_on(path, &mut client, &graph, &tokens).await;
                    }
                }
                Path::Rust => {
                    let query = list_constraints_query(graph.as_str()).unwrap();
                    let reply = client.send_graph_command(&query, None).await.unwrap();
                    for listed in list_constraints(reply).unwrap() {
                        let dropped = client.send_graph_drop_constraint(
                            graph.as_str(),
                            &listed.constraint,
                            None,
                        );
                        dropped.await.unwrap();
                    }
                }
            }
            assert_eq!(
                constraints(&mut client, &graph).await,
                Vec::<Vec<String>>::new()
            );
            delete(&mut client, &graph).await;
        });
    }

    /// A mandatory constraint that the existing data breaks lists as failed.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_a_constraint_the_data_breaks_lists_as_failed(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-failed");
            let seeded = run(
                &mut client,
                RequestType::GraphQuery,
                &graph,
                "CREATE (:L {a: 1}), (:L)",
            );
            seeded.await.unwrap();
            let tokens = ["MANDATORY", "NODE", "L", "a"];
            create_on(Path::Bindings, &mut client, &graph, &tokens).await;
            assert_eq!(
                settled_on(Path::Bindings, &mut client, &graph).await,
                [texts(&["MANDATORY", "NODE", "L", "a", "FAILED"])]
            );
            delete(&mut client, &graph).await;
        });
    }

    /// Listing the constraints of a graph that doesn't exist returns the
    /// server's error and leaves no empty graph behind.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_listing_the_constraints_of_a_missing_graph_fails_without_creating_it(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut client = connect(servers, protocol).await;
            let graph = graph_name("constraint-list-missing");
            let call = index_call(RequestType::GraphListConstraints, &[&graph]);
            let err = send(&mut client, call).await.unwrap_err();
            assert!(err.is_server_reply(), "{err}");
            assert!(err.to_string().contains("empty key"), "{err}");
            let exists = send(&mut client, raw(&["EXISTS", &graph])).await.unwrap();
            assert_eq!(exists, Value::Int(0));
        });
    }

    /// The bindings' constraint listing is a `GRAPH.RO_QUERY`, so it follows
    /// the read-from setting.
    #[rstest]
    #[ignore = "needs FalkorDB servers: run utils/start-falkordb-docker.sh, then source its endpoints file"]
    #[serial_test::serial]
    #[timeout(TEST_TIMEOUT)]
    fn test_typed_list_constraints_follows_read_from(
        #[values(Servers::Standalone, Servers::Cluster)] servers: Servers,
        #[values(ProtocolVersion::RESP2, ProtocolVersion::RESP3)] protocol: ProtocolVersion,
    ) {
        block_on_all(async {
            let mut writer = connect(servers, protocol).await;
            let graph = graph_name("constraint-read-from");
            seed(&mut writer, &graph).await;
            for (read_from, expected) in [(None, (5, 0)), (Some(ReadFrom::PreferReplica), (0, 5))] {
                let mut reader = connect_with(servers, protocol, read_from, false).await;
                reset_stats(servers);
                for _ in 0..5 {
                    let call = index_call(RequestType::GraphListConstraints, &[&graph]);
                    send(&mut reader, call).await.unwrap();
                }
                assert_eq!(
                    calls_by_role(servers, "graph.RO_QUERY"),
                    expected,
                    "read_from {read_from:?}: (primary, replica) calls"
                );
            }
            delete(&mut writer, &graph).await;
        });
    }
}

/// The graph hook gives the bindings a listing's shaped form, not the
/// query's tagged form. A mock server stands in for FalkorDB.
#[test]
fn a_typed_index_listing_returns_the_listing_form_to_the_bindings() {
    use glide_core::client::Client;
    use glide_core::request_type::RequestType;
    use std::collections::HashMap;
    use utilities::mocks::{Mock, ServerMock};
    use utilities::*;
    let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
    let cell = |tag: i64, v: Value| Value::Array(vec![Value::Int(tag), v]);
    let header = ["label", "types", "entitytype", "status", "info"]
        .iter()
        .map(|c| Value::Array(vec![Value::Int(1), bulk(c)]))
        .collect();
    let row = Value::Array(vec![
        cell(2, bulk("L")),
        cell(
            10,
            Value::Array(vec![
                bulk("p"),
                cell(6, Value::Array(vec![cell(2, bulk("RANGE"))])),
            ]),
        ),
        cell(2, bulk("NODE")),
        cell(2, bulk("OPERATIONAL")),
        cell(10, Value::Array(vec![])),
    ]);
    // The header, the rows and the statistics, then the schema element a
    // typed query that sent `SCHEMA_HASH` gets.
    let mut reply = b"*4\r\n".to_vec();
    for part in [
        Value::Array(header),
        Value::Array(vec![row]),
        Value::Array(vec![]),
    ] {
        encode_value(&part, &mut reply).unwrap();
    }
    let reply = String::from_utf8(reply).unwrap() + &hash_only(0);
    let scripts = HashMap::from([("GRAPH.RO_QUERY".to_string(), vec![reply])]);
    let responses = HashMap::from([(
        "*2\r\n$4\r\nINFO\r\n$11\r\nREPLICATION\r\n".to_string(),
        Value::BulkString(b"role:master\r\nconnected_slaves:0\r\n".to_vec().into()),
    )]);
    let mock = ServerMock::new_with_command_scripts(responses, scripts);
    block_on_all(async {
        let request = create_connection_request(&mock.get_addresses(), &Default::default());
        let mut client = Client::new(request.into(), None).await.unwrap();
        let mut cmd = RequestType::GraphListIndices.get_command().unwrap();
        cmd.arg("g");
        let listing = client.send_command(&mut cmd, None).await.unwrap();
        assert_eq!(
            listing,
            Value::Array(vec![
                Value::Int(GRAPH_REPLY_FORMAT_VERSION),
                Value::Array(vec![Value::Array(vec![
                    bulk("RANGE"),
                    bulk("NODE"),
                    bulk("L"),
                    Value::Array(vec![bulk("p")]),
                    bulk("OPERATIONAL"),
                    Value::Nil,
                    Value::Nil,
                    cell(10, Value::Map(vec![])),
                ])]),
            ])
        );
    });
}

/// The RESP3 schema element with the hash alone, as FalkorDB ends the reply
/// to a typed query whose `SCHEMA_HASH` matched (or that names nothing).
fn hash_only(hash: i64) -> String {
    format!("%1\r\n$4\r\nhash\r\n:{hash}\r\n")
}

/// The schema cache, against a mock server that checks the exact command:
/// which `SCHEMA_HASH` each query sends, and which names its reply decodes
/// with. No FalkorDB needed.
#[cfg(test)]
mod schema_cache {
    use super::utilities::mocks::{Mock, ServerMock};
    use super::utilities::*;
    use super::*;
    use glide_core::client::Client;
    use redis::ErrorKind;
    use std::collections::HashMap;

    const QUERY: &str = "MATCH (n) RETURN n";

    /// The handshake replies a standalone primary gives.
    fn primary() -> ServerMock {
        let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
        let mut responses = HashMap::new();
        responses.insert("*1\r\n$4\r\nPING\r\n".to_string(), bulk("PONG"));
        responses.insert(
            "*2\r\n$4\r\nINFO\r\n$11\r\nREPLICATION\r\n".to_string(),
            bulk("role:master\r\n"),
        );
        responses.insert(
            "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n".to_string(),
            Value::Map(vec![
                (bulk("proto"), Value::Int(3)),
                (bulk("role"), bulk("master")),
            ]),
        );
        ServerMock::new(responses)
    }

    async fn client(mock: &ServerMock) -> Client {
        let request = create_connection_request(
            &mock.get_addresses(),
            &TestConfiguration {
                request_timeout: Some(1_000),
                ..Default::default()
            },
        );
        Client::new(request.into(), None)
            .await
            .expect("connect to the mock")
    }

    fn bulk(s: &str) -> String {
        format!("${}\r\n{s}\r\n", s.len())
    }
    fn int(i: i64) -> String {
        format!(":{i}\r\n")
    }
    fn array(items: &[String]) -> String {
        format!("*{}\r\n{}", items.len(), items.concat())
    }

    /// A compact reply with one column `n` holding a node with label ID
    /// `label` and no properties, then `schema`.
    fn node_reply(label: i64, schema: String) -> String {
        let header = array(&[array(&[int(1), bulk("n")])]);
        let node = array(&[int(8), array(&[int(0), array(&[int(label)]), array(&[])])]);
        let rows = array(&[array(&[node])]);
        let stats = array(&[bulk("Cached execution: 0")]);
        array(&[header, rows, stats, schema])
    }

    /// The RESP3 schema element with every name.
    fn names(hash: i64, labels: &[&str]) -> String {
        let labels: Vec<String> = labels.iter().map(|l| bulk(l)).collect();
        format!(
            "%4\r\n{}{}{}{}{}{}{}{}",
            bulk("hash"),
            int(hash),
            bulk("labels"),
            array(&labels),
            bulk("relationshipTypes"),
            array(&[]),
            bulk("propertyKeys"),
            array(&[]),
        )
    }

    /// The command a typed query on `graph` sends with `hash`.
    fn sent(graph: &str, hash: i64) -> redis::Cmd {
        let mut cmd = redis::cmd("GRAPH.QUERY");
        cmd.arg(graph)
            .arg(QUERY)
            .arg("--compact")
            .arg("SCHEMA_HASH")
            .arg(hash);
        cmd
    }

    async fn label_of_the_node(client: &mut Client, graph: &str) -> redis::RedisResult<String> {
        let query = GraphQuery::new(GraphQueryKind::Query, graph, QUERY).unwrap();
        let reply = client.send_graph_command(&query, None).await?;
        match &reply.rows()[0][0] {
            GraphValue::Node(node) => Ok(node.labels().concat()),
            other => panic!("a node, got {other:?}"),
        }
    }

    #[test]
    fn a_query_sends_the_hash_of_the_names_its_graph_last_replied_with() {
        let mock = primary();
        // The mock fails a query that doesn't send exactly these, in order.
        // 1. Nothing held: hash 0; the reply names label 0 `A`.
        mock.add_response(&sent("g", 0), node_reply(0, names(11, &["A"])));
        // 2. Hash 11 sent and confirmed: label 0 is still `A`.
        mock.add_response(&sent("g", 11), node_reply(0, hash_only(11)));
        // 3. The graph changed: new names, label 1 is now `A`.
        mock.add_response(&sent("g", 11), node_reply(1, names(22, &["B", "A"])));
        // 4. The new hash is sent; label 0 is `B` now.
        mock.add_response(&sent("g", 22), node_reply(0, hash_only(22)));
        // 5. Another graph has its own entry: nothing held.
        mock.add_response(&sent("h", 0), node_reply(0, names(33, &["C"])));
        // 6. A server answering with a hash it didn't send names for fails
        //    the call and leaves the entry alone...
        mock.add_response(&sent("g", 22), node_reply(0, hash_only(44)));
        // 7. ...which the next query sends again.
        mock.add_response(&sent("g", 22), node_reply(0, hash_only(22)));
        // 8. A reply with older names (a lagging replica) replaces the entry,
        //    and decodes with its own names.
        mock.add_response(&sent("g", 22), node_reply(0, names(11, &["A"])));
        mock.add_response(&sent("g", 11), node_reply(0, hash_only(11)));
        block_on_all(async {
            let mut client = client(&mock).await;
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "B");
            assert_eq!(label_of_the_node(&mut client, "h").await.unwrap(), "C");
            let err = label_of_the_node(&mut client, "g").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TypeError, "{err}");
            assert!(err.to_string().contains("without names"), "{err}");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "B");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
        });
    }

    #[test]
    fn each_database_has_its_own_entry() {
        let mock = primary();
        let select = |db: &str| {
            let mut cmd = redis::cmd("SELECT");
            cmd.arg(db);
            cmd
        };
        mock.add_response(&sent("g", 0), node_reply(0, names(11, &["A"])));
        mock.add_response(&select("1"), "+OK\r\n".to_string());
        // Database 1 holds nothing for `g` yet.
        mock.add_response(&sent("g", 0), node_reply(0, names(22, &["B"])));
        mock.add_response(&select("0"), "+OK\r\n".to_string());
        mock.add_response(&sent("g", 11), node_reply(0, hash_only(11)));
        block_on_all(async {
            let mut client = client(&mock).await;
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            client.send_command(&mut select("1"), None).await.unwrap();
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "B");
            client.send_command(&mut select("0"), None).await.unwrap();
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
        });
    }

    #[test]
    fn clones_of_a_client_share_its_names() {
        let mock = primary();
        mock.add_response(&sent("g", 0), node_reply(0, names(11, &["A"])));
        mock.add_response(&sent("g", 11), node_reply(0, hash_only(11)));
        block_on_all(async {
            let mut client = client(&mock).await;
            let mut clone = client.clone();
            assert_eq!(label_of_the_node(&mut client, "g").await.unwrap(), "A");
            assert_eq!(label_of_the_node(&mut clone, "g").await.unwrap(), "A");
        });
    }

    /// A server older than FalkorDB 6.2.0 ignores `SCHEMA_HASH` and sends no
    /// schema element: the call fails, saying so, even for plain values.
    #[test]
    fn a_reply_without_the_schema_element_fails_as_an_old_server() {
        let mock = primary();
        let header = array(&[array(&[int(1), bulk("n")])]);
        let rows = array(&[array(&[array(&[int(3), int(1)])])]);
        let stats = array(&[bulk("Cached execution: 0")]);
        mock.add_response(&sent("g", 0), array(&[header, rows, stats]));
        block_on_all(async {
            let mut client = client(&mock).await;
            let query = GraphQuery::new(GraphQueryKind::Query, "g", QUERY).unwrap();
            let err = client.send_graph_command(&query, None).await.unwrap_err();
            let text = err.to_string();
            assert!(
                text.contains(
                    "server does not support SCHEMA_HASH; FalkorDB 6.2.0 or later is required"
                ),
                "{text}"
            );
            assert!(text.contains("ran on the server"), "{text}");
        });
    }

    /// A raw `GRAPH.QUERY` (a custom command) goes out as written, with no
    /// `SCHEMA_HASH`, returns the raw reply, and leaves the cache alone.
    #[test]
    fn a_raw_graph_query_sends_no_hash_and_keeps_its_reply() {
        let mock = primary();
        let mut raw = redis::cmd("GRAPH.QUERY");
        raw.arg("g").arg(QUERY).arg("--compact");
        let raw_reply = node_reply(0, names(11, &["A"]));
        mock.add_response(&raw, raw_reply.clone());
        mock.add_response(&sent("g", 0), node_reply(0, names(11, &["A"])));
        block_on_all(async {
            let mut client = client(&mock).await;
            let got = client.send_command(&mut raw.clone(), None).await.unwrap();
            assert_eq!(got, redis::parse_redis_value(raw_reply.as_bytes()).unwrap());
            // The raw reply's names weren't cached: the typed query sends 0.
            let query = GraphQuery::new(GraphQueryKind::Query, "g", QUERY).unwrap();
            client.send_graph_command(&query, None).await.unwrap();
        });
    }

    #[test]
    fn the_bindings_path_sends_the_hash_too() {
        let mock = primary();
        mock.add_response(&sent("g", 0), node_reply(0, names(11, &["A"])));
        mock.add_response(&sent("g", 11), node_reply(0, hash_only(11)));
        block_on_all(async {
            let mut client = client(&mock).await;
            for _ in 0..2 {
                let mut cmd = glide_core::request_type::RequestType::GraphQuery
                    .get_command()
                    .unwrap();
                cmd.arg("g").arg(QUERY);
                let tagged = client.send_command(&mut cmd, None).await.unwrap();
                let rows = value_to_json(&tagged)["array"][2].clone();
                assert_eq!(rows["array"][0]["array"][0]["array"][0], json!({"int": 8}));
                assert_eq!(
                    rows["array"][0]["array"][0]["array"][1]["array"][1],
                    json!({"array": [{"bulk": "A"}]})
                );
            }
        });
    }
}

/// The graph hook gives the bindings an index call's shaped reply, not the
/// query's tagged form. A mock server stands in for FalkorDB, so this runs
/// everywhere.
#[test]
fn a_typed_index_create_returns_ok_to_the_bindings() {
    use glide_core::client::Client;
    use glide_core::request_type::RequestType;
    use std::collections::HashMap;
    use utilities::mocks::{Mock, ServerMock};
    use utilities::*;
    // The reply to a typed query that sent `SCHEMA_HASH`: the statistics,
    // then the schema element.
    let mut stats = Vec::new();
    encode_value(
        &Value::Array(vec![Value::BulkString(
            b"Indices created: 1".to_vec().into(),
        )]),
        &mut stats,
    )
    .unwrap();
    let reply = format!(
        "*2\r\n{}{}",
        String::from_utf8(stats).unwrap(),
        hash_only(0)
    );
    let scripts = HashMap::from([("GRAPH.QUERY".to_string(), vec![reply])]);
    let responses = HashMap::from([(
        "*2\r\n$4\r\nINFO\r\n$11\r\nREPLICATION\r\n".to_string(),
        Value::BulkString(b"role:master\r\nconnected_slaves:0\r\n".to_vec().into()),
    )]);
    let mock = ServerMock::new_with_command_scripts(responses, scripts);
    block_on_all(async {
        let request = create_connection_request(&mock.get_addresses(), &Default::default());
        let mut client = Client::new(request.into(), None).await.unwrap();
        let mut cmd = RequestType::GraphCreateIndex.get_command().unwrap();
        for arg in ["g", "RANGE", "NODE", "L", "p"] {
            cmd.arg(arg);
        }
        assert_eq!(
            client.send_command(&mut cmd, None).await.unwrap(),
            Value::Okay
        );
    });
}

/// A client on a mock FalkorDB that answers each `GRAPH.CONSTRAINT` with the
/// next of `replies`, raw RESP.
fn constraint_mock(replies: &[&str]) -> utilities::mocks::ServerMock {
    use std::collections::HashMap;
    let scripts = HashMap::from([(
        "GRAPH.CONSTRAINT".to_string(),
        replies.iter().map(|r| r.to_string()).collect(),
    )]);
    let responses = HashMap::from([(
        "*2\r\n$4\r\nINFO\r\n$11\r\nREPLICATION\r\n".to_string(),
        Value::BulkString(b"role:master\r\nconnected_slaves:0\r\n".to_vec().into()),
    )]);
    utilities::mocks::ServerMock::new_with_command_scripts(responses, scripts)
}

fn constraint_cmd(request: glide_core::request_type::RequestType) -> redis::Cmd {
    let mut cmd = request.get_command().unwrap();
    for arg in ["g", "MANDATORY", "NODE", "L", "p"] {
        cmd.arg(arg);
    }
    cmd
}

/// The graph hook gives the bindings a create's status word, not the raw
/// reply. A mock server stands in for FalkorDB.
#[test]
fn a_typed_constraint_create_returns_the_status_word_to_the_bindings() {
    use glide_core::client::Client;
    use glide_core::request_type::RequestType;
    use utilities::mocks::Mock;
    use utilities::*;
    let mock = constraint_mock(&["+PENDING\r\n"]);
    block_on_all(async {
        let request = create_connection_request(&mock.get_addresses(), &Default::default());
        let mut client = Client::new(request.into(), None).await.unwrap();
        let mut cmd = constraint_cmd(RequestType::GraphCreateConstraint);
        assert_eq!(
            client.send_command(&mut cmd, None).await.unwrap(),
            Value::BulkString(b"PENDING".to_vec().into())
        );
    });
}

/// A `QUEUED` reply to a create or drop, from a transaction the client
/// didn't track, is reported on both paths rather than read as a status.
#[test]
fn a_queued_constraint_call_is_reported() {
    use glide_core::client::Client;
    use glide_core::request_type::RequestType;
    use utilities::mocks::Mock;
    use utilities::*;
    let mock = constraint_mock(&["+QUEUED\r\n"; 4]);
    block_on_all(async {
        let request = create_connection_request(&mock.get_addresses(), &Default::default());
        let mut client = Client::new(request.into(), None).await.unwrap();
        let constraint = Constraint::mandatory(
            Entity::Node(Label::new("L").unwrap()),
            [PropKey::new("p").unwrap()],
        )
        .unwrap();
        let mut create = constraint_cmd(RequestType::GraphCreateConstraint);
        let mut drop = constraint_cmd(RequestType::GraphDropConstraint);
        let errors = [
            client.send_command(&mut create, None).await.unwrap_err(),
            client.send_command(&mut drop, None).await.unwrap_err(),
            client
                .send_graph_create_constraint("g", &constraint, None)
                .await
                .unwrap_err(),
            client
                .send_graph_drop_constraint("g", &constraint, None)
                .await
                .unwrap_err(),
        ];
        for err in errors {
            assert_eq!(err.kind(), redis::ErrorKind::ClientError, "{err}");
            assert!(err.to_string().contains("queued"), "{err}");
        }
    });
}

/// The graph hook gives the bindings a constraint listing's shaped form, not
/// the query's tagged form. A mock server stands in for FalkorDB.
#[test]
fn a_typed_constraint_listing_returns_the_listing_form_to_the_bindings() {
    use glide_core::client::Client;
    use glide_core::request_type::RequestType;
    use std::collections::HashMap;
    use utilities::mocks::{Mock, ServerMock};
    use utilities::*;
    let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec().into());
    let cell = |tag: i64, v: Value| Value::Array(vec![Value::Int(tag), v]);
    let header = ["type", "label", "properties", "entitytype", "status"]
        .iter()
        .map(|c| Value::Array(vec![Value::Int(1), bulk(c)]))
        .collect();
    let row = Value::Array(vec![
        cell(2, bulk("MANDATORY")),
        cell(2, bulk("KNOWS")),
        cell(6, Value::Array(vec![cell(2, bulk("since"))])),
        cell(2, bulk("RELATIONSHIP")),
        cell(2, bulk("OPERATIONAL")),
    ]);
    // The header, the rows and the statistics, then the schema element a
    // typed query that sent `SCHEMA_HASH` gets.
    let mut reply = b"*4\r\n".to_vec();
    for part in [
        Value::Array(header),
        Value::Array(vec![row]),
        Value::Array(vec![]),
    ] {
        encode_value(&part, &mut reply).unwrap();
    }
    let reply = String::from_utf8(reply).unwrap() + &hash_only(0);
    let scripts = HashMap::from([("GRAPH.RO_QUERY".to_string(), vec![reply])]);
    let responses = HashMap::from([(
        "*2\r\n$4\r\nINFO\r\n$11\r\nREPLICATION\r\n".to_string(),
        Value::BulkString(b"role:master\r\nconnected_slaves:0\r\n".to_vec().into()),
    )]);
    let mock = ServerMock::new_with_command_scripts(responses, scripts);
    block_on_all(async {
        let request = create_connection_request(&mock.get_addresses(), &Default::default());
        let mut client = Client::new(request.into(), None).await.unwrap();
        let mut cmd = RequestType::GraphListConstraints.get_command().unwrap();
        cmd.arg("g");
        assert_eq!(
            client.send_command(&mut cmd, None).await.unwrap(),
            Value::Array(vec![
                Value::Int(GRAPH_REPLY_FORMAT_VERSION),
                Value::Array(vec![Value::Array(vec![
                    bulk("MANDATORY"),
                    bulk("EDGE"),
                    bulk("KNOWS"),
                    Value::Array(vec![bulk("since")]),
                    bulk("OPERATIONAL"),
                ])]),
            ])
        );
    });
}
