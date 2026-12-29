// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! The names a graph reply's nodes and edges refer to by ID, and the
//! per-client cache of them.
//!
//! A compact reply names labels, relationship types and property keys by ID,
//! an index into the graph's lists of names. Every typed query sends
//! `SCHEMA_HASH <h>`, the hash of the names the client holds for the graph
//! (0 for none). The server appends a schema element to the reply: the hash
//! alone when `h` is its current hash, otherwise its hash and all three
//! lists. So the server checks the client's names on every query, and the
//! cache is never trusted on its own. (FalkorDB 6.4's hash tells apart
//! names in another order, names joined, and one name in another list: the
//! server tests pin those.)
//!
//! Each query captures the cache's entry for its graph when it is sent, and
//! its reply decodes with the names the reply carries or, when it carries
//! only the hash it was sent, with that captured entry. A query never reads
//! names another query stored meanwhile, so concurrent queries, a graph
//! deleted and created again, and a replica that lags its primary all decode
//! with the names of the server that answered.
//!
//! A reply's names replace the entry only while it still holds the hash
//! that query sent (see [`SchemaCache::offer`]), so a reply that crossed a
//! newer one doesn't move the entry back. A lagging replica and its primary
//! still replace each other's entry until the replica catches up, which costs
//! a reply with names, never a wrong name. A reply offers its names once its
//! rows are decoded, also when a row fails only because this client can't
//! decode it (a point, say), so the cache doesn't keep a stale entry. Another
//! query may replace the entry while a large reply decodes; the offer then
//! finds a hash other than the one its query sent and changes nothing. The
//! FalkorDB Rust client (falkordb-rs) caches names by the same rules.
//!
//! An entry holds every name of its graph, so the cache's size follows the
//! graphs' schemas: 256 graphs of a few hundred names each take well under
//! a megabyte.

use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, Mutex};

use lru::LruCache;
use redis::Value;

use super::decode::{expected, is_text, text};
use super::error::{GraphError, GraphResult};

/// How many graph names a client keeps names for; the least recently used is
/// dropped beyond that. One graph name used in several databases counts once.
pub(crate) const SCHEMA_CACHE_CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// A graph's names, as one reply's schema element gave them. An ID is an
/// index into its list.
#[derive(Debug, Default, PartialEq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct SchemaNames {
    hash: i64,
    labels: Vec<String>,
    relationship_types: Vec<String>,
    property_keys: Vec<String>,
}

/// The names of a graph without any, which a hash-0 reply decodes with.
static EMPTY: LazyLock<Arc<SchemaNames>> = LazyLock::new(Default::default);

/// Which list of names an ID indexes, for lookups and their errors.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum NameKind {
    Label,
    RelationshipType,
    PropertyKey,
}

impl NameKind {
    fn describe(self) -> &'static str {
        match self {
            NameKind::Label => "label",
            NameKind::RelationshipType => "relationship type",
            NameKind::PropertyKey => "property key",
        }
    }
}

impl SchemaNames {
    /// The hash the names were sent with, which the next query sends back.
    pub(crate) fn hash(&self) -> i64 {
        self.hash
    }

    /// The name with `id` in `kind`'s list. An ID past the list is an error:
    /// the names came with this reply, or the server confirmed them by hash,
    /// so a missing one is the server's mistake, never a stale cache.
    pub(crate) fn name(&self, kind: NameKind, id: i64) -> Result<&str, String> {
        let list = match kind {
            NameKind::Label => &self.labels,
            NameKind::RelationshipType => &self.relationship_types,
            NameKind::PropertyKey => &self.property_keys,
        };
        usize::try_from(id)
            .ok()
            .and_then(|i| list.get(i))
            .map(String::as_str)
            .ok_or_else(|| {
                format!(
                    "{kind} ID {id} is not among the graph's {} {kind} names",
                    list.len(),
                    kind = kind.describe(),
                )
            })
    }

    #[cfg(test)]
    pub(crate) fn for_tests(
        hash: i64,
        labels: &[&str],
        relationship_types: &[&str],
        property_keys: &[&str],
    ) -> Self {
        let own = |list: &[&str]| list.iter().map(|s| s.to_string()).collect();
        SchemaNames {
            hash,
            labels: own(labels),
            relationship_types: own(relationship_types),
            property_keys: own(property_keys),
        }
    }
}

/// A reply's schema element.
#[derive(Debug, PartialEq)]
pub(crate) enum ReplySchema {
    /// The server's hash only: the hash the query sent is current, or 0 for
    /// a graph without names.
    Hash(i64),
    /// The server's hash and every name.
    Names(SchemaNames),
}

/// Removes and parses the schema element, the reply's last element when the
/// query sent `SCHEMA_HASH`: a map with a `hash` key under RESP3, a flat
/// `[key, value, …]` array under RESP2, which FalkorDB starts with `hash` and
/// its integer. Keys it doesn't know are skipped. Returns `None`, leaving
/// `parts` as it was, when the last element isn't one: a reply from a server
/// that ignores `SCHEMA_HASH`, or to a query sent without it, whose
/// statistics are an array of `name: value` lines. The detection and the
/// rules below are falkordb-rs's (`graph_schema/schema_hash.rs`), as are
/// most of the tests.
pub(crate) fn take_schema_element(parts: &mut Vec<Value>) -> GraphResult<Option<ReplySchema>> {
    let pairs: Vec<(Value, Value)> = match parts.last() {
        Some(Value::Map(pairs)) if pairs.iter().any(|(key, _)| is_text(key, b"hash")) => {
            match parts.pop() {
                Some(Value::Map(pairs)) => pairs,
                _ => unreachable!("the last element is a map"),
            }
        }
        Some(Value::Array(flat))
            if flat.len() % 2 == 0
                && matches!(flat.as_slice(), [key, Value::Int(_), ..] if is_text(key, b"hash")) =>
        {
            let Some(Value::Array(flat)) = parts.pop() else {
                unreachable!("the last element is an array")
            };
            let mut flat = flat.into_iter();
            std::iter::from_fn(|| Some((flat.next()?, flat.next()?))).collect()
        }
        _ => return Ok(None),
    };
    let mut hash = None;
    let mut lists: [Option<Vec<String>>; 3] = [None, None, None];
    for (key, value) in pairs {
        if let Value::ServerError(err) = value {
            return Err(err.into());
        }
        let slot = if is_text(&key, b"hash") {
            hash = Some(match value {
                Value::Int(h) => h,
                other => {
                    return Err(schema_error(format!(
                        "hash: {}",
                        expected("an integer", &other)
                    )));
                }
            });
            continue;
        } else if is_text(&key, b"labels") {
            0
        } else if is_text(&key, b"relationshipTypes") {
            1
        } else if is_text(&key, b"propertyKeys") {
            2
        } else {
            continue;
        };
        lists[slot] = Some(names(value)?);
    }
    // The detection above found the `hash` key, so this can't fail; an error
    // rather than a panic, should that change.
    let hash = hash.ok_or_else(|| schema_error("no hash".to_string()))?;
    Ok(Some(match lists {
        [None, None, None] => ReplySchema::Hash(hash),
        [Some(labels), Some(relationship_types), Some(property_keys)] => {
            ReplySchema::Names(SchemaNames {
                hash,
                labels,
                relationship_types,
                property_keys,
            })
        }
        _ => return Err(schema_error("some lists of names but not all".to_string())),
    }))
}

/// The names a reply decodes with, from its schema element and the entry
/// the query captured when it was sent (`sent`, whose hash it sent; none
/// means it sent 0). The second value is the names to store in the cache:
/// the ones the reply carried, or none for a graph that has no names any
/// more.
///
/// A hash alone is the sent entry's when it equals the sent hash, and no
/// names when it is 0. Any other hash alone is an error: the server says
/// the client's names are stale but didn't send new ones.
pub(crate) fn resolve_names(
    element: ReplySchema,
    sent: Option<&Arc<SchemaNames>>,
) -> GraphResult<(Arc<SchemaNames>, Option<Arc<SchemaNames>>)> {
    match element {
        ReplySchema::Names(names) => {
            let names = Arc::new(names);
            Ok((names.clone(), Some(names)))
        }
        ReplySchema::Hash(hash) => match sent {
            Some(sent) if sent.hash == hash => Ok((sent.clone(), None)),
            // Replaces an entry the graph no longer matches, so the next
            // query sends 0 rather than the stale hash.
            Some(_) if hash == 0 => Ok((EMPTY.clone(), Some(EMPTY.clone()))),
            None if hash == 0 => Ok((EMPTY.clone(), None)),
            _ => Err(schema_error(
                "the server's hash differs from the one sent, without names".to_string(),
            )),
        },
    }
}

fn schema_error(detail: String) -> GraphError {
    GraphError::Undecodable(format!("the reply's graph schema: {detail}"))
}

fn names(value: Value) -> GraphResult<Vec<String>> {
    let Value::Array(items) = value else {
        return Err(schema_error(format!(
            "a list of names: {}",
            expected("an array", &value)
        )));
    };
    items
        .into_iter()
        .map(|item| match item {
            Value::ServerError(err) => Err(err.into()),
            item => text(item).map_err(|m| schema_error(format!("a name: {m}"))),
        })
        .collect()
}

/// Each graph's names, as the latest reply that carried them gave them,
/// for up to [`SCHEMA_CACHE_CAPACITY`] graph names, keyed by the graph's
/// name and the database the client had selected when it sent the query.
/// Shared by every clone of a client. Entries are immutable snapshots: a
/// query holds the one it read.
pub(crate) struct SchemaCache {
    /// By graph name (looked up by a borrowed name), then by database: one
    /// entry, nearly always.
    inner: Mutex<Lru>,
}

/// Graph name to its entries by database.
type Lru = LruCache<Box<[u8]>, DatabaseEntries>;
type DatabaseEntries = Vec<(u32, Arc<SchemaNames>)>;

impl std::fmt::Debug for SchemaCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaCache")
            .field("graphs", &self.lock().len())
            .finish()
    }
}

impl Default for SchemaCache {
    fn default() -> Self {
        Self::with_capacity(SCHEMA_CACHE_CAPACITY)
    }
}

impl SchemaCache {
    pub(crate) fn with_capacity(capacity: NonZeroUsize) -> Self {
        SchemaCache {
            inner: Mutex::new(LruCache::new(capacity)),
        }
    }

    /// The names held for `graph` in `database`, marked as just used.
    pub(crate) fn get(&self, database: u32, graph: &[u8]) -> Option<Arc<SchemaNames>> {
        self.lock()
            .get(graph)?
            .iter()
            .find(|(db, _)| *db == database)
            .map(|(_, names)| names.clone())
    }

    /// Offers `names`, which a reply to a query that sent `sent_hash` carried,
    /// for `graph` in `database`. They replace the entry only while it still
    /// holds `sent_hash`: the server called that hash out of date, so the
    /// reply is newer, whatever its names look like (a graph recreated with
    /// fewer names included). Once another reply has replaced the entry, this
    /// one may predate it (two replies that crossed), so it is skipped. A
    /// graph with no entry takes the names. Either way each reply decodes with
    /// its own names; this only picks what the next query sends.
    ///
    /// When the cache is full, the least recently used graph name is dropped.
    /// What it replaces or drops is freed after the lock is released.
    pub(crate) fn offer(
        &self,
        database: u32,
        graph: &[u8],
        sent_hash: i64,
        names: Arc<SchemaNames>,
    ) {
        let _freed_unlocked = {
            let mut lru = self.lock();
            if let Some(entries) = lru.get_mut(graph) {
                match entries.iter_mut().find(|(db, _)| *db == database) {
                    Some((_, held)) if held.hash != sent_hash || held.hash == names.hash => {
                        Freed::Nothing
                    }
                    Some((_, held)) => Freed::Names(std::mem::replace(held, names)),
                    None => {
                        entries.push((database, names));
                        Freed::Nothing
                    }
                }
            } else {
                Freed::Graph(lru.push(graph.into(), vec![(database, names)]))
            }
        };
    }

    /// Drops the entry for `graph` in `database`, after the client deleted
    /// the graph there. Entries of other databases stay. What it drops is
    /// freed after the lock is released.
    pub(crate) fn remove(&self, database: u32, graph: &[u8]) {
        let _freed_unlocked = {
            let mut lru = self.lock();
            let Some(entries) = lru.peek_mut(graph) else {
                return;
            };
            let Some(i) = entries.iter().position(|(db, _)| *db == database) else {
                return;
            };
            let names = entries.swap_remove(i);
            let graph = entries.is_empty().then(|| lru.pop_entry(graph));
            (names, graph)
        };
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }

    /// The lock, even if a thread panicked holding it: every update leaves
    /// the cache whole, and the server checks each entry's hash anyway.
    fn lock(&self) -> std::sync::MutexGuard<'_, Lru> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// What a [`SchemaCache::offer`] replaced or evicted, kept until its lock is
/// released.
enum Freed {
    Nothing,
    Names(#[allow(dead_code)] Arc<SchemaNames>),
    Graph(#[allow(dead_code)] Option<(Box<[u8]>, DatabaseEntries)>),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec().into())
    }
    fn strings(items: &[&str]) -> Value {
        Value::Array(items.iter().map(|s| bulk(s)).collect())
    }
    fn stats() -> Value {
        strings(&["Cached execution: 0"])
    }
    /// The element FalkorDB 6.4 sends under RESP2 with every name.
    fn resp2_element(hash: i64) -> Value {
        Value::Array(vec![
            bulk("hash"),
            Value::Int(hash),
            bulk("labels"),
            strings(&["A", "B"]),
            bulk("relationshipTypes"),
            strings(&["R"]),
            bulk("propertyKeys"),
            strings(&["x", "y"]),
        ])
    }
    fn error_text(err: GraphError) -> String {
        redis::RedisError::from(err).to_string()
    }

    #[test]
    fn the_element_is_read_in_both_protocols() {
        let want = SchemaNames::for_tests(-5, &["A", "B"], &["R"], &["x", "y"]);
        let resp3 = Value::Map(vec![
            (bulk("hash"), Value::Int(-5)),
            (bulk("labels"), strings(&["A", "B"])),
            (bulk("relationshipTypes"), strings(&["R"])),
            (bulk("propertyKeys"), strings(&["x", "y"])),
        ]);
        for element in [resp2_element(-5), resp3] {
            let mut parts = vec![stats(), element];
            let got = take_schema_element(&mut parts).unwrap();
            assert_eq!(got, Some(ReplySchema::Names(want.clone())));
            assert_eq!(parts, vec![stats()]);
        }
    }

    #[test]
    fn a_hash_alone_is_read_in_both_protocols() {
        for element in [
            Value::Array(vec![bulk("hash"), Value::Int(7)]),
            Value::Map(vec![(bulk("hash"), Value::Int(7))]),
        ] {
            let mut parts = vec![stats(), element];
            assert_eq!(
                take_schema_element(&mut parts).unwrap(),
                Some(ReplySchema::Hash(7))
            );
        }
    }

    #[test]
    fn replies_without_an_element_are_left_alone() {
        // Every shape a server that ignores SCHEMA_HASH sends, including
        // `[header, stats]`, which has as many elements as `[stats, element]`.
        let header = strings(&["n"]);
        for reply in [
            vec![stats()],
            vec![header.clone(), stats()],
            vec![header, Value::Array(vec![]), stats()],
            vec![],
        ] {
            let mut parts = reply.clone();
            assert_eq!(take_schema_element(&mut parts).unwrap(), None);
            assert_eq!(parts, reply);
        }
        // Statistics with an even number of lines are not taken for pairs,
        // and neither is a last value that isn't a map keyed by `hash` or an
        // array of pairs starting with `hash` and its integer.
        for last in [
            strings(&["Nodes created: 1", "Cached execution: 0"]),
            strings(&["hash", "Nodes created: 1"]),
            strings(&["hash"]),
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
            Value::Map(vec![(bulk("other"), Value::Int(1))]),
            Value::Int(1),
            Value::Nil,
        ] {
            let mut parts = vec![last.clone()];
            assert_eq!(take_schema_element(&mut parts).unwrap(), None);
            assert_eq!(parts, vec![last]);
        }
    }

    #[test]
    fn empty_lists_are_names() {
        let element = Value::Array(vec![
            bulk("hash"),
            Value::Int(0),
            bulk("labels"),
            strings(&[]),
            bulk("relationshipTypes"),
            strings(&[]),
            bulk("propertyKeys"),
            strings(&[]),
        ]);
        assert_eq!(
            take_schema_element(&mut vec![stats(), element]).unwrap(),
            Some(ReplySchema::Names(SchemaNames::default()))
        );
    }

    #[test]
    fn unknown_keys_are_skipped() {
        let mut parts = vec![Value::Map(vec![
            (bulk("hash"), Value::Int(1)),
            (bulk("somethingNew"), Value::Int(9)),
        ])];
        assert_eq!(
            take_schema_element(&mut parts).unwrap(),
            Some(ReplySchema::Hash(1))
        );
    }

    #[test]
    fn a_malformed_element_is_an_error() {
        let with_labels = |labels: Value| {
            Value::Map(vec![
                (bulk("hash"), Value::Int(1)),
                (bulk("labels"), labels),
                (bulk("relationshipTypes"), strings(&[])),
                (bulk("propertyKeys"), strings(&[])),
            ])
        };
        for (element, problem) in [
            (
                Value::Map(vec![(bulk("hash"), bulk("1"))]),
                "hash: expected an integer, got bulk string",
            ),
            (
                Value::Map(vec![
                    (bulk("hash"), Value::Int(1)),
                    (bulk("labels"), strings(&["A"])),
                ]),
                "not all",
            ),
            (
                with_labels(Value::Int(1)),
                "a list of names: expected an array, got integer",
            ),
            (
                with_labels(Value::Array(vec![Value::Int(1)])),
                "a name: expected a string, got integer",
            ),
            (
                with_labels(Value::Array(vec![Value::BulkString(vec![0xff].into())])),
                "a name: a string is not valid UTF-8",
            ),
        ] {
            let mut parts = vec![element.clone()];
            let err = take_schema_element(&mut parts).expect_err(&format!("{element:?}"));
            let text = error_text(err);
            assert!(text.contains("graph schema"), "{text}");
            assert!(text.contains(problem), "{problem}: {text}");
        }
    }

    #[test]
    fn a_server_error_in_the_element_is_that_error() {
        let failure = redis::parse_redis_value(b"-ERR inner failure\r\n").unwrap();
        for element in [
            Value::Map(vec![(bulk("hash"), failure.clone())]),
            Value::Map(vec![
                (bulk("hash"), Value::Int(1)),
                (bulk("labels"), Value::Array(vec![failure.clone()])),
                (bulk("relationshipTypes"), strings(&[])),
                (bulk("propertyKeys"), strings(&[])),
            ]),
        ] {
            let err = take_schema_element(&mut vec![element]).unwrap_err();
            let err = redis::RedisError::from(err);
            assert!(err.is_server_reply(), "{err}");
        }
    }

    #[test]
    fn names_resolve_from_the_reply_or_the_entry_sent() {
        let sent = Arc::new(SchemaNames::for_tests(7, &["A"], &[], &[]));
        // Names in the reply win and are stored.
        let (names, store) = resolve_names(
            ReplySchema::Names(SchemaNames::for_tests(8, &["B"], &[], &[])),
            Some(&sent),
        )
        .unwrap();
        assert_eq!(names.hash(), 8);
        assert!(store.is_some_and(|s| Arc::ptr_eq(&s, &names)));
        // The sent hash, confirmed: the entry sent, nothing stored.
        let (names, store) = resolve_names(ReplySchema::Hash(7), Some(&sent)).unwrap();
        assert!(Arc::ptr_eq(&names, &sent));
        assert!(store.is_none());
        // Hash 0 alone: a graph without names. It replaces an entry sent.
        let (names, store) = resolve_names(ReplySchema::Hash(0), None).unwrap();
        assert_eq!(*names, SchemaNames::default());
        assert!(store.is_none());
        let (names, store) = resolve_names(ReplySchema::Hash(0), Some(&sent)).unwrap();
        assert_eq!(*names, SchemaNames::default());
        assert!(store.is_some_and(|s| s.hash() == 0));
        // Another hash alone: an error, sent or not.
        for sent in [None, Some(&sent)] {
            let err = resolve_names(ReplySchema::Hash(9), sent).unwrap_err();
            assert!(error_text(err).contains("without names"));
        }
    }

    #[test]
    fn a_name_is_looked_up_by_id_and_a_missing_one_is_an_error() {
        let names = SchemaNames::for_tests(1, &["A", "B"], &["R"], &["x"]);
        assert_eq!(names.name(NameKind::Label, 1), Ok("B"));
        assert_eq!(names.name(NameKind::RelationshipType, 0), Ok("R"));
        assert_eq!(names.name(NameKind::PropertyKey, 0), Ok("x"));
        for (kind, id, list) in [
            (NameKind::Label, 2, "2 label names"),
            (NameKind::Label, -1, "2 label names"),
            (NameKind::RelationshipType, 1, "1 relationship type names"),
            (NameKind::PropertyKey, i64::MAX, "1 property key names"),
        ] {
            let err = names.name(kind, id).unwrap_err();
            assert!(err.contains(&format!("ID {id} is not among")), "{err}");
            assert!(err.contains(list), "{err}");
        }
    }

    impl SchemaCache {
        /// Offers names as a query that held nothing would.
        fn put_new(&self, database: u32, graph: &[u8], names: Arc<SchemaNames>) {
            self.offer(database, graph, 0, names)
        }
    }

    fn hashed(hash: i64) -> Arc<SchemaNames> {
        Arc::new(SchemaNames::for_tests(hash, &[], &[], &[]))
    }

    /// The hash the cache holds for graph `g` in database 0.
    fn held(cache: &SchemaCache) -> Option<i64> {
        cache.get(0, b"g").map(|names| names.hash())
    }

    #[test]
    fn a_reply_to_the_hash_held_replaces_it() {
        let cache = SchemaCache::default();
        cache.offer(0, b"g", 0, hashed(1));
        assert_eq!(held(&cache), Some(1), "an empty cache takes the names");
        // The graph grew, or was recreated with other names or fewer: the
        // server called hash 1 out of date, so the reply is newer.
        cache.offer(0, b"g", 1, hashed(2));
        assert_eq!(held(&cache), Some(2));
        // A graph recreated without names: hash 0.
        cache.offer(0, b"g", 2, hashed(0));
        assert_eq!(held(&cache), Some(0));
    }

    #[test]
    fn a_reply_that_crossed_a_newer_one_is_skipped() {
        let cache = SchemaCache::default();
        cache.offer(0, b"g", 0, hashed(1));
        // Two queries sent hash 1; the reply with hash 3 arrives first.
        let first = hashed(3);
        cache.offer(0, b"g", 1, first.clone());
        cache.offer(0, b"g", 1, hashed(2));
        assert!(Arc::ptr_eq(&cache.get(0, b"g").unwrap(), &first));
        // Likewise a query that held nothing when it was sent.
        cache.offer(0, b"g", 0, hashed(4));
        assert_eq!(held(&cache), Some(3));
    }

    #[test]
    fn names_with_the_hash_held_keep_the_entry() {
        let cache = SchemaCache::default();
        let held_names = hashed(1);
        cache.offer(0, b"g", 0, held_names.clone());
        cache.offer(0, b"g", 1, hashed(1));
        assert!(Arc::ptr_eq(&cache.get(0, b"g").unwrap(), &held_names));
    }

    #[test]
    fn a_lagging_replica_and_its_primary_move_the_entry_back_and_forth() {
        // Reads alternate: the primary's names hash to 2, the replica's to 1.
        let cache = SchemaCache::default();
        cache.offer(0, b"g", 0, hashed(2));
        cache.offer(0, b"g", 2, hashed(1));
        assert_eq!(held(&cache), Some(1));
        cache.offer(0, b"g", 1, hashed(2));
        assert_eq!(held(&cache), Some(2));
    }

    #[test]
    fn the_cache_keys_by_database_and_graph() {
        let cache = SchemaCache::default();
        let a = Arc::new(SchemaNames::for_tests(1, &[], &[], &[]));
        let b = Arc::new(SchemaNames::for_tests(2, &[], &[], &[]));
        cache.put_new(0, b"g", a.clone());
        cache.put_new(1, b"g", b.clone());
        assert!(Arc::ptr_eq(&cache.get(0, b"g").unwrap(), &a));
        assert!(Arc::ptr_eq(&cache.get(1, b"g").unwrap(), &b));
        assert!(cache.get(0, b"h").is_none());
        assert!(cache.get(2, b"g").is_none());
        // A later reply's names replace the entry.
        cache.offer(0, b"g", 1, b.clone());
        assert!(Arc::ptr_eq(&cache.get(0, b"g").unwrap(), &b));
        assert_eq!(cache.len(), 1, "one graph name");
    }

    #[test]
    fn a_full_cache_drops_the_least_recently_used_graph() {
        let cache = SchemaCache::with_capacity(NonZeroUsize::new(2).unwrap());
        let n = || Arc::new(SchemaNames::default());
        cache.put_new(0, b"a", n());
        cache.put_new(0, b"b", n());
        // Reading `a` makes `b` the least recently used.
        assert!(cache.get(0, b"a").is_some());
        cache.put_new(0, b"c", n());
        assert_eq!(cache.len(), 2);
        assert!(cache.get(0, b"b").is_none());
        assert!(cache.get(0, b"a").is_some());
        assert!(cache.get(0, b"c").is_some());
        // Replacing an entry of a full cache drops nothing.
        cache.offer(0, b"c", 0, hashed(5));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn remove_drops_one_databases_entry_and_an_emptied_graph() {
        let cache = SchemaCache::default();
        cache.put_new(0, b"g", hashed(1));
        cache.put_new(1, b"g", hashed(2));
        cache.remove(1, b"g");
        assert!(cache.get(1, b"g").is_none());
        assert_eq!(held(&cache), Some(1), "database 0 keeps its entry");
        cache.remove(0, b"g");
        assert_eq!(cache.len(), 0, "no graph name left with no entries");
        // Nothing held: nothing to do.
        cache.remove(0, b"g");
        cache.remove(0, b"h");
    }

    #[test]
    fn the_default_cache_holds_256_graphs() {
        let cache = SchemaCache::default();
        for i in 0..SCHEMA_CACHE_CAPACITY.get() + 10 {
            cache.put_new(
                0,
                format!("g{i}").as_bytes(),
                Arc::new(SchemaNames::default()),
            );
        }
        assert_eq!(cache.len(), SCHEMA_CACHE_CAPACITY.get());
    }
}
