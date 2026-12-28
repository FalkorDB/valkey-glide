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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use lru::LruCache;
use redis::Value;

use super::decode::{expected, is_text, text};
use super::error::{GraphError, GraphResult};

/// How many graph names a client keeps names for by default (the client option
/// `graph_schema_cache_size` sets another); the least recently used is dropped
/// beyond that. One graph name used in several databases counts once.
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

/// How a reply's schema element counts for the cache, from [`resolve_names`].
#[derive(Debug)]
pub(crate) enum SchemaOutcome {
    /// The element held only the hash the query sent: the reply decodes with
    /// the names the query took from the cache.
    Hit,
    /// The reply's names didn't come from the cache: it carried names, or a
    /// hash of 0 for a graph without names. `store` is what to offer the
    /// cache: the names the reply carried; no names when a hash of 0 answers
    /// a stale entry the query sent; nothing when it sent none.
    Miss { store: Option<Arc<SchemaNames>> },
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
/// means it sent 0), and how the element counts for the cache.
///
/// Names in the reply are a miss, stored. A hash alone that equals the sent
/// hash is a hit: the sent entry's names. A hash of 0 alone otherwise means
/// the graph has no names: a miss, which replaces a stale entry sent so the
/// next query sends 0 rather than the stale hash. Any other hash alone is an
/// error: the server says the client's names are stale but didn't send new
/// ones.
pub(crate) fn resolve_names(
    element: ReplySchema,
    sent: Option<&Arc<SchemaNames>>,
) -> GraphResult<(Arc<SchemaNames>, SchemaOutcome)> {
    match element {
        ReplySchema::Names(names) => {
            let names = Arc::new(names);
            let store = Some(names.clone());
            Ok((names, SchemaOutcome::Miss { store }))
        }
        ReplySchema::Hash(hash) => match sent {
            Some(sent) if sent.hash == hash => Ok((sent.clone(), SchemaOutcome::Hit)),
            Some(_) if hash == 0 => {
                let store = Some(EMPTY.clone());
                Ok((EMPTY.clone(), SchemaOutcome::Miss { store }))
            }
            None if hash == 0 => Ok((EMPTY.clone(), SchemaOutcome::Miss { store: None })),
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
/// for up to a capacity of graph names ([`SCHEMA_CACHE_CAPACITY`] by
/// default), keyed by the graph's name and the database the client had
/// selected when it sent the query. Shared by every clone of a client.
/// Entries are immutable snapshots: a query holds the one it read.
///
/// The map grows as graphs arrive rather than being sized for the capacity
/// up front, so a large capacity costs nothing until it is used.
///
/// The counters are atomics, so counting adds one relaxed atomic increment
/// per query and nothing new under the lock: the only lock a hit takes is
/// the lookup every query already does before it is sent. Replacements and
/// evictions are counted while the lock is held anyway. The counts are
/// independent and read with `Relaxed` ordering, so a snapshot taken while
/// queries run may mix counts from slightly different moments. See
/// [`GraphSchemaCacheMetrics`] for what each counts.
pub(crate) struct SchemaCache {
    /// By graph name (looked up by a borrowed name), then by database: one
    /// entry, nearly always. Unbounded; [`Self::offer`] keeps it within
    /// `capacity`.
    inner: Mutex<Lru>,
    /// How many graph names it holds at most.
    capacity: NonZeroUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    replacements: AtomicU64,
    evictions: AtomicU64,
}

/// A snapshot of a client's graph schema cache: how its typed graph queries
/// used the cache of label, relationship type and property key names, and
/// how many graphs it holds. [`Self::to_value`] gives the map the bindings
/// read, keyed by [`Self::KEYS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphSchemaCacheMetrics {
    hits: u64,
    misses: u64,
    replacements: u64,
    evictions: u64,
    entries: u64,
}

impl GraphSchemaCacheMetrics {
    /// The key of [`Self::hits`] in [`Self::to_value`].
    pub const HITS: &'static str = "hits";
    /// The key of [`Self::misses`] in [`Self::to_value`].
    pub const MISSES: &'static str = "misses";
    /// The key of [`Self::replacements`] in [`Self::to_value`].
    pub const REPLACEMENTS: &'static str = "replacements";
    /// The key of [`Self::evictions`] in [`Self::to_value`].
    pub const EVICTIONS: &'static str = "evictions";
    /// The key of [`Self::entries`] in [`Self::to_value`].
    pub const ENTRIES: &'static str = "entries";
    /// Every key of [`Self::to_value`], in its order.
    pub const KEYS: [&'static str; 5] = [
        Self::HITS,
        Self::MISSES,
        Self::REPLACEMENTS,
        Self::EVICTIONS,
        Self::ENTRIES,
    ];

    /// Replies whose schema element held only the hash the query sent: the
    /// reply decoded with the names the query took from the cache.
    pub fn hits(&self) -> u64 {
        self.hits
    }

    /// Replies whose names didn't come from the cache: the schema element
    /// carried names (nothing was cached for the graph in that database, or
    /// the cached hash was stale), or a hash of 0 for a graph without names
    /// when the query sent no hash or a stale one.
    ///
    /// A reply holding a server error fails the call before it is decoded,
    /// so it counts as neither. Nor does a reply whose schema element fails to
    /// read or resolve, such as a hash alone that differs from the one sent.
    /// A graph without names that this client never cached is a miss on every
    /// query, since there is nothing to store.
    pub fn misses(&self) -> u64 {
        self.misses
    }

    /// Misses that replaced the names held for their graph and database,
    /// a hash of 0 for a graph whose names are gone included. A reply whose
    /// names match the entry, or that crossed a newer reply, replaces nothing.
    pub fn replacements(&self) -> u64 {
        self.replacements
    }

    /// Graph names dropped because the cache was full, each with its names in
    /// every database.
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    /// The graph names held now, the capacity's unit; a graph name used in
    /// several databases counts once.
    pub fn entries(&self) -> u64 {
        self.entries
    }

    /// A map of [`Self::KEYS`] to their counts, as the bindings read it.
    pub fn to_value(self) -> Value {
        // Saturates rather than wrapping to a negative count; u64 counts
        // don't reach i64::MAX in practice.
        let count = |name: &str, n: u64| {
            (
                Value::SimpleString(name.to_string()),
                Value::Int(i64::try_from(n).unwrap_or(i64::MAX)),
            )
        };
        Value::Map(vec![
            count(Self::HITS, self.hits),
            count(Self::MISSES, self.misses),
            count(Self::REPLACEMENTS, self.replacements),
            count(Self::EVICTIONS, self.evictions),
            count(Self::ENTRIES, self.entries),
        ])
    }
}

/// Graph name to its entries by database.
type Lru = LruCache<Box<[u8]>, DatabaseEntries>;
type DatabaseEntries = Vec<(u32, Arc<SchemaNames>)>;

impl std::fmt::Debug for SchemaCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaCache")
            .field("graphs", &self.lock().len())
            .field("capacity", &self.capacity)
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
            // Not `LruCache::new(capacity)`, which sizes its table for the
            // whole capacity at once: a client given a large size would
            // allocate it all, or abort, at creation.
            inner: Mutex::new(LruCache::unbounded()),
            capacity,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            replacements: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    /// Counts a reply's schema element as a hit or a miss and offers the
    /// names a miss stores, if any (see [`Self::offer`]).
    pub(crate) fn record(
        &self,
        database: u32,
        graph: &[u8],
        sent_hash: i64,
        outcome: SchemaOutcome,
    ) {
        match outcome {
            SchemaOutcome::Hit => {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
            SchemaOutcome::Miss { store } => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                if let Some(names) = store {
                    self.offer(database, graph, sent_hash, names);
                }
            }
        }
    }

    /// The counts so far and the graph names held now.
    pub(crate) fn metrics(&self) -> GraphSchemaCacheMetrics {
        GraphSchemaCacheMetrics {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            replacements: self.replacements.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            entries: self.lock().len() as u64,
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
                    Some((_, held)) => {
                        self.replacements.fetch_add(1, Ordering::Relaxed);
                        Freed::Names(std::mem::replace(held, names))
                    }
                    None => {
                        entries.push((database, names));
                        Freed::Nothing
                    }
                }
            } else {
                // The graph has no entry, so this adds one; an unbounded
                // cache drops nothing itself.
                lru.push(graph.into(), vec![(database, names)]);
                // One graph went in, so at most one goes out.
                let evicted = if lru.len() > self.capacity.get() {
                    self.evictions.fetch_add(1, Ordering::Relaxed);
                    lru.pop_lru()
                } else {
                    None
                };
                Freed::Graph(evicted)
            }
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
        let (names, outcome) = resolve_names(
            ReplySchema::Names(SchemaNames::for_tests(8, &["B"], &[], &[])),
            Some(&sent),
        )
        .unwrap();
        assert_eq!(names.hash(), 8);
        assert!(
            matches!(outcome, SchemaOutcome::Miss { store: Some(s) } if Arc::ptr_eq(&s, &names))
        );
        // The sent hash, confirmed: the entry sent, a hit.
        let (names, outcome) = resolve_names(ReplySchema::Hash(7), Some(&sent)).unwrap();
        assert!(Arc::ptr_eq(&names, &sent));
        assert!(matches!(outcome, SchemaOutcome::Hit));
        // Hash 0 alone: a graph without names, a miss. It replaces an entry sent.
        let (names, outcome) = resolve_names(ReplySchema::Hash(0), None).unwrap();
        assert_eq!(*names, SchemaNames::default());
        assert!(matches!(outcome, SchemaOutcome::Miss { store: None }));
        let (names, outcome) = resolve_names(ReplySchema::Hash(0), Some(&sent)).unwrap();
        assert_eq!(*names, SchemaNames::default());
        assert!(matches!(outcome, SchemaOutcome::Miss { store: Some(s) } if s.hash() == 0));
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

    /// Resolves `element` for a query that sent what the cache holds for
    /// graph `g` in database 0, and records it, as a reply does.
    fn reply(cache: &SchemaCache, element: ReplySchema) {
        let sent = cache.get(0, b"g");
        let sent_hash = sent.as_ref().map_or(0, |names| names.hash());
        let (_, outcome) = resolve_names(element, sent.as_ref()).unwrap();
        cache.record(0, b"g", sent_hash, outcome);
    }

    fn with_names(hash: i64) -> ReplySchema {
        ReplySchema::Names(SchemaNames::for_tests(hash, &[], &[], &[]))
    }

    #[test]
    fn a_reply_with_the_hash_sent_alone_is_a_hit() {
        let cache = SchemaCache::default();
        cache.put_new(0, b"g", hashed(1));
        reply(&cache, ReplySchema::Hash(1));
        let metrics = cache.metrics();
        assert_eq!((metrics.hits(), metrics.misses()), (1, 0));
    }

    #[test]
    fn a_reply_with_names_is_a_miss_that_stores_them() {
        let cache = SchemaCache::default();
        reply(&cache, with_names(1));
        let metrics = cache.metrics();
        assert_eq!((metrics.hits(), metrics.misses()), (0, 1));
        assert_eq!(held(&cache), Some(1));
    }

    #[test]
    fn a_hash_of_0_after_a_stale_entry_is_a_miss_and_a_replacement() {
        let cache = SchemaCache::default();
        cache.put_new(0, b"g", hashed(5));
        reply(&cache, ReplySchema::Hash(0));
        let metrics = cache.metrics();
        assert_eq!((metrics.hits(), metrics.misses()), (0, 1));
        assert_eq!(metrics.replacements(), 1);
        assert_eq!(held(&cache), Some(0));
    }

    #[test]
    fn a_hash_of_0_with_nothing_cached_is_a_miss_that_stores_nothing() {
        let cache = SchemaCache::default();
        reply(&cache, ReplySchema::Hash(0));
        let metrics = cache.metrics();
        assert_eq!((metrics.hits(), metrics.misses()), (0, 1));
        assert_eq!(metrics.entries(), 0);
    }

    #[test]
    fn a_replacement_counts_only_an_entry_that_changed() {
        let cache = SchemaCache::default();
        cache.offer(0, b"g", 0, hashed(1));
        // Another database's first entry for the graph replaces nothing.
        cache.offer(1, b"g", 0, hashed(1));
        // Skipped: the same hash, and a reply that crossed a newer one.
        cache.offer(0, b"g", 1, hashed(1));
        cache.offer(0, b"g", 7, hashed(2));
        assert_eq!(cache.metrics().replacements(), 0);
        cache.offer(0, b"g", 1, hashed(2));
        assert_eq!(cache.metrics().replacements(), 1);
    }

    #[test]
    fn a_replacement_in_a_second_database_counts_once() {
        let cache = SchemaCache::default();
        cache.put_new(0, b"g", hashed(1));
        cache.put_new(1, b"g", hashed(1));
        cache.offer(1, b"g", 1, hashed(2));
        assert_eq!(cache.metrics().replacements(), 1);
        assert_eq!(held(&cache), Some(1), "database 0 keeps its entry");
    }

    #[test]
    fn an_eviction_counts_a_graph_name_dropped_with_every_database() {
        let cache = SchemaCache::with_capacity(NonZeroUsize::new(1).unwrap());
        cache.put_new(0, b"g", hashed(1));
        cache.put_new(1, b"g", hashed(2));
        assert_eq!(cache.metrics().evictions(), 0);
        cache.put_new(0, b"h", hashed(3));
        assert_eq!(cache.metrics().evictions(), 1);
        assert!(cache.get(0, b"g").is_none() && cache.get(1, b"g").is_none());
    }

    #[test]
    fn entries_count_graph_names_not_databases() {
        let cache = SchemaCache::default();
        cache.put_new(0, b"g", hashed(1));
        cache.put_new(1, b"g", hashed(2));
        cache.put_new(0, b"h", hashed(3));
        assert_eq!(cache.metrics().entries(), 2);
    }

    #[test]
    fn a_cache_of_3_graphs_evicts_the_fourth() {
        let cache = SchemaCache::with_capacity(NonZeroUsize::new(3).unwrap());
        for graph in [b"g0", b"g1", b"g2"] {
            cache.put_new(0, graph, hashed(1));
        }
        assert_eq!(cache.metrics().evictions(), 0);
        cache.put_new(0, b"g3", hashed(1));
        let metrics = cache.metrics();
        assert_eq!((metrics.evictions(), metrics.entries()), (1, 3));
        assert!(cache.get(0, b"g0").is_none());
    }

    /// A capacity of `u32::MAX` graphs, the largest the option takes, is
    /// not allocated when the cache is made: sized up front, its table would
    /// take tens of gigabytes.
    #[test]
    fn a_huge_capacity_is_not_allocated_up_front() {
        let cache = SchemaCache::with_capacity(NonZeroUsize::new(u32::MAX as usize).unwrap());
        // The LRU itself is unbounded, so it reserves no table; `offer`
        // enforces the capacity. Checked directly because a failed
        // allocation aborts only on a machine without that much memory.
        assert_eq!(cache.lock().cap(), NonZeroUsize::MAX);
        for graph in [b"g0", b"g1", b"g2"] {
            cache.put_new(0, graph, hashed(1));
        }
        let metrics = cache.metrics();
        assert_eq!((metrics.entries(), metrics.evictions()), (3, 0));
    }

    #[test]
    fn the_metrics_value_maps_each_count_by_name() {
        let metrics = GraphSchemaCacheMetrics {
            hits: 1,
            misses: 2,
            replacements: 3,
            evictions: 4,
            entries: 5,
        };
        let key = |name: &str| Value::SimpleString(name.to_string());
        assert_eq!(
            metrics.to_value(),
            Value::Map(
                GraphSchemaCacheMetrics::KEYS
                    .iter()
                    .zip(1..)
                    .map(|(name, n)| (key(name), Value::Int(n)))
                    .collect()
            )
        );
        assert_eq!(
            GraphSchemaCacheMetrics::KEYS,
            ["hits", "misses", "replacements", "evictions", "entries"]
        );
    }

    #[test]
    fn a_count_past_i64_max_saturates() {
        let metrics = GraphSchemaCacheMetrics {
            hits: u64::MAX,
            misses: 0,
            replacements: 0,
            evictions: 0,
            entries: 0,
        };
        let Value::Map(pairs) = metrics.to_value() else {
            panic!("a map");
        };
        assert_eq!(pairs[0].1, Value::Int(i64::MAX));
    }
}
