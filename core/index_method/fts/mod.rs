//! Full-text search index method: Tantivy over segment-registry storage.
//!
//! Storage model (format v2, see [`format`]): writers only ever add
//! immutable segments; the only shared mutable state is the segment
//! registry, and registry entries are ordinary MVCC-versioned rows in the
//! backing B-tree. Each transaction's view of the index is its snapshot's
//! view of the registry, appends by different transactions commute, and
//! rollback is automatic. A delete inserts a tombstone row (a row that
//! marks a document as deleted) keyed by the document's identity. A merge
//! keeps that identity, so deletes and merges do not conflict either. A
//! merge is the only operation that deletes rows of other transactions.
//! A merge first deletes the registry row of every segment it wants. Under
//! MVCC that delete conflicts when another merge already deleted the row,
//! so the two merges never rewrite the same segment.
//!
//! Under MVCC this allows multiple `BEGIN CONCURRENT` transactions to write
//! the same FTS index concurrently. In WAL mode the same format runs with
//! degenerate concurrency: the pager write lock serializes writers.

#[cfg(not(nightly))]
use crate::alloc::TursoVecInExt;
use crate::alloc::{DynAllocator, DynVec, TursoFromIterator};
use crate::ast::{self, Select, SortOrder};
use crate::sync::{Arc, Weak};
use crate::types::IOResultOr;
use crate::{
    index_method::{
        parse_patterns, BackingColumn, BackingIndex, BackingSchema, BackingStore, BackingStoreOp,
        BackingTable, IndexMethod, IndexMethodAttachment, IndexMethodConfiguration,
        IndexMethodContext, IndexMethodCursor, IndexMethodDefinition,
    },
    return_if_io,
    schema::IndexColumn,
    storage::btree::CursorTrait,
    translate::collate::CollationSeq,
    turso_assert, turso_debug_assert,
    types::{IOResult, KeyInfo, SeekKey, SeekOp, SeekResult},
    vdbe::Register,
    Connection, LimboError, Result, Value,
};
use parking_lot::Mutex;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;
use std::{
    cell::RefCell,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tantivy::{
    directory::RamDirectory,
    fastfield::Column,
    index::SegmentId,
    indexer::{AddOperation, SegmentWriter},
    query::{EnableScoring, Query, Scorer, Weight},
    schema::{
        Field, FieldType, IndexRecordOption, JsonObjectOptions, OwnedValue, Schema,
        TextFieldIndexing, TextOptions,
    },
    tokenizer::{
        Language, NgramTokenizer, RawTokenizer, SimpleTokenizer, Stemmer, TextAnalyzer, Token,
        TokenFilter, TokenStream, Tokenizer, WhitespaceTokenizer,
    },
    DocAddress, DocSet, Index, IndexReader, IndexSettings, Searcher, SegmentReader,
    TantivyDocument, Term, TERMINATED,
};
use uncased::UncasedStr;

mod directory;
mod filter;
mod format;
mod rows;
mod sum;

use directory::{BuildDirectory, FileBytes, SnapshotDirectory};
use format::{
    alive_bitset_bytes, document_tombstone_path, parse_document_identity, parse_segment_id,
    segment_chunk_path, segment_chunk_prefix, segment_registry_path, synthesize_meta_json,
    tombstone_del_file_name, with_tantivy_footer, ControlRecord, DocumentIdentity, FtsControl,
    LoadedSegment, SegmentData, SegmentDescriptor, SegmentFileEntry, SegmentIdentities,
    SegmentMetaSpec, FTS2_CONTROL_PATH, FTS2_PATH_PREFIX, FTS2_SEGMENT_PREFIX, FTS2_TOMB_PREFIX,
    FTS_STORAGE_FORMAT_VERSION,
};
use rows::{
    chunk_rows, row_fields, seek_key_for_path, PathTarget, PendingRow, RowDeleter, RowInserter,
    SegmentClaimer,
};

/// Name identifier for the FTS index method, used in `CREATE INDEX ... USING fts`.
pub(crate) const FTS_INDEX_METHOD_NAME: &str = "fts";

/// The schema objects of one FTS index: one internal table and one key-only
/// index over `(path, chunk_no, bytes)`.
struct FtsStore {
    schema: BackingSchema,
}

impl FtsStore {
    fn new(index_name: &str) -> Self {
        let table = BackingTable::new(
            format!("fts_dir_{index_name}"),
            vec![
                BackingColumn::new("path", crate::schema::Type::Text),
                BackingColumn::new("chunk_no", crate::schema::Type::Integer),
                BackingColumn::new("bytes", crate::schema::Type::Blob),
            ],
        );
        let index = BackingIndex::on_backing_table(
            &table,
            format!("{}_key", table.table_name()),
            vec![
                "path".to_string(),
                "chunk_no".to_string(),
                "bytes".to_string(),
            ],
            vec![key_info(), key_info(), key_info()],
        );
        Self {
            schema: BackingSchema::new(vec![table], vec![index]),
        }
    }

    fn index(&self) -> &BackingIndex {
        &self.schema.indexes[0]
    }

    fn table_name(&self) -> String {
        self.schema.tables[0].table_name()
    }
}

fn key_info() -> KeyInfo {
    KeyInfo {
        collation: CollationSeq::BINARY,
        sort_order: SortOrder::Asc,
        nulls_order: None,
    }
}

/// Memory budget for Tantivy's per-segment writer arena.
const DEFAULT_MEMORY_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Memory budget of the segment writer for each buffered document. A batch of
/// `BATCH_COMMIT_SIZE` documents gets an initial term table of 2^15 entries,
/// which holds 16,384 terms before it grows.
const SEGMENT_MEMORY_BUDGET_BYTES_PER_DOC: usize = 1024;

/// The smallest memory budget of the segment writer. It gives Tantivy's
/// smallest initial term table (2^10 entries). Tantivy refuses a budget of
/// 24 KiB or less.
const MIN_SEGMENT_MEMORY_BUDGET_BYTES: usize = 32 * 1024;

/// Chunk size (512 KiB) for splitting segment files into backing rows.
const DEFAULT_CHUNK_SIZE: usize = 512 * 1024;

/// Documents and tombstones buffered before an intra-statement flush builds
/// an immutable segment. Statement end always flushes whatever is buffered.
pub const BATCH_COMMIT_SIZE: usize = 1000;

/// Buffered text a build thread, under `PRAGMA fts_build_threads` above 1,
/// before the buffer is flushed whatever its document count: a statement of
/// long documents holds at most this much for each thread.
const BUILD_BUFFER_BYTES_PER_THREAD: usize = 4 * 1024 * 1024;

/// Longest accepted `fts_match` / MATCH query string, in bytes.
const FTS_MAX_QUERY_BYTES: usize = 16 * 1024;

/// Deepest accepted parenthesis nesting in a query string. Guards Tantivy's
/// recursive parser against stack overflow.
const FTS_MAX_QUERY_NESTING: usize = 64;

/// Maximum assembled searchers retained per FTS attachment. Entries are
/// keyed by the visible segment set (plus per-segment tombstone state), so
/// any snapshot seeing the same set shares one entry.
const FTS_MAX_CACHED_SEARCHERS: usize = 4;

/// Aggregate resident byte budget for the shared per-segment cache.
///
/// This bounds only what is *retained for reuse* after a statement
/// finishes. It is not a bound on live memory: a cursor keeps every visible
/// segment resident while it runs, however large the index is, because
/// Tantivy reads through synchronous callbacks that cannot fall back to
/// storage I/O.
const FTS_MAX_RETAINED_CACHE_BYTES: usize = 192 * 1024 * 1024;

#[cfg(any(feature = "test_helper", feature = "simulator"))]
crate::thread::thread_local! {
    static FTS_RETAINED_CACHE_BYTES_OVERRIDE: core::cell::Cell<Option<usize>> =
        const { core::cell::Cell::new(None) };
}

/// Set the byte limit for cache data kept between statements on the current thread.
/// Tests can reach the limit without indexes that use hundreds of MiB.
/// Pass `None` to restore the default.
#[cfg(any(feature = "test_helper", feature = "simulator"))]
pub fn set_fts_retained_cache_bytes_for_test(bytes: Option<usize>) {
    FTS_RETAINED_CACHE_BYTES_OVERRIDE.with(|cell| cell.set(bytes));
}

fn fts_max_retained_cache_bytes() -> usize {
    #[cfg(any(feature = "test_helper", feature = "simulator"))]
    if let Some(bytes) = FTS_RETAINED_CACHE_BYTES_OVERRIDE.with(|cell| cell.get()) {
        return bytes;
    }
    FTS_MAX_RETAINED_CACHE_BYTES
}

/// Mint distinct on-disk index incarnations within one process.
static NEXT_FTS_INDEX_INCARNATION: AtomicU64 = AtomicU64::new(1);
/// Gives distinct document identity ranges to cursors that have no IO
/// (unit tests without a connection). Each segment build takes a range
/// of `1 << 64` identities.
static NEXT_FTS_IDENTITY_BASE: AtomicU64 = AtomicU64::new(1);
/// Distinguishes cursor instances within a process so a cursor can recognize
/// its own claim on the per-index writer slot across re-entrant calls.
static NEXT_FTS_CURSOR_INSTANCE: AtomicU64 = AtomicU64::new(1);

/// The Tantivy version the FTS index method runs, for an embedder that
/// implements its own tokenizer against it (see [register_tokenizer]).
pub use tantivy;

/// Tokenizers an embedder registered for the whole process, by name.
static REGISTERED_TOKENIZERS: std::sync::OnceLock<Mutex<HashMap<String, TextAnalyzer>>> =
    std::sync::OnceLock::new();

fn registered_tokenizers() -> &'static Mutex<HashMap<String, TextAnalyzer>> {
    REGISTERED_TOKENIZERS.get_or_init(|| Mutex::new(HashMap::default()))
}

/// Register a named tokenizer for every FTS index of this process.
///
/// An index names its tokenizers in its persisted `WITH` clause (`tokenizer`,
/// `tokenizers`, `json_tokenizer`), so the name must carry the analyzer's
/// identity: a changed analyzer is a new name, and an index built under the
/// old one refuses to open until the old name is registered again or the
/// index is rebuilt. Register before opening a database whose schema names
/// the tokenizer: attaching an index whose tokenizer is not registered is an
/// error. A name is registered once and never shadows a built-in.
pub fn register_tokenizer(name: &str, analyzer: TextAnalyzer) -> Result<()> {
    if name.is_empty() || SUPPORTED_TOKENIZERS.contains(&name) {
        return Err(LimboError::InvalidArgument(format!(
            "FTS tokenizer name '{name}' is empty or names a built-in tokenizer"
        )));
    }
    let mut registered = registered_tokenizers().lock();
    if registered.contains_key(name) {
        return Err(LimboError::InvalidArgument(format!(
            "FTS tokenizer '{name}' is already registered"
        )));
    }
    registered.insert(name.to_string(), analyzer);
    Ok(())
}

fn tokenizer_known(name: &str) -> bool {
    SUPPORTED_TOKENIZERS.contains(&name) || registered_tokenizers().lock().contains_key(name)
}

fn registered_tokenizer(name: &str) -> Option<TextAnalyzer> {
    registered_tokenizers().lock().get(name).cloned()
}

/// What an index column is to the FTS index method.
#[derive(Debug, Clone, Copy)]
enum ColumnRole {
    /// Tokenized text (or JSON) searched by queries: its position in
    /// `indexed_fields`.
    Text(usize),
    /// An integer column stored as an optional i64 fast field that filters
    /// a query (`filter_fields`).
    Filter(Field),
    /// The event intervals column (`interval_field`): a BLOB of packed
    /// little-endian `(from, to)` i64 pairs, stored as a bytes fast field.
    Intervals(Field),
    /// The sum column (`sum_field`): a 32-byte BLOB, a little-endian 256-bit
    /// value, stored as four u64 fast fields so a query sums it over the
    /// documents its filter admits.
    Sum([Field; 4]),
    /// The tie column (`tie_field`): a 16-byte BLOB read as a big-endian
    /// u128, stored as two u64 fast fields (high, low). Equal scores are cut
    /// in its ascending order.
    Tie([Field; 2]),
}

/// Most event intervals one document may carry.
pub const FTS_MAX_INTERVALS: usize = 16;

/// Check a packed intervals value: whole `(from, to)` pairs, at most
/// [FTS_MAX_INTERVALS], each starting before it ends. `i64::MIN` is an open
/// start and `i64::MAX` an open end.
fn validate_intervals(bytes: &[u8]) -> Result<()> {
    if bytes.len() % 16 != 0 || bytes.len() / 16 > FTS_MAX_INTERVALS {
        return Err(LimboError::Constraint(format!(
            "FTS intervals must be at most {FTS_MAX_INTERVALS} packed (from, to) i64 pairs, got {} bytes",
            bytes.len()
        )));
    }
    for (from, to) in intervals_of(bytes) {
        if from >= to {
            return Err(LimboError::Constraint(
                "FTS interval must start before it ends".into(),
            ));
        }
    }
    Ok(())
}

fn intervals_of(bytes: &[u8]) -> impl Iterator<Item = (i64, i64)> + '_ {
    bytes.chunks_exact(16).map(|pair| {
        let (from, to) = pair.split_at(8);
        (
            i64::from_le_bytes(from.try_into().expect("8 bytes")),
            i64::from_le_bytes(to.try_into().expect("8 bytes")),
        )
    })
}

const ROWID_FIELD: &str = "rowid";
/// Fast fields that hold each document's identity. The index assigns it
/// when it first indexes the document, every merge copies it, and it is
/// the key of the document's tombstone.
const IDENTITY_HI_FIELD: &str = "doc_identity_hi";
const IDENTITY_LO_FIELD: &str = "doc_identity_lo";

// Thread-local tokenizer cache to avoid creating a new tokenizer for each call.
// TextAnalyzer is not Send/Sync, so we use thread_local storage.
crate::thread::thread_local! {
    static FTS_TOKENIZER: RefCell<TextAnalyzer> = RefCell::new(
        TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(tantivy::tokenizer::LowerCaser)
            .build()
    );
}

/// Highlight matching terms in text by wrapping them with tags.
///
/// Standalone function that can be used without an FTS index.
/// It tokenizes both the query and text using Tantivy's default tokenizer,
/// finds matching terms, and wraps them with the specified tags.
pub(crate) fn fts_highlight(text: &str, query: &str, before_tag: &str, after_tag: &str) -> String {
    if text.is_empty() || query.is_empty() {
        return text.to_string();
    }

    FTS_TOKENIZER.with(|tokenizer| {
        let mut tokenizer = tokenizer.borrow_mut();

        // Extract query terms (lowercased)
        let query_terms: HashSet<String> = {
            let mut terms = HashSet::default();
            let mut query_stream = tokenizer.token_stream(query);
            while let Some(token) = query_stream.next() {
                terms.insert(token.text.to_string());
            }
            terms
        };
        if query_terms.is_empty() {
            return text.to_string();
        }

        // Tokenize the text and track positions of matching tokens
        let match_ranges: Vec<(usize, usize)> = {
            let mut ranges = Vec::new();
            let mut text_stream = tokenizer.token_stream(text);
            while let Some(token) = text_stream.next() {
                if query_terms.contains(&token.text) {
                    ranges.push((token.offset_from, token.offset_to));
                }
            }
            ranges
        };

        if match_ranges.is_empty() {
            return text.to_string();
        }

        // Optimized string building: pre-calculate size and build forward
        let extra_len = match_ranges.len() * (before_tag.len() + after_tag.len());
        let mut result = String::with_capacity(text.len() + extra_len);
        let mut last_end = 0;

        for (start, end) in &match_ranges {
            // Validate UTF-8 boundaries
            if *start > text.len()
                || *end > text.len()
                || !text.is_char_boundary(*start)
                || !text.is_char_boundary(*end)
            {
                continue;
            }

            // Append text before this match
            if *start > last_end {
                result.push_str(&text[last_end..*start]);
            }

            // Append highlighted match
            result.push_str(before_tag);
            result.push_str(&text[*start..*end]);
            result.push_str(after_tag);

            last_end = *end;
        }

        // Append remaining text after last match
        if last_end < text.len() {
            result.push_str(&text[last_end..]);
        }

        result
    })
}

/// Parse field weights from a string like "body=2.0,title=1.0"
/// Returns a HashMap mapping column names to tantivy 'boost factors'
fn parse_field_weights(weights_str: &str, columns: &[IndexColumn]) -> Result<HashMap<String, f32>> {
    let mut weights = HashMap::default();

    if weights_str.is_empty() {
        return Ok(weights);
    }

    // Get valid column names for validation
    let valid_columns: HashSet<&str> = columns.iter().map(|c| c.name.as_str()).collect();

    // Parse format: "col1=1.5,col2=2.0"
    for entry in split_weights(weights_str) {
        let (col_name, weight_str) = entry?;

        // Validate column exists in index
        if !valid_columns.contains(col_name) {
            return Err(LimboError::ParseError(format!(
                "unknown column '{}' in weights. Valid columns: {}",
                col_name,
                columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }

        let weight: f32 = weight_str.parse().map_err(|_| {
            LimboError::ParseError(format!(
                "invalid weight value '{weight_str}' for column '{col_name}'. Expected a number (e.g., 2.0)",
            ))
        })?;
        if !weight.is_finite() || weight <= 0.0 {
            return Err(LimboError::ParseError(format!(
                "weight for column '{col_name}' must be finite and positive, got {weight}",
            )));
        }

        weights.insert(col_name.to_string(), weight);
    }

    Ok(weights)
}

/// Factory for creating FTS index attachments.
#[derive(Debug)]
pub struct FtsIndexMethod;

impl IndexMethod for FtsIndexMethod {
    fn attach(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        cfg: &IndexMethodConfiguration,
    ) -> Result<Arc<dyn IndexMethodAttachment>> {
        let attachment = FtsIndexAttachment::new(dialect, cfg.clone())?;
        Ok(Arc::new(attachment))
    }

    fn rename_column_in_with_clause(
        &self,
        with_clause: &mut [(ast::Name, Box<ast::Expr>)],
        from: &str,
        to: &str,
    ) -> Result<()> {
        let Some((_, value)) = with_clause
            .iter_mut()
            .find(|(key, _)| key.as_str().eq_ignore_ascii_case("weights"))
        else {
            return Ok(());
        };
        let ast::Expr::Literal(ast::Literal::String(weights)) = value.as_mut() else {
            return Ok(());
        };
        if let Some(renamed_weights) = rename_column_in_weights(weights, from, to)? {
            *weights = renamed_weights;
        }
        Ok(())
    }
}

/// Renames column `from` to `to` in a weights value like 'title=2.0,body=1.0'
/// Returns None if the weights do not name the column
fn rename_column_in_weights(weights: &str, from: &str, to: &str) -> Result<Option<String>> {
    let entries = split_weights(weights).collect::<Result<Vec<_>>>()?;
    if !entries
        .iter()
        .any(|(column, _)| column.eq_ignore_ascii_case(from))
    {
        return Ok(None);
    }
    let renamed: Vec<(&str, &str)> = entries
        .into_iter()
        .map(|(column, weight)| {
            if column.eq_ignore_ascii_case(from) {
                (to, weight)
            } else {
                (column, weight)
            }
        })
        .collect();
    let renamed_weights = format!(
        "'{}'",
        crate::util::escape_sql_string_literal(
            &renamed
                .iter()
                .map(|(column, weight)| format!("{column}={weight}"))
                .collect::<Vec<_>>()
                .join(",")
        )
    );
    if !split_weights(&renamed_weights)
        .collect::<Result<Vec<_>>>()
        .is_ok_and(|read_back| read_back == renamed)
    {
        return Err(LimboError::ParseError(format!(
            "cannot rename column {from} to \"{to}\": the name cannot be written in FTS weights"
        )));
    }
    Ok(Some(renamed_weights))
}

/// Splits a weights value like 'title=2.0, body=1.0' into (column, weight) pairs
fn split_weights(weights: &str) -> impl Iterator<Item = Result<(&str, &str)>> + '_ {
    weights
        .trim_matches(|c| c == '\'' || c == '"')
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (column, weight) = part.split_once('=').ok_or_else(|| {
                LimboError::ParseError(format!(
                    "invalid weight format '{part}'. Expected 'column=weight' (e.g., 'title=2.0')",
                ))
            })?;
            Ok((column.trim(), weight.trim()))
        })
}

/// The single cursor allowed to flush this FTS index for a given connection.
///
/// One statement can open two write cursors over the same index — a trigger
/// whose body writes the FTS-indexed table it fired on. Their buffered
/// deletes would tombstone the same postings twice and their buffers would
/// not see each other's documents, so the second writer is refused with an
/// error that aborts, and the statement rolls back cleanly.
///
/// The slot guards intra-statement reentrancy only. Cross-transaction
/// writers need no exclusion: they append disjoint segment rows (WAL mode
/// additionally serializes them through the pager write lock).
#[derive(Debug)]
struct FtsWriterSlot {
    connection: Weak<Connection>,
    cursor_instance: u64,
}

#[derive(Debug, Default)]
struct FtsRuntimeStats {
    /// Immutable segments built by this attachment (one per flush boundary).
    segment_builds: AtomicUsize,
    /// Searcher-cache lookups / hits / misses.
    read_cache_lookups: AtomicUsize,
    read_cache_hits: AtomicUsize,
    read_cache_misses: AtomicUsize,
    /// Segments whose chunks were loaded from backing storage (byte-cache
    /// misses).
    segment_loads: AtomicUsize,
    /// Segments a merge got, and segments a merge skipped because another
    /// merge held them.
    merge_segments_claimed: AtomicUsize,
    merge_segments_skipped: AtomicUsize,
}

/// Shared per-segment byte cache: segment id → resident file bytes.
///
/// A segment's bytes never change, so entries need no snapshot identity and
/// are shared by every connection. Uncommitted segments may be inserted by
/// their writing transaction: their ids are unguessable and only
/// discoverable through visible registry rows, so other snapshots can never
/// look them up; rollback purges them.
#[derive(Debug, Default)]
struct SegmentByteCache {
    /// Least recently used first. When a query looks up its segments in
    /// the same order as the previous query, each hit is at the front.
    /// `VecDeque::remove` then moves no other entry, but `Vec::remove`
    /// moves all of them.
    entries: VecDeque<(SegmentId, Arc<SegmentData>)>,
}

impl SegmentByteCache {
    fn total_bytes(&self) -> usize {
        self.entries.iter().fold(0usize, |total, (_, data)| {
            total.saturating_add(data.total_bytes)
        })
    }

    fn get(&mut self, id: &SegmentId) -> Option<Arc<SegmentData>> {
        if fts_max_retained_cache_bytes() == 0 {
            self.entries.clear();
            return None;
        }
        let position = self.entries.iter().position(|(entry, _)| entry == id)?;
        let entry = self
            .entries
            .remove(position)
            .expect("position() returned an index in the cache");
        let data = Arc::clone(&entry.1);
        self.entries.push_back(entry);
        Some(data)
    }

    fn put(&mut self, id: SegmentId, data: Arc<SegmentData>, budget: usize) {
        if budget == 0 {
            self.entries.clear();
            return;
        }
        self.entries.retain(|(entry, _)| *entry != id);
        self.entries.push_back((id, data));
        // Always keep the newest entry; evict older ones to fit the budget.
        while self.entries.len() > 1 && self.total_bytes() > budget {
            self.entries.pop_front();
        }
    }

    fn remove(&mut self, id: &SegmentId) {
        self.entries.retain(|(entry, _)| entry != id);
    }
}

/// Cache identity of one assembled searcher: the visible segment set with
/// each segment's tombstone state. Exact comparison — a wrong reuse would
/// silently produce wrong query results.
type SearcherKey = Vec<(SegmentId, u32, BTreeSet<u32>)>;

fn searcher_key(segments: &[LoadedSegment]) -> SearcherKey {
    let mut key: SearcherKey = segments
        .iter()
        .map(|segment| (segment.id(), segment.max_doc, segment.deleted.clone()))
        .collect();
    // `SegmentId` compares the bytes of the UUID. They sort in the same
    // order as `uuid_string()`, which is lowercase hex, and the sort then
    // makes no string for each comparison.
    key.sort_by_key(|(id, _, _)| *id);
    key
}

struct SearcherCacheEntry {
    key: SearcherKey,
    index: Index,
    reader: IndexReader,
    parser: Arc<tantivy::query::QueryParser>,
    rowid_readers: Arc<[Column<i64>]>,
}

#[derive(Default)]
struct SearcherCache {
    /// Least recently used first.
    entries: Vec<SearcherCacheEntry>,
}

impl SearcherCache {
    fn get(&mut self, key: &SearcherKey) -> Option<&SearcherCacheEntry> {
        if fts_max_retained_cache_bytes() == 0 {
            self.entries.clear();
            return None;
        }
        let position = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(position);
        self.entries.push(entry);
        self.entries.last()
    }

    fn put(&mut self, entry: SearcherCacheEntry) {
        if fts_max_retained_cache_bytes() == 0 {
            self.entries.clear();
            return;
        }
        self.entries.retain(|existing| existing.key != entry.key);
        self.entries.push(entry);
        while self.entries.len() > FTS_MAX_CACHED_SEARCHERS {
            self.entries.remove(0);
        }
    }

    fn purge_segments(&mut self, ids: &[SegmentId]) {
        self.entries
            .retain(|entry| !entry.key.iter().any(|(id, _, _)| ids.contains(id)));
    }
}

/// The fields of the documents of one FTS index.
struct FtsFields {
    /// The user-visible index name, for error messages.
    index_name: String,
    /// The Tantivy field of each indexed column.
    indexed: Vec<(IndexColumn, Field)>,
    /// The fields that the query parser searches.
    default: Vec<Field>,
    /// The boost of each field that has a weight in the WITH clause.
    boosts: Vec<(Field, f32)>,
    /// What each index column is, in index column order.
    roles: Vec<ColumnRole>,
    /// The filter columns' fast fields, by column name.
    filters: Vec<(String, Field)>,
    /// The event intervals column's fast field.
    intervals: Option<Field>,
    /// The sum column's four little-endian u64 limbs.
    sum: Option<[Field; 4]>,
    /// The tie column's two halves, high then low.
    tie: Option<[Field; 2]>,
    /// Every tokenizer name this index uses.
    tokenizer_names: Vec<String>,
}

/// Attachment-level shared state.
struct FtsShared {
    /// The schema objects of the index. They are here, and not in each cursor,
    /// because each query opens a cursor and the names in the objects do not
    /// change.
    store: FtsStore,
    /// The fields of the documents of the index. They are here for the same
    /// reason as `store`.
    fields: FtsFields,
    segment_bytes: Mutex<SegmentByteCache>,
    searchers: Mutex<SearcherCache>,
    /// The one cursor currently allowed to flush this index per connection.
    writer_slot: Mutex<Option<FtsWriterSlot>>,
    /// Throwaway index used only to mint `SegmentMeta` values for
    /// synthesized `meta.json` content.
    scratch: Mutex<Option<Index>>,
    /// Heuristic count of visible segments: bumped by segment-appending
    /// publishes, reset by merges, reconciled by every full registry scan.
    /// Only used to decide whether the write-path auto-merge should pay for
    /// the real scan — never for correctness (the merge recomputes the true
    /// visible set from its own snapshot). May drift on rollbacks or across
    /// processes; the next scan or merge corrects it.
    visible_segment_estimate: AtomicUsize,
    stats: FtsRuntimeStats,
    /// The admitted population a filtered query last counted, by segment set
    /// and filter, for the population query that follows it.
    population: Mutex<Option<((SearcherKey, String), FilteredPopulation)>>,
    /// What filters admitted of committed segments, by segment and filter.
    admitted: Mutex<AdmittedCache>,
}

/// What a filter admits of one segment, with the sums over it a query reads.
pub(crate) struct AdmittedSegment {
    pub(crate) bits: filter::DocBits,
    /// Per searched field, the admitted documents' field norms summed: the
    /// field's token count in BM25's statistics.
    pub(crate) tokens: Vec<(Field, u64)>,
    /// The admitted documents' `sum_field` values, summed as 256-bit wrapping
    /// little-endian limbs.
    pub(crate) sum: Option<[u64; 4]>,
}

/// A segment as a filter's admission reads it: its id, its document count
/// and its dead documents.
type AdmittedKey = ((SegmentId, u32, BTreeSet<u32>), String);

/// The bytes the admitted sets of an index are kept in. A filter admits a set
/// of every segment it reads, so a query under a filter it has read before
/// reads the set and its sums instead of evaluating the filter over every
/// document and summing every admitted document's field norms and values
/// again: work in proportion to the index, where the rest of a query is in
/// proportion to its terms' postings.
const ADMITTED_CACHE_BYTES: usize = 64 << 20;

/// Admitted sets, least recently used first.
#[derive(Default)]
struct AdmittedCache {
    entries: std::collections::VecDeque<(AdmittedKey, Arc<AdmittedSegment>, usize)>,
    bytes: usize,
}

impl AdmittedCache {
    fn get(&mut self, key: &AdmittedKey) -> Option<Arc<AdmittedSegment>> {
        let at = self.entries.iter().position(|(k, _, _)| k == key)?;
        let entry = self.entries.remove(at)?;
        let found = entry.1.clone();
        self.entries.push_back(entry);
        Some(found)
    }

    fn put(&mut self, key: AdmittedKey, value: Arc<AdmittedSegment>) {
        let bytes = value.bits.bytes() + key.1.len() + key.0 .2.len() * 16 + 64;
        if bytes > ADMITTED_CACHE_BYTES {
            return;
        }
        self.bytes += bytes;
        self.entries.push_back((key, value, bytes));
        while self.bytes > ADMITTED_CACHE_BYTES {
            let Some((_, _, freed)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= freed;
        }
    }
}

/// A filtered query's admitted population: its document count and, where the
/// index has a `sum_field`, the sum of its values.
#[derive(Debug, Clone, Copy)]
struct FilteredPopulation {
    documents: u64,
    sum: Option<[u8; 32]>,
}

impl std::fmt::Debug for FtsShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FtsShared").finish_non_exhaustive()
    }
}

impl FtsShared {
    fn new(fields: FtsFields) -> Self {
        Self {
            store: FtsStore::new(&fields.index_name),
            fields,
            segment_bytes: Mutex::default(),
            searchers: Mutex::default(),
            writer_slot: Mutex::default(),
            scratch: Mutex::default(),
            visible_segment_estimate: AtomicUsize::default(),
            stats: FtsRuntimeStats::default(),
            admitted: Mutex::default(),
            population: Mutex::default(),
        }
    }

    /// The scratch index exists because tantivy only hands out `SegmentMeta`
    /// values through an `Index`'s segment inventory
    /// (`Index::new_segment_meta`), and the read path needs one per visible
    /// segment to synthesize the `meta.json` a `SnapshotDirectory` serves.
    /// It is an empty in-RAM index with this attachment's schema: nothing is
    /// ever written to or read from it, and one instance is shared by every
    /// cursor of the attachment.
    fn scratch_index(&self, schema: &Schema) -> Result<Index> {
        let mut scratch = self.scratch.lock();
        if let Some(index) = scratch.as_ref() {
            return Ok(index.clone());
        }
        let index = Index::create(
            RamDirectory::create(),
            schema.clone(),
            IndexSettings::default(),
        )
        .map_err(|e| LimboError::InternalError(format!("FTS scratch index: {e}")))?;
        *scratch = Some(index.clone());
        Ok(index)
    }
}

/// FTS index attachment that holds configuration and creates cursors.
#[derive(Debug)]
pub struct FtsIndexAttachment {
    /// Internal configuration
    cfg: IndexMethodConfiguration,
    /// Tantivy schema for the FTS index
    schema: Schema,
    /// Tantivy field for the rowid column
    rowid_field: Field,
    /// Tantivy fields for the document identity
    identity_hi_field: Field,
    identity_lo_field: Field,
    /// Parsed query patterns for FTS queries
    patterns: Vec<Select>,
    /// (min_gram, max_gram) for the ngram tokenizer, from the WITH clause
    /// `min_gram`/`max_gram` keys. [DEFAULT_NGRAM_WINDOW] unless configured.
    ngram_window: (usize, usize),
    /// What BM25's average document length is multiplied by, from the WITH clause
    /// `length_scale` key (see [`Lengthened`]); 1 unless configured.
    length_scale: f32,
    shared: Arc<FtsShared>,
}

/// Supported tokenizer names for FTS indexes
const SUPPORTED_TOKENIZERS: &[&str] = &[
    "default",    // Tantivy default: lowercase + punctuation split + 40 char limit
    "en_stem",    // Like default, plus English stemming ("running" matches "runs")
    "ru_stem",    // Lowercase and apply Russian Snowball stemming
    "raw",        // No tokenization - exact match only
    "simple",     // Basic whitespace/punctuation split
    "whitespace", // Split on whitespace only
    "ngram",      // N-gram tokenizer (2-3 chars by default)
];

#[derive(Clone)]
struct RussianYoToYeFilter;

impl TokenFilter for RussianYoToYeFilter {
    type Tokenizer<T: Tokenizer> = RussianYoToYeFilterWrapper<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> Self::Tokenizer<T> {
        RussianYoToYeFilterWrapper {
            tokenizer,
            buffer: String::new(),
        }
    }
}

#[derive(Clone)]
struct RussianYoToYeFilterWrapper<T> {
    tokenizer: T,
    buffer: String,
}

impl<T: Tokenizer> Tokenizer for RussianYoToYeFilterWrapper<T> {
    type TokenStream<'a> = RussianYoToYeTokenStream<'a, T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.buffer.clear();
        RussianYoToYeTokenStream {
            buffer: &mut self.buffer,
            tail: self.tokenizer.token_stream(text),
        }
    }
}

struct RussianYoToYeTokenStream<'a, T> {
    buffer: &'a mut String,
    tail: T,
}

impl<T: TokenStream> TokenStream for RussianYoToYeTokenStream<'_, T> {
    fn advance(&mut self) -> bool {
        if !self.tail.advance() {
            return false;
        }
        let text = &self.tail.token().text;
        if text.contains('ё') || text.contains('Ё') {
            self.buffer.clear();
            for character in text.chars() {
                self.buffer.push(if matches!(character, 'ё' | 'Ё') {
                    'е'
                } else {
                    character
                });
            }
            std::mem::swap(&mut self.tail.token_mut().text, self.buffer);
        }
        true
    }

    fn token(&self) -> &Token {
        self.tail.token()
    }

    fn token_mut(&mut self) -> &mut Token {
        self.tail.token_mut()
    }
}

/// Supported keys in the WITH clause of an FTS index
const SUPPORTED_WITH_KEYS: &[&str] = &[
    "tokenizer",
    "weights",
    "min_gram",
    "max_gram",
    "json_fields",
    "json_tokenizer",
    "tokenizers",
    "filter_fields",
    "interval_field",
    "sum_field",
    "tie_field",
    "length_scale",
];

/// A statistics provider whose average document length is `scale` times its inner one's.
///
/// tantivy's BM25 fixes k1 at 1.2 and b at 0.75 and normalizes a term's frequency by
/// `k1 * (1 - b + b * length / average)`. Scaling the average by `c` leaves the constant part
/// at 0.3 and divides the length part by `c`: the scoring of k1 = 0.3 + 0.9 / c and
/// b = (0.9 / c) / k1. At 3 that is k1 0.6, b 0.5.
struct Lengthened<'a> {
    inner: &'a dyn tantivy::query::Bm25StatisticsProvider,
    scale: f32,
}

impl tantivy::query::Bm25StatisticsProvider for Lengthened<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        let tokens = self.inner.total_num_tokens(field)?;
        // Never down to none while there are tokens: an average length of zero has no score.
        Ok(if self.scale == 1.0 || tokens == 0 {
            tokens
        } else {
            ((tokens as f64 * f64::from(self.scale)).round() as u64).max(1)
        })
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        self.inner.total_num_docs()
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        self.inner.doc_freq(term)
    }
}

/// Ngram window used when `min_gram`/`max_gram` are not given.
const DEFAULT_NGRAM_WINDOW: (usize, usize) = (2, 3);

impl FtsIndexAttachment {
    #[aristo::intent(
        "Every WITH clause key this constructor accepts is also consumed by it: \
         a key outside the supported list is an error, and lookups go through \
         one case-folded map so a mis-cased key cannot slip past. Adding a key \
         to the supported list without reading it from that map recreates the \
         accepted-but-ignored failure this guards against — the DDL succeeds \
         but the index silently gets different semantics than it asked for.",
        verify = "neural",
        id = "fts_with_keys_all_validated_and_consumed"
    )]
    pub fn new(
        dialect: &dyn crate::dialect::Dialect,
        cfg: IndexMethodConfiguration,
    ) -> Result<Self> {
        // Before the patterns are built from the searched columns: with none, they would be SQL that
        // does not parse, and the error would say so, not what is wrong with the index.
        let values = value_column_names(&cfg);
        if cfg.columns.first().is_some_and(|c| values.contains(&c.name)) {
            return Err(LimboError::ParseError(
                "an FTS index needs at least one searched column before its filter columns".into(),
            ));
        }
        let pattern_sql = query_pattern_sql(&cfg);
        let patterns = parse_patterns(
            dialect,
            &pattern_sql.iter().map(String::as_str).collect::<Vec<_>>(),
        )?;
        Self::with_patterns(cfg, patterns)
    }

    /// Build the attachment with already parsed query patterns, in the
    /// order of [`query_pattern_sql`].
    fn with_patterns(cfg: IndexMethodConfiguration, patterns: Vec<Select>) -> Result<Self> {
        // Validate WITH clause keys the same way bad values are validated:
        // a typo like `tokenzier` must be an error, not a silently different
        // index. Keys are matched case-insensitively.
        let mut parameters: HashMap<&UncasedStr, &Value> = HashMap::default();
        for (key, value) in &cfg.parameters {
            let key_uncased = UncasedStr::new(key);
            if !SUPPORTED_WITH_KEYS
                .iter()
                .any(|supported| UncasedStr::new(supported) == key_uncased)
            {
                return Err(LimboError::ParseError(format!(
                    "unsupported FTS WITH parameter '{}'. Supported parameters: {}",
                    key,
                    SUPPORTED_WITH_KEYS.join(", ")
                )));
            }
            if parameters.insert(key_uncased, value).is_some() {
                return Err(LimboError::ParseError(format!(
                    "duplicate FTS WITH parameter '{key}'"
                )));
            }
        }

        // Parse tokenizer from WITH clause parameters, default to "default"
        // The parser may include surrounding quotes in the value, so we strip them
        let tokenizer_name = parameters
            .get(UncasedStr::new("tokenizer"))
            .and_then(|v| match v {
                Value::Text(t) => {
                    let s = t.to_string();
                    // Strip surrounding single or double quotes if present
                    let trimmed = s.trim_matches(|c| c == '\'' || c == '"');
                    Some(trimmed.to_string())
                }
                _ => None,
            })
            .unwrap_or_else(|| "default".to_string());

        // Validate tokenizer name
        if !tokenizer_known(&tokenizer_name) {
            return Err(LimboError::ParseError(format!(
                "unsupported FTS tokenizer '{}'. Supported tokenizers: {}, or one registered with register_tokenizer",
                tokenizer_name,
                SUPPORTED_TOKENIZERS.join(", ")
            )));
        }

        let json_columns = parse_json_fields(
            parameters.get(UncasedStr::new("json_fields")).copied(),
            &cfg.columns,
        )?;
        let json_tokenizer = match parameters.get(UncasedStr::new("json_tokenizer")) {
            None => tokenizer_name.as_str(),
            Some(Value::Text(value)) => {
                if json_columns.is_empty() {
                    return Err(LimboError::ParseError(
                        "FTS json_tokenizer requires json_fields".into(),
                    ));
                }
                value.as_str().trim_matches(|c| c == '\'' || c == '"')
            }
            Some(_) => {
                return Err(LimboError::ParseError(
                    "FTS json_tokenizer must be text".into(),
                ))
            }
        };
        if !tokenizer_known(json_tokenizer) {
            return Err(LimboError::ParseError(format!(
                "unsupported FTS json_tokenizer '{json_tokenizer}'"
            )));
        }
        let filter_columns: Vec<String> = parse_column_list(
            parameters.get(UncasedStr::new("filter_fields")).copied(),
            &cfg.columns,
            "filter_fields",
        )?;
        let interval_columns = parse_column_list(
            parameters.get(UncasedStr::new("interval_field")).copied(),
            &cfg.columns,
            "interval_field",
        )?;
        if interval_columns.len() > 1 {
            return Err(LimboError::ParseError(
                "FTS interval_field names one column".into(),
            ));
        }
        let interval_column = interval_columns.into_iter().next();
        let sum_columns = parse_column_list(
            parameters.get(UncasedStr::new("sum_field")).copied(),
            &cfg.columns,
            "sum_field",
        )?;
        if sum_columns.len() > 1 {
            return Err(LimboError::ParseError(
                "FTS sum_field names one column".into(),
            ));
        }
        let sum_column = sum_columns.into_iter().next();
        let tie_columns = parse_column_list(
            parameters.get(UncasedStr::new("tie_field")).copied(),
            &cfg.columns,
            "tie_field",
        )?;
        if tie_columns.len() > 1 {
            return Err(LimboError::ParseError(
                "FTS tie_field names one column".into(),
            ));
        }
        let tie_column = tie_columns.into_iter().next();
        let column_tokenizers = parse_column_tokenizers(
            parameters.get(UncasedStr::new("tokenizers")).copied(),
            &cfg.columns,
        )?;
        let is_value_column = |name: &str| {
            filter_columns.iter().any(|c| c == name)
                || interval_column.as_deref() == Some(name)
                || sum_column.as_deref() == Some(name)
                || tie_column.as_deref() == Some(name)
        };
        if let Some(name) = &tie_column {
            if filter_columns.contains(name)
                || interval_column.as_deref() == Some(name.as_str())
                || sum_column.as_deref() == Some(name.as_str())
                || json_columns.contains(name)
                || column_tokenizers.contains_key(name)
            {
                return Err(LimboError::ParseError(format!(
                    "FTS column '{name}' cannot be both the tie field and another kind of column"
                )));
            }
        }
        if let Some(name) = &sum_column {
            if filter_columns.contains(name)
                || interval_column.as_deref() == Some(name.as_str())
                || json_columns.contains(name)
                || column_tokenizers.contains_key(name)
            {
                return Err(LimboError::ParseError(format!(
                    "FTS column '{name}' cannot be both the sum field and another kind of column"
                )));
            }
        }
        for name in &filter_columns {
            if interval_column.as_deref() == Some(name.as_str())
                || json_columns.contains(name)
                || column_tokenizers.contains_key(name)
            {
                return Err(LimboError::ParseError(format!(
                    "FTS column '{name}' cannot be both a filter and a searched column"
                )));
            }
        }
        if let Some(name) = &interval_column {
            if json_columns.contains(name) || column_tokenizers.contains_key(name) {
                return Err(LimboError::ParseError(format!(
                    "FTS column '{name}' cannot be both the interval field and a searched column"
                )));
            }
        }
        // Searched columns come first: a query's selected fields are numbered
        // by their position among the index columns.
        let first_value = cfg.columns.iter().position(|c| is_value_column(&c.name));
        if let Some(first_value) = first_value {
            if first_value == 0 {
                return Err(LimboError::ParseError(
                    "an FTS index needs at least one searched column before its filter columns"
                        .into(),
                ));
            }
            if cfg.columns[first_value..]
                .iter()
                .any(|c| !is_value_column(&c.name))
            {
                return Err(LimboError::ParseError(
                    "FTS searched columns must come before the filter and interval columns".into(),
                ));
            }
        }
        for tokenizer in column_tokenizers.values() {
            if !tokenizer_known(tokenizer) {
                return Err(LimboError::ParseError(format!(
                    "unsupported FTS tokenizer '{tokenizer}' in tokenizers: it is neither built in nor registered"
                )));
            }
        }

        // Parse the ngram window: WITH (tokenizer = 'ngram', min_gram = 1, max_gram = 3)
        let parse_gram = |key: &str| -> Result<Option<usize>> {
            let Some(value) = parameters.get(UncasedStr::new(key)) else {
                return Ok(None);
            };
            match value {
                Value::Numeric(crate::numeric::Numeric::Integer(v)) if *v >= 1 => {
                    Ok(Some(usize::try_from(*v).expect("checked to be positive")))
                }
                _ => Err(LimboError::ParseError(format!(
                    "FTS WITH parameter '{key}' must be a positive integer"
                ))),
            }
        };
        let min_gram = parse_gram("min_gram")?;
        let max_gram = parse_gram("max_gram")?;
        if (min_gram.is_some() || max_gram.is_some())
            && tokenizer_name != "ngram"
            && json_tokenizer != "ngram"
        {
            return Err(LimboError::ParseError(
                "FTS min_gram and max_gram require tokenizer = 'ngram' or json_tokenizer = 'ngram'"
                    .into(),
            ));
        }
        let ngram_window = (
            min_gram.unwrap_or(DEFAULT_NGRAM_WINDOW.0),
            max_gram.unwrap_or(DEFAULT_NGRAM_WINDOW.1),
        );
        if ngram_window.0 > ngram_window.1 {
            return Err(LimboError::ParseError(format!(
                "FTS ngram window is invalid: min_gram ({}) is greater than max_gram ({})",
                ngram_window.0, ngram_window.1
            )));
        }

        let length_scale = match parameters.get(UncasedStr::new("length_scale")) {
            None => 1.0,
            Some(value) => {
                let scale = match value {
                    Value::Numeric(crate::numeric::Numeric::Integer(i)) => *i as f64,
                    Value::Numeric(crate::numeric::Numeric::Float(f)) => f64::from(*f),
                    Value::Text(text) => text.as_str().trim().parse().unwrap_or(f64::NAN),
                    _ => f64::NAN,
                };
                if !(scale.is_finite() && (0.01..=100.0).contains(&scale)) {
                    return Err(LimboError::ParseError(
                        "FTS length_scale is a number from 0.01 to 100".into(),
                    ));
                }
                scale as f32
            }
        };

        // Parse field weights from WITH clause: weights='body=2.0,title=1.0'
        let field_weights = if let Some(weights_value) = parameters.get(UncasedStr::new("weights"))
        {
            let weights_str = match weights_value {
                Value::Text(t) => t.as_str(),
                _ => "",
            };
            parse_field_weights(weights_str, &cfg.columns)?
        } else {
            HashMap::default()
        };

        // Tantivy panics on these names, so refuse them here
        for col in &cfg.columns {
            if !tantivy::schema::is_valid_field_name(&col.name)
                || [ROWID_FIELD, IDENTITY_HI_FIELD, IDENTITY_LO_FIELD].contains(&col.name.as_str())
            {
                return Err(LimboError::ParseError(format!(
                    "FTS cannot index a column named \"{}\": the name must not be empty, start with '-', or be one of {ROWID_FIELD}, {IDENTITY_HI_FIELD}, {IDENTITY_LO_FIELD}",
                    col.name
                )));
            }
        }

        // Build Tantivy schema (no Directory or Index creation yet)
        let mut schema_builder = Schema::builder();

        // Use FAST field for rowid to enable efficient columnar access during query result retrieval.
        // This avoids loading full documents from the .store file just to get the rowid.
        let rowid_field = schema_builder.add_i64_field(
            ROWID_FIELD,
            tantivy::schema::INDEXED | tantivy::schema::FAST,
        );
        let identity_hi_field =
            schema_builder.add_u64_field(IDENTITY_HI_FIELD, tantivy::schema::FAST);
        let identity_lo_field =
            schema_builder.add_u64_field(IDENTITY_LO_FIELD, tantivy::schema::FAST);

        let mut indexed_fields = Vec::with_capacity(cfg.columns.len());
        let mut roles = Vec::with_capacity(cfg.columns.len());
        let mut filter_fields = Vec::new();
        let mut interval_field = None;
        let mut sum_field: Option<[Field; 4]> = None;
        let mut tie_field: Option<[Field; 2]> = None;
        let mut tokenizer_names: Vec<String> = vec![tokenizer_name.clone()];
        if !json_columns.is_empty() {
            tokenizer_names.push(json_tokenizer.to_string());
        }
        for col in &cfg.columns {
            if filter_columns.contains(&col.name) {
                let field = schema_builder.add_i64_field(&col.name, tantivy::schema::FAST);
                filter_fields.push((col.name.clone(), field));
                roles.push(ColumnRole::Filter(field));
                continue;
            }
            if tie_column.as_deref() == Some(col.name.as_str()) {
                let halves = [0, 1].map(|half| {
                    schema_builder
                        .add_u64_field(&format!("{}__tie{half}", col.name), tantivy::schema::FAST)
                });
                tie_field = Some(halves);
                roles.push(ColumnRole::Tie(halves));
                continue;
            }
            if sum_column.as_deref() == Some(col.name.as_str()) {
                let limbs = [0, 1, 2, 3].map(|limb| {
                    schema_builder
                        .add_u64_field(&format!("{}__sum{limb}", col.name), tantivy::schema::FAST)
                });
                sum_field = Some(limbs);
                roles.push(ColumnRole::Sum(limbs));
                continue;
            }
            if interval_column.as_deref() == Some(col.name.as_str()) {
                let field = schema_builder.add_bytes_field(&col.name, tantivy::schema::FAST);
                interval_field = Some(field);
                roles.push(ColumnRole::Intervals(field));
                continue;
            }
            let is_json = json_columns.contains(&col.name);
            let tokenizer = if is_json {
                json_tokenizer
            } else if let Some(tokenizer) = column_tokenizers.get(&col.name) {
                tokenizer_names.push(tokenizer.clone());
                tokenizer.as_str()
            } else {
                &tokenizer_name
            };
            roles.push(ColumnRole::Text(indexed_fields.len()));
            let indexing = TextFieldIndexing::default()
                .set_tokenizer(tokenizer)
                .set_index_option(IndexRecordOption::WithFreqsAndPositions);
            let field = if is_json {
                let options = JsonObjectOptions::default()
                    .set_indexing_options(indexing)
                    .set_fast(None);
                schema_builder.add_json_field(&col.name, options)
            } else {
                schema_builder.add_text_field(
                    &col.name,
                    TextOptions::default().set_indexing_options(indexing),
                )
            };
            indexed_fields.push((col.clone(), field));
        }

        let schema = schema_builder.build();
        let default = indexed_fields.iter().map(|(_, f)| *f).collect();
        let boosts = indexed_fields
            .iter()
            .filter_map(|(col, field)| field_weights.get(&col.name).map(|&boost| (*field, boost)))
            .collect();
        tokenizer_names.sort();
        tokenizer_names.dedup();
        let shared = Arc::new(FtsShared::new(FtsFields {
            index_name: cfg.index_name.clone(),
            indexed: indexed_fields,
            default,
            boosts,
            roles,
            filters: filter_fields,
            intervals: interval_field,
            sum: sum_field,
            tie: tie_field,
            tokenizer_names,
        }));

        Ok(Self {
            cfg,
            schema,
            rowid_field,
            identity_hi_field,
            identity_lo_field,
            patterns,
            ngram_window,
            length_scale,
            shared,
        })
    }
}

/// The columns of `cfg` that hold values a query filters or sums by rather than text it
/// searches: named by `filter_fields`, `interval_field`, `sum_field` or `tie_field`. A parameter
/// that does not parse names none here; the attachment reports it when it is built.
fn value_column_names(cfg: &IndexMethodConfiguration) -> HashSet<String> {
    let mut names = HashSet::default();
    for (key, value) in &cfg.parameters {
        let key = UncasedStr::new(key);
        for parameter in ["filter_fields", "interval_field", "sum_field", "tie_field"] {
            if key == UncasedStr::new(parameter) {
                names.extend(
                    parse_column_list(Some(value), &cfg.columns, parameter).unwrap_or_default(),
                );
            }
        }
    }
    names
}

/// The SQL of the query patterns of an FTS index on `cfg`, more specific
/// patterns first, over its searched columns.
fn query_pattern_sql(cfg: &IndexMethodConfiguration) -> Vec<String> {
    let values = value_column_names(cfg);
    let cols = cfg
        .columns
        .iter()
        .filter(|c| !values.contains(&c.name))
        .map(|c| crate::util::quote_identifier(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let table = crate::util::quote_identifier(&cfg.table_name);
    let score = format!("fts_score({cols}, ?1) as score FROM {table}");
    let fts_match = format!("WHERE fts_match({cols}, ?1)");
    let mut patterns = vec![
        // 0: score with ORDER BY DESC LIMIT
        format!("SELECT fts_score({cols}, ?) as score FROM {table} ORDER BY score DESC LIMIT ?"),
        // 1: combined + ORDER BY DESC + LIMIT (most specific)
        format!("SELECT {score} {fts_match} ORDER BY score DESC LIMIT ?"),
        // 2: combined + ORDER BY DESC (no LIMIT)
        format!("SELECT {score} {fts_match} ORDER BY score DESC"),
        // 3: combined + LIMIT (no ORDER BY)
        format!("SELECT {score} {fts_match} LIMIT ?"),
        // 4: combined (no ORDER BY, no LIMIT)
        format!("SELECT {score} {fts_match}"),
        // 5: match + LIMIT
        format!("SELECT * FROM {table} WHERE fts_match({cols}, ?) LIMIT ?"),
        // 6: match (no LIMIT)
        format!("SELECT * FROM {table} WHERE fts_match({cols}, ?)"),
        // 7: score over the documents a filter admits, every BM25 statistic counted over that
        // set.
        format!(
            "SELECT fts_filtered_score({cols}, ?1, ?2) as score FROM {table} ORDER BY score DESC LIMIT ?"
        ),
        // 8: the population a filter admits, one row.
        format!(
            "SELECT fts_filtered_population({cols}, ?1) as population FROM {table} ORDER BY population DESC LIMIT ?"
        ),
    ];
    // 9: the most any document could score for a query, one row.
    patterns.push(format!(
        "SELECT fts_ceiling({cols}, ?1) as ceiling FROM {table} ORDER BY ceiling DESC LIMIT ?"
    ));
    // 10 (inspection builds only): the visible segments, their tombstones, and whether a term is
    // in any term dictionary.
    #[cfg(any(test, feature = "fts_inspect"))]
    patterns.push(format!(
        "SELECT fts_segments({cols}, ?1) as report FROM {table} ORDER BY report DESC LIMIT ?"
    ));
    patterns
}

fn parse_json_fields(value: Option<&Value>, columns: &[IndexColumn]) -> Result<HashSet<String>> {
    let mut names = HashSet::default();
    let Some(value) = value else {
        return Ok(names);
    };
    let Value::Text(value) = value else {
        return Err(LimboError::ParseError(
            "FTS json_fields must be a comma-separated list of indexed columns".into(),
        ));
    };
    let value = value.as_str().trim_matches(|c| c == '\'' || c == '"');
    for name in value.split(',').map(str::trim) {
        if name.is_empty() {
            return Err(LimboError::ParseError(
                "empty column name in FTS json_fields".into(),
            ));
        }
        let column = columns
            .iter()
            .find(|col| col.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| LimboError::ParseError(format!("unknown FTS JSON column '{name}'")))?;
        if !names.insert(column.name.clone()) {
            return Err(LimboError::ParseError(format!(
                "duplicate FTS JSON column '{name}'"
            )));
        }
    }
    Ok(names)
}

/// A comma-separated list of index columns from a WITH value; empty when the
/// key is absent.
fn parse_column_list(
    value: Option<&Value>,
    columns: &[IndexColumn],
    key: &str,
) -> Result<Vec<String>> {
    let mut names = Vec::new();
    let Some(value) = value else {
        return Ok(names);
    };
    let Value::Text(value) = value else {
        return Err(LimboError::ParseError(format!(
            "FTS {key} must be a comma-separated list of indexed columns"
        )));
    };
    let value = value.as_str().trim_matches(|c| c == '\'' || c == '"');
    for name in value.split(',').map(str::trim) {
        let column = columns
            .iter()
            .find(|col| col.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| LimboError::ParseError(format!("unknown FTS {key} column '{name}'")))?;
        if names.contains(&column.name) {
            return Err(LimboError::ParseError(format!(
                "duplicate FTS {key} column '{name}'"
            )));
        }
        names.push(column.name.clone());
    }
    Ok(names)
}

/// `tokenizers = 'col=name,col2=name2'`: a tokenizer for each named column.
fn parse_column_tokenizers(
    value: Option<&Value>,
    columns: &[IndexColumn],
) -> Result<HashMap<String, String>> {
    let mut tokenizers = HashMap::default();
    let Some(value) = value else {
        return Ok(tokenizers);
    };
    let Value::Text(value) = value else {
        return Err(LimboError::ParseError(
            "FTS tokenizers must be text of the form 'column=tokenizer,...'".into(),
        ));
    };
    let value = value.as_str().trim_matches(|c| c == '\'' || c == '"');
    for entry in value.split(',').map(str::trim) {
        let (name, tokenizer) = entry.split_once('=').ok_or_else(|| {
            LimboError::ParseError(format!(
                "FTS tokenizers entry '{entry}' is not column=tokenizer"
            ))
        })?;
        let (name, tokenizer) = (name.trim(), tokenizer.trim());
        let column = columns
            .iter()
            .find(|col| col.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                LimboError::ParseError(format!("unknown FTS tokenizers column '{name}'"))
            })?;
        if tokenizer.is_empty()
            || tokenizers
                .insert(column.name.clone(), tokenizer.to_string())
                .is_some()
        {
            return Err(LimboError::ParseError(format!(
                "FTS tokenizers names column '{name}' twice or with no tokenizer"
            )));
        }
    }
    Ok(tokenizers)
}

impl IndexMethodAttachment for FtsIndexAttachment {
    fn definition<'a>(&'a self) -> IndexMethodDefinition<'a> {
        IndexMethodDefinition {
            method_name: FTS_INDEX_METHOD_NAME,
            table_name: &self.cfg.table_name,
            index_name: &self.cfg.index_name,
            patterns: &self.patterns,
            backing_btree: false,
            // Unordered match queries stream directly from Tantivy scorers.
            // UPDATE/DELETE must therefore collect stable rowids before writes.
            results_materialized: false,
            filtered_queries: false,
            mvcc_support: super::IndexMethodMvccSupport::TransactionalBackingStore,
            optimize_in_steps: false,
        }
    }

    fn init(&self) -> Result<Box<dyn IndexMethodCursor>> {
        Ok(Box::new(FtsCursor::new(self)))
    }

    fn backing_schema(&self) -> BackingSchema {
        FtsStore::new(&self.cfg.index_name).schema
    }

    fn result_column(
        &self,
        pattern: &ast::Expr,
        parameters: &HashMap<i32, ast::Expr>,
    ) -> Option<Box<ast::Expr>> {
        let mut result = crate::util::try_substitute_parameters(pattern, parameters)?;
        let ast::Expr::FunctionCall { name, args, .. } = result.as_mut() else {
            return Some(result);
        };
        let trailing = if name.as_str().eq_ignore_ascii_case("fts_score")
            || name
                .as_str()
                .eq_ignore_ascii_case("fts_filtered_population")
            || name.as_str().eq_ignore_ascii_case("fts_ceiling")
            || name.as_str().eq_ignore_ascii_case("fts_segments")
        {
            1
        } else if name.as_str().eq_ignore_ascii_case("fts_filtered_score") {
            2
        } else {
            return Some(result);
        };
        let ast::Expr::Literal(ast::Literal::String(fields)) =
            parameters.get(&crate::util::FTS_FIELD_PARAMETER)?
        else {
            return None;
        };
        let mut selected = Vec::new();
        for field in fields.trim_matches('\'').split(',') {
            selected.push(args.get(field.parse::<usize>().ok()?)?.clone());
        }
        selected.extend(args[args.len().checked_sub(trailing)?..].iter().cloned());
        *args = selected;
        Some(result)
    }

    fn rename_column(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        from: &str,
        to: &str,
    ) -> Result<Option<Arc<dyn IndexMethodAttachment>>> {
        if !self
            .cfg
            .columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(from))
        {
            return Ok(None);
        }
        let mut cfg = self.cfg.clone();
        for column in &mut cfg.columns {
            if column.name.eq_ignore_ascii_case(from) {
                column.name = to.to_string();
            }
        }
        if let Some((_, Value::Text(weights))) = cfg
            .parameters
            .iter_mut()
            .find(|(key, _)| key.eq_ignore_ascii_case("weights"))
        {
            if let Some(renamed_weights) = rename_column_in_weights(weights.as_str(), from, to)? {
                *weights = crate::types::Text::new(renamed_weights);
            }
        }
        Ok(Some(Arc::new(FtsIndexAttachment::new(dialect, cfg)?)))
    }
}

/// Pattern indices for FTS queries
const FTS_PATTERN_SCORE: i64 = 0;
const FTS_PATTERN_COMBINED_ORDERED_LIMIT: i64 = 1;
const FTS_PATTERN_COMBINED_ORDERED: i64 = 2;
const FTS_PATTERN_COMBINED_LIMIT: i64 = 3;
const FTS_PATTERN_COMBINED: i64 = 4;
pub(crate) const FTS_PATTERN_MATCH_LIMIT: i64 = 5;
pub(crate) const FTS_PATTERN_MATCH: i64 = 6;
pub(crate) const FTS_PATTERN_FILTERED_SCORE: i64 = 7;
pub(crate) const FTS_PATTERN_FILTERED_POPULATION: i64 = 8;
pub(crate) const FTS_PATTERN_CEILING: i64 = 9;
pub(crate) const FTS_PATTERN_SEGMENTS: i64 = 10;

/// A `rowid_among` blob names few of a segment's documents when it names at
/// most one in this many of them: the named documents are then found by
/// their rowid terms and the query is moved to each of them, where the
/// scorers would otherwise report every match only to have it turned away,
/// with no threshold to prune by until `limit` are kept. Measured on 590,118
/// documents, a ten-word query, the best 50, ids spread evenly: naming 10,
/// 150, 500 and 5,000 took 0.7, 0.8, 1.2 and 5.7 ms in one segment (every
/// match reported and tested: 6.4, 7.5, 7.8 and 3.5 ms), and 0.6, 1.8, 5.5
/// and 3.5 ms across the segments a bulk load left, where each id is looked
/// up once a segment.
const AMONG_FEW: u64 = 32;

/// A parsed query as a sum of terms, where it is one and nothing else: one
/// term, or a boolean query of `should` terms of which one must match. A
/// repeated term stands as often as it is written. Any other query (a boost,
/// a phrase, a required or excluded clause, a nested one) is none.
fn sum_of(query: &dyn Query) -> Option<sum::Sum> {
    use tantivy::query::{BooleanQuery, Occur, TermQuery};
    let terms: Vec<&TermQuery> = if let Some(term) = query.downcast_ref::<TermQuery>() {
        vec![term]
    } else if let Some(boolean) = query.downcast_ref::<BooleanQuery>() {
        if boolean.clauses().is_empty() || boolean.get_minimum_number_should_match() != 1 {
            return None;
        }
        let mut terms = Vec::with_capacity(boolean.clauses().len());
        for (occur, clause) in boolean.clauses() {
            match (occur, clause.downcast_ref::<TermQuery>()) {
                (Occur::Should, Some(term)) => terms.push(term),
                _ => return None,
            }
        }
        terms
    } else {
        return None;
    };
    let clauses = terms
        .into_iter()
        .map(|term| sum::Clause {
            term: term.term().clone(),
            required: false,
        })
        .collect();
    Some(sum::Sum {
        clauses,
        gate: None,
    })
}

/// The documents a blob names in one segment, ascending, as a doc set a
/// query's scorer is intersected with. It scores nothing.
struct NamedDocs {
    docs: Vec<tantivy::DocId>,
    at: usize,
}

impl DocSet for NamedDocs {
    fn advance(&mut self) -> tantivy::DocId {
        self.at = (self.at + 1).min(self.docs.len());
        self.doc()
    }

    fn seek(&mut self, target: tantivy::DocId) -> tantivy::DocId {
        self.at += self.docs[self.at..].partition_point(|&doc| doc < target);
        self.doc()
    }

    fn doc(&self) -> tantivy::DocId {
        self.docs.get(self.at).copied().unwrap_or(TERMINATED)
    }

    fn size_hint(&self) -> u32 {
        self.docs.len() as u32
    }
}

impl Scorer for NamedDocs {
    fn score(&mut self) -> f32 {
        0.0
    }
}

/// One hit of a scored query cut at a limit. A better hit has the higher
/// score, then the lower tie key, then the lower rowid (a document with none
/// last), so the heap's minimum is the hit a better one displaces. Nothing
/// in the order is a segment's or a document's place in the index, so the
/// same rows give the same hits in the same order however they were written.
#[derive(Debug, Clone, Copy)]
struct ScoredHit {
    score: f32,
    key: (u64, u64),
    rowid: Option<i64>,
    segment_ord: u32,
    doc: tantivy::DocId,
}

impl ScoredHit {
    /// The row the hit is, or the error of a document indexed without one.
    fn row(&self) -> Result<i64> {
        self.rowid
            .ok_or_else(|| LimboError::InternalError("FTS: rowid fast field missing value".into()))
    }
}

impl PartialEq for ScoredHit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for ScoredHit {}

impl PartialOrd for ScoredHit {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoredHit {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let rowid = |hit: &Self| hit.rowid.map_or((1, 0), |rowid| (0, rowid));
        self.score
            .total_cmp(&other.score)
            .then((other.key, rowid(other)).cmp(&(self.key, rowid(self))))
    }
}

/// The lowest score tantivy's pruning scorers must still report once `limit`
/// hits are kept: one step below the lowest kept score, so a document tied
/// with it is still seen and enters when it orders before it. Every score
/// until then.
fn floor_of(best: &std::collections::BinaryHeap<std::cmp::Reverse<ScoredHit>>, limit: usize) -> f32 {
    if best.len() < limit {
        return f32::MIN;
    }
    best.peek().map_or(f32::MIN, |hit| hit.0.score.next_down())
}

/// A segment's tie keys: the tie field's two columns, or none where hits
/// tie by rowid alone.
enum TieKeys {
    Field(Column<u64>, Column<u64>),
    Rowid,
}

impl TieKeys {
    fn key(&self, doc: tantivy::DocId) -> (u64, u64) {
        match self {
            Self::Field(high, low) => match (high.first(doc), low.first(doc)) {
                (Some(high), Some(low)) => (high, low),
                _ => (u64::MAX, u64::MAX),
            },
            Self::Rowid => (0, 0),
        }
    }
}

/// Parse a query string within the length and nesting bounds that keep
/// Tantivy's recursive parser linear and off the stack's edge.
fn parse_bounded_query(
    parser: &tantivy::query::QueryParser,
    query_str: &str,
) -> Result<Box<dyn Query>> {
    if query_str.len() > FTS_MAX_QUERY_BYTES {
        return Err(LimboError::InternalError(format!(
            "FTS query is too long ({} bytes; the limit is {FTS_MAX_QUERY_BYTES})",
            query_str.len()
        )));
    }
    let mut depth = 0usize;
    for byte in query_str.bytes() {
        match byte {
            b'(' => {
                depth += 1;
                if depth > FTS_MAX_QUERY_NESTING {
                    return Err(LimboError::InternalError(format!(
                        "FTS query nests deeper than {FTS_MAX_QUERY_NESTING} parentheses"
                    )));
                }
            }
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    let (query, parse_errors) = parser.parse_query_lenient(query_str);
    if let Some(error) = parse_errors.first() {
        return Err(LimboError::InternalError(format!(
            "FTS parse error: {error:?}"
        )));
    }
    Ok(query)
}

fn bounded_query_limit(limit: Option<i64>, live_docs: u64) -> usize {
    let live_docs = usize::try_from(live_docs).unwrap_or(usize::MAX);
    match limit {
        Some(0) => 0,
        Some(limit) if limit > 0 => usize::try_from(limit).unwrap_or(usize::MAX).min(live_docs),
        // A negative LIMIT means unlimited in SQLite.
        Some(_) | None => live_docs,
    }
}

// ============================ cursor ============================

/// One document buffered for the next segment build.
struct BufferedDoc {
    rowid: i64,
    doc: TantivyDocument,
}

/// In-memory effects to apply once a publish's rows are durably staged.
enum PublishApply {
    /// Nothing beyond the rows themselves (the control row).
    Nothing,
    /// A statement flush: append the new segments (if any) to the visible
    /// set, in order. Tombstones were already applied to `segments` at
    /// delete() time.
    AppendSegments(Vec<LoadedSegment>),
    /// Merge: the visible set becomes exactly these segments.
    ReplaceSegments(Vec<LoadedSegment>),
}

/// A resumable row publication: delete rows, then insert rows, then apply
/// the in-memory effects exactly once.
struct PendingPublish {
    inserter: Option<RowInserter>,
    deleter: Option<RowDeleter>,
    apply: PublishApply,
}

/// Driver states for the open/scan machine. Everything that must survive
/// an I/O yield inside one state lives in the variant; scan results shared
/// across states live in scratch fields on the cursor
/// (`scan_segments`, `scan_tombs`, `scan_data`).
#[derive(Debug)]
enum FtsState {
    /// Initial state.
    Init,
    /// Seeking the v2 control row, which marks a v2 store.
    SeekControl,
    /// Advancing after the control seek returned `TryAdvance`.
    AdvanceToControl,
    /// Positioned at (or after) where the control row would be.
    ReadControl,
    /// No control row: rewinding to tell an empty store from one written
    /// by the pre-registry FTS implementation (which is refused).
    ProbeFormat { rewound: bool },
    /// Range-scanning the visible `(SEGMENT, *)` registry rows. `seen`
    /// holds the ids that this scan put in `scan_segments`, so that a
    /// duplicate row is found without a search through all of them.
    ScanSegments {
        seeked: bool,
        advance_pending: bool,
        seen: HashSet<SegmentId>,
    },
    /// Range-scanning the visible tombstone rows.
    ScanTombs { seeked: bool, advance_pending: bool },
    /// Loading chunk rows for visible segments absent from the byte cache.
    /// `queue` holds indices into `scan_segments`.
    LoadChunks {
        queue: Vec<usize>,
        pos: usize,
        /// file_ord -> (chunk_no -> bytes) for the segment at `queue[pos]`.
        chunks: HashMap<u32, HashMap<i64, Vec<u8>>>,
        /// The chunk prefix of the segment at `queue[pos]`, which each chunk
        /// row of the segment starts with. The seek to the first chunk row
        /// sets it, so `None` means that this seek did not finish.
        prefix: Option<String>,
        advance_pending: bool,
    },
    /// Assembling the Tantivy view over the loaded segment set.
    BuildIndex,
    /// Snapshot (or format probe) complete.
    Ready,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum OptimizeState {
    #[default]
    Start,
    Open,
    LoadSnapshot,
    Flush,
    PublishFlush,
    Claim,
    PublishMerge,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum StatementCommitState {
    #[default]
    Start,
    PublishFlush {
        auto_merge: bool,
    },
    CheckMerge,
    LoadSnapshot {
        threshold: usize,
    },
    Claim,
    PublishMerge,
    Finish,
}

/// A segment that the registry scan of an open found.
#[derive(Debug)]
enum ScannedSegment {
    /// The byte cache held the data of the segment, and the scan put it in
    /// `scan_data`. The scan read only the document count of the row.
    Cached { segment_id: SegmentId, max_doc: u32 },
    /// The decoded row of a segment that the open loads, unless the byte
    /// cache holds it when the load starts.
    Decoded(SegmentDescriptor),
}

impl ScannedSegment {
    fn segment_id(&self) -> SegmentId {
        match self {
            Self::Cached { segment_id, .. } => *segment_id,
            Self::Decoded(descriptor) => descriptor.segment_id,
        }
    }

    fn max_doc(&self) -> u32 {
        match self {
            Self::Cached { max_doc, .. } => *max_doc,
            Self::Decoded(descriptor) => descriptor.max_doc,
        }
    }
}

/// Streaming query support: one segment's scorer plus its rowid column.
struct FtsStreamingSegment {
    scorer: Box<dyn Scorer>,
    rowids: Column<i64>,
    alive: Option<tantivy::fastfield::AliveBitSet>,
}

/// The hits of an unordered query, read one segment after the other. The
/// scorer of a segment can be large (the union scorer of an OR query keeps a
/// buffer of 16 KiB), so the stream makes the scorer of a segment when it
/// gets to the segment, and drops it when it goes to the next segment.
struct FtsHitStream {
    /// The weight of the query, until the stream makes the scorer of the last
    /// segment. No later scorer needs it, and a weight can be larger than the
    /// scorer of a segment.
    weight: Option<Box<dyn Weight>>,
    /// The searcher of the query. The stream keeps its own handle, so that it
    /// reads the segments of the query also if the cursor assembles a new view.
    searcher: Searcher,
    /// The rowid column of each segment of `searcher`.
    rowid_readers: Arc<[Column<i64>]>,
    /// The scorer of the segment at `segment_pos`, after the stream made it.
    segment: Option<FtsStreamingSegment>,
    segment_pos: usize,
    remaining: usize,
    scores_enabled: bool,
    current: Option<(f32, i64)>,
}

impl FtsHitStream {
    fn advance(&mut self) -> Result<bool> {
        self.current = None;
        if self.remaining == 0 {
            return Ok(false);
        }

        loop {
            let segment = match &mut self.segment {
                Some(segment) => segment,
                None => {
                    let segment_readers = self.searcher.segment_readers();
                    let Some(segment_reader) = segment_readers.get(self.segment_pos) else {
                        return Ok(false);
                    };
                    let weight = self
                        .weight
                        .as_ref()
                        .expect("the stream keeps the weight until the last segment");
                    let scorer = weight
                        .scorer(segment_reader, 1.0)
                        .map_err(|e| LimboError::InternalError(format!("FTS scorer error: {e}")))?;
                    if self.segment_pos + 1 == segment_readers.len() {
                        self.weight = None;
                    }
                    self.segment.insert(FtsStreamingSegment {
                        scorer,
                        rowids: self.rowid_readers[self.segment_pos].clone(),
                        alive: segment_reader.alive_bitset().cloned(),
                    })
                }
            };
            let doc_id = segment.scorer.doc();
            if doc_id == TERMINATED {
                self.segment = None;
                self.segment_pos += 1;
                continue;
            }
            let score = self.scores_enabled.then(|| segment.scorer.score());
            segment.scorer.advance();

            if segment
                .alive
                .as_ref()
                .is_some_and(|alive| alive.is_deleted(doc_id))
            {
                continue;
            }
            let rowid = segment.rowids.first(doc_id).ok_or_else(|| {
                LimboError::InternalError("FTS: rowid fast field missing value".into())
            })?;
            self.current = Some((score.unwrap_or(0.0), rowid));
            self.remaining -= 1;
            return Ok(true);
        }
    }
}

/// Cursor for executing FTS operations (queries, inserts, deletes).
///
/// A write cursor never opens a Tantivy `IndexWriter`: it buffers documents
/// and builds one immutable segment per flush boundary through
/// `SegmentWriter`, then publishes the segment by inserting registry and
/// chunk rows through the ordinary (MVCC-aware) backing cursor. Insert-only
/// statements never load the existing index at all.
struct FtsCursor {
    allocator: DynAllocator,
    schema: Schema,
    rowid_field: Field,
    identity_hi_field: Field,
    identity_lo_field: Field,
    /// (min_gram, max_gram) window for the ngram tokenizer
    ngram_window: (usize, usize),
    /// The index's `length_scale`.
    length_scale: f32,
    shared: Arc<FtsShared>,
    /// This cursor's identity in [`FtsWriterSlot`] claims.
    cursor_instance_id: u64,
    /// Weak so a cursor parked on its connection does not keep the
    /// connection alive (see `IndexMethodContext::connection`).
    connection: Option<Weak<Connection>>,
    database_id: Option<usize>,
    fts_dir_cursor: Option<Box<dyn CursorTrait>>,
    /// A create or a drop of the backing store that is in progress. It is
    /// `Some` only while the operation waits at an I/O yield.
    pending_store_op: Option<BackingStoreOp>,
    backing: Option<BackingStore>,

    control: Option<FtsControl>,
    /// The snapshot's visible segment set (descriptors + resident bytes +
    /// tombstone state), including this transaction's own published
    /// segments. Valid once `snapshot_loaded`.
    segments: Vec<LoadedSegment>,
    snapshot_loaded: bool,

    // Scratch for the open/scan machine.
    /// The segments of the registry rows, in the order of the rows.
    scan_segments: Vec<ScannedSegment>,
    /// Identities of every visible tombstone row.
    scan_tombs: HashSet<DocumentIdentity>,
    scan_data: HashMap<SegmentId, Arc<SegmentData>>,
    /// When true, `open` stops after format detection instead of loading
    /// the snapshot (the insert fast path).
    probe_only: bool,

    // Assembled Tantivy view.
    index: Option<Index>,
    reader: Option<IndexReader>,
    searcher: Option<Searcher>,
    cached_parser: Option<Arc<tantivy::query::QueryParser>>,
    rowid_readers: Arc<[Column<i64>]>,

    // Write buffers.
    doc_buffer: Vec<BufferedDoc>,
    /// Bytes of text the buffered documents hold; an upper bound once a
    /// buffered document is deleted.
    doc_buffer_bytes: usize,
    /// Identities of the documents deleted since the last flush. The next
    /// flush writes them as tombstone rows. The same tombstones are already
    /// in `segments[..].deleted`, which this transaction's own reads use.
    pending_tombstone_rows: Vec<DocumentIdentity>,
    /// Row publication in flight (statement flush, control row, or merge).
    /// Boxed, because only a write makes one, and a query cursor keeps no
    /// room for it.
    publish: Option<Box<PendingPublish>>,
    /// A merge that is still claiming its input segments.
    /// Boxed for the reason of `publish`.
    merge_claim: Option<Box<SegmentClaimer>>,
    optimize_state: OptimizeState,
    statement_commit_state: StatementCommitState,
    /// Segment ids this transaction published into the shared byte cache;
    /// purged on rollback.
    own_published: Vec<SegmentId>,

    state: FtsState,
    /// True while `open_write` is driving the shared open state machine.
    opening_for_write: bool,
    /// True once this cursor holds the per-connection writer slot.
    holds_writer_slot: bool,

    // Query iteration.
    current_hits: Vec<(f32, DocAddress, i64)>,
    /// Boxed, because the stream is large and only unordered queries make one.
    streaming_hits: Option<Box<FtsHitStream>>,
    hit_pos: usize,
    current_pattern: i64,
    /// The row of a population query.
    population_row: Option<Vec<u8>>,
    /// The row of a ceiling query.
    ceiling_row: Option<f64>,
}

impl FtsCursor {
    /// Creates a new FTS cursor with the given configuration.
    fn new(attachment: &FtsIndexAttachment) -> Self {
        Self {
            allocator: DynAllocator::default(),
            schema: attachment.schema.clone(),
            rowid_field: attachment.rowid_field,
            identity_hi_field: attachment.identity_hi_field,
            identity_lo_field: attachment.identity_lo_field,
            ngram_window: attachment.ngram_window,
            length_scale: attachment.length_scale,
            shared: Arc::clone(&attachment.shared),
            cursor_instance_id: NEXT_FTS_CURSOR_INSTANCE.fetch_add(1, Ordering::Relaxed),
            connection: None,
            database_id: None,
            fts_dir_cursor: None,
            pending_store_op: None,
            backing: None,
            control: None,
            segments: Vec::new(),
            snapshot_loaded: false,
            scan_segments: Vec::new(),
            scan_tombs: HashSet::default(),
            scan_data: HashMap::default(),
            probe_only: false,
            index: None,
            reader: None,
            searcher: None,
            cached_parser: None,
            rowid_readers: Arc::default(),
            doc_buffer: Vec::new(),
            doc_buffer_bytes: 0,
            pending_tombstone_rows: Vec::new(),
            publish: None,
            merge_claim: None,
            optimize_state: OptimizeState::Start,
            statement_commit_state: StatementCommitState::Start,
            own_published: Vec::new(),
            state: FtsState::Init,
            opening_for_write: false,
            holds_writer_slot: false,
            current_hits: Vec::new(),
            streaming_hits: None,
            hit_pos: 0,
            current_pattern: FTS_PATTERN_SCORE,
            population_row: None,
            ceiling_row: None,
        }
    }

    fn pending_op_count(&self) -> usize {
        self.doc_buffer.len() + self.pending_tombstone_rows.len()
    }

    fn is_publishing(&self) -> bool {
        self.publish.is_some()
    }

    /// Claim the per-index writer slot for this cursor, or refuse if another
    /// cursor on the same connection already holds it. See [`FtsWriterSlot`].
    fn claim_writer_slot(&mut self) -> Result<()> {
        if self.holds_writer_slot {
            return Ok(());
        }
        let conn = self
            .connection
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| {
                LimboError::InternalError("FTS cursor claimed writer slot before open".to_string())
            })?;
        {
            let mut slot = self.shared.writer_slot.lock();
            if let Some(claim) = slot.as_ref() {
                let same_live_connection = claim
                    .connection
                    .upgrade()
                    .is_some_and(|owner| Arc::ptr_eq(&owner, &conn));
                if same_live_connection && claim.cursor_instance != self.cursor_instance_id {
                    // The error aborts, whatever the conflict clause, so the
                    // whole statement rolls back: the refused write may sit
                    // mid-statement (a trigger body), and its base rows must
                    // not commit without their index entries.
                    return Err(LimboError::Constraint(
                        "statement already has an open writer on this FTS index; \
                         a trigger cannot write the FTS-indexed table its firing \
                         statement is writing"
                            .to_string(),
                    ));
                }
                // A claim from another (or dead) connection: cross-connection
                // writers append disjoint segments and need no exclusion, so
                // this claim is stale for us. Replace it.
            }
            *slot = Some(FtsWriterSlot {
                connection: Arc::downgrade(&conn),
                cursor_instance: self.cursor_instance_id,
            });
        }
        self.holds_writer_slot = true;
        Ok(())
    }

    /// Release the writer slot if this cursor holds it. Idempotent.
    fn release_writer_slot(&mut self) {
        self.holds_writer_slot = false;
        let mut slot = self.shared.writer_slot.lock();
        if slot
            .as_ref()
            .is_some_and(|claim| claim.cursor_instance == self.cursor_instance_id)
        {
            *slot = None;
        }
    }

    /// Open the backing B-tree cursor for the FTS row store.
    fn open_cursor(&mut self, conn: &Arc<Connection>, database_id: usize) -> Result<()> {
        if self.fts_dir_cursor.is_some() {
            return Ok(());
        }
        let backing = BackingStore::lookup(conn, database_id, self.shared.store.index())?
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "FTS backing store {} not found",
                    self.shared.store.table_name()
                ))
            })?;
        self.fts_dir_cursor = Some(backing.open_cursor()?);
        self.backing = Some(backing);
        Ok(())
    }

    /// Register custom tokenizers with a Tantivy index.
    fn register_tokenizers(&self, index: &Index) {
        register_tokenizers(index, self.ngram_window, &self.shared.fields.tokenizer_names);
    }

    /// The parser over the fields a query selected (a comma-separated list
    /// of positions among the index's searched columns).
    fn selected_parser(&self, fields: &str) -> Result<Arc<tantivy::query::QueryParser>> {
        let selected_fields = fields
            .split(',')
            .map(|field| {
                field
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| self.shared.fields.default.get(i).copied())
                    .ok_or_else(|| {
                        LimboError::InternalError("FTS query_start: invalid field".into())
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        if selected_fields.len() == self.shared.fields.default.len() {
            return Ok(Arc::clone(
                self.cached_parser
                    .as_ref()
                    .expect("parser built with the searcher"),
            ));
        }
        let mut parser = tantivy::query::QueryParser::for_index(
            self.index.as_ref().expect("index built with the searcher"),
            selected_fields,
        );
        for &(field, boost) in &self.shared.fields.boosts {
            parser.set_field_boost(field, boost);
        }
        Ok(Arc::new(parser))
    }

    /// `fts_filtered_score(cols, ?1 query, ?2 filter) ... LIMIT ?3`: the top
    /// documents among those the filter admits, scored by BM25 with every
    /// statistic counted over exactly the admitted set.
    fn query_filtered(&mut self, values: &[Register]) -> Result<bool> {
        // values: [pattern, query, filter, limit, fields]
        if values.len() != 5 {
            return Err(LimboError::InternalError(format!(
                "FTS filtered query: expected 5 values, got {}",
                values.len()
            )));
        }
        let query_str = match values[1].get_value() {
            Value::Null => return Ok(false),
            Value::Text(text) => text.as_str().to_string(),
            other => other.to_string(),
        };
        // A filter of JSON text admits a set of each segment, kept by its
        // text, and every BM25 statistic is counted over that set. A
        // `rowid_among` blob, composed afresh for each query, is tested
        // against each document the scorers report and no other: the
        // statistics are the index's own, so nothing is counted for it.
        let (filter_text, among) = match values[2].get_value() {
            Value::Text(text) => (text.as_str().to_string(), None),
            Value::Blob(rows) => (
                String::new(),
                Some(crate::vector::among::Among::new(rows)?),
            ),
            _ => {
                return Err(LimboError::InvalidArgument(
                    "FTS filter must be JSON text or a rowid_among blob".into(),
                ))
            }
        };
        let limit = match values[3].get_value() {
            Value::Numeric(crate::numeric::Numeric::Integer(i)) => *i,
            _ => return Err(LimboError::Constraint("datatype mismatch (19)".to_string())),
        };
        let fields = match values[4].get_value() {
            Value::Text(fields) => fields.as_str().to_string(),
            _ => {
                return Err(LimboError::InternalError(
                    "FTS query_start: missing indexed fields".into(),
                ))
            }
        };
        let filter = match among {
            Some(_) => None,
            None => Some(self.parse_filter(&filter_text)?),
        };
        // A query that is a sum of terms is searched by `sum`; any other by
        // tantivy's scorers.
        let (query, summed): (Option<Box<dyn Query>>, Option<sum::Sum>) =
            if query_str.trim_start().starts_with('{') {
                (None, Some(self.term_query(&query_str, &fields)?))
            } else {
                let parser = self.selected_parser(&fields)?;
                let query = parse_bounded_query(&parser, &query_str)?;
                match sum_of(query.as_ref()) {
                    Some(summed) => (None, Some(summed)),
                    None => (Some(query), None),
                }
            };
        let admitted = match &filter {
            Some(filter) => Some(self.admitted_sets(&filter_text, filter)?),
            None => None,
        };
        let searcher = self
            .searcher
            .as_ref()
            .expect("FTS searcher initialized by query_start");
        let readers = searcher.segment_readers();
        let mut terms = match &summed {
            Some(summed) => summed.terms(),
            None => Vec::new(),
        };
        if let Some(query) = &query {
            query.query_terms(&mut |term, _| {
                if !terms.contains(term) {
                    terms.push(term.clone());
                }
            });
        }
        let counted = match &admitted {
            Some(admitted) => Some(filter::FilteredStatistics::count(readers, admitted, &terms)?),
            None => None,
        };
        let (statistics, documents): (&dyn tantivy::query::Bm25StatisticsProvider, u64) =
            match &counted {
                Some(counted) => (counted, counted.documents),
                None => (searcher, searcher.num_docs()),
            };
        let statistics = &Lengthened {
            inner: statistics,
            scale: self.length_scale,
        };
        let limit = bounded_query_limit(Some(limit), documents);
        if let Some(admitted) = &admitted {
            let population = Self::population_of(admitted, self.shared.fields.sum.is_some());
            self.remember_population(&filter_text, population);
        }
        // No row is asked for, or the blob names none: nothing is opened.
        let none_named = among
            .as_ref()
            .and_then(|among| among.named())
            .is_some_and(|named| named.is_empty());
        if limit == 0 || none_named {
            return Ok(false);
        }
        let map =
            |e: tantivy::TantivyError| LimboError::InternalError(format!("FTS search error: {e}"));
        let mut search = match &summed {
            Some(summed) => Some(sum::Search::new(summed, statistics, searcher, limit)?),
            None => None,
        };
        let weight = match &query {
            Some(query) => Some(
                query
                    .weight(EnableScoring::enabled_from_statistics_provider(
                        statistics, searcher,
                    ))
                    .map_err(|e| {
                        LimboError::InternalError(format!("FTS query weight error: {e}"))
                    })?,
            ),
            None => None,
        };
        // tantivy's pruning skips a block of postings by a maximum stored when
        // its segment was written, under that segment's statistics. It is
        // used only where the query scores under the index's own: with a
        // `length_scale` or a filter's admitted set every match is scored.
        let prunable = self.length_scale == 1.0 && counted.is_none();
        // The best `limit` hits of a query that is no sum, in a min-heap: by
        // score, then the tie key and the rowid ascending, so the cut is
        // exactly `limit` rows.
        let mut best: std::collections::BinaryHeap<std::cmp::Reverse<ScoredHit>> =
            std::collections::BinaryHeap::new();
        for (segment_ord, reader) in readers.iter().enumerate() {
            let bits = admitted.as_ref().map(|admitted| &admitted[segment_ord].bits);
            if bits.is_some_and(|bits| bits.count() == 0) {
                continue;
            }
            let (rowids, alive) = (&self.rowid_readers[segment_ord], reader.alive_bitset());
            let admits = |doc: tantivy::DocId| match (bits, &among) {
                (Some(bits), _) => bits.contains(doc),
                (None, Some(among)) => {
                    alive.is_none_or(|alive| alive.is_alive(doc))
                        && rowids.first(doc).is_some_and(|rowid| among.has(rowid))
                }
                (None, None) => false,
            };
            let keys = self.tie_keys(reader)?;
            // Where the blob names few of the segment's documents, a search
            // over the query's postings would meet nearly every match only to
            // turn it away. The named documents are found first and the query
            // is moved to each of them in turn.
            let few = among.as_ref().filter(|among| {
                among.named().is_some_and(|named| {
                    named.len().saturating_mul(AMONG_FEW) <= u64::from(reader.max_doc())
                })
            });
            // An id whose rowids no range holds is not looked up: its segment
            // is searched as one a blob names much of.
            let docs = match few {
                Some(among) => self.named_docs(reader, among)?,
                None => None,
            };
            if docs.as_ref().is_some_and(|docs| docs.is_empty()) {
                continue;
            }
            if let Some(search) = &mut search {
                let segment = sum::Segment {
                    ord: segment_ord as u32,
                    reader,
                    rowids,
                    keys: &keys,
                    named: docs.as_deref(),
                };
                // A named document was found alive under the blob's own rowids.
                let named = docs.is_some();
                search.segment(&segment, &|doc| named || admits(doc))?;
                continue;
            }
            let weight = weight.as_ref().expect("a query that is no sum has a weight");
            // Keep a hit the filter admits, and say what the next must score above.
            let mut take = |doc: tantivy::DocId, score: f32, admitted: bool| {
                if admitted {
                    let hit = ScoredHit {
                        score,
                        key: keys.key(doc),
                        rowid: rowids.first(doc),
                        segment_ord: segment_ord as u32,
                        doc,
                    };
                    if best.len() < limit {
                        best.push(std::cmp::Reverse(hit));
                    } else if best.peek().is_some_and(|lowest| hit > lowest.0) {
                        best.push(std::cmp::Reverse(hit));
                        best.pop();
                    }
                }
                floor_of(&best, limit)
            };
            if let Some(docs) = docs {
                // The named documents are met as tantivy intersects: a phrase
                // or a required term is asked of each without being run on
                // past it.
                let named: Box<dyn Scorer> = Box::new(NamedDocs { docs, at: 0 });
                let scorer = weight.scorer(reader, 1.0).map_err(map)?;
                let mut both =
                    tantivy::query::intersect_scorers(vec![named, scorer], reader.max_doc());
                let mut doc = both.doc();
                while doc != TERMINATED {
                    take(doc, both.score(), true);
                    doc = both.advance();
                }
            } else if prunable {
                let threshold = take(0, 0.0, false);
                weight
                    .for_each_pruning(threshold, reader, &mut |doc, score| {
                        take(doc, score, admits(doc))
                    })
                    .map_err(map)?;
            } else {
                let mut scorer = weight.scorer(reader, 1.0).map_err(map)?;
                let mut doc = scorer.doc();
                while doc != TERMINATED {
                    if admits(doc) {
                        take(doc, scorer.score(), true);
                    }
                    doc = scorer.advance();
                }
            }
        }
        let kept = match search {
            Some(search) => search.finish(),
            None => {
                let mut kept: Vec<ScoredHit> = best.into_iter().map(|hit| hit.0).collect();
                kept.sort_by(|a, b| b.cmp(a));
                kept
            }
        };
        self.current_hits.clear();
        for hit in kept {
            self.current_hits
                .push((hit.score, DocAddress::new(hit.segment_ord, hit.doc), hit.row()?));
        }
        Ok(!self.current_hits.is_empty())
    }

    /// The live documents of a segment that a `rowid_among` blob names,
    /// ascending: each id's rowids looked up in the rowid field's term
    /// dictionary, as a delete finds its document. None where an id's rowids
    /// are no range (`Among::rowids`).
    fn named_docs(
        &self,
        reader: &SegmentReader,
        among: &crate::vector::among::Among,
    ) -> Result<Option<Vec<tantivy::DocId>>> {
        let map = |e: tantivy::TantivyError| LimboError::InternalError(format!("FTS named rows: {e}"));
        let io = |e: std::io::Error| LimboError::InternalError(format!("FTS named rows: {e}"));
        let named = among.named().expect("a blob that names its rows");
        let Some(ranges) = named.iter().map(|id| among.rowids(id)).collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let alive = reader.alive_bitset();
        let inverted = reader.inverted_index(self.rowid_field).map_err(map)?;
        let mut docs = Vec::new();
        let mut read = |info: &tantivy::postings::TermInfo| -> Result<()> {
            let mut postings = inverted
                .read_postings_from_terminfo(info, IndexRecordOption::Basic)
                .map_err(io)?;
            while postings.doc() != TERMINATED {
                if alive.is_none_or(|alive| alive.is_alive(postings.doc())) {
                    docs.push(postings.doc());
                }
                postings.advance();
            }
            Ok(())
        };
        for (start, end) in ranges {
            let first = Term::from_field_i64(self.rowid_field, start);
            // One rowid to the id: its term, looked up.
            if end - start == 1 {
                if let Some(info) = inverted.get_term_info(&first).map_err(io)? {
                    read(&info)?;
                }
                continue;
            }
            let past = Term::from_field_i64(self.rowid_field, end);
            let mut terms = inverted
                .terms()
                .range()
                .ge(first.serialized_value_bytes())
                .lt(past.serialized_value_bytes())
                .into_stream()
                .map_err(io)?;
            while terms.advance() {
                read(terms.value())?;
            }
        }
        // Rowids do not run in document order, and a document is named once.
        docs.sort_unstable();
        docs.dedup();
        Ok(Some(docs))
    }

    /// The tie key a segment's documents are cut by: the `tie_field` (a
    /// missing value orders last), else the rowid.
    fn tie_keys(&self, reader: &SegmentReader) -> Result<TieKeys> {
        let map =
            |e: tantivy::TantivyError| LimboError::InternalError(format!("FTS tie column: {e}"));
        Ok(match self.shared.fields.tie {
            Some([high, low]) => TieKeys::Field(
                reader
                    .fast_fields()
                    .u64(self.schema.get_field_name(high))
                    .map_err(map)?,
                reader
                    .fast_fields()
                    .u64(self.schema.get_field_name(low))
                    .map_err(map)?,
            ),
            None => TieKeys::Rowid,
        })
    }

    /// The JSON filter over this index's filter columns and `rowid`.
    fn parse_filter(&self, text: &str) -> Result<filter::Filter> {
        let mut columns = self.shared.fields.filters.clone();
        columns.push((ROWID_FIELD.to_string(), self.rowid_field));
        filter::Filter::parse(text, &columns, self.shared.fields.intervals.is_some())
    }

    /// What the filter (`filter`, parsed from `filter_text`) admits of each
    /// visible segment, with the sums over it. A committed segment's is read
    /// from the index's admitted sets where a query under the same filter
    /// kept it, and kept for the next; a view holding this connection's own
    /// unpublished documents or tombstones is evaluated afresh, as it is no
    /// other connection's.
    fn admitted_sets(&self, filter_text: &str, filter: &filter::Filter) -> Result<Vec<Arc<AdmittedSegment>>> {
        let searcher = self
            .searcher
            .as_ref()
            .expect("FTS searcher initialized by query_start");
        let interval_column = self
            .shared
            .fields
            .intervals
            .map(|field| self.schema.get_field_name(field).to_string());
        let cacheable = self.view_is_cacheable();
        searcher
            .segment_readers()
            .iter()
            .map(|reader| {
                let key = cacheable
                    .then(|| {
                        let id = reader.segment_id();
                        self.segments
                            .iter()
                            .find(|segment| segment.id() == id)
                            .map(|segment| ((id, segment.max_doc, segment.deleted.clone()), filter_text.to_string()))
                    })
                    .flatten();
                if let Some(found) = key.as_ref().and_then(|key| self.shared.admitted.lock().get(key)) {
                    return Ok(found);
                }
                let bits = filter::admitted(filter, reader, interval_column.as_deref())?;
                let admitted = Arc::new(self.admitted_sums(reader, bits)?);
                if let Some(key) = key {
                    self.shared.admitted.lock().put(key, admitted.clone());
                }
                Ok(admitted)
            })
            .collect()
    }

    /// The sums a query reads over a segment's admitted documents: each
    /// searched field's field norms, and the `sum_field` values where the
    /// index has one.
    fn admitted_sums(&self, reader: &SegmentReader, bits: filter::DocBits) -> Result<AdmittedSegment> {
        let map = |e: tantivy::TantivyError| LimboError::InternalError(format!("FTS admitted sums: {e}"));
        let mut tokens = Vec::with_capacity(self.shared.fields.default.len());
        for &field in &self.shared.fields.default {
            let norms = reader.get_fieldnorms_reader(field).map_err(map)?;
            tokens.push((field, bits.docs().map(|doc| u64::from(norms.fieldnorm(doc))).sum()));
        }
        let sum = match self.shared.fields.sum {
            None => None,
            Some(limbs) => {
                let columns = limbs
                    .iter()
                    .map(|field| {
                        reader
                            .fast_fields()
                            .u64(self.schema.get_field_name(*field))
                            .map_err(|e| LimboError::InternalError(format!("FTS sum column: {e}")))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut sum = [0u64; 4];
                for doc in bits.docs() {
                    let mut carry = 0u128;
                    for (limb, column) in sum.iter_mut().zip(&columns) {
                        let total = u128::from(*limb) + u128::from(column.first(doc).unwrap_or(0)) + carry;
                        *limb = total as u64;
                        carry = total >> 64;
                    }
                }
                Some(sum)
            }
        };
        Ok(AdmittedSegment { bits, tokens, sum })
    }

    /// Pre-analyzed terms, used verbatim (never re-tokenized):
    /// `{"field": "col", "should": [..], "must": [..]}`. Every term scores by
    /// BM25 with its frequency; a `must` term is also required. A repeated
    /// term counts once. `field` may be left out when the query selects one
    /// column.
    fn term_query(&self, text: &str, fields: &str) -> Result<sum::Sum> {
        let invalid = |what: &str| LimboError::InvalidArgument(format!("FTS term query: {what}"));
        if text.len() > FTS_MAX_QUERY_BYTES {
            return Err(invalid("too long"));
        }
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|e| invalid(&format!("not JSON: {e}")))?;
        let object = value
            .as_object()
            .ok_or_else(|| invalid("an object with field, should and must"))?;
        if let Some(key) = object
            .keys()
            .find(|key| !matches!(key.as_str(), "field" | "should" | "must" | "phrase"))
        {
            return Err(invalid(&format!("unknown key '{key}'")));
        }
        let selected: Vec<usize> = fields
            .split(',')
            .map(|f| f.parse::<usize>().map_err(|_| invalid("bad field list")))
            .collect::<Result<_>>()?;
        let field = match object.get("field") {
            None if selected.len() == 1 => self.shared.fields.default[selected[0]],
            None => {
                return Err(invalid(
                    "name the field when the query selects several columns",
                ))
            }
            Some(name) => {
                let name = name
                    .as_str()
                    .ok_or_else(|| invalid("field is a column name"))?;
                let position = self
                    .shared
                    .fields
                    .indexed
                    .iter()
                    .position(|(col, _)| col.name.eq_ignore_ascii_case(name))
                    .filter(|i| selected.contains(i))
                    .ok_or_else(|| {
                        invalid(&format!("'{name}' is not a column the query selected"))
                    })?;
                self.shared.fields.default[position]
            }
        };
        let list = |key: &str| -> Result<Vec<String>> {
            match object.get(key) {
                None => Ok(Vec::new()),
                Some(value) => value
                    .as_array()
                    .ok_or_else(|| invalid(&format!("{key} is an array of terms")))?
                    .iter()
                    .map(|term| {
                        term.as_str()
                            .map(str::to_string)
                            .ok_or_else(|| invalid(&format!("{key} holds strings")))
                    })
                    .collect(),
            }
        };
        // Clause order: the `must` terms as given, then the `should` terms as
        // given, each repeat after the first left out.
        let mut must: Vec<String> = Vec::new();
        for term in list("must")? {
            if !must.contains(&term) {
                must.push(term);
            }
        }
        let mut should: Vec<String> = Vec::new();
        for term in list("should")? {
            if !must.contains(&term) && !should.contains(&term) {
                should.push(term);
            }
        }
        // Clause order: the `must` terms, then the `should` terms.
        let clause = |required: bool| {
            move |term: &String| sum::Clause {
                term: Term::from_field_text(field, term),
                required,
            }
        };
        let clauses = must
            .iter()
            .map(clause(true))
            .chain(should.iter().map(clause(false)))
            .collect();
        // `phrase`, `[[position, term], ..]`: the document must carry the terms at those positions
        // relative to one another. It only admits: it adds nothing to a score, which stays the sum
        // of the `must` and `should` terms' scores.
        let mut gate: Option<Box<dyn Query>> = None;
        if let Some(phrase) = object.get("phrase") {
            let pairs = phrase
                .as_array()
                .ok_or_else(|| invalid("phrase is an array of [position, term] pairs"))?
                .iter()
                .map(|pair| {
                    let pair = pair.as_array().filter(|pair| pair.len() == 2);
                    let position = pair.and_then(|pair| pair[0].as_u64()).and_then(|p| usize::try_from(p).ok());
                    let term = pair.and_then(|pair| pair[1].as_str());
                    match (position, term) {
                        (Some(position), Some(term)) => Ok((position, Term::from_field_text(field, term))),
                        _ => Err(invalid("phrase is an array of [position, term] pairs")),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            gate = Some(match pairs.len() {
                0 => return Err(invalid("a phrase names a term")),
                1 => Box::new(tantivy::query::TermQuery::new(
                    pairs[0].1.clone(),
                    IndexRecordOption::Basic,
                )),
                _ => {
                    let first = pairs.iter().map(|(position, _)| *position).min().unwrap_or(0);
                    let pairs = pairs.into_iter().map(|(position, term)| (position - first, term)).collect();
                    Box::new(tantivy::query::PhraseQuery::new_with_offset(pairs))
                }
            });
        }
        Ok(sum::Sum { clauses, gate })
    }

    /// The admitted population: its document count and, where the index has
    /// a `sum_field`, the little-endian 256-bit wrapping sum of the admitted
    /// documents' values, each segment's sum added as its documents' were.
    fn population_of(admitted: &[Arc<AdmittedSegment>], has_sum: bool) -> FilteredPopulation {
        let mut documents = 0u64;
        let mut sum = [0u64; 4];
        for segment in admitted {
            documents += segment.bits.count();
            if let Some(limbs) = &segment.sum {
                let mut carry = 0u128;
                for (total, limb) in sum.iter_mut().zip(limbs) {
                    let added = u128::from(*total) + u128::from(*limb) + carry;
                    *total = added as u64;
                    carry = added >> 64;
                }
            }
        }
        FilteredPopulation {
            documents,
            sum: has_sum.then(|| {
                let mut bytes = [0u8; 32];
                for (chunk, limb) in bytes.chunks_exact_mut(8).zip(sum) {
                    chunk.copy_from_slice(&limb.to_le_bytes());
                }
                bytes
            }),
        }
    }

    /// Keep a filter's population for a population query that follows on the
    /// same snapshot, when the view is one every snapshot of this segment set
    /// shares.
    fn remember_population(&self, filter_text: &str, population: FilteredPopulation) {
        if !self.view_is_cacheable() {
            return;
        }
        let key = (searcher_key(&self.segments), filter_text.to_string());
        *self.shared.population.lock() = Some((key, population));
    }

    /// `fts_segments(cols, ?1 probe)` (inspection builds only): one row, a
    /// JSON report of the visible segments with their document, live and
    /// tombstone counts and, when the probe names `{"field", "term"}`,
    /// whether the term is in the segment's term dictionary.
    fn query_segments(&mut self, values: &[Register]) -> Result<bool> {
        let probe = match values.get(1).map(Register::get_value) {
            Some(Value::Text(text)) => text.as_str().to_string(),
            _ => {
                return Err(LimboError::InvalidArgument(
                    "FTS probe must be JSON text".into(),
                ))
            }
        };
        let probe: serde_json::Value = serde_json::from_str(&probe)
            .map_err(|e| LimboError::InvalidArgument(format!("FTS probe: {e}")))?;
        let term = match (probe.get("field"), probe.get("term")) {
            (Some(field), Some(term)) => {
                let (field, term) = (
                    field.as_str().unwrap_or_default(),
                    term.as_str().unwrap_or_default(),
                );
                let field = self
                    .shared
                    .fields
                    .indexed
                    .iter()
                    .find(|(col, _)| col.name.eq_ignore_ascii_case(field))
                    .map(|(_, field)| *field)
                    .ok_or_else(|| {
                        LimboError::InvalidArgument(format!(
                            "FTS probe: no searched column {field}"
                        ))
                    })?;
                Some(Term::from_field_text(field, term))
            }
            _ => None,
        };
        let searcher = self
            .searcher
            .as_ref()
            .expect("FTS searcher initialized by query_start");
        let mut segments = Vec::new();
        for reader in searcher.segment_readers() {
            let mut entry = serde_json::json!({
                "id": reader.segment_id().uuid_string(),
                "max_doc": reader.max_doc(),
                "live": reader.num_docs(),
                "tombstones": reader.max_doc() - reader.num_docs(),
            });
            if let Some(term) = &term {
                let present = reader
                    .inverted_index(term.field())
                    .map_err(|e| LimboError::InternalError(format!("FTS probe: {e}")))?
                    .terms()
                    .term_ord(term.serialized_value_bytes())
                    .map_err(|e| LimboError::InternalError(format!("FTS probe: {e}")))?
                    .is_some();
                entry["term"] = serde_json::Value::Bool(present);
            }
            segments.push(entry);
        }
        self.population_row = Some(
            serde_json::json!({ "segments": segments })
                .to_string()
                .into_bytes(),
        );
        self.current_hits.clear();
        self.current_hits.push((0.0, DocAddress::new(0, 0), 0));
        self.hit_pos = 0;
        Ok(true)
    }

    /// `fts_ceiling(cols, ?1 query)`: one row, the most any document could
    /// score for the query: the sum over its term clauses of the term's BM25
    /// weight, which a document nears as the term's frequency in it grows,
    /// times its field's weight. Clauses a document must not match are left
    /// out. A term no document holds counts at its full weight: a hit that
    /// lacks it holds that much less of the query. A caller divides a hit's
    /// score by the ceiling to learn how much of the query the hit holds. The
    /// statistics are the ones `fts_score` scores with, `length_scale`
    /// included. A boost written in the query text is not read.
    fn query_ceiling(&mut self, values: &[Register]) -> Result<bool> {
        // values: [pattern, query, limit, fields]
        let query_str = match values.get(1).map(Register::get_value) {
            Some(Value::Null) | None => return Ok(false),
            Some(Value::Text(text)) => text.as_str().to_string(),
            Some(other) => other.to_string(),
        };
        let fields = match values.get(3).map(Register::get_value) {
            Some(Value::Text(fields)) => fields.as_str().to_string(),
            _ => {
                return Err(LimboError::InternalError(
                    "FTS query_start: missing indexed fields".into(),
                ))
            }
        };
        let parser = self.selected_parser(&fields)?;
        let query = parse_bounded_query(&parser, &query_str)?;
        let searcher = self
            .searcher
            .as_ref()
            .expect("FTS searcher initialized by query_start");
        /// The terms of the clauses a document may match.
        fn wanted(query: &dyn Query, terms: &mut Vec<Term>) {
            match query.downcast_ref::<tantivy::query::BooleanQuery>() {
                Some(boolean) => {
                    for (occur, clause) in boolean.clauses() {
                        if *occur != tantivy::query::Occur::MustNot {
                            wanted(clause.as_ref(), terms);
                        }
                    }
                }
                None => query.query_terms(&mut |term, _| terms.push(term.clone())),
            }
        }
        let mut terms = Vec::new();
        wanted(query.as_ref(), &mut terms);
        let statistics = Lengthened {
            inner: searcher,
            scale: self.length_scale,
        };
        let mut ceiling = 0f64;
        // An empty index scores nothing, and has no average length to weigh by.
        if searcher.num_docs() > 0 {
            for term in &terms {
                let weight =
                    tantivy::query::Bm25Weight::for_terms(&statistics, std::slice::from_ref(term))
                        .map_err(|error| {
                            LimboError::InternalError(format!(
                                "FTS ceiling statistics error: {error}"
                            ))
                        })?;
                let boost = self
                    .shared
                    .fields
                    .boosts
                    .iter()
                    .find(|(field, _)| *field == term.field())
                    .map_or(1.0, |(_, boost)| *boost);
                ceiling += f64::from(weight.max_score()) * f64::from(boost);
            }
        }
        self.ceiling_row = Some(ceiling);
        self.current_hits.clear();
        self.current_hits.push((0.0, DocAddress::new(0, 0), 0));
        self.hit_pos = 0;
        Ok(true)
    }

    /// `fts_filtered_population(cols, ?1 filter)`: one row, a BLOB of the
    /// admitted document count (u64, big-endian) followed, where the index has
    /// a `sum_field`, by the 32-byte sum.
    fn query_population(&mut self, values: &[Register]) -> Result<bool> {
        // values: [pattern, filter, limit, fields]
        let filter_text = match values.get(1).map(Register::get_value) {
            Some(Value::Text(text)) => text.as_str().to_string(),
            _ => {
                return Err(LimboError::InvalidArgument(
                    "FTS filter must be JSON text".into(),
                ))
            }
        };
        let cached = self.view_is_cacheable().then(|| {
            let key = (searcher_key(&self.segments), filter_text.clone());
            self.shared
                .population
                .lock()
                .as_ref()
                .filter(|(cached, _)| *cached == key)
                .map(|(_, population)| *population)
        });
        let population = match cached.flatten() {
            Some(population) => population,
            None => {
                let filter = self.parse_filter(&filter_text)?;
                let admitted = self.admitted_sets(&filter_text, &filter)?;
                let population = Self::population_of(&admitted, self.shared.fields.sum.is_some());
                self.remember_population(&filter_text, population);
                population
            }
        };
        let mut blob = population.documents.to_be_bytes().to_vec();
        if let Some(sum) = population.sum {
            blob.extend_from_slice(&sum);
        }
        self.population_row = Some(blob);
        self.current_hits.clear();
        self.current_hits.push((0.0, DocAddress::new(0, 0), 0));
        self.hit_pos = 0;
        Ok(true)
    }

    fn build_query_parser(&self, index: &Index) -> Arc<tantivy::query::QueryParser> {
        let mut parser =
            tantivy::query::QueryParser::for_index(index, self.shared.fields.default.clone());
        for &(field, boost) in &self.shared.fields.boosts {
            parser.set_field_boost(field, boost);
        }
        Arc::new(parser)
    }

    /// Assemble the Tantivy view (index, reader, searcher, parser) over the
    /// cursor's in-memory segment set, consulting the shared searcher cache
    /// first. Pure CPU work — every byte is already resident.
    fn build_snapshot_view(&mut self, publish_to_cache: bool) -> Result<()> {
        let key = searcher_key(&self.segments);
        self.shared
            .stats
            .read_cache_lookups
            .fetch_add(1, Ordering::Relaxed);
        if let Some(entry) = self.shared.searchers.lock().get(&key) {
            self.shared
                .stats
                .read_cache_hits
                .fetch_add(1, Ordering::Relaxed);
            self.searcher = Some(entry.reader.searcher());
            self.index = Some(entry.index.clone());
            self.reader = Some(entry.reader.clone());
            self.cached_parser = Some(Arc::clone(&entry.parser));
            self.rowid_readers = Arc::clone(&entry.rowid_readers);
            return Ok(());
        }
        self.shared
            .stats
            .read_cache_misses
            .fetch_add(1, Ordering::Relaxed);

        let mut files: HashMap<PathBuf, FileBytes> = HashMap::default();
        for segment in &self.segments {
            for (name, data) in &segment.data.files {
                files.insert(PathBuf::from(name), Arc::clone(data));
            }
            if !segment.deleted.is_empty() {
                // Serve the tombstone set as the segment's `.del` file so
                // the alive filter is enforced at the SegmentReader level
                // and every query path honors it.
                let bytes = with_tantivy_footer(alive_bitset_bytes(
                    segment.max_doc,
                    &segment.deleted,
                    &self.allocator,
                )?)?;
                files.insert(
                    PathBuf::from(tombstone_del_file_name(&segment.id())),
                    Arc::new(bytes),
                );
            }
        }
        let scratch = self.shared.scratch_index(&self.schema)?;
        let specs: Vec<SegmentMetaSpec> =
            self.segments.iter().map(LoadedSegment::meta_spec).collect();
        let meta_json = synthesize_meta_json(&scratch, &self.schema, &specs, &self.allocator)?;
        let directory = SnapshotDirectory::new(files, meta_json);
        let index = Index::open(directory)
            .map_err(|e| LimboError::InternalError(format!("FTS snapshot open: {e}")))?;
        self.register_tokenizers(&index);
        let reader = index
            .reader_builder()
            // Manual reload policy: this directory's `watch` cannot deliver
            // callbacks, so the default on-commit policy would never fire.
            .reload_policy(tantivy::ReloadPolicy::Manual)
            // FTS never reads stored documents: the rowid of a hit comes from
            // a fast field, and fts_highlight reads the text of the base
            // table. With no cache, the store reader of a segment makes no
            // block cache (a map with room for 100 blocks).
            .doc_store_cache_num_blocks(0)
            .try_into()
            .map_err(|e: tantivy::TantivyError| LimboError::InternalError(e.to_string()))?;
        let parser = self.build_query_parser(&index);
        let searcher = reader.searcher();
        let rowid_readers: Arc<[Column<i64>]> = searcher
            .segment_readers()
            .iter()
            .map(|segment| {
                segment
                    .fast_fields()
                    .i64(ROWID_FIELD)
                    .map_err(|e| LimboError::InternalError(format!("FTS fast field error: {e}")))
            })
            .collect::<Result<_>>()?;
        if publish_to_cache {
            self.shared.searchers.lock().put(SearcherCacheEntry {
                key,
                index: index.clone(),
                reader: IndexReader::clone(&reader),
                parser: Arc::clone(&parser),
                rowid_readers: Arc::clone(&rowid_readers),
            });
        }
        self.searcher = Some(searcher);
        self.index = Some(index);
        self.reader = Some(reader);
        self.cached_parser = Some(parser);
        self.rowid_readers = rowid_readers;
        Ok(())
    }

    /// Whether this cursor's assembled view may enter the shared searcher
    /// cache. A view containing this transaction's own uncommitted segments
    /// is keyed by ids other snapshots cannot construct, so sharing it is
    /// harmless — but it would waste a cache slot; keep only clean views.
    fn view_is_cacheable(&self) -> bool {
        self.own_published.is_empty()
            && self.doc_buffer.is_empty()
            && self.pending_tombstone_rows.is_empty()
    }

    /// Invalidate the assembled view after the segment set changed.
    fn invalidate_snapshot_view(&mut self) {
        self.index = None;
        self.reader = None;
        self.searcher = None;
        self.cached_parser = None;
        self.rowid_readers = Arc::default();
    }

    /// Make sure `self.searcher` reflects the current in-memory segment set.
    fn ensure_searcher(&mut self) -> Result<()> {
        if self.searcher.is_some() {
            return Ok(());
        }
        let cacheable = self.view_is_cacheable();
        self.build_snapshot_view(cacheable)
    }

    /// Drive the open/scan state machine until the snapshot (or, with
    /// `probe_only`, just the format detection) is complete.
    ///
    /// The machine runs three range scans over the backing rows — registry
    /// descriptors, tombstones, then chunks of segments the byte cache does
    /// not hold — and assembles the Tantivy view from the result. A store
    /// with no control row is either empty or was written by the
    /// pre-registry FTS implementation; the latter is refused with a
    /// rebuild hint, since that layout is not readable by this code.
    fn drive_open(&mut self) -> IOResultOr<()> {
        let conn = self
            .connection
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| {
                LimboError::InternalError("FTS cursor has no live connection".to_string())
            })?;
        let database_id = self.database_id.ok_or_else(|| {
            LimboError::InternalError("FTS database id is not initialized".to_string())
        })?;
        loop {
            match &mut self.state {
                FtsState::Init => {
                    self.open_cursor(&conn, database_id)?;
                    self.scan_segments.clear();
                    self.scan_tombs.clear();
                    self.scan_data.clear();
                    self.state = FtsState::SeekControl;
                }
                FtsState::SeekControl => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    let seek_key = seek_key_for_path(FTS2_CONTROL_PATH)?;
                    let seek_result = return_if_io!(cursor.seek(
                        SeekKey::IndexKey(seek_key.as_record_ref()),
                        SeekOp::GE { eq_only: false },
                    ));
                    self.state = match seek_result {
                        SeekResult::NotFound => FtsState::ProbeFormat { rewound: false },
                        SeekResult::TryAdvance => FtsState::AdvanceToControl,
                        SeekResult::Found => FtsState::ReadControl,
                    };
                }
                FtsState::AdvanceToControl => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    return_if_io!(cursor.next());
                    self.state = if cursor.has_record() {
                        FtsState::ReadControl
                    } else {
                        FtsState::ProbeFormat { rewound: false }
                    };
                }
                FtsState::ReadControl => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    if !cursor.has_record() {
                        self.state = FtsState::ProbeFormat { rewound: false };
                        continue;
                    }
                    let record = return_if_io!(cursor.record()).ok_or_else(|| {
                        LimboError::Corrupt("FTS cursor has no record payload".into())
                    })?;
                    let (path, _, bytes) = row_fields(record)?;
                    if path != FTS2_CONTROL_PATH {
                        self.state = FtsState::ProbeFormat { rewound: false };
                        continue;
                    }
                    self.control = Some(match FtsControl::decode(bytes)? {
                        ControlRecord::Current(control) => control,
                        ControlRecord::OtherVersion(format_version) => {
                            return Err(self.unsupported_format_error(format_version).into());
                        }
                    });
                    if self.probe_only {
                        // Insert fast path: the store is v2; nothing else
                        // needs loading to append segments.
                        self.state = FtsState::Ready;
                        return Ok(IOResult::Done(()));
                    }
                    self.state = FtsState::ScanSegments {
                        seeked: false,
                        advance_pending: false,
                        seen: HashSet::default(),
                    };
                }
                FtsState::ProbeFormat { rewound } => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    if !*rewound {
                        return_if_io!(cursor.rewind());
                        *rewound = true;
                    }
                    if !cursor.has_record() {
                        // Empty store with no control row. `create()` always
                        // stages the control row in the same transaction as
                        // the table, so this only happens when the backing
                        // table was recreated behind the index's back. A read
                        // sees an empty index; a write must not append
                        // segments the reader will later refuse for lacking
                        // a control row.
                        if self.opening_for_write {
                            return Err(LimboError::Corrupt(format!(
                                "FTS index {name} has a backing store with no control row \
                                 and cannot be written; rebuild it with `DROP INDEX {name}` \
                                 followed by `CREATE INDEX ... USING fts`",
                                name = self.shared.fields.index_name
                            ))
                            .into());
                        }
                        self.segments.clear();
                        self.snapshot_loaded = true;
                        self.state = FtsState::BuildIndex;
                        continue;
                    }
                    let record = return_if_io!(cursor.record()).ok_or_else(|| {
                        LimboError::Corrupt("FTS cursor has no record payload".into())
                    })?;
                    let (path, _, _) = row_fields(record)?;
                    if path.starts_with(FTS2_PATH_PREFIX) {
                        // v2 rows must be accompanied by the control row,
                        // which sorts inside the same scan range and was not
                        // found.
                        return Err(LimboError::Corrupt(
                            "FTS v2 store has rows but no control record".into(),
                        )
                        .into());
                    }
                    // Rows without the `fts2/` prefix were written by the
                    // pre-registry FTS implementation (a whole Tantivy
                    // directory keyed by file name). That layout is not
                    // supported; the index has to be rebuilt from the base
                    // table. `DROP INDEX` does not open the store, so the
                    // rebuild always works.
                    return Err(LimboError::InvalidArgument(format!(
                        "FTS index {name} was created by an older version of Turso \
                         and its storage format is no longer supported; rebuild it \
                         with `DROP INDEX {name}` followed by `CREATE INDEX ... USING fts`",
                        name = self.shared.fields.index_name
                    ))
                    .into());
                }
                FtsState::ScanSegments {
                    seeked,
                    advance_pending,
                    seen,
                } => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    if !*seeked {
                        turso_debug_assert!(
                            self.scan_segments.is_empty() && seen.is_empty(),
                            "FTS registry scan started with descriptors of another scan"
                        );
                        // The last full scan stored the number of segments
                        // that it saw. Make room for that number, so that the
                        // lists do not grow one doubling at a time.
                        let estimate = self.shared.visible_segment_estimate.load(Ordering::Relaxed);
                        self.scan_segments.reserve_exact(estimate);
                        seen.reserve(estimate);
                        self.scan_data.reserve(estimate);
                        let seek_key = seek_key_for_path(FTS2_SEGMENT_PREFIX)?;
                        let seek_result = return_if_io!(cursor.seek(
                            SeekKey::IndexKey(seek_key.as_record_ref()),
                            SeekOp::GE { eq_only: false },
                        ));
                        *seeked = true;
                        match seek_result {
                            SeekResult::NotFound => {
                                self.state = FtsState::ScanTombs {
                                    seeked: false,
                                    advance_pending: false,
                                };
                                continue;
                            }
                            SeekResult::TryAdvance => {
                                *advance_pending = true;
                            }
                            SeekResult::Found => {}
                        }
                    }
                    if *advance_pending {
                        return_if_io!(cursor.next());
                        *advance_pending = false;
                    }
                    if !cursor.has_record() {
                        self.state = FtsState::ScanTombs {
                            seeked: false,
                            advance_pending: false,
                        };
                        continue;
                    }
                    let record = return_if_io!(cursor.record()).ok_or_else(|| {
                        LimboError::Corrupt("FTS cursor has no record payload".into())
                    })?;
                    let (path, _, bytes) = row_fields(record)?;
                    let Some(uuid) = path.strip_prefix(FTS2_SEGMENT_PREFIX) else {
                        // Rows sit in key order and nothing sorts between
                        // the segment and tombstone ranges, so the only
                        // legitimate range end is a tombstone row (or no
                        // row at all, handled above). Anything else is a
                        // corrupted registry row; stopping silently here
                        // would drop every segment after it.
                        if !path.starts_with(FTS2_TOMB_PREFIX) {
                            return Err(LimboError::Corrupt(format!(
                                "FTS registry scan hit an unrecognized row: {path}"
                            ))
                            .into());
                        }
                        self.state = FtsState::ScanTombs {
                            seeked: false,
                            advance_pending: false,
                        };
                        continue;
                    };
                    let segment_id = parse_segment_id(uuid)?;
                    // Duplicate segment ids in one searcher trip a
                    // SearcherGeneration assert inside Tantivy; dedupe the
                    // registry scan defensively.
                    if seen.insert(segment_id) {
                        // A segment never changes, so the data in the byte
                        // cache is the data of this row, and the open does
                        // not need the list of its files. The row is still
                        // checked as a decode checks it.
                        let cached = self.shared.segment_bytes.lock().get(&segment_id);
                        let scanned = match cached {
                            Some(data) => {
                                let max_doc = SegmentDescriptor::decode_max_doc(bytes)?;
                                self.scan_data.insert(segment_id, data);
                                ScannedSegment::Cached {
                                    segment_id,
                                    max_doc,
                                }
                            }
                            None => ScannedSegment::Decoded(SegmentDescriptor::decode(
                                segment_id, bytes,
                            )?),
                        };
                        self.scan_segments.push(scanned);
                    } else {
                        let descriptor = SegmentDescriptor::decode(segment_id, bytes)?;
                        let existing = self
                            .scan_segments
                            .iter()
                            .find(|existing| existing.segment_id() == segment_id);
                        // The first row of a segment that the byte cache
                        // held has no decoded descriptor to compare.
                        let identical = match existing {
                            Some(ScannedSegment::Decoded(existing)) => {
                                Some(*existing == descriptor)
                            }
                            Some(ScannedSegment::Cached { .. }) | None => None,
                        };
                        tracing::error!(
                            segment = %segment_id.uuid_string(),
                            identical = ?identical,
                            existing = ?existing,
                            duplicate = ?descriptor,
                            "duplicate FTS registry row; keeping the first"
                        );
                    }
                    *advance_pending = true;
                }
                FtsState::ScanTombs {
                    seeked,
                    advance_pending,
                } => {
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    if !*seeked {
                        let seek_key = seek_key_for_path(FTS2_TOMB_PREFIX)?;
                        let seek_result = return_if_io!(cursor.seek(
                            SeekKey::IndexKey(seek_key.as_record_ref()),
                            SeekOp::GE { eq_only: false },
                        ));
                        *seeked = true;
                        match seek_result {
                            SeekResult::NotFound => {
                                self.state = self.chunk_load_state();
                                continue;
                            }
                            SeekResult::TryAdvance => {
                                *advance_pending = true;
                            }
                            SeekResult::Found => {}
                        }
                    }
                    if *advance_pending {
                        return_if_io!(cursor.next());
                        *advance_pending = false;
                    }
                    if !cursor.has_record() {
                        self.state = self.chunk_load_state();
                        continue;
                    }
                    let record = return_if_io!(cursor.record()).ok_or_else(|| {
                        LimboError::Corrupt("FTS cursor has no record payload".into())
                    })?;
                    let (path, _, _) = row_fields(record)?;
                    let Some(identity) = path.strip_prefix(FTS2_TOMB_PREFIX) else {
                        // Tombstones are the last v2 range; no row
                        // legitimately follows them. A mismatch mid-scan is
                        // a corrupted tombstone row, and stopping silently
                        // would resurrect every deleted doc after it.
                        return Err(LimboError::Corrupt(format!(
                            "FTS tombstone scan hit an unrecognized row: {path}"
                        ))
                        .into());
                    };
                    self.scan_tombs.insert(parse_document_identity(identity)?);
                    *advance_pending = true;
                }
                FtsState::LoadChunks {
                    queue,
                    pos,
                    chunks,
                    prefix,
                    advance_pending,
                } => {
                    let Some(descriptor_idx) = queue.get(*pos).copied() else {
                        self.state = FtsState::BuildIndex;
                        continue;
                    };
                    let segment_id = self.scan_segments[descriptor_idx].segment_id();
                    let cursor = self.fts_dir_cursor.as_mut().ok_or_else(|| {
                        LimboError::InternalError("cursor not initialized".into())
                    })?;
                    if prefix.is_none() {
                        let segment_prefix = segment_chunk_prefix(&segment_id);
                        let seek_key = seek_key_for_path(&segment_prefix)?;
                        let seek_result = return_if_io!(cursor.seek(
                            SeekKey::IndexKey(seek_key.as_record_ref()),
                            SeekOp::GE { eq_only: false },
                        ));
                        *prefix = Some(segment_prefix);
                        if matches!(seek_result, SeekResult::TryAdvance) {
                            *advance_pending = true;
                        }
                    }
                    if *advance_pending {
                        return_if_io!(cursor.next());
                        *advance_pending = false;
                    }
                    let mut segment_done = !cursor.has_record();
                    if !segment_done {
                        let record = return_if_io!(cursor.record()).ok_or_else(|| {
                            LimboError::Corrupt("FTS cursor has no record payload".into())
                        })?;
                        let (path, chunk_no, bytes) = row_fields(record)?;
                        let segment_prefix = prefix
                            .as_deref()
                            .expect("the seek to the first chunk row sets the prefix");
                        match path.strip_prefix(segment_prefix) {
                            Some(file_ord) => {
                                let file_ord: u32 = file_ord.parse().map_err(|_| {
                                    LimboError::Corrupt(format!(
                                        "FTS chunk row has malformed file ordinal: {path}"
                                    ))
                                })?;
                                if chunks
                                    .entry(file_ord)
                                    .or_default()
                                    .insert(chunk_no, bytes.to_vec())
                                    .is_some()
                                {
                                    return Err(LimboError::Corrupt(format!(
                                        "duplicate FTS chunk {path}:{chunk_no}"
                                    ))
                                    .into());
                                }
                                *advance_pending = true;
                            }
                            None => segment_done = true,
                        }
                    }
                    if segment_done {
                        let ScannedSegment::Decoded(descriptor) =
                            &self.scan_segments[descriptor_idx]
                        else {
                            unreachable!("the chunk queue holds only decoded segments");
                        };
                        let files = assemble_segment_files(
                            descriptor,
                            std::mem::take(chunks),
                            &self.allocator,
                        )?;
                        let data = Arc::new(segment_data_from_files(
                            &self.shared,
                            &self.schema,
                            descriptor.segment_id,
                            descriptor.max_doc,
                            files,
                            &self.allocator,
                        )?);
                        self.shared
                            .stats
                            .segment_loads
                            .fetch_add(1, Ordering::Relaxed);
                        self.shared.segment_bytes.lock().put(
                            descriptor.segment_id,
                            Arc::clone(&data),
                            fts_max_retained_cache_bytes(),
                        );
                        self.scan_data.insert(descriptor.segment_id, data);
                        *pos += 1;
                        *prefix = None;
                        *advance_pending = false;
                    }
                }
                FtsState::BuildIndex => {
                    if !self.snapshot_loaded {
                        // Adopt the scan results as the visible set.
                        let scanned = std::mem::take(&mut self.scan_segments);
                        let tombs = std::mem::take(&mut self.scan_tombs);
                        let mut data_by_id = std::mem::take(&mut self.scan_data);
                        let mut applied_tombstones = 0usize;
                        // A `collect` into a `Result` cannot reserve the
                        // number of segments, so the list grew by doubling.
                        let mut segments = Vec::with_capacity(scanned.len());
                        for scanned in scanned {
                            let id = scanned.segment_id();
                            let data = data_by_id.remove(&id).ok_or_else(|| {
                                LimboError::Corrupt(format!(
                                    "FTS segment {} has a registry row but no loaded data",
                                    id.uuid_string()
                                ))
                            })?;
                            // A tombstone names a document, not a segment.
                            // Find the position of each visible tombstone in
                            // this segment. A merge can move the document
                            // after the delete.
                            let deleted = data.identities.tombstoned_positions(&tombs);
                            applied_tombstones += deleted.len();
                            segments.push(LoadedSegment::new(id, scanned.max_doc(), data, deleted));
                        }
                        self.segments = segments;
                        if applied_tombstones < tombs.len() {
                            // A tombstone that names no visible document.
                            // A merge deletes the tombstones of the
                            // documents it drops, and nobody can delete a
                            // document twice, because the base row
                            // conflicts. So only a bug or a damaged store
                            // produces these. Skipping them is harmless,
                            // but they must not vanish silently.
                            tracing::warn!(
                                tombstones = tombs.len(),
                                applied = applied_tombstones,
                                "FTS store has tombstone rows naming no visible document"
                            );
                        }
                        self.snapshot_loaded = true;
                        // A full scan is ground truth for the auto-merge
                        // trigger heuristic; reconcile any drift.
                        self.shared
                            .visible_segment_estimate
                            .store(self.segments.len(), Ordering::Relaxed);
                    }
                    self.ensure_searcher()?;
                    self.state = FtsState::Ready;
                    return Ok(IOResult::Done(()));
                }
                FtsState::Ready => {
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// The state that loads chunk rows for scanned descriptors the byte
    /// cache does not already hold. Cache hits are collected here. The
    /// segments that the cache held at the scan are in `scan_data` already.
    fn chunk_load_state(&mut self) -> FtsState {
        let mut queue = Vec::new();
        let mut cache = self.shared.segment_bytes.lock();
        for (idx, scanned) in self.scan_segments.iter().enumerate() {
            let ScannedSegment::Decoded(descriptor) = scanned else {
                continue;
            };
            match cache.get(&descriptor.segment_id) {
                Some(data) => {
                    self.scan_data.insert(descriptor.segment_id, data);
                }
                None => queue.push(idx),
            }
        }
        FtsState::LoadChunks {
            queue,
            pos: 0,
            chunks: HashMap::default(),
            prefix: None,
            advance_pending: false,
        }
    }

    /// The error for a store whose control row has another format version.
    /// The code never reads or converts such a store. The user must rebuild
    /// the index from the base table. `DROP INDEX` does not open the store,
    /// so the rebuild always works.
    fn unsupported_format_error(&self, format_version: u32) -> LimboError {
        let age = if format_version < FTS_STORAGE_FORMAT_VERSION {
            "an older"
        } else {
            "a newer"
        };
        LimboError::InvalidArgument(format!(
            "FTS index {name} was created by {age} version of Turso (storage format \
             {format_version}, this version reads format {FTS_STORAGE_FORMAT_VERSION}) \
             and its storage format is not supported; rebuild it with \
             `DROP INDEX {name}` followed by `CREATE INDEX ... USING fts`",
            name = self.shared.fields.index_name
        ))
    }

    /// Load the snapshot view if this cursor skipped it (the insert fast
    /// path). Needed before the first delete or same-transaction query.
    fn ensure_snapshot_loaded(&mut self) -> IOResultOr<()> {
        if self.snapshot_loaded {
            return Ok(IOResult::Done(()));
        }
        if matches!(self.state, FtsState::Ready) {
            // The fast path stopped after format detection; resume with the
            // registry scan (the control row is already decoded).
            self.state = FtsState::ScanSegments {
                seeked: false,
                advance_pending: false,
                seen: HashSet::default(),
            };
        }
        self.probe_only = false;
        self.drive_open()
    }

    /// Make sure that the backing store exists. The first `create` creates
    /// it. Every later open finds it in the schema and does not run DDL.
    fn ensure_backing_store(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending_store_op.is_none() {
            self.pending_store_op = Some(context.create_backing_schema(&self.shared.store.schema)?);
        }
        let op = self.pending_store_op.as_mut().expect("set above");
        return_if_io!(op.step());
        self.pending_store_op = None;
        Ok(IOResult::Done(()))
    }

    /// Mint a fresh on-disk index incarnation. Drawn from the IO's random
    /// source when the cursor is attached to a database: two processes
    /// creating the same index in different files get different values,
    /// and the simulator's seeded IO hands out the same value on the same
    /// seed, so a seeded run replays byte for byte. Without an IO
    /// (connection-less unit tests) a process-local counter keeps values
    /// distinct.
    fn mint_index_incarnation(&self) -> u64 {
        let root = self.backing.as_ref().map_or(0, BackingStore::root_page) as u64;
        let entropy = self
            .io_random_u64()
            .unwrap_or_else(|| NEXT_FTS_INDEX_INCARNATION.fetch_add(1, Ordering::Relaxed));
        (root.rotate_left(32) ^ entropy).max(1)
    }

    /// One 64-bit draw from the pager's IO random source, if the cursor is
    /// attached to a database.
    fn io_random_u64(&self) -> Option<u64> {
        self.connection
            .as_ref()
            .and_then(Weak::upgrade)
            .zip(self.database_id)
            .and_then(|(conn, database_id)| conn.get_pager_from_database_index(&database_id).ok())
            .map(|pager| pager.io.generate_random_number() as u64)
    }

    /// Mint the id of a segment this cursor is about to build. The id is
    /// the key prefix of every backing row, so it decides B-tree layout;
    /// drawing it from the IO random source keeps seeded simulator runs
    /// replaying byte for byte (tantivy's own ids come from OS entropy).
    /// Without an IO, tantivy's random id is used.
    fn mint_segment_id(&self) -> SegmentId {
        let (Some(hi), Some(lo)) = (self.io_random_u64(), self.io_random_u64()) else {
            return SegmentId::generate_random();
        };
        let value = (u128::from(hi) << 64) | u128::from(lo);
        SegmentId::from_uuid_string(&format!("{value:032x}"))
            .expect("32 hex digits are a valid simple uuid")
    }

    /// Choose the first identity of the segment this cursor is about to
    /// build. Document `n` of the build gets `base + n`. Two random u64 draws
    /// form a 128-bit base for each build. The draws come from the
    /// same IO random source as segment ids, so seeded runs replay.
    fn mint_identity_base(&self) -> DocumentIdentity {
        let (Some(hi), Some(lo)) = (self.io_random_u64(), self.io_random_u64()) else {
            return DocumentIdentity::new(
                u128::from(NEXT_FTS_IDENTITY_BASE.fetch_add(1, Ordering::Relaxed)) << 64,
            );
        };
        DocumentIdentity::new((u128::from(hi) << 64) | u128::from(lo))
    }

    /// Build the buffered documents (if any) into immutable segments and
    /// stage their rows, plus any pending tombstone rows, for publication.
    fn stage_flush(&mut self) -> Result<()> {
        turso_assert!(
            self.publish.is_none(),
            "FTS staged a flush while a publication is in flight"
        );
        let mut inserts = Vec::new();
        let mut new_segments = Vec::new();
        if !self.doc_buffer.is_empty() {
            for (segment, rows) in self.build_segments()? {
                inserts.extend(rows);
                self.own_published.push(segment.id());
                self.shared.segment_bytes.lock().put(
                    segment.id(),
                    Arc::clone(&segment.data),
                    fts_max_retained_cache_bytes(),
                );
                new_segments.push(segment);
            }
        }
        for identity in self.pending_tombstone_rows.drain(..) {
            inserts.push(PendingRow {
                path: document_tombstone_path(identity),
                chunk_no: 0,
                bytes: Vec::new(),
            });
        }
        self.doc_buffer.clear();
        self.doc_buffer_bytes = 0;
        if inserts.is_empty() && new_segments.is_empty() {
            return Ok(());
        }
        self.publish = Some(Box::new(PendingPublish {
            inserter: Some(RowInserter::new(inserts)),
            deleter: None,
            apply: PublishApply::AppendSegments(new_segments),
        }));
        Ok(())
    }

    /// Serialize the buffered documents into immutable segments, each with
    /// its backing rows, in buffer order. One segment, built here, unless
    /// `PRAGMA fts_build_threads` is above 1 and the buffer holds more than
    /// one batch of documents or of text: then a segment for each batch up
    /// to the thread count, each built on its own thread.
    ///
    /// Every id is drawn here, on the cursor's thread and in segment order,
    /// before any build starts: the IO random source is read by no other
    /// thread, so a seeded run draws the same ids whatever the threads do. A
    /// build thread touches its documents and its own `BuildDirectory` and
    /// nothing of the pager, the cursor or the connection.
    fn build_segments(&mut self) -> Result<Vec<(LoadedSegment, Vec<PendingRow>)>> {
        let mut docs = std::mem::take(&mut self.doc_buffer);
        let bytes = std::mem::take(&mut self.doc_buffer_bytes);
        // A segment for each batch of documents, or of text where the documents are long.
        let count = docs
            .len()
            .div_ceil(BATCH_COMMIT_SIZE)
            .max(bytes.div_ceil(BUILD_BUFFER_BYTES_PER_THREAD))
            .clamp(1, self.build_threads().min(docs.len()));
        let per = docs.len().div_ceil(count);
        let mut slices = Vec::with_capacity(count);
        while docs.len() > per {
            let rest = docs.split_off(per);
            slices.push(std::mem::replace(&mut docs, rest));
        }
        slices.push(docs);
        let builds: Vec<SegmentBuild> = slices
            .into_iter()
            .map(|docs| SegmentBuild {
                segment_id: self.mint_segment_id(),
                identity_base: self.mint_identity_base(),
                docs,
            })
            .collect();
        let context = BuildContext {
            allocator: &self.allocator,
            schema: &self.schema,
            ngram_window: self.ngram_window,
            tokenizer_names: &self.shared.fields.tokenizer_names,
            identity_fields: (self.identity_hi_field, self.identity_lo_field),
        };
        let mut builds = builds.into_iter();
        let first = builds.next().expect("a flush builds at least one segment");
        let built: Vec<Result<(Option<LoadedSegment>, Vec<PendingRow>)>> = if builds.len() == 0 {
            vec![build_segment(&context, first)]
        } else {
            std::thread::scope(|scope| {
                let context = &context;
                let others: Vec<_> = builds
                    .map(|build| scope.spawn(move || build_segment(context, build)))
                    .collect();
                let mut built = vec![build_segment(context, first)];
                built.extend(others.into_iter().map(|other| {
                    other.join().unwrap_or_else(|_| {
                        Err(LimboError::InternalError(
                            "FTS segment build thread panicked".into(),
                        ))
                    })
                }));
                built
            })
        };
        let mut segments = Vec::with_capacity(built.len());
        for built in built {
            let (segment, rows) = built?;
            if let Some(segment) = segment {
                self.shared
                    .stats
                    .segment_builds
                    .fetch_add(1, Ordering::Relaxed);
                segments.push((segment, rows));
            }
        }
        Ok(segments)
    }

    /// The memory budget of the segment writer for `doc_count` buffered
    /// documents.
    ///
    /// Tantivy uses the budget only to size the initial hash table of terms:
    /// the largest power of two from 2^10 to 2^19 entries of 8 bytes that
    /// is less than a third of the budget. The table grows when it is half
    /// full, and the writer sorts the terms before it writes them, so the
    /// size does not change the segment files. Each build fills the table
    /// and `finalize` reads all of it, so a table that is too large for the
    /// batch makes the build slow.
    fn segment_memory_budget(doc_count: usize) -> usize {
        doc_count
            .saturating_mul(SEGMENT_MEMORY_BUDGET_BYTES_PER_DOC)
            .clamp(MIN_SEGMENT_MEMORY_BUDGET_BYTES, DEFAULT_MEMORY_BUDGET_BYTES)
    }

    /// Drive the in-flight publication (row deletions, then row inserts,
    /// then in-memory effects exactly once).
    fn drive_publish(&mut self) -> IOResultOr<()> {
        let Some(publish) = self.publish.as_mut() else {
            return Ok(IOResult::Done(()));
        };
        let cursor = self
            .fts_dir_cursor
            .as_mut()
            .ok_or_else(|| LimboError::InternalError("cursor not initialized".into()))?;
        if let Some(deleter) = publish.deleter.as_mut() {
            return_if_io!(deleter.step(cursor.as_mut()));
            publish.deleter = None;
        }
        if let Some(inserter) = publish.inserter.as_mut() {
            return_if_io!(inserter.step(cursor.as_mut()));
            publish.inserter = None;
        }
        let publish = *self.publish.take().expect("publication checked above");
        match publish.apply {
            PublishApply::Nothing => {}
            PublishApply::AppendSegments(new_segments) => {
                self.shared
                    .visible_segment_estimate
                    .fetch_add(new_segments.len(), Ordering::Relaxed);
                self.segments.extend(new_segments);
                self.invalidate_snapshot_view();
            }
            PublishApply::ReplaceSegments(segments) => {
                self.segments = segments;
                self.shared
                    .visible_segment_estimate
                    .store(self.segments.len(), Ordering::Relaxed);
                self.invalidate_snapshot_view();
            }
        }
        Ok(IOResult::Done(()))
    }

    /// Start a merge of `candidates`: claim their registry rows first, in
    /// snapshot order. `drive_merge_claim` finishes the claim and stages the
    /// merge of the segments this transaction got.
    fn stage_merge_claim(&mut self, candidates: &HashSet<SegmentId>) {
        let ordered = self
            .segments
            .iter()
            .map(LoadedSegment::id)
            .filter(|id| candidates.contains(id));
        self.merge_claim = Some(Box::new(SegmentClaimer::new(ordered)));
    }

    /// Finish the claim staged by `stage_merge_claim`, then build one
    /// segment out of the claimed segments and stage its publication. A
    /// segment another merge holds stays out. When every candidate is
    /// taken, nothing is staged and the merge is a no-op. Resumable: the
    /// claim survives an I/O yield.
    fn drive_merge_claim(&mut self) -> IOResultOr<()> {
        let Some(claimer) = self.merge_claim.as_mut() else {
            return Ok(IOResult::Done(()));
        };
        let cursor = self
            .fts_dir_cursor
            .as_mut()
            .ok_or_else(|| LimboError::InternalError("cursor not initialized".into()))?;
        return_if_io!(claimer.step(cursor.as_mut()));
        let claimer = *self.merge_claim.take().expect("claim checked above");
        let (claimed, taken) = claimer.into_outcome();
        self.shared
            .stats
            .merge_segments_claimed
            .fetch_add(claimed.len(), Ordering::Relaxed);
        self.shared
            .stats
            .merge_segments_skipped
            .fetch_add(taken.len(), Ordering::Relaxed);
        if claimed.is_empty() {
            tracing::debug!(
                taken = taken.len(),
                "FTS merge: another merge holds every candidate segment, skipping"
            );
            return Ok(IOResult::Done(()));
        }
        if !taken.is_empty() {
            tracing::debug!(
                claimed = claimed.len(),
                taken = taken.len(),
                "FTS merge: another merge holds some candidate segments, merging the rest"
            );
        }
        self.stage_merge_of_segments(&claimed.into_iter().collect())?;
        Ok(IOResult::Done(()))
    }

    /// Merge the given claimed segments into one (compacting tombstones
    /// away) and stage the result for publication: delete the chunk and
    /// tombstone rows of every claimed segment, insert the merged segment's
    /// rows, keep the rest untouched. The caller already deleted the
    /// registry rows of the claimed segments through `drive_merge_claim`,
    /// holds the writer slot, and drives the staged publication afterwards.
    fn stage_merge_of_segments(&mut self, candidate_ids: &HashSet<SegmentId>) -> Result<()> {
        self.ensure_searcher()?;
        let index = self
            .index
            .as_ref()
            .ok_or_else(|| LimboError::InternalError("FTS index not initialized".into()))?;
        // Merge inputs come from the snapshot view, whose synthesized
        // `.del` files carry this snapshot's tombstones — the merge compacts
        // deletes away for free. The merger silently drops inputs whose
        // meta claims zero live docs, which is exactly what retiring a
        // fully-tombstoned segment needs.
        let input_metas = index
            .searchable_segment_metas()
            .map_err(|e| LimboError::InternalError(format!("FTS optimize: {e}")))?;
        let input_segments: Vec<tantivy::Segment> = input_metas
            .iter()
            .filter(|meta| candidate_ids.contains(&meta.id()))
            .map(|meta| index.segment(meta.clone()))
            .collect();
        let build_dir = BuildDirectory::new(self.allocator.clone());
        let live_total: u64 = self
            .segments
            .iter()
            .filter(|segment| candidate_ids.contains(&segment.id()))
            .map(LoadedSegment::live_docs)
            .sum();
        let merged = if live_total > 0 {
            let merged_index = tantivy::indexer::merge_filtered_segments(
                &input_segments,
                IndexSettings::default(),
                vec![None; input_segments.len()],
                build_dir.clone(),
            )
            .map_err(|e| build_dir.write_error(e, "FTS merge failed"))?;
            let merged_metas = merged_index
                .searchable_segment_metas()
                .map_err(|e| LimboError::InternalError(format!("FTS merged metas: {e}")))?;
            let merged_meta = merged_metas
                .first()
                .ok_or_else(|| LimboError::InternalError("FTS merge produced no segment".into()))?;
            // `merge_filtered_segments` names its output after an OS-random
            // id; re-key the files to a minted one (see `mint_segment_id`).
            // Segment file bytes never embed the id, only the names do.
            let segment_id = self.mint_segment_id();
            let captured =
                rename_segment_files(build_dir.captured_files(), &merged_meta.id(), &segment_id)?;
            // The merge copied every surviving document's identity fast
            // field with the document. Read the merged segment's
            // identities back from that field.
            let identities = read_segment_identities(
                &self.shared.scratch_index(&self.schema)?,
                &self.schema,
                segment_id,
                merged_meta.max_doc(),
                captured.clone(),
                &self.allocator,
            )?;
            let (segment, rows) =
                segment_rows_from_files(segment_id, merged_meta.max_doc(), captured, identities)?;
            self.shared
                .stats
                .segment_builds
                .fetch_add(1, Ordering::Relaxed);
            segment.map(|segment| (segment, rows))
        } else {
            // Every visible document is tombstoned: retire everything and
            // publish nothing.
            None
        };

        // Delete the input rows: the chunk rows of every merged segment
        // (the claim already deleted the descriptor rows), plus the
        // tombstones of exactly the documents this merge dropped. Old
        // snapshots still see them through their MVCC version chains until
        // garbage collection passes them. Segments outside the candidate
        // set stay untouched.
        //
        // Tombstones of documents the merge kept stay. A tombstone that a
        // concurrent transaction adds against an input segment stays too.
        // Both name the document by identity, and the merged segment keeps
        // that identity, so a reader of the merged segment still applies
        // them. Deleting a dropped document's tombstone cannot lose a
        // concurrent delete either. The document's base row is already
        // deleted at this snapshot, so a transaction that deletes it again
        // conflicts on the base row and never commits.
        let mut deletes = Vec::new();
        let mut new_segments = Vec::new();
        for segment in &self.segments {
            let id = segment.id();
            if candidate_ids.contains(&id) {
                deletes.push(PathTarget::Prefix(segment_chunk_prefix(&id)));
                deletes.extend(
                    segment
                        .tombstoned_identities()
                        .map(|identity| PathTarget::Exact(document_tombstone_path(identity))),
                );
                self.shared.segment_bytes.lock().remove(&id);
            } else {
                new_segments.push(segment.clone());
            }
        }
        let mut inserts = Vec::new();
        if let Some((segment, rows)) = merged {
            tracing::debug!(
                inputs = candidate_ids.len(),
                survivors = new_segments.len(),
                merged_docs = segment.max_doc,
                "FTS merge: merged candidate segments"
            );
            inserts = rows;
            self.own_published.push(segment.id());
            self.shared.segment_bytes.lock().put(
                segment.id(),
                Arc::clone(&segment.data),
                fts_max_retained_cache_bytes(),
            );
            new_segments.push(segment);
        }
        self.publish = Some(Box::new(PendingPublish {
            inserter: Some(RowInserter::new(inserts)),
            deleter: Some(RowDeleter::new(deletes)),
            apply: PublishApply::ReplaceSegments(new_segments),
        }));
        Ok(())
    }

    /// Which visible segments the write-path merge should rewrite (B2):
    /// - a segment at least half tombstoned is always a candidate —
    ///   rewriting reclaims its dead space no matter how big it is;
    /// - otherwise candidates are every clean segment at or below the
    ///   smallest size layer holding at least two of them, so one huge
    ///   segment is not rewritten on every trigger.
    ///
    /// Returns an empty set when nothing is worth rewriting (no pair of
    /// mergeable clean segments and no tombstone-heavy segment).
    fn auto_merge_candidates(&self) -> HashSet<SegmentId> {
        /// ParadeDB-style size layers. Segments at or past the last
        /// boundary never merge on size grounds.
        const FTS_MERGE_LAYER_BYTES: [u64; 4] = [100 << 10, 1 << 20, 100 << 20, 1 << 30];
        fn segment_bytes(segment: &LoadedSegment) -> u64 {
            segment.file_bytes()
        }

        let mut candidates: HashSet<SegmentId> = self
            .segments
            .iter()
            .filter(|segment| {
                segment.max_doc > 0
                    && segment.deleted.len() as u64 * 2 >= u64::from(segment.max_doc)
            })
            .map(LoadedSegment::id)
            .collect();
        for ceiling in FTS_MERGE_LAYER_BYTES {
            let group: Vec<SegmentId> = self
                .segments
                .iter()
                .filter(|segment| {
                    !candidates.contains(&segment.id()) && segment_bytes(segment) <= ceiling
                })
                .map(LoadedSegment::id)
                .collect();
            if group.len() >= 2 {
                candidates.extend(group);
                return candidates;
            }
        }
        // No clean tier is mergeable; rewriting only pays off if a
        // tombstone-heavy segment reclaims space.
        candidates
    }

    /// Complete any in-flight or due batch publication before a mutation.
    /// The VDBE retries the current instruction when an operation returns
    /// `IOResult::IO`, so this must finish before Tantivy state changes.
    fn flush_gate(&mut self) -> IOResultOr<()> {
        if self.is_publishing() {
            return_if_io!(self.drive_publish());
        }
        // `>=`, not `==`: a delete can push several tombstones past the gate
        // in one step (one per live posting for the rowid), so the count can
        // legitimately overshoot the batch size between gates.
        if self.flush_due() {
            self.stage_flush()?;
            return_if_io!(self.drive_publish());
        }
        Ok(IOResult::Done(()))
    }

    /// The connection's `PRAGMA fts_build_threads`; 1 without a connection.
    fn build_threads(&self) -> usize {
        self.connection
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(1, |conn| conn.get_fts_build_threads().max(1) as usize)
    }

    /// Whether the buffer is due a flush: a batch of operations for each
    /// build thread, or, with more than one thread, their bound of text.
    fn flush_due(&self) -> bool {
        let threads = self.build_threads();
        self.pending_op_count() >= BATCH_COMMIT_SIZE * threads
            || threads > 1 && self.doc_buffer_bytes >= BUILD_BUFFER_BYTES_PER_THREAD * threads
    }

    /// Locate every live posting for `rowid` across the in-memory segment
    /// set. One rowid-term lookup per segment, checked against the
    /// transaction's own tombstone state (the searcher's alive bitsets may
    /// lag behind tombstones applied since the view was built).
    fn live_postings_for_rowid(&mut self, rowid: i64) -> Result<Vec<(SegmentId, u32)>> {
        if self.segments.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_searcher()?;
        let searcher = self
            .searcher
            .as_ref()
            .expect("searcher built by ensure_searcher");
        let segments_by_id: HashMap<_, _> = self
            .segments
            .iter()
            .map(|segment| (segment.id(), segment))
            .collect();
        let term = Term::from_field_i64(self.rowid_field, rowid);
        let mut hits = Vec::new();
        for segment_reader in searcher.segment_readers() {
            let segment_id = segment_reader.segment_id();
            let Some(segment) = segments_by_id.get(&segment_id) else {
                continue;
            };
            let inverted = segment_reader
                .inverted_index(self.rowid_field)
                .map_err(|e| LimboError::InternalError(format!("FTS rowid lookup: {e}")))?;
            // This is what `read_postings` does. But `read_postings` returns
            // `Option<SegmentPostings>`, which is about 2 KB and is moved
            // also when the segment does not have the rowid. Usually only one
            // segment has it.
            let Some(term_info) = inverted
                .get_term_info(&term)
                .map_err(|e| LimboError::InternalError(format!("FTS rowid postings: {e}")))?
            else {
                continue;
            };
            let mut postings = inverted
                .read_postings_from_terminfo(&term_info, IndexRecordOption::Basic)
                .map_err(|e| LimboError::InternalError(format!("FTS rowid postings: {e}")))?;
            loop {
                let doc_id = postings.doc();
                if doc_id == TERMINATED {
                    break;
                }
                // Raw postings are not alive-filtered; consult the
                // transaction's own tombstone state.
                if !segment.deleted.contains(&doc_id) {
                    hits.push((segment_id, doc_id));
                }
                postings.advance();
            }
        }
        Ok(hits)
    }

    fn constant_integer_expression(expr: &crate::ast::Expr) -> Option<i64> {
        match expr {
            crate::ast::Expr::Parenthesized(expressions) if expressions.len() == 1 => {
                Self::constant_integer_expression(&expressions[0])
            }
            _ => match crate::util::parse_signed_number(expr).ok()? {
                Value::Numeric(crate::numeric::Numeric::Integer(value)) => Some(value),
                Value::Numeric(crate::numeric::Numeric::Float(value)) => {
                    crate::util::cast_real_to_integer(f64::from(value)).ok()
                }
                Value::Null | Value::Text(_) | Value::Blob(_) => None,
            },
        }
    }

    /// Purge this transaction's published-but-uncommitted segments from the
    /// shared caches (rollback paths).
    fn purge_own_published(&mut self) {
        if self.own_published.is_empty() {
            return;
        }
        let mut bytes = self.shared.segment_bytes.lock();
        for id in &self.own_published {
            bytes.remove(id);
        }
        drop(bytes);
        self.shared
            .searchers
            .lock()
            .purge_segments(&self.own_published);
        self.own_published.clear();
    }

    /// Reset every piece of per-transaction state. Used by abort, rollback,
    /// savepoint rollback (coarse: the next access rescans from the
    /// correctly reverted backing rows), and close.
    fn reset_to_init(&mut self) {
        self.release_writer_slot();
        self.doc_buffer.clear();
        self.doc_buffer_bytes = 0;
        self.pending_tombstone_rows.clear();
        self.publish = None;
        self.merge_claim = None;
        self.optimize_state = OptimizeState::Start;
        self.statement_commit_state = StatementCommitState::Start;
        self.segments.clear();
        self.snapshot_loaded = false;
        self.scan_segments.clear();
        self.scan_tombs.clear();
        self.scan_data.clear();
        self.control = None;
        self.invalidate_snapshot_view();
        // The pool of the pager keeps the allocation of the cursor for the
        // next statement that opens a cursor.
        if let Some(cursor) = self.fts_dir_cursor.take() {
            cursor.recycle();
        }
        self.backing = None;
        self.current_hits.clear();
        self.streaming_hits = None;
        self.hit_pos = 0;
        self.probe_only = false;
        self.opening_for_write = false;
        self.state = FtsState::Init;
    }
}

/// Load one segment's resident state from its assembled files: the bytes
/// and the document identities read from the identity fast field.
fn segment_data_from_files(
    shared: &FtsShared,
    schema: &Schema,
    segment_id: SegmentId,
    max_doc: u32,
    files: HashMap<String, FileBytes>,
    allocator: &DynAllocator,
) -> Result<SegmentData> {
    let by_path = files
        .iter()
        .map(|(name, bytes)| (PathBuf::from(name), Arc::clone(bytes)))
        .collect();
    let identities = read_segment_identities(
        &shared.scratch_index(schema)?,
        schema,
        segment_id,
        max_doc,
        by_path,
        allocator,
    )?;
    Ok(SegmentData::new(files, identities))
}

/// Read every document's identity out of one segment's fast field, in
/// position order. This opens the segment alone through a synthesized
/// snapshot view. No tombstones apply, because a reader needs the
/// identities of deleted documents to find their positions.
fn read_segment_identities(
    scratch: &Index,
    schema: &Schema,
    segment_id: SegmentId,
    max_doc: u32,
    files: HashMap<PathBuf, FileBytes>,
    allocator: &DynAllocator,
) -> Result<SegmentIdentities> {
    let spec = SegmentMetaSpec::new(segment_id, max_doc, 0);
    let meta_json = synthesize_meta_json(scratch, schema, &[spec], allocator)?;
    let directory = SnapshotDirectory::new(files, meta_json);
    let index = Index::open(directory)
        .map_err(|e| LimboError::InternalError(format!("FTS segment open: {e}")))?;
    let meta = index
        .searchable_segment_metas()
        .map_err(|e| LimboError::InternalError(format!("FTS segment metas: {e}")))?
        .into_iter()
        .next()
        .ok_or_else(|| LimboError::InternalError("FTS segment view has no segment".into()))?;
    let reader = SegmentReader::open(&index.segment(meta))
        .map_err(|e| LimboError::InternalError(format!("FTS segment reader: {e}")))?;
    let hi = reader.fast_fields().u64(IDENTITY_HI_FIELD).map_err(|e| {
        LimboError::Corrupt(format!(
            "FTS segment {} has no document identity high column; rebuild the index: {e}",
            segment_id.uuid_string()
        ))
    })?;
    let lo = reader.fast_fields().u64(IDENTITY_LO_FIELD).map_err(|e| {
        LimboError::Corrupt(format!(
            "FTS segment {} has no document identity low column; rebuild the index: {e}",
            segment_id.uuid_string()
        ))
    })?;
    let identity_at = |position: u32| {
        hi.first(position)
            .zip(lo.first(position))
            .map(|(hi, lo)| DocumentIdentity::new((u128::from(hi) << 64) | u128::from(lo)))
            .ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "FTS segment {} document {position} has no identity",
                    segment_id.uuid_string()
                ))
            })
    };
    // A segment from one build has consecutive identities, which need no
    // list. Read them without a list, up to the first identity that is not
    // the next one.
    if max_doc == 0 {
        return Ok(SegmentIdentities::new(Vec::new()));
    }
    let first = identity_at(0)?;
    let mut position = 1;
    while position < max_doc && identity_at(position)? == first.plus(position) {
        position += 1;
    }
    if position == max_doc {
        return Ok(SegmentIdentities::Consecutive {
            first,
            len: max_doc,
        });
    }
    // A `collect` into a `Result` cannot reserve the exact number of
    // documents, so the list grew by doubling.
    let mut by_position = Vec::new();
    by_position.try_reserve_exact(max_doc as usize)?;
    by_position.extend((0..position).map(|position| first.plus(position)));
    for position in position..max_doc {
        by_position.push(identity_at(position)?);
    }
    Ok(SegmentIdentities::listed(by_position))
}

/// Assemble one segment's files from its scanned chunk rows, validating
/// them against the descriptor.
fn assemble_segment_files(
    descriptor: &SegmentDescriptor,
    mut chunks: HashMap<u32, HashMap<i64, Vec<u8>>>,
    allocator: &DynAllocator,
) -> Result<HashMap<String, FileBytes>> {
    let mut files: HashMap<String, FileBytes> = HashMap::default();
    for (file_ord, entry) in descriptor.files.iter().enumerate() {
        let file_ord = file_ord as u32;
        let chunk_map = chunks.remove(&file_ord).ok_or_else(|| {
            LimboError::Corrupt(format!(
                "FTS segment {} is missing chunks for file {}",
                descriptor.segment_id.uuid_string(),
                entry.name
            ))
        })?;
        if chunk_map.len() != entry.num_chunks as usize {
            return Err(LimboError::Corrupt(format!(
                "FTS segment file {} has {} chunks but the descriptor records {}",
                entry.name,
                chunk_map.len(),
                entry.num_chunks
            )));
        }
        let assembled = assemble_chunks(std::path::Path::new(&entry.name), chunk_map, allocator)?;
        if assembled.len() as u64 != entry.size {
            return Err(LimboError::Corrupt(format!(
                "FTS segment file {} has {} bytes but the descriptor records {}",
                entry.name,
                assembled.len(),
                entry.size
            )));
        }
        files.insert(entry.name.clone(), assembled);
    }
    if !chunks.is_empty() {
        return Err(LimboError::Corrupt(format!(
            "FTS segment {} stores chunks for files absent from its descriptor",
            descriptor.segment_id.uuid_string()
        )));
    }
    Ok(files)
}

/// Concatenate one file's chunk rows (`chunk_no` → bytes) into whole bytes.
#[turso_macros::allocation_site(crate::alloc::FtsAllocationSite::AssembleBuffer)]
fn assemble_chunks(
    path: &std::path::Path,
    mut chunks: HashMap<i64, Vec<u8>>,
    allocator: &DynAllocator,
) -> Result<FileBytes> {
    let max_chunk =
        chunks.keys().max().copied().ok_or_else(|| {
            LimboError::Corrupt(format!("FTS file {} has no chunks", path.display()))
        })?;
    if max_chunk < 0 {
        return Err(LimboError::Corrupt(format!(
            "FTS file {} has a negative chunk number",
            path.display()
        )));
    }
    let total = chunks.values().try_fold(0usize, |total, chunk| {
        total
            .checked_add(chunk.len())
            .ok_or(LimboError::OutOfMemory)
    })?;
    let mut assembled = DynVec::try_with_capacity_in(total, allocator.clone())?;
    for chunk_no in 0..=max_chunk {
        let data = chunks.remove(&chunk_no).ok_or_else(|| {
            LimboError::Corrupt(format!(
                "FTS file {} is missing chunk {}",
                path.display(),
                chunk_no
            ))
        })?;
        assembled.try_extend(data)?;
    }
    if !chunks.is_empty() {
        // Keys outside `0..=max_chunk` (a negative chunk number next to
        // valid ones) were counted into `total` but never written.
        return Err(LimboError::Corrupt(format!(
            "FTS file {} has chunk numbers outside 0..={}",
            path.display(),
            max_chunk
        )));
    }
    turso_assert!(
        assembled.len() == total,
        "FTS chunk assembly must write exactly the bytes it counted"
    );
    Ok(Arc::new(assembled))
}

/// Turn a built segment's captured files into a `LoadedSegment` plus its
/// descriptor and chunk rows.
/// Re-key captured segment files from segment id `from` to `to`. Tantivy
/// names every component `<segment uuid>.<ext>`; the bytes never carry the
/// id, so a rename is all a merged segment needs to take a minted id.
fn rename_segment_files(
    files: HashMap<PathBuf, FileBytes>,
    from: &SegmentId,
    to: &SegmentId,
) -> Result<HashMap<PathBuf, FileBytes>> {
    let from = from.uuid_string();
    let to = to.uuid_string();
    files
        .into_iter()
        .map(|(path, bytes)| {
            let rest = path
                .to_str()
                .and_then(|name| name.strip_prefix(from.as_str()))
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "FTS merge wrote a file that is not named after its segment: {}",
                        path.display()
                    ))
                })?;
            Ok((PathBuf::from(format!("{to}{rest}")), bytes))
        })
        .collect()
}

/// Register on `index` every tokenizer an FTS index may name: the built-in
/// ones, the n-gram one over `ngram_window`, and the registered ones in
/// `tokenizer_names`.
fn register_tokenizers(index: &Index, ngram_window: (usize, usize), tokenizer_names: &[String]) {
    let tokenizers = index.tokenizers();
    tokenizers.register("raw", RawTokenizer::default());
    tokenizers.register("simple", SimpleTokenizer::default());
    tokenizers.register("whitespace", WhitespaceTokenizer::default());
    let russian_stemmer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(tantivy::tokenizer::LowerCaser)
        .filter(RussianYoToYeFilter)
        .filter(Stemmer::new(Language::Russian))
        .build();
    // Do not add en_stem's 40-byte RemoveLongFilter here: long Russian
    // words can exceed 40 UTF-8 bytes because Cyrillic letters use two bytes.
    tokenizers.register("ru_stem", russian_stemmer);
    // Full n-grams for substring matching (not prefix-only). The window
    // comes from the WITH clause `min_gram`/`max_gram` keys and was
    // validated at CREATE INDEX time, so construction cannot fail here.
    let (min_gram, max_gram) = ngram_window;
    if let Ok(ngram) = NgramTokenizer::new(min_gram, max_gram, false) {
        // Lowercase the n-grams so matching is case-insensitive, like the
        // other tokenizers.
        let analyzer = TextAnalyzer::builder(ngram)
            .filter(tantivy::tokenizer::LowerCaser)
            .build();
        tokenizers.register("ngram", analyzer);
    }
    // The attachment refused an unregistered name, and registration
    // never removes one, so every name it holds resolves here.
    for name in tokenizer_names {
        if let Some(analyzer) = registered_tokenizer(name) {
            tokenizers.register(name, analyzer);
        }
    }
}

/// What every segment build of one flush reads: nothing of the pager, the
/// cursor or the connection, so a build may run on any thread.
struct BuildContext<'a> {
    allocator: &'a DynAllocator,
    schema: &'a Schema,
    ngram_window: (usize, usize),
    tokenizer_names: &'a [String],
    /// The identity's high and low halves.
    identity_fields: (Field, Field),
}

/// One segment to build: its id, the identity of its first document, and
/// its documents in order.
struct SegmentBuild {
    segment_id: SegmentId,
    identity_base: DocumentIdentity,
    docs: Vec<BufferedDoc>,
}

/// Serialize `build`'s documents into one immutable segment through a
/// private `BuildDirectory`, and return it with its backing rows.
///
/// This is what `IndexWriter`'s worker thread does internally, minus the
/// `SegmentUpdater` handoff: no `meta.json` write reaches storage, no
/// `.managed.json`, no lock file, no merge. Returns `None` when the build
/// produced no documents.
fn build_segment(
    context: &BuildContext<'_>,
    build: SegmentBuild,
) -> Result<(Option<LoadedSegment>, Vec<PendingRow>)> {
    let SegmentBuild {
        segment_id,
        identity_base,
        docs,
    } = build;
    let build_dir = BuildDirectory::new(context.allocator.clone());
    // `Index::create` writes the initial meta.json into the build
    // directory's in-memory slot; it never reaches the B-tree.
    let index = Index::create(
        build_dir.clone(),
        context.schema.clone(),
        IndexSettings::default(),
    )
    .map_err(|e| build_dir.write_error(e, "FTS build index"))?;
    // The segment writer pulls tokenizers off `segment.index()`, so the
    // build index needs the same registrations as the read side.
    register_tokenizers(&index, context.ngram_window, context.tokenizer_names);
    let segment = index.segment(index.new_segment_meta(segment_id, 0));
    let memory_budget = FtsCursor::segment_memory_budget(docs.len());
    let mut writer = SegmentWriter::for_segment(memory_budget, segment)
        .map_err(|e| build_dir.write_error(e, "FTS segment writer"))?;
    let (identity_hi_field, identity_lo_field) = context.identity_fields;
    let mut added = 0u32;
    for buffered in docs {
        let mut document = buffered.doc;
        let identity = identity_base.plus(added).raw();
        document.add_u64(identity_hi_field, (identity >> 64) as u64);
        document.add_u64(identity_lo_field, identity as u64);
        writer
            .add_document(AddOperation {
                // Opstamps are never persisted in segment data; they only
                // order deletes inside IndexWriter, which does not exist
                // here.
                opstamp: 0,
                document,
            })
            .map_err(|e| build_dir.write_error(e, "FTS add_document"))?;
        added += 1;
    }
    let max_doc = writer.max_doc();
    turso_assert!(
        max_doc == added,
        "FTS segment writer must assign one position per added document"
    );
    if max_doc == 0 {
        return Ok((None, Vec::new()));
    }
    writer
        .finalize()
        .map_err(|e| build_dir.write_error(e, "FTS segment finalize"))?;

    let identities = SegmentIdentities::Consecutive {
        first: identity_base,
        len: max_doc,
    };
    let captured = build_dir.captured_files();
    segment_rows_from_files(segment_id, max_doc, captured, identities)
}

fn segment_rows_from_files(
    segment_id: SegmentId,
    max_doc: u32,
    captured: HashMap<PathBuf, FileBytes>,
    identities: SegmentIdentities,
) -> Result<(Option<LoadedSegment>, Vec<PendingRow>)> {
    let mut file_names: Vec<String> = captured
        .keys()
        .filter_map(|path| path.to_str().map(str::to_string))
        .collect();
    // Deterministic file order keeps descriptors stable.
    file_names.sort();
    let mut inserts = Vec::new();
    let mut entries = Vec::new();
    let mut data_files: HashMap<String, FileBytes> = HashMap::default();
    for (file_ord, name) in file_names.into_iter().enumerate() {
        let bytes = captured
            .get(std::path::Path::new(&name))
            .expect("name enumerated from this map");
        let file_ord = u32::try_from(file_ord)
            .map_err(|_| LimboError::InternalError("FTS segment has too many files".into()))?;
        let chunk_path = segment_chunk_path(&segment_id, file_ord);
        let rows = chunk_rows(&chunk_path, bytes, DEFAULT_CHUNK_SIZE);
        entries.push(SegmentFileEntry {
            name: name.clone(),
            size: bytes.len() as u64,
            num_chunks: rows.len() as u32,
        });
        inserts.extend(rows);
        data_files.insert(name, Arc::clone(bytes));
    }
    let descriptor = SegmentDescriptor {
        segment_id,
        max_doc,
        files: entries,
    };
    inserts.push(PendingRow {
        path: segment_registry_path(&segment_id),
        chunk_no: 0,
        bytes: descriptor.encode()?,
    });
    let segment = LoadedSegment::new(
        descriptor.segment_id,
        descriptor.max_doc,
        Arc::new(SegmentData::new(data_files, identities)),
        BTreeSet::new(),
    );
    Ok((Some(segment), inserts))
}

/// Test helper: delete every row of an FTS index's backing store, leaving a
/// store that exists but has no control row. Drive `step` to completion
/// inside a write transaction. Only reachable state this simulates: the
/// backing table recreated behind the index's back.
#[cfg(feature = "test_helper")]
pub struct FtsBackingRowWiper {
    cursor: Box<dyn CursorTrait>,
    deleter: RowDeleter,
}

#[cfg(feature = "test_helper")]
impl FtsBackingRowWiper {
    pub fn new(conn: &Arc<Connection>, database_id: usize, index_name: &str) -> Result<Self> {
        let cursor = BackingStore::lookup(conn, database_id, FtsStore::new(index_name).index())?
            .ok_or_else(|| {
                LimboError::InternalError(format!("FTS backing store for {index_name} not found"))
            })?
            .open_cursor()?;
        Ok(Self {
            cursor,
            // Every path is a prefix match for the empty string.
            deleter: RowDeleter::new(vec![PathTarget::Prefix(String::new())]),
        })
    }

    pub fn step(&mut self) -> IOResultOr<()> {
        self.deleter.step(self.cursor.as_mut())
    }
}

/// Test helper: enumerate every raw row of an FTS index's backing store as
/// `(path, chunk_no, byte_len, fnv64-of-bytes)`. Drive `step` to completion
/// inside a read transaction; rows land in `rows` in key order, including
/// physical duplicates the reader normally dedupes.
#[cfg(feature = "test_helper")]
pub struct FtsBackingRowDumper {
    cursor: Box<dyn CursorTrait>,
    started: bool,
    advance_pending: bool,
    pub rows: Vec<(String, i64, usize, u64)>,
    #[doc(hidden)]
    pub row_bytes: Vec<Vec<u8>>,
}

#[cfg(feature = "test_helper")]
impl FtsBackingRowDumper {
    pub fn new(conn: &Arc<Connection>, database_id: usize, index_name: &str) -> Result<Self> {
        let cursor = BackingStore::lookup(conn, database_id, FtsStore::new(index_name).index())?
            .ok_or_else(|| {
                LimboError::InternalError(format!("FTS backing store for {index_name} not found"))
            })?
            .open_cursor()?;
        Ok(Self {
            cursor,
            started: false,
            advance_pending: false,
            rows: Vec::new(),
            row_bytes: Vec::new(),
        })
    }

    pub fn step(&mut self) -> IOResultOr<()> {
        loop {
            if !self.started {
                return_if_io!(self.cursor.rewind());
                self.started = true;
            }
            if self.advance_pending {
                return_if_io!(self.cursor.next());
                self.advance_pending = false;
            }
            if !self.cursor.has_record() {
                return Ok(IOResult::Done(()));
            }
            let record = return_if_io!(self.cursor.record()).ok_or_else(|| {
                LimboError::Corrupt("FTS dump cursor has no record payload".into())
            })?;
            let (path, chunk_no, bytes) = row_fields(record)?;
            let hash = bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
                (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
            });
            self.rows
                .push((path.to_string(), chunk_no, bytes.len(), hash));
            self.row_bytes.push(bytes.to_vec());
            self.advance_pending = true;
        }
    }
}

// ============================ trait impl ============================

impl Drop for FtsCursor {
    fn drop(&mut self) {
        self.release_writer_slot();
        let is_publishing = self.is_publishing();
        if self.pending_op_count() != 0 || is_publishing {
            tracing::error!(
                pending_ops = self.pending_op_count(),
                is_publishing,
                "FTS cursor dropped before explicit statement finalization"
            );
            debug_assert!(
                crate::thread::panicking(),
                "FTS cursor dropped with pending persistence work"
            );
        }
    }
}

impl IndexMethodCursor for FtsCursor {
    /// Creates the FTS index storage (internal BTree table for segment
    /// rows) and stages the v2 control row.
    fn create(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let conn = context.connection()?;
        let database_id = context.database().id;
        self.allocator = conn.get_source_database(database_id).allocators.fts.clone();
        self.database_id = Some(database_id);
        self.connection = Some(Arc::downgrade(&conn));
        if self.is_publishing() {
            return_if_io!(self.drive_publish());
            return Ok(IOResult::Done(()));
        }
        return_if_io!(self.ensure_backing_store(context));
        self.open_cursor(&conn, database_id)?;
        self.claim_writer_slot()?;
        let control = FtsControl::new(self.mint_index_incarnation());
        self.publish = Some(Box::new(PendingPublish {
            inserter: Some(RowInserter::new(vec![PendingRow {
                path: FTS2_CONTROL_PATH.to_string(),
                chunk_no: 0,
                bytes: control.encode(),
            }])),
            deleter: None,
            apply: PublishApply::Nothing,
        }));
        self.control = Some(control);
        // A fresh index has an empty visible set; the CREATE INDEX
        // statement's population inserts can proceed without a scan.
        self.segments.clear();
        self.snapshot_loaded = true;
        self.state = FtsState::Ready;
        return_if_io!(self.drive_publish());
        Ok(IOResult::Done(()))
    }

    /// Destroys the FTS index, dropping all storage and clearing caches.
    fn destroy(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let conn = context.connection()?;
        let database_id = context.database().id;
        self.allocator = conn.get_source_database(database_id).allocators.fts.clone();
        self.database_id = Some(database_id);
        self.connection = Some(Arc::downgrade(&conn));
        if let Some(op) = self.pending_store_op.as_mut() {
            return_if_io!(op.step());
            self.pending_store_op = None;
            self.state = FtsState::Init;
            return Ok(IOResult::Done(()));
        }
        tracing::debug!(
            "FTS destroy: dropping internal storage {}",
            self.shared.store.table_name()
        );

        self.open_cursor(&conn, database_id)?;
        self.claim_writer_slot()?;

        // Drop in-memory state and shared caches. The drop is not committed
        // yet, but a recreated index mints fresh segment ids, so no stale
        // cache entry can ever validate against it; clearing is safe and
        // frees the bytes immediately.
        self.segments.clear();
        self.snapshot_loaded = false;
        self.invalidate_snapshot_view();
        self.fts_dir_cursor = None;
        self.backing = None;
        self.control = None;
        *self.shared.segment_bytes.lock() = SegmentByteCache::default();
        *self.shared.searchers.lock() = SearcherCache::default();

        let mut op = context.drop_backing_schema(&self.shared.store.schema)?;
        if let IOResult::IO(io) = op.step()? {
            self.pending_store_op = Some(op);
            return Ok(IOResult::IO(io));
        }

        self.state = FtsState::Init;
        Ok(IOResult::Done(()))
    }

    /// Opens the index for reading: scan the visible registry rows at this
    /// snapshot and assemble a searcher over exactly those segments.
    fn open_read(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let conn = context.connection()?;
        let database_id = context.database().id;
        self.allocator = conn.get_source_database(database_id).allocators.fts.clone();
        self.database_id = Some(database_id);
        self.connection = Some(Arc::downgrade(&conn));
        if matches!(self.state, FtsState::Ready) {
            return self.ensure_snapshot_loaded();
        }
        self.probe_only = false;
        self.drive_open()
    }

    /// Opens the index for writing. Pure inserts only need to know the
    /// store's format — they append segments without reading the index —
    /// so this stops after format detection.
    fn open_write(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let conn = context.connection()?;
        let database_id = context.database().id;
        self.allocator = conn.get_source_database(database_id).allocators.fts.clone();
        self.database_id = Some(database_id);
        self.connection = Some(Arc::downgrade(&conn));
        self.opening_for_write = true;
        if matches!(self.state, FtsState::Ready) {
            return Ok(IOResult::Done(()));
        }
        return_if_io!(self.ensure_backing_store(context));
        if !self.snapshot_loaded {
            self.probe_only = true;
        }
        let result = self.drive_open();
        if !matches!(result, Ok(IOResult::IO(_))) {
            self.probe_only = false;
            self.opening_for_write = false;
        }
        result
    }

    /// Buffers a document for the next segment build. Values are indexed
    /// columns followed by rowid.
    fn insert(&mut self, values: &[Register]) -> IOResultOr<()> {
        self.claim_writer_slot()?;
        return_if_io!(self.flush_gate());

        // Last register is rowid
        let rowid_reg = values.last().ok_or_else(|| {
            LimboError::InternalError("FTS insert requires at least rowid".into())
        })?;
        let rowid = match rowid_reg {
            Register::Value(Value::Numeric(crate::numeric::Numeric::Integer(i))) => *i,
            _ => {
                return Err(LimboError::InternalError("FTS rowid must be integer".into()).into());
            }
        };

        let mut doc = TantivyDocument::default();
        doc.add_i64(self.rowid_field, rowid);
        let mut text_bytes = 0usize;

        for (role, reg) in self.shared.fields.roles.iter().zip(&values[..values.len() - 1]) {
            let (col, field) = match *role {
                ColumnRole::Text(i) => &self.shared.fields.indexed[i],
                ColumnRole::Filter(field) => {
                    match reg.get_value() {
                        Value::Numeric(crate::numeric::Numeric::Integer(v)) => {
                            doc.add_i64(field, *v)
                        }
                        Value::Null => {}
                        _ => {
                            return Err(LimboError::Constraint(
                                "FTS filter column must hold an integer or NULL".into(),
                            )
                            .into())
                        }
                    }
                    continue;
                }
                ColumnRole::Tie(halves) => {
                    match reg.get_value() {
                        Value::Blob(bytes) => {
                            let bytes: &[u8] = bytes.as_ref();
                            if bytes.len() != 16 {
                                return Err(LimboError::Constraint(format!(
                                    "FTS tie column must hold 16 bytes, got {}",
                                    bytes.len()
                                ))
                                .into());
                            }
                            for (field, half) in halves.iter().zip(bytes.chunks_exact(8)) {
                                doc.add_u64(
                                    *field,
                                    u64::from_be_bytes(half.try_into().expect("8 bytes")),
                                );
                            }
                        }
                        Value::Null => {}
                        _ => {
                            return Err(LimboError::Constraint(
                                "FTS tie column must hold a 16-byte BLOB or NULL".into(),
                            )
                            .into())
                        }
                    }
                    continue;
                }
                ColumnRole::Sum(limbs) => {
                    match reg.get_value() {
                        Value::Blob(bytes) => {
                            let bytes: &[u8] = bytes.as_ref();
                            if bytes.len() != 32 {
                                return Err(LimboError::Constraint(format!(
                                    "FTS sum column must hold 32 bytes, got {}",
                                    bytes.len()
                                ))
                                .into());
                            }
                            for (field, limb) in limbs.iter().zip(bytes.chunks_exact(8)) {
                                doc.add_u64(
                                    *field,
                                    u64::from_le_bytes(limb.try_into().expect("8 bytes")),
                                );
                            }
                        }
                        Value::Null => {}
                        _ => {
                            return Err(LimboError::Constraint(
                                "FTS sum column must hold a 32-byte BLOB or NULL".into(),
                            )
                            .into())
                        }
                    }
                    continue;
                }
                ColumnRole::Intervals(field) => {
                    match reg.get_value() {
                        Value::Blob(bytes) => {
                            let bytes: &[u8] = bytes.as_ref();
                            validate_intervals(bytes)?;
                            doc.add_bytes(field, bytes);
                        }
                        Value::Null => {}
                        _ => {
                            return Err(LimboError::Constraint(
                                "FTS interval column must hold a BLOB or NULL".into(),
                            )
                            .into())
                        }
                    }
                    continue;
                }
            };
            if matches!(
                self.schema.get_field_entry(*field).field_type(),
                FieldType::JsonObject(_)
            ) {
                add_json_value(&mut doc, *field, &col.name, reg)?;
                continue;
            }
            match reg {
                Register::Value(Value::Text(t)) => {
                    text_bytes += t.as_str().len();
                    doc.add_text(*field, t.as_str());
                }
                Register::Value(Value::Null) => continue,
                // Coerce every non-NULL value to text before tokenizing, the
                // way FTS5's sqlite3_value_text() does. Skipping them would
                // make the index silently miss rows a plain scan matches.
                Register::Value(value) => {
                    if let Some(text) = value.cast_text() {
                        text_bytes += text.len();
                        doc.add_text(*field, &text);
                    }
                }
                _ => continue,
            }
        }

        self.doc_buffer_bytes += text_bytes;
        self.doc_buffer.push(BufferedDoc { rowid, doc });
        Ok(IOResult::Done(()))
    }

    /// Deletes a document by rowid. If the buffer still holds it, drop it
    /// from the buffer. Otherwise write a tombstone for every live posting
    /// it has in the visible segment set. The tombstone names the
    /// document's identity, so it stays valid when a concurrent merge moves
    /// the document to another segment. Nothing here needs to block a merge.
    fn delete(&mut self, values: &[Register]) -> IOResultOr<()> {
        self.claim_writer_slot()?;
        return_if_io!(self.flush_gate());
        // A delete must see the visible segment set; the insert fast path
        // skips loading it.
        return_if_io!(self.ensure_snapshot_loaded());

        // Last register is rowid
        let rowid_reg = values.last().ok_or_else(|| {
            LimboError::InternalError("FTS delete requires at least rowid".into())
        })?;
        let rowid = match rowid_reg {
            Register::Value(Value::Numeric(crate::numeric::Numeric::Integer(i))) => *i,
            _ => {
                return Err(LimboError::InternalError("FTS rowid must be integer".into()).into());
            }
        };

        // The transaction's own unflushed documents are simply un-buffered.
        self.doc_buffer.retain(|buffered| buffered.rowid != rowid);

        // Postings in visible segments get tombstone rows, applied to the
        // in-memory set immediately (own-write visibility) and queued as
        // rows for the next flush.
        let postings = self.live_postings_for_rowid(rowid)?;
        for (segment_id, doc_id) in postings {
            if let Some(segment) = self
                .segments
                .iter_mut()
                .find(|segment| segment.id() == segment_id)
            {
                if segment.deleted.insert(doc_id) {
                    let identity =
                        segment.data.identities.identity_of(doc_id).ok_or_else(|| {
                            LimboError::Corrupt(format!(
                                "FTS segment {} document {doc_id} has no identity",
                                segment_id.uuid_string()
                            ))
                        })?;
                    self.pending_tombstone_rows.push(identity);
                }
            }
        }

        Ok(IOResult::Done(()))
    }

    /// Starts an FTS query. Parses the query string and executes the search.
    /// Returns true if there are results, false otherwise.
    fn query_start(&mut self, values: &[Register]) -> IOResultOr<bool> {
        self.ensure_searcher()?;
        let searcher = self
            .searcher
            .as_ref()
            .expect("FTS searcher initialized immediately above");
        if values.len() < 2 {
            return Err(LimboError::InternalError(
                "FTS query_start: expected pattern id and query string".into(),
            )
            .into());
        }

        // values[0] = pattern index
        let pattern_idx = match &values[0] {
            Register::Value(Value::Numeric(crate::numeric::Numeric::Integer(i))) => *i,
            _ => FTS_PATTERN_SCORE,
        };
        self.current_pattern = pattern_idx;
        self.population_row = None;
        self.ceiling_row = None;
        // Before any pattern answers: a pattern with its own row or hits must not be read
        // through a stream an earlier query left.
        self.streaming_hits = None;
        if pattern_idx == FTS_PATTERN_CEILING {
            return Ok(IOResult::Done(self.query_ceiling(values)?));
        }
        if pattern_idx == FTS_PATTERN_FILTERED_SCORE {
            return Ok(IOResult::Done(self.query_filtered(values)?));
        }
        if pattern_idx == FTS_PATTERN_FILTERED_POPULATION {
            return Ok(IOResult::Done(self.query_population(values)?));
        }
        if pattern_idx == FTS_PATTERN_SEGMENTS {
            return Ok(IOResult::Done(self.query_segments(values)?));
        }

        // Determine the optional SQL LIMIT captured by the selected pattern.
        let limit_raw = match pattern_idx {
            // Patterns without LIMIT fetch every live document that matches.
            FTS_PATTERN_MATCH | FTS_PATTERN_COMBINED | FTS_PATTERN_COMBINED_ORDERED => None,
            // Patterns with LIMIT use the captured value.
            FTS_PATTERN_SCORE
            | FTS_PATTERN_MATCH_LIMIT
            | FTS_PATTERN_COMBINED_LIMIT
            | FTS_PATTERN_COMBINED_ORDERED_LIMIT => Some(if values.len() > 2 {
                // Coerce with the same rules as a plain LIMIT (MustBeInt):
                // numeric text and integral reals become integers; anything
                // else is a datatype mismatch, never a silent default.
                let coerced = match &values[2] {
                    Register::Value(Value::Numeric(crate::numeric::Numeric::Integer(i))) => {
                        Some(*i)
                    }
                    Register::Value(Value::Numeric(crate::numeric::Numeric::Float(f))) => {
                        crate::util::cast_real_to_integer(f64::from(*f)).ok()
                    }
                    Register::Value(Value::Text(text)) => {
                        match crate::util::checked_cast_text_to_numeric(text.as_str(), true) {
                            Ok(Value::Numeric(crate::numeric::Numeric::Integer(i))) => Some(i),
                            Ok(Value::Numeric(crate::numeric::Numeric::Float(f))) => {
                                crate::util::cast_real_to_integer(f64::from(f)).ok()
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                };
                coerced.ok_or(LimboError::DatatypeMismatch)?
            } else {
                return Err(LimboError::InternalError(
                    "FTS query_start: LIMIT pattern selected but no limit value captured"
                        .to_string(),
                )
                .into());
            }),
            _ => {
                return Err(LimboError::InternalError(format!(
                    "FTS query_start: unknown pattern {pattern_idx}"
                ))
                .into());
            }
        };

        self.current_hits.clear();
        self.streaming_hits = None;
        self.hit_pos = 0;
        let query_str = match values[1].get_value() {
            Value::Null => return Ok(IOResult::Done(false)),
            query => query.to_string(),
        };

        let fields = match values.last().map(Register::get_value) {
            Some(Value::Text(fields)) => fields.as_str(),
            _ => {
                return Err(LimboError::InternalError(
                    "FTS query_start: missing indexed fields".into(),
                )
                .into())
            }
        };
        let selected_fields = fields
            .split(',')
            .map(|field| {
                field
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| self.shared.fields.default.get(i).copied())
                    .ok_or_else(|| {
                        LimboError::InternalError("FTS query_start: invalid field".into())
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let parser = if selected_fields.len() == self.shared.fields.default.len() {
            Arc::clone(
                self.cached_parser
                    .as_ref()
                    .expect("parser built with the searcher"),
            )
        } else {
            let mut parser = tantivy::query::QueryParser::for_index(
                self.index.as_ref().expect("index built with the searcher"),
                selected_fields,
            );
            for &(field, boost) in &self.shared.fields.boosts {
                parser.set_field_boost(field, boost);
            }
            Arc::new(parser)
        };

        // Bound the query string before it reaches Tantivy's recursive
        // parser: a few KiB of nested parentheses would otherwise burn
        // minutes of CPU or overflow the stack (an abort no catch_unwind
        // contains). `parse_query_lenient` uses the non-backtracking parse
        // path, so nesting inside these bounds stays linear.
        if query_str.len() > FTS_MAX_QUERY_BYTES {
            return Err(LimboError::InternalError(format!(
                "FTS query is too long ({} bytes; the limit is {FTS_MAX_QUERY_BYTES})",
                query_str.len()
            ))
            .into());
        }
        let mut depth = 0usize;
        for byte in query_str.bytes() {
            match byte {
                b'(' => {
                    depth += 1;
                    if depth > FTS_MAX_QUERY_NESTING {
                        return Err(LimboError::InternalError(format!(
                            "FTS query nests deeper than {FTS_MAX_QUERY_NESTING} parentheses"
                        ))
                        .into());
                    }
                }
                b')' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
        let (query, parse_errors) = parser.parse_query_lenient(&query_str);
        if let Some(error) = parse_errors.first() {
            return Err(LimboError::InternalError(format!("FTS parse error: {error:?}")).into());
        }

        // TopDocs keeps a heap proportional to its limit. Cap that heap at the
        // number of live documents: this preserves unlimited-query semantics
        // and prevents a huge SQL LIMIT from allocating beyond the largest
        // possible result set.
        let limit = bounded_query_limit(limit_raw, searcher.num_docs());
        if limit == 0 {
            return Ok(IOResult::Done(false));
        }

        // Unordered patterns can walk Tantivy's per-segment scorers directly.
        // This keeps memory constant for the common MATCH path. Global score
        // ordering still uses TopDocs because it inherently needs a top-k heap.
        let streaming_scores = match pattern_idx {
            FTS_PATTERN_MATCH | FTS_PATTERN_MATCH_LIMIT => Some(false),
            FTS_PATTERN_COMBINED | FTS_PATTERN_COMBINED_LIMIT => Some(true),
            _ => None,
        };
        if let Some(scores_enabled) = streaming_scores {
            let statistics = Lengthened {
                inner: searcher,
                scale: self.length_scale,
            };
            let scoring = if scores_enabled {
                EnableScoring::enabled_from_statistics_provider(&statistics, searcher)
            } else {
                EnableScoring::disabled_from_searcher(searcher)
            };
            let weight = query
                .weight(scoring)
                .map_err(|e| LimboError::InternalError(format!("FTS query weight error: {e}")))?;
            let mut stream = Box::new(FtsHitStream {
                weight: Some(weight),
                searcher: searcher.clone(),
                rowid_readers: Arc::clone(&self.rowid_readers),
                segment: None,
                segment_pos: 0,
                remaining: limit,
                scores_enabled,
                current: None,
            });
            let has_result = stream.advance()?;
            self.streaming_hits = Some(stream);
            return Ok(IOResult::Done(has_result));
        }

        let statistics = Lengthened {
            inner: searcher,
            scale: self.length_scale,
        };
        let every = limit >= searcher.num_docs() as usize;
        // A query that is a sum of terms is searched by `sum`, with or
        // without a limit.
        if let Some(summed) = sum_of(query.as_ref()) {
            let limit = if every { usize::MAX } else { limit };
            let mut search = sum::Search::new(&summed, &statistics, searcher, limit)?;
            for (segment_ord, reader) in searcher.segment_readers().iter().enumerate() {
                let alive = reader.alive_bitset();
                let segment = sum::Segment {
                    ord: segment_ord as u32,
                    reader,
                    rowids: &self.rowid_readers[segment_ord],
                    keys: &TieKeys::Rowid,
                    named: None,
                };
                search.segment(&segment, &|doc| alive.is_none_or(|alive| alive.is_alive(doc)))?;
            }
            for hit in search.finish() {
                self.current_hits
                    .push((hit.score, DocAddress::new(hit.segment_ord, hit.doc), hit.row()?));
            }
            return Ok(IOResult::Done(!self.current_hits.is_empty()));
        }
        let weight = query
            .weight(EnableScoring::enabled_from_statistics_provider(
                &statistics,
                searcher,
            ))
            .map_err(|e| LimboError::InternalError(format!("FTS query weight error: {e}")))?;

        // Any other query with no effective LIMIT, or under a `length_scale`:
        // every match is scored, and memory is proportional to the matches.
        // tantivy's pruning skips a block of postings by a maximum stored
        // under the segment's own average length, which is no bound once the
        // average is scaled.
        if every || self.length_scale != 1.0 {
            for (segment_ord, segment_reader) in searcher.segment_readers().iter().enumerate() {
                let mut scorer = weight
                    .scorer(segment_reader, 1.0)
                    .map_err(|e| LimboError::InternalError(format!("FTS scorer error: {e}")))?;
                let rowids = &self.rowid_readers[segment_ord];
                let alive = segment_reader.alive_bitset();
                loop {
                    let doc_id = scorer.doc();
                    if doc_id == TERMINATED {
                        break;
                    }
                    let score = scorer.score();
                    scorer.advance();
                    if alive.is_some_and(|alive| alive.is_deleted(doc_id)) {
                        continue;
                    }
                    let rowid = rowids.first(doc_id).ok_or_else(|| {
                        LimboError::InternalError("FTS: rowid fast field missing value".into())
                    })?;
                    self.current_hits.push((
                        score,
                        DocAddress::new(segment_ord as u32, doc_id),
                        rowid,
                    ));
                }
            }
            self.current_hits
                .sort_by(|a, b| b.0.total_cmp(&a.0).then(a.2.cmp(&b.2)));
            self.current_hits.truncate(limit);
            return Ok(IOResult::Done(!self.current_hits.is_empty()));
        }

        // The best `limit` hits in a min-heap: by score, then the rowid
        // ascending. The pruning scorers skip every block of postings that
        // cannot score above the threshold they are given, so it sits one
        // step below the lowest kept score: a document tied with that score
        // is still reported, and enters when its rowid is the lower. The heap
        // is one for every segment, so a later segment is pruned by what the
        // earlier ones kept, and the rowid is read only for a document that
        // can enter.
        let mut best: std::collections::BinaryHeap<std::cmp::Reverse<ScoredHit>> =
            std::collections::BinaryHeap::new();
        for (segment_ord, reader) in searcher.segment_readers().iter().enumerate() {
            let (rowids, alive) = (&self.rowid_readers[segment_ord], reader.alive_bitset());
            let threshold = floor_of(&best, limit);
            weight
                .for_each_pruning(threshold, reader, &mut |doc, score| {
                    let lowest = best
                        .peek()
                        .filter(|_| best.len() == limit)
                        .map(|lowest| lowest.0);
                    let out = alive.is_some_and(|alive| alive.is_deleted(doc))
                        || lowest.is_some_and(|lowest| score < lowest.score);
                    if !out {
                        let hit = ScoredHit {
                            score,
                            key: (0, 0),
                            rowid: rowids.first(doc),
                            segment_ord: segment_ord as u32,
                            doc,
                        };
                        if lowest.is_none_or(|lowest| hit > lowest) {
                            best.push(std::cmp::Reverse(hit));
                            if best.len() > limit {
                                best.pop();
                            }
                        }
                    }
                    floor_of(&best, limit)
                })
                .map_err(|e| LimboError::InternalError(format!("FTS search error: {e}")))?;
        }
        let mut kept: Vec<ScoredHit> = best.into_iter().map(|hit| hit.0).collect();
        kept.sort_by(|a, b| b.cmp(a));
        for hit in kept {
            self.current_hits
                .push((hit.score, DocAddress::new(hit.segment_ord, hit.doc), hit.row()?));
        }

        Ok(IOResult::Done(!self.current_hits.is_empty()))
    }

    /// Advances to the next query result. Returns true if more results exist.
    fn query_next(&mut self) -> IOResultOr<bool> {
        if let Some(stream) = &mut self.streaming_hits {
            return Ok(IOResult::Done(stream.advance()?));
        }
        if self.hit_pos >= self.current_hits.len() {
            return Ok(IOResult::Done(false));
        }
        self.hit_pos += 1;
        Ok(IOResult::Done(self.hit_pos < self.current_hits.len()))
    }

    /// Returns the column value for the current result (score or match indicator).
    fn query_column(&mut self, idx: usize) -> IOResultOr<Value> {
        if self.current_pattern == FTS_PATTERN_SEGMENTS {
            return match (&self.population_row, idx) {
                (Some(row), 0) if self.hit_pos == 0 => Ok(IOResult::Done(Value::build_text(
                    String::from_utf8(row.clone()).expect("the report is JSON text"),
                ))),
                _ => {
                    Err(LimboError::InternalError("FTS: report column out of bounds".into()).into())
                }
            };
        }
        if self.current_pattern == FTS_PATTERN_CEILING {
            return match (self.ceiling_row, idx) {
                (Some(ceiling), 0) if self.hit_pos == 0 => {
                    Ok(IOResult::Done(Value::from_f64(ceiling)))
                }
                _ => Err(
                    LimboError::InternalError("FTS: ceiling column out of bounds".into()).into(),
                ),
            };
        }
        if self.current_pattern == FTS_PATTERN_FILTERED_POPULATION {
            return match (&self.population_row, idx) {
                (Some(row), 0) if self.hit_pos == 0 => {
                    Ok(IOResult::Done(Value::from_blob(row.clone())))
                }
                _ => Err(
                    LimboError::InternalError("FTS: population column out of bounds".into()).into(),
                ),
            };
        }
        // Column 0 is the score for score queries, or 1 (true) for match queries.
        // Column 1 is the score for match queries.
        if idx != 0
            && !(idx == 1
                && matches!(
                    self.current_pattern,
                    FTS_PATTERN_MATCH | FTS_PATTERN_MATCH_LIMIT
                ))
        {
            return Err(LimboError::InternalError("FTS: column out of bounds".into()).into());
        }

        match self.current_pattern {
            FTS_PATTERN_MATCH | FTS_PATTERN_MATCH_LIMIT => {
                if self
                    .streaming_hits
                    .as_ref()
                    .is_some_and(|stream| stream.current.is_none())
                    || (self.streaming_hits.is_none() && self.hit_pos >= self.current_hits.len())
                {
                    return Err(LimboError::InternalError(
                        "FTS: query_column out of bounds".into(),
                    )
                    .into());
                }
                if idx == 0 {
                    return Ok(IOResult::Done(Value::from_i64(1)));
                }
                let score = if let Some(stream) = &self.streaming_hits {
                    stream.current.unwrap().0
                } else {
                    self.current_hits[self.hit_pos].0
                };
                Ok(IOResult::Done(Value::from_f64(score as f64)))
            }
            FTS_PATTERN_SCORE
            | FTS_PATTERN_COMBINED
            | FTS_PATTERN_COMBINED_LIMIT
            | FTS_PATTERN_COMBINED_ORDERED
            | FTS_PATTERN_COMBINED_ORDERED_LIMIT
            | FTS_PATTERN_FILTERED_SCORE => {
                // For fts_score and combined patterns, return the actual score
                let score = if let Some(stream) = &self.streaming_hits {
                    stream.current.map(|(score, _)| score).ok_or_else(|| {
                        LimboError::InternalError("FTS: query_column out of bounds".into())
                    })?
                } else {
                    self.current_hits
                        .get(self.hit_pos)
                        .map(|(score, _, _)| *score)
                        .ok_or_else(|| {
                            LimboError::InternalError("FTS: query_column out of bounds".into())
                        })?
                };
                Ok(IOResult::Done(Value::from_f64(score as f64)))
            }
            _ => {
                // Unknown pattern - return score as default
                let (score, _, _) = self.current_hits.get(self.hit_pos).ok_or_else(|| {
                    LimboError::InternalError("FTS: query_column out of bounds".into())
                })?;
                Ok(IOResult::Done(Value::from_f64(*score as f64)))
            }
        }
    }

    /// Returns the rowid for the current query result.
    fn query_rowid(&mut self) -> IOResultOr<Option<i64>> {
        if let Some(stream) = &self.streaming_hits {
            return Ok(IOResult::Done(stream.current.map(|(_, rowid)| rowid)));
        }
        if self.hit_pos >= self.current_hits.len() {
            return Ok(IOResult::Done(None));
        }
        let (_, _, rowid) = self.current_hits[self.hit_pos];
        Ok(IOResult::Done(Some(rowid)))
    }

    /// Builds and publishes the statement's segment and tombstone rows
    /// before the statement savepoint is released. If the flush published a
    /// new segment and the visible set exceeds `PRAGMA fts_merge_threshold`,
    /// merges it down in the same transaction (skipped silently on
    /// maintenance contention).
    fn stage_statement_commit(&mut self, _context: &IndexMethodContext) -> IOResultOr<()> {
        loop {
            match self.statement_commit_state {
                StatementCommitState::Start => {
                    let mut auto_merge = false;
                    if !self.is_publishing() && self.pending_op_count() > 0 {
                        self.stage_flush()?;
                        auto_merge = matches!(
                            self.publish.as_ref().map(|publish| &publish.apply),
                            Some(PublishApply::AppendSegments(segments)) if !segments.is_empty()
                        );
                    }
                    self.statement_commit_state = StatementCommitState::PublishFlush { auto_merge };
                    crate::mvcc::yield_points::inject_io_yield!(
                        _context,
                        crate::index_method::IndexMethodYieldPoint::FtsStatementFlushStaged
                    );
                }
                StatementCommitState::PublishFlush { auto_merge } => {
                    return_if_io!(self.drive_publish());
                    self.statement_commit_state = if auto_merge {
                        StatementCommitState::CheckMerge
                    } else {
                        StatementCommitState::Finish
                    };
                }
                StatementCommitState::CheckMerge => {
                    let Some(conn) = self.connection.as_ref().and_then(Weak::upgrade) else {
                        self.statement_commit_state = StatementCommitState::Finish;
                        continue;
                    };
                    let threshold = conn.get_fts_merge_threshold();
                    self.statement_commit_state = if threshold <= 0
                        || self
                            .shared
                            .visible_segment_estimate
                            .load(Ordering::Relaxed)
                            .max(self.segments.len())
                            <= threshold as usize
                    {
                        StatementCommitState::Finish
                    } else {
                        StatementCommitState::LoadSnapshot {
                            threshold: threshold as usize,
                        }
                    };
                }
                StatementCommitState::LoadSnapshot { threshold } => {
                    return_if_io!(self.ensure_snapshot_loaded());
                    if self.segments.len() <= threshold {
                        self.statement_commit_state = StatementCommitState::Finish;
                        continue;
                    }
                    let candidates = self.auto_merge_candidates();
                    if candidates.is_empty() {
                        self.statement_commit_state = StatementCommitState::Finish;
                        continue;
                    }
                    self.stage_merge_claim(&candidates);
                    self.statement_commit_state = StatementCommitState::Claim;
                    crate::mvcc::yield_points::inject_io_yield!(
                        _context,
                        crate::index_method::IndexMethodYieldPoint::FtsAutoMergeClaimStaged
                    );
                }
                StatementCommitState::Claim => {
                    return_if_io!(self.drive_merge_claim());
                    self.statement_commit_state = StatementCommitState::PublishMerge;
                    crate::mvcc::yield_points::inject_io_yield!(
                        _context,
                        crate::index_method::IndexMethodYieldPoint::FtsAutoMergeStaged
                    );
                }
                StatementCommitState::PublishMerge => {
                    return_if_io!(self.drive_publish());
                    self.statement_commit_state = StatementCommitState::Finish;
                }
                StatementCommitState::Finish => {
                    self.release_writer_slot();
                    self.statement_commit_state = StatementCommitState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    fn abort_statement(&mut self, _context: &IndexMethodContext) {
        // The statement's backing rows (if any were staged) are undone by
        // the engine's savepoint rollback; drop the in-memory mirror and
        // rescan on the next access.
        self.purge_own_published();
        self.reset_to_init();
    }

    fn on_transaction_committed(&mut self, _context: &IndexMethodContext) {
        // Own segments are durable now; the shared byte cache entries stay.
        self.own_published.clear();
    }

    fn on_transaction_rolled_back(&mut self, _context: &IndexMethodContext) {
        self.purge_own_published();
        self.reset_to_init();
    }

    fn on_savepoint_rolled_back(&mut self, _context: &IndexMethodContext) {
        // Correct but coarse: the hook carries no savepoint identity, so we
        // cannot tell whether the rollback reverted rows this cursor's view
        // depends on. Discard everything; the next FTS access reloads from
        // the (correctly reverted) backing B-tree.
        self.purge_own_published();
        self.reset_to_init();
    }

    fn close(&mut self, _context: &IndexMethodContext) {
        if self.pending_op_count() != 0 || self.is_publishing() {
            // close() is the explicit "discard whatever is left" hook, so it
            // owns this decision: log it loudly, then normalize the cursor so
            // Drop has nothing left to enforce.
            tracing::error!(
                pending_ops = self.pending_op_count(),
                is_publishing = self.is_publishing(),
                "closing FTS cursor with unprepared writes; discarding them"
            );
        }
        self.reset_to_init();
    }

    /// Merge the visible segments into one and drop the deleted documents.
    /// Call it with `OPTIMIZE INDEX idx_name`. This is the only operation
    /// that touches rows of other transactions. The merge first deletes the
    /// registry row of every segment it wants; a segment whose row another
    /// merge already deleted stays out (see `SegmentClaimer`), so two merges
    /// never publish the same document twice. Deletes need no such lock,
    /// because their tombstones name documents by identity, and the merged
    /// segment keeps that identity.
    fn optimize(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let conn = context.connection()?;
        let database_id = context.database().id;
        self.allocator = conn.get_source_database(database_id).allocators.fts.clone();
        self.database_id = Some(database_id);
        self.connection = Some(Arc::downgrade(&conn));

        loop {
            match self.optimize_state {
                OptimizeState::Start => {
                    return_if_io!(self.drive_publish());
                    if matches!(self.state, FtsState::Ready) {
                        self.optimize_state = OptimizeState::LoadSnapshot;
                    } else {
                        return_if_io!(self.ensure_backing_store(context));
                        self.optimize_state = OptimizeState::Open;
                    }
                }
                OptimizeState::Open => {
                    self.opening_for_write = true;
                    let result = self.drive_open();
                    if !matches!(result, Ok(IOResult::IO(_))) {
                        self.opening_for_write = false;
                    }
                    return_if_io!(result);
                    self.optimize_state = OptimizeState::LoadSnapshot;
                }
                OptimizeState::LoadSnapshot => {
                    self.claim_writer_slot()?;
                    return_if_io!(self.ensure_snapshot_loaded());
                    self.optimize_state = OptimizeState::Flush;
                }
                OptimizeState::Flush => {
                    if self.pending_op_count() > 0 {
                        self.stage_flush()?;
                    }
                    self.optimize_state = OptimizeState::PublishFlush;
                    crate::mvcc::yield_points::inject_io_yield!(
                        context,
                        crate::index_method::IndexMethodYieldPoint::FtsOptimizeFlushStaged
                    );
                }
                OptimizeState::PublishFlush => {
                    return_if_io!(self.drive_publish());
                    let total_tombstones: usize =
                        self.segments.iter().map(|s| s.deleted.len()).sum();
                    if self.segments.len() <= 1 && total_tombstones == 0 {
                        self.optimize_state = OptimizeState::Start;
                        return Ok(IOResult::Done(()));
                    }
                    let all_visible = self.segments.iter().map(LoadedSegment::id).collect();
                    self.stage_merge_claim(&all_visible);
                    self.optimize_state = OptimizeState::Claim;
                    crate::mvcc::yield_points::inject_io_yield!(
                        context,
                        crate::index_method::IndexMethodYieldPoint::FtsOptimizeClaimStaged
                    );
                }
                OptimizeState::Claim => {
                    return_if_io!(self.drive_merge_claim());
                    self.optimize_state = OptimizeState::PublishMerge;
                    crate::mvcc::yield_points::inject_io_yield!(
                        context,
                        crate::index_method::IndexMethodYieldPoint::FtsOptimizeMergeStaged
                    );
                }
                OptimizeState::PublishMerge => {
                    return_if_io!(self.drive_publish());
                    self.optimize_state = OptimizeState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Estimates the cost of executing a query with the given pattern.
    ///
    /// FTS queries are typically very selective (returning a small fraction of rows).
    fn estimate_cost(
        &self,
        context: &crate::index_method::IndexMethodCostContext<'_>,
    ) -> Option<crate::index_method::IndexMethodCostEstimate> {
        // FTS is typically very selective - assume ~1% of rows match
        // This is a conservative estimate; real selectivity depends on query terms
        let selectivity = 0.01;
        let estimated_matches = (context.base_table_rows * selectivity).max(1.0).ceil() as u64;
        let literal_limit = if matches!(
            context.pattern_idx as i64,
            FTS_PATTERN_SCORE
                | FTS_PATTERN_COMBINED_ORDERED_LIMIT
                | FTS_PATTERN_COMBINED_LIMIT
                | FTS_PATTERN_MATCH_LIMIT
        ) {
            context
                .arguments
                .get(1)
                .and_then(Self::constant_integer_expression)
        } else if context.pattern_idx as i64 == FTS_PATTERN_FILTERED_SCORE {
            context
                .arguments
                .get(2)
                .and_then(Self::constant_integer_expression)
        } else {
            None
        };
        let estimated_rows = match literal_limit {
            Some(0) => 0,
            Some(limit) if limit > 0 => estimated_matches.min(limit as u64),
            // A negative LIMIT means "unlimited" in SQLite. Runtime
            // expressions are unknown at planning time and stay conservative.
            Some(_) | None => estimated_matches,
        };

        let globally_ranked = matches!(
            context.pattern_idx as i64,
            FTS_PATTERN_SCORE
                | FTS_PATTERN_COMBINED_ORDERED_LIMIT
                | FTS_PATTERN_COMBINED_ORDERED
                | FTS_PATTERN_FILTERED_SCORE
        );
        let streaming_limit = matches!(
            context.pattern_idx as i64,
            FTS_PATTERN_COMBINED_LIMIT | FTS_PATTERN_MATCH_LIMIT
        );
        let scores_matches = !matches!(
            context.pattern_idx as i64,
            FTS_PATTERN_MATCH | FTS_PATTERN_MATCH_LIMIT
        );
        let visited_matches = if streaming_limit {
            estimated_rows
        } else {
            estimated_matches
        };
        let scored_matches = if scores_matches {
            if globally_ranked {
                estimated_matches
            } else {
                visited_matches
            }
        } else {
            0
        };

        // Cost model:
        // - Load cost: the dominant real cost. A cold query materializes the
        //   visible segments in memory, linear in index bytes. Segments
        //   resident in the shared byte cache make the load warm.
        // - Base cost: logarithmic in vocabulary size (approximated by table size)
        // - Posting traversal: stops at LIMIT for unordered streaming patterns
        // - Scoring: omitted for MATCH-only patterns
        // - Top-k materialization: required only for global score ordering
        let retained_bytes = self.shared.segment_bytes.lock().total_bytes();
        const ESTIMATED_INDEX_BYTES_PER_ROW: f64 = 64.0;
        const PAGE_BYTES: f64 = 4096.0;
        let load_cost = if retained_bytes > 0 {
            // Resident segments make reuse likely; charge a token amount.
            retained_bytes as f64 / PAGE_BYTES * 0.01
        } else {
            (context.base_table_rows * ESTIMATED_INDEX_BYTES_PER_ROW) / PAGE_BYTES
        };
        let base_cost = context.base_table_rows.max(1.0).ln() * 10.0;
        let traversal_cost = visited_matches as f64 * 0.05;
        let scoring_cost = scored_matches as f64 * 0.05;
        let materialization_cost = if globally_ranked {
            estimated_rows as f64 * 0.05
        } else {
            0.0
        };

        Some(crate::index_method::IndexMethodCostEstimate {
            estimated_cost: load_cost
                + base_cost
                + traversal_cost
                + scoring_cost
                + materialization_cost,
            estimated_rows,
        })
    }

    #[cfg(feature = "test_helper")]
    fn test_stats(&self) -> Result<Option<crate::index_method::IndexMethodTestStats>> {
        let stats = &self.shared.stats;
        let format_version = self.control.as_ref().map(|_| FTS_STORAGE_FORMAT_VERSION);
        let file_count: usize = self
            .segments
            .iter()
            .map(|segment| segment.data.files.len())
            .sum();
        Ok(Some(crate::index_method::IndexMethodTestStats {
            storage_format_version: format_version,
            index_incarnation: self.control.as_ref().map(|c| c.index_incarnation),
            // The transactional manifest is gone in format v2: the visible
            // registry rows are the manifest.
            manifest_generation: None,
            manifest_file_count: self.snapshot_loaded.then_some(file_count),
            storage_file_count: file_count,
            segment_count: self.snapshot_loaded.then_some(self.segments.len()),
            cached_connection_count: Some(self.shared.searchers.lock().entries.len()),
            cached_bytes: Some(self.shared.segment_bytes.lock().total_bytes()),
            cache_admission_rejections: None,
            // Writers are transaction-private in format v2; there is no
            // shared retained writer.
            cached_writer: Some(false),
            tantivy_writer_constructions: Some(stats.segment_builds.load(Ordering::Relaxed)),
            writer_cache_lookups: None,
            writer_cache_hits: None,
            writer_cache_validation_failures: None,
            writer_cache_rollback_discards: None,
            writer_cache_misses: None,
            read_cache_lookups: Some(stats.read_cache_lookups.load(Ordering::Relaxed)),
            read_cache_hits: Some(stats.read_cache_hits.load(Ordering::Relaxed)),
            read_cache_misses: Some(stats.read_cache_misses.load(Ordering::Relaxed)),
            // In format v2 the registry scan is cheap and runs per
            // snapshot; the expensive part is loading segment bytes, which
            // the shared byte cache avoids. Report byte loads here.
            full_snapshot_loads: Some(stats.segment_loads.load(Ordering::Relaxed)),
            manifest_validation_hits: None,
            manifest_validation_misses: None,
            merge_segments_claimed: Some(stats.merge_segments_claimed.load(Ordering::Relaxed)),
            merge_segments_skipped: Some(stats.merge_segments_skipped.load(Ordering::Relaxed)),
        }))
    }
}

fn add_json_value(
    doc: &mut TantivyDocument,
    field: Field,
    column: &str,
    value: &Register,
) -> Result<()> {
    let text = match value {
        Register::Value(Value::Null) => return Ok(()),
        Register::Value(Value::Text(text)) => text.as_str(),
        _ => {
            return Err(LimboError::InvalidArgument(format!(
                "FTS JSON column '{column}' requires JSON text or NULL"
            )))
        }
    };
    let object: Option<serde_json::Map<String, serde_json::Value>> = serde_json::from_str(text)
        .map_err(|error| {
            LimboError::InvalidArgument(format!(
                "invalid JSON object in FTS column '{column}': {error}"
            ))
        })?;
    if let Some(object) = object {
        doc.add_field_value(field, &OwnedValue::from(object));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
