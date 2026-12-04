//! IVF partitions with RaBitQ codes over dense f32 vectors, kept in core-owned backing tables, so
//! every change to the index commits in the transaction that changed its row, under WAL or MVCC.
//!
//! > CREATE INDEX t_idx ON t USING ivf_rq (embedding) WITH (nprobes = 16, refine = 4)
//! > SELECT vector_distance_dot(embedding, ?) AS distance FROM t ORDER BY distance LIMIT ?
//!
//! A write touches only rows owned by its own vector, so concurrent BEGIN CONCURRENT writers of
//! different rows never conflict. An insert codes the vector against its nearest partition's
//! centroid and writes two rows: a tail entry keyed by partition and rowid, and the vector's own
//! row, naming where its code lives. A delete removes the vector's row,
//! and its tail entry if it has one. A code packed in a block stays there until maintenance
//! rewrites the block, so the delete names the block in the vector's dead row, and a query skips
//! that stale copy before it can raise the bar the live entries are held to.
//!
//! Maintenance moves and recodes vectors' rows under MVCC beside open transactions, so a write can
//! meet a row of its vector that maintenance changed after the writing transaction's snapshot, or
//! is changing: a write to it would fail with a write-write conflict, though no other write touched
//! the table's row. Such a write undoes what it wrote of the index and writes a redo row for the
//! rowid instead, a fresh key nothing else writes, and every later write of the rowid adds one more
//! while any stands, so no write fails for maintenance. A query passes over any code of a rowid
//! with redo rows and reads its vector from the table, and maintenance settles the rowid: kills
//! its code, codes the table row's vector afresh where it has one, and removes its redo rows, the
//! removals first, so a settle another run is making conflicts at once. A job that finds the
//! table row of a code it is coding afresh gone, or without a vector, kills the code when the rowid
//! has redo rows. A run never settles its own transaction's redo rows, which could only meet what
//! their writes met.
//!
//! A rebuild writes every row of the index, so under MVCC it is claimed only where no other
//! transaction has written a row of it that the rebuild's snapshot does not see, redo rows aside,
//! and from the claim until it is made every other write of the index is left to redo and no other
//! maintenance starts, so none meets it ([`Writes::quiet`]). A step of OPTIMIZE INDEX that finds a
//! rebuild due and cannot claim it announces it, which holds the other writes to redo as well, and
//! its next steps, each under a fresh snapshot, wait for the transactions that wrote the index to
//! end; a statement's maintenance leaves such a rebuild to OPTIMIZE INDEX.
//!
//! A query reads a partition's bookkeeping first. The blocks of the partitions queries probe are
//! held in memory, shared by the index's cursors, each partition's under the version its
//! bookkeeping held when they were read: a query whose snapshot holds that version scores them
//! there and reads only the partition's dead rows and tail from pages. Its bookkeeping, dead rows
//! and tail are held beside the blocks with the snapshot they were read under, and serve a probe
//! under another snapshot, which then reads no page, while no open transaction has written the
//! partition and both snapshots are past the last commit that wrote it, as the index's writers
//! record it ([`Writes`]); not where other processes write the database. The memory is
//! bounded by the index's `cache_mib` parameter (default [`DEFAULT_CACHE_MIB`]), not by the index's
//! size: the least recently probed partition gives way first.
//!
//! A statement that writes the index does the maintenance its writes made due before they are
//! released, at most one job for each row it wrote, leaving the work it finds due past that to the
//! next statement's, and `OPTIMIZE INDEX t_idx` does every job there is: outside a transaction in
//! steps on a connection of its own, each committed as it ends, so readers never wait for it and a
//! writer waits for one step at most ([`super::optimize_steps`]). Maintenance conflicts only with a
//! write to a row it changes: on a conflict it undoes its job and leaves the rows to the writer
//! holding them, and under MVCC it leaves for later a partition another transaction's job holds or
//! one a job committed past its snapshot, where its own write would lose at commit. Its jobs: pack a partition's tail into blocks of [`BLOCK`]; rewrite
//! a block holding [`COMPACT_AT`] stale copies without them; split a partition grown past an
//! eighth of the partition count, and two blocks, by 2-means over its members' vectors read back
//! from the table, so partitions stay near four times the square root of the row count, marking
//! it moving and leaving its [`NEIGHBOURS`] nearest partitions marks their next jobs take up,
//! marking them moving, so moves recheck every entry there, move each to its nearest partition and
//! recode those that stay against their partition's new centroid; retire a partition left with under a sixteenth of the split bound, moving its entries
//! to their nearest partitions; and rebuild, training partitions afresh by k-means over a sample
//! of every vector, when a statement inserting [`BULK_AT`] rows or more finds the index trained
//! for under a quarter of the partitions its rows call for. CREATE INDEX over [`BULK_AT`] rows or
//! more writes tail entries for its first rows only and rebuilds over all of them, so each of the
//! rest is coded into its block once. Every rewrite of a block takes it off the dead rows of the
//! copies it drops. A split never overwrites a centroid: it writes new versions, and every entry
//! names the version it was coded against, so an insert committed from a snapshot older than the
//! split still scores correctly until maintenance recodes it. The index starts as one partition
//! about the origin.
//!
//! Each vector carries a 7-bit extended RaBitQ code whose top bit is its 1-bit code. The 1-bit
//! codes are interleaved 32 vectors at a time for a fast scan over per-query nibble tables of
//! bytes. A query scores from its 7-bit code, where its block lies, each entry whose 1-bit
//! estimate raised by its error bound reaches the worst of the `refine * limit` best 7-bit
//! estimates so far, and reranks those best exactly from the table's vectors; an index created
//! `WITH (rerank = 0)` answers with those best estimates and their estimated distances instead,
//! reading no table row.
//!
//! Four backing tables, every key an integer so a seek compares no payload. Partitions holds each
//! partition's rows under one key range, `partition << 42 | kind << 40 | id`, so a query reads a
//! partition with one seek: its bookkeeping (next block sequence, packed size, entries in the open
//! block, the blocks still to move, state, the size a refused split waits for, and a version each
//! rewrite of its blocks draws afresh), its dead rows (rowid -> the blocks holding a stale copy of
//! the vector's code), its tail entries (rowid -> version, code) and its blocks (sequence ->
//! version, codes). Vectors maps a rowid to the location of its code. Centroids holds
//! `partition << 24 | version` -> centroid, and `-2 - partition` -> the partition's directory
//! row: its current version, its state, and a tag drawn afresh by each change to either. Cursors
//! share the model a partition at a time, each part under its tag, and a process's writers record
//! which partitions' parts they change, so a cursor reads the directory rows of those alone, and of
//! every partition where other processes write: splits of different partitions write no row in
//! common, and each claims the slot it opens. Redo holds `rowid << 22 | sequence` -> the writing
//! transaction's MVCC begin timestamp. Only maintenance writes blocks, centroids, directory rows
//! and bookkeeping.
use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use crate::numeric::Numeric;
use crate::schema::Type;
use crate::types::IOResultOr;
use crate::{
    index_method::{
        parse_patterns, BackingColumn, BackingSchema, BackingStoreOp, BackingTable, IndexMethod,
        IndexMethodAttachment, IndexMethodConfiguration, IndexMethodContext, IndexMethodCostContext,
        IndexMethodCostEstimate, IndexMethodCursor, IndexMethodDefinition, IndexMethodSnapshotIdentity,
        IndexMethodTransactionMode, OptimizeProgress,
    },
    storage::{
        btree::{BTreeKey, CursorTrait},
        wal::Wal,
    },
    sync::Arc,
    types::{IOResult, ImmutableRecord, ImmutableRecordRef, SeekKey, SeekOp, SeekResult},
    vdbe::Register,
    vector::{
        among::Among,
        operations,
        vector_types::{Vector, VectorType},
    },
    Connection, LimboError, MvStore, Result, Value, ValueRef,
};
use rustc_hash::{FxHashMap, FxHashSet};
use crate::ast;

pub const IVF_RQ_INDEX_METHOD_NAME: &str = "ivf_rq";

/// A process-wide probe count for measurement sweeps; zero leaves the index's own `nprobes`.
pub static NPROBES_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
/// A process-wide rerank factor for measurement sweeps; zero leaves the index's own `refine`.
pub static REFINE_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
/// A process-wide anisotropy threshold in hundredths for measurement (100 turns it off); zero leaves
/// the index's own `anisotropy`.
pub static ANISOTROPY_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
/// Nonzero ranks partitions to probe by the query's inner product with their centroids rather than
/// by distance, for measurement.
pub static PROBE_BY_PRODUCT: AtomicUsize = AtomicUsize::new(0);
/// A process-wide rerank switch for measurement sweeps: 1 reranks, 2 answers from the 7-bit
/// estimates; zero leaves the index's own `rerank`.
pub static RERANK_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
/// How many times the rows an unfiltered query asks for its round screens before it stops probing,
/// at an index of [`COVER_ROWS`] rows; an index of `n` rows screens `COVER * (n / COVER_ROWS) ^
/// COVER_GROWTH` times. Measured on the cognition store's stream (its dense windows over 100 real
/// queries, recall of each query's exact top 50 and reserved-class nearest, chosen on the 50 even
/// queries as the least cover whose recall reached 0.99): 32 at 34,411 rows (0.9945), 64 at 99,998
/// (0.9913), 128 at 250,000 (0.9902), the growth between them 0.65 and 0.70. Reported on the 50 odd
/// queries: 0.9903, 0.9877, 0.9825.
const COVER: f64 = 32.0;
/// The index size [`COVER`] was measured at.
const COVER_ROWS: f64 = 34_411.0;
/// How the cover grows with the index: the larger of the two measured steps.
const COVER_GROWTH: f64 = 0.70;
/// A process-wide cover for measurement sweeps ([`COVER`]); zero leaves the index's own.
pub static COVER_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
/// Whether statements maintain the index, for measurement: off, the work their writes make due is
/// left to OPTIMIZE INDEX.
pub static UPKEEP: AtomicBool = AtomicBool::new(true);
/// Whether OPTIMIZE INDEX outside a transaction runs in steps, for measurement: off, it does all its
/// work in one transaction, as before it ran in steps.
pub static OPTIMIZE_IN_STEPS: AtomicBool = AtomicBool::new(true);
/// Maintenance done in this process: packs, splits, entries recoded, stale entries dropped, and
/// the summed and longest split durations, for measurement.
pub static PACKS: AtomicUsize = AtomicUsize::new(0);
/// Maintenance jobs done.
pub static JOBS: AtomicUsize = AtomicUsize::new(0);
pub static MOVES: AtomicUsize = AtomicUsize::new(0);
pub static SPLITS: AtomicUsize = AtomicUsize::new(0);
pub static RECODED: AtomicUsize = AtomicUsize::new(0);
pub static DROPPED: AtomicUsize = AtomicUsize::new(0);
/// Blocks rewritten without their stale copies.
pub static COMPACTS: AtomicUsize = AtomicUsize::new(0);
/// Retirements started and finished.
pub static RETIRES: AtomicUsize = AtomicUsize::new(0);
/// Jobs reverted because another transaction held a row they wrote.
pub static CONFLICTS: AtomicUsize = AtomicUsize::new(0);
/// Writes of the index left to maintenance, recorded in its redo rows, because maintenance had
/// changed a row they wrote after their snapshot or was changing it; and the rowids maintenance
/// redid.
pub static REDONE: AtomicUsize = AtomicUsize::new(0);
pub static SETTLED: AtomicUsize = AtomicUsize::new(0);
/// Rebuilds of the whole index.
pub static REBUILDS: AtomicUsize = AtomicUsize::new(0);
pub static SPLIT_MICROS: AtomicUsize = AtomicUsize::new(0);
pub static SPLIT_MICROS_MAX: AtomicUsize = AtomicUsize::new(0);
/// Whether queries and inserts record the counts and timings below, for measurement; while it
/// is off each costs one load.
pub static MEASURE: AtomicBool = AtomicBool::new(false);
/// Entries a query estimated from 1-bit codes, and those it went on to score from 7-bit codes.
pub static SCANNED: AtomicUsize = AtomicUsize::new(0);
pub static REFINED: AtomicUsize = AtomicUsize::new(0);
/// Entries whose raised 1-bit estimate from the fast scan reached a query's bar.
pub static CANDIDATES: AtomicUsize = AtomicUsize::new(0);
/// Partitions a query found held in memory under its snapshot's version, and those it read from
/// pages.
pub static CACHE_HITS: AtomicUsize = AtomicUsize::new(0);
pub static CACHE_MISSES: AtomicUsize = AtomicUsize::new(0);
/// Probes a query served from memory alone, the partition's rows held under an earlier snapshot.
pub static ROW_HITS: AtomicUsize = AtomicUsize::new(0);
/// A process-wide byte budget for every index's held partitions, for measurement sweeps;
/// `usize::MAX` leaves each index its own.
pub static CACHE_BYTES_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
/// Nanoseconds queries spent in each phase (scoring includes the 7-bit refine), and the records
/// they read, for measurement.
pub static READ_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static SCORE_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static RECORDS: AtomicUsize = AtomicUsize::new(0);
pub static RERANK_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static OPEN_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static INIT_NANOS: AtomicUsize = AtomicUsize::new(0);
/// Nanoseconds inserts and deletes spent coding vectors and changing the tables, and the inserts.
pub static ENCODE_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static CHANGE_NANOS: AtomicUsize = AtomicUsize::new(0);
pub static INSERTS: AtomicUsize = AtomicUsize::new(0);
/// Nanoseconds statements spent maintaining the index before their writes were released.
pub static STAGE_NANOS: AtomicUsize = AtomicUsize::new(0);

/// The most codes one block packs.
const BLOCK: usize = 64;
/// The tail length at which maintenance packs a partition, merging it into the partition's open
/// block, so a partition holds full blocks, at most one open block, and a short tail.
#[doc(hidden)]
pub const PACK_AT: usize = 8;
/// The stale copies a block holds at which maintenance rewrites it without them.
#[doc(hidden)]
pub const COMPACT_AT: usize = 8;
/// The most tail entries held with a partition's rows: one with more is about to be packed.
const HELD_TAIL: usize = 2 * PACK_AT;
const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
/// The rounds of sign flips and transforms a rotation makes over a width that is a power of two,
/// and over any other, an even number.
const ROUNDS: usize = 3;
const KAC_ROUNDS: usize = 4;
/// The most centroids k-means seeds by k-means++.
const SEEDED_CENTROIDS: usize = 64;
/// Lloyd iterations: a rebuild's training over its sample, and a split's 2-means.
const TRAIN_ITERATIONS: usize = 20;
const SPLIT_ITERATIONS: usize = 8;
/// The rows a filtered query is taken to ask for when its LIMIT is not a literal, for its cost
/// estimate: the depth most vector searches ask for.
const ASSUMED_LIMIT: f64 = 10.0;
/// The codes a page of blocks holds, for a filtered query's cost estimate, in the planner's pages:
/// it prices a table row at a fiftieth of a page whatever the row's width, and a code is priced at
/// that rate scaled by its bytes against its vector's. A 768-dimensional vector's code, with its
/// rowid, factors and 7-bit parts, is 692 bytes, and the vector 3,072: 50 * 3,072 / 692.
const CODES_PER_PAGE: f64 = 222.0;
/// The pages a rerank reads per vector, for a filtered query's cost estimate: its row in the table.
const FETCH_PAGES: f64 = 1.0;
/// The bytes at the start of each held block a probe prefetches, for codes of `dims` padded
/// dimensions: a full block's count, rowids, gains and slacks, and its first scan group.
fn held_prefetch(dims: usize) -> usize {
    Layout::new(BLOCK, dims / 8).scan() + Layout::new(BLOCK, dims / 8).group_bytes()
}
/// The memory, in MiB, an index holds the blocks of the partitions queries probe in, unless its
/// `cache_mib` parameter says otherwise.
const DEFAULT_CACHE_MIB: usize = 256;
/// The rounds a rebuild balances its trained partitions over.
const BALANCE_ROUNDS: usize = 4;
/// The vector-centroid products below which an assignment pass runs on one core.
const PARALLEL_PRODUCTS: usize = 1 << 16;
/// Bits per dimension past the sign: the extended code is 7 bits, its top bit the 1-bit code.
const EX_BITS: usize = 6;
/// The extended code's values, `0..LEVELS`, each standing for itself less `CENTRE`.
const LEVELS: u32 = 1 << (EX_BITS + 1);
const CENTRE: f64 = (LEVELS - 1) as f64 / 2.0;
/// Vectors scored together by one pass over the fast-scan tables.
const GROUP: usize = 32;
/// The fewest members a group needs to be fast-scanned rather than summed one by one.
const SCAN_MEMBERS: usize = 8;
/// The RaBitQ confidence multiplier on the 1-bit estimate's error.
const EPSILON: f64 = 1.9;
/// Scales tried when choosing a vector's 7-bit grid.
const GRID_SCALES: usize = 48;

const PARTITIONS: usize = 0;
const VECTORS: usize = 1;
const CENTROIDS: usize = 2;
const REDO: usize = 3;
/// The partitions table's columns are positional: a bookkeeping row's eight fields, a dead row's
/// blocks, a tail entry's or block's version and codes. A redo row holds, under MVCC, the begin
/// timestamp of the transaction that wrote it.
const STORES: [(&str, &[(&str, Type)]); 4] = [
    ("partitions", &[("c0", Type::Integer), ("c1", Type::Blob), ("c2", Type::Integer), ("c3", Type::Integer), ("c4", Type::Integer), ("c5", Type::Integer), ("c6", Type::Integer), ("c7", Type::Integer)]),
    ("vectors", &[("location", Type::Integer)]),
    ("centroids", &[("value", Type::Blob)]),
    ("redo", &[("writer", Type::Integer)]),
];
/// The centroids table's rowid under which the earlier format kept one generation for the whole
/// model: an index that holds it is refused, with a hint to REINDEX it.
const LEGACY_GENERATION: i64 = -1;
/// The key [`Writes`] records a write of the redo rows under.
const REDO_ROWS: i64 = -2;
const PARTITION_BITS: u32 = 21;
#[doc(hidden)]
pub const ROWID_BITS: u32 = 40;
#[doc(hidden)]
pub const VERSION_BITS: u32 = 24;
/// The bits below a redo row's rowid in its key, which number the redo rows written for the rowid.
#[doc(hidden)]
pub const REDO_BITS: u32 = 22;
/// The kinds of a partition's rows, in key order: so a query reads the dead rows before the
/// blocks whose stale copies they name.
#[doc(hidden)]
pub const PART_ROW: i64 = 0;
#[doc(hidden)]
pub const DEAD_ROW: i64 = 1;
#[doc(hidden)]
pub const TAIL_ROW: i64 = 2;
#[doc(hidden)]
pub const BLOCK_ROW: i64 = 3;
const PARTITION_SHIFT: u32 = ROWID_BITS + 2;

fn error(message: &str) -> Box<LimboError> {
    Box::new(LimboError::InternalError(format!("ivf_rq: {message}")))
}

fn partition_in_range(partition: i64) -> Result<()> {
    if !(0..1 << PARTITION_BITS).contains(&partition) {
        return Err(*error("partition out of range"));
    }
    Ok(())
}

fn rowid_in_range(rowid: i64) -> Result<()> {
    if !(0..1 << ROWID_BITS).contains(&rowid) {
        return Err(*error("rows indexed by ivf_rq need rowids in 0..2^40"));
    }
    Ok(())
}

/// The key of a partition's row of `kind` with `id`, a rowid or a block's sequence.
fn partition_key(partition: i64, kind: i64, id: i64) -> Result<i64> {
    partition_in_range(partition)?;
    Ok(partition << PARTITION_SHIFT | kind << ROWID_BITS | id)
}

/// The partition a row of the partitions table belongs to, and the kind of row it is.
#[doc(hidden)]
pub fn partition_of(key: i64) -> i64 {
    key >> PARTITION_SHIFT
}

#[doc(hidden)]
pub fn kind_of(key: i64) -> i64 {
    (key >> ROWID_BITS) & 3
}

/// The keys of a partition's rows of `kind`, or from `kind` on: the start, and the first past them.
fn rows_of(partition: i64, kind: i64) -> Result<(i64, i64)> {
    let start = partition_key(partition, kind, 0)?;
    Ok((start, start + (1 << ROWID_BITS)))
}

fn rows_from(partition: i64, kind: i64) -> Result<(i64, i64)> {
    Ok((partition_key(partition, kind, 0)?, partition_key(partition, 0, 0)?.saturating_add(1 << PARTITION_SHIFT)))
}

/// A partition's bookkeeping row's key, the first of its rows.
#[doc(hidden)]
pub fn part_key(partition: i64) -> Result<i64> {
    partition_key(partition, PART_ROW, 0)
}

/// A packed block's key: its partition, then its sequence within the partition.
fn block_key(partition: i64, sequence: i64) -> Result<i64> {
    if !(0..1 << 32).contains(&sequence) {
        return Err(*error("block sequence out of range"));
    }
    partition_key(partition, BLOCK_ROW, sequence)
}

/// A tail entry's key: its partition, then the vector's rowid.
fn tail_key(partition: i64, rowid: i64) -> Result<i64> {
    rowid_in_range(rowid)?;
    partition_key(partition, TAIL_ROW, rowid)
}

/// The key of the mark a split that opened the slot `opened` leaves on `partition`, a live
/// partition near it, whose blocks are to be checked again: marks follow a partition's
/// bookkeeping, numbered past its own.
#[doc(hidden)]
pub fn mark_key(partition: i64, opened: i64) -> Result<i64> {
    partition_in_range(opened)?;
    partition_key(partition, PART_ROW, 1 + opened)
}

/// Whether a row of the partitions table is a mark.
#[doc(hidden)]
pub fn is_mark(key: i64) -> bool {
    kind_of(key) == PART_ROW && key & ((1 << ROWID_BITS) - 1) != 0
}

/// A dead row's key: the partition of the block holding the stale copy, then the vector's rowid.
fn dead_key(block: i64, rowid: i64) -> Result<i64> {
    rowid_in_range(rowid)?;
    partition_key(partition_of(block), DEAD_ROW, rowid)
}

/// A redo row's key: its vector's rowid, then its place among the redo rows written for the rowid.
fn redo_key(rowid: i64, sequence: i64) -> Result<i64> {
    rowid_in_range(rowid)?;
    if !(0..1 << REDO_BITS).contains(&sequence) {
        return Err(*error("too many redo rows for one rowid"));
    }
    Ok(rowid << REDO_BITS | sequence)
}

/// The keys of a rowid's redo rows: the start, and the first past them.
fn redo_rows(rowid: i64) -> Result<(i64, i64)> {
    rowid_in_range(rowid)?;
    Ok((rowid << REDO_BITS, (rowid + 1) << REDO_BITS))
}

/// The write of the redo row `sequence` of `rowid` by the transaction `writer` begins.
fn redo_step(rowid: i64, sequence: i64, writer: i64) -> Result<Step> {
    Ok(put(REDO, redo_key(rowid, sequence)?, record(&[Value::from_i64(writer)])?))
}

#[doc(hidden)]
pub fn centroid_key(partition: i64, version: i64) -> Result<i64> {
    partition_in_range(partition)?;
    if !(0..1 << VERSION_BITS).contains(&version) {
        return Err(*error("centroid version out of range"));
    }
    Ok(partition << VERSION_BITS | version)
}

/// A partition's directory row's key in the centroids table, below every centroid's and the
/// earlier format's generation.
#[doc(hidden)]
pub fn directory_key(partition: i64) -> Result<i64> {
    partition_in_range(partition)?;
    Ok(-2 - partition)
}

/// Where a vector's code lives, as its row records it: a packed block's key, or a tail key negated
/// past zero.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[doc(hidden)]
pub enum Location {
    Block(i64),
    Tail(i64),
}

impl Location {
    #[doc(hidden)]
    pub fn encode(self) -> i64 {
        match self {
            Location::Block(key) => key,
            Location::Tail(key) => -1 - key,
        }
    }
    #[doc(hidden)]
    pub fn decode(value: i64) -> Self {
        if value >= 0 {
            Location::Block(value)
        } else {
            Location::Tail(-1 - value)
        }
    }
}

#[derive(Debug, PartialEq)]
struct Ordered(f64, i64);
impl Eq for Ordered {}
impl PartialOrd for Ordered {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Ordered {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0).then(self.1.cmp(&other.1))
    }
}

/// Whether this CPU runs the AVX2 and FMA variants of the kernels below. Each kernel is one
/// body, inlined into a plain and an AVX2 wrapper, with independent accumulators so it vectorizes
/// without reassociating a float sum.
fn wide() -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        false
    }
}

macro_rules! kernel {
    ($vis:vis $name:ident, $wide:ident, $body:ident, ($($arg:ident: $ty:ty),*) -> $out:ty) => {
        #[doc(hidden)]
        $vis fn $name($($arg: $ty),*) -> $out {
            #[cfg(target_arch = "x86_64")]
            if wide() {
                // SAFETY: the CPU has AVX2 and FMA.
                return unsafe { $wide($($arg),*) };
            }
            $body($($arg),*)
        }
        #[cfg(target_arch = "x86_64")]
        #[target_feature(enable = "avx2,fma")]
        unsafe fn $wide($($arg: $ty),*) -> $out {
            $body($($arg),*)
        }
    };
}

const LANES: usize = 16;

#[inline(always)]
fn l2_body(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0.0f32; LANES];
    let (head, tail) = a.split_at(a.len() / LANES * LANES);
    for (x, y) in head.chunks_exact(LANES).zip(b.chunks_exact(LANES)) {
        for k in 0..LANES {
            let d = x[k] - y[k];
            acc[k] += d * d;
        }
    }
    let mut total: f32 = acc.iter().sum();
    for (x, y) in tail.iter().zip(&b[head.len()..]) {
        total += (x - y) * (x - y);
    }
    total
}

#[inline(always)]
fn dot_body(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0.0f32; LANES];
    let (head, tail) = a.split_at(a.len() / LANES * LANES);
    for (x, y) in head.chunks_exact(LANES).zip(b.chunks_exact(LANES)) {
        for k in 0..LANES {
            acc[k] += x[k] * y[k];
        }
    }
    let mut total: f32 = acc.iter().sum();
    for (x, y) in tail.iter().zip(&b[head.len()..]) {
        total += x * y;
    }
    total
}

/// A rotated coordinate's extended code at scale `t`: `floor(v t)` raised by half the levels, so
/// the code's top bit is the coordinate's sign, within the levels.
#[inline(always)]
fn grid_code(v: f32, t: f32) -> f32 {
    ((v * t).floor() + (LEVELS / 2) as f32).clamp(0.0, (LEVELS - 1) as f32)
}

/// The direction-fit of the 7-bit grid at scale `t`: the code's product with `x` and its squared
/// length.
#[inline(always)]
fn fit_body(x: &[f32], t: f32) -> (f32, f32) {
    let (mut along, mut length) = ([0.0f32; LANES], [0.0f32; LANES]);
    let (head, tail) = x.split_at(x.len() / LANES * LANES);
    for chunk in head.chunks_exact(LANES) {
        for k in 0..LANES {
            let value = grid_code(chunk[k], t) - CENTRE as f32;
            along[k] += chunk[k] * value;
            length[k] += value * value;
        }
    }
    let (mut a, mut l): (f32, f32) = (along.iter().sum(), length.iter().sum());
    for v in tail {
        let value = grid_code(*v, t) - CENTRE as f32;
        a += v * value;
        l += value * value;
    }
    (a, l)
}

/// A fast Walsh-Hadamard transform of `x`, whose length is a power of two, scaled by `scale`.
#[inline(always)]
fn walsh_body(x: &mut [f32], scale: f32) {
    let mut h = 1;
    while h < x.len() {
        for block in x.chunks_exact_mut(2 * h) {
            let (low, high) = block.split_at_mut(h);
            for (a, b) in low.iter_mut().zip(high.iter_mut()) {
                let (p, q) = (*a, *b);
                *a = p + q;
                *b = p - q;
            }
        }
        h *= 2;
    }
    x.iter_mut().for_each(|a| *a *= scale);
}

#[inline(always)]
fn hadamard_body(x: &mut [f32], signs: &[f32], scale: f32) {
    for round in signs.chunks_exact(x.len()) {
        x.iter_mut().zip(round).for_each(|(a, s)| *a *= s);
        walsh_body(x, scale);
    }
}

/// Each round's sign flips over the whole of `x`, a transform of its leading `span`, or in the
/// next round its trailing one, and a step of a Kac walk, which sums and differences the halves of
/// `x`; the growth of lengths the steps make, the square root of two each, is undone at the end.
#[inline(always)]
fn kac_hadamard_body(x: &mut [f32], signs: &[f32], span: usize, scale: f32) {
    let (width, half) = (x.len(), x.len() / 2);
    for (round, flips) in signs.chunks_exact(width).enumerate() {
        x.iter_mut().zip(flips).for_each(|(a, s)| *a *= s);
        let at = if round % 2 == 0 { 0 } else { width - span };
        walsh_body(&mut x[at..at + span], scale);
        let (low, high) = x.split_at_mut(half);
        for (a, b) in low.iter_mut().zip(high.iter_mut()) {
            let (p, q) = (*a, *b);
            *a = p + q;
            *b = p - q;
        }
    }
    let rescale = 0.5f32.powi((signs.len() / width / 2) as i32);
    x.iter_mut().for_each(|a| *a *= rescale);
}

kernel!(pub l2, l2_wide, l2_body, (a: &[f32], b: &[f32]) -> f32);
kernel!(dot32, dot_wide, dot_body, (a: &[f32], b: &[f32]) -> f32);
kernel!(fit, fit_wide, fit_body, (x: &[f32], t: f32) -> (f32, f32));
kernel!(hadamard, hadamard_wide, hadamard_body, (x: &mut [f32], signs: &[f32], scale: f32) -> ());
kernel!(kac_hadamard, kac_hadamard_wide, kac_hadamard_body, (x: &mut [f32], signs: &[f32], span: usize, scale: f32) -> ());

/// The centroids a tile holds: enough independent multiply-adds a dimension to fill the AVX2 units.
const TILE: usize = 64;
/// The vectors [`Model::nearest_of`] runs over each tile while it is in cache.
const NEAREST_GROUP: usize = 16;
/// The partitions an insert's assignment takes exact products with, after ranking every one over
/// the int8 centroids.
const ASSIGN_RECHECK: usize = 32;

/// `v`'s products with a tile's centroids, the tile laid out dimension by dimension.
#[inline(always)]
fn tile_products_body(v: &[f32], tile: &[f32], out: &mut [f32; TILE]) {
    let mut acc = [0.0f32; TILE];
    for (x, column) in v.iter().zip(tile.chunks_exact(TILE)) {
        for k in 0..TILE {
            acc[k] += x * column[k];
        }
    }
    *out = acc;
}

kernel!(tile_products, tile_products_wide, tile_products_body, (v: &[f32], tile: &[f32], out: &mut [f32; TILE]) -> ());

/// [`tile_products_body`] over a tile of int8 values, each centroid's products still to be scaled.
#[inline(always)]
fn tile_products_bytes_body(v: &[f32], tile: &[i8], out: &mut [f32; TILE]) {
    let mut acc = [0.0f32; TILE];
    for (x, column) in v.iter().zip(tile.chunks_exact(TILE)) {
        for k in 0..TILE {
            acc[k] += x * column[k] as f32;
        }
    }
    *out = acc;
}

kernel!(tile_products_bytes, tile_products_bytes_wide, tile_products_bytes_body, (v: &[f32], tile: &[i8], out: &mut [f32; TILE]) -> ());

/// `x` in units of `scale`, rounded to int8.
fn quantized(x: f32, scale: f32) -> i8 {
    match scale > 0.0 {
        true => (x / scale).round().clamp(-127.0, 127.0) as i8,
        false => 0,
    }
}

/// A model's centroids in tiles of [`TILE`], each tile dimension-major, so a vector's products with
/// a tile's centroids are one pass over its dimensions. A tile's slots past the last centroid are
/// zero. `bytes` holds the same values rounded to int8 in units of each centroid's `scales`, its
/// largest value over 127, which a query ranks the partitions over, reading a quarter of the bytes.
#[derive(Debug, Clone, Default)]
struct Tiles {
    dims: usize,
    values: Vec<f32>,
    bytes: Vec<i8>,
    scales: Vec<f32>,
}

impl Tiles {
    /// Set partition `p`'s centroid, adding a tile when `p` lies past the last.
    fn set(&mut self, p: usize, c: &[f32]) {
        self.dims = c.len();
        let (tile, lane) = (p / TILE, p % TILE);
        let size = self.dims * TILE;
        if self.values.len() < (tile + 1) * size {
            self.values.resize((tile + 1) * size, 0.0);
            self.bytes.resize((tile + 1) * size, 0);
            self.scales.resize((tile + 1) * TILE, 0.0);
        }
        let scale = c.iter().fold(0.0f32, |m, x| m.max(x.abs())) / 127.0;
        self.scales[p] = scale;
        for (d, x) in c.iter().enumerate() {
            self.values[tile * size + d * TILE + lane] = *x;
            self.bytes[tile * size + d * TILE + lane] = quantized(*x, scale);
        }
    }

    /// The tiles in partition order, each with its first partition.
    fn tiles(&self) -> impl Iterator<Item = (usize, &[f32])> + '_ {
        self.values.chunks_exact((self.dims * TILE).max(1)).enumerate().map(|(t, tile)| (t * TILE, tile))
    }

    /// The tiles of int8 values in partition order, each with its first partition.
    fn bytes(&self) -> impl Iterator<Item = (usize, &[i8])> + '_ {
        self.bytes.chunks_exact((self.dims * TILE).max(1)).enumerate().map(|(t, tile)| (t * TILE, tile))
    }
}

/// A randomized Hadamard rotation of vectors padded to a multiple of 32: seeded sign flips, each
/// followed by a fast Walsh-Hadamard transform, normalized so lengths are kept. A width that is a
/// power of two is transformed whole in each of [`ROUNDS`] rounds; any other, as the RaBitQ
/// library rotates it, by its largest power-of-two span, leading and trailing in turn, in each of
/// [`KAC_ROUNDS`] rounds, each round followed by a step of a Kac walk across its halves. A
/// 768-dimensional vector is so coded in 768 dimensions rather than 1,024.
#[derive(Debug, Clone)]
struct Rotation {
    padded: usize,
    /// The largest power of two within `padded`, which each transform spans.
    span: usize,
    signs: Vec<f32>,
}

impl Rotation {
    /// The width vectors of `dims` dimensions are padded to.
    fn padded(dims: usize) -> usize {
        dims.next_multiple_of(32).max(32)
    }

    fn new(dims: usize) -> Self {
        let padded = Rotation::padded(dims);
        let span = 1 << padded.ilog2();
        let rounds = if span == padded { ROUNDS } else { KAC_ROUNDS };
        let mut state = SEED;
        let signs = (0..rounds * padded)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if state & 1 == 0 {
                    1.0
                } else {
                    -1.0
                }
            })
            .collect();
        Self { padded, span, signs }
    }

    fn apply(&self, v: &[f32]) -> Vec<f32> {
        let mut x = vec![0.0f32; self.padded];
        x[..v.len()].copy_from_slice(v);
        let scale = 1.0 / (self.span as f32).sqrt();
        match self.span == self.padded {
            true => hadamard(&mut x, &self.signs, scale),
            false => kac_hadamard(&mut x, &self.signs, self.span, scale),
        }
        x
    }

    fn code_bytes(&self) -> usize {
        self.padded / 8
    }
}

/// A vector's code: its rowid; what its 1-bit estimate is scaled by, what its error bound grows
/// with, and what its 7-bit estimate is scaled by, each folding in the residual's length and the
/// code's correction (the inner product of the true unit residual with its code); the rotated
/// signs; and the six lower bits of each dimension's 7-bit code, four dimensions to three bytes.
#[derive(Clone)]
#[doc(hidden)]
pub struct Entry {
    pub rowid: i64,
    gain: f32,
    slack: f32,
    scale: f32,
    bits: Vec<u8>,
    ex: Vec<u8>,
}

/// A block, laid out so a query reads it in place: count u16; rowids i64[n]; gains and slacks
/// f32[n] each; then per group of 32 entries, for each nibble position j of the 1-bit code, 16
/// bytes whose low nibbles are entries 0..16's nibble j and high nibbles entries 16..32's; then
/// each entry's 7-bit parts.
#[doc(hidden)]
pub struct Layout {
    count: usize,
    positions: usize,
    code_bytes: usize,
}

impl Layout {
    #[doc(hidden)]
    pub fn new(count: usize, code_bytes: usize) -> Self {
        Self { count, positions: code_bytes * 2, code_bytes }
    }
    fn groups(&self) -> usize {
        self.count.div_ceil(GROUP)
    }
    fn group_bytes(&self) -> usize {
        self.positions * 16
    }
    fn rowids(&self) -> usize {
        2
    }
    #[doc(hidden)]
    pub fn gains(&self) -> usize {
        self.rowids() + 8 * self.count
    }
    fn slacks(&self) -> usize {
        self.gains() + 4 * self.count
    }
    fn scan(&self) -> usize {
        self.slacks() + 4 * self.count
    }
    /// Each entry's 7-bit parts: its scale, then its lower bits.
    fn extras(&self) -> usize {
        self.scan() + self.groups() * self.group_bytes()
    }
    fn extra_bytes(&self) -> usize {
        4 + EX_BITS * self.code_bytes
    }
    fn len(&self) -> usize {
        self.extras() + self.count * self.extra_bytes()
    }
}

fn f32_at(payload: &[u8], at: usize) -> f32 {
    f32::from_le_bytes(payload[at..at + 4].try_into().unwrap())
}

fn i64_at(payload: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(payload[at..at + 8].try_into().unwrap())
}

#[doc(hidden)]
pub fn block_count(payload: &[u8]) -> Result<usize> {
    Ok(u16::from_le_bytes(payload.get(..2).ok_or_else(|| LimboError::Corrupt("ivf_rq: short block".into()))?.try_into().unwrap()) as usize)
}

fn pack(entries: &[Entry]) -> Result<Vec<u8>> {
    let code_bytes = entries.first().map_or(0, |e| e.bits.len());
    let layout = Layout::new(entries.len(), code_bytes);
    let mut out = vec![0u8; layout.len()];
    out[..2].copy_from_slice(&(entries.len() as u16).to_le_bytes());
    for (n, e) in entries.iter().enumerate() {
        if e.ex.len() != EX_BITS * code_bytes {
            return Err(*error("an entry to pack lacks its 7-bit code"));
        }
        out[layout.extras() + n * layout.extra_bytes()..][..layout.extra_bytes()].copy_from_slice(&extra(e));
        out[layout.rowids() + 8 * n..][..8].copy_from_slice(&e.rowid.to_le_bytes());
        out[layout.gains() + 4 * n..][..4].copy_from_slice(&e.gain.to_le_bytes());
        out[layout.slacks() + 4 * n..][..4].copy_from_slice(&e.slack.to_le_bytes());
        let group = layout.scan() + (n / GROUP) * layout.group_bytes();
        let (slot, shift) = (n % 16, if n % GROUP < 16 { 0 } else { 4 });
        for j in 0..layout.positions {
            let nibble = (e.bits[j / 2] >> (4 * (j & 1))) & 0xf;
            out[group + j * 16 + slot] |= nibble << shift;
        }
    }
    Ok(out)
}

/// The code width a block of `count` entries and `len` bytes was packed at.
#[doc(hidden)]
pub fn block_code_bytes(payload: &[u8]) -> Result<usize> {
    let count = block_count(payload)?;
    let fixed = Layout::new(count, 0).len();
    let groups = count.div_ceil(GROUP).max(1);
    let coded = payload.len().checked_sub(fixed).ok_or_else(|| LimboError::Corrupt("ivf_rq: short block".into()))?;
    // Each code byte takes 32 bytes of each scan group and EX_BITS bytes of each entry's lower bits.
    let per_code_byte = groups * 32 + EX_BITS * count;
    if count == 0 || coded % per_code_byte != 0 {
        return Err(LimboError::Corrupt("ivf_rq: block length differs from its count".into()));
    }
    Ok(coded / per_code_byte)
}

/// A block's entries, with their 7-bit parts.
#[doc(hidden)]
pub fn unpack(payload: &[u8]) -> Result<Vec<Entry>> {
    let count = block_count(payload)?;
    let code_bytes = block_code_bytes(payload)?;
    let layout = Layout::new(count, code_bytes);
    if payload.len() != layout.len() {
        return Err(LimboError::Corrupt("ivf_rq: block length differs from its count".into()));
    }
    Ok((0..count)
        .map(|n| {
            let group = layout.scan() + (n / GROUP) * layout.group_bytes();
            let (slot, shift) = (n % 16, if n % GROUP < 16 { 0 } else { 4 });
            let mut bits = vec![0u8; code_bytes];
            for j in 0..layout.positions {
                let nibble = (payload[group + j * 16 + slot] >> shift) & 0xf;
                bits[j / 2] |= nibble << (4 * (j & 1));
            }
            let extra = &payload[layout.extras() + n * layout.extra_bytes()..][..layout.extra_bytes()];
            Entry {
                rowid: i64_at(payload, layout.rowids() + 8 * n),
                gain: f32_at(payload, layout.gains() + 4 * n),
                slack: f32_at(payload, layout.slacks() + 4 * n),
                scale: f32_at(extra, 0),
                bits,
                ex: extra[4..].to_vec(),
            }
        })
        .collect())
}

/// An entry's 7-bit parts as its block holds them: its scale, then its lower bits.
fn extra(entry: &Entry) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + entry.ex.len());
    out.extend_from_slice(&entry.scale.to_le_bytes());
    out.extend_from_slice(&entry.ex);
    out
}

/// The rotated query's product with an entry's lower bits: the 7-bit code's part below the sign.
fn lower_product(rotated: &[f32], ex: &[u8]) -> f64 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 is present, and `ex` holds six bytes for each eight dimensions of `rotated`.
        return unsafe { lower_product_avx2(rotated, ex) };
    }
    lower_product_scalar(rotated, ex)
}

fn lower_product_scalar(rotated: &[f32], ex: &[u8]) -> f64 {
    // Eight dimensions a step, their six-bit values unpacked from two 24-bit words: the even steps
    // in the first eight lanes, the odd in the last eight.
    let mut sums = [0.0f32; 16];
    for (step, (bytes, q)) in ex.chunks_exact(6).zip(rotated.chunks_exact(8)).enumerate() {
        let lanes = &mut sums[8 * (step % 2)..][..8];
        let low = bytes[0] as u32 | (bytes[1] as u32) << 8 | (bytes[2] as u32) << 16;
        let high = bytes[3] as u32 | (bytes[4] as u32) << 8 | (bytes[5] as u32) << 16;
        for k in 0..4 {
            lanes[k] += q[k] * ((low >> (6 * k)) & 63) as f32;
            lanes[4 + k] += q[4 + k] * ((high >> (6 * k)) & 63) as f32;
        }
    }
    sums.iter().map(|&s| s as f64).sum()
}

/// [`lower_product_scalar`] eight dimensions to a register: each 32-bit lane takes the 24-bit
/// word its dimension lies in and shifts its six bits down, and the lanes add as the scalar ones
/// do, the even steps in one register and the odd in another.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn lower_product_avx2(rotated: &[f32], ex: &[u8]) -> f64 {
    use std::arch::x86_64::*;
    debug_assert!(rotated.len() % 8 == 0 && ex.len() == rotated.len() / 8 * 6);
    let words = _mm256_setr_epi8(0, 1, 2, -1, 0, 1, 2, -1, 0, 1, 2, -1, 0, 1, 2, -1, 3, 4, 5, -1, 3, 4, 5, -1, 3, 4, 5, -1, 3, 4, 5, -1);
    let shifts = _mm256_setr_epi32(0, 6, 12, 18, 0, 6, 12, 18);
    let mask = _mm256_set1_epi32(63);
    // Step `step`'s eight products with their six-bit values, the step's eight bytes read at `bytes`.
    macro_rules! term {
        ($step:expr, $bytes:expr) => {{
            let both = _mm256_broadcastsi128_si256(_mm_loadl_epi64($bytes as *const __m128i));
            let values = _mm256_and_si256(_mm256_srlv_epi32(_mm256_shuffle_epi8(both, words), shifts), mask);
            _mm256_mul_ps(_mm256_loadu_ps(rotated.as_ptr().add(8 * $step)), _mm256_cvtepi32_ps(values))
        }};
    }
    // Two steps a pass, so both sums stay in registers. Eight bytes are read from each step's six,
    // so the last step's bytes are copied out first and no read passes the code's end.
    let steps = rotated.len() / 8;
    let last = steps.saturating_sub(1);
    let (mut even, mut odd) = (_mm256_setzero_ps(), _mm256_setzero_ps());
    let mut step = 0;
    while step + 1 < last {
        even = _mm256_add_ps(even, term!(step, ex.as_ptr().add(6 * step)));
        odd = _mm256_add_ps(odd, term!(step + 1, ex.as_ptr().add(6 * step + 6)));
        step += 2;
    }
    let mut tail = [0u8; 8];
    while step < steps {
        let bytes = match step < last {
            true => ex.as_ptr().add(6 * step),
            false => {
                tail[..6].copy_from_slice(&ex[6 * step..6 * step + 6]);
                tail.as_ptr()
            }
        };
        let product = term!(step, bytes);
        match step % 2 {
            0 => even = _mm256_add_ps(even, product),
            _ => odd = _mm256_add_ps(odd, product),
        }
        step += 1;
    }
    let mut lanes = [0.0f32; 16];
    _mm256_storeu_ps(lanes.as_mut_ptr(), even);
    _mm256_storeu_ps(lanes.as_mut_ptr().add(8), odd);
    lanes.iter().map(|&s| s as f64).sum()
}

const _: () = assert!(EX_BITS == 6, "lower_product unpacks, and code packs, six lower bits");

/// The 7-bit code's product with the rotated query, `signed` being the query summed over the
/// entry's set sign bits and `lower` its product with the lower bits: the code's values are
/// `code - CENTRE`. An entry's 7-bit estimate is its centre's product plus its scale times this.
fn refined_product(signed: f64, lower: f64, sum: f64) -> f64 {
    (1u32 << EX_BITS) as f64 * signed + lower - CENTRE * sum
}

/// The query summed over one member's set code bits, exactly: its table value at each nibble
/// position, from `codes`, one group's fast-scan bytes, and `table`, the query's 16 unquantized
/// values per position. Four independent sums keep the adds from waiting on each other.
fn exact_sum(codes: &[u8], table: &[f32], slot: usize) -> f64 {
    let (lane, shift) = (slot % 16, if slot < 16 { 0 } else { 4 });
    let mut sums = [0.0f32; 4];
    for (j, (bytes, values)) in codes.chunks_exact(16).zip(table.chunks_exact(16)).enumerate() {
        let bytes: &[u8; 16] = bytes.try_into().expect("16 bytes a position");
        let values: &[f32; 16] = values.try_into().expect("16 values a position");
        sums[j % 4] += values[((bytes[lane] >> shift) & 0xf) as usize];
    }
    ((sums[0] + sums[1]) + (sums[2] + sums[3])) as f64
}

/// Ask for `bytes` to be brought into the caches ahead of their use.
fn prefetch(bytes: &[u8]) {
    #[cfg(target_arch = "x86_64")]
    for line in bytes.chunks(64) {
        // SAFETY: a prefetch reads nothing and cannot fault; the address lies within `bytes`.
        unsafe { std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(line.as_ptr() as *const i8) };
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = bytes;
}

/// Sum each group's 32 entries' table values over every nibble position: `codes` is one group's
/// fast-scan bytes, `table` the query's 16 quantized values per position. A sum can pass 65535 once
/// a code has more than 257 positions, so it is kept in 32 bits.
fn scan_group(codes: &[u8], table: &[u8], out: &mut [u32; GROUP]) {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 is present, and both slices hold 16 bytes for each of an even count of positions.
        unsafe { scan_group_avx2(codes, table, out) };
        return;
    }
    scan_group_scalar(codes, table, out);
}

fn scan_group_scalar(codes: &[u8], table: &[u8], out: &mut [u32; GROUP]) {
    out.fill(0);
    for (c, t) in codes.chunks_exact(16).zip(table.chunks_exact(16)) {
        for b in 0..16 {
            out[b] += t[(c[b] & 0xf) as usize] as u32;
            out[16 + b] += t[(c[b] >> 4) as usize] as u32;
        }
    }
}

/// The steps of two positions each that a 16-bit lane sums before it is widened: a step adds two
/// bytes, at most 510, so 128 of them stay within 65535.
#[cfg(target_arch = "x86_64")]
const SCAN_STEPS_PER_WIDEN: usize = 128;

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn scan_group_avx2(codes: &[u8], table: &[u8], out: &mut [u32; GROUP]) {
    use std::arch::x86_64::*;
    debug_assert!(codes.len() == table.len() && codes.len() % 32 == 0);
    let mask = _mm256_set1_epi8(0x0f);
    let mut totals = [_mm256_setzero_si256(); 4];
    for chunk in (0..codes.len()).step_by(32 * SCAN_STEPS_PER_WIDEN) {
        let (mut low, mut high) = (_mm256_setzero_si256(), _mm256_setzero_si256());
        for at in (chunk..codes.len().min(chunk + 32 * SCAN_STEPS_PER_WIDEN)).step_by(32) {
            // Two positions per register: one in each 128-bit lane, as the shuffle works per lane.
            let c = _mm256_loadu_si256(codes.as_ptr().add(at) as *const __m256i);
            let t = _mm256_loadu_si256(table.as_ptr().add(at) as *const __m256i);
            let first = _mm256_shuffle_epi8(t, _mm256_and_si256(c, mask));
            let second = _mm256_shuffle_epi8(t, _mm256_and_si256(_mm256_srli_epi16(c, 4), mask));
            low = _mm256_add_epi16(low, _mm256_cvtepu8_epi16(_mm256_castsi256_si128(first)));
            low = _mm256_add_epi16(low, _mm256_cvtepu8_epi16(_mm256_extracti128_si256(first, 1)));
            high = _mm256_add_epi16(high, _mm256_cvtepu8_epi16(_mm256_castsi256_si128(second)));
            high = _mm256_add_epi16(high, _mm256_cvtepu8_epi16(_mm256_extracti128_si256(second, 1)));
        }
        // Entries 0..8, 8..16, 16..24 and 24..32, each widened into its 32-bit totals.
        totals[0] = _mm256_add_epi32(totals[0], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(low)));
        totals[1] = _mm256_add_epi32(totals[1], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(low, 1)));
        totals[2] = _mm256_add_epi32(totals[2], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(high)));
        totals[3] = _mm256_add_epi32(totals[3], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(high, 1)));
    }
    for (k, total) in totals.iter().enumerate() {
        _mm256_storeu_si256(out.as_mut_ptr().add(8 * k) as *mut __m256i, *total);
    }
}

/// What a block's 1-bit bound test reads from the query: the block's centroid product, the scan's
/// quantization (step, base and worst-case error), the query's summed components and spread, and
/// the bar.
struct Bound {
    centre: f64,
    step: f64,
    base: f64,
    error: f64,
    sum: f64,
    spread: f64,
    bar: f64,
}

impl Bound {
    /// A member's 1-bit estimate raised by its error bound and, from the fast scan's `quantized`
    /// sum, by the scan's quantization error.
    #[inline(always)]
    fn raised(&self, gain: f64, slack: f64, quantized: u32) -> f64 {
        let chosen = self.step * quantized as f64 + self.base;
        self.centre + gain * (2.0 * chosen - self.sum) + self.spread * slack + 2.0 * gain * self.error
    }
}

/// The members of a fast-scanned group whose raised estimate is not below the bar, one bit each:
/// [`Bound::raised`] for all 32 at once, deciding as it does.
fn reaching(sums: &[u32; GROUP], gains: &[f32; GROUP], slacks: &[f32; GROUP], bound: &Bound) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 is present.
        return unsafe { reaching_avx2(sums, gains, slacks, bound) };
    }
    reaching_scalar(sums, gains, slacks, bound)
}

fn reaching_scalar(sums: &[u32; GROUP], gains: &[f32; GROUP], slacks: &[f32; GROUP], bound: &Bound) -> u32 {
    let reaches = |slot: usize| bound.raised(gains[slot] as f64, slacks[slot] as f64, sums[slot]).partial_cmp(&bound.bar) != Some(std::cmp::Ordering::Less);
    (0..GROUP).filter(|&slot| reaches(slot)).fold(0, |mask, slot| mask | 1 << slot)
}

/// [`reaching_scalar`] four members to a register, each step the scalar's in the scalar's order, so
/// every member is decided alike.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn reaching_avx2(sums: &[u32; GROUP], gains: &[f32; GROUP], slacks: &[f32; GROUP], bound: &Bound) -> u32 {
    use std::arch::x86_64::*;
    let [step, base, error, sum, spread, centre, bar] = [bound.step, bound.base, bound.error, bound.sum, bound.spread, bound.centre, bound.bar].map(|v| _mm256_set1_pd(v));
    let two = _mm256_set1_pd(2.0);
    let mut mask = 0u32;
    for at in (0..GROUP).step_by(4) {
        let gain = _mm256_cvtps_pd(_mm_loadu_ps(gains.as_ptr().add(at)));
        let slack = _mm256_cvtps_pd(_mm_loadu_ps(slacks.as_ptr().add(at)));
        let quantized = _mm256_cvtepi32_pd(_mm_loadu_si128(sums.as_ptr().add(at) as *const __m128i));
        let chosen = _mm256_add_pd(_mm256_mul_pd(step, quantized), base);
        let estimate = _mm256_add_pd(centre, _mm256_mul_pd(gain, _mm256_sub_pd(_mm256_mul_pd(two, chosen), sum)));
        let raised = _mm256_add_pd(_mm256_add_pd(estimate, _mm256_mul_pd(spread, slack)), _mm256_mul_pd(_mm256_mul_pd(two, gain), error));
        mask |= (_mm256_movemask_pd(_mm256_cmp_pd::<_CMP_NLT_UQ>(raised, bar)) as u32) << at;
    }
    mask
}

/// A query's fast-scan tables: per nibble position, the rotated query summed over each nibble's
/// set bits, shifted by the position's least sum and quantized to a byte on one common step.
struct ScanTable {
    bytes: Vec<u8>,
    /// The same sums unquantized, for an exact 1-bit sum where a candidate is refined.
    exact: Vec<f32>,
    step: f64,
    base: f64,
    /// The worst-case error the quantization adds to a summed estimate, before scaling.
    error: f64,
}

impl ScanTable {
    fn new(rotated: &[f32]) -> Self {
        let sums: Vec<[f64; 16]> = rotated
            .chunks_exact(4)
            .map(|q| {
                let mut s = [0.0f64; 16];
                for m in 1..16usize {
                    s[m] = s[m & (m - 1)] + q[m.trailing_zeros() as usize] as f64;
                }
                s
            })
            .collect();
        let lows: Vec<f64> = sums.iter().map(|s| s.iter().copied().fold(f64::INFINITY, f64::min)).collect();
        let range = sums.iter().zip(&lows).map(|(s, lo)| s.iter().map(|v| v - lo).fold(0.0, f64::max)).fold(0.0, f64::max);
        let step = if range > 0.0 { range / 255.0 } else { 1.0 };
        let bytes = sums.iter().zip(&lows).flat_map(|(s, lo)| s.map(|v| ((v - lo) / step).round().min(255.0) as u8)).collect();
        let exact = sums.iter().flat_map(|s| s.map(|v| v as f32)).collect();
        Self { bytes, exact, step, base: lows.iter().sum(), error: step * 0.5 * sums.len() as f64 }
    }
}

/// The partitions' centroids and how a vector is assigned to one. With an anisotropy weight `eta`
/// above one, a vector goes to the centroid minimizing its residual's squared length plus
/// `eta - 1` times the residual's square along the vector itself: an error parallel to the vector
/// distorts its high inner products, the ones a search must rank, and is weighted the more.
///
/// Each partition has a current centroid version; earlier versions are kept for entries coded
/// against them. Partition 0 at version 0 with no stored centroid is the untrained origin. Only a
/// live partition is assigned vectors. A slot no split holds, as the one a rolled-back split
/// opened, is retired, with a zero centroid and no tag.
#[derive(Debug, Clone, Default)]
struct Model {
    centroids: Vec<Vec<f32>>,
    /// Each centroid's squared length.
    squares: Vec<f32>,
    /// Each partition's current version.
    versions: Vec<i64>,
    /// Superseded centroids, by partition and version.
    older: HashMap<(i64, i64), Vec<f32>>,
    /// Each partition's state, from its directory row.
    states: Vec<State>,
    /// Each partition's tag, from its directory row: zero for one without, the untrained origin
    /// and a slot no split holds.
    tags: Vec<i64>,
    eta: f32,
    /// The current centroids again, in tiles: every change to `centroids` changes them.
    tiles: Tiles,
}

impl Model {
    fn new(centroids: Vec<Vec<f32>>, eta: f32) -> Self {
        let squares = centroids.iter().map(|c| dot32(c, c)).collect();
        let versions = vec![0; centroids.len()];
        let states = vec![State::Live; centroids.len()];
        let tags = vec![0; centroids.len()];
        let mut tiles = Tiles::default();
        for (p, c) in centroids.iter().enumerate() {
            tiles.set(p, c);
        }
        Self { centroids, squares, versions, older: HashMap::new(), states, tags, eta, tiles }
    }

    /// Set a partition's centroid at a version, keeping the one it supersedes, if it had one. The
    /// slots between the last partition and this one are left vacant.
    fn place(&mut self, partition: usize, version: i64, c: Vec<f32>) {
        while self.centroids.len() < partition {
            self.vacate(c.len());
        }
        let square = dot32(&c, &c);
        self.tiles.set(partition, &c);
        if partition == self.centroids.len() {
            self.centroids.push(c);
            self.squares.push(square);
            self.versions.push(version);
            self.states.push(State::Live);
            self.tags.push(0);
            return;
        }
        let previous = std::mem::replace(&mut self.centroids[partition], c);
        if self.tags[partition] != 0 {
            self.older.insert((partition as i64, self.versions[partition]), previous);
        }
        self.squares[partition] = square;
        self.versions[partition] = version;
    }

    /// Add a vacant slot past the last partition: retired, with a zero centroid and no tag.
    fn vacate(&mut self, dims: usize) {
        let zero = vec![0.0; dims];
        self.tiles.set(self.centroids.len(), &zero);
        self.centroids.push(zero);
        self.squares.push(0.0);
        self.versions.push(0);
        self.states.push(State::Retired);
        self.tags.push(0);
    }

    /// Set partition `p` as its directory row and its centroid rows hold it: the current centroid
    /// at the row's version, the ones it superseded, its state and its tag. One with no directory
    /// row is a vacant slot.
    fn set(&mut self, p: usize, directory: Option<Directory>, centroids: Vec<(i64, Vec<f32>)>) -> Result<()> {
        self.older.retain(|(q, _), _| *q != p as i64);
        let Some(directory) = directory else {
            if p < self.centroids.len() {
                let zero = vec![0.0; self.centroids[p].len()];
                self.tiles.set(p, &zero);
                (self.centroids[p], self.squares[p], self.versions[p], self.states[p], self.tags[p]) = (zero, 0.0, 0, State::Retired, 0);
            }
            return Ok(());
        };
        let versions: Vec<i64> = centroids.iter().map(|(version, _)| *version).collect();
        let mut current = None;
        for (version, c) in centroids {
            match version == directory.version {
                true => current = Some(c),
                false => {
                    self.older.insert((p as i64, version), c);
                }
            }
        }
        let current = current.ok_or_else(|| LimboError::Corrupt(format!("ivf_rq: partition {p}'s directory row names centroid version {}, and it holds {versions:?}", directory.version)))?;
        while self.centroids.len() <= p {
            self.vacate(current.len());
        }
        self.squares[p] = dot32(&current, &current);
        self.tiles.set(p, &current);
        (self.centroids[p], self.versions[p], self.states[p], self.tags[p]) = (current, directory.version, directory.state, directory.tag);
        Ok(())
    }

    fn version(&self, partition: i64) -> i64 {
        self.versions.get(partition as usize).copied().unwrap_or(0)
    }

    fn tag(&self, partition: i64) -> i64 {
        self.tags.get(partition as usize).copied().unwrap_or(0)
    }

    /// A partition's state. One the model holds no centroid for does not exist, retired as it were,
    /// but for an untrained index's origin: the partitions a rolled-back split opened stay among
    /// those later statements survey.
    fn state(&self, partition: i64) -> State {
        match self.states.get(partition as usize) {
            Some(state) => *state,
            None if partition == 0 && self.centroids.is_empty() => State::Live,
            None => State::Retired,
        }
    }

    /// The live partitions, at least one: an untrained index is its origin.
    fn live(&self) -> usize {
        self.states.iter().filter(|s| **s == State::Live).count().max(1)
    }

    /// The centroid an entry of `partition` was coded against at `version`; none for the origin.
    fn centroid(&self, partition: i64, version: i64) -> Result<Option<&[f32]>> {
        if let Some(current) = self.centroids.get(partition as usize).filter(|_| self.versions[partition as usize] == version) {
            return Ok(Some(current));
        }
        if let Some(older) = self.older.get(&(partition, version)) {
            return Ok(Some(older));
        }
        if partition == 0 && version == 0 {
            return Ok(None);
        }
        Err(*error("an entry names a centroid version the index does not hold"))
    }

    #[cfg(test)]
    fn nearest(&self, v: &[f32]) -> usize {
        self.nearest_of(&[v])[0]
    }

    /// The partition an insert codes `v` into: its nearest live partition by the loss
    /// [`Self::nearest_of`] takes, found as [`Self::probes`] ranks partitions. Every live
    /// partition's loss is taken over the int8 centroids, and the [`ASSIGN_RECHECK`] lowest again
    /// from exact products summed as a tile sums them, so the rounding, a few thousandths of a
    /// product, moves none past the nearest and the partition is the one [`Self::nearest`] finds.
    fn assign(&self, v: &[f32]) -> usize {
        let square = dot32(v, v);
        let length = square.sqrt().max(f32::MIN_POSITIVE);
        let mut ranked = Vec::with_capacity(self.centroids.len());
        let mut products = [0.0f32; TILE];
        for (first, tile) in self.tiles.bytes() {
            tile_products_bytes(v, tile, &mut products);
            for (k, product) in products[..(self.centroids.len() - first).min(TILE)].iter().enumerate() {
                let i = first + k;
                if self.states[i] == State::Live {
                    ranked.push((self.loss(square, length, product * self.tiles.scales[i], i), i));
                }
            }
        }
        if ranked.len() > ASSIGN_RECHECK {
            ranked.select_nth_unstable_by(ASSIGN_RECHECK - 1, |a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            ranked.truncate(ASSIGN_RECHECK);
        }
        let mut near: Vec<usize> = ranked.into_iter().map(|(_, i)| i).collect();
        near.sort_unstable();
        let mut best = (f32::INFINITY, 0);
        for (i, product) in near.iter().zip(self.products_of(v, &near)) {
            let loss = self.loss(square, length, product, *i);
            if loss < best.0 {
                best = (loss, *i);
            }
        }
        best.1
    }

    /// `v`'s products with the centroids `near` names, each summed dimension by dimension as a
    /// tile sums its lanes, so each equals the product [`tile_products`] gives.
    fn products_of(&self, v: &[f32], near: &[usize]) -> Vec<f32> {
        #[cfg(test)]
        CENTROID_PRODUCTS.with(|count| count.set(count.get() + near.len()));
        let mut out = Vec::with_capacity(near.len());
        for group in near.chunks(8) {
            let centroids: Vec<&[f32]> = group.iter().map(|i| self.centroids[*i].as_slice()).collect();
            let mut sums = [0.0f32; 8];
            for (d, x) in v.iter().enumerate() {
                for (sum, c) in sums.iter_mut().zip(&centroids) {
                    *sum += x * c[d];
                }
            }
            out.extend_from_slice(&sums[..group.len()]);
        }
        out
    }

    /// The loss of coding a vector of squared length `square` and length `length` against partition
    /// `i`, from their product.
    fn loss(&self, square: f32, length: f32, product: f32, i: usize) -> f32 {
        let mut loss = square + self.squares[i] - 2.0 * product;
        if self.eta > 1.0 {
            let along = length - product / length;
            loss += (self.eta - 1.0) * along * along;
        }
        loss
    }

    /// The nearest live partition to each of `group`'s vectors by the loss above, the first of
    /// equals: each tile's products with the whole group are taken while the tile is in cache.
    fn nearest_of(&self, group: &[&[f32]]) -> Vec<usize> {
        let lengths: Vec<(f32, f32)> = group
            .iter()
            .map(|v| {
                let square = dot32(v, v);
                (square, square.sqrt().max(f32::MIN_POSITIVE))
            })
            .collect();
        #[cfg(test)]
        CENTROID_PRODUCTS.with(|count| count.set(count.get() + group.len() * self.states.iter().filter(|s| **s == State::Live).count()));
        let mut best = vec![(f32::INFINITY, 0); group.len()];
        let mut products = [0.0f32; TILE];
        for (first, tile) in self.tiles.tiles() {
            let lanes = (self.centroids.len() - first).min(TILE);
            for (n, v) in group.iter().enumerate() {
                tile_products(v, tile, &mut products);
                let (square, length) = lengths[n];
                for (k, product) in products[..lanes].iter().enumerate() {
                    let i = first + k;
                    if self.states[i] != State::Live {
                        continue;
                    }
                    let loss = self.loss(square, length, *product, i);
                    if loss < best[n].0 {
                        best[n] = (loss, i);
                    }
                }
            }
        }
        best.into_iter().map(|(_, i)| i).collect()
    }

    /// The partitions a query may probe, every one not retired, each with what ranks it: its
    /// distance from `q` less `q`'s squared length, or its product with `q` negated, the products
    /// taken over the centroids rounded to int8, within a few thousandths of the exact ones.
    fn ranked(&self, q: &[f32], by_product: bool) -> Vec<(f32, i64)> {
        let mut ranked = Vec::with_capacity(self.centroids.len());
        let mut products = [0.0f32; TILE];
        for (first, tile) in self.tiles.bytes() {
            tile_products_bytes(q, tile, &mut products);
            for (k, product) in products[..(self.centroids.len() - first).min(TILE)].iter().enumerate() {
                let i = first + k;
                if self.states[i] != State::Retired {
                    let product = product * self.tiles.scales[i];
                    ranked.push((if by_product { -product } else { self.squares[i] - 2.0 * product }, i as i64));
                }
            }
        }
        ranked
    }

    /// What ranks partition `p` for `q`, exactly, as [`Self::ranked`] gives it approximately.
    #[cfg(test)]
    fn rank(&self, q: &[f32], p: usize, by_product: bool) -> f32 {
        self.rank_of(dot32(&self.centroids[p], q), p, by_product)
    }

    /// What ranks partition `p` for a query whose product with its centroid is `product`.
    fn rank_of(&self, product: f32, p: usize, by_product: bool) -> f32 {
        if by_product {
            -product
        } else {
            self.squares[p] - 2.0 * product
        }
    }

    /// The `take` partitions not retired that rank nearest `q`, nearest first, so a query's bar
    /// rises soonest: every partition is ranked over the int8 centroids, and the best quarter again
    /// as many as are taken, and thirty-two, again exactly, so the rounding, a few thousandths,
    /// moves none across the cut. Each exact product is kept in `products`, when given, under the
    /// partition and its centroid's version, as [`Query::centre`] takes it.
    fn probes(&self, q: &[f32], take: usize, by_product: bool, mut products: Option<&mut FxHashMap<(i64, i64), f64>>) -> Vec<(f32, i64)> {
        let mut ranked = self.ranked(q, by_product);
        let order = |a: &(f32, i64), b: &(f32, i64)| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1));
        if take >= ranked.len() {
            ranked.sort_unstable_by(order);
            return ranked;
        }
        let near = (take + take / 4 + 32).min(ranked.len());
        ranked.select_nth_unstable_by(near - 1, order);
        ranked.truncate(near);
        for entry in &mut ranked {
            let p = entry.1 as usize;
            let product = dot32(&self.centroids[p], q);
            entry.0 = self.rank_of(product, p, by_product);
            if let Some(products) = products.as_deref_mut() {
                products.insert((entry.1, self.versions[p]), product as f64);
            }
        }
        if take > 0 {
            ranked.select_nth_unstable_by(take - 1, order);
        }
        ranked.truncate(take);
        ranked.sort_unstable_by(order);
        ranked
    }

    /// Code a vector against its nearest partition's current centroid: the partition, the
    /// centroid's version and the code.
    fn encode(&self, rotation: &Rotation, rowid: i64, v: &[f32]) -> (i64, i64, Entry) {
        if self.centroids.is_empty() {
            return (0, 0, code(rotation, rowid, v.to_vec()));
        }
        self.encode_in(rotation, rowid, v, self.assign(v))
    }

    /// Code a vector against partition `p`'s current centroid.
    fn encode_in(&self, rotation: &Rotation, rowid: i64, v: &[f32], p: usize) -> (i64, i64, Entry) {
        let residual = v.iter().zip(&self.centroids[p]).map(|(a, b)| a - b).collect();
        (p as i64, self.versions[p], code(rotation, rowid, residual))
    }

    /// Code a vector as [`Self::encode`] does, `nearest` being its nearest live partition.
    fn encode_near(&self, rotation: &Rotation, rowid: i64, v: &[f32], nearest: usize) -> (i64, i64, Entry) {
        match self.centroids.is_empty() {
            true => (0, 0, code(rotation, rowid, v.to_vec())),
            false => self.encode_in(rotation, rowid, v, nearest),
        }
    }

    /// Each of `vectors` coded as [`Self::encode`] codes it, their nearest partitions found
    /// [`NEAREST_GROUP`] at a time, so each tile of centroids is read once a group.
    fn encode_each(&self, rotation: &Rotation, rowids: &[i64], vectors: &[Vec<f32>]) -> Vec<(i64, i64, Entry)> {
        let nearest = nearest_all_in(self, vectors);
        rowids.iter().zip(vectors).zip(nearest).map(|((rowid, v), p)| self.encode_near(rotation, *rowid, v, p)).collect()
    }
}

/// The RaBitQ code of a residual.
fn code(rotation: &Rotation, rowid: i64, residual: Vec<f32>) -> Entry {
    let norm = residual.iter().map(|x| (*x as f64) * (*x as f64)).sum::<f64>().sqrt();
    let code_bytes = rotation.code_bytes();
    let mut bits = vec![0u8; code_bytes];
    let mut ex = vec![0u8; code_bytes * EX_BITS];
    if norm == 0.0 {
        return Entry { rowid, gain: 0.0, slack: 0.0, scale: 0.0, bits, ex };
    }
    let unit: Vec<f32> = residual.iter().map(|x| (*x as f64 / norm) as f32).collect();
    let rotated = rotation.apply(&unit);
    let codes = grid(&rotated);
    let mut absolute = 0.0f64;
    let mut refined = 0.0f64;
    for (i, (x, c)) in rotated.iter().zip(&codes).enumerate() {
        bits[i / 8] |= ((c >> EX_BITS) as u8) << (i % 8);
        // Four dimensions to three bytes.
        let at = (i / 4) * 3;
        let word = (c & ((1 << EX_BITS) - 1)) << (EX_BITS * (i % 4));
        ex[at] |= word as u8;
        ex[at + 1] |= (word >> 8) as u8;
        ex[at + 2] |= (word >> 16) as u8;
        absolute += x.abs() as f64;
        refined += *x as f64 * (*c as f64 - CENTRE);
    }
    let root = (rotation.padded as f64).sqrt();
    // The corrections: the unit residual's products with its 1-bit code, unit length, and with
    // its 7-bit code.
    let factor = (absolute / root).max(f64::MIN_POSITIVE);
    let refined = refined.max(f64::MIN_POSITIVE);
    Entry {
        rowid,
        gain: (norm / (factor * root)) as f32,
        slack: (norm * (1.0 - factor * factor).max(0.0).sqrt() / factor) as f32,
        scale: (norm / refined) as f32,
        bits,
        ex,
    }
}

#[doc(hidden)]
pub fn dot(a: &[f32], b: &[f32]) -> f64 {
    dot32(a, b) as f64
}

fn blob(bytes: &[u8]) -> Result<Value> {
    Value::from_slice(bytes).map_err(|_| LimboError::InternalError("ivf_rq: allocation".into()))
}

fn integer(record: &ImmutableRecord, at: usize) -> Result<i64> {
    match record.get_value(at)? {
        ValueRef::Numeric(Numeric::Integer(n)) => Ok(n),
        _ => Err(LimboError::Corrupt("ivf_rq: expected an integer".into())),
    }
}

fn bytes_at(record: &ImmutableRecord, at: usize) -> Result<&[u8]> {
    match record.get_value(at)? {
        ValueRef::Blob(bytes) => Ok(bytes),
        _ => Err(LimboError::Corrupt("ivf_rq: expected a blob".into())),
    }
}

fn record(values: &[Value]) -> Result<ImmutableRecord> {
    ImmutableRecord::from_values(values, values.len())
}

fn blob_record(bytes: &[u8]) -> Result<ImmutableRecord> {
    record(&[blob(bytes)?])
}

/// The partitions table's columns, which its backing table declares NOT NULL: a row of a kind
/// that holds fewer values fills the rest with zeros.
const PARTITION_COLUMNS: usize = 8;

/// A partitions row's record of `values`, filled out with zeros to every column.
fn partition_record<const N: usize>(values: [Value; N]) -> Result<ImmutableRecord> {
    let mut all = Vec::with_capacity(PARTITION_COLUMNS);
    all.extend(values);
    all.resize_with(PARTITION_COLUMNS, || Value::from_i64(0));
    record(&all)
}

/// A tail entry's or a block's record: the centroid version its codes are against, and the codes.
fn codes_record(version: i64, codes: &[u8]) -> Result<ImmutableRecord> {
    partition_record([Value::from_i64(version), blob(codes)?])
}

/// A fresh generation: distinct across processes and rolled-back changes with near certainty.
fn generation() -> i64 {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos()));
    hasher.finish() as i64
}

/// What a partition's directory row says of it: its current centroid version, its state, and a tag
/// drawn afresh by each change to either. Cursors share the model a partition at a time, each
/// partition's part under the tag it was read with, so splits of different partitions write no row
/// in common.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[doc(hidden)]
pub struct Directory {
    pub version: i64,
    pub state: State,
    pub tag: i64,
}

impl Directory {
    #[doc(hidden)]
    pub fn record(&self) -> Result<ImmutableRecord> {
        let bytes: Vec<u8> = [self.version, self.state.code(), self.tag].iter().flat_map(|field| field.to_le_bytes()).collect();
        record(&[blob(&bytes)?])
    }

    #[doc(hidden)]
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 24 {
            return Err(LimboError::Corrupt("ivf_rq: a directory row is not a version, a state and a tag".into()));
        }
        let field = |at: usize| i64::from_le_bytes(bytes[8 * at..8 * at + 8].try_into().expect("eight bytes"));
        Ok(Directory { version: field(0), state: State::decode(field(1))?, tag: field(2) })
    }

    fn parse(found: &ImmutableRecord) -> Result<Self> {
        Self::from_bytes(bytes_at(found, 0)?)
    }
}

/// The write of a partition's directory row for `version` and `state`, and the fresh tag it draws.
fn directory_step(partition: i64, version: i64, state: State) -> Result<(Step, i64)> {
    let tag = generation();
    Ok((put(CENTROIDS, directory_key(partition)?, Directory { version, state, tag }.record()?), tag))
}

fn centroid_record(c: &[f32]) -> Result<ImmutableRecord> {
    let bytes: Vec<u8> = c.iter().flat_map(|x| x.to_le_bytes()).collect();
    blob_record(&bytes)
}

/// A dead row's blocks: each packed block that holds a stale copy of the vector's code.
#[doc(hidden)]
pub fn dead_blocks(bytes: &[u8]) -> Result<Vec<i64>> {
    if bytes.len() % 8 != 0 {
        return Err(LimboError::Corrupt("ivf_rq: dead row length is not a count of blocks".into()));
    }
    Ok(bytes.chunks_exact(8).map(|b| i64::from_le_bytes(b.try_into().unwrap())).collect())
}

fn dead_record(blocks: &[i64]) -> Result<ImmutableRecord> {
    let bytes: Vec<u8> = blocks.iter().flat_map(|b| b.to_le_bytes()).collect();
    partition_record([blob(&bytes)?])
}

/// A resumable read of one row by rowid.
#[derive(Clone, Copy)]
enum Get {
    Seek,
    Read,
}

fn get_row(cursor: &mut Box<dyn CursorTrait>, rowid: i64, state: &mut Get) -> IOResultOr<Option<ImmutableRecord>> {
    #[cfg(any(test, feature = "test_helper"))]
    if matches!(*state, Get::Seek) {
        POINT_READS.with(|count| count.set(count.get() + 1));
    }
    loop {
        match *state {
            Get::Seek => match cursor.seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })? {
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
                IOResult::Done(SeekResult::Found) => *state = Get::Read,
                IOResult::Done(_) => return Ok(IOResult::Done(None)),
            },
            Get::Read => {
                let found = match cursor.record()? {
                    IOResult::Done(found) => found.ok_or_else(|| error("positioned cursor has no record"))?.clone(),
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                };
                *state = Get::Seek;
                return Ok(IOResult::Done(Some(found)));
            }
        }
    }
}

/// A resumable walk over the rows with rowids in a range.
#[derive(Clone, Copy)]
enum Walk {
    Seek,
    Next,
    Read,
}

/// The next row of the walk over `start..end`, or none once it is past the end.
/// Step a walk over the keys in `start..end` to its next row: the row's key, or none past the range.
/// With `read`, the row's record is read before the walk moves on and left held by the cursor.
fn walk(cursor: &mut Box<dyn CursorTrait>, start: i64, end: i64, state: &mut Walk, read: bool) -> IOResultOr<Option<i64>> {
    loop {
        match *state {
            Walk::Seek => {
                cursor.set_forward_bound(Some(end));
                let found = match cursor.seek(SeekKey::TableRowId(start), SeekOp::GE { eq_only: false })? {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(found) => found,
                };
                #[cfg(any(test, feature = "test_helper"))]
                WALK_SEEKS.with(|count| count.set(count.get() + 1));
                match found {
                    SeekResult::Found => *state = Walk::Read,
                    SeekResult::TryAdvance => *state = Walk::Next,
                    SeekResult::NotFound => return Ok(IOResult::Done(None)),
                }
            }
            Walk::Next => {
                if let IOResult::IO(io) = cursor.next()? {
                    return Ok(IOResult::IO(io));
                }
                *state = Walk::Read;
            }
            Walk::Read => {
                if !cursor.has_record() {
                    return Ok(IOResult::Done(None));
                }
                let rowid = match cursor.rowid()? {
                    IOResult::Done(rowid) => rowid.ok_or_else(|| error("positioned cursor has no rowid"))?,
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                };
                if rowid >= end {
                    return Ok(IOResult::Done(None));
                }
                // Read the record before moving on, so a retry after I/O reads this row again: in
                // place for a cell inside its page, assembled and kept for one that overflows it.
                if read {
                    if let IOResult::IO(io) = cursor.record_payload()? {
                        return Ok(IOResult::IO(io));
                    }
                }
                *state = Walk::Next;
                return Ok(IOResult::Done(Some(rowid)));
            }
        }
    }
}

/// The next rowid of the walk over `start..end`, its record left unread, or none past the end.
fn walk_key(cursor: &mut Box<dyn CursorTrait>, start: i64, end: i64, state: &mut Walk) -> IOResultOr<Option<i64>> {
    walk(cursor, start, end, state, false)
}

/// The next rowid of the walk over `start..end`, its record read and held by the cursor.
fn walk_held(cursor: &mut Box<dyn CursorTrait>, start: i64, end: i64, state: &mut Walk) -> IOResultOr<Option<i64>> {
    walk(cursor, start, end, state, true)
}

/// The serialized record a walk left its cursor on, for decoding in place: [`walk_held`] has read
/// it, so it is held without I/O.
fn held_payload(cursor: &mut Box<dyn CursorTrait>) -> Result<&[u8]> {
    match cursor.record_payload()? {
        IOResult::Done(Some(payload)) => Ok(payload),
        IOResult::Done(None) => Err(*error("positioned cursor has no record")),
        IOResult::IO(_) => Err(*error("a walk's record was not read before it was held")),
    }
}

/// A block or tail entry's centroid version and codes, decoded in place.
fn version_and_codes<'r>(record: &'r ImmutableRecordRef<'_>) -> Result<(i64, &'r [u8])> {
    match record.get_two_values(0, 1)? {
        (ValueRef::Numeric(Numeric::Integer(version)), ValueRef::Blob(codes)) => Ok((version, codes)),
        _ => Err(LimboError::Corrupt("ivf_rq: a block's record is not a version and codes".into())),
    }
}

/// The record a walk left its cursor on: [`walk_held`] has read it, so it is held without I/O.
fn held_record(cursor: &mut Box<dyn CursorTrait>) -> Result<&ImmutableRecord> {
    match cursor.record()? {
        IOResult::Done(Some(record)) => Ok(record),
        IOResult::Done(None) => Err(*error("positioned cursor has no record")),
        IOResult::IO(_) => Err(*error("a walk's record was not read before it was held")),
    }
}

/// [`walk_held`], with an owned copy of the row's record.
fn walk_row(cursor: &mut Box<dyn CursorTrait>, start: i64, end: i64, state: &mut Walk) -> IOResultOr<Option<(i64, ImmutableRecord)>> {
    match walk_held(cursor, start, end, state)? {
        IOResult::Done(Some(rowid)) => Ok(IOResult::Done(Some((rowid, held_record(cursor)?.clone())))),
        IOResult::Done(None) => Ok(IOResult::Done(None)),
        IOResult::IO(io) => Ok(IOResult::IO(io)),
    }
}

/// One write to one backing table, resumable.
enum Step {
    /// Write the row, replacing any with its rowid.
    Put { store: usize, rowid: i64, row: ImmutableRecord, at: Progress },
    /// Delete the row; it must exist unless `required` is false.
    Remove { store: usize, rowid: i64, required: bool, at: Progress },
}

/// How far a step has gone: its row is sought, then (when the step's prior state is kept) read,
/// then written.
enum Progress {
    Seek,
    Read,
    Write(Option<ImmutableRecord>),
}

/// Apply a step. With `undo`, the step that restores the row's prior state is pushed once the
/// write is done; a write another transaction holds fails with [`LimboError::WriteWriteConflict`]
/// and changes nothing.
fn apply_step(stores: &mut [Box<dyn CursorTrait>], step: &mut Step, undo: Option<&mut Vec<Step>>) -> IOResultOr<()> {
    let keep = undo.is_some();
    let (store, rowid) = match step {
        Step::Put { store, rowid, .. } | Step::Remove { store, rowid, .. } => (*store, *rowid),
    };
    let cursor = &mut stores[store];
    loop {
        let (at, required) = match step {
            Step::Put { at, .. } => (at, None),
            Step::Remove { at, required, .. } => (at, Some(*required)),
        };
        match at {
            Progress::Seek => match cursor.seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })? {
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
                IOResult::Done(SeekResult::Found) => *at = if keep { Progress::Read } else { Progress::Write(None) },
                IOResult::Done(_) => match required {
                    Some(true) => return Err(error("removed row is absent")),
                    Some(false) => return Ok(IOResult::Done(())),
                    None => *at = Progress::Write(None),
                },
            },
            Progress::Read => {
                let prior = match cursor.record()? {
                    IOResult::Done(found) => found.ok_or_else(|| error("positioned cursor has no record"))?.clone(),
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                };
                *at = Progress::Write(Some(prior));
            }
            Progress::Write(_) => break,
        }
    }
    let written = match step {
        Step::Put { row, .. } => cursor.insert(&BTreeKey::new_table_rowid(rowid, Some(row)))?,
        Step::Remove { .. } => cursor.delete()?,
    };
    if let IOResult::IO(io) = written {
        return Ok(IOResult::IO(io));
    }
    if let Some(undo) = undo {
        let (Step::Put { at, .. } | Step::Remove { at, .. }) = step;
        let Progress::Write(prior) = std::mem::replace(at, Progress::Seek) else {
            unreachable!("the step was written")
        };
        undo.push(match prior {
            Some(row) => put(store, rowid, row),
            None => remove(store, rowid),
        });
    }
    Ok(IOResult::Done(()))
}

fn put(store: usize, rowid: i64, row: ImmutableRecord) -> Step {
    Step::Put { store, rowid, row, at: Progress::Seek }
}

fn remove(store: usize, rowid: i64) -> Step {
    Step::Remove { store, rowid, required: true, at: Progress::Seek }
}

/// Whether an error is a write to a row another transaction holds.
fn conflicted(error: &LimboError) -> bool {
    matches!(error, LimboError::WriteWriteConflict)
}


/// The 7-bit code of a rotated unit vector: values on the half-integer grid -63.5..=63.5 at the
/// scale whose code points closest to the vector's direction. A value's sign is the vector's.
fn grid(x: &[f32]) -> Vec<u32> {
    let peak = x.iter().fold(0.0f32, |m, v| m.max(v.abs()));
    let code = |v: f32, t: f32| grid_code(v, t) as u32;
    let mut best = (f32::NEG_INFINITY, 1.0f32);
    if peak > 0.0 {
        let top = (LEVELS / 2) as f32 / peak;
        for s in 0..GRID_SCALES {
            let t = top * (0.15 + 1.35 * s as f32 / (GRID_SCALES - 1) as f32);
            let (along, length) = fit(x, t);
            let cosine = along / length.sqrt();
            if cosine > best.0 {
                best = (cosine, t);
            }
        }
    }
    x.iter().map(|v| code(*v, best.1)).collect()
}

/// Lloyd's k-means over `sample`, seeded by k-means++ for a few centroids and, as FAISS seeds its
/// training, by distinct sampled vectors for many, where k-means++ would make a pass over the
/// sample for each. Over vectors of unit length, as embeddings are, each centroid is the direction
/// of its members' mean (spherical k-means): the partitions a query probes, nearest first, are
/// then those its products with the members are highest in.
fn kmeans(sample: &[Vec<f32>], k: usize, iterations: usize, eta: f32) -> Vec<Vec<f32>> {
    let k = k.min(sample.len()).max(1);
    let spherical = sample.iter().all(|v| (dot32(v, v) - 1.0).abs() < 1e-3);
    let mut state = SEED ^ 0x5bd1_e995;
    let mut random = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    if k > SEEDED_CENTROIDS {
        // Distinct sampled vectors, by a partial shuffle of the sample's indices.
        let mut order: Vec<usize> = (0..sample.len()).collect();
        for i in 0..k {
            let j = i + (random() as usize) % (sample.len() - i);
            order.swap(i, j);
        }
        let centroids = order[..k].iter().map(|i| sample[*i].clone()).collect();
        return lloyd(sample, centroids, iterations, eta, spherical);
    }
    let mut centroids = vec![sample[(random() as usize) % sample.len()].clone()];
    let mut nearest: Vec<f32> = sample.iter().map(|v| l2(v, &centroids[0])).collect();
    while centroids.len() < k {
        let total: f64 = nearest.iter().map(|d| *d as f64).sum();
        let mut target = (random() as f64 / u64::MAX as f64) * total;
        let mut chosen = sample.len() - 1;
        for (i, d) in nearest.iter().enumerate() {
            target -= *d as f64;
            if target <= 0.0 {
                chosen = i;
                break;
            }
        }
        let c = sample[chosen].clone();
        for (v, d) in sample.iter().zip(nearest.iter_mut()) {
            *d = d.min(l2(v, &c));
        }
        centroids.push(c);
    }
    lloyd(sample, centroids, iterations, eta, spherical)
}

/// Lloyd's iterations over `sample` from `centroids`.
fn lloyd(sample: &[Vec<f32>], mut centroids: Vec<Vec<f32>>, iterations: usize, eta: f32, spherical: bool) -> Vec<Vec<f32>> {
    let (k, dims) = (centroids.len(), sample[0].len());
    for _ in 0..iterations {
        let assigned = nearest_all(&Model::new(centroids.clone(), eta), sample);
        let mut sums = vec![vec![0.0f64; dims]; k];
        let mut counts = vec![0usize; k];
        for (v, p) in sample.iter().zip(assigned) {
            counts[p] += 1;
            sums[p].iter_mut().zip(v).for_each(|(s, x)| *s += *x as f64);
        }
        for p in 0..k {
            if counts[p] == 0 {
                continue;
            }
            let length = match spherical {
                true => sums[p].iter().map(|x| x * x).sum::<f64>().sqrt().max(f64::MIN_POSITIVE),
                false => counts[p] as f64,
            };
            for d in 0..dims {
                centroids[p][d] = (sums[p][d] / length) as f32;
            }
        }
    }
    centroids
}

/// Each vector's nearest live partition, the vectors split over the cores when there are enough
/// products to pay for the threads.
fn nearest_all(model: &Model, vectors: &[Vec<f32>]) -> Vec<usize> {
    let nearest = |part: &[Vec<f32>]| nearest_all_in(model, part);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    if threads == 1 || vectors.len() * model.centroids.len() < PARALLEL_PRODUCTS {
        return nearest(vectors);
    }
    let chunk = vectors.len().div_ceil(threads);
    std::thread::scope(|scope| {
        vectors
            .chunks(chunk)
            .map(|part| scope.spawn(move || nearest(part)))
            .collect::<Vec<_>>()
            .into_iter()
            .flat_map(|h| h.join().expect("assignment worker"))
            .collect()
    })
}

/// Each vector's nearest live partition on this thread, [`NEAREST_GROUP`] vectors at a time.
fn nearest_all_in(model: &Model, vectors: &[Vec<f32>]) -> Vec<usize> {
    vectors.chunks(NEAREST_GROUP).flat_map(|group| model.nearest_of(&group.iter().map(Vec::as_slice).collect::<Vec<_>>())).collect()
}

/// Each vector coded against its nearest live partition, as [`Model::encode`] does, the vectors
/// split over the cores when there are enough products to pay for the threads.
fn encode_all(model: &Model, rotation: &Rotation, rowids: &[i64], vectors: &[Vec<f32>]) -> Vec<(i64, i64, Entry)> {
    let code = |rowids: &[i64], vectors: &[Vec<f32>]| model.encode_each(rotation, rowids, vectors);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    if threads == 1 || vectors.len() * model.centroids.len().max(1) < PARALLEL_PRODUCTS {
        return code(rowids, vectors);
    }
    let chunk = vectors.len().div_ceil(threads);
    std::thread::scope(|scope| {
        rowids
            .chunks(chunk)
            .zip(vectors.chunks(chunk))
            .map(|(rowids, vectors)| scope.spawn(move || code(rowids, vectors)))
            .collect::<Vec<_>>()
            .into_iter()
            .flat_map(|h| h.join().expect("coding worker"))
            .collect()
    })
}

/// The centroids 2-means splits `vectors` into, unless the smaller half would take under a
/// sixteenth of them: a split that lopsided leaves the partition about as large as it was.
fn halves(vectors: &[Vec<f32>], eta: f32) -> Option<[Vec<f32>; 2]> {
    if vectors.len() < 2 {
        return None;
    }
    let model = Model::new(kmeans(vectors, 2, SPLIT_ITERATIONS, eta), eta);
    let first = nearest_all(&model, vectors).iter().filter(|p| **p == 0).count();
    if first.min(vectors.len() - first) * 16 < vectors.len() {
        return None;
    }
    <[Vec<f32>; 2]>::try_from(model.centroids).ok()
}

/// The size past which a partition of an index with `live` live partitions is split: twice the
/// size of a partition when the partitions number [`PARTITIONS_PER_ROOT`] times the square root of
/// the row count, `live` over its square, and at least two blocks.
#[doc(hidden)]
pub fn split_bound(live: usize) -> i64 {
    (2 * live / (PARTITIONS_PER_ROOT * PARTITIONS_PER_ROOT)).max(2 * BLOCK) as i64
}

/// Balance trained `centroids` by the sample's assignment, each sampled vector standing for
/// `vectors / sample.len()` of the table's: split every partition the sample puts at three
/// quarters of the split bound or more by 2-means over its sampled members, and drop every one it
/// puts under the retirement bound, a sixteenth of the split bound, its members going to their
/// next nearest, until a round changes nothing. Maintenance then has no split or retirement to
/// start a rebuilt index with. The margin under the bound is two standard errors of the share of a
/// partition at the bound when 32 vectors are sampled per partition.
fn balance(sample: &[Vec<f32>], mut centroids: Vec<Vec<f32>>, vectors: usize, eta: f32) -> Vec<Vec<f32>> {
    let scale = vectors as f64 / sample.len().max(1) as f64;
    // A partition whose split was refused as lopsided is not tried again.
    let mut whole = vec![false; centroids.len()];
    for _ in 0..BALANCE_ROUNDS {
        let mut members: Vec<Vec<usize>> = vec![Vec::new(); centroids.len()];
        for (i, p) in nearest_all(&Model::new(centroids.clone(), eta), sample).into_iter().enumerate() {
            members[p].push(i);
        }
        let bound = split_bound(centroids.len()) as f64;
        let mut left = centroids.len();
        let mut kept = Vec::with_capacity(centroids.len());
        let mut kept_whole = Vec::with_capacity(centroids.len());
        let mut changed = false;
        for ((centroid, members), whole) in centroids.into_iter().zip(members).zip(whole) {
            let share = members.len() as f64 * scale;
            if share * 16.0 < bound && left > 1 {
                left -= 1;
                changed = true;
                continue;
            }
            if !whole && share * 4.0 >= bound * 3.0 {
                let sampled: Vec<Vec<f32>> = members.iter().map(|i| sample[*i].clone()).collect();
                if let Some(halves) = halves(&sampled, eta) {
                    kept.extend(halves);
                    kept_whole.extend([false, false]);
                    changed = true;
                    continue;
                }
                kept.push(centroid);
                kept_whole.push(true);
                continue;
            }
            kept.push(centroid);
            kept_whole.push(whole);
        }
        centroids = kept;
        whole = kept_whole;
        if !changed {
            break;
        }
    }
    centroids
}

/// The value of a literal LIMIT, for a filtered query's cost estimate.
fn literal_rows(expr: &ast::Expr) -> Option<f64> {
    match crate::util::parse_signed_number(expr).ok()? {
        Value::Numeric(Numeric::Integer(n)) if n >= 0 => Some(n as f64),
        _ => None,
    }
}

#[doc(hidden)]
pub fn dense(value: Option<&[u8]>) -> Result<Vec<f32>> {
    let blob = value.ok_or_else(|| LimboError::InternalError("ivf_rq: value must be a vector blob".into()))?;
    let vector = Vector::from_slice_owned(blob)?;
    if !matches!(vector.vector_type, VectorType::Float32Dense) {
        return Err(LimboError::InternalError("ivf_rq: value must be a dense f32 vector".into()));
    }
    Ok(vector.as_f32_slice().to_vec())
}

#[derive(Debug)]
pub struct IvfRqIndexMethod;

#[derive(Debug)]
pub struct IvfRqIndexMethodAttachment {
    configuration: IndexMethodConfiguration,
    patterns: Vec<ast::Select>,
    shared: Shared,
}

impl IndexMethod for IvfRqIndexMethod {
    fn attach(&self, dialect: &dyn crate::dialect::Dialect, configuration: &IndexMethodConfiguration) -> Result<Arc<dyn IndexMethodAttachment>> {
        let column = &configuration.columns[0].name;
        let table = &configuration.table_name;
        let budget = match configuration.parameters.get("cache_mib") {
            Some(Value::Numeric(Numeric::Integer(n))) if *n >= 0 => *n as usize,
            _ => DEFAULT_CACHE_MIB,
        };
        let cache = PartitionCache { budget: budget.saturating_mul(1 << 20), ..PartitionCache::default() };
        Ok(Arc::new(IvfRqIndexMethodAttachment {
            configuration: configuration.clone(),
            shared: Arc::new(std::sync::Mutex::new(SharedState { cache, ..SharedState::default() })),
            patterns: parse_patterns(dialect, &[
                // Over the rows a `rowid_among` blob names alone ([`Among`]): first, so a query that
                // names its rows is not taken for a filtered one.
                &format!("SELECT vector_distance_dot({column}, ?) as distance FROM {table} WHERE rowid_among(rowid, ?) ORDER BY distance LIMIT ?"),
                &format!("SELECT vector_distance_dot(?, {column}) as distance FROM {table} WHERE rowid_among(rowid, ?) ORDER BY distance LIMIT ?"),
                &format!("SELECT vector_distance_dot({column}, ?) as distance FROM {table} ORDER BY distance LIMIT ?"),
                &format!("SELECT vector_distance_dot(?, {column}) as distance FROM {table} ORDER BY distance LIMIT ?"),
            ])?,
        }))
    }
}

impl IndexMethodAttachment for IvfRqIndexMethodAttachment {
    fn definition<'a>(&'a self) -> IndexMethodDefinition<'a> {
        IndexMethodDefinition {
            method_name: IVF_RQ_INDEX_METHOD_NAME,
            table_name: &self.configuration.table_name,
            index_name: &self.configuration.index_name,
            patterns: self.patterns.as_slice(),
            backing_btree: false,
            results_materialized: true,
            filtered_queries: true,
            mvcc_support: super::IndexMethodMvccSupport::TransactionalBackingStore,
            optimize_in_steps: OPTIMIZE_IN_STEPS.load(Ordering::Relaxed),
        }
    }
    fn init(&self) -> Result<Box<dyn IndexMethodCursor>> {
        Ok(Box::new(IvfRqCursor::new(self.configuration.clone(), self.shared.clone())))
    }
    fn backing_schema(&self) -> BackingSchema {
        backing_schema(&self.configuration)
    }
}

/// The index's backing tables, one per store, named after the index.
fn backing_schema(configuration: &IndexMethodConfiguration) -> BackingSchema {
    let tables = STORES
        .iter()
        .map(|(suffix, columns)| {
            BackingTable::new(
                format!("{}_{suffix}", configuration.index_name),
                columns.iter().map(|(name, kind)| BackingColumn::new(*name, *kind)).collect(),
            )
        })
        .collect();
    BackingSchema::new(tables, Vec::new())
}

/// What the index's cursors share: the model last read, with the snapshot it was read under where
/// that names a position; the partitions known to be moving, which any writer's maintenance moves along; those a run left work
/// due in, its jobs spent, which the next statements' maintenance surveys beside its own, and the
/// one from which the next step of OPTIMIZE INDEX takes them; the held partitions and redo rows;
/// and the index's [`Writes`], under its database's incarnation.
#[derive(Default, Debug)]
struct SharedState {
    model: Option<(Option<Position>, Arc<Model>)>,
    moving: BTreeSet<i64>,
    due: BTreeSet<i64>,
    step_from: i64,
    /// Whether a survey of every partition found the index holding four times the vectors its
    /// partitions were trained for: the next step of OPTIMIZE INDEX surveys them all again and
    /// rebuilds.
    rebuild_due: bool,
    cache: PartitionCache,
    /// The rows with redo rows, as a query read them under its snapshot, held as a partition's
    /// rows are.
    redo: Option<(Position, Arc<FxHashSet<i64>>)>,
    writes: Option<(u64, SharedWrites)>,
}

/// The blocks of partitions as queries read them, each partition's under the version of its
/// bookkeeping it was read at, within a byte budget, the least recently probed giving way first.
/// Until a partition first has to give way every partition read is held; from then on, one is
/// held only when queries have lately probed it more often than the partition it would push out,
/// so probes spread evenly over more than the budget holds copy nothing in vain, and the partitions
/// queries keep coming back to stay.
/// A version is drawn afresh by each write of the bookkeeping, which every change to a partition's
/// blocks makes in its own transaction, so a partition's blocks are the same for every snapshot
/// that holds a version, and a version a rolled-back write drew is never seen again.
#[derive(Default, Debug)]
struct PartitionCache {
    budget: usize,
    bytes: usize,
    tick: u64,
    entries: FxHashMap<(i64, i64), (Arc<HeldBlocks>, u64)>,
    order: BTreeMap<u64, (i64, i64)>,
    /// Whether a partition has had to give way, and how often each partition was probed lately:
    /// the counts halve whenever the probes counted reach ten times the partitions held.
    full: bool,
    probed: FxHashMap<(i64, i64), u32>,
    counted: usize,
    /// Each held partition's rows but its blocks, which come and go with the blocks they were read
    /// with.
    rows: FxHashMap<i64, Arc<HeldRows>>,
}

/// A partition's blocks: each one's key, centroid version and the range of its codes in `codes`;
/// and every member's rowid, so a round among named rows passes over a partition that holds none
/// of them without reading a block of it.
#[derive(Default, Debug)]
struct HeldBlocks {
    blocks: Vec<(i64, i64, std::ops::Range<usize>)>,
    codes: Vec<u8>,
    rowids: Vec<i64>,
    /// Whether a block's length belied its count, so its members' rowids are not all in `rowids`:
    /// such a partition is passed over by no round, and the probe that scores it finds the fault.
    unlisted: bool,
}

impl HeldBlocks {
    fn push(&mut self, key: i64, version: i64, codes: &[u8]) {
        let at = self.codes.len();
        self.codes.extend_from_slice(codes);
        self.blocks.push((key, version, at..self.codes.len()));
        match block_count(codes).map(|count| (count, Layout::new(count, 0).rowids())) {
            Ok((count, rowids)) if codes.len() >= rowids + 8 * count => self.rowids.extend((0..count).map(|n| i64_at(codes, rowids + 8 * n))),
            _ => self.unlisted = true,
        }
    }

    /// The bytes they take, counted against the budget.
    fn bytes(&self) -> usize {
        self.codes.len() + 8 * self.rowids.len()
    }

    /// Start the start of each block, for codes of `dims` padded dimensions, on its way to the
    /// cache.
    fn prefetch(&self, dims: usize) {
        let ahead = held_prefetch(dims);
        for (_, _, codes) in &self.blocks {
            let start = &self.codes[codes.clone()];
            prefetch(&start[..start.len().min(ahead)]);
        }
    }
}

/// A partition's rows but its blocks as a probe read them under `snapshot`: its bookkeeping's
/// version, the stale copies its dead rows name, as rowid and block, and its tail entries, each
/// one's key, centroid version and the range of its codes in `codes`. They serve a probe under
/// another snapshot when [`Writes::serves`] finds that the two see the same rows of the partition.
#[derive(Debug)]
struct HeldRows {
    snapshot: Position,
    version: i64,
    dead: Vec<(i64, i64)>,
    tail: Vec<(i64, i64, std::ops::Range<usize>)>,
    codes: Vec<u8>,
}

impl HeldRows {
    fn new(snapshot: Position, version: i64) -> Self {
        HeldRows { snapshot, version, dead: Vec::new(), tail: Vec::new(), codes: Vec::new() }
    }

    fn push_tail(&mut self, key: i64, version: i64, codes: &[u8]) {
        let at = self.codes.len();
        self.codes.extend_from_slice(codes);
        self.tail.push((key, version, at..self.codes.len()));
    }

    /// The bytes they take, counted against the budget with the blocks.
    fn bytes(&self) -> usize {
        self.codes.len() + 16 * self.dead.len() + 32 * self.tail.len()
    }
}

impl PartitionCache {
    fn budget(&self) -> usize {
        match CACHE_BYTES_OVERRIDE.load(Ordering::Relaxed) {
            usize::MAX => self.budget,
            bytes => bytes,
        }
    }

    /// Count a probe of `partition` under `version`: how often it was probed lately.
    fn probe(&mut self, partition: i64, version: i64) -> u32 {
        self.counted += 1;
        if self.counted >= 10 * self.entries.len().max(64) {
            self.counted = 0;
            self.probed.retain(|_, count| {
                *count /= 2;
                *count > 0
            });
        }
        let count = self.probed.entry((partition, version)).or_default();
        *count = count.saturating_add(1);
        *count
    }

    /// The blocks held for `partition` under `version`, now among the most recently probed: one
    /// moved to the front within the last quarter of the held partitions' moves keeps its place,
    /// being far from giving way, so most probes reorder nothing.
    fn get(&mut self, partition: i64, version: i64) -> Option<Arc<HeldBlocks>> {
        self.probe(partition, version);
        let recent = self.tick.saturating_sub(self.entries.len() as u64 / 4);
        let (blocks, tick) = self.entries.get_mut(&(partition, version))?;
        if *tick <= recent {
            self.order.remove(tick);
            self.tick += 1;
            *tick = self.tick;
            self.order.insert(self.tick, (partition, version));
        }
        Some(blocks.clone())
    }

    /// Whether blocks about to be read for `partition` under `version`, which [`Self::get`] did not
    /// hold, are to be held: until a partition first had to give way, or when this one was probed
    /// lately more often than the least recently probed held partition.
    fn admits(&mut self, partition: i64, version: i64) -> bool {
        if self.budget() == 0 {
            return false;
        }
        let count = self.probed.get(&(partition, version)).copied().unwrap_or(0);
        let victim = self.order.first_key_value().and_then(|(_, oldest)| self.probed.get(oldest)).copied().unwrap_or(0);
        !self.full || count > victim
    }

    /// Hold `blocks` for `partition` under `version`, letting the least recently probed go until
    /// they fit; blocks larger than the whole budget are not held.
    fn insert(&mut self, partition: i64, version: i64, blocks: HeldBlocks) {
        let size = blocks.bytes();
        if size > self.budget() || self.entries.contains_key(&(partition, version)) {
            return;
        }
        self.make_room(size);
        self.tick += 1;
        self.bytes += size;
        self.order.insert(self.tick, (partition, version));
        self.entries.insert((partition, version), (Arc::new(blocks), self.tick));
    }

    /// Hold `rows` for `partition` beside its blocks held under their version, in place of any held
    /// before; none are held without those blocks.
    fn hold(&mut self, partition: i64, rows: HeldRows) {
        if let Some(old) = self.rows.remove(&partition) {
            self.bytes -= old.bytes();
        }
        let size = rows.bytes();
        if size > self.budget() || !self.entries.contains_key(&(partition, rows.version)) {
            return;
        }
        self.make_room(size);
        if self.entries.contains_key(&(partition, rows.version)) {
            self.bytes += size;
            self.rows.insert(partition, Arc::new(rows));
        }
    }

    /// Let the least recently probed partitions go, with their rows, until `size` more bytes fit.
    fn make_room(&mut self, size: usize) {
        let budget = self.budget();
        while self.bytes + size > budget {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.full = true;
            if let Some((evicted, _)) = self.entries.remove(&oldest) {
                self.bytes -= evicted.bytes();
            }
            if self.rows.get(&oldest.0).is_some_and(|rows| rows.version == oldest.1) {
                let rows = self.rows.remove(&oldest.0).expect("rows held");
                self.bytes -= rows.bytes();
            }
        }
    }
}

/// What a probe knows of a partition's blocks once its bookkeeping is read: held, so they are
/// scored from memory; to be read from pages and held under the version; or neither, when the
/// partition has no bookkeeping or the budget is none.
enum Blocks {
    Unread,
    Held(Arc<HeldBlocks>),
    Holding(HeldBlocks, i64),
}

type Shared = Arc<std::sync::Mutex<SharedState>>;

/// A snapshot's place in commit order, compared as a pair: `(checkpoint sequence, frame)` under
/// WAL, and `(MVCC_POSITIONS, begin timestamp)` under MVCC, past every WAL position, as a database
/// switched to MVCC sees every commit made under WAL. A snapshot sees every commit at or before it.
type Position = (u64, u64);
const MVCC_POSITIONS: u64 = 1 << 32;

/// A snapshot's position, unless the snapshot names none: no WAL, or an MVCC transaction the store
/// does not track, whose cursor still records its writes.
fn position(snapshot: IndexMethodSnapshotIdentity) -> Option<Position> {
    match snapshot {
        IndexMethodSnapshotIdentity::Wal { checkpoint_sequence: u32::MAX, .. } => None,
        IndexMethodSnapshotIdentity::Wal { checkpoint_sequence, max_frame } => Some((checkpoint_sequence as u64, max_frame)),
        IndexMethodSnapshotIdentity::Mvcc { begin_timestamp: u64::MAX, .. } => None,
        IndexMethodSnapshotIdentity::Mvcc { begin_timestamp, .. } => Some((MVCC_POSITIONS, begin_timestamp)),
    }
}

/// What every attachment of one index in this process knows of the transactions writing it, so the
/// rows a probe held under one snapshot can serve another. A transaction is entered in `open` with
/// each partition it writes before its write to the partition reaches a page, and taken off when it
/// ends, each partition it wrote then raised in `changed` to the commit position. Its commit is
/// visible before that, and a snapshot can't tell whether a write it sees was committed before it
/// or after, so rows of a partition held under one snapshot serve another only while no open
/// writer has written the partition and both are at or past its `changed` position: every commit
/// that wrote it precedes both, and a writer that writes it after the check commits too late for
/// either to see.
#[derive(Debug)]
struct Writes {
    /// The index's key in [`WRITES`].
    key: (u64, String),
    open: HashMap<usize, Writer>,
    changed: HashMap<i64, Position>,
    /// The same, for the partitions maintenance jobs wrote: a job conflicts only with another job's
    /// writes and with writes of the vectors it moves, which the engine refuses at the write, so a
    /// job leaves for later only a partition another job holds or wrote past its snapshot.
    jobs_changed: HashMap<i64, Position>,
    /// The same, for the partitions whose part of the model jobs changed, their directory rows and
    /// centroids: a model held under one snapshot serves another but for the partitions an open
    /// writer has changed or one changed past either.
    models: HashMap<i64, Position>,
    /// `models` ordered by position, one entry per partition, so a snapshot finds the partitions
    /// changed past it without reading the rest.
    models_by_change: BTreeSet<(Position, i64)>,
    /// A position at or past every commit the record did not see, standing for every partition not
    /// in `changed`: the highest one the index's last record knew, or the commit position when the
    /// record began, for the index's first.
    floor: Position,
    /// A rebuild a step of OPTIMIZE INDEX announced and has not claimed.
    rebuild: Option<Announced>,
}

impl Drop for Writes {
    /// A record no attachment holds any longer leaves the highest position it knew, at or past every
    /// commit it recorded, as the floor of the index's next record: no commit writes the index
    /// meanwhile, as every cursor that writes it holds a record.
    fn drop(&mut self) {
        let high = self.changed.values().chain(self.models.values()).copied().fold(self.floor, Position::max);
        if let Ok(mut floors) = FLOORS.lock() {
            floors.insert(std::mem::take(&mut self.key), high);
        }
    }
}

/// A rebuild a step of OPTIMIZE INDEX on the connection keyed `owner` found due and could not
/// claim, other transactions having written the index unseen: it holds their writes to redo, as
/// the rebuild once claimed does, so the transactions that wrote the index end and a later step's
/// snapshot sees every row the rebuild writes. It stands while the connection is open and the steps
/// renew it within [`REBUILD_LEASE`].
#[derive(Debug)]
struct Announced {
    owner: usize,
    connection: std::sync::Weak<Connection>,
    renewed: std::time::Instant,
}

/// A transaction writing the index, entered under its connection: the partitions it wrote, those
/// its maintenance jobs wrote or claimed, those whose part of the model they changed, whether it
/// drops the index's tables, changing every partition, whether it is making a rebuild it claimed,
/// its statements writing the index now, and whether one of them staged its writes.
#[derive(Debug)]
struct Writer {
    connection: std::sync::Weak<Connection>,
    partitions: HashSet<i64>,
    jobs: HashSet<i64>,
    models: HashSet<i64>,
    whole: bool,
    rebuilding: bool,
    statements: usize,
    staged: bool,
}

impl Writer {
    fn new(connection: std::sync::Weak<Connection>) -> Self {
        Writer { connection, partitions: HashSet::new(), jobs: HashSet::new(), models: HashSet::new(), whole: false, rebuilding: false, statements: 0, staged: false }
    }
}

impl Writes {
    fn changed(&self, partition: i64) -> Position {
        self.changed.get(&partition).copied().unwrap_or(self.floor)
    }

    fn job_changed(&self, partition: i64) -> Position {
        self.jobs_changed.get(&partition).copied().unwrap_or(self.floor)
    }

    /// Raise the partitions an ended writer wrote, those its jobs wrote and those whose part of the
    /// model they changed, to `to`.
    fn raise(&mut self, writer: Writer, to: Position) {
        if writer.whole {
            // Every partition changed at `to`: each record of one is past.
            self.changed.clear();
            self.jobs_changed.clear();
            self.models.clear();
            self.models_by_change.clear();
            self.floor = self.floor.max(to);
            return;
        }
        for partition in writer.partitions {
            let changed = self.changed(partition).max(to);
            self.changed.insert(partition, changed);
        }
        for partition in writer.jobs {
            let changed = self.job_changed(partition).max(to);
            self.jobs_changed.insert(partition, changed);
        }
        for partition in writer.models {
            let changed = self.models.get(&partition).copied().unwrap_or(self.floor).max(to);
            if let Some(was) = self.models.insert(partition, changed) {
                self.models_by_change.remove(&(was, partition));
            }
            self.models_by_change.insert((changed, partition));
        }
    }

    /// The partitions whose part of a model read under `held` a snapshot at `snapshot` may see
    /// otherwise: those an open writer has changed, and those changed past the earlier of the two.
    /// None when the record began past it, so that every partition is in doubt.
    fn doubt(&mut self, held: Position, snapshot: Position, now: impl FnOnce() -> Position) -> Option<Vec<i64>> {
        self.settle(now);
        let since = held.min(snapshot);
        if self.floor > since || self.open.values().any(|writer| writer.whole) {
            return None;
        }
        let mut doubt: BTreeSet<i64> = self.open.values().flat_map(|writer| writer.models.iter().copied()).collect();
        let past = (std::ops::Bound::Excluded((since, i64::MAX)), std::ops::Bound::Unbounded);
        doubt.extend(self.models_by_change.range(past).map(|(_, partition)| *partition));
        Some(doubt.into_iter().collect())
    }

    /// Take off the writers whose connection is gone, their transaction ended unheard: their
    /// partitions are raised to `now`, past any commit they made.
    fn settle(&mut self, now: impl FnOnce() -> Position) {
        if self.open.values().all(|writer| writer.connection.strong_count() > 0) {
            return;
        }
        let now = now();
        let gone: Vec<usize> = self.open.iter().filter(|(_, writer)| writer.connection.strong_count() == 0).map(|(key, _)| *key).collect();
        for key in gone {
            if let Some(writer) = self.open.remove(&key) {
                self.raise(writer, now);
            }
        }
    }

    /// Whether a rebuild of another connection than `me`'s holds writes of the index to redo: one
    /// an open transaction claimed and is making, or one announced and standing.
    fn rebuild_elsewhere(&self, me: usize) -> bool {
        self.open.iter().any(|(key, writer)| *key != me && writer.rebuilding)
            || self.rebuild.as_ref().is_some_and(|rebuild| rebuild.owner != me && rebuild.connection.strong_count() > 0 && rebuild.renewed.elapsed() < rebuild_lease())
    }

    /// Whether no transaction but `me` has written the index where a snapshot at `snapshot` does
    /// not see it, redo rows aside, which a rebuild leaves to their settles: none open has written
    /// another row of it, holds a job or changes every partition, and none that ended wrote one, or
    /// a partition's part of the model, past the snapshot.
    fn quiet(&self, snapshot: Position, me: usize) -> bool {
        self.floor <= snapshot
            && self.changed.iter().all(|(partition, at)| *partition == REDO_ROWS || *at <= snapshot)
            && self.jobs_changed.values().chain(self.models.values()).all(|at| *at <= snapshot)
            && self.open.iter().all(|(key, writer)| {
                *key == me || !writer.whole && writer.jobs.is_empty() && writer.models.is_empty() && writer.partitions.iter().all(|partition| *partition == REDO_ROWS)
            })
    }

    /// Whether a job of the writer `me` under `snapshot` may claim `partition`: no other writer's
    /// job holds it, and no job committed a write to it past the snapshot.
    fn free(&self, partition: i64, snapshot: Position, me: usize) -> bool {
        self.job_changed(partition) <= snapshot && self.open.iter().all(|(key, writer)| *key == me || !writer.whole && !writer.jobs.contains(&partition))
    }

    /// Whether an open writer has written `partition`.
    fn written(&self, partition: i64) -> bool {
        self.open.values().any(|writer| writer.whole || writer.partitions.contains(&partition))
    }

    /// Whether rows of `partition` held under `held` serve a probe under `snapshot`.
    fn serves(&mut self, partition: i64, held: Position, snapshot: Position, now: impl FnOnce() -> Position) -> bool {
        self.settle(now);
        let changed = self.changed(partition);
        !self.written(partition) && held >= changed && snapshot >= changed
    }

    /// Whether rows of `partition` read under `snapshot` may be held: no open writer has written the
    /// partition, so none of them is a writer's own, and the snapshot is at or past its last commit,
    /// so they can serve another.
    fn holds(&mut self, partition: i64, snapshot: Position, now: impl FnOnce() -> Position) -> bool {
        self.settle(now);
        !self.written(partition) && snapshot >= self.changed(partition)
    }
}

type SharedWrites = std::sync::Arc<std::sync::Mutex<Writes>>;

/// Each index's [`Writes`], by its database's incarnation and its name: a schema read afresh
/// attaches the index again, and the new attachment's cursors must see the old one's writers.
type Registry = HashMap<(u64, String), std::sync::Weak<std::sync::Mutex<Writes>>>;
static WRITES: std::sync::LazyLock<std::sync::Mutex<Registry>> = std::sync::LazyLock::new(Default::default);
/// The floor a dropped record left for the index's next, by the same key.
static FLOORS: std::sync::LazyLock<std::sync::Mutex<HashMap<(u64, String), Position>>> = std::sync::LazyLock::new(Default::default);

/// Where a cursor reads the latest commit position: its database's WAL, or its MVCC store.
enum Clock {
    Wal(Arc<dyn Wal>),
    Mvcc(Arc<MvStore>),
}

impl Clock {
    /// A position at or past every commit made so far: the WAL's last committed frame, read before
    /// its checkpoint sequence, so a restart between the two can only make it later; or a timestamp
    /// drawn now, past every commit's.
    fn now(&self) -> Position {
        match self {
            Clock::Wal(wal) => {
                let frame = wal.get_max_frame_in_wal();
                (wal.get_checkpoint_seq() as u64, frame)
            }
            Clock::Mvcc(store) => (MVCC_POSITIONS, store.get_begin_timestamp()),
        }
    }
}

/// How a cursor records its writes in the index's [`Writes`] and its queries use and hold
/// partitions' rows across snapshots: its clock, its connection, which keys its transaction's
/// writes, its snapshot, unless that names no position, and whether rows it reads may be held. A
/// WAL writer's snapshot counts the frames it has written, which a rollback hands to later commits,
/// so rows it reads are not held.
struct Sharing {
    writes: SharedWrites,
    clock: Clock,
    connection: std::sync::Weak<Connection>,
    snapshot: Option<Position>,
    holds: bool,
}

impl Sharing {
    fn key(&self) -> usize {
        self.connection.as_ptr() as usize
    }
}

/// A read of the model in progress: the one held in memory serves where this process's writers of
/// the index leave none of its partitions in doubt; otherwise the directory rows of the partitions
/// in doubt, or of every partition where the writers are not recorded here, are read, and those
/// that differ from the held model's read afresh.
enum Load {
    Check,
    /// Read the directory rows of `doubt`, gathering the partitions whose rows differ from the
    /// model's.
    Doubt { doubt: Vec<i64>, at: usize, get: Get, changed: Vec<(i64, Option<Directory>)> },
    /// Walk every directory row, gathering the same, and the partitions the model holds that the
    /// directory no longer has.
    Directory { walk: Walk, seen: HashSet<i64>, changed: Vec<(i64, Option<Directory>)> },
    /// Look for the earlier format's generation, which an index with no directory row may hold.
    Legacy { get: Get, changed: Vec<(i64, Option<Directory>)> },
    /// Read each changed partition's centroid rows into the model.
    Centroids { changed: Vec<(i64, Option<Directory>)>, at: usize, walk: Walk, rows: Vec<(i64, Vec<f32>)> },
}

/// A write of the index in progress. The rowid's redo rows are read first: with any, the write is
/// maintenance's, recorded by one more. Otherwise an insert writes its tail entry and then its
/// vector's row; a delete reads the vector's row, removes its tail entry or names its packed block
/// in its dead row, and then removes the vector's row. A write that meets a row maintenance changed
/// after the transaction's snapshot, or is changing, is undone, and the rowid's first redo row
/// written instead, as is one made while another connection's rebuild holds writes to redo.
enum Change {
    Idle,
    Pending { rowid: i64, walk: Walk, last: Option<i64>, then: Box<Change> },
    Remove { rowid: i64, get: Get },
    Bury { rowid: i64, block: i64, get: Get },
    Apply { rowid: i64, steps: VecDeque<Step>, undo: Vec<Step> },
    Revert { rowid: i64, undo: Vec<Step> },
    Redo(Step),
}

#[derive(Clone, Copy)]
enum Stage {
    Blocks,
    Tail,
}

/// What is held of a partition a round is about to probe: nothing that serves its snapshot, so
/// its rows are read; its rows and blocks; or rows and blocks none of whose members the query may
/// answer with.
enum Held {
    Unread,
    Rows(Arc<HeldRows>, Arc<HeldBlocks>),
    Without,
}

/// The partitions a round looks up at once of those it is about to probe.
const HELD_AHEAD: usize = 16;

enum Search {
    Init,
    /// Read the redo rows, before the query's first round, unless rows held under another snapshot
    /// serve the query's.
    Pending { walk: Walk, rows: FxHashSet<i64> },
    /// Read a partition's rows in key order, up to `end`: its bookkeeping, whose version says
    /// whether its blocks are held; its dead rows, so its stale copies are known before its blocks
    /// are scored; its tail entries; and its blocks, unless they are held. Where its blocks are to
    /// be held, its other rows are kept in `rows`, to be held beside them.
    Probe { probes: VecDeque<i64>, partition: i64, walk: Walk, end: i64, blocks: Blocks, rows: Option<HeldRows> },
    /// Score exactly from the table the best estimates, unless the index answers with them, and
    /// then the rows maintenance is to redo, `redo` once they are taken: a row in progress, and
    /// whether it is one of those, whose row the table may no longer have.
    Rerank { candidates: VecDeque<i64>, rowid: Option<(i64, bool)>, redo: Option<VecDeque<i64>> },
    /// Score exactly, from the table, each row of the ids the query names, `ids` being those left
    /// and `walk` the walk over the rows of the first of them: the index is not read.
    Exact { ids: VecDeque<u64>, walk: Walk },
}

/// An entry a pack read: where it was, the centroid version it was coded against, its code.
struct Tailed {
    location: Location,
    version: i64,
    entry: Entry,
}

/// What maintenance knows of a partition's blocks: the next sequence, the packed entries, how many
/// the last block holds when it is not full (zero when it is), the blocks still to check for
/// entries now nearer another partition (sequences `move_next..move_end`, set by a split of this
/// partition, by the first job that takes up a neighbour's split's mark, and by a retirement), the
/// partition's [`State`], and the size at which a split refused as lopsided is tried again (zero
/// when none was).
#[derive(Clone, Copy, Default, Debug)]
#[doc(hidden)]
pub struct Part {
    pub next: i64,
    pub size: i64,
    pub open: i64,
    pub move_next: i64,
    pub move_end: i64,
    pub state: State,
    pub retry: i64,
    /// Drawn afresh by each write of the bookkeeping, which every job that changes the partition's
    /// blocks makes: blocks read under one version are the partition's while the row holds it.
    pub version: i64,
}

/// A partition is live, retiring (its entries move to the live partitions nearest them, and none
/// is coded into it, while queries still probe it) or retired (empty and never probed, its slot
/// free for the next split).
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum State {
    #[default]
    Live,
    Retiring,
    Retired,
}

impl State {
    fn code(self) -> i64 {
        match self {
            State::Live => 0,
            State::Retiring => 1,
            State::Retired => 2,
        }
    }

    #[doc(hidden)]
    pub fn decode(code: i64) -> Result<Self> {
        match code {
            0 => Ok(State::Live),
            1 => Ok(State::Retiring),
            2 => Ok(State::Retired),
            _ => Err(LimboError::Corrupt("ivf_rq: unknown partition state".into())),
        }
    }
}

impl Part {
    fn record(&self) -> Result<ImmutableRecord> {
        record(&[self.next, self.size, self.open, self.move_next, self.move_end, self.state.code(), self.retry, self.version].map(Value::from_i64))
    }

    fn parse(found: &ImmutableRecord) -> Result<Self> {
        let field = |at| integer(found, at);
        Ok(Part { next: field(0)?, size: field(1)?, open: field(2)?, move_next: field(3)?, move_end: field(4)?, state: State::decode(field(5)?)?, retry: field(6)?, version: field(7)? })
    }

    #[doc(hidden)]
    pub fn moving(&self) -> bool {
        self.move_next < self.move_end
    }
}

type Parts = HashMap<i64, Part>;

/// One maintenance job. Each touches a bounded number of rows, except a rebuild, which recodes the
/// whole index once it holds four times the vectors its partitions were trained for.
#[derive(Clone, Copy, Debug)]
enum Job {
    /// Merge up to [`MOVE_BATCH`] tail entries into the partition's open block.
    Pack(i64),
    /// Choose the partition's two new centroids from a sample of its members and write them, and
    /// mark the partitions nearest it; its entries and theirs move later, block by block.
    Split(i64),
    /// Check a block of a partition marked moving: an entry now nearer another live partition
    /// moves there, and the rest are recoded against the partition's current centroid.
    Move(i64),
    /// Rewrite the block with this key without the stale copies it holds.
    Compact(i64),
    /// Start retiring a partition too small to keep, or retire one a retirement has emptied.
    Retire(i64),
    /// Train the partitions afresh by k-means over a sample of every vector, and recode them all.
    Rebuild,
    /// Settle up to [`MOVE_BATCH`] rowids' redo rows: kill each one's live code, code its table
    /// row's vector afresh where it has one, and remove its redo rows.
    Redo,
}

/// What a survey read of the partitions maintenance chooses from: their tails, bookkeeping and the
/// stale copies their blocks hold. A statement's maintenance reads the partitions it wrote, those
/// known to be moving and those earlier runs left work due in; `OPTIMIZE INDEX` reads them all.
#[derive(Default)]
struct Survey {
    tails: HashMap<i64, usize>,
    parts: Parts,
    /// Stale copies per block, from the dead rows, in key order: a partition's blocks are a range.
    stale: BTreeMap<i64, usize>,
    /// The partitions read.
    read: BTreeSet<i64>,
    /// The vectors the index holds, when the survey read them all.
    vectors: Option<i64>,
    /// The keys of the marks splits left on each partition.
    marks: HashMap<i64, Vec<i64>>,
}

impl Survey {
    fn forget(&mut self, partition: i64) {
        self.tails.remove(&partition);
        self.parts.remove(&partition);
        self.marks.remove(&partition);
        let blocks: Vec<i64> = self.stale_in(partition).map(|(block, _)| block).collect();
        for block in blocks {
            self.stale.remove(&block);
        }
    }

    /// The stale copies each of a partition's blocks holds.
    fn stale_in(&self, partition: i64) -> impl Iterator<Item = (i64, usize)> + '_ {
        let start = partition << PARTITION_SHIFT | BLOCK_ROW << ROWID_BITS;
        self.stale.range(start..(partition + 1) << PARTITION_SHIFT).map(|(block, count)| (*block, *count))
    }

    fn part(&self, partition: i64) -> Part {
        self.parts.get(&partition).copied().unwrap_or_default()
    }

    fn tail(&self, partition: i64) -> usize {
        self.tails.get(&partition).copied().unwrap_or(0)
    }

    /// Whether a partition has blocks to check, or a mark that has the next job check them all.
    fn moving(&self, partition: i64) -> bool {
        self.part(partition).moving() || self.marks.contains_key(&partition)
    }

    /// The entries a partition holds that are live: packed and tail entries, less stale copies.
    fn live(&self, partition: i64) -> i64 {
        let stale: usize = self.stale_in(partition).map(|(_, count)| count).sum();
        self.part(partition).size + self.tail(partition) as i64 - stale as i64
    }
}

/// Where a survey is: the partitions still to read, and how far into the current one. Each
/// partition's bookkeeping, dead rows and tail are read; its blocks are not.
enum Surveying {
    /// Read every partition of the model, from `partition` on.
    All { partition: i64, walk: Walk },
    /// Read one partition at a time.
    Some { pending: VecDeque<i64>, walk: Walk },
}

/// A maintenance run: the jobs it may still do, what its surveys found, and where it starts.
struct Run {
    budget: usize,
    survey: Survey,
    /// Whether the run surveys every partition.
    all: bool,
    /// The partitions a run that does not survey them all starts from.
    first: Vec<i64>,
    /// The rows a CREATE INDEX statement gave the index, which the run starts by rebuilding over.
    build: Option<Vec<i64>>,
    /// For a step of `OPTIMIZE INDEX`, the instant past which the run starts no job once it has
    /// done one.
    until: Option<std::time::Instant>,
    redo: RedoScan,
}

/// What a run knows of the redo rows: where its scan of them is, whether it has reached their end,
/// and the batches it has read; the rowids it read and may settle, each with its redo rows' keys;
/// and those it passes over, its own transaction's and those whose settle met a row another
/// transaction holds.
#[derive(Default)]
struct RedoScan {
    from: i64,
    done: bool,
    reads: usize,
    batch: BTreeMap<i64, Vec<i64>>,
    held: BTreeSet<i64>,
}

impl RedoScan {
    /// What the run leaves of the redo rows: the rowids it read and passed over or did not get to,
    /// and one for the rows past where its scan stopped.
    fn left(&self) -> usize {
        self.batch.len() + self.held.len() + usize::from(!self.done)
    }
}

/// Maintenance: survey, choose a job, read the entries it concerns, check each against its
/// vector's row, read the vectors it recodes, write, and survey again what the job changed, until
/// no job is left or the run's budget is spent. A job's first write claims it (the bookkeeping row
/// of its partition, or the generation); a write another transaction holds stops the job, and the
/// writes it made are reverted, so a run never commits half a job.
enum Upkeep {
    Idle,
    Load,
    /// Read the next [`MOVE_BATCH`] rowids' redo rows, from where the run's scan of them is: `last`
    /// the rowid of the last row read, and `read` the rowids read.
    Redo { walk: Walk, last: Option<i64>, read: usize },
    Survey(Surveying),
    /// Read the entries of `job`: the open block and the tail for a pack, every member for a
    /// split's sample, a block for a move or a compaction, every vector for a rebuild.
    Read { job: Job, part: Part, stage: Stage, walk: Walk, get: Get, rows: Vec<Tailed> },
    Check { job: Job, part: Part, rows: Vec<Tailed>, at: usize, get: Get, sorted: Sorted },
    /// Read the dead row of each stale copy a rewritten block drops, to take the block off it.
    Unbury { job: Job, part: Part, sorted: Sorted, at: usize, get: Get },
    Fetch { job: Job, part: Part, sorted: Sorted, vectors: Vec<Vec<f32>> },
    /// The table row of the next vector to fetch is gone, or holds none: see whether its rowid has
    /// redo rows.
    Orphan { job: Job, part: Part, sorted: Sorted, vectors: Vec<Vec<f32>>, walk: Walk },
    /// Settle `rowids`, reading each in turn: its vector's row, its dead row where its live code is
    /// packed, and its table row; the steps are then written, its redo rows' removals first.
    Settle { rowids: Vec<i64>, at: usize, stage: Settling, get: Get, steps: VecDeque<Step> },
    /// Write the job's steps in order, keeping each row's prior state until the job is done.
    Apply { job: Job, steps: VecDeque<Step>, undo: Vec<Step> },
    /// Restore the rows the abandoned job wrote, latest first. A settle another transaction held
    /// a row of `hold` for goes on without it; any other job ends the run.
    Revert { undo: Vec<Step>, hold: Option<i64> },
    /// A rebuild, writing `steps` before it goes on to its next phase.
    Rebuild { phase: Rebuilding, steps: VecDeque<Step> },
}

/// Where a settle is in its rowid: reading its vector's row, its dead row, or its table row.
#[derive(Clone, Copy)]
enum Settling {
    Vector,
    Dead { block: i64 },
    Row,
}

/// A rebuild: read every vector's rowid, train partitions afresh by k-means over a sample of the
/// vectors, remove every block, tail entry and dead row, recode every vector into the trained
/// partitions, writing each partition's blocks as they fill, and write the bookkeeping, the
/// centroids and the directory rows. Centroid rows are never removed, so an entry a concurrent writer
/// coded against an older model still scores; packs recode it.
enum Rebuilding {
    Rowids { walk: Walk, rowids: Vec<i64> },
    /// Read the rowids with redo rows, which the rebuild leaves to their settles.
    Redo { rowids: Vec<i64>, walk: Walk, pending: HashSet<i64> },
    Sample { rowids: Vec<i64>, sample: Vec<i64>, vectors: Vec<Vec<f32>>, get: Get },
    /// Collect the keys of every block, tail entry and dead row, to remove.
    Clear { rowids: Vec<i64>, model: Box<Model>, walk: Walk, keys: Vec<i64> },
    /// Read the vectors from `at` on a batch at a time, code each batch over the cores, and write
    /// each partition's blocks as they fill.
    Code { rowids: Vec<i64>, model: Box<Model>, at: usize, get: Get, stream: Stream, batch: Vec<Vec<f32>> },
    /// Every write is made: the model is the index's.
    Done { model: Box<Model> },
}

/// A rebuild's first phase over `rowids`, every vector of the index: reading the vectors of every
/// n-th, n spreading the sample over the whole table.
fn sampling(rowids: Vec<i64>) -> Rebuilding {
    let wanted = (TRAIN_PER_PARTITION * trained_partitions(rowids.len())).min(TRAIN_SAMPLE_MAX).min(rowids.len()).max(1);
    let sample = rowids.iter().step_by((rowids.len() / wanted).max(1)).take(wanted).copied().collect();
    Rebuilding::Sample { rowids, sample, vectors: Vec::new(), get: Get::Seek }
}

/// Codes written into packed blocks as they come: a partition's block is written once full, and
/// what is left of it becomes its open block at the end.
#[derive(Default)]
struct Stream {
    open: HashMap<i64, Vec<Entry>>,
    parts: HashMap<i64, Part>,
}

impl Stream {
    /// Add an entry coded against `version` of `partition`, writing the block it fills.
    fn add(&mut self, partition: i64, version: i64, entry: Entry, steps: &mut VecDeque<Step>) -> Result<()> {
        let open = self.open.entry(partition).or_default();
        open.push(entry);
        if open.len() == BLOCK {
            let entries = std::mem::take(open);
            self.write(partition, version, entries, steps)?;
        }
        Ok(())
    }

    fn write(&mut self, partition: i64, version: i64, entries: Vec<Entry>, steps: &mut VecDeque<Step>) -> Result<()> {
        let part = self.parts.entry(partition).or_default();
        let key = block_key(partition, part.next)?;
        steps.push_back(put(PARTITIONS, key, codes_record(version, &pack(&entries)?)?));
        for e in &entries {
            steps.push_back(put(VECTORS, e.rowid, record(&[Value::from_i64(Location::Block(key).encode())])?));
        }
        part.next += 1;
        part.size += entries.len() as i64;
        part.open = if entries.len() < BLOCK { entries.len() as i64 } else { 0 };
        Ok(())
    }

    /// Write each partition's open block and the bookkeeping of every partition of `model`, in the
    /// state the model gives it: those it trained are live, the slots past them retired.
    fn finish(mut self, model: &Model, steps: &mut VecDeque<Step>) -> Result<()> {
        let mut open: Vec<(i64, Vec<Entry>)> = self.open.drain().filter(|(_, entries)| !entries.is_empty()).collect();
        open.sort_unstable_by_key(|(p, _)| *p);
        for (p, entries) in open {
            self.write(p, model.version(p), entries, steps)?;
        }
        for p in 0..model.centroids.len() as i64 {
            let mut part = self.parts.get(&p).copied().unwrap_or_default();
            part.state = model.state(p);
            steps.push_back(part_step(p, part)?);
        }
        Ok(())
    }
}

/// The partitions trained for `vectors` vectors: [`PARTITIONS_PER_ROOT`] times their square root,
/// none holding under a block of them, so a partition holds about half the bound past which one is
/// split.
#[doc(hidden)]
pub fn trained_partitions(vectors: usize) -> usize {
    ((PARTITIONS_PER_ROOT as f64 * (vectors as f64).sqrt()).round() as usize).min(vectors / BLOCK).max(1)
}

/// A job's entries, sorted by what their check found.
#[derive(Default)]
struct Sorted {
    /// Current.
    live: Vec<Entry>,
    /// To be recoded from the table's vector.
    recode: Vec<i64>,
    /// Every tail entry and block the job read and replaces.
    removed: Vec<Location>,
    /// Entries read from blocks, live or stale.
    from_blocks: i64,
    /// The centroid version of the block a move read.
    version: i64,
    /// Live entries a pack read from the open block, with that block's key.
    kept: Vec<(i64, i64)>,
    /// Stale copies dropped from a block the job rewrites, as rowid and block.
    buried: Vec<(i64, i64)>,
    /// The writes that take those blocks off the copies' dead rows.
    unbury: Vec<Step>,
    /// Live codes of rows with redo rows whose table rows the job found gone or without a vector,
    /// which it leaves out of the rows it rewrites, removing their vectors' rows: a settle codes
    /// such a row afresh from the table.
    killed: Vec<i64>,
    /// The members of a partition being split.
    members: i64,
}

/// Members a split samples for its 2-means.
const SPLIT_SAMPLE: usize = 256;
/// The most entries a pack or move rewrites in one run.
const MOVE_BATCH: usize = 64;
/// The live partitions nearest a partition being split that the split marks moving.
const NEIGHBOURS: usize = 8;
/// The partitions known to be moving that a statement's maintenance surveys beside its own.
const HINTED: usize = 4;
/// The tail entries a survey of one partition counts before it stops.
const SURVEYED_TAIL: usize = 2 * MOVE_BATCH;
/// The vectors at which an index trained for under a quarter of the partitions it holds vectors for
/// is rebuilt, and the rows a statement inserts that make its maintenance check for it.
const BULK_AT: usize = 1024;
/// How long a rebuild announced and not yet claimed stands without its owner renewing it: the steps
/// of the OPTIMIZE INDEX waiting to claim it renew it, so one left unstepped holds other
/// transactions' writes to redo no longer than this.
#[doc(hidden)]
pub const REBUILD_LEASE: std::time::Duration = std::time::Duration::from_secs(1);
/// The most jobs one step of `OPTIMIZE INDEX` does, and the time past which it starts no other,
/// before its transaction commits and the statement gives way.
const STEP_JOBS: usize = 16;
const STEP_TIME: std::time::Duration = std::time::Duration::from_millis(10);
/// The partitions an index is trained to and kept at, per square root of its rows: finer
/// partitions, as the RaBitQ library's IVF index uses, let a query reach its recall scanning less
/// of the index, for a few more probes.
const PARTITIONS_PER_ROOT: usize = 4;
/// The vectors a rebuild reads before coding them together over the cores.
const CODE_BATCH: usize = 4096;
/// The sampled vectors a rebuild trains each partition from, and the most it samples, those for
/// the 4,096 partitions of 2^20 rows.
const TRAIN_PER_PARTITION: usize = 64;
const TRAIN_SAMPLE_MAX: usize = 262_144;

#[cfg(any(test, feature = "test_helper"))]
thread_local! {
    /// The rows maintenance surveys have read on this thread.
    #[doc(hidden)]
    pub static SURVEYED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test_helper"))]
thread_local! {
    /// The query rounds started on this thread.
    #[doc(hidden)]
    pub static QUERY_ROUNDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The point reads made on this thread, and the entries queries on it scored from 7-bit codes.
    #[doc(hidden)]
    pub static POINT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    #[doc(hidden)]
    pub static QUERY_REFINES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The exact 1-bit sums queries on this thread took, and the table rows their reranks read.
    #[doc(hidden)]
    pub static EXACT_SUMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    #[doc(hidden)]
    pub static TABLE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The seeks walks made on this thread, the partitions queries on it probed, and the blocks
    /// they read from pages.
    #[doc(hidden)]
    pub static WALK_SEEKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    #[doc(hidden)]
    pub static PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    #[doc(hidden)]
    pub static BLOCK_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// The products of vectors with f32 centroids taken on this thread.
    static CENTROID_PRODUCTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Count a row a survey read, for the tests' bound on maintenance work.
fn surveyed() {
    #[cfg(any(test, feature = "test_helper"))]
    SURVEYED.with(|count| count.set(count.get() + 1));
}

#[cfg(any(test, feature = "test_helper"))]
thread_local! {
    /// Whether statements on this thread maintain the index, which tests turn off to leave a backlog,
    /// and the most jobs a statement's maintenance on it does, which tests lower to leave work due.
    #[doc(hidden)]
    pub static STATEMENT_UPKEEP: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    #[doc(hidden)]
    pub static STATEMENT_BUDGET: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    /// Whether maintenance on this thread settles redo rows: off, every run passes them over as one
    /// another transaction holds rows of, and the codes its jobs kill are counted.
    #[doc(hidden)]
    pub static SETTLE: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    #[doc(hidden)]
    pub static KILLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The rebuilds done on this thread.
    #[doc(hidden)]
    pub static REBUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The lease of a rebuild announced and not yet claimed, which tests shorten.
    #[doc(hidden)]
    pub static LEASE: std::cell::Cell<std::time::Duration> = const { std::cell::Cell::new(REBUILD_LEASE) };
}

fn rebuild_lease() -> std::time::Duration {
    #[cfg(any(test, feature = "test_helper"))]
    return LEASE.with(|lease| lease.get());
    #[cfg(not(any(test, feature = "test_helper")))]
    REBUILD_LEASE
}

fn settles() -> bool {
    #[cfg(any(test, feature = "test_helper"))]
    return SETTLE.with(|on| on.get());
    #[cfg(not(any(test, feature = "test_helper")))]
    true
}

/// The jobs one step of `OPTIMIZE INDEX` may do, and the instant past which it starts no other once
/// it has done one; tests step by jobs alone.
fn step_bounds() -> (usize, Option<std::time::Instant>) {
    (STEP_JOBS, (!cfg!(any(test, feature = "test_helper"))).then(|| std::time::Instant::now() + STEP_TIME))
}

fn statement_upkeep() -> bool {
    #[cfg(any(test, feature = "test_helper"))]
    return STATEMENT_UPKEEP.with(|on| on.get());
    #[cfg(not(any(test, feature = "test_helper")))]
    UPKEEP.load(Ordering::Relaxed)
}

/// The jobs the maintenance of a statement that wrote `written` rows of the index may do: one for
/// each.
fn statement_budget(written: usize) -> usize {
    #[cfg(any(test, feature = "test_helper"))]
    return written.min(STATEMENT_BUDGET.with(|budget| budget.get()));
    #[cfg(not(any(test, feature = "test_helper")))]
    written
}

/// What a filtered query has given out: the rowids, so a later round gives none out again, and the
/// `limit` nearest rows the query's other terms accepted, the farthest on top.
struct Filter {
    limit: usize,
    round: u32,
    /// Whether the current round probes every live partition, and whether it kept every row of the
    /// index, leaving no later round anything to find.
    probed_all: bool,
    whole: bool,
    /// The distance of the farthest row the current round kept, past which lie the rows of its
    /// partitions it did not keep; infinite when it kept them all.
    reach: f64,
    given: HashSet<i64>,
    accepted: BinaryHeap<Ordered>,
}

impl Filter {
    /// Whether no row still to come can displace one of the `limit` nearest accepted rows: the
    /// round's next row at `next`, or with none left the rows past the round's reach, is no nearer
    /// than the farthest of them. A row an earlier, narrower round accepted can lie past the reach
    /// of the current one.
    fn settled(&self, next: Option<f64>) -> bool {
        self.accepted.len() >= self.limit && self.accepted.peek().is_some_and(|farthest| next.unwrap_or(self.reach) >= farthest.0)
    }
}

/// The patterns that name the rows a query may answer with come before this one.
const AMONG_PATTERNS: i64 = 2;

/// The most ids a query names whose rows it scores one by one from the table, exactly, probing no
/// partition for them. Measured on 171,331 vectors of 768 dimensions: a row scored from the table
/// costs 1.7 microseconds with the table in the page cache and 5.3 with a page cache of 32 MiB,
/// and a probed round among named rows 1.4 milliseconds for the nearest 10, so the two meet near
/// 800 rows and near 270.
const EXACT_ROWS: usize = 256;
/// A process-wide limit for measurement sweeps ([`EXACT_ROWS`]); `usize::MAX` leaves the index's own.
#[doc(hidden)]
pub static EXACT_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
/// The reserve partitions in a row, nearest first, of those holding rows the query may answer
/// with, that add nothing to a round's kept estimates before a round among named rows stops
/// probing. The rows a query names can lie anywhere from evenly through the index to all in a few
/// partitions, so no count of screened rows fits both; the partitions' own yield does.
/// Measured on 171,331 vectors of 768 dimensions in 1,656 partitions, 50 queries, refine 2, recall
/// of the exact answer among every row, a fifth, a twentieth and a hundredth of them spread
/// evenly, a twentieth written in a run, a tenth lying together, and 2,000 in two places:
/// for the nearest 100, at 64 from 0.9908, at 128 from 0.9954, at 256 from 0.9988;
/// for the nearest 10, at 64 from 0.9760, at 128 from 0.9860, at 256 from 0.9940.
const PATIENCE: usize = 128;
/// The fewest admitted rows such a run of partitions must have held between them.
const QUIET_ROWS: usize = 256;
/// A process-wide patience for measurement sweeps ([`PATIENCE`]); zero leaves the index's own.
#[doc(hidden)]
pub static PATIENCE_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

struct Query {
    /// The rows the query may answer with, where a `rowid_among` blob says: a member outside them
    /// costs one test of its rowid, and nothing else of it is read.
    allow: Option<Among>,
    vector: Vec<f32>,
    /// The query as the engine's vector, for the exact rerank.
    asked: Vector<'static>,
    /// The query under the index's rotation, its summed components, and what an entry's slack
    /// is scaled by into the reach of its 1-bit estimate's error bound: the bound's confidence times
    /// the query's length over the root of one less than the rotation's width.
    rotated: Vec<f32>,
    sum: f64,
    spread: f64,
    scan: ScanTable,
    /// The rows the query asks for; the rows the current round asks for, more for each earlier
    /// round of a filtered query; and the 7-bit estimates the round keeps.
    wanted: usize,
    limit: usize,
    keep: usize,
    /// The query's product with each centroid version it has met.
    centres: FxHashMap<(i64, i64), f64>,
    /// The stale copies the probed partitions' dead rows name, as rowid and block.
    dead: FxHashSet<(i64, i64)>,
    /// The rows with redo rows under the query's snapshot: maintenance is to redo their codes, so
    /// any code of theirs is passed over, and each one's vector is read from the table instead.
    pending: Arc<FxHashSet<i64>>,
    /// The `keep` best 7-bit estimates of live entries so far, negated: the top is the bar an
    /// entry's raised 1-bit estimate must reach.
    estimates: BinaryHeap<Ordered>,
    results: BinaryHeap<Ordered>,
    /// The screens of the blocks a held partition's probe screened, and each block's centre and
    /// the end of its screens, kept to be reused from probe to probe.
    screens: Vec<Screen>,
    screened: Vec<(f64, usize)>,
    /// The entries the round has screened, and how many an unfiltered round screens before it stops
    /// probing: `cover` times the rows it asks for. The partitions past its first `nprobes`, nearest
    /// first, wait in `reserve` until the probed ones hold too few.
    scanned: std::cell::Cell<usize>,
    /// The screened entries among the rows the query may answer with.
    admitted: std::cell::Cell<usize>,
    /// The estimates the round has kept; the rows it had admitted and the estimates it had kept at
    /// its last reserve probe; and the reserve probes in a row since that admitted rows and kept
    /// none of them, with the rows it had admitted when they began: a round among named rows stops
    /// at [`PATIENCE`] of them that admitted [`Query::quiet_rows`] between them.
    entered: usize,
    before: (usize, usize),
    quiet: (usize, usize),
    /// Whether the round left no row it may answer with unread, having probed its whole reserve
    /// or met every row it names.
    exhausted: bool,
    cover: usize,
    reserve: VecDeque<i64>,
    /// The partitions the round probed before its reserve, and the live ones, from which the first
    /// covering probe estimates the index's rows; `cover` is set then, zero until.
    first_probes: usize,
    live_partitions: usize,
}

impl Query {
    /// The admitted rows a run of partitions that kept nothing must have held before the round
    /// stops on it: where the rows named lie thin, a partition holds too few to say much.
    fn quiet_rows(&self) -> usize {
        QUIET_ROWS.max(self.keep.saturating_mul(2))
    }

    fn bar(&self) -> f64 {
        match self.estimates.peek() {
            Some(worst) if self.estimates.len() >= self.keep => -worst.0,
            _ => f64::NEG_INFINITY,
        }
    }

    /// The bound a block's members are tested against, for a block whose centroid's product with
    /// the query is `centre`, at the bar as it stands.
    fn bound(&self, centre: f64) -> Bound {
        Bound { centre, step: self.scan.step, base: self.scan.base, error: self.scan.error, sum: self.sum, spread: self.spread, bar: self.bar() }
    }

    fn centre(&mut self, model: &Model, partition: i64, version: i64) -> Result<f64> {
        if let Some(c) = self.centres.get(&(partition, version)) {
            return Ok(*c);
        }
        let c = model.centroid(partition, version)?.map_or(0.0, |c| dot(&self.vector, c));
        self.centres.insert((partition, version), c);
        Ok(c)
    }
}

pub struct IvfRqCursor {
    configuration: IndexMethodConfiguration,
    nprobes: usize,
    refine: usize,
    /// Whether a query reranks its best estimates exactly from the table's vectors; without, it
    /// answers with the estimates and their estimated distances, reading no table row.
    rerank: bool,
    /// The anisotropic threshold T in hundredths: the weight on an error along the vector is
    /// `(D - 1) T^2 / (1 - T^2)` times the weight across it. Zero assigns by plain distance.
    anisotropy: usize,
    schema: BackingSchema,
    stores: Vec<Box<dyn CursorTrait>>,
    main: Option<Box<dyn CursorTrait>>,
    pending: VecDeque<BackingStoreOp>,
    model: Arc<Model>,
    shared: Shared,
    rotation: Option<Rotation>,
    loaded: bool,
    load: Load,
    change: Change,
    search: Search,
    query: Option<Query>,
    /// A filtered query's state; none for a query no other term filters.
    filter: Option<Filter>,
    answer: VecDeque<(i64, f64)>,
    upkeep: Upkeep,
    run: Option<Run>,
    /// The partitions this statement wrote, and the rows it wrote, for its maintenance.
    touched: BTreeSet<i64>,
    written: usize,
    inserted: usize,
    /// The rows the CREATE INDEX statement creating the index has inserted: past the first
    /// [`BULK_AT`] they are only recorded, for the statement's rebuild to code.
    building: Option<Vec<i64>>,
    /// Whether the cursor runs under MVCC, where a concurrent writer can code against a model older
    /// than the one its snapshot holds.
    concurrent: bool,
    /// Under MVCC, the begin timestamp of the cursor's transaction, which the redo rows it writes
    /// record, so its own maintenance, whose settle of them could only meet what they met, passes
    /// over them; zero under WAL, where its own maintenance settles them.
    writer: i64,
    /// The model before a job that changes it, until the job is written.
    saved: Option<Arc<Model>>,
    /// The partitions the job being planned changes, to survey again once it is written.
    dirty: Vec<i64>,
    /// The slot the split chosen opens, claimed with its other rows.
    opening: std::cell::Cell<Option<i64>>,
    /// Whether the statement is a step of OPTIMIZE INDEX, which announces a rebuild it cannot claim,
    /// and whether its rebuild so waits for the writes before it to end.
    stepped: bool,
    draining: std::cell::Cell<bool>,
    /// The marks on the partition of the job being planned, which its writes remove.
    marks: Vec<i64>,
    /// How this statement's queries use and hold partitions' rows across snapshots, none where they
    /// don't; the partitions its writes entered in [`Writes`] for its transaction; and whether its
    /// statement is entered there as writing the index.
    sharing: Option<Sharing>,
    recorded: HashSet<(i64, bool)>,
    /// The partitions whose part of the model this statement's writes entered as changed.
    recorded_models: HashSet<i64>,
    writing: bool,
    /// The maintenance jobs this cursor has done.
    jobs: usize,
    /// The rowids the settle being written settles, and the rowids with redo rows the last run
    /// left unsettled.
    settling: Vec<i64>,
    redo_left: usize,
}

impl IvfRqCursor {
    fn new(configuration: IndexMethodConfiguration, shared: Shared) -> Self {
        let schema = backing_schema(&configuration);
        let parameter = |name: &str, default: usize| match configuration.parameters.get(name) {
            Some(Value::Numeric(Numeric::Integer(n))) if *n >= 0 => *n as usize,
            _ => default,
        };
        Self {
            nprobes: parameter("nprobes", 16).max(1),
            refine: parameter("refine", 4).max(1),
            rerank: parameter("rerank", 1) != 0,
            anisotropy: parameter("anisotropy", 0).min(99),
            configuration,
            schema,
            stores: Vec::new(),
            main: None,
            pending: VecDeque::new(),
            model: Arc::new(Model::default()),
            shared,
            rotation: None,
            loaded: false,
            load: Load::Check,
            change: Change::Idle,
            search: Search::Init,
            query: None,
            filter: None,
            answer: VecDeque::new(),
            upkeep: Upkeep::Idle,
            run: None,
            touched: BTreeSet::new(),
            written: 0,
            inserted: 0,
            building: None,
            concurrent: false,
            writer: 0,
            saved: None,
            dirty: Vec::new(),
            opening: std::cell::Cell::new(None),
            stepped: false,
            draining: std::cell::Cell::new(false),
            marks: Vec::new(),
            sharing: None,
            recorded: HashSet::new(),
            recorded_models: HashSet::new(),
            writing: false,
            jobs: 0,
            settling: Vec::new(),
            redo_left: 0,
        }
    }

    fn note_snapshot(&mut self, context: &IndexMethodContext) {
        (self.concurrent, self.writer) = match context.snapshot() {
            IndexMethodSnapshotIdentity::Mvcc { begin_timestamp, .. } => (true, i64::try_from(begin_timestamp).unwrap_or(0)),
            _ => (false, 0),
        };
    }

    fn drive_pending(&mut self) -> IOResultOr<()> {
        while let Some(op) = self.pending.front_mut() {
            match op.step()? {
                IOResult::Done(()) => {
                    self.pending.pop_front();
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }
        Ok(IOResult::Done(()))
    }

    fn open_stores(&mut self, context: &IndexMethodContext) -> Result<()> {
        if self.stores.is_empty() {
            for table in &self.schema.tables {
                let mut cursor = context.open_table_cursor(&table.table_name())?;
                // A write over a row another transaction wrote unseen would lose at commit, failing
                // the whole transaction; refused at the write, a job is undone and a writer's change
                // left to maintenance.
                cursor.refuse_unseen_writes();
                self.stores.push(cursor);
            }
        }
        if self.main.is_none() {
            self.main = Some(context.open_table_cursor(&self.configuration.table_name)?);
        }
        Ok(())
    }

    fn rotation(&mut self, dims: usize) -> Rotation {
        if self.rotation.as_ref().is_none_or(|r| r.padded != Rotation::padded(dims)) {
            self.rotation = Some(Rotation::new(dims));
        }
        self.rotation.clone().expect("rotation built")
    }

    /// The anisotropy weight for vectors of `dims` dimensions.
    fn eta(&self, dims: usize) -> f32 {
        let hundredths = match ANISOTROPY_OVERRIDE.load(Ordering::Relaxed) {
            0 => self.anisotropy,
            100.. => 0,
            n => n,
        };
        if hundredths == 0 {
            return 0.0;
        }
        let t = hundredths as f32 / 100.0;
        (dims as f32 - 1.0) * t * t / (1.0 - t * t)
    }

    /// Hold the model for the index's other cursors, as read under this cursor's snapshot: one read
    /// under a later snapshot replaces one read under an earlier. A WAL writer's model is not held,
    /// as rows it reads are not: its snapshot counts the frames it has written, which a rollback
    /// hands to later commits. Where writers are not recorded, the model is held with no snapshot,
    /// and every cursor checks it against the whole directory.
    fn publish(&self) {
        let at = match &self.sharing {
            Some(sharing) if sharing.holds => sharing.snapshot,
            Some(_) => return,
            None => None,
        };
        let mut shared = self.shared.lock().expect("index state");
        let later = match (&shared.model, at) {
            (Some((Some(held), _)), Some(at)) => at >= *held,
            _ => true,
        };
        if later {
            shared.model = Some((at, self.model.clone()));
        }
    }

    /// The size past which a partition is split.
    fn split_bound(&self) -> i64 {
        split_bound(self.model.live())
    }

    /// Read the model as this cursor's snapshot holds it ([`Load`]).
    fn load(&mut self) -> IOResultOr<()> {
        if self.loaded {
            return Ok(IOResult::Done(()));
        }
        loop {
            match std::mem::replace(&mut self.load, Load::Check) {
                Load::Check => {
                    let held = self.shared.lock().expect("index state").model.clone();
                    let Some((at, model)) = held else {
                        self.model = Arc::new(Model::default());
                        self.load = Load::Directory { walk: Walk::Seek, seen: HashSet::new(), changed: Vec::new() };
                        continue;
                    };
                    self.model = model;
                    let shared = self.sharing.as_ref().and_then(|sharing| sharing.snapshot.map(|snapshot| (sharing, snapshot)));
                    let doubt = match (at, shared) {
                        (Some(at), Some((sharing, snapshot))) => sharing.writes.lock().expect("index writes").doubt(at, snapshot, || sharing.clock.now()),
                        _ => None,
                    };
                    self.load = match doubt {
                        Some(doubt) if doubt.is_empty() => {
                            self.loaded = true;
                            return Ok(IOResult::Done(()));
                        }
                        Some(doubt) => Load::Doubt { doubt, at: 0, get: Get::Seek, changed: Vec::new() },
                        None => Load::Directory { walk: Walk::Seek, seen: HashSet::new(), changed: Vec::new() },
                    };
                }
                Load::Doubt { doubt, at, mut get, mut changed } => {
                    let Some(&partition) = doubt.get(at) else {
                        self.load = Load::Centroids { changed, at: 0, walk: Walk::Seek, rows: Vec::new() };
                        continue;
                    };
                    let found = match get_row(&mut self.stores[CENTROIDS], directory_key(partition)?, &mut get)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.load = Load::Doubt { doubt, at, get, changed };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let directory = found.as_ref().map(Directory::parse).transpose()?;
                    if directory.map_or(0, |d| d.tag) != self.model.tag(partition) {
                        changed.push((partition, directory));
                    }
                    self.load = Load::Doubt { doubt, at: at + 1, get: Get::Seek, changed };
                }
                Load::Directory { mut walk, mut seen, mut changed } => {
                    let row = match walk_row(&mut self.stores[CENTROIDS], i64::MIN, LEGACY_GENERATION, &mut walk)? {
                        IOResult::Done(row) => row,
                        IOResult::IO(io) => {
                            self.load = Load::Directory { walk, seen, changed };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let Some((key, found)) = row else {
                        changed.extend((0..self.model.tags.len() as i64).filter(|p| self.model.tag(*p) != 0 && !seen.contains(p)).map(|p| (p, None)));
                        self.load = match seen.is_empty() {
                            true => Load::Legacy { get: Get::Seek, changed },
                            false => Load::Centroids { changed, at: 0, walk: Walk::Seek, rows: Vec::new() },
                        };
                        continue;
                    };
                    let (partition, directory) = (-2 - key, Directory::parse(&found)?);
                    seen.insert(partition);
                    if directory.tag != self.model.tag(partition) {
                        changed.push((partition, Some(directory)));
                    }
                    self.load = Load::Directory { walk, seen, changed };
                }
                Load::Legacy { mut get, changed } => {
                    let found = match get_row(&mut self.stores[CENTROIDS], LEGACY_GENERATION, &mut get)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.load = Load::Legacy { get, changed };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    if found.is_some() {
                        let name = &self.configuration.index_name;
                        return Err(LimboError::InvalidArgument(format!("ivf_rq index {name} was built in an earlier format of its model; rebuild it with `REINDEX {name}`")).into());
                    }
                    self.load = Load::Centroids { changed, at: 0, walk: Walk::Seek, rows: Vec::new() };
                }
                Load::Centroids { changed, at, mut walk, mut rows } => {
                    let Some(&(partition, directory)) = changed.get(at) else {
                        if let Some(dims) = self.model.centroids.first().map(Vec::len) {
                            let eta = self.eta(dims);
                            Arc::make_mut(&mut self.model).eta = eta;
                        }
                        self.loaded = true;
                        self.publish();
                        return Ok(IOResult::Done(()));
                    };
                    if directory.is_some() {
                        let row = match walk_row(&mut self.stores[CENTROIDS], centroid_key(partition, 0)?, (partition + 1) << VERSION_BITS, &mut walk)? {
                            IOResult::Done(row) => row,
                            IOResult::IO(io) => {
                                self.load = Load::Centroids { changed, at, walk, rows };
                                return Ok(IOResult::IO(io));
                            }
                        };
                        if let Some((key, found)) = row {
                            rows.push((key & ((1 << VERSION_BITS) - 1), dense(Some(bytes_at(&found, 0)?))?));
                            self.load = Load::Centroids { changed, at, walk, rows };
                            continue;
                        }
                    }
                    Arc::make_mut(&mut self.model).set(partition as usize, directory, std::mem::take(&mut rows))?;
                    self.load = Load::Centroids { changed, at: at + 1, walk: Walk::Seek, rows };
                }
            }
        }
    }

    /// Drive the write in progress to its end.
    fn drive_change(&mut self) -> IOResultOr<()> {
        loop {
            match std::mem::replace(&mut self.change, Change::Idle) {
                Change::Idle => return Ok(IOResult::Done(())),
                Change::Pending { rowid, mut walk, mut last, then } => {
                    let (start, end) = redo_rows(rowid)?;
                    match walk_key(&mut self.stores[REDO], start, end, &mut walk)? {
                        IOResult::IO(io) => {
                            self.change = Change::Pending { rowid, walk, last, then };
                            return Ok(IOResult::IO(io));
                        }
                        IOResult::Done(Some(key)) => {
                            last = Some(key - start);
                            self.change = Change::Pending { rowid, walk, last, then };
                        }
                        IOResult::Done(None) => {
                            self.change = match last {
                                Some(sequence) => Change::Redo(redo_step(rowid, sequence + 1, self.writer)?),
                                None => *then,
                            };
                        }
                    }
                }
                Change::Remove { rowid, mut get } => {
                    let found = match get_row(&mut self.stores[VECTORS], rowid, &mut get)? {
                        IOResult::Done(found) => found.ok_or_else(|| error("deleted vector has no row"))?,
                        IOResult::IO(io) => {
                            self.change = Change::Remove { rowid, get };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    self.change = match Location::decode(integer(&found, 0)?) {
                        Location::Tail(key) => {
                            self.touched.insert(partition_of(key));
                            Change::Apply { rowid, steps: VecDeque::from([remove(PARTITIONS, key), remove(VECTORS, rowid)]), undo: Vec::new() }
                        }
                        Location::Block(block) => {
                            self.touched.insert(partition_of(block));
                            Change::Bury { rowid, block, get: Get::Seek }
                        }
                    };
                }
                Change::Bury { rowid, block, mut get } => {
                    let key = dead_key(block, rowid)?;
                    let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.change = Change::Bury { rowid, block, get };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let mut blocks = match &found {
                        Some(r) => dead_blocks(bytes_at(r, 0)?)?,
                        None => Vec::new(),
                    };
                    blocks.push(block);
                    self.change = Change::Apply { rowid, steps: VecDeque::from([put(PARTITIONS, key, dead_record(&blocks)?), remove(VECTORS, rowid)]), undo: Vec::new() };
                }
                Change::Apply { rowid, mut steps, mut undo } => {
                    let Some(step) = steps.front_mut() else {
                        return Ok(IOResult::Done(()));
                    };
                    // Beside another connection's rebuild, which writes every row of the index, the
                    // write is maintenance's to redo, as one that meets a job is.
                    if !self.record_write(step) {
                        REDONE.fetch_add(1, Ordering::Relaxed);
                        self.change = Change::Revert { rowid, undo };
                        continue;
                    }
                    match apply_step(&mut self.stores, step, Some(&mut undo)) {
                        Ok(IOResult::Done(())) => {
                            steps.pop_front();
                            self.change = Change::Apply { rowid, steps, undo };
                        }
                        Ok(IOResult::IO(io)) => {
                            self.change = Change::Apply { rowid, steps, undo };
                            return Ok(IOResult::IO(io));
                        }
                        // Maintenance changed a row the write needs after the snapshot, or is
                        // changing it: the write is maintenance's to redo from the table.
                        Err(e) if conflicted(&e) => {
                            REDONE.fetch_add(1, Ordering::Relaxed);
                            self.change = Change::Revert { rowid, undo };
                        }
                        Err(e) => return Err(e),
                    }
                }
                Change::Revert { rowid, mut undo } => {
                    let Some(step) = undo.last_mut() else {
                        self.change = Change::Redo(redo_step(rowid, 0, self.writer)?);
                        continue;
                    };
                    self.record(step, false);
                    match apply_step(&mut self.stores, step, None)? {
                        IOResult::Done(()) => {
                            undo.pop();
                            self.change = Change::Revert { rowid, undo };
                        }
                        IOResult::IO(io) => {
                            self.change = Change::Revert { rowid, undo };
                            return Ok(IOResult::IO(io));
                        }
                    }
                }
                Change::Redo(mut step) => {
                    self.record(&step, false);
                    if let IOResult::IO(io) = apply_step(&mut self.stores, &mut step, None)? {
                        self.change = Change::Redo(step);
                        return Ok(IOResult::IO(io));
                    }
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Set up how this statement records its writes and its queries use and hold partitions' rows
    /// across snapshots: not in an attached database, nor where other processes write the
    /// database, whose commits run no hook here.
    fn share(&mut self, context: &IndexMethodContext) -> Result<()> {
        self.sharing = None;
        self.recorded.clear();
        self.recorded_models.clear();
        self.writing = false;
        if context.database().id != crate::MAIN_DB_ID {
            return Ok(());
        }
        let connection = context.connection()?;
        if connection.db.opts.enable_multiprocess_wal {
            return Ok(());
        }
        let (clock, holds) = match context.snapshot() {
            IndexMethodSnapshotIdentity::Mvcc { .. } => match connection.mv_store_for_db(crate::MAIN_DB_ID) {
                Some(store) => (Clock::Mvcc(store), true),
                None => return Ok(()),
            },
            IndexMethodSnapshotIdentity::Wal { .. } => match connection.get_pager_from_database_index(&crate::MAIN_DB_ID)?.wal.clone() {
                Some(wal) => (Clock::Wal(wal), context.transaction_mode() == IndexMethodTransactionMode::Read),
                None => return Ok(()),
            },
        };
        let writes = self.writes(context.database().incarnation, &clock);
        let snapshot = position(context.snapshot());
        self.sharing = Some(Sharing { writes, clock, connection: std::sync::Arc::downgrade(&connection), snapshot, holds: holds && snapshot.is_some() });
        Ok(())
    }

    /// The index's [`Writes`], found by its database's incarnation and its name, and kept with the
    /// attachment's state.
    fn writes(&self, incarnation: u64, clock: &Clock) -> SharedWrites {
        let mut shared = self.shared.lock().expect("index state");
        if let Some((at, writes)) = &shared.writes {
            if *at == incarnation {
                return writes.clone();
            }
        }
        let mut registry = WRITES.lock().expect("index writes");
        registry.retain(|_, writes| writes.strong_count() > 0);
        let key = (incarnation, self.configuration.index_name.clone());
        let writes = match registry.get(&key).and_then(std::sync::Weak::upgrade) {
            Some(writes) => writes,
            None => {
                let floor = FLOORS.lock().expect("index floors").remove(&key).unwrap_or_else(|| clock.now());
                let writes = std::sync::Arc::new(std::sync::Mutex::new(Writes { key: key.clone(), open: HashMap::new(), changed: HashMap::new(), jobs_changed: HashMap::new(), models: HashMap::new(), models_by_change: BTreeSet::new(), floor, rebuild: None }));
                registry.insert(key, std::sync::Arc::downgrade(&writes));
                writes
            }
        };
        shared.writes = Some((incarnation, writes.clone()));
        writes
    }

    /// Enter, before a step on the partitions table reaches a page, that this cursor's transaction
    /// writes the partition the step changes, and whether a maintenance job does; before one on
    /// the centroids table does, that it changes the partition's part of the model.
    fn record(&mut self, step: &Step, job: bool) {
        self.enter(step, job, false);
    }

    /// [`Self::record`] for a write of a table row's rows of the index, refused, recording nothing,
    /// while another connection's rebuild holds writes to redo ([`Writes::rebuild_elsewhere`]).
    fn record_write(&mut self, step: &Step) -> bool {
        self.enter(step, false, true)
    }

    /// [`Self::record`], refusing a `write` beside another connection's rebuild in the lock a
    /// rebuild is claimed in: whether the step may be written.
    fn enter(&mut self, step: &Step, job: bool, write: bool) -> bool {
        let (Step::Put { store, rowid, .. } | Step::Remove { store, rowid, .. }) = step;
        let (partition, model) = match *store {
            PARTITIONS => (partition_of(*rowid), false),
            CENTROIDS if *rowid < LEGACY_GENERATION => (-2 - *rowid, true),
            CENTROIDS => (*rowid >> VERSION_BITS, true),
            REDO => (REDO_ROWS, false),
            _ => return true,
        };
        let recorded = match model {
            true => self.recorded_models.contains(&partition),
            false => self.recorded.contains(&(partition, job)),
        };
        if recorded {
            return true;
        }
        let Some(sharing) = &self.sharing else {
            return true;
        };
        let mut writes = sharing.writes.lock().expect("index writes");
        if write && writes.rebuild_elsewhere(sharing.key()) {
            return false;
        }
        let writer = writes.open.entry(sharing.key()).or_insert_with(|| Writer::new(sharing.connection.clone()));
        if !self.writing {
            writer.statements += 1;
            self.writing = true;
        }
        match model {
            true => {
                writer.models.insert(partition);
            }
            false => {
                writer.partitions.insert(partition);
                if job {
                    writer.jobs.insert(partition);
                }
            }
        }
        drop(writes);
        match model {
            true => self.recorded_models.insert(partition),
            false => self.recorded.insert((partition, job)),
        };
        true
    }

    /// Enter, before the index's tables are dropped, that this cursor's transaction changes every
    /// partition of it.
    fn record_whole(&mut self) {
        let Some(sharing) = &self.sharing else {
            return;
        };
        let mut writes = sharing.writes.lock().expect("index writes");
        let writer = writes.open.entry(sharing.key()).or_insert_with(|| Writer::new(sharing.connection.clone()));
        if !self.writing {
            writer.statements += 1;
            self.writing = true;
        }
        writer.whole = true;
    }

    /// This cursor's statement staged its writes, or undid them: it no longer writes the index. A
    /// transaction none of whose statements staged a write to it, and none still writing it, has
    /// nothing to commit there, and comes off the open writers.
    fn finish_statement(&mut self, staged: bool) {
        self.recorded.clear();
        self.recorded_models.clear();
        if !std::mem::take(&mut self.writing) {
            return;
        }
        let Some(sharing) = &self.sharing else {
            return;
        };
        let key = sharing.key();
        let mut writes = sharing.writes.lock().expect("index writes");
        if let Some(writer) = writes.open.get_mut(&key) {
            writer.statements = writer.statements.saturating_sub(1);
            writer.staged |= staged;
            if writer.statements == 0 && !writer.staged {
                writes.open.remove(&key);
            }
        }
    }

    /// This cursor's transaction has ended: the partitions it wrote are raised to the commit
    /// position now, past its commit, and it comes off the open writers. A rolled-back one is
    /// raised as well, as a rollback can follow a commit made durable before its statement was
    /// dropped.
    fn end_transaction(&mut self) {
        self.recorded.clear();
        self.recorded_models.clear();
        self.writing = false;
        let Some(sharing) = &self.sharing else {
            return;
        };
        let mut writes = sharing.writes.lock().expect("index writes");
        if let Some(writer) = writes.open.remove(&sharing.key()) {
            writes.raise(writer, sharing.clock.now());
        }
    }

    /// The writes that give a vector its code at the end of its nearest partition's tail, and that
    /// partition.
    fn tail_steps(&mut self, rowid: i64, vector: &[f32]) -> Result<(i64, [Step; 2])> {
        let rotation = self.rotation(vector.len());
        tail_writes(self.model.encode(&rotation, rowid, vector))
    }
}

/// The writes that put a coded entry, its partition and centroid version beside it, at the end of
/// that partition's tail, and the partition.
fn tail_writes((partition, version, entry): (i64, i64, Entry)) -> Result<(i64, [Step; 2])> {
    let key = tail_key(partition, entry.rowid)?;
    Ok((
        partition,
        [
            put(PARTITIONS, key, codes_record(version, &pack(std::slice::from_ref(&entry))?)?),
            put(VECTORS, entry.rowid, record(&[Value::from_i64(Location::Tail(key).encode())])?),
        ],
    ))
}

/// Count what a survey's walk found at `key`, a row of `kind` that is not a block, which the walk
/// has left `cursor` holding.
fn surveyed_row(survey: &mut Survey, cursor: &mut Box<dyn CursorTrait>, key: i64, kind: i64) -> Result<()> {
    let partition = partition_of(key);
    match kind {
        PART_ROW if is_mark(key) => survey.marks.entry(partition).or_default().push(key),
        PART_ROW => {
            survey.parts.insert(partition, Part::parse(held_record(cursor)?)?);
        }
        DEAD_ROW => {
            for block in dead_blocks(bytes_at(held_record(cursor)?, 0)?)? {
                *survey.stale.entry(block).or_default() += 1;
            }
        }
        _ => *survey.tails.entry(partition).or_default() += 1,
    }
    Ok(())
}

/// Adds the time since its start to a counter when dropped, while [`MEASURE`] is on.
struct Timer<'a>(&'a AtomicUsize, Option<std::time::Instant>);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        if let Some(started) = self.1 {
            self.0.fetch_add(started.elapsed().as_nanos() as usize, Ordering::Relaxed);
        }
    }
}

fn timer(counter: &AtomicUsize) -> Timer<'_> {
    Timer(counter, MEASURE.load(Ordering::Relaxed).then(std::time::Instant::now))
}

/// Count `n` on a measurement counter, while [`MEASURE`] is on.
fn tally(counter: &AtomicUsize, n: usize) {
    if MEASURE.load(Ordering::Relaxed) {
        counter.fetch_add(n, Ordering::Relaxed);
    }
}

impl IndexMethodCursor for IvfRqCursor {
    fn create(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending.is_empty() {
            self.pending.push_back(context.create_backing_schema(&self.schema)?);
        }
        let created = self.drive_pending()?;
        // The statement goes on to insert the table's rows. A statement that does not maintain
        // the index writes them all.
        if matches!(created, IOResult::Done(())) && statement_upkeep() {
            self.building = Some(Vec::new());
        }
        Ok(created)
    }

    fn destroy(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.pending.is_empty() {
            // Nothing read of the tables outlives them: past this transaction, which drops them or
            // makes them again, every cursor reads the index afresh.
            self.share(context)?;
            self.record_whole();
            self.shared.lock().expect("index state").model = None;
            self.pending.push_back(context.drop_backing_schema(&self.schema)?);
        }
        self.drive_pending()
    }

    fn open_read(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let _timer = timer(&OPEN_NANOS);
        self.note_snapshot(context);
        self.open_stores(context)?;
        self.share(context)?;
        self.load()
    }

    fn open_write(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        self.note_snapshot(context);
        self.open_stores(context)?;
        self.share(context)?;
        self.load()
    }

    fn close(&mut self, _context: &IndexMethodContext) {
        self.stores.clear();
        self.main = None;
    }

    fn insert(&mut self, values: &[Register]) -> IOResultOr<()> {
        if matches!(self.change, Change::Idle) {
            let rowid = values[1].get_value().as_int().ok_or_else(|| error("rowid must be an integer"))?;
            if let Some(rowids) = self.building.as_mut() {
                rowids.push(rowid);
                // The statement's rebuild codes this row, and the rows before it, into blocks.
                if rowids.len() >= BULK_AT {
                    return Ok(IOResult::Done(()));
                }
            }
            let vector = dense(values[0].get_value().to_blob())?;
            let encoding = timer(&ENCODE_NANOS);
            let (partition, steps) = self.tail_steps(rowid, &vector)?;
            drop(encoding);
            tally(&INSERTS, 1);
            self.touched.insert(partition);
            self.written += 1;
            self.inserted += 1;
            self.change = Change::Pending { rowid, walk: Walk::Seek, last: None, then: Box::new(Change::Apply { rowid, steps: steps.into(), undo: Vec::new() }) };
        }
        let _timer = timer(&CHANGE_NANOS);
        self.drive_change()
    }

    fn delete(&mut self, values: &[Register]) -> IOResultOr<()> {
        if matches!(self.change, Change::Idle) {
            let vector = dense(values[0].get_value().to_blob())?;
            self.rotation(vector.len());
            let rowid = values[1].get_value().as_int().ok_or_else(|| error("rowid must be an integer"))?;
            self.written += 1;
            self.change = Change::Pending { rowid, walk: Walk::Seek, last: None, then: Box::new(Change::Remove { rowid, get: Get::Seek }) };
        }
        self.drive_change()
    }

    fn query_start(&mut self, values: &[Register]) -> IOResultOr<bool> {
        if matches!(self.search, Search::Init) {
            let _timer = timer(&INIT_NANOS);
            // A negative LIMIT asks for every row.
            let among = values[0].get_value().as_int().is_some_and(|pattern| pattern < AMONG_PATTERNS);
            let allow = match among.then(|| values[2].get_value().as_ref()) {
                // No row is among NULL.
                Some(ValueRef::Null) => {
                    self.answer.clear();
                    return Ok(IOResult::Done(false));
                }
                // A blob that leaves no row out filters nothing.
                Some(ValueRef::Blob(blob)) => Some(Among::new(blob)?).filter(|among| !among.every()),
                Some(_) => return Err(error("rowid_among: the rows must be a blob")),
                None => None,
            };
            // The captured values after the vector: the rowids where the query names them, then the limit.
            let after = 2 + usize::from(among);
            let limit = values[after].get_value().as_int().ok_or_else(|| error("limit must be an integer"))?;
            let limit = usize::try_from(limit).unwrap_or(usize::MAX);
            if limit == 0 || allow.as_ref().and_then(Among::named).is_some_and(|rows| rows.is_empty()) {
                self.answer.clear();
                return Ok(IOResult::Done(false));
            }
            let vector = dense(values[1].get_value().to_blob())?;
            // The planner passes a filtered query one more value, 1, after the captured ones.
            let filtered = values.get(after + 1).and_then(|v| v.get_value().as_int()) == Some(1);
            let rotation = self.rotation(vector.len());
            let rotated = rotation.apply(&vector);
            let sum = rotated.iter().map(|x| *x as f64).sum();
            let length = rotated.iter().map(|x| (*x as f64) * (*x as f64)).sum::<f64>().sqrt();
            let spread = EPSILON * length / ((rotated.len() - 1) as f64).sqrt();
            let scan = ScanTable::new(&rotated);
            let asked = Vector::from_slice_owned(values[1].get_value().to_blob().ok_or_else(|| error("query is not a vector"))?)?;
            self.query = Some(Query {
                allow,
                vector,
                asked,
                rotated,
                sum,
                spread,
                scan,
                wanted: limit,
                limit,
                keep: limit,
                centres: FxHashMap::default(),
                dead: FxHashSet::default(),
                pending: Arc::default(),
                estimates: BinaryHeap::new(),
                results: BinaryHeap::new(),
                screens: Vec::new(),
                screened: Vec::new(),
                scanned: std::cell::Cell::new(0),
                admitted: std::cell::Cell::new(0),
                entered: 0,
                before: (0, 0),
                quiet: (0, 0),
                exhausted: false,
                cover: 0,
                reserve: VecDeque::new(),
                first_probes: 0,
                live_partitions: 0,
            });
            self.filter = filtered.then(|| Filter { limit, round: 0, probed_all: false, whole: false, reach: f64::INFINITY, given: HashSet::new(), accepted: BinaryHeap::new() });
            self.search = match self.held_redo() {
                Some(pending) => {
                    self.query.as_mut().ok_or_else(|| error("query state absent"))?.pending = pending;
                    self.round()?
                }
                None => Search::Pending { walk: Walk::Seek, rows: FxHashSet::default() },
            };
        }
        self.search()
    }

    fn query_next(&mut self) -> IOResultOr<bool> {
        // A round a filtered query started in an earlier call is waiting on I/O.
        if !matches!(self.search, Search::Init) {
            return self.search();
        }
        let given = self.answer.pop_front();
        let Some(filter) = self.filter.as_mut() else {
            return Ok(IOResult::Done(!self.answer.is_empty()));
        };
        if let Some((rowid, _)) = given {
            filter.given.insert(rowid);
        }
        if filter.settled(self.answer.front().map(|(_, distance)| *distance)) {
            self.answer.clear();
            return Ok(IOResult::Done(false));
        }
        if self.answer.is_empty() && !filter.whole {
            filter.round += 1;
            self.search = self.round()?;
            return self.search();
        }
        Ok(IOResult::Done(!self.answer.is_empty()))
    }

    fn query_accept(&mut self) -> Result<()> {
        let Some(filter) = self.filter.as_mut() else {
            return Err(*error("a row was accepted for a query no other term filters"));
        };
        let &(rowid, distance) = self.answer.front().ok_or_else(|| error("no current row"))?;
        filter.accepted.push(Ordered(distance, rowid));
        if filter.accepted.len() > filter.limit {
            filter.accepted.pop();
        }
        Ok(())
    }

    /// A filtered query's cost in the planner's units, a page read being one. It gives out about
    /// `limit / selectivity` rows before `limit` are accepted, in rounds of four times the rows and
    /// partitions of the last, and each round reads its partitions' blocks and fetches `refine`
    /// vectors for each row it asks for. The index is taken to hold the partitions a rebuild
    /// trains for the table's rows, as maintenance keeps it.
    fn estimate_cost(&self, context: &IndexMethodCostContext<'_>) -> Option<IndexMethodCostEstimate> {
        let selectivity = context.filter_selectivity?;
        let rows = context.base_table_rows.max(1.0);
        let partitions = trained_partitions(rows as usize) as f64;
        let limit = context.arguments.get(1 + usize::from((context.pattern_idx as i64) < AMONG_PATTERNS)).and_then(literal_rows).unwrap_or(ASSUMED_LIMIT).clamp(1.0, rows);
        let wanted = (limit / selectivity.max(1.0 / rows)).min(rows);
        let (mut asked, mut probes, mut cost) = (limit, self.nprobes as f64, 0.0);
        loop {
            let probed = probes.min(partitions);
            cost += probed * (rows / partitions) / CODES_PER_PAGE + self.refine as f64 * asked.min(rows) * FETCH_PAGES;
            if asked >= wanted || probed >= partitions && asked >= rows {
                break;
            }
            asked *= 4.0;
            probes *= 4.0;
        }
        Some(IndexMethodCostEstimate { estimated_cost: cost, estimated_rows: wanted.ceil() as u64 })
    }

    fn query_column(&mut self, _: usize) -> IOResultOr<Value> {
        let (_, distance) = self.answer.front().ok_or_else(|| error("no current row"))?;
        Ok(IOResult::Done(Value::from_f64(*distance)))
    }

    fn query_rowid(&mut self) -> IOResultOr<Option<i64>> {
        let (rowid, _) = self.answer.front().ok_or_else(|| error("no current row"))?;
        Ok(IOResult::Done(Some(*rowid)))
    }

    /// `OPTIMIZE INDEX`: survey every partition and do every job there is, until none is left.
    fn optimize(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if self.run.is_none() {
            self.run = Some(Run { budget: usize::MAX, survey: Survey::default(), all: true, first: Vec::new(), build: None, until: None, redo: RedoScan::default() });
        }
        self.maintain(context)
    }

    /// A step of `OPTIMIZE INDEX`. The first surveys every partition and does no job, leaving
    /// the partitions it finds work due in to the later steps. Each later one surveys up to
    /// [`STEP_JOBS`] of the partitions known to be moving and as many of those runs left work due
    /// in, these from where the last step stopped, passing over those another transaction holds or
    /// committed past this step's snapshot, and does up to [`STEP_JOBS`] jobs among them, starting
    /// none past [`STEP_TIME`] once it has done one. While other transactions hold all the work
    /// left, it waits, doing none. Under MVCC a rebuild due that other transactions' writes keep it
    /// from claiming is announced, and the steps wait for those transactions to end, doing nothing
    /// else, until one claims it.
    fn optimize_step(&mut self, context: &IndexMethodContext, first: bool) -> IOResultOr<OptimizeProgress> {
        if self.run.is_none() {
            self.note_snapshot(context);
            self.open_stores(context)?;
            if self.sharing.is_none() {
                self.share(context)?;
            }
            let mut start = Vec::new();
            if !first {
                let (moving, due) = {
                    let shared = self.shared.lock().expect("index state");
                    let from = shared.step_from;
                    let due: Vec<i64> = shared.due.range(from..).chain(shared.due.range(..from)).copied().collect();
                    (shared.moving.iter().copied().collect::<Vec<i64>>(), due)
                };
                start.extend(moving.into_iter().filter(|p| self.claimable(&[*p])).take(STEP_JOBS));
                let taken: Vec<i64> = due.into_iter().filter(|p| self.claimable(&[*p])).take(STEP_JOBS).collect();
                if let Some(last) = taken.last() {
                    self.shared.lock().expect("index state").step_from = last + 1;
                }
                start.extend(taken);
            }
            let (budget, until) = step_bounds();
            let budget = if first { 0 } else { budget };
            let all = first || self.shared.lock().expect("index state").rebuild_due;
            self.run = Some(Run { budget, survey: Survey::default(), all, first: start, build: None, until, redo: RedoScan::default() });
            self.jobs = 0;
            self.stepped = true;
            self.draining.set(false);
        }
        if let IOResult::IO(io) = self.maintain(context)? {
            return Ok(IOResult::IO(io));
        }
        if self.draining.get() {
            return Ok(IOResult::Done(OptimizeProgress::Draining));
        }
        let shared = self.shared.lock().expect("index state");
        Ok(IOResult::Done(match (shared.due.is_empty() && shared.moving.is_empty() && !shared.rebuild_due && self.redo_left == 0, first || self.jobs > 0) {
            (true, _) => OptimizeProgress::Done,
            (false, true) => OptimizeProgress::Moved,
            (false, false) => OptimizeProgress::Waiting,
        }))
    }

    /// Before the statement's writes are released, do the maintenance they made due, chosen among
    /// the partitions it wrote, a few known to be moving, so moves finish whichever partitions
    /// writers touch, and as many as it may do jobs of those earlier runs left work due in, so work
    /// a statement found and had no job left for is done by the next: at most one job for each row
    /// the statement wrote, when statements of a hundred random rows cost about half a job a row to
    /// keep maintained, so a run ends with nothing due well before its bound.
    fn stage_statement_commit(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        let _timer = timer(&STAGE_NANOS);
        let staged = self.stage(context)?;
        if matches!(staged, IOResult::Done(())) {
            self.finish_statement(true);
        }
        Ok(staged)
    }

    fn abort_statement(&mut self, _context: &IndexMethodContext) {
        self.finish_statement(false);
        self.forget_run();
        self.touched.clear();
        self.written = 0;
        self.inserted = 0;
        self.building = None;
    }

    fn on_transaction_committed(&mut self, _context: &IndexMethodContext) {
        self.end_transaction();
    }

    fn on_transaction_rolled_back(&mut self, _context: &IndexMethodContext) {
        self.end_transaction();
        self.forget_run();
    }

    fn on_savepoint_rolled_back(&mut self, _context: &IndexMethodContext) {
        self.forget_run();
    }
}

impl IvfRqCursor {
    /// Start the query's next round: probe the `nprobes` live partitions nearest the query for the
    /// rows it asks for, and for each earlier round of a filtered query four times as many of both,
    /// so a query whose other terms reject most rows reaches as far as it must. A query asking for
    /// every row probes every partition. Under MVCC, partitions retired since a concurrent writer
    /// coded against them are read too, for tail entries left there.
    fn round(&mut self) -> Result<Search> {
        let nprobes = match NPROBES_OVERRIDE.load(Ordering::Relaxed) {
            0 => self.nprobes,
            n => n,
        };
        let refine = match REFINE_OVERRIDE.load(Ordering::Relaxed) {
            0 => self.refine,
            n => n,
        };
        #[cfg(any(test, feature = "test_helper"))]
        QUERY_ROUNDS.with(|count| count.set(count.get() + 1));
        let widen = self.filter.as_ref().map_or(1, |filter| 4usize.saturating_pow(filter.round));
        let query = self.query.as_mut().ok_or_else(|| error("query state absent"))?;
        query.limit = query.wanted.saturating_mul(widen);
        query.keep = refine.saturating_mul(query.limit);
        query.estimates.clear();
        query.results.clear();
        query.dead.clear();
        query.exhausted = false;
        if let Some(named) = query.allow.as_ref().and_then(Among::named) {
            let exact = match EXACT_OVERRIDE.load(Ordering::Relaxed) {
                usize::MAX => EXACT_ROWS,
                n => n,
            };
            // Few enough that no estimate would spare a table read worth its probes: each named
            // row's vector is read from the table, one that has none passed over.
            if named.len() <= exact.max(query.keep) as u64 && named.iter().all(|id| query.allow.as_ref().is_some_and(|allow| allow.rowids(id).is_some())) {
                query.exhausted = true;
                if let Some(filter) = self.filter.as_mut() {
                    filter.probed_all = false;
                    // Every named row is in reach: one round gives them all out.
                    query.limit = usize::MAX;
                }
                self.answer.clear();
                return Ok(Search::Exact { ids: named.iter().collect(), walk: Walk::Seek });
            }
        }
        let mut probed_all = true;
        let probes: VecDeque<i64> = if self.model.centroids.is_empty() {
            VecDeque::from([0])
        } else {
            let probeable = self.model.states.iter().filter(|s| **s != State::Retired).count();
            let take = match query.wanted {
                usize::MAX => probeable,
                _ => nprobes.saturating_mul(widen).min(probeable),
            };
            probed_all = take == probeable;
            let by_product = PROBE_BY_PRODUCT.load(Ordering::Relaxed) != 0;
            let ranked = self.model.probes(&query.vector, take, by_product, Some(&mut query.centres));
            // An unfiltered round covers its ask: past its first probes it goes on, nearest first,
            // until it has screened `cover` times the rows it asks for. A large LIMIT thereby reaches
            // as far from the query as the rows it asks for lie, where a fixed probe count would
            // leave the farther ones out and give back the nearest of too few.
            query.scanned.set(0);
            query.admitted.set(0);
            (query.entered, query.before, query.quiet) = (0, (0, 0), (0, 0));
            query.reserve.clear();
            query.cover = 0;
            // A round among named rows goes on past its first probes as well, whatever else filters
            // it, while its partitions still yield.
            if (self.filter.is_none() || query.allow.is_some()) && !probed_all {
                // A sweep's cover is fixed; the index's own is set at the first covering probe, once
                // the first probes show how many rows a partition holds.
                query.cover = query.limit.saturating_mul(COVER_OVERRIDE.load(Ordering::Relaxed));
                query.first_probes = ranked.len();
                query.live_partitions = probeable;
                let first: FxHashSet<i64> = ranked.iter().map(|(_, p)| *p).collect();
                query.reserve = self
                    .model
                    .probes(&query.vector, probeable, by_product, None)
                    .into_iter()
                    .map(|(_, p)| p)
                    .filter(|p| !first.contains(p) && self.model.states[*p as usize] != State::Retired)
                    .collect();
            }
            // A retired partition holds no block, but under MVCC a writer coding against a
            // model older than its retirement can still have left a tail entry there, which
            // maintenance moves out; until it does, the query reads it. A WAL writer codes
            // against the latest model, which never assigns to a retired partition.
            let retired = (0..self.model.centroids.len() as i64).filter(|p| self.concurrent && self.model.states[*p as usize] == State::Retired);
            ranked.into_iter().map(|(_, p)| p).chain(retired).collect()
        };
        if let Some(filter) = self.filter.as_mut() {
            filter.probed_all = probed_all;
        }
        self.answer.clear();
        self.next_probe(probes)
    }

    /// Drive the query's round to its end: the answer then holds the round's rows in order of
    /// distance, less those an earlier round of a filtered query gave out, and a filtered round
    /// left with none goes on to the next.
    fn search(&mut self) -> IOResultOr<bool> {
        loop {
            match std::mem::replace(&mut self.search, Search::Init) {
                Search::Init => return Err(error("no query is in progress")),
                Search::Pending { mut walk, mut rows } => {
                    let row = match walk_key(&mut self.stores[REDO], 0, i64::MAX, &mut walk)? {
                        IOResult::Done(row) => row,
                        IOResult::IO(io) => {
                            self.search = Search::Pending { walk, rows };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    match row {
                        Some(key) => {
                            rows.insert(key >> REDO_BITS);
                            self.search = Search::Pending { walk, rows };
                        }
                        None => {
                            let rows = Arc::new(rows);
                            if let Some(Sharing { writes, clock, snapshot: Some(snapshot), holds: true, .. }) = &self.sharing {
                                let mut shared = self.shared.lock().expect("index state");
                                if writes.lock().expect("index writes").holds(REDO_ROWS, *snapshot, || clock.now()) {
                                    shared.redo = Some((*snapshot, rows.clone()));
                                }
                            }
                            self.query.as_mut().ok_or_else(|| error("query state absent"))?.pending = rows;
                            self.search = self.round()?;
                        }
                    }
                }
                Search::Probe { probes, partition, mut walk, mut end, mut blocks, mut rows } => {
                    let reading = timer(&READ_NANOS);
                    let row = match walk_held(&mut self.stores[PARTITIONS], part_key(partition)?, end, &mut walk)? {
                        IOResult::Done(row) => row,
                        IOResult::IO(io) => {
                            self.search = Search::Probe { probes, partition, walk, end, blocks, rows };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    drop(reading);
                    let query = self.query.as_mut().ok_or_else(|| error("query state absent"))?;
                    let Some(key) = row else {
                        if let Blocks::Held(held) = &blocks {
                            for (key, version, codes) in &held.blocks {
                                let centre = query.centre(&self.model, partition, *version)?;
                                let _scoring = timer(&SCORE_NANOS);
                                score_block(query, &held.codes[codes.clone()], centre, Location::Block(*key))?;
                            }
                        }
                        let holding = match blocks {
                            Blocks::Holding(read, version) => Some((read, version)),
                            _ => None,
                        };
                        if holding.is_some() || rows.is_some() {
                            let mut shared = self.shared.lock().expect("index state");
                            if let Some((read, version)) = holding {
                                shared.cache.insert(partition, version, read);
                            }
                            if let (Some(rows), Some(sharing)) = (rows, &self.sharing) {
                                if sharing.writes.lock().expect("index writes").holds(partition, rows.snapshot, || sharing.clock.now()) {
                                    shared.cache.hold(partition, rows);
                                }
                            }
                        }
                        self.search = self.next_probe(probes)?;
                        continue;
                    };
                    // Decoded and scored where the cursor holds it, so no block is copied unless it
                    // is to be held.
                    let record = ImmutableRecordRef::from_bin_record(held_payload(&mut self.stores[PARTITIONS])?);
                    match kind_of(key) {
                        // A mark is no bookkeeping: its zeros are no version to hold blocks under.
                        PART_ROW if is_mark(key) => {}
                        PART_ROW => {
                            if let Some(ValueRef::Numeric(Numeric::Integer(version))) = record.get_value_opt(7) {
                                let mut shared = self.shared.lock().expect("index state");
                                blocks = match shared.cache.get(partition, version) {
                                    Some(held) => {
                                        tally(&CACHE_HITS, 1);
                                        end = partition_key(partition, BLOCK_ROW, 0)?;
                                        held.prefetch(self.query.as_ref().map_or(0, |q| q.rotated.len()));
                                        Blocks::Held(held)
                                    }
                                    None if shared.cache.admits(partition, version) => {
                                        tally(&CACHE_MISSES, 1);
                                        Blocks::Holding(HeldBlocks::default(), version)
                                    }
                                    None => {
                                        tally(&CACHE_MISSES, 1);
                                        Blocks::Unread
                                    }
                                };
                                rows = match (&blocks, &self.sharing) {
                                    (Blocks::Held(_) | Blocks::Holding(..), Some(Sharing { snapshot: Some(snapshot), holds: true, .. })) => Some(HeldRows::new(*snapshot, version)),
                                    _ => None,
                                };
                            }
                        }
                        DEAD_ROW => {
                            let dead = match record.get_value_opt(0) {
                                Some(ValueRef::Blob(dead)) => dead_blocks(dead)?,
                                _ => return Err(LimboError::Corrupt("ivf_rq: a dead row holds no blocks".into()).into()),
                            };
                            let rowid = key & ((1 << ROWID_BITS) - 1);
                            if let Some(rows) = rows.as_mut() {
                                rows.dead.extend(dead.iter().map(|block| (rowid, *block)));
                            }
                            query.dead.extend(dead.into_iter().map(|block| (rowid, block)));
                        }
                        kind => {
                            tally(&RECORDS, 1);
                            let (version, codes) = version_and_codes(&record)?;
                            let source = match kind {
                                TAIL_ROW => {
                                    if rows.as_ref().is_some_and(|rows| rows.tail.len() >= HELD_TAIL) {
                                        rows = None;
                                    }
                                    if let Some(rows) = rows.as_mut() {
                                        rows.push_tail(key, version, codes);
                                    }
                                    Location::Tail(key)
                                }
                                _ => {
                                    #[cfg(any(test, feature = "test_helper"))]
                                    BLOCK_READS.with(|count| count.set(count.get() + 1));
                                    if let Blocks::Holding(read, _) = &mut blocks {
                                        read.push(key, version, codes);
                                    }
                                    Location::Block(key)
                                }
                            };
                            let centre = query.centre(&self.model, partition, version)?;
                            let _scoring = timer(&SCORE_NANOS);
                            score_block(query, codes, centre, source)?;
                        }
                    }
                    self.search = Search::Probe { probes, partition, walk, end, blocks, rows };
                }
                Search::Exact { mut ids, mut walk } => {
                    let _timer = timer(&RERANK_NANOS);
                    let query = self.query.as_mut().ok_or_else(|| error("query state absent"))?;
                    let main = self.main.as_mut().ok_or_else(|| error("table cursor must be open"))?;
                    let column = self.configuration.columns[0].pos_in_table;
                    while let Some(&id) = ids.front() {
                        let (start, end) = query.allow.as_ref().and_then(|allow| allow.rowids(id)).ok_or_else(|| error("an exact round names rows a walk can reach"))?;
                        let rowid = match walk_held(main, start, end, &mut walk)? {
                            IOResult::Done(rowid) => rowid,
                            IOResult::IO(io) => {
                                self.search = Search::Exact { ids, walk };
                                return Ok(IOResult::IO(io));
                            }
                        };
                        let Some(rowid) = rowid else {
                            ids.pop_front();
                            walk = Walk::Seek;
                            continue;
                        };
                        #[cfg(any(test, feature = "test_helper"))]
                        TABLE_READS.with(|count| count.set(count.get() + 1));
                        // A row without a vector is passed over.
                        if let Some(ValueRef::Blob(bytes)) = ImmutableRecordRef::from_bin_record(held_payload(main)?).get_value_opt(column) {
                            let distance = operations::distance_dot::vector_distance_dot(&Vector::from_slice_owned(bytes)?, &query.asked)?;
                            query.results.push(Ordered(distance, rowid));
                            if query.results.len() > query.limit {
                                query.results.pop();
                            }
                        }
                    }
                    main.set_forward_bound(None);
                    self.search = Search::Rerank { candidates: VecDeque::new(), rowid: None, redo: Some(VecDeque::new()) };
                }
                Search::Rerank { mut candidates, rowid, mut redo } => {
                    let _timer = timer(&RERANK_NANOS);
                    let rerank = match RERANK_OVERRIDE.load(Ordering::Relaxed) {
                        0 => self.rerank,
                        n => n == 1,
                    };
                    let query = self.query.as_mut().ok_or_else(|| error("query state absent"))?;
                    if candidates.is_empty() && rowid.is_none() && redo.is_none() && !query.estimates.is_empty() {
                        let estimates = std::mem::take(&mut query.estimates);
                        match rerank {
                            // In rowid order, so the table's pages are read in theirs.
                            true => {
                                let mut rowids: Vec<i64> = estimates.into_iter().map(|o| o.1).collect();
                                rowids.sort_unstable();
                                candidates = rowids.into();
                            }
                            // The best estimates are the answer, at their estimated distances.
                            false => {
                                for estimate in estimates {
                                    query.results.push(estimate);
                                    if query.results.len() > query.limit {
                                        query.results.pop();
                                    }
                                }
                            }
                        }
                    }
                    let current = match rowid.or_else(|| candidates.pop_front().map(|c| (c, false))) {
                        Some(current) => Some(current),
                        None => redo
                            .get_or_insert_with(|| query.pending.iter().copied().filter(|rowid| query.allow.as_ref().is_none_or(|allow| allow.has(*rowid))).collect())
                            .pop_front()
                            .map(|c| (c, true)),
                    };
                    let Some((current, redone)) = current else {
                        let mut results: Vec<Ordered> = std::mem::take(&mut query.results).into_vec();
                        results.sort();
                        let short = results.len() < query.limit;
                        let reach = match short {
                            true => f64::INFINITY,
                            false => results.last().map_or(f64::INFINITY, |o| o.0),
                        };
                        self.answer = results.into_iter().map(|o| (o.1, o.0)).collect();
                        if let Some(filter) = self.filter.as_mut() {
                            // A round that probed every live partition and kept fewer rows than it
                            // asked for kept every row of the index.
                            filter.whole = (filter.probed_all || query.exhausted) && short;
                            filter.reach = reach;
                            self.answer.retain(|(rowid, _)| !filter.given.contains(rowid));
                            if self.answer.is_empty() && !filter.whole && !filter.settled(None) {
                                filter.round += 1;
                                self.search = self.round()?;
                                continue;
                            }
                        }
                        return Ok(IOResult::Done(!self.answer.is_empty()));
                    };
                    #[cfg(any(test, feature = "test_helper"))]
                    TABLE_READS.with(|count| count.set(count.get() + 1));
                    let main = self.main.as_mut().ok_or_else(|| error("table cursor must be open"))?;
                    match main.seek(SeekKey::TableRowId(current), SeekOp::GE { eq_only: true })? {
                        IOResult::Done(SeekResult::Found) => {}
                        // A row maintenance is to redo that the snapshot no longer has.
                        IOResult::Done(_) if redone => {
                            self.search = Search::Rerank { candidates, rowid: None, redo };
                            continue;
                        }
                        IOResult::Done(_) => return Err(error("a vector's row names a row the table lacks")),
                        IOResult::IO(io) => {
                            self.search = Search::Rerank { candidates, rowid: Some((current, redone)), redo };
                            return Ok(IOResult::IO(io));
                        }
                    }
                    let found = match main.record()? {
                        IOResult::Done(found) => found.ok_or_else(|| error("table row absent"))?,
                        IOResult::IO(io) => {
                            self.search = Search::Rerank { candidates, rowid: Some((current, redone)), redo };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let column = self.configuration.columns[0].pos_in_table;
                    let bytes = match found.get_value(column)? {
                        ValueRef::Blob(bytes) => bytes,
                        // One whose vector is gone.
                        ValueRef::Null if redone => {
                            self.search = Search::Rerank { candidates, rowid: None, redo };
                            continue;
                        }
                        _ => return Err(error("table value is not a vector")),
                    };
                    let stored = Vector::from_slice_owned(bytes)?;
                    let distance = operations::distance_dot::vector_distance_dot(&stored, &query.asked)?;
                    query.results.push(Ordered(distance, current));
                    if query.results.len() > query.limit {
                        query.results.pop();
                    }
                    self.search = Search::Rerank { candidates, rowid: None, redo };
                }
            }
        }
    }

    /// Probe the next partitions, scoring from memory those whose held rows serve this snapshot,
    /// the next one's blocks started on their way to the cache while each is scored, until one
    /// must be read from pages; with none left, the rerank.
    fn next_probe(&mut self, mut probes: VecDeque<i64>) -> Result<Search> {
        let dims = self.query.as_ref().map_or(0, |q| q.rotated.len());
        // The partitions about to be probed, with what is held of each: the round's first probes,
        // taken from `probes`, and then its reserve's nearest, left in the reserve until
        // [`Self::covering_probe`] takes each.
        let (mut first, mut reserved) = (VecDeque::with_capacity(HELD_AHEAD), VecDeque::with_capacity(HELD_AHEAD));
        while !self.met_all() {
            if first.is_empty() && !probes.is_empty() {
                let ahead = probes.len().min(HELD_AHEAD);
                self.held_each(probes.drain(..ahead), &mut first);
            }
            let (partition, held) = match first.pop_front() {
                Some(probe) => probe,
                None => {
                    let Some(partition) = self.covering_probe() else {
                        break;
                    };
                    if reserved.front().is_none_or(|(ahead, _)| *ahead != partition) {
                        reserved.clear();
                        let reserve = self.query.as_ref().map(|query| query.reserve.iter().copied().take(HELD_AHEAD - 1).collect::<Vec<_>>());
                        self.held_each(std::iter::once(partition).chain(reserve.into_iter().flatten()), &mut reserved);
                    }
                    reserved.pop_front().ok_or_else(|| error("a probe was not looked up"))?
                }
            };
            #[cfg(any(test, feature = "test_helper"))]
            PROBES.with(|count| count.set(count.get() + 1));
            let (rows, blocks) = match held {
                Held::Rows(rows, blocks) => (rows, blocks),
                Held::Without => continue,
                Held::Unread => {
                    // The first probes looked up past this one are still to be made.
                    for (ahead, _) in first.into_iter().rev() {
                        probes.push_front(ahead);
                    }
                    let (_, end) = rows_from(partition, PART_ROW)?;
                    return Ok(Search::Probe { probes, partition, walk: Walk::Seek, end, blocks: Blocks::Unread, rows: None });
                }
            };
            if let Some((_, Held::Rows(_, ahead))) = first.front().or(reserved.front()) {
                ahead.prefetch(dims);
            }
            self.score_held(partition, &rows, &blocks)?;
        }
        Ok(Search::Rerank { candidates: VecDeque::new(), rowid: None, redo: None })
    }

    /// Whether the round has screened every row the query names: a named row has one live code,
    /// and the stale copies and the rows to redo are the only others a probe can have counted.
    fn met_all(&mut self) -> bool {
        let Some(query) = self.query.as_mut() else {
            return false;
        };
        let Some(named) = query.allow.as_ref().and_then(Among::rows) else {
            return false;
        };
        let met = query.admitted.get() as u64 >= named + (query.dead.len() + query.pending.len()) as u64;
        query.exhausted |= met;
        met
    }

    /// The next partition a round probes past its first: the nearest of its reserve, while an
    /// unfiltered round has screened fewer rows than its cover, and a round among named rows has
    /// not yet met [`PATIENCE`] partitions in a row that added nothing.
    fn covering_probe(&mut self) -> Option<i64> {
        let query = self.query.as_mut()?;
        if query.reserve.is_empty() {
            return None;
        }
        if query.allow.is_some() {
            let patience = match PATIENCE_OVERRIDE.load(Ordering::Relaxed) {
                0 => PATIENCE,
                n => n,
            };
            // A partition that held no row the query may answer with says nothing of the next.
            let now = (query.admitted.get(), query.entered);
            if query.estimates.len() >= query.keep && now.0 != query.before.0 {
                query.quiet = if now.1 == query.before.1 { (query.quiet.0 + 1, query.quiet.1) } else { (0, now.0) };
                if query.quiet.0 >= patience && now.0 - query.quiet.1 >= query.quiet_rows() {
                    return None;
                }
            }
            query.before = now;
        } else {
            if query.cover == 0 {
                // The index's rows, from the rows its first probes held per partition.
                let rows = query.scanned.get() as f64 * query.live_partitions as f64 / query.first_probes.max(1) as f64;
                let cover = COVER * (rows / COVER_ROWS).max(1.0).powf(COVER_GROWTH);
                query.cover = (query.limit as f64 * cover).ceil() as usize;
            }
            if query.scanned.get() >= query.cover {
                return None;
            }
        }
        let next = query.reserve.pop_front();
        query.exhausted |= query.reserve.is_empty();
        next
    }

    /// The rows with redo rows held under another snapshot, when they serve this cursor's.
    fn held_redo(&self) -> Option<Arc<FxHashSet<i64>>> {
        let sharing = self.sharing.as_ref()?;
        let snapshot = sharing.snapshot?;
        let shared = self.shared.lock().expect("index state");
        let (held, rows) = shared.redo.as_ref()?;
        if !sharing.writes.lock().expect("index writes").serves(REDO_ROWS, *held, snapshot, || sharing.clock.now()) {
            return None;
        }
        Some(rows.clone())
    }

    /// For each of `partitions`, the rows held for it and its blocks, held under their version,
    /// when the rows serve this cursor's snapshot, so the partition is scored from memory, reading
    /// no page: all looked up under one taking of the index's state and of its writes. A held
    /// partition none of whose members the query may answer with is found [`Held::Without`], and
    /// counts as no probe of its blocks.
    fn held_each(&self, partitions: impl Iterator<Item = i64>, into: &mut VecDeque<(i64, Held)>) {
        let Some((sharing, snapshot)) = self.sharing.as_ref().and_then(|sharing| Some((sharing, sharing.snapshot?))) else {
            into.extend(partitions.map(|partition| (partition, Held::Unread)));
            return;
        };
        let at = into.len();
        {
            let shared = self.shared.lock().expect("index state");
            let mut writes = sharing.writes.lock().expect("index writes");
            into.extend(partitions.map(|partition| {
                let held = shared.cache.rows.get(&partition).filter(|rows| writes.serves(partition, rows.snapshot, snapshot, || sharing.clock.now())).and_then(|rows| {
                    let (blocks, _) = shared.cache.entries.get(&(partition, rows.version))?;
                    Some(Held::Rows(rows.clone(), blocks.clone()))
                });
                (partition, held.unwrap_or(Held::Unread))
            }));
        }
        // Tested against the rows the query may answer with while neither lock is held.
        if let Some(allow) = self.query.as_ref().and_then(|query| query.allow.as_ref()) {
            for (_, held) in into.iter_mut().skip(at) {
                if let Held::Rows(rows, blocks) = held {
                    let admitted = blocks.unlisted || blocks.rowids.iter().any(|rowid| allow.has(*rowid)) || rows.tail.iter().any(|(key, ..)| allow.has(key & ((1 << ROWID_BITS) - 1)));
                    if !admitted {
                        *held = Held::Without;
                    }
                }
            }
        }
        // Those to be scored are now the most recently probed.
        let mut shared = self.shared.lock().expect("index state");
        for (partition, held) in into.iter().skip(at) {
            if let Held::Rows(rows, _) = held {
                shared.cache.get(*partition, rows.version);
            }
        }
    }

    fn score_held(&mut self, partition: i64, rows: &HeldRows, blocks: &HeldBlocks) -> Result<()> {
        tally(&CACHE_HITS, 1);
        tally(&ROW_HITS, 1);
        let query = self.query.as_mut().ok_or_else(|| error("query state absent"))?;
        query.dead.extend(rows.dead.iter().copied());
        let tail = rows.tail.iter().map(|(key, version, codes)| (Location::Tail(*key), *version, &rows.codes[codes.clone()]));
        let packed = blocks.blocks.iter().map(|(key, version, codes)| (Location::Block(*key), *version, &blocks.codes[codes.clone()]));
        // Every block is screened before any is refined, so the codes of the members refining
        // reaches are on their way from memory while the rest of the partition is screened.
        let (mut screens, mut screened) = (std::mem::take(&mut query.screens), std::mem::take(&mut query.screened));
        screens.clear();
        screened.clear();
        for (_, version, codes) in tail.clone().chain(packed.clone()) {
            let centre = query.centre(&self.model, partition, version)?;
            let _scoring = timer(&SCORE_NANOS);
            screen_block(query, codes, centre, &mut screens)?;
            screened.push((centre, screens.len()));
        }
        let _scoring = timer(&SCORE_NANOS);
        let mut start = 0;
        for ((source, _, codes), (centre, end)) in tail.chain(packed).zip(&screened) {
            refine_block(query, codes, *centre, source, &screens[start..*end])?;
            start = *end;
        }
        (query.screens, query.screened) = (screens, screened);
        Ok(())
    }

    /// The maintenance [`IndexMethodCursor::stage_statement_commit`] does before the statement's
    /// writes are released.
    fn stage(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        if let Some(rowids) = self.building.take().filter(|rowids| rowids.len() >= BULK_AT) {
            // A CREATE INDEX over BULK_AT rows or more: a rebuild over them clears the tail entries
            // the first wrote and codes every row into its block.
            self.run = Some(Run { budget: rowids.len(), survey: Survey::default(), all: false, first: Vec::new(), build: Some(rowids), until: None, redo: RedoScan::default() });
            self.touched.clear();
            self.written = 0;
            self.inserted = 0;
        }
        if self.run.is_none() {
            if self.written == 0 || !statement_upkeep() {
                self.touched.clear();
                self.written = 0;
                self.inserted = 0;
                return Ok(IOResult::Done(()));
            }
            let budget = statement_budget(self.written);
            let mut first = std::mem::take(&mut self.touched);
            let shared = self.shared.lock().expect("index state");
            first.extend(shared.moving.iter().take(HINTED).copied());
            first.extend(shared.due.iter().take(budget).copied());
            drop(shared);
            // A statement that inserted many rows surveys every partition, so a rebuild is chosen
            // when its rows have outgrown the partitions.
            let all = self.inserted >= BULK_AT;
            self.run = Some(Run { budget, survey: Survey::default(), all, first: first.into_iter().collect(), build: None, until: None, redo: RedoScan::default() });
            self.written = 0;
            self.inserted = 0;
        }
        self.maintain(context)
    }

    /// Drop a run that will not finish, and the model a job it abandoned had changed; the model is
    /// read again on next use.
    fn forget_run(&mut self) {
        self.run = None;
        self.upkeep = Upkeep::Idle;
        self.dirty.clear();
        if let Some(model) = self.saved.take() {
            self.model = model;
        }
        self.loaded = false;
    }

    /// Keep the model a job is about to change, to restore if the job is reverted.
    fn save_model(&mut self) {
        if self.saved.is_none() {
            self.saved = Some(self.model.clone());
        }
    }

    /// The size below which a live partition is retired: a sixteenth of the size past which one is
    /// split, so a split's halves are never small enough to retire.
    fn retire_bound(&self) -> i64 {
        self.split_bound() / 16
    }

    /// Drive the run in `self.run` to its end.
    fn maintain(&mut self, context: &IndexMethodContext) -> IOResultOr<()> {
        loop {
            match std::mem::replace(&mut self.upkeep, Upkeep::Idle) {
                Upkeep::Idle => {
                    self.note_snapshot(context);
                    self.open_stores(context)?;
                    // OPTIMIZE INDEX opens no cursor before it maintains, and its writes are
                    // recorded like any other.
                    if self.sharing.is_none() {
                        self.share(context)?;
                    }
                    self.upkeep = Upkeep::Load;
                }
                Upkeep::Load => {
                    if let IOResult::IO(io) = self.load()? {
                        self.upkeep = Upkeep::Load;
                        return Ok(IOResult::IO(io));
                    }
                    let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                    if let Some(rowids) = run.build.take() {
                        self.save_model();
                        self.upkeep = Upkeep::Rebuild { phase: sampling(rowids), steps: VecDeque::new() };
                        continue;
                    }
                    self.upkeep = surveying(run);
                }
                Upkeep::Redo { mut walk, last, read } => {
                    let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                    let row = match walk_row(&mut self.stores[REDO], run.redo.from, i64::MAX, &mut walk)? {
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Redo { walk, last, read };
                            return Ok(IOResult::IO(io));
                        }
                        IOResult::Done(row) => row,
                    };
                    match row {
                        // A batch ends at a rowid's end, so each rowid it reads is read whole.
                        Some((key, _)) if last.is_some_and(|l| l != key >> REDO_BITS) && read >= MOVE_BATCH => run.redo.from = key,
                        Some((key, found)) => {
                            surveyed();
                            let rowid = key >> REDO_BITS;
                            let read = read + usize::from(last != Some(rowid));
                            if self.writer != 0 && integer(&found, 0)? == self.writer {
                                run.redo.held.insert(rowid);
                            } else if !run.redo.held.contains(&rowid) {
                                run.redo.batch.entry(rowid).or_default().push(key);
                            }
                            self.upkeep = Upkeep::Redo { walk, last: Some(rowid), read };
                            continue;
                        }
                        None => run.redo.done = true,
                    }
                    // A read that found redo rows is spent from the run's budget as a job is.
                    run.redo.reads += 1;
                    if read > 0 {
                        run.budget = run.budget.saturating_sub(1);
                    }
                    match self.next_job()? {
                        Some(upkeep) => self.upkeep = upkeep,
                        None => return Ok(IOResult::Done(())),
                    }
                }
                Upkeep::Survey(Surveying::All { partition, mut walk }) => {
                    if partition >= self.model.centroids.len().max(1) as i64 {
                        let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                        let survey = &mut run.survey;
                        survey.read.extend(0..self.model.centroids.len().max(1) as i64);
                        survey.read.extend(survey.tails.keys().chain(survey.parts.keys()).copied());
                        let read: Vec<i64> = survey.read.iter().copied().collect();
                        survey.vectors = Some(read.iter().map(|p| survey.live(*p)).sum());
                        match self.next_job()? {
                            Some(upkeep) => self.upkeep = upkeep,
                            None => return Ok(IOResult::Done(())),
                        }
                        continue;
                    }
                    let (start, end) = (part_key(partition)?, partition_key(partition, BLOCK_ROW, 0)?);
                    let row = match walk_held(&mut self.stores[PARTITIONS], start, end, &mut walk)? {
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Survey(Surveying::All { partition, walk });
                            return Ok(IOResult::IO(io));
                        }
                        IOResult::Done(row) => row,
                    };
                    let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                    match row {
                        Some(key) => {
                            surveyed();
                            surveyed_row(&mut run.survey, &mut self.stores[PARTITIONS], key, kind_of(key))?;
                            self.upkeep = Upkeep::Survey(Surveying::All { partition, walk });
                        }
                        None => self.upkeep = Upkeep::Survey(Surveying::All { partition: partition + 1, walk: Walk::Seek }),
                    }
                }
                Upkeep::Survey(Surveying::Some { mut pending, mut walk }) => {
                    let Some(&partition) = pending.front() else {
                        match self.next_job()? {
                            Some(upkeep) => self.upkeep = upkeep,
                            None => return Ok(IOResult::Done(())),
                        }
                        continue;
                    };
                    let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                    if matches!(walk, Walk::Seek) {
                        run.survey.forget(partition);
                    }
                    let (start, end) = (part_key(partition)?, partition_key(partition, BLOCK_ROW, 0)?);
                    let row = match walk_held(&mut self.stores[PARTITIONS], start, end, &mut walk)? {
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Survey(Surveying::Some { pending, walk });
                            return Ok(IOResult::IO(io));
                        }
                        IOResult::Done(row) => row,
                    };
                    // A partition's tail is counted up to a bound: past it, a pack is due whatever
                    // the count, and walking a long tail once per job would make a backlog's
                    // maintenance quadratic.
                    let counted = row.is_some_and(|key| kind_of(key) == TAIL_ROW) && run.survey.tail(partition) >= SURVEYED_TAIL;
                    match row.filter(|_| !counted) {
                        Some(key) => {
                            surveyed();
                            surveyed_row(&mut run.survey, &mut self.stores[PARTITIONS], key, kind_of(key))?;
                        }
                        None => {
                            run.survey.read.insert(partition);
                            let part = run.survey.part(partition);
                            let mut shared = self.shared.lock().expect("index state");
                            match run.survey.moving(partition) || part.state != State::Live && run.survey.tail(partition) > 0 {
                                true => shared.moving.insert(partition),
                                false => shared.moving.remove(&partition),
                            };
                            drop(shared);
                            pending.pop_front();
                            walk = Walk::Seek;
                        }
                    }
                    self.upkeep = Upkeep::Survey(Surveying::Some { pending, walk });
                }
                Upkeep::Read { job, part, stage, mut walk, mut get, mut rows } => {
                    let partition = job_partition(job);
                    let current = self.model.version(partition);
                    match (job, stage) {
                        // A pack starts from the open block, when it holds entries of the current
                        // centroid.
                        (Job::Pack(_), Stage::Blocks) => {
                            if part.open > 0 {
                                let key = block_key(partition, part.next - 1)?;
                                let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                                    IOResult::Done(found) => found,
                                    IOResult::IO(io) => {
                                        self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                        return Ok(IOResult::IO(io));
                                    }
                                };
                                if let Some(found) = found.filter(|r| integer(r, 0).is_ok_and(|v| v == current)) {
                                    rows.extend(unpack(bytes_at(&found, 1)?)?.into_iter().map(|entry| Tailed { location: Location::Block(key), version: current, entry }));
                                }
                            }
                            self.upkeep = Upkeep::Read { job, part, stage: Stage::Tail, walk: Walk::Seek, get: Get::Seek, rows };
                        }
                        // A move checks the next block marked for it, and a retiring partition's
                        // tail once its blocks are done.
                        (Job::Move(_), Stage::Blocks) if part.moving() => {
                            let key = block_key(partition, part.move_next)?;
                            let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                                IOResult::Done(found) => found,
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                    return Ok(IOResult::IO(io));
                                }
                            };
                            let mut sorted = Sorted::default();
                            if let Some(found) = found {
                                let version = integer(&found, 0)?;
                                sorted.version = version;
                                rows.extend(unpack(bytes_at(&found, 1)?)?.into_iter().map(|entry| Tailed { location: Location::Block(key), version, entry }));
                            }
                            self.upkeep = Upkeep::Check { job, part, rows, at: 0, get: Get::Seek, sorted };
                        }
                        // A live partition only marked, with no block to check, has nothing to
                        // read: its job takes up the marks.
                        (Job::Move(_), Stage::Blocks) if self.model.state(partition) == State::Live => {
                            self.upkeep = Upkeep::Fetch { job, part, sorted: Sorted::default(), vectors: Vec::new() };
                        }
                        (Job::Move(_), Stage::Blocks) => self.upkeep = Upkeep::Read { job, part, stage: Stage::Tail, walk: Walk::Seek, get: Get::Seek, rows },
                        (Job::Compact(key), Stage::Blocks) => {
                            let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                                IOResult::Done(found) => found,
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                    return Ok(IOResult::IO(io));
                                }
                            };
                            let mut sorted = Sorted::default();
                            if let Some(found) = found {
                                let version = integer(&found, 0)?;
                                sorted.version = version;
                                rows.extend(unpack(bytes_at(&found, 1)?)?.into_iter().map(|entry| Tailed { location: Location::Block(key), version, entry }));
                            }
                            self.upkeep = Upkeep::Check { job, part, rows, at: 0, get: Get::Seek, sorted };
                        }
                        (Job::Retire(_), _) => {
                            let vectors = Vec::new();
                            self.upkeep = Upkeep::Fetch { job, part, sorted: Sorted::default(), vectors };
                        }
                        (Job::Split(_), Stage::Blocks) => {
                            let (start, end) = rows_of(partition, BLOCK_ROW)?;
                            match walk_row(&mut self.stores[PARTITIONS], start, end, &mut walk)? {
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                    return Ok(IOResult::IO(io));
                                }
                                IOResult::Done(Some((key, found))) => {
                                    let version = integer(&found, 0)?;
                                    rows.extend(unpack(bytes_at(&found, 1)?)?.into_iter().map(|entry| Tailed { location: Location::Block(key), version, entry }));
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                }
                                IOResult::Done(None) => self.upkeep = Upkeep::Read { job, part, stage: Stage::Tail, walk: Walk::Seek, get, rows },
                            }
                        }
                        (Job::Rebuild, _) => return Err(error("a rebuild reads through its own stage")),
                        (Job::Redo, _) => return Err(error("a settle reads through its own stage")),
                        (_, Stage::Tail) => {
                            let (start, end) = rows_of(partition, TAIL_ROW)?;
                            let full = !matches!(job, Job::Split(_)) && rows.iter().filter(|r| matches!(r.location, Location::Tail(_))).count() >= MOVE_BATCH;
                            let row = if full {
                                IOResult::Done(None)
                            } else {
                                walk_row(&mut self.stores[PARTITIONS], start, end, &mut walk)?
                            };
                            match row {
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                    return Ok(IOResult::IO(io));
                                }
                                IOResult::Done(Some((key, found))) => {
                                    let version = integer(&found, 0)?;
                                    let entry = unpack(bytes_at(&found, 1)?)?.pop().ok_or_else(|| error("empty tail entry"))?;
                                    rows.push(Tailed { location: Location::Tail(key), version, entry });
                                    self.upkeep = Upkeep::Read { job, part, stage, walk, get, rows };
                                }
                                IOResult::Done(None) => {
                                    if let Job::Split(_) = job {
                                        // The split's centroids come from a spread sample of its members.
                                        let members = rows.len() as i64;
                                        let step = (rows.len() / SPLIT_SAMPLE).max(1);
                                        rows = rows.into_iter().step_by(step).collect();
                                        self.upkeep = Upkeep::Check { job, part, rows, at: 0, get: Get::Seek, sorted: Sorted { members, ..Sorted::default() } };
                                        continue;
                                    }
                                    self.upkeep = Upkeep::Check { job, part, rows, at: 0, get: Get::Seek, sorted: Sorted::default() };
                                }
                            }
                        }
                    }
                }
                Upkeep::Check { job, part, rows, at, mut get, mut sorted } => {
                    let Some(row) = rows.get(at) else {
                        self.upkeep = Upkeep::Unbury { job, part, sorted, at: 0, get: Get::Seek };
                        continue;
                    };
                    let found = match get_row(&mut self.stores[VECTORS], row.entry.rowid, &mut get)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Check { job, part, rows, at, get, sorted };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    if !matches!(job, Job::Split(_)) && !sorted.removed.contains(&row.location) {
                        sorted.removed.push(row.location);
                    }
                    if !matches!(job, Job::Split(_)) && matches!(row.location, Location::Block(_)) {
                        sorted.from_blocks += 1;
                    }
                    match found {
                        // An entry its vector's row no longer names is stale, and goes with the rows
                        // the job replaces.
                        Some(r) if Location::decode(integer(&r, 0)?) == row.location => {
                            match job {
                                Job::Pack(p) if row.version == self.model.version(p) => {
                                    if let Location::Block(key) = row.location {
                                        sorted.kept.push((row.entry.rowid, key));
                                    }
                                    sorted.live.push(row.entry.clone());
                                }
                                // A move needs each entry, to keep it where it is when it stays, and its vector,
                                // to see where it belongs.
                                Job::Move(_) => {
                                    sorted.live.push(row.entry.clone());
                                    sorted.recode.push(row.entry.rowid);
                                }
                                // A compaction keeps each live entry as it is.
                                Job::Compact(_) => sorted.live.push(row.entry.clone()),
                                _ => sorted.recode.push(row.entry.rowid),
                            }
                        }
                        _ => {
                            DROPPED.fetch_add(1, Ordering::Relaxed);
                            // A pack, move or compaction rewrites the block the stale copy was read
                            // from, so the copy leaves it and its dead row must no longer name it.
                            if let (Job::Pack(_) | Job::Move(_) | Job::Compact(_), Location::Block(key)) = (job, row.location) {
                                sorted.buried.push((row.entry.rowid, key));
                            }
                        }
                    }
                    self.upkeep = Upkeep::Check { job, part, rows, at: at + 1, get: Get::Seek, sorted };
                }
                Upkeep::Unbury { job, part, mut sorted, at, mut get } => {
                    let Some(&(rowid, block)) = sorted.buried.get(at) else {
                        let vectors = Vec::with_capacity(sorted.recode.len());
                        self.upkeep = Upkeep::Fetch { job, part, sorted, vectors };
                        continue;
                    };
                    let key = dead_key(block, rowid)?;
                    let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Unbury { job, part, sorted, at, get };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let found = found.ok_or_else(|| error("a stale copy has no dead row"))?;
                    let mut blocks = dead_blocks(bytes_at(&found, 0)?)?;
                    blocks.retain(|b| *b != block);
                    sorted.unbury.push(match blocks.is_empty() {
                        true => remove(PARTITIONS, key),
                        false => put(PARTITIONS, key, dead_record(&blocks)?),
                    });
                    self.upkeep = Upkeep::Unbury { job, part, sorted, at: at + 1, get: Get::Seek };
                }
                Upkeep::Fetch { job, part, mut sorted, mut vectors } => {
                    let Some(&rowid) = sorted.recode.get(vectors.len()) else {
                        let unbury = std::mem::take(&mut sorted.unbury);
                        let mut steps = match job {
                            Job::Pack(p) => self.plan_pack(p, part, sorted, vectors)?,
                            Job::Split(p) => self.plan_split(p, part, sorted, &vectors)?,
                            Job::Move(p) => self.plan_move(p, part, sorted, vectors)?,
                            Job::Compact(block) => self.plan_compact(block, part, sorted)?,
                            Job::Retire(p) => self.plan_retire(p, part)?,
                            Job::Rebuild => return Err(error("a rebuild plans through its own stage")),
                            Job::Redo => return Err(error("a settle plans through its own stage")),
                        };
                        steps.extend(unbury);
                        steps.extend(std::mem::take(&mut self.marks).into_iter().map(|key| remove(PARTITIONS, key)));
                        self.upkeep = Upkeep::Apply { job, steps, undo: Vec::new() };
                        continue;
                    };
                    let main = self.main.as_mut().ok_or_else(|| error("table cursor must be open"))?;
                    match main.seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })? {
                        IOResult::Done(SeekResult::Found) => {}
                        IOResult::Done(_) => {
                            self.upkeep = Upkeep::Orphan { job, part, sorted, vectors, walk: Walk::Seek };
                            continue;
                        }
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Fetch { job, part, sorted, vectors };
                            return Ok(IOResult::IO(io));
                        }
                    }
                    let found = match main.record()? {
                        IOResult::Done(found) => found.ok_or_else(|| error("table row absent"))?,
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Fetch { job, part, sorted, vectors };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    let column = self.configuration.columns[0].pos_in_table;
                    let ValueRef::Blob(bytes) = found.get_value(column)? else {
                        self.upkeep = Upkeep::Orphan { job, part, sorted, vectors, walk: Walk::Seek };
                        continue;
                    };
                    vectors.push(dense(Some(bytes))?);
                    self.upkeep = Upkeep::Fetch { job, part, sorted, vectors };
                }
                Upkeep::Orphan { job, part, mut sorted, vectors, mut walk } => {
                    let at = vectors.len();
                    let rowid = sorted.recode[at];
                    let (start, end) = redo_rows(rowid)?;
                    let found = match walk_key(&mut self.stores[REDO], start, end, &mut walk)? {
                        IOResult::Done(found) => found,
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Orphan { job, part, sorted, vectors, walk };
                            return Ok(IOResult::IO(io));
                        }
                    };
                    if found.is_none() {
                        return Err(error("a vector's row names a row the table lacks a vector in"));
                    }
                    // A row maintenance is to code afresh, deleted or without a vector since: a
                    // split's sample leaves it out, and any other job kills its code.
                    sorted.recode.remove(at);
                    if let Job::Move(_) = job {
                        sorted.live.remove(at);
                    }
                    if !matches!(job, Job::Split(_)) {
                        sorted.killed.push(rowid);
                    }
                    self.upkeep = Upkeep::Fetch { job, part, sorted, vectors };
                }
                Upkeep::Settle { rowids, at, stage, mut get, mut steps } => {
                    let Some(&rowid) = rowids.get(at) else {
                        // The redo rows' removals go first: they claim the rowids from any other
                        // run settling them.
                        let redo = &self.run.as_ref().ok_or_else(|| error("maintenance without a run"))?.redo;
                        let mut claims: VecDeque<Step> = rowids.iter().flat_map(|r| redo.batch.get(r).into_iter().flatten()).map(|key| remove(REDO, *key)).collect();
                        claims.extend(steps);
                        self.settling = rowids;
                        self.upkeep = Upkeep::Apply { job: Job::Redo, steps: claims, undo: Vec::new() };
                        continue;
                    };
                    match stage {
                        Settling::Vector => {
                            let found = match get_row(&mut self.stores[VECTORS], rowid, &mut get)? {
                                IOResult::Done(found) => found,
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Settle { rowids, at, stage, get, steps };
                                    return Ok(IOResult::IO(io));
                                }
                            };
                            let stage = match found.map(|r| integer(&r, 0)).transpose()?.map(Location::decode) {
                                Some(Location::Tail(key)) => {
                                    steps.extend([remove(PARTITIONS, key), remove(VECTORS, rowid)]);
                                    self.dirty.push(partition_of(key));
                                    Settling::Row
                                }
                                Some(Location::Block(block)) => Settling::Dead { block },
                                None => Settling::Row,
                            };
                            self.upkeep = Upkeep::Settle { rowids, at, stage, get: Get::Seek, steps };
                        }
                        Settling::Dead { block } => {
                            let key = dead_key(block, rowid)?;
                            let found = match get_row(&mut self.stores[PARTITIONS], key, &mut get)? {
                                IOResult::Done(found) => found,
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Settle { rowids, at, stage, get, steps };
                                    return Ok(IOResult::IO(io));
                                }
                            };
                            let mut blocks = match &found {
                                Some(r) => dead_blocks(bytes_at(r, 0)?)?,
                                None => Vec::new(),
                            };
                            blocks.push(block);
                            steps.extend([put(PARTITIONS, key, dead_record(&blocks)?), remove(VECTORS, rowid)]);
                            self.dirty.push(partition_of(block));
                            self.upkeep = Upkeep::Settle { rowids, at, stage: Settling::Row, get: Get::Seek, steps };
                        }
                        Settling::Row => {
                            let main = self.main.as_mut().ok_or_else(|| error("table cursor must be open"))?;
                            let found = match get_row(main, rowid, &mut get)? {
                                IOResult::Done(found) => found,
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Settle { rowids, at, stage, get, steps };
                                    return Ok(IOResult::IO(io));
                                }
                            };
                            let column = self.configuration.columns[0].pos_in_table;
                            let vector = match found.as_ref().map(|r| r.get_value(column)).transpose()? {
                                Some(ValueRef::Blob(bytes)) => Some(dense(Some(bytes))?),
                                _ => None,
                            };
                            if let Some(vector) = vector {
                                let (partition, written) = self.tail_steps(rowid, &vector)?;
                                steps.extend(written);
                                self.dirty.push(partition);
                            }
                            self.upkeep = Upkeep::Settle { rowids, at: at + 1, stage: Settling::Vector, get: Get::Seek, steps };
                        }
                    }
                }
                Upkeep::Apply { job, mut steps, mut undo } => {
                    let Some(step) = steps.front_mut() else {
                        self.finish_job(job)?;
                        continue;
                    };
                    self.record(step, !writes_mark(step));
                    match apply_step(&mut self.stores, step, Some(&mut undo)) {
                        Ok(IOResult::Done(())) => {
                            steps.pop_front();
                            self.upkeep = Upkeep::Apply { job, steps, undo };
                        }
                        Ok(IOResult::IO(io)) => {
                            self.upkeep = Upkeep::Apply { job, steps, undo };
                            return Ok(IOResult::IO(io));
                        }
                        Err(e) if conflicted(&e) => {
                            CONFLICTS.fetch_add(1, Ordering::Relaxed);
                            let hold = matches!(job, Job::Redo).then(|| settled_rowid(step));
                            self.upkeep = Upkeep::Revert { undo, hold };
                        }
                        Err(e) => return Err(e),
                    }
                }
                Upkeep::Rebuild { phase, mut steps } => {
                    // The steps a phase made are written before it goes on, and no walk is open
                    // while they are: a phase walks a store only to collect keys.
                    if let Some(step) = steps.front_mut() {
                        self.record(step, true);
                        if let IOResult::IO(io) = apply_step(&mut self.stores, step, None)? {
                            self.upkeep = Upkeep::Rebuild { phase, steps };
                            return Ok(IOResult::IO(io));
                        }
                        steps.pop_front();
                        self.upkeep = Upkeep::Rebuild { phase, steps };
                        continue;
                    }
                    match phase {
                        Rebuilding::Rowids { mut walk, mut rowids } => match walk_key(&mut self.stores[VECTORS], 0, i64::MAX, &mut walk)? {
                            IOResult::IO(io) => {
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Rowids { walk, rowids }, steps };
                                return Ok(IOResult::IO(io));
                            }
                            IOResult::Done(Some(rowid)) => {
                                surveyed();
                                rowids.push(rowid);
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Rowids { walk, rowids }, steps };
                            }
                            IOResult::Done(None) => self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Redo { rowids, walk: Walk::Seek, pending: HashSet::new() }, steps },
                        },
                        Rebuilding::Redo { rowids, mut walk, mut pending } => match walk_key(&mut self.stores[REDO], 0, i64::MAX, &mut walk)? {
                            IOResult::IO(io) => {
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Redo { rowids, walk, pending }, steps };
                                return Ok(IOResult::IO(io));
                            }
                            IOResult::Done(Some(key)) => {
                                surveyed();
                                pending.insert(key >> REDO_BITS);
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Redo { rowids, walk, pending }, steps };
                            }
                            // A row with redo rows is coded afresh by its settle: its code goes with
                            // every other, and its vector's row with it.
                            IOResult::Done(None) => {
                                let (left, rowids): (Vec<i64>, Vec<i64>) = rowids.into_iter().partition(|r| pending.contains(r));
                                steps.extend(kills(&left));
                                self.upkeep = Upkeep::Rebuild { phase: sampling(rowids), steps };
                            }
                        },
                        Rebuilding::Sample { rowids, sample, mut vectors, mut get } => {
                            let Some(&rowid) = sample.get(vectors.len()) else {
                                let model = Box::new(self.rebuilt(&vectors, rowids.len()));
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Clear { rowids, model, walk: Walk::Seek, keys: Vec::new() }, steps };
                                continue;
                            };
                            match self.table_vector(rowid, &mut get)? {
                                IOResult::IO(io) => {
                                    self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Sample { rowids, sample, vectors, get }, steps };
                                    return Ok(IOResult::IO(io));
                                }
                                IOResult::Done(vector) => vectors.push(vector),
                            }
                            self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Sample { rowids, sample, vectors, get: Get::Seek }, steps };
                        }
                        Rebuilding::Clear { rowids, model, mut walk, mut keys } => match walk_key(&mut self.stores[PARTITIONS], 0, i64::MAX, &mut walk)? {
                            IOResult::IO(io) => {
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Clear { rowids, model, walk, keys }, steps };
                                return Ok(IOResult::IO(io));
                            }
                            IOResult::Done(Some(key)) => {
                                surveyed();
                                if kind_of(key) != PART_ROW || is_mark(key) {
                                    keys.push(key);
                                }
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Clear { rowids, model, walk, keys }, steps };
                            }
                            IOResult::Done(None) => {
                                steps.extend(keys.into_iter().map(|key| remove(PARTITIONS, key)));
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Code { rowids, model, at: 0, get: Get::Seek, stream: Stream::default(), batch: Vec::new() }, steps };
                            }
                        },
                        Rebuilding::Code { rowids, model, at, mut get, mut stream, mut batch } => {
                            if let Some(&rowid) = rowids.get(at + batch.len()).filter(|_| batch.len() < CODE_BATCH) {
                                match self.table_vector(rowid, &mut get)? {
                                    IOResult::IO(io) => {
                                        self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Code { rowids, model, at, get, stream, batch }, steps };
                                        return Ok(IOResult::IO(io));
                                    }
                                    IOResult::Done(vector) => batch.push(vector),
                                }
                                surveyed();
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Code { rowids, model, at, get: Get::Seek, stream, batch }, steps };
                                continue;
                            }
                            if let Some(first) = batch.first() {
                                let rotation = self.rotation(first.len());
                                for (partition, version, entry) in encode_all(&model, &rotation, &rowids[at..at + batch.len()], &batch) {
                                    stream.add(partition, version, entry, &mut steps)?;
                                }
                                let at = at + batch.len();
                                batch.clear();
                                self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Code { rowids, model, at, get: Get::Seek, stream, batch }, steps };
                                continue;
                            }
                            stream.finish(&model, &mut steps)?;
                            let mut model = model;
                            // Every partition the rebuild trains and every slot it retires gets its
                            // directory row; a vacant slot keeps none.
                            let directed: Vec<usize> = (0..model.centroids.len()).filter(|p| model.states[*p] == State::Live || model.tags[*p] != 0).collect();
                            for p in directed {
                                if model.states[p] == State::Live {
                                    steps.push_back(put(CENTROIDS, centroid_key(p as i64, model.versions[p])?, centroid_record(&model.centroids[p])?));
                                }
                                let (entry, tag) = directory_step(p as i64, model.versions[p], model.states[p])?;
                                steps.push_back(entry);
                                model.tags[p] = tag;
                            }
                            self.upkeep = Upkeep::Rebuild { phase: Rebuilding::Done { model }, steps };
                        }
                        Rebuilding::Done { model } => {
                            self.model = Arc::new(*model);
                            // Made: other transactions write the index again, and meet the rows the
                            // rebuild wrote as they meet a job's.
                            if let Some(sharing) = &self.sharing {
                                if let Some(writer) = sharing.writes.lock().expect("index writes").open.get_mut(&sharing.key()) {
                                    writer.rebuilding = false;
                                }
                            }
                            let mut shared = self.shared.lock().expect("index state");
                            shared.moving.clear();
                            shared.due.clear();
                            shared.rebuild_due = false;
                            drop(shared);
                            REBUILDS.fetch_add(1, Ordering::Relaxed);
                            #[cfg(any(test, feature = "test_helper"))]
                            REBUILT.with(|count| count.set(count.get() + 1));
                            JOBS.fetch_add(1, Ordering::Relaxed);
                            self.jobs += 1;
                            self.saved = None;
                            let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
                            run.budget = run.budget.saturating_sub(1);
                            run.survey = Survey::default();
                            self.upkeep = Upkeep::Survey(Surveying::All { partition: 0, walk: Walk::Seek });
                        }
                    }
                }
                Upkeep::Revert { mut undo, hold } => {
                    let Some(step) = undo.last_mut() else {
                        if let Some(rowid) = hold {
                            // Another transaction holds a row of this rowid; the next run settles
                            // it, and this one goes on without it.
                            self.dirty.clear();
                            self.settling.clear();
                            let redo = &mut self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?.redo;
                            redo.batch.remove(&rowid);
                            redo.held.insert(rowid);
                            match self.next_job()? {
                                Some(upkeep) => self.upkeep = upkeep,
                                None => return Ok(IOResult::Done(())),
                            }
                            continue;
                        }
                        // Another writer holds a row this run needs; it maintains them itself. The
                        // partitions the run read that it leaves work due in stay due.
                        let run = self.run.take();
                        self.forget_run();
                        if let Some(run) = run {
                            self.redo_left = run.redo.left();
                            self.leave_due(&run);
                        }
                        self.loaded = true;
                        return Ok(IOResult::Done(()));
                    };
                    self.record(step, true);
                    match apply_step(&mut self.stores, step, None)? {
                        IOResult::Done(()) => {
                            undo.pop();
                            self.upkeep = Upkeep::Revert { undo, hold };
                        }
                        IOResult::IO(io) => {
                            self.upkeep = Upkeep::Revert { undo, hold };
                            return Ok(IOResult::IO(io));
                        }
                    }
                }
            }
        }
    }

    /// A vector of the indexed column of the table row `rowid`.
    fn table_vector(&mut self, rowid: i64, get: &mut Get) -> IOResultOr<Vec<f32>> {
        let main = self.main.as_mut().ok_or_else(|| error("table cursor must be open"))?;
        let found = match get_row(main, rowid, get)? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(found) => found.ok_or_else(|| error("a vector's row names a row the table lacks"))?,
        };
        let ValueRef::Blob(bytes) = found.get_value(self.configuration.columns[0].pos_in_table)? else {
            return Err(error("table value is not a vector"));
        };
        Ok(IOResult::Done(dense(Some(bytes))?))
    }

    /// The model a rebuild trains for `vectors` vectors: k-means over `sample` for the partitions
    /// [`trained_partitions`] gives them, balanced, each at a version past any it had, partition 0
    /// past the untrained origin's. Every centroid the model held stays readable for entries coded
    /// against it, and slots past the trained ones are retired, keeping their tags until the
    /// rebuild writes their directory rows: a vacant slot has none to write.
    fn rebuilt(&self, sample: &[Vec<f32>], vectors: usize) -> Model {
        let old = &self.model;
        let eta = sample.first().map_or(0.0, |v| self.eta(v.len()));
        let centroids = balance(sample, kmeans(sample, trained_partitions(vectors), TRAIN_ITERATIONS, eta), vectors, eta);
        let trained = centroids.len();
        let mut model = Model { older: old.older.clone(), eta, ..Model::default() };
        for (p, c) in old.centroids.iter().enumerate() {
            model.older.insert((p as i64, old.versions[p]), c.clone());
        }
        for p in 0..trained.max(old.centroids.len()) {
            let (centroid, version, state, tag) = match centroids.get(p) {
                Some(c) => (c.clone(), if p < old.centroids.len() || p == 0 { old.version(p as i64) + 1 } else { 0 }, State::Live, 0),
                None => (old.centroids[p].clone(), old.versions[p], State::Retired, old.tags[p]),
            };
            model.squares.push(dot32(&centroid, &centroid));
            model.tiles.set(p, &centroid);
            model.centroids.push(centroid);
            model.versions.push(version);
            model.states.push(state);
            model.tags.push(tag);
        }
        model
    }

    /// The job is written: count it, and survey again the partitions it changed before choosing
    /// the next.
    fn finish_job(&mut self, job: Job) -> Result<()> {
        JOBS.fetch_add(1, Ordering::Relaxed);
        self.jobs += 1;
        self.saved = None;
        let run = self.run.as_mut().ok_or_else(|| error("maintenance without a run"))?;
        run.budget = run.budget.saturating_sub(1);
        let mut dirty = std::mem::take(&mut self.dirty);
        match job {
            Job::Redo => {
                let settled = std::mem::take(&mut self.settling);
                SETTLED.fetch_add(settled.len(), Ordering::Relaxed);
                for rowid in settled {
                    run.redo.batch.remove(&rowid);
                }
            }
            job => dirty.push(job_partition(job)),
        }
        dirty.sort_unstable();
        dirty.dedup();
        if std::env::var_os("IVF_RQ_TRACE").is_some() {
            eprintln!("upkeep: {} partitions, job {job:?}, dirty {dirty:?}", self.model.centroids.len());
        }
        self.upkeep = Upkeep::Survey(Surveying::Some { pending: dirty.into(), walk: Walk::Seek });
        Ok(())
    }

    /// The next job of the run, or none, ending the run, when its budget is spent or nothing is due.
    fn next_job(&mut self) -> Result<Option<Upkeep>> {
        // Another connection's rebuild writes every row of the index: maintenance starts nothing
        // beside it, so the transactions that wrote the index end.
        if self.rebuild_elsewhere() {
            return Ok(self.end_run());
        }
        let run = self.run.as_ref().ok_or_else(|| error("maintenance without a run"))?;
        let late = run.until.is_some_and(|until| self.jobs > 0 && std::time::Instant::now() >= until);
        // A rebuild due comes first, leaving every rowid with redo rows to its settle. A step of
        // OPTIMIZE INDEX that announced one it cannot claim does nothing else: the writes left to
        // redo meanwhile keep coming, and the rebuild makes every job again.
        if run.budget > 0 && !late && self.rebuild_due(&run.survey) {
            if self.claim(Job::Rebuild) {
                self.save_model();
                return Ok(Some(Upkeep::Rebuild { phase: Rebuilding::Rowids { walk: Walk::Seek, rowids: Vec::new() }, steps: VecDeque::new() }));
            }
            if self.draining.get() {
                return Ok(self.end_run());
            }
        }
        let run = self.run.as_ref().ok_or_else(|| error("maintenance without a run"))?;
        // Then the redo rows, a batch at a time. A run reads one batch whatever its budget, so even
        // a run that does no job, as the first step of OPTIMIZE INDEX, knows whether any are left.
        if !late && settles() {
            let rowids: Vec<i64> = run.redo.batch.keys().take(MOVE_BATCH).copied().collect();
            if !rowids.is_empty() && run.budget > 0 {
                return Ok(Some(Upkeep::Settle { rowids, at: 0, stage: Settling::Vector, get: Get::Seek, steps: VecDeque::new() }));
            }
            if rowids.is_empty() && !run.redo.done && (run.budget > 0 || run.redo.reads == 0) {
                return Ok(Some(Upkeep::Redo { walk: Walk::Seek, last: None, read: 0 }));
            }
        }
        let job = if run.budget == 0 || late { None } else { self.choose(&run.survey) };
        let Some(job) = job else {
            return Ok(self.end_run());
        };
        let partition = job_partition(job);
        let mut part = run.survey.part(partition);
        // The job takes up the marks splits left on its partition: a live one checks every block
        // again, from its first, and the job's writes remove the marks.
        let marks = run.survey.marks.get(&partition).cloned().unwrap_or_default();
        if !marks.is_empty() && part.state == State::Live {
            part.move_next = 0;
            part.move_end = part.next;
        }
        self.marks = marks;
        Ok(Some(Upkeep::Read { job, part, stage: Stage::Blocks, walk: Walk::Seek, get: Get::Seek, rows: Vec::new() }))
    }

    /// End the run: the partitions it leaves work due in are the next statements' to survey.
    fn end_run(&mut self) -> Option<Upkeep> {
        if let Some(run) = self.run.take() {
            self.redo_left = run.redo.left();
            self.leave_due(&run);
        }
        None
    }

    /// Whether a survey of every partition found the index holding four times the vectors its
    /// partitions were trained for, at least [`BULK_AT`].
    fn rebuild_due(&self, survey: &Survey) -> bool {
        survey.vectors.is_some_and(|vectors| vectors as usize >= BULK_AT && 4 * self.model.live() < trained_partitions(vectors as usize))
    }

    /// The partitions `run` read that it leaves work due in, its jobs spent, are the next
    /// statements' to survey; those it leaves none in no longer are. A run that surveyed every
    /// partition says whether a rebuild is due.
    fn leave_due(&self, run: &Run) {
        let settled = self.settled(&run.survey);
        let read: Vec<(i64, bool)> = run.survey.read.iter().map(|p| (*p, self.choose_among(&run.survey, &BTreeSet::from([*p]), settled).is_some())).collect();
        let rebuild = run.survey.vectors.is_some().then(|| self.rebuild_due(&run.survey));
        let mut shared = self.shared.lock().expect("index state");
        if let Some(rebuild) = rebuild {
            shared.rebuild_due = rebuild;
        }
        for (p, due) in read {
            match due {
                true => shared.due.insert(p),
                false => shared.due.remove(&p),
            };
        }
    }

    /// The job the survey's partitions most need, in order: a move (a block marked moving, or a
    /// retiring partition's tail), a retirement whose moves are done, a pack of the longest tail of
    /// at least [`PACK_AT`], a compaction of the block holding the most stale copies, at least
    /// [`COMPACT_AT`], the retirement of a partition too small to keep, a split of the largest
    /// partition past the bound.
    fn choose(&self, survey: &Survey) -> Option<Job> {
        let settled = self.settled(survey);
        // Under MVCC a job another transaction's write would beat at commit is left for later.
        let mut read = survey.read.clone();
        loop {
            let job = self.choose_among(survey, &read, settled)?;
            if self.claim(job) {
                return Some(job);
            }
            read.remove(&job_partition(job));
        }
    }

    /// The partitions whose rows a job writes that another transaction's maintenance may write
    /// too, by the key [`Writes`] records them under: its partition's, beside the slot a split
    /// opens, and for a rebuild every partition. The marks a split leaves its neighbours are rows
    /// no other job writes, so it claims none of them.
    fn claims(&self, job: Job) -> Vec<i64> {
        match job {
            Job::Rebuild => (0..(self.model.centroids.len() as i64).max(1)).collect(),
            job => vec![job_partition(job)],
        }
    }

    /// Whether a job may write the rows of its claims, claiming them if so: under MVCC, no other
    /// transaction's job holds one, and no job committed a write to one that this cursor's
    /// snapshot does not see, where this job's first write would meet it. The check and the claim
    /// are made under one lock, so no two transactions' jobs both find a partition free. A split
    /// also claims the slot it opens: the first retired or vacant slot, or past the last partition,
    /// that is free as its other rows are, so concurrent splits open different slots. Writes of
    /// the table's rows are no bar: they write fresh rows, and the rows of a vector a job moves,
    /// which the engine refuses at the write, so the job is undone and the writer's change left to
    /// maintenance. The record is this process's; under WAL the one writer holds every row. A
    /// rebuild is claimed only where no other transaction has written the index unseen
    /// ([`Writes::quiet`]); a step of OPTIMIZE INDEX that cannot claim it announces it.
    fn claim(&self, job: Job) -> bool {
        let claims = self.claims(job);
        let count = self.model.centroids.len() as i64;
        let mut slots = (0..count).filter(|q| self.model.state(*q) == State::Retired).chain(count.max(1)..1 << PARTITION_BITS);
        let shared = self.sharing.as_ref().filter(|_| self.concurrent).and_then(|sharing| sharing.snapshot.map(|snapshot| (sharing, snapshot)));
        let Some((sharing, snapshot)) = shared else {
            if let Job::Split(_) = job {
                self.opening.set(slots.next());
            }
            return true;
        };
        let me = sharing.key();
        let mut writes = sharing.writes.lock().expect("index writes");
        writes.settle(|| sharing.clock.now());
        let free = claims.iter().all(|p| writes.free(*p, snapshot, me));
        if let Job::Rebuild = job {
            // Every row the rebuild writes is as the last writer left it, seen, and none is written
            // after the claim, which marks the writer rebuilding in the same lock.
            if !free || !writes.quiet(snapshot, me) {
                if self.stepped {
                    writes.rebuild = Some(Announced { owner: me, connection: sharing.connection.clone(), renewed: std::time::Instant::now() });
                }
                self.draining.set(self.stepped);
                return false;
            }
            if writes.rebuild.as_ref().is_some_and(|rebuild| rebuild.owner == me) {
                writes.rebuild = None;
            }
        } else if !free {
            return false;
        }
        let mut claimed = claims;
        if let Job::Split(_) = job {
            let Some(slot) = slots.find(|q| writes.free(*q, snapshot, me)) else {
                return false;
            };
            self.opening.set(Some(slot));
            claimed.push(slot);
        }
        let writer = writes.open.entry(me).or_insert_with(|| Writer::new(sharing.connection.clone()));
        writer.jobs.extend(claimed);
        writer.rebuilding |= matches!(job, Job::Rebuild);
        true
    }

    /// Whether another connection's rebuild holds writes of the index to redo (see
    /// [`Writes::rebuild_elsewhere`]).
    fn rebuild_elsewhere(&self) -> bool {
        self.sharing.as_ref().filter(|_| self.concurrent).is_some_and(|sharing| sharing.writes.lock().expect("index writes").rebuild_elsewhere(sharing.key()))
    }

    /// Whether a job of this cursor could claim the partitions `claims` now, claiming nothing.
    fn claimable(&self, claims: &[i64]) -> bool {
        let Some((sharing, snapshot)) = self.sharing.as_ref().filter(|_| self.concurrent).and_then(|sharing| sharing.snapshot.map(|snapshot| (sharing, snapshot))) else {
            return true;
        };
        let mut writes = sharing.writes.lock().expect("index writes");
        writes.settle(|| sharing.clock.now());
        claims.iter().all(|p| writes.free(*p, snapshot, sharing.key()))
    }

    /// Whether no partition is moving: none the survey read, and none a run has found moving.
    fn settled(&self, survey: &Survey) -> bool {
        survey.parts.values().all(|part| !part.moving()) && survey.marks.is_empty() && self.shared.lock().expect("index state").moving.is_empty()
    }

    /// The job [`Self::choose`] picks among `partitions`, which the survey read: a partition too
    /// small to keep is retired only once no partition is moving, which `settled` says.
    fn choose_among(&self, survey: &Survey, partitions: &BTreeSet<i64>, settled: bool) -> Option<Job> {
        let read = || partitions.iter().copied();
        let live = |p: i64| self.model.state(p) == State::Live && survey.part(p).state == State::Live;
        // A tail long enough to stop a survey's count is packed before anything else: queries
        // read a tail entry by entry, and moves keep adding to their targets' tails.
        if let Some(p) = read().filter(|p| live(*p) && survey.tail(*p) >= SURVEYED_TAIL).max_by_key(|p| (survey.tail(*p), -*p)) {
            return Some(Job::Pack(p));
        }
        if let Some(p) = read().find(|p| survey.moving(*p) || survey.part(*p).state != State::Live && survey.tail(*p) > 0) {
            return Some(Job::Move(p));
        }
        if let Some(p) = read().find(|p| survey.part(*p).state == State::Retiring) {
            return Some(Job::Retire(p));
        }
        if let Some(p) = read().filter(|p| live(*p) && survey.tail(*p) >= PACK_AT).max_by_key(|p| (survey.tail(*p), -*p)) {
            return Some(Job::Pack(p));
        }
        if let Some((block, _)) = read().flat_map(|p| survey.stale_in(p)).filter(|(block, count)| *count >= COMPACT_AT && live(partition_of(*block))).max_by_key(|(block, count)| (*count, -*block)) {
            return Some(Job::Compact(block));
        }
        if settled && self.model.live() > 1 {
            if let Some(p) = read().find(|p| live(*p) && survey.live(*p) < self.retire_bound()) {
                return Some(Job::Retire(p));
            }
        }
        let size = |p: i64| survey.part(p).size + survey.tail(p) as i64;
        let bound = self.split_bound();
        read().filter(|p| live(*p) && size(*p) >= bound.max(survey.part(*p).retry)).max_by_key(|p| (size(*p), -*p)).map(Job::Split)
    }

    /// The live partitions nearest a partition's current centroid, which a split of it marks moving.
    fn neighbours(&self, partition: i64) -> Vec<i64> {
        let Some(centre) = self.model.centroids.get(partition as usize) else {
            return Vec::new();
        };
        let mut near: Vec<(f32, i64)> = (0..self.model.centroids.len() as i64)
            .filter(|p| *p != partition && self.model.state(*p) == State::Live)
            .map(|p| (l2(centre, &self.model.centroids[p as usize]), p))
            .collect();
        near.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        near.into_iter().take(NEIGHBOURS).map(|(_, p)| p).collect()
    }

    /// Merge a partition's current tail entries into its open block and write them as blocks from
    /// there on, give the entries coded against a superseded centroid fresh tail entries from their
    /// vectors, and remove every tail entry read. The partition's bookkeeping is written first: it
    /// claims the partition.
    fn plan_pack(&mut self, partition: i64, mut part: Part, sorted: Sorted, vectors: Vec<Vec<f32>>) -> Result<VecDeque<Step>> {
        let mut steps = removals(&sorted.removed);
        steps.extend(kills(&sorted.killed));
        let mut live = sorted.live;
        live.sort_unstable_by_key(|e| e.rowid);
        let version = self.model.version(partition);
        // Entries already in the open block keep their row when they land in it again.
        let opened_here: std::collections::HashSet<(i64, i64)> = sorted.kept.iter().copied().collect();
        if sorted.removed.iter().any(|l| matches!(l, Location::Block(_))) {
            part.next -= 1;
            part.size -= sorted.from_blocks;
        }
        part.open = 0;
        for chunk in live.chunks(BLOCK) {
            let key = block_key(partition, part.next)?;
            steps.push_back(put(PARTITIONS, key, codes_record(version, &pack(chunk)?)?));
            for e in chunk {
                if !opened_here.contains(&(e.rowid, key)) {
                    steps.push_back(put(VECTORS, e.rowid, record(&[Value::from_i64(Location::Block(key).encode())])?));
                }
            }
            part.next += 1;
            part.open = if chunk.len() < BLOCK { chunk.len() as i64 } else { 0 };
        }
        part.size += live.len() as i64;
        if let Some(rotation) = vectors.first().map(|v| self.rotation(v.len())) {
            for coded in self.model.encode_each(&rotation, &sorted.recode, &vectors) {
                let (target, written) = tail_writes(coded)?;
                steps.extend(written);
                self.dirty.push(target);
            }
        }
        RECODED.fetch_add(sorted.recode.len(), Ordering::Relaxed);
        PACKS.fetch_add(1, Ordering::Relaxed);
        steps.push_front(part_step(partition, part)?);
        Ok(steps)
    }

    /// The first half of a split: 2-means over a sample of the partition's members gives it a new
    /// centroid version and opens a partition in the slot its claim took. Only centroids,
    /// directory rows, bookkeeping and marks are written: the partition is marked moving and each
    /// of its nearest live neighbours gets a mark, which the neighbour's next job takes up, and
    /// moves recode their entries block by block. A split whose smaller half would take under a
    /// sixteenth of the sample is not made; the partition is tried again once it has doubled. The
    /// partition's bookkeeping is written first: it claims the partition.
    fn plan_split(&mut self, partition: i64, mut part: Part, sorted: Sorted, vectors: &[Vec<f32>]) -> Result<VecDeque<Step>> {
        let started = std::time::Instant::now();
        let eta = vectors.first().map_or(0.0, |v| self.eta(v.len()));
        let Some([kept, split]) = halves(vectors, eta) else {
            part.retry = 2 * sorted.members.max(self.split_bound());
            return Ok(VecDeque::from([part_step(partition, part)?]));
        };
        let neighbours = self.neighbours(partition);
        self.save_model();
        // The untrained origin is partition 0's version 0, so its first centroid is version 1.
        let version = self.model.version(partition) + 1;
        let opened = self.opening.take().ok_or_else(|| error("a split chosen without the slot it opens"))?;
        // A retired slot's next centroid is past its last; a slot no split has held starts at 0.
        let opened_version = match self.model.tag(opened) {
            0 => 0,
            _ => self.model.version(opened) + 1,
        };
        part.move_next = 0;
        part.move_end = part.next;
        part.open = 0;
        part.retry = 0;
        let (kept_row, kept_tag) = directory_step(partition, version, State::Live)?;
        let (opened_row, opened_tag) = directory_step(opened, opened_version, State::Live)?;
        let mut steps = VecDeque::from([
            part_step(partition, part)?,
            kept_row,
            put(CENTROIDS, centroid_key(partition, version)?, centroid_record(&kept)?),
            // A retired slot holds no block: its retirement moved every entry out and removed them.
            part_step(opened, Part::default())?,
            opened_row,
            put(CENTROIDS, centroid_key(opened, opened_version)?, centroid_record(&split)?),
        ]);
        for neighbour in neighbours {
            if neighbour == opened {
                continue;
            }
            steps.push_back(put(PARTITIONS, mark_key(neighbour, opened)?, partition_record([Value::from_i64(partition)])?));
            self.dirty.push(neighbour);
        }
        let model = Arc::make_mut(&mut self.model);
        model.eta = eta;
        model.place(partition as usize, version, kept);
        model.place(opened as usize, opened_version, split);
        model.states[opened as usize] = State::Live;
        model.tags[partition as usize] = kept_tag;
        model.tags[opened as usize] = opened_tag;
        self.dirty.push(opened);
        let micros = started.elapsed().as_micros() as usize;
        SPLITS.fetch_add(1, Ordering::Relaxed);
        SPLIT_MICROS.fetch_add(micros, Ordering::Relaxed);
        SPLIT_MICROS_MAX.fetch_max(micros, Ordering::Relaxed);
        Ok(steps)
    }

    /// Check one block marked moving, or a batch of a retiring partition's tail: an entry now
    /// nearest another live partition is recoded into that partition's tail, and one that stays is
    /// recoded against the partition's current centroid when its block was coded against an
    /// earlier one. A block nothing leaves and nothing changes in is not rewritten. The partition's
    /// bookkeeping is written first: it claims the partition.
    fn plan_move(&mut self, partition: i64, mut part: Part, sorted: Sorted, vectors: Vec<Vec<f32>>) -> Result<VecDeque<Step>> {
        let current = self.model.version(partition);
        let from_block = part.moving();
        let key = block_key(partition, part.move_next)?;
        if from_block {
            part.move_next += 1;
        }
        let rotation = vectors.first().map(|v| self.rotation(v.len()));
        let mut steps = VecDeque::new();
        let mut staying = Vec::new();
        let mut recoded = 0;
        let mut moved = 0;
        let nearest = nearest_all_in(&self.model, &vectors);
        for ((entry, vector), nearest) in sorted.live.into_iter().zip(&vectors).zip(nearest) {
            if from_block && nearest as i64 == partition && self.model.state(partition) == State::Live {
                if sorted.version == current {
                    staying.push(entry);
                    continue;
                }
                let centroid = self.model.centroids.get(partition as usize).ok_or_else(|| error("a live partition has no centroid"))?;
                let residual: Vec<f32> = vector.iter().zip(centroid).map(|(a, b)| a - b).collect();
                let rotation = rotation.as_ref().ok_or_else(|| error("a recoded entry has no vector"))?;
                let fresh = code(rotation, entry.rowid, residual);
                steps.push_back(put(VECTORS, fresh.rowid, record(&[Value::from_i64(Location::Block(key).encode())])?));
                staying.push(fresh);
                recoded += 1;
            } else {
                let rotation = rotation.as_ref().ok_or_else(|| error("a moved entry has no vector"))?;
                let (target, written) = tail_writes(self.model.encode_near(rotation, entry.rowid, vector, nearest))?;
                steps.extend(written);
                self.dirty.push(target);
                moved += 1;
            }
        }
        steps.extend(kills(&sorted.killed));
        if from_block {
            let dropped = sorted.from_blocks - staying.len() as i64 - moved;
            if moved + dropped + recoded > 0 {
                steps.push_front(match staying.is_empty() {
                    true => remove(PARTITIONS, key),
                    false => put(PARTITIONS, key, codes_record(current, &pack(&staying)?)?),
                });
                part.size = (part.size - moved - dropped).max(0);
            }
        } else {
            steps.extend(removals(&sorted.removed));
        }
        MOVES.fetch_add(1, Ordering::Relaxed);
        RECODED.fetch_add((moved + recoded) as usize, Ordering::Relaxed);
        steps.push_front(part_step(partition, part)?);
        Ok(steps)
    }

    /// Rewrite a block without the stale copies it holds, or remove it when none of its entries is
    /// live. The live entries stay as they are, under the centroid version they were coded against,
    /// so their vectors' rows still name the block. The partition's bookkeeping is written first: it
    /// claims the partition.
    fn plan_compact(&mut self, block: i64, mut part: Part, sorted: Sorted) -> Result<VecDeque<Step>> {
        if sorted.buried.is_empty() {
            return Err(*error("a dead row names a block that holds no stale copy"));
        }
        let partition = partition_of(block);
        let staying = sorted.live;
        let mut steps = VecDeque::from([match staying.is_empty() {
            true => remove(PARTITIONS, block),
            false => put(PARTITIONS, block, codes_record(sorted.version, &pack(&staying)?)?),
        }]);
        steps.extend(kills(&sorted.killed));
        part.size = (part.size - sorted.buried.len() as i64 - sorted.killed.len() as i64).max(0);
        // The open block is the partition's last; it stays open with the entries it keeps.
        if part.open > 0 && block == block_key(partition, part.next - 1)? {
            part.open = staying.len() as i64;
        }
        COMPACTS.fetch_add(1, Ordering::Relaxed);
        steps.push_front(part_step(partition, part)?);
        Ok(steps)
    }

    /// Start retiring a live partition: no entry is coded into it any longer, and its blocks are
    /// marked moving, so moves recode its entries into the live partitions nearest them while
    /// queries still probe it. A retiring partition whose moves are done is retired: emptied, never
    /// probed, its slot free for the next split. Its bookkeeping is written first, claiming it,
    /// then its directory row, from which every cursor learns its state.
    fn plan_retire(&mut self, partition: i64, mut part: Part) -> Result<VecDeque<Step>> {
        self.save_model();
        let state = match part.state {
            State::Live => {
                part.move_next = 0;
                part.move_end = part.next;
                State::Retiring
            }
            _ => {
                part.size = 0;
                part.open = 0;
                State::Retired
            }
        };
        part.state = state;
        let model = Arc::make_mut(&mut self.model);
        *model.states.get_mut(partition as usize).ok_or_else(|| error("a retirement names a partition the model does not hold"))? = state;
        let (directory_row, tag) = directory_step(partition, model.version(partition), state)?;
        model.tags[partition as usize] = tag;
        RETIRES.fetch_add(1, Ordering::Relaxed);
        Ok(VecDeque::from([part_step(partition, part)?, directory_row]))
    }
}

/// Whether a step writes a mark, which no job but its partition's next touches.
fn writes_mark(step: &Step) -> bool {
    matches!(step, Step::Put { store: PARTITIONS, rowid, .. } if is_mark(*rowid))
}

/// The write of a partition's bookkeeping, under a fresh version.
fn part_step(partition: i64, part: Part) -> Result<Step> {
    Ok(put(PARTITIONS, part_key(partition)?, Part { version: generation(), ..part }.record()?))
}

/// The steps that remove the blocks and tail entries a job read.
fn removals(removed: &[Location]) -> VecDeque<Step> {
    removed
        .iter()
        .map(|l| match l {
            Location::Block(key) => remove(PARTITIONS, *key),
            Location::Tail(key) => remove(PARTITIONS, *key),
        })
        .collect()
}

/// The survey a run starts with: every partition, or those it starts from.
fn surveying(run: &mut Run) -> Upkeep {
    Upkeep::Survey(match run.all {
        true => Surveying::All { partition: 0, walk: Walk::Seek },
        false => Surveying::Some { pending: std::mem::take(&mut run.first).into(), walk: Walk::Seek },
    })
}

/// The rowid a settle's step writes for: its redo row's, its vector's, or its tail entry's or dead
/// row's.
fn settled_rowid(step: &Step) -> i64 {
    let (Step::Put { store, rowid, .. } | Step::Remove { store, rowid, .. }) = step;
    match *store {
        REDO => rowid >> REDO_BITS,
        PARTITIONS => rowid & ((1 << ROWID_BITS) - 1),
        _ => *rowid,
    }
}

/// The removals of the vectors' rows of the live codes a job kills.
fn kills(killed: &[i64]) -> VecDeque<Step> {
    #[cfg(any(test, feature = "test_helper"))]
    KILLS.with(|count| count.set(count.get() + killed.len()));
    killed.iter().map(|rowid| remove(VECTORS, *rowid)).collect()
}

fn job_partition(job: Job) -> i64 {
    match job {
        Job::Pack(p) | Job::Split(p) | Job::Move(p) | Job::Retire(p) => p,
        Job::Compact(block) => partition_of(block),
        Job::Rebuild | Job::Redo => 0,
    }
}

/// A group's screen: its members' fast-scan sums, gains and slacks, whether it was fast-scanned,
/// and the members whose raised 1-bit estimates reached the bar it was screened against.
struct Screen {
    sums: [u32; GROUP],
    gains: [f32; GROUP],
    slacks: [f32; GROUP],
    left: u32,
    scanned: bool,
}

/// Estimate a block's entries from their 1-bit codes, each group in one fast-scan pass (a sparse
/// group, a tail entry above all, summed exactly), and score from its 7-bit code, where the block
/// lies, each entry whose estimate raised by its error bound reaches the bar of the `keep` best
/// 7-bit estimates so far. A stale copy the partition's dead rows name is skipped before it can
/// raise the bar.
fn score_block(query: &mut Query, payload: &[u8], centre: f64, source: Location) -> Result<()> {
    let mut screens = std::mem::take(&mut query.screens);
    screens.clear();
    let scored = screen_block(query, payload, centre, &mut screens).and_then(|()| refine_block(query, payload, centre, source, &screens));
    query.screens = screens;
    scored
}

/// [`score_block`]'s first half: each group of the block screened against the bar as it stands,
/// its screen pushed to `screens`, and the rowids and 7-bit codes of the members that reach the
/// bar started on their way to the cache.
fn screen_block(query: &Query, payload: &[u8], centre: f64, screens: &mut Vec<Screen>) -> Result<()> {
    let count = block_count(payload)?;
    query.scanned.set(query.scanned.get() + count);
    let layout = Layout::new(count, query.rotated.len() / 8);
    if payload.len() != layout.len() {
        return Err(*error("block length differs from its count"));
    }
    let bound = query.bound(centre);
    for group in 0..layout.groups() {
        let first = group * GROUP;
        let members = GROUP.min(count - first);
        tally(&SCANNED, members);
        let scanned = members >= SCAN_MEMBERS;
        let mut screen = Screen { sums: [0; GROUP], gains: [0.0; GROUP], slacks: [0.0; GROUP], left: u32::MAX >> (GROUP - members), scanned };
        // Among named rows, a member outside them is dropped before anything of it is read but
        // its rowid, and a group holding none of them is not scanned at all.
        if let Some(allow) = &query.allow {
            for slot in 0..members {
                if !allow.has(i64_at(payload, layout.rowids() + 8 * (first + slot))) {
                    screen.left &= !(1 << slot);
                }
            }
            query.admitted.set(query.admitted.get() + screen.left.count_ones() as usize);
            if screen.left == 0 {
                screens.push(screen);
                continue;
            }
        }
        for slot in 0..members {
            screen.gains[slot] = f32_at(payload, layout.gains() + 4 * (first + slot));
            screen.slacks[slot] = f32_at(payload, layout.slacks() + 4 * (first + slot));
        }
        // A scanned group's members are tested together against the bar as it stands; those that
        // reach it are tested again against the bar as it stands when they are refined.
        if scanned {
            scan_group(&payload[layout.scan() + group * layout.group_bytes()..][..layout.group_bytes()], &query.scan.bytes, &mut screen.sums);
            screen.left &= reaching(&screen.sums, &screen.gains, &screen.slacks, &bound);
        }
        let mut ahead = screen.left;
        while ahead != 0 {
            let n = first + ahead.trailing_zeros() as usize;
            ahead &= ahead - 1;
            prefetch(&payload[layout.rowids() + 8 * n..][..8]);
            prefetch(&payload[layout.extras() + n * layout.extra_bytes()..][..layout.extra_bytes()]);
        }
        screens.push(screen);
    }
    Ok(())
}

/// [`score_block`]'s second half: each member the block's `screens` kept, tested again against the
/// bar as it stands, and scored from its 7-bit code when it still reaches it.
fn refine_block(query: &mut Query, payload: &[u8], centre: f64, source: Location, screens: &[Screen]) -> Result<()> {
    let layout = Layout::new(block_count(payload)?, query.rotated.len() / 8);
    let screened = match source {
        Location::Block(key) if !query.dead.is_empty() => Some(key),
        _ => None,
    };
    let mut bound = query.bound(centre);
    for (group, screen) in screens.iter().enumerate() {
        let first = group * GROUP;
        let codes = &payload[layout.scan() + group * layout.group_bytes()..][..layout.group_bytes()];
        let (sums, gains, slacks, scanned) = (&screen.sums, &screen.gains, &screen.slacks, screen.scanned);
        let mut left = screen.left;
        let exact = |slot: usize| {
            #[cfg(any(test, feature = "test_helper"))]
            EXACT_SUMS.with(|count| count.set(count.get() + 1));
            exact_sum(codes, &query.scan.exact, slot)
        };
        while left != 0 {
            let slot = left.trailing_zeros() as usize;
            left &= left - 1;
            let n = first + slot;
            let (gain, slack) = (gains[slot] as f64, slacks[slot] as f64);
            let reach = bound.spread * slack;
            // A scanned member's fast-scan sum lies within the quantization's error of its exact
            // sum: a member that clears the bar by more than twice that error, in the estimate's
            // terms, can't be dropped by the exact test, and its fast-scan sum serves its 7-bit
            // estimate; one nearer the bar, or in a group too small to scan, is summed exactly.
            let signed = match scanned {
                true => {
                    let raised = bound.raised(gain, slack, sums[slot]);
                    if raised < bound.bar {
                        continue;
                    }
                    (raised - 4.0 * gain * bound.error >= bound.bar).then(|| bound.step * sums[slot] as f64 + bound.base)
                }
                false => Some(exact(slot)),
            };
            let (signed, tested) = match signed {
                Some(signed) if scanned => (Some(signed), true),
                signed => (signed, false),
            };
            if !tested && signed.is_some_and(|signed| centre + gain * (2.0 * signed - bound.sum) + reach < bound.bar) {
                continue;
            }
            tally(&CANDIDATES, 1);
            let rowid = i64_at(payload, layout.rowids() + 8 * n);
            if screened.is_some_and(|key| query.dead.contains(&(rowid, key))) || !query.pending.is_empty() && query.pending.contains(&rowid) {
                continue;
            }
            let signed = match signed {
                Some(signed) => signed,
                None => {
                    let signed = exact(slot);
                    if centre + gain * (2.0 * signed - bound.sum) + reach < bound.bar {
                        continue;
                    }
                    signed
                }
            };
            tally(&REFINED, 1);
            #[cfg(any(test, feature = "test_helper"))]
            QUERY_REFINES.with(|count| count.set(count.get() + 1));
            let extra = &payload[layout.extras() + n * layout.extra_bytes()..][..layout.extra_bytes()];
            let lower = lower_product(&query.rotated, &extra[4..]);
            let estimate = centre + f32_at(extra, 0) as f64 * refined_product(signed, lower, query.sum);
            // Kept only where it is among the `keep` best so far: an entry the 1-bit bound let
            // through and the 7-bit estimate turns away changes nothing.
            let entry = Ordered(-estimate, rowid);
            if query.estimates.len() < query.keep {
                query.estimates.push(entry);
                query.entered += 1;
            } else if let Some(mut worst) = query.estimates.peek_mut().filter(|worst| entry < **worst) {
                *worst = entry;
                query.entered += 1;
            }
            bound.bar = query.bar();
        }
    }
    Ok(())
}

/// What [`check`] found of an index: what it holds, and each way it disagrees with its table or
/// with itself, the first [`CHECK_FINDINGS`] of them, with how many there were in all.
#[derive(Debug, Default, Clone)]
pub struct Check {
    /// The table's rows with a vector, each of which the index must hold once.
    pub rows: u64,
    pub partitions: u64,
    pub blocks: u64,
    pub tail_entries: u64,
    /// The copies of codes blocks still hold for vectors since moved, changed or deleted.
    pub stale_copies: u64,
    /// The live codes coded again from their rows' vectors and compared.
    pub codes: u64,
    /// The rows with redo rows, which the index leaves to maintenance to code afresh from the table.
    pub pending: u64,
    /// The marks splits left on partitions whose blocks their next jobs are to check again.
    pub marks: u64,
    pub findings: Vec<String>,
    pub findings_total: u64,
}

/// The findings a [`Check`] keeps word of.
pub const CHECK_FINDINGS: usize = 64;

impl Check {
    /// Whether the index agrees with its table and with itself.
    pub fn consistent(&self) -> bool {
        self.findings_total == 0
    }

    fn find(&mut self, finding: String) {
        self.findings_total += 1;
        if self.findings.len() < CHECK_FINDINGS {
            self.findings.push(finding);
        }
    }
}

/// Check the ivf_rq index `index` of the main database against its table, on `connection`, in its
/// open transaction or else in one of its own: that each row with a vector has one live code, where
/// the vector's row in the index says, coded from the row's vector against the centroid version it
/// names; that every other copy a block holds is on its vector's dead row, and every dead row names
/// a block holding a copy; that each partition's bookkeeping counts its blocks, and a retired one
/// holds none. A row with redo rows is maintenance's to code afresh: whatever code it has is held as
/// any other, and its table row is not compared with it. It reads the whole index and each indexed
/// row once, and holds a location per row.
pub fn check(connection: &Arc<Connection>, index: &str) -> Result<Check> {
    let own = connection.get_auto_commit();
    if own {
        connection.execute(if connection.mv_store().is_some() { "BEGIN CONCURRENT" } else { "BEGIN" })?;
    }
    let checked = Checker::new(connection, index).and_then(Checker::run);
    if own {
        connection.execute("ROLLBACK")?;
    }
    checked
}

/// A vector's row in the index as [`check`] holds it.
struct Indexed {
    location: Location,
    /// Whether the table has the row, with a vector.
    in_table: bool,
    /// Whether a partition holds its code where `location` says.
    found: bool,
}

/// A partition's rows as [`check`] reads them, in key order.
#[derive(Default)]
struct Rows {
    partition: i64,
    part: Option<Part>,
    /// Rowid -> the blocks its dead row names.
    dead: HashMap<i64, Vec<i64>>,
    /// Block key -> the rowids of its entries.
    blocks: HashMap<i64, Vec<i64>>,
    tails: usize,
}

struct Checker<'c> {
    connection: &'c Arc<Connection>,
    table: String,
    column: String,
    index: String,
    check: Check,
    indexed: HashMap<i64, Indexed>,
    /// The rows with redo rows.
    pending: HashSet<i64>,
    centroids: HashMap<(i64, i64), Vec<f32>>,
    /// Each partition's directory row, taken off as its rows are checked.
    directory: HashMap<i64, Directory>,
    rotation: Option<Rotation>,
    vector: crate::Statement,
}

fn quoted_name(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn each_row(connection: &Arc<Connection>, sql: &str, mut row: impl FnMut(&[Value]) -> Result<()>) -> Result<()> {
    let mut statement = connection.prepare(sql)?;
    statement.run_with_row_callback(|found| row(&found.get_values().cloned().collect::<Vec<_>>()))
}

fn integer_value(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(n)) => Ok(*n),
        _ => Err(LimboError::Corrupt(format!("ivf_rq: {value:?} where the index holds an integer"))),
    }
}

impl<'c> Checker<'c> {
    fn new(connection: &'c Arc<Connection>, index: &str) -> Result<Self> {
        let mut table = None;
        each_row(connection, &format!("SELECT tbl_name FROM sqlite_schema WHERE type = 'index' AND name = '{}'", index.replace('\'', "''")), |row| {
            table = row.first().and_then(|v| v.to_text().map(str::to_string));
            Ok(())
        })?;
        let table = table.ok_or_else(|| LimboError::InvalidArgument(format!("no index named {index}")))?;
        let (column, method) = connection.with_schema(crate::MAIN_DB_ID, |schema| {
            schema.get_index(crate::namespace::NamespaceId::ROOT, &table, index).map(|found| {
                (found.columns.first().map(|c| c.name.clone()), found.index_method.as_ref().map(|m| m.definition().method_name.to_string()))
            })
        })
        .ok_or_else(|| LimboError::InvalidArgument(format!("no index named {index}")))?;
        if method.as_deref() != Some(IVF_RQ_INDEX_METHOD_NAME) {
            return Err(LimboError::InvalidArgument(format!("{index} is not an ivf_rq index")));
        }
        let column = column.ok_or_else(|| error("index has no column"))?;
        let vector = connection.prepare(format!("SELECT {} FROM {} WHERE rowid = ?1", quoted_name(&column), quoted_name(&table)))?;
        Ok(Self { connection, table, column, index: index.to_string(), check: Check::default(), indexed: HashMap::new(), pending: HashSet::new(), centroids: HashMap::new(), directory: HashMap::new(), rotation: None, vector })
    }

    fn store(&self, suffix: &str) -> String {
        quoted_name(&format!("__turso_internal_{}_{suffix}", self.index))
    }

    fn run(mut self) -> Result<Check> {
        let connection = self.connection;
        let mut pending = HashSet::new();
        each_row(connection, &format!("SELECT rowid FROM {}", self.store("redo")), |row| {
            pending.insert(integer_value(&row[0])? >> REDO_BITS);
            Ok(())
        })?;
        self.check.pending = pending.len() as u64;
        self.pending = pending;
        let mut indexed = HashMap::new();
        each_row(connection, &format!("SELECT rowid, location FROM {}", self.store("vectors")), |row| {
            indexed.insert(integer_value(&row[0])?, Indexed { location: Location::decode(integer_value(&row[1])?), in_table: false, found: false });
            Ok(())
        })?;
        self.indexed = indexed;
        let sql = format!("SELECT rowid, {} IS NOT NULL FROM {}", quoted_name(&self.column), quoted_name(&self.table));
        each_row(connection, &sql, |row| {
            let (rowid, has) = (integer_value(&row[0])?, integer_value(&row[1])? != 0);
            let pending = self.pending.contains(&rowid);
            match (has, self.indexed.get_mut(&rowid)) {
                (true, Some(entry)) => {
                    entry.in_table = true;
                    self.check.rows += 1;
                }
                (true, None) => {
                    self.check.rows += 1;
                    if !pending {
                        self.check.find(format!("row {rowid} has a vector and no row in the index"));
                    }
                }
                (false, Some(entry)) => {
                    entry.in_table = true;
                    if !pending {
                        entry.found = true;
                        self.check.find(format!("row {rowid} has no vector and a row in the index"));
                    }
                }
                (false, None) => {}
            }
            Ok(())
        })?;
        let mut orphans: Vec<i64> = self.indexed.iter().filter(|(rowid, entry)| !entry.in_table && !self.pending.contains(rowid)).map(|(rowid, _)| *rowid).collect();
        orphans.sort_unstable();
        for rowid in orphans {
            self.check.find(format!("the index holds row {rowid}, which the table does not"));
        }
        let mut centroids = HashMap::new();
        let mut directory = HashMap::new();
        let mut legacy = false;
        each_row(connection, &format!("SELECT rowid, value FROM {}", self.store("centroids")), |row| {
            let key = integer_value(&row[0])?;
            let bytes = row[1].to_blob().ok_or_else(|| LimboError::Corrupt(format!("ivf_rq: centroids row {key} is not a blob")))?;
            match key {
                LEGACY_GENERATION => legacy = true,
                key if key < LEGACY_GENERATION => {
                    directory.insert(-2 - key, Directory::from_bytes(bytes)?);
                }
                key => {
                    let centroid = bytes.chunks_exact(4).map(|b| f32::from_le_bytes(b.try_into().unwrap())).collect();
                    centroids.insert((key >> VERSION_BITS, key & ((1 << VERSION_BITS) - 1)), centroid);
                }
            }
            Ok(())
        })?;
        if legacy {
            self.check.find("the index holds the earlier format's generation of its model".to_string());
        }
        self.centroids = centroids;
        self.directory = directory;
        let mut rows: Option<Rows> = None;
        let sql = format!("SELECT rowid, c0, c1, c2, c3, c4, c5, c6, c7 FROM {} ORDER BY rowid", self.store("partitions"));
        each_row(connection, &sql, |row| {
            let key = integer_value(&row[0])?;
            let partition = partition_of(key);
            if rows.as_ref().is_none_or(|rows| rows.partition != partition) {
                if let Some(done) = rows.take() {
                    self.partition(done);
                }
                rows = Some(Rows { partition, ..Rows::default() });
            }
            let rows = rows.as_mut().expect("set above");
            let id = key & ((1 << ROWID_BITS) - 1);
            match kind_of(key) {
                PART_ROW if is_mark(key) => self.check.marks += 1,
                PART_ROW => {
                    let field = |at: usize| integer_value(&row[1 + at]);
                    rows.part = Some(Part { next: field(0)?, size: field(1)?, open: field(2)?, move_next: field(3)?, move_end: field(4)?, state: State::decode(field(5)?)?, retry: field(6)?, version: field(7)? });
                }
                DEAD_ROW => {
                    let bytes = row[1].to_blob().ok_or_else(|| LimboError::Corrupt(format!("ivf_rq: dead row {key} holds no blocks")))?;
                    rows.dead.insert(id, dead_blocks(bytes)?);
                }
                kind => {
                    let version = integer_value(&row[1])?;
                    let codes = row[2].to_blob().ok_or_else(|| LimboError::Corrupt(format!("ivf_rq: row {key} holds no codes")))?;
                    let entries = unpack(codes)?;
                    let location = match kind {
                        TAIL_ROW => {
                            rows.tails += 1;
                            self.check.tail_entries += 1;
                            if entries.len() != 1 || entries[0].rowid != id {
                                self.check.find(format!("tail entry {key} of partition {partition} holds {} codes, not rowid {id}'s alone", entries.len()));
                            }
                            Location::Tail(key)
                        }
                        _ => {
                            self.check.blocks += 1;
                            rows.blocks.insert(key, entries.iter().map(|e| e.rowid).collect());
                            Location::Block(key)
                        }
                    };
                    for entry in &entries {
                        self.entry(&rows.dead, partition, version, location, entry)?;
                    }
                }
            }
            Ok(())
        })?;
        if let Some(done) = rows.take() {
            self.partition(done);
        }
        let mut stray: Vec<i64> = self.directory.keys().copied().collect();
        stray.sort_unstable();
        for p in stray {
            self.check.find(format!("partition {p} has a directory row and no bookkeeping"));
        }
        let mut missing: Vec<(i64, Location)> = self.indexed.iter().filter(|(rowid, e)| (e.in_table || self.pending.contains(rowid)) && !e.found).map(|(rowid, e)| (*rowid, e.location)).collect();
        missing.sort_unstable_by_key(|(rowid, _)| *rowid);
        for (rowid, location) in missing {
            self.check.find(format!("row {rowid}'s code is not at {location:?}, where the index says it is"));
        }
        Ok(self.check)
    }

    /// One code a partition's tail entry or block holds.
    fn entry(&mut self, dead: &HashMap<i64, Vec<i64>>, partition: i64, version: i64, location: Location, entry: &Entry) -> Result<()> {
        let live = self.indexed.get(&entry.rowid).is_some_and(|indexed| indexed.location == location);
        if !live {
            match location {
                Location::Block(block) if dead.get(&entry.rowid).is_some_and(|blocks| blocks.contains(&block)) => self.check.stale_copies += 1,
                _ => self.check.find(format!("{location:?} in partition {partition} holds a copy of row {} that is neither where the index says its code is nor on its dead row", entry.rowid)),
            }
            return Ok(());
        }
        if let Some(indexed) = self.indexed.get_mut(&entry.rowid) {
            if indexed.found {
                self.check.find(format!("{location:?} holds row {}'s live code twice", entry.rowid));
            }
            indexed.found = true;
        }
        if let Location::Block(block) = location {
            if dead.get(&entry.rowid).is_some_and(|blocks| blocks.contains(&block)) {
                self.check.find(format!("row {}'s dead row names {location:?}, which holds its live code", entry.rowid));
            }
        }
        if self.pending.contains(&entry.rowid) {
            return Ok(());
        }
        let centroid = match self.centroids.get(&(partition, version)) {
            Some(centroid) => Some(centroid.clone()),
            None if partition == 0 && version == 0 => None,
            None => {
                self.check.find(format!("row {}'s code in partition {partition} names centroid version {version}, which the index does not hold", entry.rowid));
                return Ok(());
            }
        };
        self.vector.reset()?;
        self.vector.bind_at(std::num::NonZero::new(1).expect("one"), Value::from_i64(entry.rowid))?;
        let mut vector = None;
        self.vector.run_with_row_callback(|row| {
            vector = Some(dense(row.get_values().next().and_then(|v| v.to_blob())));
            Ok(())
        })?;
        let vector = match vector {
            Some(vector) => vector?,
            None => return Ok(()),
        };
        let rotation = self.rotation.get_or_insert_with(|| Rotation::new(vector.len()));
        if Rotation::padded(vector.len()) != rotation.padded {
            self.check.find(format!("row {}'s vector has {} dimensions, which the index's others do not", entry.rowid, vector.len()));
            return Ok(());
        }
        let residual = match &centroid {
            Some(centroid) => vector.iter().zip(centroid).map(|(a, b)| a - b).collect(),
            None => vector,
        };
        let expected = code(rotation, entry.rowid, residual);
        self.check.codes += 1;
        let close = |a: f32, b: f32| (a - b).abs() <= 1e-5 * b.abs().max(1.0);
        if expected.bits != entry.bits || expected.ex != entry.ex || !close(entry.gain, expected.gain) || !close(entry.slack, expected.slack) || !close(entry.scale, expected.scale) {
            self.check.find(format!("row {}'s code at {location:?} is not its vector's against centroid version {version} of partition {partition}", entry.rowid));
        }
        Ok(())
    }

    /// A partition's bookkeeping against its rows, once they are all read.
    fn partition(&mut self, rows: Rows) {
        self.check.partitions += 1;
        let p = rows.partition;
        let part = rows.part.unwrap_or_default();
        // Its directory row names its state and its current centroid, the latest it holds. The
        // untrained origin is partition 0 with no centroid at all.
        match self.directory.remove(&p) {
            None if !(p == 0 && self.centroids.is_empty()) => self.check.find(format!("partition {p} has no directory row")),
            None => {}
            Some(directory) => {
                if directory.state != part.state {
                    self.check.find(format!("partition {p}'s directory row says it is {:?} and its bookkeeping {:?}", directory.state, part.state));
                }
                let latest = self.centroids.keys().filter(|(q, _)| *q == p).map(|(_, version)| *version).max();
                if latest != Some(directory.version) {
                    self.check.find(format!("partition {p}'s directory row names centroid version {}, and its latest is {latest:?}", directory.version));
                }
            }
        }
        let packed: i64 = rows.blocks.values().map(|entries| entries.len() as i64).sum();
        if packed != part.size {
            self.check.find(format!("partition {p}'s bookkeeping counts {} packed codes and its blocks hold {packed}", part.size));
        }
        for block in rows.blocks.keys() {
            let sequence = block & ((1 << ROWID_BITS) - 1);
            if sequence >= part.next {
                self.check.find(format!("partition {p} holds block {sequence}, past its next sequence {}", part.next));
            }
        }
        if !(part.move_next <= part.move_end && part.move_end <= part.next) {
            self.check.find(format!("partition {p} moves blocks {}..{}, outside its {}", part.move_next, part.move_end, part.next));
        }
        if part.state == State::Retired && (rows.tails > 0 || !rows.blocks.is_empty()) {
            self.check.find(format!("retired partition {p} holds {} tail entries and {} blocks", rows.tails, rows.blocks.len()));
        }
        let mut dead: Vec<(&i64, &Vec<i64>)> = rows.dead.iter().collect();
        dead.sort_unstable_by_key(|(rowid, _)| **rowid);
        for (rowid, blocks) in dead {
            for block in blocks {
                let held = partition_of(*block) == p && rows.blocks.get(block).is_some_and(|entries| entries.contains(rowid));
                if !held {
                    self.check.find(format!("row {rowid}'s dead row in partition {p} names block {block}, which holds no copy of it"));
                }
            }
        }
    }
}

/// Self-checks of the codes and the scan, run by the layout bench (the vendored crate has no test build).
#[doc(hidden)]
#[cfg(test)]
mod tests {
    use super::*;

    fn random(state: &mut u64, dims: usize) -> Vec<f32> {
        (0..dims)
            .map(|_| {
                *state ^= *state << 13;
                *state ^= *state >> 7;
                *state ^= *state << 17;
                (*state >> 11) as f32 / (1u64 << 53) as f32 - 0.5
            })
            .collect()
    }

    fn entries(count: usize, dims: usize) -> (Rotation, Vec<Vec<f32>>, Vec<Entry>) {
        let rotation = Rotation::new(dims);
        let model = Model::default();
        let mut state = 7;
        let vectors: Vec<Vec<f32>> = (0..count).map(|_| random(&mut state, dims)).collect();
        let coded = vectors.iter().enumerate().map(|(n, v)| model.encode(&rotation, n as i64, v).2).collect();
        (rotation, vectors, coded)
    }

    fn query(q: &[f32], rotation: &Rotation, limit: usize, keep: usize) -> Query {
        let rotated = rotation.apply(q);
        let length = rotated.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
        Query {
            allow: None,
            vector: q.to_vec(),
            asked: Vector::from_f32(q.to_vec()),
            sum: rotated.iter().map(|x| *x as f64).sum(),
            spread: EPSILON * length / ((rotated.len() - 1) as f64).sqrt(),
            scan: ScanTable::new(&rotated),
            rotated,
            wanted: limit,
            limit,
            keep,
            centres: FxHashMap::default(),
            dead: FxHashSet::default(),
            pending: Arc::default(),
            estimates: BinaryHeap::new(),
            results: BinaryHeap::new(),
            screens: Vec::new(),
            screened: Vec::new(),
                scanned: std::cell::Cell::new(0),
                admitted: std::cell::Cell::new(0),
                entered: 0,
                before: (0, 0),
                quiet: (0, 0),
                exhausted: false,
                cover: 0,
                reserve: VecDeque::new(),
                first_probes: 0,
                live_partitions: 0,
        }
    }

    #[test]
    fn a_block_unpacks_to_the_codes_it_packed() {
        let (_, _, coded) = entries(45, 768);
        let back = unpack(&pack(&coded).unwrap()).unwrap();
        assert_eq!(back.len(), 45);
        for (a, b) in coded.iter().zip(&back) {
            assert_eq!((a.rowid, a.gain, a.slack, &a.bits), (b.rowid, b.gain, b.slack, &b.bits));
            assert_eq!((a.scale, &a.ex), (b.scale, &b.ex), "the 7-bit parts of entry {}", a.rowid);
        }
    }

    /// The bound test over a group and the lower bits' product decide and add exactly as their
    /// scalar forms do, the bar set among the members' raised estimates so they go both ways.
    #[test]
    fn the_group_bound_test_and_the_lower_product_match_their_scalar_forms() {
        let mut state = 31;
        for dims in [8, 128, 1024, 4096] {
            let rotated = random(&mut state, dims);
            let ex: Vec<u8> = random(&mut state, dims / 8 * 6).iter().map(|x| ((x + 0.5) * 256.0) as u8).collect();
            assert_eq!(lower_product(&rotated, &ex).to_bits(), lower_product_scalar(&rotated, &ex).to_bits(), "dims {dims}");
        }
        for round in 0..8 {
            let draw = |state: &mut u64, scale: f32| -> [f32; GROUP] { random(state, GROUP).iter().map(|x| (x + 0.5) * scale).collect::<Vec<_>>().try_into().unwrap() };
            let sums: [u32; GROUP] = draw(&mut state, 4000.0).map(|x| x as u32);
            let (gains, slacks) = (draw(&mut state, 0.01), draw(&mut state, 1.0));
            let mut bound = Bound { centre: 0.1, step: 0.002, base: -2.0, error: 0.05, sum: 0.3, spread: 0.02, bar: 0.0 };
            let mut raised: Vec<f64> = (0..GROUP).map(|slot| bound.raised(gains[slot] as f64, slacks[slot] as f64, sums[slot])).collect();
            raised.sort_by(f64::total_cmp);
            bound.bar = raised[4 * round % GROUP];
            let mask = reaching(&sums, &gains, &slacks, &bound);
            assert_eq!(mask, reaching_scalar(&sums, &gains, &slacks, &bound), "round {round}");
            assert!(mask.count_ones() as usize == GROUP - 4 * round % GROUP, "round {round}: {} members reach the bar", mask.count_ones());
        }
    }

    /// A rotation pads a vector to the next multiple of 32, keeps its length and its products, and
    /// spreads a basis vector over the width as a uniformly random rotation does, its largest
    /// share of the length under three times the log of the width (a random rotation's is about
    /// twice it, the identity's the whole width), whether or not the width is a power of two.
    #[test]
    fn a_rotation_pads_to_a_multiple_of_32_and_keeps_lengths_and_products() {
        for (dims, padded) in [(16, 32), (100, 128), (200, 224), (768, 768), (1000, 1024), (1536, 1536)] {
            let rotation = Rotation::new(dims);
            assert_eq!(rotation.padded, padded, "dims {dims}");
            let mut state = 17;
            let (a, b) = (random(&mut state, dims), random(&mut state, dims));
            let (ra, rb) = (rotation.apply(&a), rotation.apply(&b));
            let length = dot(&a, &a);
            assert!((dot(&ra, &ra) - length).abs() < 1e-4 * length, "dims {dims}: length {} against {length}", dot(&ra, &ra));
            assert!((dot(&ra, &rb) - dot(&a, &b)).abs() < 1e-4 * length, "dims {dims}: product {} against {}", dot(&ra, &rb), dot(&a, &b));
            for at in [0, dims - 1] {
                let mut basis = vec![0.0f32; dims];
                basis[at] = 1.0;
                let largest = rotation.apply(&basis).iter().map(|x| x * x).fold(0.0f32, f32::max) * padded as f32;
                assert!(largest < 3.0 * (padded as f32).ln(), "dims {dims}: dimension {at}'s largest share is {largest} times an even one");
            }
        }
    }

    /// An insert ranks the partitions over the int8 centroids, as a query does, and takes exact
    /// products only with the ASSIGN_RECHECK that rank best, however many partitions there are; the
    /// partition it finds is the one exact products with every centroid find.
    #[test]
    fn an_insert_finds_its_partition_over_the_int8_centroids() {
        let mut state = 97;
        let centroids: Vec<Vec<f32>> = (0..400).map(|_| random(&mut state, 48)).collect();
        for eta in [0.0, 4.0] {
            let model = Model::new(centroids.clone(), eta);
            for _ in 0..500 {
                let v = random(&mut state, 48);
                let nearest = model.nearest(&v);
                CENTROID_PRODUCTS.with(|count| count.set(0));
                assert_eq!(model.assign(&v), nearest, "eta {eta}");
                assert_eq!(CENTROID_PRODUCTS.with(std::cell::Cell::get), ASSIGN_RECHECK, "eta {eta}");
            }
        }
    }

    /// The tiles give each vector the nearest live partition the direct products give it, and a
    /// query the same ranking of the partitions not retired as direct products over the centroids
    /// rounded to int8, after a centroid is placed over another and one past the last tile.
    #[test]
    fn the_tiles_assign_and_rank_as_the_direct_products_do() {
        for dims in [100, 768] {
            let mut state = 19;
            let vectors: Vec<Vec<f32>> = (0..40).map(|_| random(&mut state, dims)).collect();
            let mut model = Model::new((0..128).map(|_| random(&mut state, dims)).collect(), 0.0);
            model.place(3, 1, vectors[0].clone());
            model.place(128, 0, vectors[1].clone());
            model.states[7] = State::Retired;
            model.states[9] = State::Retiring;
            for v in &vectors {
                let live = (0..model.centroids.len()).filter(|i| model.states[*i] == State::Live);
                let direct = live.min_by(|a, b| l2(&model.centroids[*a], v).total_cmp(&l2(&model.centroids[*b], v))).unwrap();
                assert_eq!(model.nearest(v), direct, "dims {dims}");
            }
            assert_eq!((model.nearest(&vectors[0]), model.nearest(&vectors[1])), (3, 128), "dims {dims}");
            assert_eq!(nearest_all(&model, &vectors), vectors.iter().map(|v| model.nearest(v)).collect::<Vec<_>>(), "dims {dims}");
            let q = random(&mut state, dims);
            let order = |mut ranked: Vec<(f32, i64)>| {
                ranked.sort_by(|a, b| a.0.total_cmp(&b.0));
                ranked.into_iter().map(|(_, p)| p).collect::<Vec<_>>()
            };
            // The ranking reads the centroids rounded to int8 at each one's scale.
            let rounded = |c: &[f32]| {
                let scale = c.iter().fold(0.0f32, |m, x| m.max(x.abs())) / 127.0;
                (c.iter().map(|x| quantized(*x, scale) as f32).collect::<Vec<f32>>(), scale)
            };
            let direct = (0..model.centroids.len())
                .filter(|i| model.states[*i] != State::Retired)
                .map(|i| {
                    let (bytes, scale) = rounded(&model.centroids[i]);
                    (model.squares[i] - 2.0 * dot32(&bytes, &q) * scale, i as i64)
                })
                .collect();
            assert_eq!(order(model.ranked(&q, false)), order(direct), "dims {dims}");
        }
    }

    /// A query probes the partitions nearest it by the exact ranking, nearest first, though it ranks
    /// them all over centroids rounded to int8: the rounding moves none across the cut.
    #[test]
    fn a_query_probes_the_partitions_nearest_it_exactly() {
        const DIMS: usize = 100;
        let mut state = 23;
        let mut model = Model::new((0..1000).map(|_| random(&mut state, DIMS)).collect(), 0.0);
        model.states[5] = State::Retired;
        for _ in 0..50 {
            let q = random(&mut state, DIMS);
            let mut exact: Vec<(f32, i64)> = (0..1000).filter(|i| model.states[*i] != State::Retired).map(|i| (model.rank(&q, i, false), i as i64)).collect();
            exact.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            for take in [1, 10, 64] {
                let probes = model.probes(&q, take, false, None);
                assert!(probes.windows(2).all(|w| w[0].0 <= w[1].0), "take {take}: not nearest first");
                let mut probed: Vec<i64> = probes.into_iter().map(|(_, p)| p).collect();
                let mut nearest: Vec<i64> = exact[..take].iter().map(|(_, p)| *p).collect();
                probed.sort_unstable();
                nearest.sort_unstable();
                assert_eq!(probed, nearest, "take {take}");
            }
        }
    }

    /// At 3072 dimensions the scan widens its 16-bit sums several times within one group.
    #[test]
    fn the_simd_scan_sums_as_the_scalar_one_does() {
        for dims in [768, 3072] {
            let (rotation, _, coded) = entries(32, dims);
            let block = pack(&coded).unwrap();
            let layout = Layout::new(32, rotation.code_bytes());
            let codes = &block[layout.scan()..][..layout.group_bytes()];
            let mut state = 11;
            let table = ScanTable::new(&rotation.apply(&random(&mut state, dims)));
            let mut fast = [0u32; GROUP];
            scan_group(codes, &table.bytes, &mut fast);
            let mut slow = [0u32; GROUP];
            scan_group_scalar(codes, &table.bytes, &mut slow);
            assert_eq!(fast, slow, "dims {dims}");
        }
    }

    /// One block's scan refines every entry whose true product is among the best into the `keep`
    /// best 7-bit estimates, and those estimates are far closer to the truth than the entries' 1-bit
    /// ones.
    #[test]
    fn the_scan_keeps_the_true_best_and_the_seven_bit_estimate_beats_the_one_bit_one() {
        let (rotation, vectors, coded) = entries(64, 768);
        let mut state = 13;
        let q = random(&mut state, 768);
        let mut query = query(&q, &rotation, 10, 40);
        score_block(&mut query, &pack(&coded).unwrap(), 0.0, Location::Block(0)).unwrap();
        let mut truth: Vec<(f64, i64)> = vectors.iter().enumerate().map(|(n, v)| (dot(&q, v), n as i64)).collect();
        truth.sort_by(|a, b| b.0.total_cmp(&a.0));
        let kept: Vec<(f64, i64)> = query.estimates.iter().map(|o| (-o.0, o.1)).collect();
        assert_eq!(kept.len(), 40);
        for (_, rowid) in &truth[..10] {
            assert!(kept.iter().any(|(_, r)| r == rowid), "true top-10 row {rowid} is not among the best 7-bit estimates");
        }
        let rotated = rotation.apply(&q);
        let sum: f64 = rotated.iter().map(|x| *x as f64).sum();
        let (mut one, mut seven) = (0.0f64, 0.0f64);
        for (estimate, rowid) in &kept {
            let e = &coded[*rowid as usize];
            let signed: f64 = (0..rotated.len()).filter(|i| e.bits[i / 8] >> (i % 8) & 1 == 1).map(|i| rotated[i] as f64).sum();
            let true_product = dot(&q, &vectors[*rowid as usize]);
            one += (e.gain as f64 * (2.0 * signed - sum) - true_product).abs();
            seven += (estimate - true_product).abs();
        }
        assert!(seven < one / 16.0, "7-bit error {seven} against 1-bit {one}");
    }

    /// The fast scan's 16-bit sums hold a wide code's best match: an entry equal to the query sums
    /// each position's largest byte, and past 1024 padded dimensions that total can pass 65535.
    #[test]
    fn the_fast_scan_sums_a_wide_codes_best_match_without_wrapping() {
        for dims in [768, 1536, 3072] {
            let (rotation, vectors, coded) = entries(32, dims);
            let block = pack(&coded).unwrap();
            let layout = Layout::new(32, rotation.code_bytes());
            let codes = &block[layout.scan()..][..layout.group_bytes()];
            let table = ScanTable::new(&rotation.apply(&vectors[0]));
            let (mut fast, mut slow) = ([0u32; GROUP], [0u32; GROUP]);
            scan_group(codes, &table.bytes, &mut fast);
            scan_group_scalar(codes, &table.bytes, &mut slow);
            for slot in 0..GROUP {
                let (lane, shift) = (slot % 16, if slot < 16 { 0 } else { 4 });
                let exact: f64 = (0..layout.positions).map(|j| table.exact[j * 16 + ((codes[j * 16 + lane] >> shift) & 0xf) as usize] as f64).sum();
                for (kernel, sums) in [("simd", &fast), ("scalar", &slow)] {
                    let summed = table.step * sums[slot] as f64 + table.base;
                    assert!((summed - exact).abs() <= table.error + 1e-3, "dims {dims} slot {slot} {kernel}: fast-scan sum {summed} against exact {exact}");
                }
            }
        }
    }

    /// A partition's rows are held only beside its blocks, count against the budget with them, and
    /// give way with them.
    #[test]
    fn held_rows_come_and_go_with_their_blocks() {
        let mut cache = PartitionCache { budget: 1000, ..PartitionCache::default() };
        let rows = |version: i64| {
            let mut rows = HeldRows::new((0, 1), version);
            rows.push_tail(5, 0, &[0u8; 68]);
            rows
        };
        cache.hold(0, rows(7));
        assert!(cache.rows.is_empty() && cache.bytes == 0, "rows held without their blocks");
        let mut blocks = HeldBlocks::default();
        blocks.push(0, 0, &[0u8; 300]);
        cache.insert(0, 7, blocks);
        cache.hold(0, rows(8));
        assert!(cache.rows.is_empty(), "rows held beside blocks of another version");
        cache.hold(0, rows(7));
        assert_eq!(cache.bytes, 300 + 100, "the rows' bytes are not counted");
        let mut more = HeldBlocks::default();
        more.push(0, 0, &[0u8; 700]);
        cache.insert(1, 7, more);
        assert!(cache.get(0, 7).is_none() && cache.rows.is_empty(), "the rows outlived their blocks");
        assert_eq!(cache.bytes, 700);
    }

    /// The held blocks stay within the budget, the least recently probed partition giving way
    /// first, and blocks larger than the whole budget are not held.
    #[test]
    fn the_held_partitions_stay_within_the_budget_least_recent_first() {
        let held = |bytes: usize| {
            let mut blocks = HeldBlocks::default();
            blocks.push(0, 0, &vec![0u8; bytes]);
            blocks
        };
        let mut cache = PartitionCache { budget: 1000, ..PartitionCache::default() };
        for partition in 0..4 {
            cache.insert(partition, 7, held(300));
        }
        assert!(cache.bytes <= 1000, "{} bytes held", cache.bytes);
        assert!(cache.get(0, 7).is_none(), "the oldest partition is still held");
        assert!(cache.get(1, 7).is_some() && cache.get(2, 7).is_some() && cache.get(3, 7).is_some());
        // Probing partition 1 again leaves 2 the least recently probed.
        assert!(cache.get(1, 7).is_some());
        cache.insert(4, 7, held(300));
        assert!(cache.get(2, 7).is_none() && cache.get(1, 7).is_some() && cache.get(4, 7).is_some());
        assert!(cache.get(4, 8).is_none(), "a version the partition was not held under");
        cache.insert(5, 7, held(1001));
        assert!(cache.get(5, 7).is_none(), "blocks larger than the budget are held");
        // A partition has given way: one is held only when probed lately more often than the least
        // recently probed held partition, 3, probed once.
        assert!(cache.get(6, 7).is_none());
        assert!(!cache.admits(6, 7), "a partition probed once is held over one probed more");
        cache.get(6, 7);
        cache.get(6, 7);
        assert!(cache.admits(6, 7), "a partition probed most is not held");
        assert!(!PartitionCache::default().admits(0, 0), "an empty budget holds a partition");
    }

    /// A held partition probed again while it is among the most recently moved quarter keeps its
    /// place, so the order moves only for partitions nearer giving way.
    #[test]
    fn a_held_partition_probed_among_the_recent_quarter_keeps_its_place() {
        let held = |bytes: usize| {
            let mut blocks = HeldBlocks::default();
            blocks.push(0, 0, &vec![0u8; bytes]);
            blocks
        };
        let mut cache = PartitionCache { budget: 800, ..PartitionCache::default() };
        for partition in 0..8 {
            cache.insert(partition, 7, held(100));
        }
        let ticks = cache.tick;
        // 7 and 6 are the most recently moved quarter of the eight.
        assert!(cache.get(7, 7).is_some() && cache.get(6, 7).is_some());
        assert_eq!(cache.tick, ticks, "a partition among the recent quarter moved");
        // 0, the least recent, moves to the front, so 1 gives way first.
        assert!(cache.get(0, 7).is_some());
        assert_eq!(cache.tick, ticks + 1, "the least recent partition kept its place");
        cache.insert(8, 7, held(100));
        assert!(cache.get(1, 7).is_none() && cache.get(0, 7).is_some() && cache.get(8, 7).is_some());
    }

    /// A filtered query is settled only when no row still to come can displace one of its accepted
    /// rows: a far row an earlier, narrower round accepted leaves it searching while the current
    /// round's next row is nearer, or, its rows all given out, while that far row lies past the
    /// round's reach, beyond which rows the round did not keep can still be nearer.
    #[test]
    fn a_far_row_an_earlier_round_accepted_does_not_settle_the_query() {
        let mut filter = Filter { limit: 2, round: 1, probed_all: true, whole: false, reach: 0.5, given: HashSet::new(), accepted: BinaryHeap::new() };
        filter.accepted.push(Ordered(0.9, 1));
        assert!(!filter.settled(Some(0.3)), "one accepted row cannot settle a query asking for two");
        filter.accepted.push(Ordered(0.1, 2));
        assert!(!filter.settled(Some(0.3)), "a nearer next row can still displace the far accepted row");
        assert!(filter.settled(Some(0.95)));
        assert!(!filter.settled(None), "rows past the round's reach can still be nearer than the far accepted row");
        filter.accepted.push(Ordered(0.2, 3));
        filter.accepted.pop();
        assert!(filter.settled(None), "with both accepted rows within the round's reach nothing past it can displace them");
    }

    /// A model held under one snapshot doubts, for another, the partitions changed past the earlier
    /// of the two and no others: one changed at it is not in doubt. A partition changed again stands
    /// once in the order, at its latest change.
    #[test]
    fn a_held_model_doubts_the_partitions_changed_past_its_snapshot_and_no_others() {
        let mut writes = Writes { key: (u64::MAX, "doubt".into()), open: HashMap::new(), changed: HashMap::new(), jobs_changed: HashMap::new(), models: HashMap::new(), models_by_change: BTreeSet::new(), floor: (0, 0), rebuild: None };
        let changing = |models: &[i64]| Writer { models: models.iter().copied().collect(), ..Writer::new(std::sync::Weak::new()) };
        writes.raise(changing(&[1, 2]), (0, 5));
        writes.raise(changing(&[2, 3]), (0, 9));
        let unread = || -> Position { unreachable!("no writer is open") };
        assert_eq!(writes.doubt((0, 5), (0, 7), unread), Some(vec![2, 3]));
        assert_eq!(writes.doubt((0, 9), (0, 4), unread), Some(vec![1, 2, 3]));
        assert_eq!(writes.doubt((0, 9), (0, 12), unread), Some(vec![]));
        assert_eq!(writes.models_by_change.iter().copied().collect::<Vec<_>>(), vec![((0, 5), 1), ((0, 9), 2), ((0, 9), 3)]);
    }
}
