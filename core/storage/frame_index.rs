//! The WAL's frame index with lock-free reads: which WAL frame holds the newest version of a
//! page that a snapshot may see.
//!
//! Design: `autonomy-design/shared-page-cache.md`, section 14 and the auditor's requirements
//! A-581 to A-586. A first get of a page asks this index, so a lookup must not write to any
//! shared memory or take any lock: with the index behind two read locks and a spin lock (as
//! `LocalWalCoordination` has it) four readers take 460 ns a lookup where one takes 29, and
//! eight take 1.9 µs; this index takes about 5 ns at any number of readers (about 10 with the
//! epoch pin).
//!
//! Shape: one generation per WAL restart (a `Generation` is swapped in with `clear` or
//! `replace_from`, and the old one is freed when the last pinned reader leaves it). Inside a
//! generation, a page's frames form a newest-first chain of immutable nodes in an append-only
//! arena: the slot of a page holds the head of its chain, so a lookup probes the page's slot and
//! walks `prev` until a frame is at or below the snapshot's `max_frame` (normally the head, or
//! one step). Slots are open-addressed tables, sharded by page number, that grow when half full;
//! a table is replaced by a copy and freed under the epoch, so a reader that holds the old one
//! reads valid memory.
//!
//! Who may do what:
//! - Any number of readers: `latest`, `iter_latest`. A reader gets a consistent answer for the
//!   frames at or below its snapshot's `max_frame`, provided the writer published that
//!   `max_frame` (Release) after inserting those frames and the reader loaded it (Acquire)
//!   before looking: nothing here orders a commit, the snapshot does. A reader pins the epoch
//!   for one call only, never across a transaction (a pin held by an idle reader would keep
//!   every retired generation's memory).
//! - Writers: `insert`, `insert_recovered`, `truncate_from`, `clear`, `replace_from`. Every one
//!   takes the writer mutex (readers never touch it), so a call from an IO completion on another
//!   thread, or a misuse, is a wait and not a data race.
//!
//! Soundness rules (each is tested):
//! - A slot is one 64-bit word, `page << 32 | head`: a probe sees a page and its head together,
//!   and a new page is published by one Release store of the whole word, after its node is
//!   written, so no reader can see a page without its head.
//! - A key is never cleared in place: truncation only moves a slot's head back (an empty chain,
//!   a tombstone), so no probe chain a reader is walking is cut. Tombstones count toward the
//!   load factor and are dropped when a table is rebuilt (growth, or a rebuild of the
//!   generation).
//! - A node is never modified after it is reachable and never reused inside a generation;
//!   truncating leaves the nodes as garbage, counted, and dropped by a rebuild of the generation
//!   when there are more garbage nodes than live ones.
//! - The arena's directory is a fixed array of lazily made chunks that double in size: nothing
//!   is ever reallocated under a reader.

use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::{Mutex, OnceLock};
use crossbeam_epoch::{self as epoch, Atomic, Guard, Owned};

/// Nodes in the arena's first chunk; chunk `k` holds `FIRST << k`.
const FIRST: usize = 512;
/// Chunks in the directory: 512 * (2^20 - 1) nodes.
const CHUNKS: usize = 20;
/// The most nodes a generation holds (live and garbage); well inside the directory and `u32`.
pub const MAX_NODES: u32 = 1 << 28;
const _: () = assert!(FIRST * ((1 << CHUNKS) - 1) >= MAX_NODES as usize);
/// Slots in a shard's first table.
const FIRST_TABLE: usize = 64;
/// A rebuild of a generation drops garbage when it passes this many nodes and the live ones.
const MIN_GARBAGE_FOR_REBUILD: u64 = 1 << 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexError {
    /// A page number does not fit the index (page numbers are 1..=u32::MAX).
    PageOutOfRange,
    /// A generation has no room for another node.
    Full,
    /// A recovery batch has a frame at or below a frame already inserted.
    OutOfOrder,
}

/// One frame of one page. Written once, before it is reachable.
struct Node {
    frame: AtomicU64,
    /// `page << 32 | prev`: the page this frame holds and the node of the page's previous (older)
    /// frame, as an arena index plus one (0 for none).
    link: AtomicU64,
    /// `depth << 32 | jump`: this node's place in its page's chain (the first frame is 1), and a
    /// second, longer link to an older node chosen by the skew-binary rule, so a search for the
    /// newest frame at or below a bound takes a logarithmic number of steps, not one per frame
    /// the page has since been written.
    skip: AtomicU64,
}

impl Node {
    const fn empty() -> Self {
        Node {
            frame: AtomicU64::new(0),
            link: AtomicU64::new(0),
            skip: AtomicU64::new(0),
        }
    }

    fn depth(&self) -> u32 {
        (self.skip.load(Ordering::Relaxed) >> 32) as u32
    }

    fn jump(&self) -> u32 {
        self.skip.load(Ordering::Relaxed) as u32
    }

    fn frame(&self) -> u64 {
        self.frame.load(Ordering::Relaxed)
    }

    fn page(&self) -> u32 {
        (self.link.load(Ordering::Relaxed) >> 32) as u32
    }

    fn prev(&self) -> u32 {
        self.link.load(Ordering::Relaxed) as u32
    }
}

type Chunk = Box<[Node]>;

/// The append-only node arena: a fixed directory of lazily made chunks, each twice the size of
/// the one before (nothing moves, so a reader's index stays valid; a chunk's memory is touched
/// only when used, and a small index costs one small chunk).
struct Arena {
    chunks: [OnceLock<Chunk>; CHUNKS],
}

impl Arena {
    fn new() -> Self {
        Arena {
            chunks: std::array::from_fn(|_| OnceLock::new()),
        }
    }

    /// The chunk and the offset in it of node `index` (0-based).
    fn locate(index: u32) -> (usize, usize) {
        let shifted = index as usize + FIRST;
        let chunk =
            (usize::BITS - 1 - shifted.leading_zeros()) as usize - FIRST.trailing_zeros() as usize;
        (chunk, shifted - (FIRST << chunk))
    }

    /// The node at `index`; a reader only asks for indexes it reached through a slot.
    fn get(&self, index: u32) -> &Node {
        let (chunk, at) = Self::locate(index);
        &self.chunks[chunk]
            .get()
            .expect("a reachable node's chunk exists")[at]
    }

    /// The node at `index`, making its chunk when the writer reaches it first.
    fn get_or_make(&self, index: u32) -> &Node {
        let (chunk, at) = Self::locate(index);
        let chunk =
            self.chunks[chunk].get_or_init(|| (0..FIRST << chunk).map(|_| Node::empty()).collect());
        &chunk[at]
    }
}

/// An open-addressed table of `page << 32 | head` slots (0 is empty: pages start at 1). A
/// probe loads a slot once, so it sees a page and its head together.
struct Table {
    slots: Box<[AtomicU64]>,
}

impl Table {
    fn with_capacity(slots: usize) -> Self {
        debug_assert!(slots.is_power_of_two());
        Table {
            slots: (0..slots).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn mask(&self) -> usize {
        self.slots.len() - 1
    }

    /// The slot index where `page`'s slot is, or the empty slot where it would go.
    fn probe(&self, page: u32) -> (usize, u64) {
        let mut i = hash(page) & self.mask();
        loop {
            let slot = self.slots[i].load(Ordering::Acquire);
            if slot == 0 || (slot >> 32) as u32 == page {
                return (i, slot);
            }
            i = (i + 1) & self.mask();
        }
    }
}

fn hash(page: u32) -> usize {
    ((page as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize
}

fn shard_of(page: u32, shards: usize) -> usize {
    let h = (page as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F) >> 40;
    h as usize & (shards - 1)
}

/// One shard: its table, replaced by a copy under the epoch when it fills.
struct Shard {
    table: Atomic<Table>,
}

/// Everything of one WAL generation.
struct Generation {
    shards: Box<[Shard]>,
    arena: Arena,
}

impl Generation {
    fn new(shards: usize) -> Self {
        Generation {
            shards: (0..shards)
                .map(|_| Shard {
                    table: Atomic::new(Table::with_capacity(FIRST_TABLE)),
                })
                .collect(),
            arena: Arena::new(),
        }
    }

    fn shard(&self, page: u32) -> &Shard {
        &self.shards[shard_of(page, self.shards.len())]
    }

    /// The newest frame of `page` at or below `max_frame` and at or above `min_frame`; `visited`
    /// counts the chain nodes looked at.
    fn latest(
        &self,
        page: u32,
        min_frame: u64,
        max_frame: u64,
        guard: &Guard,
        visited: &mut usize,
    ) -> Option<u64> {
        let table = self.shard(page).table.load(Ordering::Acquire, guard);
        // SAFETY: a table is freed only by `defer_destroy` under the epoch, after it was
        // replaced, and `guard` pins the epoch for as long as this reference lives.
        let table = unsafe { table.as_ref() }.expect("a shard always has a table");
        let (_, slot) = table.probe(page);
        self.walk(slot as u32, min_frame, max_frame, visited)
    }

    /// The newest frame at or below `max_frame` (and at or above `min_frame`) on the chain that
    /// starts at `head` (an arena index plus one, 0 for none); `visited` counts the nodes looked at.
    fn walk(&self, head: u32, min_frame: u64, max_frame: u64, visited: &mut usize) -> Option<u64> {
        let mut next = head;
        while next != 0 {
            *visited += 1;
            let node = self.arena.get(next - 1);
            let frame = node.frame();
            if frame <= max_frame {
                return (frame >= min_frame).then_some(frame);
            }
            // Frames fall along the chain: when the long link's frame is still above the bound,
            // everything between is too, so take it; otherwise step to the previous frame.
            let jump = node.jump();
            next = if jump != 0 && self.arena.get(jump - 1).frame() > max_frame {
                jump
            } else {
                node.prev()
            };
        }
        None
    }
}

impl Drop for Generation {
    fn drop(&mut self) {
        for shard in self.shards.iter() {
            // SAFETY: the generation is being dropped: no reader can reach it (it was retired
            // under the epoch or never shared), so nobody else uses these tables.
            unsafe {
                let table = shard.table.load(Ordering::Relaxed, epoch::unprotected());
                if !table.is_null() {
                    drop(table.into_owned());
                }
            }
        }
    }
}

/// What only a writer touches (behind the writer mutex).
struct Writer {
    /// Nodes made so far (the next node's index).
    nodes: u32,
    /// Live nodes, in insertion order: a stack the truncation pops.
    live: Vec<u32>,
    /// Slots in use (live pages and tombstones) per shard: the growth trigger.
    entries: Vec<usize>,
    /// The newest frame inserted (a frame at or below it is a rewind).
    high_water: u64,
    /// Tables copied at growth (for tests and metrics).
    table_copies: u64,
}

impl Writer {
    fn new(shards: usize) -> Self {
        Writer {
            nodes: 0,
            live: Vec::new(),
            entries: vec![0; shards],
            high_water: 0,
            table_copies: 0,
        }
    }

    fn garbage(&self) -> u64 {
        self.nodes as u64 - self.live.len() as u64
    }
}

/// The frame index of one WAL.
pub struct FrameIndex {
    generation: Atomic<Generation>,
    /// Counts the generations this index has been through: bumped by `clear` and `replace_from`
    /// (a WAL restart, a restore), not by a rebuild that drops garbage. Keys of cached pages carry
    /// it, so a restart retires every frame version of the old WAL at once.
    epoch: AtomicU64,
    shards: usize,
    writer: Mutex<Writer>,
    /// Test only: chain nodes examined by `latest` and `iter_latest`, so a test can assert that a
    /// path does no work and that a search takes few steps.
    #[cfg(test)]
    examined: AtomicU64,
}

impl Default for FrameIndex {
    fn default() -> Self {
        Self::new(16)
    }
}

impl FrameIndex {
    /// An empty index with `shards` shards (rounded up to a power of two).
    pub fn new(shards: usize) -> Self {
        let shards = shards.max(1).next_power_of_two();
        FrameIndex {
            generation: Atomic::new(Generation::new(shards)),
            epoch: AtomicU64::new(0),
            shards,
            writer: Mutex::new(Writer::new(shards)),
            #[cfg(test)]
            examined: AtomicU64::new(0),
        }
    }

    /// Test only: the chain nodes examined since the last call.
    #[cfg(test)]
    pub(crate) fn take_examined_for_tests(&self) -> u64 {
        self.examined.swap(0, Ordering::Relaxed)
    }

    fn page(page: u64) -> Result<u32, IndexError> {
        u32::try_from(page)
            .ok()
            .filter(|page| *page != 0)
            .ok_or(IndexError::PageOutOfRange)
    }

    /// The newest frame of `page` within `min_frame..=max_frame`. No lock, no shared store.
    pub fn latest(&self, page: u64, min_frame: u64, max_frame: u64) -> Option<u64> {
        let page = Self::page(page).ok()?;
        let guard = epoch::pin();
        let generation = self.generation.load(Ordering::Acquire, &guard);
        // SAFETY: a generation is freed only by `defer_destroy` after it was replaced; `guard`
        // pins the epoch for as long as this reference lives.
        let generation = unsafe { generation.as_ref() }.expect("an index always has a generation");
        let mut visited = 0;
        let found = generation.latest(page, min_frame, max_frame, &guard, &mut visited);
        #[cfg(test)]
        self.examined.fetch_add(visited as u64, Ordering::Relaxed);
        found
    }

    /// The newest frame of every page within `min_frame..=max_frame`, by page number.
    pub fn iter_latest(&self, min_frame: u64, max_frame: u64) -> Vec<(u64, u64)> {
        let guard = epoch::pin();
        let generation = self.generation.load(Ordering::Acquire, &guard);
        // SAFETY: as in `latest`.
        let generation = unsafe { generation.as_ref() }.expect("an index always has a generation");
        let mut out = Vec::new();
        for shard in generation.shards.iter() {
            let table = shard.table.load(Ordering::Acquire, &guard);
            // SAFETY: as in `Generation::latest`.
            let table = unsafe { table.as_ref() }.expect("a shard always has a table");
            for slot in table.slots.iter() {
                let slot = slot.load(Ordering::Acquire);
                if slot == 0 {
                    continue;
                }
                let page = (slot >> 32) as u32;
                // A tombstone (an empty chain) answers None and is skipped. The chain is walked from
                // the slot just read: no second probe, and the pass stays consistent with the
                // table it loaded.
                let mut visited = 0;
                let found = generation.walk(slot as u32, min_frame, max_frame, &mut visited);
                #[cfg(test)]
                self.examined.fetch_add(visited as u64, Ordering::Relaxed);
                if let Some(frame) = found {
                    out.push((page as u64, frame));
                }
            }
        }
        out.sort_unstable_by_key(|(page, _)| *page);
        out
    }

    /// Every live `(frame, page)`, by frame: for a backend that mirrors the index (writer side).
    pub fn all_frames(&self) -> Vec<(u64, u64)> {
        let writer = self.writer.lock();
        let guard = epoch::pin();
        let generation = self.current(&guard);
        writer
            .live
            .iter()
            .map(|&index| {
                let node = generation.arena.get(index);
                (node.frame(), node.page() as u64)
            })
            .collect()
    }

    /// Records that WAL frame `frame` holds `page`. A frame at or below the newest inserted so far
    /// means the writer rewound to reuse frame numbers: every frame from `frame` up is dropped
    /// first (what a stale frame number would otherwise point at holds another page now).
    pub fn insert(&self, page: u64, frame: u64) -> Result<(), IndexError> {
        let page = Self::page(page)?;
        let mut writer = self.writer.lock();
        self.insert_locked(&mut writer, page, frame)
    }

    /// Records the frames a recovery found, `(page, frame)` in any order (a scan groups them by
    /// page): sorted by frame and inserted after the frames already there. A frame at or below
    /// the newest already inserted is an error, not a rewind: recovery never rewinds.
    pub fn insert_recovered(&self, mut pairs: Vec<(u64, u64)>) -> Result<(), IndexError> {
        for (page, _) in &pairs {
            Self::page(*page)?;
        }
        pairs.sort_unstable_by_key(|&(_, frame)| frame);
        let mut writer = self.writer.lock();
        if let Some(&(_, first)) = pairs.first() {
            if first <= writer.high_water {
                return Err(IndexError::OutOfOrder);
            }
        }
        if pairs.windows(2).any(|w| w[0].1 == w[1].1) {
            return Err(IndexError::OutOfOrder);
        }
        for (page, frame) in pairs {
            self.insert_locked(&mut writer, page as u32, frame)?;
        }
        Ok(())
    }

    /// Drops every frame from `frame` up (a rolled-back commit, a rewind). `frame` 0 or 1 empties
    /// the index of live frames.
    pub fn truncate_from(&self, frame: u64) {
        let mut writer = self.writer.lock();
        self.truncate_locked(&mut writer, frame);
    }

    /// Forgets everything (a WAL restart): a new generation is swapped in and the old one is
    /// freed once no reader is pinned in it.
    pub fn clear(&self) {
        let mut writer = self.writer.lock();
        let guard = epoch::pin();
        let old = self.generation.swap(
            Owned::new(Generation::new(self.shards)),
            Ordering::AcqRel,
            &guard,
        );
        // SAFETY: `old` was just unlinked; readers that loaded it are pinned and the epoch
        // frees it after they unpin.
        unsafe { guard.defer_destroy(old) };
        guard.flush();
        *writer = Writer::new(self.shards);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// Takes over everything `other` holds (a WAL restored from outside), in place: every user
    /// of this index sees the new generation at once, without any lock of theirs. `other` is
    /// left empty. Both must have the same number of shards.
    pub fn replace_from(&self, other: &FrameIndex) {
        assert_eq!(
            self.shards, other.shards,
            "indexes of one WAL share a shape"
        );
        if std::ptr::eq(self, other) {
            return;
        }
        // In address order, so two indexes replacing from each other cannot wait on each other.
        let (mut mine, mut theirs);
        if (self as *const FrameIndex) < (other as *const FrameIndex) {
            mine = self.writer.lock();
            theirs = other.writer.lock();
        } else {
            theirs = other.writer.lock();
            mine = self.writer.lock();
        }
        let guard = epoch::pin();
        let taken = other.generation.swap(
            Owned::new(Generation::new(other.shards)),
            Ordering::AcqRel,
            &guard,
        );
        // `taken` now belongs to this index alone (nothing else points at it).
        let old = self.generation.swap(taken, Ordering::AcqRel, &guard);
        // SAFETY: `old` was just unlinked from this index; the epoch frees it after the readers
        // that loaded it unpin.
        unsafe { guard.defer_destroy(old) };
        guard.flush();
        std::mem::swap(&mut *mine, &mut *theirs);
        *theirs = Writer::new(other.shards);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// The number of WAL generations this index has been through (see the `epoch` field).
    pub fn wal_generation(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// The newest frame inserted since the last truncation or clear (0 if none).
    pub fn high_water(&self) -> u64 {
        self.writer.lock().high_water
    }

    /// Live frames in the index.
    pub fn live_frames(&self) -> usize {
        self.writer.lock().live.len()
    }

    /// Nodes made in this generation, live and garbage (for tests and metrics).
    pub fn nodes(&self) -> u32 {
        self.writer.lock().nodes
    }

    /// Tables copied at growth since the last clear.
    pub fn table_copies(&self) -> u64 {
        self.writer.lock().table_copies
    }

    /// Test only: slots in all the shards' tables.
    #[cfg(test)]
    fn table_slots(&self) -> usize {
        let guard = epoch::pin();
        let generation = self.current(&guard);
        generation
            .shards
            .iter()
            .map(|shard| {
                let table = shard.table.load(Ordering::Acquire, &guard);
                // SAFETY: pinned, as in `latest`.
                unsafe { table.as_ref() }.map_or(0, |t| t.slots.len())
            })
            .sum()
    }

    fn current<'g>(&self, guard: &'g Guard) -> &'g Generation {
        let generation = self.generation.load(Ordering::Acquire, guard);
        // SAFETY: as in `latest`; the callers hold the writer mutex, so the generation is not
        // being replaced (`clear`, `replace_from` and a rebuild all take it).
        unsafe { generation.as_ref() }.expect("an index always has a generation")
    }

    fn insert_locked(&self, writer: &mut Writer, page: u32, frame: u64) -> Result<(), IndexError> {
        if frame <= writer.high_water {
            self.truncate_locked(writer, frame);
        }
        if writer.nodes >= MAX_NODES {
            if !self.rebuild_if_garbage(writer, true) {
                return Err(IndexError::Full);
            }
        } else if writer.garbage() > MIN_GARBAGE_FOR_REBUILD
            && writer.garbage() > writer.live.len() as u64
        {
            self.rebuild_if_garbage(writer, false);
        }
        let guard = epoch::pin();
        let generation = self.current(&guard);
        Self::append_into(generation, self.shards, writer, &guard, page, frame);
        Ok(())
    }

    /// Adds a node for `frame` of `page` to `generation` and publishes it.
    fn append_into(
        generation: &Generation,
        shards: usize,
        writer: &mut Writer,
        guard: &Guard,
        page: u32,
        frame: u64,
    ) {
        let shard_no = shard_of(page, shards);
        let shard = &generation.shards[shard_no];
        let table = shard.table.load(Ordering::Acquire, guard);
        // SAFETY: as in `Generation::latest`.
        let mut table_ref = unsafe { table.as_ref() }.expect("a shard always has a table");
        let (mut at, mut slot) = table_ref.probe(page);
        let new_page = slot == 0;
        if new_page && (writer.entries[shard_no] + 1) * 2 > table_ref.slots.len() {
            let (bigger, kept) = Self::grown(table_ref);
            writer.entries[shard_no] = kept;
            writer.table_copies += 1;
            let old = shard
                .table
                .swap(Owned::new(bigger), Ordering::AcqRel, guard);
            // SAFETY: `old` was just unlinked from the shard; the epoch frees it after the
            // readers that loaded it unpin.
            unsafe { guard.defer_destroy(old) };
            guard.flush();
            let table = shard.table.load(Ordering::Acquire, guard);
            // SAFETY: as above.
            table_ref = unsafe { table.as_ref() }.expect("a shard always has a table");
            (at, slot) = table_ref.probe(page);
        }
        let prev = slot as u32;
        let index = writer.nodes;
        // The skew-binary rule: with `p` the previous node, `j` its long link and `jj` that
        // node's, this node's long link is `jj` when the two gaps are equal and `p` otherwise.
        let depth_of = |n: u32| {
            if n == 0 {
                0
            } else {
                generation.arena.get(n - 1).depth()
            }
        };
        let jump_of = |n: u32| {
            if n == 0 {
                0
            } else {
                generation.arena.get(n - 1).jump()
            }
        };
        let (depth, jump) = {
            let j = jump_of(prev);
            let jj = jump_of(j);
            let gap_p = depth_of(prev) - depth_of(j);
            let gap_j = depth_of(j) - depth_of(jj);
            (depth_of(prev) + 1, if gap_p == gap_j { jj } else { prev })
        };
        let node = generation.arena.get_or_make(index);
        node.frame.store(frame, Ordering::Relaxed);
        node.link
            .store(((page as u64) << 32) | prev as u64, Ordering::Relaxed);
        node.skip
            .store(((depth as u64) << 32) | jump as u64, Ordering::Relaxed);
        writer.nodes += 1;
        // Publish: one Release store of the whole slot makes the node's fields visible to a
        // reader that loads the slot (Acquire), and shows a new page together with its head.
        table_ref.slots[at].store(
            ((page as u64) << 32) | (index as u64 + 1),
            Ordering::Release,
        );
        if new_page {
            writer.entries[shard_no] += 1;
        }
        writer.live.push(index);
        writer.high_water = frame;
    }

    /// A private table holding the pages of `old` that have frames (tombstones are dropped
    /// here, in a copy no reader has yet), twice the size if those are over a quarter of it and
    /// the same size otherwise (repeated rollbacks must not grow a table for ever); and how many
    /// slots it uses.
    fn grown(old: &Table) -> (Table, usize) {
        let live = old
            .slots
            .iter()
            .filter(|slot| slot.load(Ordering::Acquire) as u32 != 0)
            .count();
        let capacity = if live * 4 > old.slots.len() {
            old.slots.len() * 2
        } else {
            old.slots.len()
        };
        let bigger = Table::with_capacity(capacity);
        for slot in old.slots.iter() {
            let slot = slot.load(Ordering::Acquire);
            if slot as u32 == 0 {
                continue;
            }
            let (at, _) = bigger.probe((slot >> 32) as u32);
            bigger.slots[at].store(slot, Ordering::Relaxed);
        }
        (bigger, live)
    }

    fn truncate_locked(&self, writer: &mut Writer, frame: u64) {
        let guard = epoch::pin();
        let generation = self.current(&guard);
        while let Some(&index) = writer.live.last() {
            let node = generation.arena.get(index);
            if node.frame() < frame {
                break;
            }
            writer.live.pop();
            let page = node.page();
            let shard = generation.shard(page);
            let table = shard.table.load(Ordering::Acquire, &guard);
            // SAFETY: as in `Generation::latest`.
            let table = unsafe { table.as_ref() }.expect("a shard always has a table");
            let (at, slot) = table.probe(page);
            debug_assert_eq!(
                slot as u32,
                index + 1,
                "the newest live node of a page is the head of its chain"
            );
            // The key stays (a tombstone when the chain empties): clearing it would cut the
            // probe chain of every key behind it that a reader is walking.
            table.slots[at].store(
                ((page as u64) << 32) | node.prev() as u64,
                Ordering::Release,
            );
        }
        writer.high_water = writer
            .live
            .last()
            .map(|&index| generation.arena.get(index).frame())
            .unwrap_or(0);
    }

    /// Replaces the generation by one holding only the live frames, dropping the garbage nodes
    /// and the tombstones (when there are enough garbage nodes, or `force`). Returns whether it
    /// did.
    fn rebuild_if_garbage(&self, writer: &mut Writer, force: bool) -> bool {
        let garbage = writer.garbage();
        if !force && (garbage < MIN_GARBAGE_FOR_REBUILD || garbage <= writer.live.len() as u64) {
            return false;
        }
        if garbage == 0 {
            return false;
        }
        let guard = epoch::pin();
        let old = self.current(&guard);
        let live: Vec<(u32, u64)> = writer
            .live
            .iter()
            .map(|&index| {
                let node = old.arena.get(index);
                (node.page(), node.frame())
            })
            .collect();
        // Build the new generation completely before anyone can see it.
        let fresh = Generation::new(self.shards);
        let mut rebuilt = Writer::new(self.shards);
        for (page, frame) in live {
            Self::append_into(&fresh, self.shards, &mut rebuilt, &guard, page, frame);
        }
        rebuilt.high_water = writer.high_water;
        rebuilt.table_copies += writer.table_copies;
        let old_shared = self
            .generation
            .swap(Owned::new(fresh), Ordering::AcqRel, &guard);
        // SAFETY: unlinked just now; freed by the epoch after the readers unpin.
        unsafe { guard.defer_destroy(old_shared) };
        guard.flush();
        *writer = rebuilt;
        true
    }
}

impl Drop for FrameIndex {
    fn drop(&mut self) {
        // SAFETY: `&mut self`: nobody else holds the index, so no reader is in the generation.
        unsafe {
            let generation = self
                .generation
                .load(Ordering::Relaxed, epoch::unprotected());
            if !generation.is_null() {
                drop(generation.into_owned());
            }
        }
    }
}

impl std::fmt::Debug for FrameIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let writer = self.writer.lock();
        f.debug_struct("FrameIndex")
            .field("live", &writer.live.len())
            .field("nodes", &writer.nodes)
            .field("high_water", &writer.high_water)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustc_hash::FxHashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64 as StdAtomicU64};

    /// The map this index replaces, with the semantics `LocalWalCoordination` has today
    /// (`cache_frame`'s rewind guard, `rollback_cache`, `latest_frame_in_range`).
    #[derive(Default)]
    struct Model {
        map: FxHashMap<u64, Vec<u64>>,
        high_water: u64,
    }

    impl Model {
        fn insert(&mut self, page: u64, frame: u64) {
            if frame <= self.high_water {
                self.truncate_from(frame);
            }
            self.map.entry(page).or_default().push(frame);
            self.high_water = frame;
        }

        fn truncate_from(&mut self, frame: u64) {
            self.map.retain(|_, frames| {
                while frames.last().is_some_and(|&f| f >= frame) {
                    frames.pop();
                }
                !frames.is_empty()
            });
            self.high_water = self
                .map
                .values()
                .filter_map(|frames| frames.last().copied())
                .max()
                .unwrap_or(0);
        }

        fn latest(&self, page: u64, min: u64, max: u64) -> Option<u64> {
            let frames = self.map.get(&page)?;
            let end = frames.partition_point(|&f| f <= max);
            let frame = *frames[..end].last()?;
            (min..=max).contains(&frame).then_some(frame)
        }

        fn all_frames(&self) -> Vec<(u64, u64)> {
            let mut out: Vec<(u64, u64)> = self
                .map
                .iter()
                .flat_map(|(page, frames)| frames.iter().map(|f| (*f, *page)))
                .collect();
            out.sort_unstable();
            out
        }

        fn iter_latest(&self, min: u64, max: u64) -> Vec<(u64, u64)> {
            let mut out: Vec<(u64, u64)> = self
                .map
                .keys()
                .filter_map(|&page| self.latest(page, min, max).map(|f| (page, f)))
                .collect();
            out.sort_unstable_by_key(|(page, _)| *page);
            out
        }
    }

    #[test]
    fn the_newest_frame_inside_the_range_is_found() {
        // The cases of `latest_frame_in_range_returns_the_newest_frame_inside_the_range`.
        let index = FrameIndex::default();
        for frame in [2, 5, 9, 14] {
            index.insert(7, frame).unwrap();
        }
        assert_eq!(index.latest(7, 0, 20), Some(14));
        assert_eq!(index.latest(7, 0, 13), Some(9));
        assert_eq!(index.latest(7, 5, 8), Some(5));
        assert_eq!(index.latest(7, 9, 9), Some(9));
        assert_eq!(index.latest(7, 6, 8), None);
        assert_eq!(index.latest(7, 15, 20), None);
        assert_eq!(index.latest(7, 0, 1), None);
        assert_eq!(index.latest(7, 9, 5), None, "an empty range");
        assert_eq!(index.latest(8, 0, 20), None, "another page");
        assert_eq!(index.latest(0, 0, 20), None, "no page 0");
    }

    #[test]
    fn pages_outside_the_range_of_the_index_are_refused_not_stored() {
        let index = FrameIndex::default();
        assert_eq!(index.insert(0, 1), Err(IndexError::PageOutOfRange));
        assert_eq!(
            index.insert(u32::MAX as u64 + 1, 1),
            Err(IndexError::PageOutOfRange)
        );
        assert!(index.insert(u32::MAX as u64, 1).is_ok());
        assert_eq!(index.latest(u32::MAX as u64, 0, 9), Some(1));
    }

    #[test]
    fn iter_latest_lists_every_page_once_by_page_number_within_the_range() {
        let index = FrameIndex::default();
        for (page, frame) in [(30, 1), (10, 2), (20, 3), (10, 4), (30, 5)] {
            index.insert(page, frame).unwrap();
        }
        assert_eq!(index.iter_latest(0, 9), vec![(10, 4), (20, 3), (30, 5)]);
        assert_eq!(index.iter_latest(0, 3), vec![(10, 2), (20, 3), (30, 1)]);
        assert_eq!(index.iter_latest(4, 5), vec![(10, 4), (30, 5)]);
        assert_eq!(index.iter_latest(6, 9), vec![]);
    }

    #[test]
    fn truncating_drops_frames_from_a_number_up_and_frame_numbers_can_be_reused() {
        let index = FrameIndex::default();
        for (page, frame) in [(1, 1), (2, 2), (1, 3), (3, 4), (2, 5)] {
            index.insert(page, frame).unwrap();
        }
        index.truncate_from(4);
        assert_eq!(index.high_water(), 3);
        assert_eq!(index.latest(1, 0, 9), Some(3));
        assert_eq!(index.latest(2, 0, 9), Some(2));
        assert_eq!(index.latest(3, 0, 9), None, "its only frame was dropped");
        assert_eq!(index.iter_latest(0, 9), vec![(1, 3), (2, 2)]);
        // The numbers 4 and 5 now hold other pages.
        index.insert(9, 4).unwrap();
        index.insert(1, 5).unwrap();
        assert_eq!(index.latest(9, 0, 9), Some(4));
        assert_eq!(index.latest(1, 0, 9), Some(5));
        assert_eq!(
            index.latest(1, 0, 4),
            Some(3),
            "the older frame is still behind it"
        );
        assert_eq!(index.latest(3, 0, 9), None);
    }

    #[test]
    fn inserting_a_frame_at_or_below_the_newest_rewinds_first() {
        let index = FrameIndex::default();
        for (page, frame) in [(1, 1), (2, 2), (3, 3)] {
            index.insert(page, frame).unwrap();
        }
        index.insert(5, 2).unwrap(); // frame 2 is reused: frames 2 and 3 are gone
        assert_eq!(index.latest(2, 0, 9), None);
        assert_eq!(index.latest(3, 0, 9), None);
        assert_eq!(index.latest(5, 0, 9), Some(2));
        assert_eq!(index.latest(1, 0, 9), Some(1));
        assert_eq!(index.high_water(), 2);
    }

    #[test]
    fn clearing_forgets_everything_and_starts_again() {
        let index = FrameIndex::default();
        for frame in 1..=100u64 {
            index.insert(frame, frame).unwrap();
        }
        index.clear();
        assert_eq!(index.latest(50, 0, 1000), None);
        assert_eq!(index.iter_latest(0, 1000), vec![]);
        assert_eq!(
            (index.high_water(), index.live_frames(), index.nodes()),
            (0, 0, 0)
        );
        index.insert(7, 1).unwrap();
        assert_eq!(index.latest(7, 0, 9), Some(1));
    }

    #[test]
    fn tables_grow_and_every_page_is_still_found() {
        let index = FrameIndex::new(4);
        let pages = 60_000u64;
        for page in 1..=pages {
            index.insert(page, page).unwrap();
        }
        for page in (1..=pages).step_by(7) {
            assert_eq!(index.latest(page, 0, pages), Some(page), "page {page}");
        }
        assert_eq!(index.latest(pages + 1, 0, u64::MAX), None);
        assert_eq!(index.iter_latest(0, pages).len() as u64, pages);
    }

    #[test]
    fn garbage_from_truncations_is_dropped_by_a_rebuild_and_nothing_is_lost() {
        let index = FrameIndex::new(4);
        for frame in 1..=100u64 {
            index.insert(frame, frame).unwrap();
        }
        // Many rolled-back commits of 1,000 frames each leave garbage nodes behind.
        let mut model = Model::default();
        for frame in 1..=100u64 {
            model.insert(frame, frame);
        }
        for round in 0..200u64 {
            for i in 0..1000u64 {
                index.insert(1000 + i, 101 + i).unwrap();
                model.insert(1000 + i, 101 + i);
            }
            index.truncate_from(101);
            model.truncate_from(101);
            assert_eq!(index.high_water(), 100, "round {round}");
        }
        assert!(
            (index.nodes() as u64) < 3 * MIN_GARBAGE_FOR_REBUILD + 1000,
            "garbage stays bounded: {} nodes",
            index.nodes()
        );
        for page in 1..=100u64 {
            assert_eq!(
                index.latest(page, 0, 1 << 20),
                model.latest(page, 0, 1 << 20)
            );
        }
        assert_eq!(index.iter_latest(0, 1 << 20), model.iter_latest(0, 1 << 20));
    }

    #[test]
    fn the_index_agrees_with_the_map_it_replaces_under_random_operations() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(5);
        for round in 0..30 {
            let index = FrameIndex::new(1 << rng.random_range(0..4));
            let mut model = Model::default();
            let mut next_frame = 1u64;
            for step in 0..800 {
                match rng.random_range(0..20) {
                    0..=13 => {
                        let page = rng.random_range(1..60u64);
                        index.insert(page, next_frame).unwrap();
                        model.insert(page, next_frame);
                        next_frame += 1;
                    }
                    14 | 15 => {
                        // roll back to a random earlier committed mark
                        let mark = rng.random_range(0..=model.high_water + 1);
                        index.truncate_from(mark + 1);
                        model.truncate_from(mark + 1);
                        next_frame = mark + 1;
                    }
                    16 => {
                        // a rewind: reuse a number at or below the newest
                        let back = rng.random_range(1..=model.high_water.max(1));
                        next_frame = back;
                    }
                    17 => {
                        if rng.random_range(0..4) == 0 {
                            index.clear();
                            model = Model::default();
                            next_frame = 1;
                        }
                    }
                    _ => {}
                }
                assert_eq!(
                    index.high_water(),
                    model.high_water,
                    "round {round} step {step}"
                );
                for _ in 0..6 {
                    let page = rng.random_range(0..64u64);
                    let a = rng.random_range(0..next_frame + 3);
                    let b = rng.random_range(0..next_frame + 3);
                    let (min, max) = (a.min(b), a.max(b));
                    assert_eq!(
                        index.latest(page, min, max),
                        model.latest(page, min, max),
                        "round {round} step {step}: page {page} range {min}..={max}"
                    );
                }
                assert_eq!(
                    index.iter_latest(0, u64::MAX),
                    model.iter_latest(0, u64::MAX),
                    "round {round} step {step}"
                );
                assert_eq!(
                    index.all_frames(),
                    model.all_frames(),
                    "round {round} step {step}"
                );
            }
        }
    }

    #[test]
    fn a_lookup_in_a_long_chain_takes_a_logarithmic_number_of_steps() {
        for frames in [10u64, 100, 1000, 5000, 100_000] {
            let index = FrameIndex::default();
            for frame in 1..=frames {
                index.insert(7, frame).unwrap();
            }
            index.take_examined_for_tests();
            let mut worst = 0;
            let mut total = 0;
            let probes = (1..=frames).step_by((frames / 997).max(1) as usize);
            let mut count = 0;
            for bound in probes {
                assert_eq!(index.latest(7, 0, bound), Some(bound));
                let steps = index.take_examined_for_tests();
                worst = worst.max(steps);
                total += steps;
                count += 1;
            }
            let log = u64::from(frames.ilog2() + 1);
            println!(
                "{frames} frames: worst {worst} steps, mean {:.1}, log2 {log}",
                total as f64 / count as f64
            );
            assert!(
                worst <= 3 * log,
                "{frames} frames: {worst} steps against log2 {log}"
            );
        }
    }

    #[test]
    fn nodes_are_found_across_the_chunk_boundaries_of_the_arena() {
        let mut expected = (0usize, 0usize);
        for index in 0..20_000u32 {
            let (chunk, at) = Arena::locate(index);
            assert_eq!((chunk, at), expected, "node {index}");
            expected.1 += 1;
            if expected.1 == FIRST << expected.0 {
                expected = (expected.0 + 1, 0);
            }
        }
        assert_eq!(
            Arena::locate(MAX_NODES - 1).0,
            CHUNKS - 1,
            "the last node is in the last chunk"
        );
    }

    #[test]
    fn an_index_that_grew_and_rolled_back_still_agrees_with_the_map() {
        // Tables grow (so the probe order stops following the order frames came in), then a
        // suffix is rolled back: no key may be cleared in place or a page behind it vanishes.
        use rand::{Rng, SeedableRng};
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(9);
        for round in 0..6 {
            let index = FrameIndex::new(2);
            let mut model = Model::default();
            let mut next_frame = 1u64;
            for step in 0..400 {
                let burst = rng.random_range(1..60);
                for _ in 0..burst {
                    let page = rng.random_range(1..3000u64);
                    index.insert(page, next_frame).unwrap();
                    model.insert(page, next_frame);
                    next_frame += 1;
                }
                if rng.random_range(0..3) == 0 {
                    let mark = rng.random_range(0..next_frame);
                    index.truncate_from(mark + 1);
                    model.truncate_from(mark + 1);
                    next_frame = mark + 1;
                }
                if step % 10 == 0 {
                    for page in 1..3000u64 {
                        assert_eq!(
                            index.latest(page, 0, u64::MAX),
                            model.latest(page, 0, u64::MAX),
                            "round {round} step {step} page {page}"
                        );
                    }
                    assert_eq!(
                        index.iter_latest(0, u64::MAX),
                        model.iter_latest(0, u64::MAX)
                    );
                }
            }
        }
    }

    #[test]
    fn repeated_rollbacks_of_distinct_pages_do_not_grow_the_tables_for_ever() {
        let index = FrameIndex::new(16);
        for frame in 1..=50u64 {
            index.insert(frame, frame).unwrap();
        }
        for round in 0..50u64 {
            for i in 0..1000u64 {
                index.insert(10_000 + round * 1000 + i, 51 + i).unwrap();
            }
            index.truncate_from(51);
        }
        assert!(
            index.nodes() < MIN_GARBAGE_FOR_REBUILD as u32,
            "no rebuild of the generation happened: {}",
            index.nodes()
        );
        assert!(
            index.table_slots() <= 8192,
            "tombstones were dropped at growth: {} slots",
            index.table_slots()
        );
        assert!(
            index.table_copies() < 2000,
            "a table is copied when its slots run out, not at every insert: {} copies",
            index.table_copies()
        );
        for frame in 1..=50u64 {
            assert_eq!(index.latest(frame, 0, 100), Some(frame));
        }
    }

    #[test]
    fn recovery_inserts_frames_grouped_by_page_in_any_order_without_rewinding() {
        // A scan hands over `page -> frames` in hash order.
        let index = FrameIndex::default();
        let mut model = Model::default();
        let pairs = vec![
            (30u64, 4u64),
            (10, 1),
            (30, 9),
            (20, 2),
            (10, 7),
            (20, 5),
            (40, 3),
        ];
        index.insert_recovered(pairs.clone()).unwrap();
        let mut sorted = pairs;
        sorted.sort_by_key(|&(_, frame)| frame);
        for (page, frame) in sorted {
            model.insert(page, frame);
        }
        assert_eq!(index.high_water(), 9);
        assert_eq!(index.iter_latest(0, 99), model.iter_latest(0, 99));
        assert_eq!(index.all_frames(), model.all_frames());
        assert_eq!(index.latest(10, 0, 6), Some(1));
        // It never rewinds: frames at or below the newest are refused, whole.
        assert_eq!(
            index.insert_recovered(vec![(50, 9), (51, 12)]),
            Err(IndexError::OutOfOrder)
        );
        assert_eq!(
            index.latest(51, 0, 99),
            None,
            "nothing of a refused batch went in"
        );
        assert_eq!(
            index.insert_recovered(vec![(50, 11), (51, 11)]),
            Err(IndexError::OutOfOrder),
            "two pages cannot share a frame"
        );
        assert_eq!(
            index.insert_recovered(vec![(0, 11)]),
            Err(IndexError::PageOutOfRange)
        );
        index.insert_recovered(vec![(50, 11), (51, 12)]).unwrap();
        index.insert(52, 13).unwrap();
        assert_eq!(index.latest(52, 0, 99), Some(13));
    }

    #[test]
    fn replacing_from_another_index_swaps_the_generation_in_place() {
        let live = FrameIndex::new(4);
        for frame in 1..=50u64 {
            live.insert(frame, frame).unwrap();
        }
        let restored = FrameIndex::new(4);
        for (page, frame) in [(7u64, 1u64), (8, 2), (7, 3)] {
            restored.insert(page, frame).unwrap();
        }
        live.replace_from(&restored);
        assert_eq!(live.latest(30, 0, 99), None, "what it held before is gone");
        assert_eq!(live.latest(7, 0, 99), Some(3));
        assert_eq!(live.latest(8, 0, 99), Some(2));
        assert_eq!(live.high_water(), 3);
        assert_eq!(live.all_frames(), vec![(1, 7), (2, 8), (3, 7)]);
        assert_eq!(restored.live_frames(), 0, "the source was left empty");
        assert_eq!(restored.latest(7, 0, 99), None);
        // It is a working index still, and the rewind guard knows the restored high water.
        live.insert(9, 4).unwrap();
        assert_eq!(live.latest(9, 0, 99), Some(4));
        live.insert(10, 2).unwrap();
        assert_eq!(
            live.latest(9, 0, 99),
            None,
            "frame 2 was reused: 3 and 4 were dropped"
        );
        live.replace_from(&live); // replacing from itself changes nothing
        assert_eq!(live.latest(10, 0, 99), Some(2));
    }

    #[test]
    fn two_indexes_replacing_from_each_other_cannot_wait_on_each_other() {
        // A-589: the two writer mutexes are taken in address order.
        let a = std::sync::Arc::new(FrameIndex::new(4));
        let b = std::sync::Arc::new(FrameIndex::new(4));
        a.insert(1, 1).unwrap();
        b.insert(2, 1).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        for flip in [false, true] {
            let (a, b, tx) = (a.clone(), b.clone(), tx.clone());
            std::thread::spawn(move || {
                for _ in 0..2000 {
                    if flip {
                        a.replace_from(&b);
                    } else {
                        b.replace_from(&a);
                    }
                }
                tx.send(()).unwrap();
            });
        }
        for _ in 0..2 {
            rx.recv_timeout(std::time::Duration::from_secs(30))
                .expect("a deadlock between two replace_from calls");
        }
    }

    #[test]
    fn the_count_of_table_copies_survives_a_rebuild_of_the_generation() {
        let index = FrameIndex::new(2);
        for page in 1..=400u64 {
            index.insert(page, page).unwrap();
        }
        assert!(index.table_copies() > 0);
        // Garbage enough for a rebuild of the generation (the node count falls when it happens).
        let mut copies = index.table_copies();
        let mut nodes = index.nodes();
        let mut rebuilds = 0;
        for round in 0..200u64 {
            // Distinct pages every round: the copies pile up, the live set stays small.
            for i in 0..1000u64 {
                index.insert(10_000 + round * 1000 + i, 401 + i).unwrap();
            }
            index.truncate_from(401);
            assert!(
                index.table_copies() >= copies,
                "round {round}: the count of copies fell from {copies} to {}",
                index.table_copies()
            );
            if index.nodes() < nodes {
                rebuilds += 1;
            }
            copies = index.table_copies();
            nodes = index.nodes();
        }
        assert!(rebuilds > 0, "the generation was rebuilt at least once");
    }

    #[test]
    fn readers_never_see_a_half_replaced_index() {
        // While the index is replaced again and again by one holding exactly frames 1..=N of
        // generation g, a reader that finds anything finds a frame of one generation.
        let index = FrameIndex::new(4);
        let generation = StdAtomicU64::new(0);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    while !done.load(Ordering::Acquire) {
                        for page in 1..=20u64 {
                            // Generation g holds page `p` at frame `g * 100 + p`.
                            if let Some(frame) = index.latest(page, 0, u64::MAX) {
                                assert_eq!(frame % 100, page, "a frame of another page");
                            }
                        }
                    }
                });
            }
            for g in 1..=300u64 {
                let next = FrameIndex::new(4);
                for page in 1..=20u64 {
                    next.insert(page, g * 100 + page).unwrap();
                }
                index.replace_from(&next);
                generation.store(g, Ordering::Release);
            }
            done.store(true, Ordering::Release);
        });
        assert_eq!(index.latest(5, 0, u64::MAX), Some(300 * 100 + 5));
    }

    /// Readers during a writer's commits, rollbacks, growth and restarts: a reader loads the
    /// published snapshot (generation, max_frame) with Acquire, looks pages up, and checks every
    /// answer against what the snapshot must see; an answer is only checked when the generation
    /// did not change while it looked (a real reader holds its read lock against a restart).
    #[test]
    fn readers_see_exactly_their_snapshot_while_the_writer_commits_rolls_back_grows_and_restarts() {
        // The page frame `f` of generation `g` holds.
        fn page_of(generation: u64, frame: u64) -> u64 {
            1 + (frame
                .wrapping_mul(2_654_435_761)
                .wrapping_add(generation * 977))
                % 9_000
        }
        fn newest_at(generation: u64, snapshot: u64, page: u64) -> Option<u64> {
            (1..=snapshot)
                .rev()
                .find(|&frame| page_of(generation, frame) == page)
        }
        let index = FrameIndex::new(8);
        // published = generation << 40 | max_frame
        let published = StdAtomicU64::new(0);
        let done = AtomicBool::new(false);
        let checked = StdAtomicU64::new(0);
        std::thread::scope(|scope| {
            for reader in 0..4u64 {
                let (index, published, done, checked) = (&index, &published, &done, &checked);
                scope.spawn(move || {
                    let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(reader + 1);
                    while !done.load(Ordering::Acquire) {
                        let before = published.load(Ordering::Acquire);
                        let (generation, snapshot) = (before >> 40, before & ((1 << 40) - 1));
                        for _ in 0..200 {
                            x ^= x << 13;
                            x ^= x >> 7;
                            x ^= x << 17;
                            let page = 1 + x % 9_000;
                            let found = index.latest(page, 0, snapshot);
                            if published.load(Ordering::Acquire) >> 40 != generation {
                                break; // restarted while looking: not this snapshot's to check
                            }
                            assert_eq!(
                                found,
                                newest_at(generation, snapshot, page),
                                "generation {generation} snapshot {snapshot} page {page}"
                            );
                            checked.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
            // The writer.
            let mut generation = 0u64;
            let mut committed = 0u64;
            for round in 0..300u64 {
                if round % 50 == 49 {
                    // restart: publish an empty snapshot of a new generation, then clear
                    generation += 1;
                    committed = 0;
                    published.store(generation << 40, Ordering::Release);
                    index.clear();
                    continue;
                }
                let batch = 30 + round % 17;
                // an uncommitted append, maybe rolled back
                for frame in committed + 1..=committed + batch {
                    index.insert(page_of(generation, frame), frame).unwrap();
                }
                if round % 5 == 3 {
                    index.truncate_from(committed + 1); // rollback
                    continue;
                }
                committed += batch;
                published.store(generation << 40 | committed, Ordering::Release);
            }
            done.store(true, Ordering::Release);
        });
        assert!(
            checked.load(Ordering::Relaxed) > 1000,
            "the readers did look"
        );
    }

    /// `cargo test --release --features shared_cache -- --ignored frame_index_bench --nocapture`
    #[test]
    #[ignore]
    fn frame_index_bench() {
        let pages = 20_000u64;
        let frames = 30_000u64;
        let index = FrameIndex::default();
        for frame in 1..=frames {
            index
                .insert(1 + (frame * 2_654_435_761) % pages, frame)
                .unwrap();
        }
        for readers in [1usize, 2, 4, 8] {
            let per = 3_000_000u64;
            let barrier = std::sync::Barrier::new(readers);
            let times: Vec<f64> = std::thread::scope(|scope| {
                (0..readers)
                    .map(|t| {
                        let (index, barrier) = (&index, &barrier);
                        scope.spawn(move || {
                            let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(t as u64 + 1);
                            let mut sum = 0u64;
                            barrier.wait();
                            let start = std::time::Instant::now();
                            for _ in 0..per {
                                x ^= x << 13;
                                x ^= x >> 7;
                                x ^= x << 17;
                                if let Some(f) = index.latest(1 + x % pages, 0, frames) {
                                    sum = sum.wrapping_add(f);
                                }
                            }
                            std::hint::black_box(sum);
                            start.elapsed().as_nanos() as f64 / per as f64
                        })
                    })
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|h| h.join().unwrap())
                    .collect()
            });
            let avg = times.iter().sum::<f64>() / times.len() as f64;
            println!("FrameIndex {readers} readers: {avg:.1} ns/call each");
        }
    }
}
