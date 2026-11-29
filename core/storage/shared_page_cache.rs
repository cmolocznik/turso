//! The shared page cache (Tier 1): one Database's cache of committed pages, shared by all of
//! its readers.
//!
//! Design: `autonomy-design/shared-page-cache.md`, sections 4, 9, 11 and 13. Pages are immutable
//! and versioned: the key is the page number and the version of that page a snapshot sees
//! (a WAL frame in a WAL generation, or the database file in a file epoch), so readers at the
//! same snapshot share one entry and a reader at an older snapshot reads an older one. No page
//! a writer can still change is ever here: the writer works on private copies (Tier 2) and a
//! commit donates its pages afterwards.
//!
//! Mechanics:
//! - sharded by page number only, so "is an older version of this page held" and the backfill
//!   re-key are one lookup under one shard lock; each shard has its own clock;
//! - a hit takes the shard's READ lock and bumps an atomic 2-bit reference count (GClock, 0..3,
//!   a page enters at 0): readers never exclude each other;
//! - an entry is `Arc<SharedPage>`: a reader that holds it keeps its bytes, and an entry whose
//!   `Arc` is held outside the cache is pinned and never evicted (its bytes stay charged), so
//!   the pool's accounting is the memory actually held;
//! - every byte is charged to the cache pool (`cache_pool`) before an entry is inserted, with
//!   no shard lock held, and returned when the entry leaves; a cache that is dropped returns
//!   what it held through its pool handle;
//! - the pool asks a cache to give bytes back through `PoolMember::evict_bytes`, which frees
//!   clean unpinned entries, coldest first, within the limit it is given;
//! - an entry may sit under two versions (the same bytes under a WAL frame and under the
//!   database file after a backfill): it is charged once and freed with its last version.
//!
//! Nothing waits: a miss reads into a private buffer and inserts after the read; a refused
//! admission leaves the page uncached for that reader.

use crate::io::Buffer;
use crate::storage::cache_pool::{
    Admission, DbConfig, DbHandle, Kind, OrgHandle, PoolError, PoolMember, Refusal,
};
use crate::storage::pager::{Page, PageRef};
use crate::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use crate::sync::{Arc, OnceLock, RwLock, Weak};
use rustc_hash::FxHashMap;

/// The reference count's ceiling (GClock): a page needs this many sweeps to go cold.
const REF_MAX: u8 = 3;

/// Which content of a page a snapshot sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Version {
    /// The WAL generation of a frame, or the database file's epoch.
    epoch: u64,
    /// The WAL frame, or 0 for the database file (frames are numbered from 1).
    frame: u64,
}

impl Version {
    /// The page as WAL frame `frame` of WAL generation `wal_gen` holds it.
    pub fn frame(frame: u64, wal_gen: u64) -> Self {
        debug_assert!(frame > 0, "WAL frames are numbered from 1");
        Self {
            epoch: wal_gen,
            frame,
        }
    }

    /// The page as the database file holds it in file epoch `db_file_epoch`.
    pub fn db_file(db_file_epoch: u64) -> Self {
        Self {
            epoch: db_file_epoch,
            frame: 0,
        }
    }

    pub fn is_db_file(&self) -> bool {
        self.frame == 0
    }

    /// The file epoch of a database-file version, `None` for a frame.
    pub fn db_file_epoch(&self) -> Option<u64> {
        self.is_db_file().then_some(self.epoch)
    }

    /// The WAL frame of a frame version, `None` for the database file.
    pub fn frame_number(&self) -> Option<u64> {
        (!self.is_db_file()).then_some(self.frame)
    }

    /// The WAL generation of a frame version, `None` for the database file.
    pub fn wal_generation(&self) -> Option<u64> {
        (!self.is_db_file()).then_some(self.epoch)
    }
}

/// A committed page, immutable once built: its bytes (shared with every `Page` made over them),
/// and a read-only `Arc<Page>` over those bytes, built the first time a reader asks for it (one
/// allocation per entry, not per hit).
///
/// The ownership graph is a DAG: `SharedPage` -> `Page` -> the bytes' `Buffer`; the `Page` never
/// points back, so there is no cycle. Who holds what decides whether the cache may evict it
/// (`is_pinned`): a reader that keeps only the `Arc<Page>` (having dropped its `Arc<SharedPage>`)
/// still pins the entry.
pub struct SharedPage {
    page_no: u32,
    bytes: Arc<Buffer>,
    page: OnceLock<PageRef>,
    /// Hotness (GClock), bumped on a hit without any lock.
    refs: AtomicU8,
}

impl SharedPage {
    pub fn page_no(&self) -> u32 {
        self.page_no
    }

    pub fn bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }

    /// The immutable bytes as a buffer, to hand to a write that only reads them (a checkpoint
    /// backfilling this page). Whoever holds it keeps the allocation alive.
    pub fn buffer(&self) -> &Arc<Buffer> {
        &self.bytes
    }

    /// The read-only page over these bytes, made on first use. Every caller gets a clone of the
    /// same `Arc<Page>`.
    pub fn page_ref(&self) -> &PageRef {
        self.page
            .get_or_init(|| Arc::new(Page::new_shared(self.page_no as i64, self.bytes.clone())))
    }

    /// Whether anything outside the cache holds this entry: the slot's `Arc<SharedPage>` (the
    /// caller's `this` is that one), a clone of the `Arc<Page>`, or a clone of the bytes' buffer
    /// taken out of the page. Called with the shard's write lock held, so no `get` runs
    /// concurrently and no new holder can appear except through a clone of something already
    /// held. `Arc::strong_count` is a relaxed read, so an acquire fence orders each hop of the
    /// graph after the count above it: a holder that dropped a count this reads as released
    /// also released what it touched.
    fn is_pinned(this: &Arc<SharedPage>) -> bool {
        if Arc::strong_count(this) > 1 {
            return true;
        }
        std::sync::atomic::fence(Ordering::Acquire);
        let page = this.page.get();
        if page.is_some_and(|page| Arc::strong_count(page) > 1) {
            return true;
        }
        std::sync::atomic::fence(Ordering::Acquire);
        // The bytes are owned by this entry, and by the `Page` once it exists.
        Arc::strong_count(&this.bytes) > 1 + usize::from(page.is_some())
    }

    fn bump(&self) {
        // Racy by design: a lost bump only makes a page look a little colder.
        let current = self.refs.load(Ordering::Relaxed);
        if current < REF_MAX {
            self.refs.store(current + 1, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Debug for SharedPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedPage")
            .field("page_no", &self.page_no)
            .field("len", &self.bytes.len())
            .field("has_page", &self.page.get().is_some())
            .finish()
    }
}

/// What an `insert` did.
#[derive(Debug)]
pub enum Inserted {
    /// The page is in the cache (the same `Arc` later hits return).
    Cached(Arc<SharedPage>),
    /// Another reader inserted the same version first: this is that entry; the bytes offered
    /// were dropped.
    Existing(Arc<SharedPage>),
    /// The pool refused the bytes: the page is usable by this reader and not cached.
    Uncached(Arc<SharedPage>, Refusal),
}

impl Inserted {
    pub fn page(&self) -> &Arc<SharedPage> {
        match self {
            Inserted::Cached(page) | Inserted::Existing(page) | Inserted::Uncached(page, _) => page,
        }
    }
}

/// What a `donate` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Donation {
    /// Cache held an older version of the page: the new one took its place (older unpinned
    /// versions removed, hotness inherited).
    Donated,
    /// The cache held no version of the page, so nothing was inserted: readers read it from
    /// the WAL if they ever want it.
    NotHeld,
    /// The pool refused the bytes.
    Refused(Refusal),
}

/// The counters of one cache, for tuning and tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    /// Entries a checkpoint made reachable as the database file's page as well.
    pub aliases: u64,
    /// Commit pages that replaced an older version of a page the cache held.
    pub donations: u64,
    pub evictions: u64,
    pub pinned_skipped: u64,
    pub bytes: u64,
    pub entries: u64,
    /// The page size the cache frees in units of (the Database's).
    pub page_size: u64,
    /// How many spills of a writer of this Database reserved their frame buffers from the pool.
    pub spill_reservations: u64,
}

struct Slot {
    page: Arc<SharedPage>,
    /// The versions this entry is reachable under (one, or two after a backfill alias).
    versions: [Option<Version>; 2],
}

impl Slot {
    fn count(&self) -> usize {
        self.versions.iter().flatten().count()
    }
}

/// A page number's entries: almost always one.
enum Versions {
    One(Version, u32),
    Many(Vec<(Version, u32)>),
}

impl Versions {
    fn find(&self, version: Version) -> Option<u32> {
        match self {
            Versions::One(v, slot) => (*v == version).then_some(*slot),
            Versions::Many(list) => list
                .iter()
                .find(|(v, _)| *v == version)
                .map(|(_, slot)| *slot),
        }
    }

    fn push(&mut self, version: Version, slot: u32) {
        match self {
            Versions::One(v, s) => {
                *self = Versions::Many(vec![(*v, *s), (version, slot)]);
            }
            Versions::Many(list) => list.push((version, slot)),
        }
    }

    /// Removes `version`; returns whether any version remains.
    fn remove(&mut self, version: Version) -> bool {
        match self {
            Versions::One(v, _) => *v != version,
            Versions::Many(list) => {
                list.retain(|(v, _)| *v != version);
                !list.is_empty()
            }
        }
    }

    fn entries(&self) -> Vec<(Version, u32)> {
        match self {
            Versions::One(v, s) => vec![(*v, *s)],
            Versions::Many(list) => list.clone(),
        }
    }
}

#[derive(Default)]
struct ShardInner {
    slots: Vec<Option<Slot>>,
    free: Vec<u32>,
    /// The clock hand: where the next sweep starts.
    hand: usize,
    index: FxHashMap<u32, Versions>,
    bytes: u64,
    entries: u64,
    /// Pages freed under the lock: dropped (and wiped) by `finish`, after it is released.
    retired: Vec<Arc<SharedPage>>,
}

/// Releases a shard's write lock, then drops what was freed under it (a wipe or a deallocation
/// is not done while readers wait).
fn finish(mut guard: impl std::ops::DerefMut<Target = ShardInner>) {
    let dead = std::mem::take(&mut guard.retired);
    drop(guard);
    drop(dead);
}

impl ShardInner {
    fn add_slot(&mut self, slot: Slot) -> u32 {
        self.bytes += slot.page.bytes.len() as u64;
        self.entries += 1;
        match self.free.pop() {
            Some(id) => {
                self.slots[id as usize] = Some(slot);
                id
            }
            None => {
                self.slots.push(Some(slot));
                (self.slots.len() - 1) as u32
            }
        }
    }

    fn attach(&mut self, page_no: u32, version: Version, slot: u32) {
        match self.index.get_mut(&page_no) {
            Some(versions) => versions.push(version, slot),
            None => {
                self.index.insert(page_no, Versions::One(version, slot));
            }
        }
    }

    /// Frees a slot and every version it is reachable under; returns the bytes freed.
    fn free_slot(&mut self, id: u32) -> u64 {
        let Some(slot) = self.slots[id as usize].take() else {
            return 0;
        };
        let page_no = slot.page.page_no;
        for version in slot.versions.iter().flatten() {
            if let Some(versions) = self.index.get_mut(&page_no) {
                if !versions.remove(*version) {
                    self.index.remove(&page_no);
                }
            }
        }
        self.free.push(id);
        let bytes = slot.page.bytes.len() as u64;
        self.bytes -= bytes;
        self.entries -= 1;
        self.retired.push(slot.page);
        bytes
    }

    /// Gives back the slab of a shard that holds nothing, so a Database that once held a lot
    /// does not scan (or keep) empty slots for ever.
    fn compact_if_empty(&mut self) {
        if self.entries == 0 && !self.slots.is_empty() {
            self.slots = Vec::new();
            self.free = Vec::new();
            self.hand = 0;
        }
    }

    /// Removes one version (and the entry, with its last version); returns the bytes freed.
    fn remove_version(&mut self, page_no: u32, version: Version) -> u64 {
        let Some(id) = self.index.get(&page_no).and_then(|v| v.find(version)) else {
            return 0;
        };
        let slot = self.slots[id as usize].as_mut().expect("indexed slot");
        if slot.count() > 1 {
            for v in slot.versions.iter_mut() {
                if *v == Some(version) {
                    *v = None;
                }
            }
            if let Some(versions) = self.index.get_mut(&page_no) {
                if !versions.remove(version) {
                    self.index.remove(&page_no);
                }
            }
            0
        } else {
            self.free_slot(id)
        }
    }
}

struct Shard {
    inner: RwLock<ShardInner>,
}

/// One Database's shared page cache.
pub struct SharedPageCache {
    shards: Box<[Shard]>,
    mask: usize,
    handle: OnceLock<DbHandle>,
    /// The page size the Database uses (one page's bytes: the unit a sweep frees in). It is
    /// learned when the Database's page size is, if the cache was opened before.
    page_size: AtomicU64,
    wipe: bool,
    /// Rotates the shard an eviction starts at, so no shard is always the one that gives.
    cursor: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    aliases: AtomicU64,
    donations: AtomicU64,
    spill_reservations: AtomicU64,
    evictions: AtomicU64,
    pinned_skipped: AtomicU64,
}

impl SharedPageCache {
    /// Opens a cache for one Database in `org`'s part of the pool. `shards` is rounded up to a
    /// power of two. `wipe` zeroes freed pages (decrypted or codec'd Databases).
    pub fn open(
        org: &OrgHandle,
        config: DbConfig,
        page_size: usize,
        shards: usize,
        wipe: bool,
    ) -> Result<Arc<Self>, PoolError> {
        let count = shards.max(1).next_power_of_two();
        let cache = Arc::new(Self {
            shards: (0..count)
                .map(|_| Shard {
                    inner: RwLock::new(ShardInner::default()),
                })
                .collect(),
            mask: count - 1,
            handle: OnceLock::new(),
            page_size: AtomicU64::new(page_size as u64),
            wipe,
            cursor: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            aliases: AtomicU64::new(0),
            donations: AtomicU64::new(0),
            spill_reservations: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            pinned_skipped: AtomicU64::new(0),
        });
        let member: Weak<dyn PoolMember> = Arc::downgrade(&cache) as Weak<dyn PoolMember>;
        let handle = org.register_db(config, member)?;
        // Every shared byte is a candidate: the cache decides what it can give when asked (a
        // pinned page is skipped then). Never narrowed, so no interleaving can hide a cache.
        handle.set_evictable(u64::MAX);
        assert!(cache.handle.set(handle).is_ok());
        Ok(cache)
    }

    /// The page size the cache frees in units of (the Database's).
    pub fn page_size(&self) -> u64 {
        self.page_size.load(Ordering::Relaxed)
    }

    /// The Database's page size became known or changed (a new database takes its size from its
    /// first page): sweeps free in units of it from now on.
    pub fn set_page_size(&self, bytes: u64) {
        self.page_size.store(bytes, Ordering::Relaxed);
    }

    fn handle(&self) -> &DbHandle {
        self.handle.get().expect("registered at open")
    }

    fn shard(&self, page_no: u32) -> &Shard {
        // Fibonacci hashing spreads runs of consecutive page numbers over the shards.
        let h = (page_no as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        &self.shards[h as usize & self.mask]
    }

    /// The page as `version` holds it, if cached: a read lock and an atomic bump.
    pub fn get(&self, page_no: u32, version: Version) -> Option<Arc<SharedPage>> {
        // A cache that is read is not idle, however few misses it has (a load of the clock and
        // a store only when the epoch moved).
        self.handle().touch();
        let guard = self.shard(page_no).inner.read();
        let found = guard
            .index
            .get(&page_no)
            .and_then(|versions| versions.find(version))
            .and_then(|id| guard.slots[id as usize].as_ref())
            .map(|slot| {
                slot.page.bump();
                slot.page.clone()
            });
        drop(guard);
        match found {
            Some(_) => self.hits.fetch_add(1, Ordering::Relaxed),
            None => self.misses.fetch_add(1, Ordering::Relaxed),
        };
        found
    }

    /// Whether any version of the page is cached (no bump, no counters).
    pub fn holds(&self, page_no: u32) -> bool {
        self.shard(page_no)
            .inner
            .read()
            .index
            .contains_key(&page_no)
    }

    fn build(&self, page_no: u32, data: Box<[u8]>) -> Arc<SharedPage> {
        Arc::new(SharedPage {
            page_no,
            bytes: Arc::new(Buffer::new_owned(data, self.wipe)),
            page: OnceLock::new(),
            refs: AtomicU8::new(0),
        })
    }

    /// Inserts a page a reader just read, under the version it read. The bytes are charged to
    /// the pool first (no shard lock held); a duplicate is dropped for the existing entry.
    pub fn insert(&self, page_no: u32, version: Version, data: Box<[u8]>) -> Inserted {
        let bytes = data.len() as u64;
        let page = self.build(page_no, data);
        match self.handle().admit(bytes, Kind::Tier1) {
            Admission::Refused(refusal) => return Inserted::Uncached(page, refusal),
            Admission::Granted | Admission::GrantedOverBudget => {}
        }
        let mut guard = self.shard(page_no).inner.write();
        if let Some(id) = guard
            .index
            .get(&page_no)
            .and_then(|versions| versions.find(version))
        {
            let existing = guard.slots[id as usize]
                .as_ref()
                .expect("indexed slot")
                .page
                .clone();
            drop(guard);
            self.handle().release(bytes, Kind::Tier1);
            return Inserted::Existing(existing);
        }
        let id = guard.add_slot(Slot {
            page: page.clone(),
            versions: [Some(version), None],
        });
        guard.attach(page_no, version, id);
        drop(guard);
        self.inserts.fetch_add(1, Ordering::Relaxed);
        Inserted::Cached(page)
    }

    /// A commit's page, as the newest version: taken only if the cache already holds an older
    /// version of this page number (the hot pages readers use). The older versions that no
    /// reader holds are replaced in place, their hotness inherited, with no admission at all
    /// when their bytes cover the new page's (a donation never evicts a reader's page to make
    /// room for itself). Only when they do not (every older version is pinned, or the sizes
    /// differ) is the difference admitted, with no lock held, and the check repeated.
    pub fn donate(&self, page_no: u32, version: Version, data: Box<[u8]>) -> Donation {
        let bytes = data.len() as u64;
        let mut page = Some(self.build(page_no, data));
        // Bytes admitted from the pool but not yet placed.
        let mut admitted = 0u64;
        for _ in 0..3 {
            let mut guard = self.shard(page_no).inner.write();
            let Some(existing) = guard.index.get(&page_no) else {
                finish(guard);
                self.give_back(admitted);
                return Donation::NotHeld;
            };
            let entries = existing.entries();
            if entries.iter().any(|(v, _)| *v == version) {
                finish(guard);
                self.give_back(admitted);
                return Donation::Donated;
            }
            // Entries this donation supersedes and no reader holds, once each: one is superseded
            // only if EVERY version it is reachable under is older (an entry aliased under a
            // newer frame and the database file is not freed by a delayed donation).
            let mut older: Vec<u32> = Vec::new();
            let mut hotness = 0;
            for (_, id) in &entries {
                let Some(slot) = guard.slots[*id as usize].as_ref() else {
                    continue;
                };
                if older.contains(id)
                    || !slot
                        .versions
                        .iter()
                        .flatten()
                        .all(|v| is_older(*v, version))
                {
                    continue;
                }
                hotness = hotness.max(slot.page.refs.load(Ordering::Relaxed));
                if !SharedPage::is_pinned(&slot.page) {
                    older.push(*id);
                }
            }
            let freed: u64 = older
                .iter()
                .map(|id| {
                    guard.slots[*id as usize]
                        .as_ref()
                        .map_or(0, |s| s.page.bytes.len() as u64)
                })
                .sum();
            let need = bytes.saturating_sub(freed);
            if admitted >= need {
                for id in older {
                    guard.free_slot(id);
                }
                let page = page.take().expect("placed once");
                page.refs.store(hotness, Ordering::Relaxed);
                let id = guard.add_slot(Slot {
                    page,
                    versions: [Some(version), None],
                });
                guard.attach(page_no, version, id);
                finish(guard);
                // What the old versions held and the admission paid beyond the new page.
                let surplus = freed + admitted - bytes;
                self.give_back(surplus);
                self.inserts.fetch_add(1, Ordering::Relaxed);
                self.donations.fetch_add(1, Ordering::Relaxed);
                return Donation::Donated;
            }
            finish(guard);
            match self.handle().admit(need - admitted, Kind::Tier1) {
                Admission::Refused(refusal) => {
                    self.give_back(admitted);
                    return Donation::Refused(refusal);
                }
                Admission::Granted | Admission::GrantedOverBudget => admitted = need,
            }
        }
        // The cache kept changing under it: give up rather than loop.
        self.give_back(admitted);
        Donation::NotHeld
    }

    fn give_back(&self, bytes: u64) {
        if bytes > 0 {
            self.handle().release(bytes, Kind::Tier1);
        }
    }

    /// Makes the entry cached under `from` reachable under `to` as well, without a second
    /// copy: a backfill aliases a frame's page to the database file (the same immutable
    /// bytes). Returns whether `from` was cached and could take the alias. Whatever `to` held
    /// before is detached (readers that hold it keep their own copy; it was older content and
    /// must not be found again), and only after it is known that the alias fits.
    pub fn alias(&self, page_no: u32, from: Version, to: Version) -> bool {
        let mut guard = self.shard(page_no).inner.write();
        let Some(from_id) = guard.index.get(&page_no).and_then(|v| v.find(from)) else {
            finish(guard);
            return false;
        };
        if from_id_has(&guard, from_id, to) {
            finish(guard);
            self.aliases.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        let has_room = guard.slots[from_id as usize]
            .as_ref()
            .is_some_and(|slot| slot.versions.iter().any(|v| v.is_none()));
        if !has_room {
            finish(guard);
            return false;
        }
        let freed = guard.remove_version(page_no, to);
        let slot = guard.slots[from_id as usize]
            .as_mut()
            .expect("indexed slot");
        let free_entry = slot
            .versions
            .iter_mut()
            .find(|v| v.is_none())
            .expect("room was checked");
        *free_entry = Some(to);
        guard.attach(page_no, to, from_id);
        finish(guard);
        self.give_back(freed);
        self.aliases.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Removes `version` of a page (and the entry with its last version), whether pinned or
    /// not: readers that hold it keep their `Arc`, the cache stops offering it. Returns the
    /// bytes returned to the pool (0 while another version keeps the entry).
    pub fn remove(&self, page_no: u32, version: Version) -> u64 {
        let mut guard = self.shard(page_no).inner.write();
        let freed = guard.remove_version(page_no, version);
        guard.compact_if_empty();
        finish(guard);
        self.give_back(freed);
        freed
    }

    /// Removes every version for which `stale` is true (a retired WAL generation, an old
    /// database-file epoch, a truncated range). Returns the bytes returned to the pool.
    pub fn remove_where(&self, stale: impl Fn(u32, Version) -> bool) -> u64 {
        let mut total = 0;
        for shard in self.shards.iter() {
            let mut guard = shard.inner.write();
            let doomed: Vec<(u32, Version)> = guard
                .index
                .iter()
                .flat_map(|(page_no, versions)| {
                    versions
                        .entries()
                        .into_iter()
                        .filter(|(v, _)| stale(*page_no, *v))
                        .map(|(v, _)| (*page_no, v))
                        .collect::<Vec<_>>()
                })
                .collect();
            let mut freed = 0;
            for (page_no, version) in doomed {
                freed += guard.remove_version(page_no, version);
            }
            guard.compact_if_empty();
            finish(guard);
            self.give_back(freed);
            total += freed;
        }
        total
    }

    pub fn stats(&self) -> CacheStats {
        let (bytes, entries) = self.shards.iter().fold((0, 0), |(b, e), shard| {
            let guard = shard.inner.read();
            (b + guard.bytes, e + guard.entries)
        });
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            aliases: self.aliases.load(Ordering::Relaxed),
            donations: self.donations.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            pinned_skipped: self.pinned_skipped.load(Ordering::Relaxed),
            bytes,
            entries,
            page_size: self.page_size(),
            spill_reservations: self.spill_reservations.load(Ordering::Relaxed),
        }
    }

    /// Notes that a spill reserved its frame buffers from the pool (a counter for tests and tuning).
    pub fn note_spill_reservation(&self) {
        self.spill_reservations.fetch_add(1, Ordering::Relaxed);
    }

    /// Test only: every index entry points at a live slot that lists that version for that
    /// page, every slot's versions are indexed, the free list holds only empty slots, and the
    /// byte and entry counts add up.
    #[cfg(test)]
    pub(crate) fn check_invariants(&self) {
        for (n, shard) in self.shards.iter().enumerate() {
            let guard = shard.inner.read();
            let mut indexed = 0usize;
            for (page_no, versions) in guard.index.iter() {
                for (version, id) in versions.entries() {
                    indexed += 1;
                    let slot = guard.slots[id as usize].as_ref().unwrap_or_else(|| {
                        panic!("shard {n}: page {page_no} {version:?} points at an empty slot {id}")
                    });
                    assert_eq!(
                        slot.page.page_no, *page_no,
                        "shard {n}: slot {id} holds another page"
                    );
                    assert!(
                        slot.versions.contains(&Some(version)),
                        "shard {n}: slot {id} does not list {version:?}"
                    );
                }
            }
            let mut listed = 0usize;
            let mut bytes = 0u64;
            let mut entries = 0u64;
            for slot in guard.slots.iter().flatten() {
                listed += slot.count();
                assert!(slot.count() >= 1, "shard {n}: a slot with no version");
                bytes += slot.page.bytes.len() as u64;
                entries += 1;
            }
            assert_eq!(indexed, listed, "shard {n}: index and slots disagree");
            assert_eq!(guard.bytes, bytes, "shard {n}: byte count");
            assert_eq!(guard.entries, entries, "shard {n}: entry count");
            for id in &guard.free {
                assert!(
                    guard.slots[*id as usize].is_none(),
                    "shard {n}: free slot {id} is in use"
                );
            }
            let free_unique: std::collections::HashSet<_> = guard.free.iter().collect();
            assert_eq!(
                free_unique.len(),
                guard.free.len(),
                "shard {n}: a slot is free twice"
            );
        }
    }

    /// The pool handle, for the owner of the cache (to charge a writer's private bytes).
    pub fn pool_handle(&self) -> &DbHandle {
        self.handle()
    }

    /// One sweep of one shard under its write lock: frees unpinned entries whose count is zero
    /// until `want` bytes are freed, never one that would pass `limit`. With `cool`, entries
    /// that are not cold have their count lowered as the hand passes (GClock), for up to
    /// `REF_MAX + 1` revolutions and only while a revolution still makes progress; without it
    /// only entries already cold go and nothing is cooled. Returns the bytes freed.
    fn sweep(&self, shard: &Shard, want: u64, limit: u64, cool: bool) -> u64 {
        let mut guard = shard.inner.write();
        if guard.entries == 0 {
            guard.compact_if_empty();
            finish(guard);
            return 0;
        }
        let mut freed = 0;
        let mut skipped = 0;
        let revolutions = if cool { REF_MAX as usize + 1 } else { 1 };
        'revolutions: for revolution in 0..revolutions {
            let mut progress = false;
            let slots = guard.slots.len();
            for _ in 0..slots {
                if freed >= want || limit - freed < self.page_size() {
                    break 'revolutions;
                }
                let at = guard.hand % slots;
                guard.hand = at + 1;
                let Some(slot) = guard.slots[at].as_ref() else {
                    continue;
                };
                if SharedPage::is_pinned(&slot.page) {
                    if revolution == 0 {
                        skipped += 1;
                    }
                    continue;
                }
                let refs = slot.page.refs.load(Ordering::Relaxed);
                if refs > 0 {
                    if cool {
                        slot.page.refs.store(refs - 1, Ordering::Relaxed);
                        progress = true;
                    }
                    continue;
                }
                if freed + slot.page.bytes.len() as u64 > limit {
                    continue;
                }
                freed += guard.free_slot(at as u32);
                self.evictions.fetch_add(1, Ordering::Relaxed);
                progress = true;
            }
            if !progress {
                break;
            }
        }
        guard.compact_if_empty();
        finish(guard);
        if skipped > 0 {
            self.pinned_skipped.fetch_add(skipped, Ordering::Relaxed);
        }
        freed
    }
}

/// Whether content under `existing` is older than a donation under `new`: the database file's
/// (as of a backfill) is older than any frame donated after it; frames order by generation, then
/// number; a delayed donation never supersedes a newer frame.
fn is_older(existing: Version, new: Version) -> bool {
    if new.is_db_file() {
        return false;
    }
    if existing.is_db_file() {
        return true;
    }
    (existing.epoch, existing.frame) < (new.epoch, new.frame)
}

fn from_id_has(guard: &ShardInner, id: u32, version: Version) -> bool {
    guard.slots[id as usize]
        .as_ref()
        .is_some_and(|slot| slot.versions.contains(&Some(version)))
}

impl PoolMember for SharedPageCache {
    fn evict_bytes(&self, want: u64, limit: u64) -> u64 {
        let want = want.min(limit);
        let shards = self.shards.len();
        let start = self.cursor.fetch_add(1, Ordering::Relaxed) as usize;
        let mut freed = 0;
        // Nothing smaller than a page can be freed: stop when the limit has no room for one.
        let room = |freed: u64| limit - freed >= self.page_size();
        // Cold pages first, from every shard: an even share from each, then whatever is still
        // needed from whichever has more. Only then, if the cold ones were not enough, a
        // cooling sweep (GClock) that takes colder-than-hot pages and lowers the rest.
        let quota = want.div_ceil(shards as u64).max(self.page_size());
        for pass in 0..2 {
            for i in 0..shards {
                if freed >= want || !room(freed) {
                    break;
                }
                let shard = &self.shards[(start + i) & self.mask];
                let ask = if pass == 0 {
                    quota.min(want - freed)
                } else {
                    want - freed
                };
                let got = self.sweep(shard, ask, limit - freed, false);
                freed += got;
                self.give_back(got);
            }
        }
        for i in 0..shards {
            if freed >= want || !room(freed) {
                break;
            }
            let shard = &self.shards[(start + i) & self.mask];
            let got = self.sweep(shard, want - freed, limit - freed, true);
            freed += got;
            self.give_back(got);
        }
        freed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::cache_pool::{CachePool, OrgConfig, PoolConfig};

    use crate::io::owned_slice_tests::{LEFT_BEHIND, WIPED_SLICES as WIPED_PAGES};

    /// The wipe counters are global: tests that read them run one at a time.
    static WIPE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    const PAGE: usize = 4096;
    const KIB: u64 = 1024;
    const MIB: u64 = 1 << 20;

    /// The bytes of a page at a version: derived from both, so a wrong answer is visible.
    fn page_bytes(page_no: u32, version: Version) -> Box<[u8]> {
        let mut data = vec![(page_no % 251) as u8; PAGE];
        data[0..4].copy_from_slice(&page_no.to_le_bytes());
        data[4..12].copy_from_slice(&version.epoch.to_le_bytes());
        data[12..20].copy_from_slice(&version.frame.to_le_bytes());
        data.into_boxed_slice()
    }

    fn matches(page: &SharedPage, page_no: u32, version: Version) -> bool {
        page.bytes() == &*page_bytes(page_no, version)
    }

    fn pool(budget: u64) -> Arc<CachePool> {
        CachePool::new(PoolConfig {
            budget,
            spill_high_water: budget,
            idle_epochs: 2,
            writer_min_bytes: 0,
        })
    }

    fn org(pool: &Arc<CachePool>, floor: u64) -> OrgHandle {
        pool.register_org(OrgConfig {
            floor,
            cap: pool.budget(),
            weight: 1,
        })
        .unwrap()
    }

    fn cache_in(org: &OrgHandle, floor: u64, cap: u64) -> Arc<SharedPageCache> {
        SharedPageCache::open(
            org,
            DbConfig {
                floor,
                cap,
                readers_floor: 0,
            },
            PAGE,
            4,
            false,
        )
        .unwrap()
    }

    fn solo(budget: u64) -> (Arc<CachePool>, OrgHandle, Arc<SharedPageCache>) {
        let pool = pool(budget);
        let org = org(&pool, 0);
        let cache = cache_in(&org, 0, budget);
        (pool, org, cache)
    }

    fn put(cache: &SharedPageCache, page_no: u32, version: Version) -> Inserted {
        cache.insert(page_no, version, page_bytes(page_no, version))
    }

    #[test]
    fn a_page_inserted_under_a_version_is_found_under_that_version_only() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(7, 1);
        assert!(matches!(put(&cache, 5, v), Inserted::Cached(_)));
        let hit = cache.get(5, v).expect("hit");
        assert!(matches(&hit, 5, v));
        assert!(
            cache.get(5, Version::frame(8, 1)).is_none(),
            "another frame"
        );
        assert!(
            cache.get(5, Version::frame(7, 2)).is_none(),
            "another generation"
        );
        assert!(
            cache.get(5, Version::db_file(1)).is_none(),
            "the file is another version"
        );
        assert!(cache.get(6, v).is_none(), "another page");
        assert_eq!(pool.used(), PAGE as u64);
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses, stats.entries), (1, 4, 1));
    }

    #[test]
    fn versions_of_one_page_coexist_for_readers_at_different_snapshots() {
        let (pool, _org, cache) = solo(MIB);
        let old = Version::frame(3, 1);
        let new = Version::frame(9, 1);
        put(&cache, 5, old);
        put(&cache, 5, new);
        put(&cache, 5, Version::db_file(1));
        for v in [old, new, Version::db_file(1)] {
            assert!(matches(&cache.get(5, v).unwrap(), 5, v));
        }
        assert_eq!(pool.used(), 3 * PAGE as u64);
    }

    #[test]
    fn a_duplicate_insert_keeps_the_first_entry_and_charges_once() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(7, 1);
        let Inserted::Cached(first) = put(&cache, 5, v) else {
            panic!("first insert caches")
        };
        let Inserted::Existing(second) = put(&cache, 5, v) else {
            panic!("second insert finds the first")
        };
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(pool.used(), PAGE as u64, "the duplicate's bytes went back");
        assert_eq!(cache.stats().inserts, 1);
    }

    #[test]
    fn a_refused_admission_leaves_the_page_usable_and_uncached() {
        let pool = pool(2 * PAGE as u64);
        let org = org(&pool, 0);
        let cache = cache_in(&org, 0, PAGE as u64); // cap: one page
        let v = Version::frame(1, 1);
        put(&cache, 1, v);
        // The cap is reached; the readers' floor is 0 so the cache evicts its own page to
        // make room, and the second page is cached instead.
        assert!(matches!(put(&cache, 2, v), Inserted::Cached(_)));
        assert_eq!(pool.used(), PAGE as u64);
        // Pin the cached page: nothing can be evicted, so the next insert is refused.
        let held = cache.get(2, v).unwrap();
        let Inserted::Uncached(page, Refusal::AtCap) = put(&cache, 3, v) else {
            panic!("a refusal at the cap")
        };
        assert!(matches(&page, 3, v), "the reader still has its bytes");
        assert!(cache.get(3, v).is_none(), "and nothing was cached");
        assert_eq!(pool.used(), PAGE as u64);
        drop(held);
    }

    #[test]
    fn an_alias_is_one_entry_under_two_versions_charged_once_and_freed_with_its_last() {
        let (pool, _org, cache) = solo(MIB);
        let frame = Version::frame(4, 1);
        let file = Version::db_file(1);
        put(&cache, 9, frame);
        assert!(cache.alias(9, frame, file));
        let a = cache.get(9, frame).unwrap();
        let b = cache.get(9, file).unwrap();
        assert!(Arc::ptr_eq(&a, &b), "the same immutable bytes");
        drop((a, b));
        assert_eq!(pool.used(), PAGE as u64, "charged once");
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(
            cache.remove(9, frame),
            0,
            "the file version keeps the entry"
        );
        assert!(cache.get(9, frame).is_none());
        assert!(cache.get(9, file).is_some());
        assert_eq!(pool.used(), PAGE as u64);
        assert_eq!(
            cache.remove(9, file),
            PAGE as u64,
            "the last version frees it"
        );
        assert_eq!(pool.used(), 0);
        assert!(!cache.holds(9));
    }

    #[test]
    fn a_donation_replaces_older_unpinned_versions_and_inherits_their_hotness() {
        let (pool, _org, cache) = solo(MIB);
        let old = Version::frame(3, 1);
        let new = Version::frame(9, 1);
        assert_eq!(
            cache.donate(5, new, page_bytes(5, new)),
            Donation::NotHeld,
            "pages no reader holds are not taken"
        );
        assert_eq!(pool.used(), 0);
        put(&cache, 5, old);
        for _ in 0..3 {
            cache.get(5, old);
        }
        assert_eq!(cache.donate(5, new, page_bytes(5, new)), Donation::Donated);
        assert!(
            cache.get(5, old).is_none(),
            "the superseded version is gone"
        );
        let fresh = cache.get(5, new).unwrap();
        assert!(matches(&fresh, 5, new));
        assert_eq!(
            fresh.refs.load(Ordering::Relaxed),
            REF_MAX,
            "hot stays hot: the hotness was inherited, not started over"
        );
        assert_eq!(pool.used(), PAGE as u64, "one page replaced one page");
    }

    #[test]
    fn a_donation_leaves_a_version_a_reader_still_holds() {
        let (pool, _org, cache) = solo(MIB);
        let old = Version::frame(3, 1);
        let new = Version::frame(9, 1);
        put(&cache, 5, old);
        let held = cache.get(5, old).unwrap();
        assert_eq!(cache.donate(5, new, page_bytes(5, new)), Donation::Donated);
        assert!(
            matches(&cache.get(5, old).unwrap(), 5, old),
            "the pinned old version stays"
        );
        assert!(matches(&cache.get(5, new).unwrap(), 5, new));
        assert_eq!(pool.used(), 2 * PAGE as u64);
        drop(held);
    }

    #[test]
    fn eviction_frees_cold_pages_first_never_more_than_the_limit_and_returns_the_bytes() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..64u32 {
            put(&cache, page, v);
        }
        // Pages 0..32 are hot.
        for _ in 0..3 {
            for page in 0..32u32 {
                cache.get(page, v);
            }
        }
        let freed = cache.evict_bytes(16 * PAGE as u64, 16 * PAGE as u64);
        assert_eq!(freed, 16 * PAGE as u64);
        assert_eq!(pool.used(), 48 * PAGE as u64);
        let hot_left = (0..32u32).filter(|p| cache.get(*p, v).is_some()).count();
        let cold_left = (32..64u32).filter(|p| cache.get(*p, v).is_some()).count();
        assert_eq!(hot_left, 32, "the hot half stayed");
        assert_eq!(cold_left, 16, "the cold half gave 16 pages");
        // The limit holds even when more is wanted.
        let freed = cache.evict_bytes(40 * PAGE as u64, 3 * PAGE as u64);
        assert_eq!(freed, 3 * PAGE as u64);
    }

    #[test]
    fn a_page_a_reader_holds_is_never_evicted_and_stays_charged_until_it_is_let_go() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..8u32 {
            put(&cache, page, v);
        }
        let held: Vec<_> = (0..4u32).map(|p| cache.get(p, v).unwrap()).collect();
        let freed = cache.evict_bytes(8 * PAGE as u64, 8 * PAGE as u64);
        assert_eq!(freed, 4 * PAGE as u64, "only the unpinned half could go");
        assert_eq!(pool.used(), 4 * PAGE as u64);
        for page in &held {
            assert!(matches(page, page.page_no(), v));
        }
        assert!(cache.stats().pinned_skipped > 0);
        drop(held);
        // Their hit counts were bumped by the gets: a first sweep cools them, a second frees.
        let freed = cache.evict_bytes(4 * PAGE as u64, 4 * PAGE as u64);
        assert_eq!(freed, 4 * PAGE as u64);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn retiring_a_generation_or_an_epoch_removes_exactly_those_versions() {
        let (pool, _org, cache) = solo(MIB);
        for page in 0..10u32 {
            put(&cache, page, Version::frame(page as u64 + 1, 1));
            put(&cache, page, Version::frame(page as u64 + 100, 2));
            put(&cache, page, Version::db_file(5));
        }
        assert_eq!(pool.used(), 30 * PAGE as u64);
        let freed = cache.remove_where(|_, v| !v.is_db_file() && v.epoch == 1);
        assert_eq!(freed, 10 * PAGE as u64);
        for page in 0..10u32 {
            assert!(cache
                .get(page, Version::frame(page as u64 + 1, 1))
                .is_none());
            assert!(cache
                .get(page, Version::frame(page as u64 + 100, 2))
                .is_some());
        }
        let freed = cache.remove_where(|_, v| v.is_db_file() && v.epoch < 6);
        assert_eq!(freed, 10 * PAGE as u64);
        assert_eq!(pool.used(), 10 * PAGE as u64);
        assert_eq!(cache.stats().entries, 10);
    }

    #[test]
    fn dropping_the_cache_returns_every_byte_to_the_pool() {
        let (pool, org, cache) = solo(MIB);
        for page in 0..20u32 {
            put(&cache, page, Version::frame(1, 1));
        }
        cache.alias(3, Version::frame(1, 1), Version::db_file(1));
        assert_eq!(pool.used(), 20 * PAGE as u64);
        drop(cache);
        assert_eq!(pool.used(), 0);
        assert_eq!(org.used(), 0);
    }

    #[test]
    fn wiped_caches_zero_pages_when_they_are_freed() {
        let _serial = WIPE_SERIAL.lock().unwrap();
        let pool = pool(MIB);
        let org = org(&pool, 0);
        let cache = SharedPageCache::open(
            &org,
            DbConfig {
                floor: 0,
                cap: MIB,
                readers_floor: 0,
            },
            PAGE,
            2,
            true,
        )
        .unwrap();
        let pages_before = WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst);
        let v = Version::frame(1, 1);
        for page in 1..=4u32 {
            put(&cache, page, v); // every byte of these pages' filler is not zero
        }
        assert_eq!(cache.remove(1, v), PAGE as u64);
        assert_eq!(
            WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst) - pages_before,
            1,
            "a removed page is wiped when its last reference goes"
        );
        drop(cache);
        assert_eq!(
            WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst) - pages_before,
            4
        );
        assert_eq!(
            LEFT_BEHIND.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no byte of a wiped page was left"
        );
    }

    fn wiped_cache(pool: &Arc<CachePool>, org: &OrgHandle) -> Arc<SharedPageCache> {
        SharedPageCache::open(
            org,
            DbConfig {
                floor: 0,
                cap: pool.budget(),
                readers_floor: 0,
            },
            PAGE,
            2,
            true,
        )
        .unwrap()
    }

    #[test]
    fn a_reader_that_holds_a_page_past_its_removal_reads_it_and_the_last_drop_wipes_it() {
        // A-594 / A-595 (6): the last owner wipes, whoever it is.
        let _serial = WIPE_SERIAL.lock().unwrap();
        let pool = pool(MIB);
        let org = org(&pool, 0);
        let cache = wiped_cache(&pool, &org);
        let v = Version::frame(1, 1);
        put(&cache, 1, v);
        let held = cache.get(1, v).unwrap().page_ref().clone();
        let before = WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            cache.remove(1, v),
            PAGE as u64,
            "the cache lets go (and pays the pool back)"
        );
        drop(cache);
        assert_eq!(pool.used(), 0);
        assert_eq!(
            WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst),
            before,
            "the reader still holds the bytes: nothing is wiped yet"
        );
        assert_eq!(
            held.get_contents().as_slice(),
            &*page_bytes(1, v),
            "and they are still the right bytes"
        );
        drop(held);
        assert_eq!(
            WIPED_PAGES.load(std::sync::atomic::Ordering::SeqCst) - before,
            1,
            "the last owner wiped them"
        );
        assert_eq!(LEFT_BEHIND.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn the_page_over_a_cached_entry_is_made_once_and_reads_the_cached_bytes() {
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        put(&cache, 5, v);
        let shared = cache.get(5, v).unwrap();
        let first = shared.page_ref().clone();
        let second = cache.get(5, v).unwrap().page_ref().clone();
        assert!(Arc::ptr_eq(&first, &second), "one Page per entry");
        assert!(first.is_shared() && first.is_loaded() && first.is_pinned());
        assert_eq!(first.get().id(), 5);
        assert_eq!(first.get_contents().as_slice(), shared.bytes());
        assert_eq!(
            first.get_contents().as_slice().as_ptr(),
            shared.bytes().as_ptr(),
            "no copy"
        );
    }

    #[test]
    fn an_entry_whose_page_was_asked_for_is_evictable_once_nobody_holds_it() {
        // A-596: the Page's own clone of the bytes must not pin the entry for ever.
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        put(&cache, 5, v);
        drop(cache.get(5, v).unwrap().page_ref().clone());
        assert_eq!(cache.evict_bytes(PAGE as u64, PAGE as u64), PAGE as u64);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn a_reader_that_kept_only_the_page_pins_the_entry_after_dropping_the_shared_page() {
        // A-591: the Arc<SharedPage> is dropped at once; the Arc<Page> is what the reader keeps.
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        put(&cache, 5, v);
        let held = cache.get(5, v).unwrap().page_ref().clone();
        for _ in 0..4 {
            assert_eq!(
                cache.evict_bytes(PAGE as u64, PAGE as u64),
                0,
                "a held page is not evicted"
            );
        }
        assert_eq!(pool.used(), PAGE as u64, "and it stays charged");
        assert!(cache.stats().pinned_skipped > 0);
        assert_eq!(held.get_contents().as_slice(), &*page_bytes(5, v));
        drop(held);
        assert_eq!(cache.evict_bytes(PAGE as u64, PAGE as u64), PAGE as u64);
    }

    #[test]
    fn a_buffer_cloned_out_of_the_page_pins_the_entry_too() {
        // The WAL clones the Arc<Buffer> out of a page to write it: that is a holder.
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        put(&cache, 5, v);
        let buffer = cache
            .get(5, v)
            .unwrap()
            .page_ref()
            .get()
            .buffer()
            .unwrap()
            .clone();
        assert_eq!(cache.evict_bytes(PAGE as u64, PAGE as u64), 0);
        drop(buffer);
        assert_eq!(cache.evict_bytes(PAGE as u64, PAGE as u64), PAGE as u64);
    }

    #[test]
    fn a_donation_keeps_an_older_version_whose_page_a_reader_holds() {
        let (pool, _org, cache) = solo(MIB);
        let old = Version::frame(1, 1);
        let new = Version::frame(2, 1);
        put(&cache, 5, old);
        let held = cache.get(5, old).unwrap().page_ref().clone();
        assert_eq!(cache.donate(5, new, page_bytes(5, new)), Donation::Donated);
        assert!(
            matches(&cache.get(5, old).unwrap(), 5, old),
            "the held version stays cached"
        );
        assert!(matches(&cache.get(5, new).unwrap(), 5, new));
        assert_eq!(pool.used(), 2 * PAGE as u64);
        drop(held);
    }

    #[test]
    fn readers_holding_pages_while_the_cache_evicts_never_lose_or_corrupt_one() {
        // A-595 (4): many readers on a few hot pages under eviction pressure.
        let pool = pool(64 * PAGE as u64);
        let org = org(&pool, 0);
        let cache = cache_in(&org, 0, 64 * PAGE as u64);
        let v = Version::frame(1, 1);
        for page in 0..32u32 {
            put(&cache, page, v);
        }
        std::thread::scope(|scope| {
            for t in 0..6u64 {
                let cache = &cache;
                scope.spawn(move || {
                    let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(t + 1);
                    for _ in 0..4000 {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let page = (x % 32) as u32;
                        match cache.get(page, v) {
                            Some(shared) => {
                                let held = shared.page_ref().clone();
                                drop(shared);
                                std::thread::yield_now();
                                assert_eq!(held.get_contents().as_slice(), &*page_bytes(page, v));
                                assert_eq!(held.get().id(), page as usize);
                            }
                            None => {
                                put(cache, page, v);
                            }
                        }
                    }
                });
            }
            let cache = &cache;
            scope.spawn(move || {
                for _ in 0..3000 {
                    cache.evict_bytes(4 * PAGE as u64, 4 * PAGE as u64);
                    std::thread::yield_now();
                }
            });
        });
        cache.check_invariants();
        assert_eq!(pool.used(), cache.stats().bytes);
        drop(cache);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn two_databases_in_one_pool_lend_memory_and_keep_their_floors() {
        let pool = pool(100 * PAGE as u64);
        let a = org(&pool, 30 * PAGE as u64);
        let b = org(&pool, 0);
        let hot = cache_in(&a, 30 * PAGE as u64, 100 * PAGE as u64);
        let scan = cache_in(&b, 0, 100 * PAGE as u64);
        let v = Version::frame(1, 1);
        for page in 0..30u32 {
            put(&hot, page, v);
        }
        // A scan of a big brain fills the rest and then keeps going: it may take only what the
        // hot brain holds above its floor (nothing), never below it.
        for page in 0..500u32 {
            put(&scan, page, v);
        }
        assert_eq!(hot.stats().entries, 30, "the floor held against the scan");
        assert!(scan.stats().entries <= 70);
        assert!(pool.used() <= pool.budget());
        // The hot brain grows past its floor into space the scan holds, taking it from the scan.
        for page in 30..80u32 {
            put(&hot, page, v);
        }
        assert!(hot.stats().entries > 30, "it borrowed from the scan");
        assert!(pool.used() <= pool.budget());
        drop(scan);
        assert_eq!(hot.pool_handle().used(), hot.stats().bytes);
    }

    #[test]
    fn eviction_never_frees_an_entry_that_would_pass_the_limit() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..32u32 {
            put(&cache, page, v);
        }
        // 2.5 pages of limit: two whole pages go and the third would pass it.
        let limit = 2 * PAGE as u64 + PAGE as u64 / 2;
        let freed = cache.evict_bytes(40 * PAGE as u64, limit);
        assert_eq!(freed, 2 * PAGE as u64);
        assert_eq!(pool.used(), 30 * PAGE as u64);
    }

    #[test]
    fn a_cache_opened_before_its_page_size_is_known_frees_in_the_size_it_learns() {
        // Opened for 4 KiB pages (the default of a database with no page yet); the database
        // then takes 512-byte pages: a limit of 600 bytes holds one of them, and a sweep that
        // still thought a page was 4 KiB would stop before freeing it.
        let (pool, _org, cache) = solo(MIB);
        cache.set_page_size(512);
        let v = Version::frame(1, 1);
        for page in 0..8u32 {
            cache.insert(page, v, vec![page as u8; 512].into_boxed_slice());
        }
        assert_eq!(cache.stats().page_size, 512);
        let freed = cache.evict_bytes(4096, 600);
        assert_eq!(freed, 512);
        assert_eq!(pool.used(), 7 * 512);
    }

    #[test]
    fn a_donation_nobody_wants_costs_nobody_a_page() {
        // The pool is full of another Database's pages; a commit's page for a page number this
        // cache does not hold is not admitted, so nothing is evicted for it.
        let pool = pool(8 * PAGE as u64);
        let a = org(&pool, 0);
        let b = org(&pool, 0);
        let mine = cache_in(&a, 0, 8 * PAGE as u64);
        let theirs = cache_in(&b, 0, 8 * PAGE as u64);
        let v = Version::frame(1, 1);
        for page in 0..8u32 {
            put(&theirs, page, v);
        }
        assert_eq!(pool.used(), pool.budget());
        assert_eq!(
            mine.donate(
                100,
                Version::frame(2, 1),
                page_bytes(100, Version::frame(2, 1))
            ),
            Donation::NotHeld
        );
        assert_eq!(theirs.stats().entries, 8);
        assert_eq!(theirs.stats().evictions, 0);
    }

    #[test]
    fn consecutive_pages_spread_over_the_shards() {
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..64u32 {
            put(&cache, page, v);
        }
        let loads: Vec<u64> = cache
            .shards
            .iter()
            .map(|shard| shard.inner.read().entries)
            .collect();
        assert_eq!(loads.iter().sum::<u64>(), 64);
        assert!(
            loads.iter().all(|load| *load >= 8),
            "no shard is starved or flooded: {loads:?}"
        );
    }

    /// How hot `page_no` at `version` is, without bumping it.
    fn refs_of(cache: &SharedPageCache, page_no: u32, version: Version) -> Option<u8> {
        let guard = cache.shard(page_no).inner.read();
        let id = guard.index.get(&page_no)?.find(version)?;
        guard.slots[id as usize]
            .as_ref()
            .map(|slot| slot.page.refs.load(Ordering::Relaxed))
    }

    /// The first `count` page numbers that fall in the shard `shard_no`.
    fn pages_in_shard(cache: &SharedPageCache, shard_no: usize, count: usize) -> Vec<u32> {
        (1..)
            .filter(|page| std::ptr::eq(cache.shard(*page), &cache.shards[shard_no]))
            .take(count)
            .collect()
    }

    #[test]
    fn an_alias_takes_over_the_target_key_pinned_or_not_and_leaks_nothing() {
        // A-577: whatever the target held is older content; it is detached so it cannot be
        // found again, and a reader holding it keeps its own copy.
        let (pool, _org, cache) = solo(MIB);
        let frame = Version::frame(4, 1);
        let file = Version::db_file(2);
        put(&cache, 10, file);
        let held = cache.get(10, file).unwrap(); // a reader pins the older file content
        put(&cache, 10, frame);
        assert!(cache.alias(10, frame, file));
        let now = cache.get(10, file).unwrap();
        assert!(
            matches(&now, 10, frame),
            "the key now serves the newer content"
        );
        assert!(matches(&held, 10, file), "the reader keeps what it held");
        drop((now, held));
        assert_eq!(
            pool.used(),
            PAGE as u64,
            "the detached copy is no longer charged"
        );
        assert_eq!(cache.stats().bytes, PAGE as u64);
        assert!(!cache.alias(11, frame, file), "nothing cached to alias");
    }

    #[test]
    fn an_alias_that_cannot_be_made_changes_nothing_and_leaks_nothing() {
        // A-577 (1): `from` already has two versions, so it has no room for a third; the older
        // content under `to` must be left alone and the books must still balance.
        let (pool, _org, cache) = solo(MIB);
        let frame = Version::frame(1, 1);
        put(&cache, 5, frame);
        assert!(cache.alias(5, frame, Version::db_file(1)));
        put(&cache, 5, Version::db_file(2));
        assert!(
            !cache.alias(5, frame, Version::db_file(2)),
            "no room for a third version"
        );
        assert!(
            matches(
                &cache.get(5, Version::db_file(2)).unwrap(),
                5,
                Version::db_file(2)
            ),
            "the target was not touched"
        );
        assert_eq!(pool.used(), cache.stats().bytes, "nothing leaked");
        cache.check_invariants();
    }

    #[test]
    fn a_cache_that_is_only_read_is_not_idle() {
        // A-578 (2): hits keep a Database active for the pool's idle clock.
        let pool = pool(100 * PAGE as u64);
        let a = org(&pool, 0);
        let b = org(&pool, 0);
        let c = org(&pool, 0);
        let hot = cache_in(&a, 0, 100 * PAGE as u64);
        let scan = cache_in(&b, 0, 100 * PAGE as u64);
        let asker = cache_in(&c, 0, 100 * PAGE as u64);
        let v = Version::frame(1, 1);
        for page in 0..30u32 {
            put(&hot, page, v);
        }
        for page in 0..70u32 {
            put(&scan, page, v);
        }
        for _ in 0..3 {
            pool.advance_epoch(); // time passes; nobody inserts into `hot`
        }
        assert!(hot.get(1, v).is_some(), "a hit");
        scan.pool_handle().touch(); // the scan is running
        for page in 0..10u32 {
            put(&asker, page, v);
        }
        assert_eq!(
            hot.stats().entries,
            30,
            "the hot cache was not treated as idle"
        );
        assert!(
            scan.stats().entries < 70,
            "the scan, with more excess, gave the room"
        );
    }

    #[test]
    fn a_cache_that_was_emptied_and_refilled_still_lends() {
        // A-578 (1): the hint is never narrowed.
        let pool = pool(16 * PAGE as u64);
        let a = org(&pool, 0);
        let b = org(&pool, 0);
        let lender = cache_in(&a, 0, 16 * PAGE as u64);
        let asker = cache_in(&b, 0, 16 * PAGE as u64);
        let v = Version::frame(1, 1);
        put(&lender, 1, v);
        assert_eq!(lender.evict_bytes(PAGE as u64, PAGE as u64), PAGE as u64);
        for page in 0..16u32 {
            put(&lender, page, v);
        }
        for page in 0..4u32 {
            assert!(matches!(put(&asker, page, v), Inserted::Cached(_)));
        }
        assert_eq!(lender.stats().entries, 12, "it lent four pages");
    }

    #[test]
    fn a_donation_over_an_unpinned_version_replaces_it_in_place_and_evicts_nobody() {
        // A-579: the pool is exactly full; the donation needs no admission.
        let pool = pool(8 * PAGE as u64);
        let a = org(&pool, 0);
        let cache = cache_in(&a, 0, 8 * PAGE as u64);
        let old = Version::frame(1, 1);
        let new = Version::frame(2, 1);
        for page in 0..8u32 {
            put(&cache, page, old);
        }
        assert_eq!(pool.used(), pool.budget());
        let before = cache.stats();
        assert_eq!(cache.donate(3, new, page_bytes(3, new)), Donation::Donated);
        let after = cache.stats();
        assert_eq!(
            after.evictions, before.evictions,
            "no reader's page was evicted"
        );
        assert_eq!(after.entries, 8);
        assert!(cache.get(3, old).is_none());
        assert!(matches(&cache.get(3, new).unwrap(), 3, new));
        assert_eq!(pool.used(), 8 * PAGE as u64);
        cache.check_invariants();
    }

    #[test]
    fn a_donation_over_a_pinned_version_admits_the_difference_and_keeps_both() {
        let pool = pool(8 * PAGE as u64);
        let a = org(&pool, 0);
        let cache = cache_in(&a, 0, 8 * PAGE as u64);
        let old = Version::frame(1, 1);
        let new = Version::frame(2, 1);
        for page in 0..8u32 {
            put(&cache, page, old);
        }
        let held = cache.get(3, old).unwrap(); // pinned
        assert_eq!(cache.donate(3, new, page_bytes(3, new)), Donation::Donated);
        assert!(
            matches(&cache.get(3, old).unwrap(), 3, old),
            "the pinned version stays"
        );
        assert!(matches(&cache.get(3, new).unwrap(), 3, new));
        assert_eq!(cache.stats().entries, 8, "one cold page made the room");
        assert_eq!(pool.used(), cache.stats().bytes);
        drop(held);
        cache.check_invariants();
    }

    #[test]
    fn a_delayed_donation_never_removes_a_newer_version() {
        let (pool, _org, cache) = solo(MIB);
        let newer = Version::frame(9, 1);
        let late = Version::frame(5, 1);
        put(&cache, 7, newer);
        assert_eq!(
            cache.donate(7, late, page_bytes(7, late)),
            Donation::Donated
        );
        assert!(
            matches(&cache.get(7, newer).unwrap(), 7, newer),
            "the newer frame stays"
        );
        assert!(matches(&cache.get(7, late).unwrap(), 7, late));
        assert_eq!(pool.used(), 2 * PAGE as u64);
    }

    #[test]
    fn a_delayed_donation_does_not_free_an_entry_aliased_under_a_newer_version() {
        // A-588 (1): one entry under frame 10 and the database file; a donation of frame 5
        // arrives late. The file version is older than it, the frame is not: the entry stays.
        let (pool, _org, cache) = solo(MIB);
        let newer = Version::frame(10, 1);
        let file = Version::db_file(1);
        put(&cache, 7, newer);
        assert!(cache.alias(7, newer, file));
        let late = Version::frame(5, 1);
        assert_eq!(
            cache.donate(7, late, page_bytes(7, late)),
            Donation::Donated
        );
        assert!(
            matches(&cache.get(7, newer).unwrap(), 7, newer),
            "the newer frame stays"
        );
        assert!(cache.get(7, file).is_some(), "and so does the file alias");
        assert!(matches(&cache.get(7, late).unwrap(), 7, late));
        assert_eq!(pool.used(), 2 * PAGE as u64);
        cache.check_invariants();
    }

    #[test]
    fn a_cooling_sweep_stops_when_the_limit_holds_no_more_pages() {
        // A-588 (2): a shard of [warm, warm, hot x 6]; 2.5 pages may go. Two pages are freed in
        // the second revolution and the remaining half page of limit holds none: the hot pages
        // are cooled by the first revolution only, not again.
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        let pages = pages_in_shard(&cache, 0, 8);
        for page in &pages {
            put(&cache, *page, v);
        }
        for page in &pages[..2] {
            cache.get(*page, v); // refs 1
        }
        for page in &pages[2..] {
            for _ in 0..3 {
                cache.get(*page, v); // refs 3
            }
        }
        let limit = 2 * PAGE as u64 + PAGE as u64 / 2;
        assert_eq!(cache.evict_bytes(limit, limit), 2 * PAGE as u64);
        for page in &pages[2..] {
            assert_eq!(
                refs_of(&cache, *page, v),
                Some(2),
                "cooled once, by the first revolution"
            );
        }
        assert_eq!(pages[..2].iter().filter(|p| cache.holds(**p)).count(), 0);
    }

    #[test]
    fn eviction_does_not_cool_hot_pages_it_cannot_use() {
        // A-580 (1): a limit smaller than a page frees nothing and must not cool anything.
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..32u32 {
            put(&cache, page, v);
            for _ in 0..3 {
                cache.get(page, v);
            }
        }
        assert_eq!(cache.evict_bytes(40 * PAGE as u64, PAGE as u64 / 2), 0);
        for page in 0..32u32 {
            assert_eq!(
                refs_of(&cache, page, v),
                Some(REF_MAX),
                "page {page} stayed hot"
            );
        }
    }

    #[test]
    fn eviction_takes_cold_pages_from_every_shard_before_cooling_any_hot_page() {
        // A-580 (2)
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        let hot = pages_in_shard(&cache, 0, 8);
        let cold = pages_in_shard(&cache, 1, 8);
        for page in hot.iter().chain(cold.iter()) {
            put(&cache, *page, v);
        }
        for page in &hot {
            for _ in 0..3 {
                cache.get(*page, v);
            }
        }
        // Whichever shard the rotation starts at, the cold ones go first.
        for _ in 0..4 {
            assert_eq!(cache.evict_bytes(PAGE as u64, PAGE as u64), PAGE as u64);
        }
        for page in &hot {
            assert_eq!(
                refs_of(&cache, *page, v),
                Some(REF_MAX),
                "hot page {page} untouched"
            );
        }
        assert_eq!(cold.iter().filter(|p| cache.holds(**p)).count(), 4);
    }

    #[test]
    fn a_need_beyond_each_shards_share_is_met_from_the_cold_pages_before_any_cooling() {
        // A-580 (2): the second cold pass: 2 pages are wanted, the even share is a page a shard,
        // and only one shard has cold pages. Whichever shard the rotation starts at, the hot
        // pages of the others are not cooled.
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        let hot = pages_in_shard(&cache, 0, 8);
        let cold = pages_in_shard(&cache, 1, 8);
        for page in hot.iter().chain(cold.iter()) {
            put(&cache, *page, v);
        }
        for page in &hot {
            for _ in 0..3 {
                cache.get(*page, v);
            }
        }
        for _ in 0..4 {
            assert_eq!(
                cache.evict_bytes(2 * PAGE as u64, 2 * PAGE as u64),
                2 * PAGE as u64
            );
        }
        for page in &hot {
            assert_eq!(
                refs_of(&cache, *page, v),
                Some(REF_MAX),
                "hot page {page} untouched"
            );
        }
        assert_eq!(cold.iter().filter(|p| cache.holds(**p)).count(), 0);
    }

    #[test]
    fn evicting_every_page_gives_the_slabs_back() {
        let (pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..64u32 {
            put(&cache, page, v);
        }
        assert_eq!(
            cache.evict_bytes(64 * PAGE as u64, 64 * PAGE as u64),
            64 * PAGE as u64
        );
        assert_eq!(pool.used(), 0);
        for shard in cache.shards.iter() {
            let guard = shard.inner.read();
            assert!(
                guard.slots.is_empty() && guard.free.is_empty(),
                "the slab was released"
            );
        }
        put(&cache, 1, v);
        cache.check_invariants();
    }

    #[test]
    fn an_all_pinned_cache_is_scanned_once_and_cooled_not_at_all() {
        // A-580 (1): every slot pinned: no revolution makes progress.
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        let mut held = Vec::new();
        for page in 0..16u32 {
            put(&cache, page, v);
            for _ in 0..3 {
                held.push(cache.get(page, v).unwrap());
            }
        }
        assert_eq!(cache.evict_bytes(8 * PAGE as u64, 8 * PAGE as u64), 0);
        assert!(
            cache.stats().pinned_skipped <= 3 * 16,
            "counted once per pass: {:?}",
            cache.stats()
        );
        for page in 0..16u32 {
            assert_eq!(refs_of(&cache, page, v), Some(REF_MAX));
        }
        drop(held);
    }

    #[test]
    fn a_shard_that_emptied_gives_back_its_slab() {
        // A-580 (3)
        let (_pool, _org, cache) = solo(MIB);
        let v = Version::frame(1, 1);
        for page in 0..200u32 {
            put(&cache, page, v);
        }
        cache.remove_where(|_, _| true);
        for shard in cache.shards.iter() {
            let guard = shard.inner.read();
            assert_eq!(guard.entries, 0);
            assert!(
                guard.slots.is_empty() && guard.free.is_empty(),
                "the slab was released"
            );
        }
        put(&cache, 1, v);
        cache.check_invariants();
    }

    #[test]
    fn the_books_and_the_contents_hold_under_random_operations() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(11);
        for round in 0..30 {
            let pool = pool(40 * PAGE as u64);
            let org = org(&pool, 0);
            let cache = cache_in(&org, 0, 40 * PAGE as u64);
            // What may be cached: version -> bytes. A page the model has is allowed to be gone
            // (evicted), never wrong; one the model removed must be gone.
            let mut model: std::collections::HashMap<(u32, Version), bool> = Default::default();
            let mut held: Vec<Arc<SharedPage>> = Vec::new();
            // Keys that were aliased to another version's bytes: they may serve those bytes (the
            // same content in real use), so only the page number is checked for them.
            let mut aliased: std::collections::HashSet<(u32, Version)> = Default::default();
            let right = |aliased: &std::collections::HashSet<(u32, Version)>,
                         page: &SharedPage,
                         page_no: u32,
                         version: Version| {
                if aliased.contains(&(page_no, version)) {
                    page.page_no() == page_no && page.bytes()[0..4] == page_no.to_le_bytes()
                } else {
                    matches(page, page_no, version)
                }
            };
            for step in 0..600 {
                let page_no = rng.random_range(0..24u32);
                let version = match rng.random_range(0..3) {
                    0 => Version::frame(rng.random_range(1..4), 1),
                    1 => Version::frame(rng.random_range(4..8), 2),
                    _ => Version::db_file(rng.random_range(1..3)),
                };
                match rng.random_range(0..9) {
                    0..=2 => {
                        let inserted = put(&cache, page_no, version);
                        assert!(
                            right(&aliased, inserted.page(), page_no, version),
                            "round {round} step {step}: insert {page_no} {version:?} gave {:?} page {} first bytes {:?} aliased {}",
                            inserted,
                            inserted.page().page_no(),
                            &inserted.page().bytes()[0..20],
                            aliased.contains(&(page_no, version))
                        );
                        if !matches!(inserted, Inserted::Uncached(..)) {
                            model.insert((page_no, version), true);
                        }
                    }
                    3 | 4 => {
                        if let Some(page) = cache.get(page_no, version) {
                            assert!(
                                right(&aliased, &page, page_no, version),
                                "round {round} step {step}: a hit returned the wrong bytes"
                            );
                            assert!(model.contains_key(&(page_no, version)));
                            if rng.random_range(0..4) == 0 {
                                held.push(page);
                            }
                        }
                    }
                    5 => {
                        cache.remove(page_no, version);
                        model.remove(&(page_no, version));
                        assert!(
                            cache.get(page_no, version).is_none(),
                            "round {round} step {step}: removed but still found"
                        );
                    }
                    6 => {
                        let to = Version::db_file(rng.random_range(1..3));
                        if version != to
                            && !version.is_db_file()
                            && cache.alias(page_no, version, to)
                        {
                            // The alias serves `version`'s bytes under `to`.
                            let page = cache.get(page_no, to).expect("aliased");
                            assert!(
                                matches(&page, page_no, version) || matches(&page, page_no, to)
                            );
                            aliased.insert((page_no, to));
                            model.insert((page_no, to), true);
                        }
                    }
                    7 => {
                        if cache.donate(page_no, version, page_bytes(page_no, version))
                            == Donation::Donated
                        {
                            model.insert((page_no, version), true);
                        }
                        // Donated or not, a later hit must return this version's bytes.
                        if let Some(page) = cache.get(page_no, version) {
                            assert!(right(&aliased, &page, page_no, version));
                        }
                    }
                    _ => {
                        let want = rng.random_range(1..8u64) * PAGE as u64;
                        let freed = cache.evict_bytes(want, want);
                        assert!(freed <= want);
                    }
                }
                if rng.random_range(0..20) == 0 {
                    held.clear();
                }
                cache.check_invariants();
                let stats = cache.stats();
                assert_eq!(
                    stats.bytes,
                    cache.pool_handle().used(),
                    "round {round} step {step}: the cache and the pool agree on the bytes"
                );
                assert_eq!(stats.bytes, stats.entries * PAGE as u64);
                assert!(stats.bytes <= 40 * PAGE as u64);
                assert_eq!(pool.used(), stats.bytes);
            }
            drop(held);
            drop(cache);
            assert_eq!(pool.used(), 0, "round {round}: closing returned every byte");
        }
    }

    #[test]
    fn readers_inserters_donors_and_the_pool_at_once_stay_correct() {
        let pool = pool(64 * PAGE as u64);
        let a = org(&pool, 0);
        let b = org(&pool, 0);
        let one = cache_in(&a, 0, 64 * PAGE as u64);
        let two = cache_in(&b, 0, 64 * PAGE as u64);
        std::thread::scope(|scope| {
            for t in 0..8u64 {
                let (one, two) = (&one, &two);
                scope.spawn(move || {
                    let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(t + 1);
                    for _ in 0..6000 {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let cache = if x & 1 == 0 { one } else { two };
                        let page_no = ((x >> 8) % 48) as u32;
                        let version = Version::frame(((x >> 20) % 3) + 1, 1);
                        match (x >> 32) % 6 {
                            0..=2 => {
                                if let Some(page) = cache.get(page_no, version) {
                                    assert!(matches(&page, page_no, version), "wrong bytes");
                                } else {
                                    let inserted = put(cache, page_no, version);
                                    assert!(matches(inserted.page(), page_no, version));
                                }
                            }
                            3 => {
                                cache.donate(page_no, version, page_bytes(page_no, version));
                            }
                            4 => {
                                cache.remove(page_no, version);
                            }
                            _ => {
                                cache.evict_bytes(2 * PAGE as u64, 2 * PAGE as u64);
                            }
                        }
                    }
                });
            }
        });
        for cache in [&one, &two] {
            assert_eq!(cache.stats().bytes, cache.pool_handle().used());
        }
        assert_eq!(pool.used(), one.stats().bytes + two.stats().bytes);
        assert!(pool.used() <= pool.budget());
        drop((one, two));
        assert_eq!(pool.used(), 0);
        let _ = (KIB, MIB);
    }
}
