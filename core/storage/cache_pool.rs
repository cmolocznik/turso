//! The cache pool: one memory budget shared by every Database that joins it, divided among
//! organizations and Databases by floors and caps.
//!
//! Design: `autonomy-design/shared-page-cache.md`, sections 12, 12.1 and 13 (the auditor's
//! review A-559 to A-564). The pool owns the budget tree and the choice of victims, and nothing
//! else: the cached pages live in each Database's own cache, which gives bytes back when the
//! pool asks (`PoolMember::evict_bytes`). Nothing here waits. An admission is granted, granted
//! over budget because a floor guarantees it, or refused; the caller then spills or goes
//! without caching.
//!
//! Rules the tree keeps:
//! - the floors of all organizations fit the budget, and the floors of an organization's
//!   Databases fit its floor (checked at registration);
//! - a victim is never asked for bytes that would take it, or its organization (when it is
//!   another organization's), below a floor, and never one with nothing evictable; an
//!   organization may rebalance among its own Databases;
//! - victims are chosen cold first (idle past a window), then by distance above the floor over
//!   the weight among the active;
//! - every ceiling and the budget are claimed with one atomic step each, so concurrent
//!   admissions never pass a cap or the budget between a check and a charge;
//! - no pool lock is held while a member is asked to evict, so a member may use its own locks
//!   freely; the registry holds `Weak` references, so a Database's drop is never delayed;
//! - the bytes of a Database that goes away, or of a ledger that is dropped, return to the pool.

use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::{Arc, RwLock, Weak};

/// A Database's cache, as the pool sees it.
pub trait PoolMember: Send + Sync {
    /// Frees clean, unpinned pages, coldest first, releasing them through its `DbHandle` as it
    /// goes: until at least `want` bytes are freed if it can, and never past `limit` bytes (it
    /// stops before a page that would pass it). Returns the bytes freed (0 if none). The pool
    /// holds none of its locks while this runs.
    fn evict_bytes(&self, want: u64, limit: u64) -> u64;
}

/// What a pool is given.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// The total bytes of cache memory.
    pub budget: u64,
    /// Above this many bytes in use, a writer holding more than `writer_min_bytes` spills.
    pub spill_high_water: u64,
    /// A Database not touched for this many epochs is idle: its memory is lent first.
    pub idle_epochs: u64,
    /// A writer below this many private bytes never spills for the pool's sake (it would
    /// thrash below a B-tree balance's page stack).
    pub writer_min_bytes: u64,
}

/// An organization's share: guaranteed bytes, a ceiling, and a weight among its peers.
#[derive(Debug, Clone, Copy)]
pub struct OrgConfig {
    pub floor: u64,
    pub cap: u64,
    pub weight: u32,
}

/// A Database's share inside its organization.
#[derive(Debug, Clone, Copy)]
pub struct DbConfig {
    /// Guaranteed bytes against other Databases and organizations.
    pub floor: u64,
    /// The most this Database may hold.
    pub cap: u64,
    /// Bytes of this Database's shared pages that its own writer never takes while readers are
    /// active; at most `floor`.
    pub readers_floor: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolError {
    /// A cap below its floor, a zero weight, a readers' floor above the floor.
    BadConfig,
    /// The organization floors would exceed the pool's budget.
    FloorsExceedPool,
    /// The Database floors would exceed their organization's floor.
    FloorsExceedOrganization,
}

/// Which bytes an admission is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A shared (clean, evictable) page.
    Tier1,
    /// A writer's private page, dirty or clean.
    Tier2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The Database or its organization is at its cap and cannot make room among its own pages.
    AtCap,
    /// The pool is full, nothing could be taken from others, and no floor guarantees the bytes.
    PoolFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Charged.
    Granted,
    /// Charged beyond the pool's budget, because the Database is within its floor: the guarantee
    /// holds against other Databases' pinned and private bytes, and the excess drains as those
    /// are released.
    GrantedOverBudget,
    /// Not charged. A writer spills its own pages and asks again (or `charge_forced`); a reader
    /// goes without caching the page.
    Refused(Refusal),
}

/// An organization: a level of the budget tree.
struct OrgNode {
    cfg: OrgConfig,
    /// The bytes its Databases hold (shared and private; not spill buffers).
    used: AtomicU64,
    dbs: RwLock<Vec<Arc<DbNode>>>,
}

/// A Database: a leaf of the budget tree.
struct DbNode {
    cfg: DbConfig,
    org: Arc<OrgNode>,
    /// The bytes this Database holds: what the floor and the cap are measured against.
    total: AtomicU64,
    tier1: AtomicU64,
    tier2: AtomicU64,
    /// Transient spill buffers (charged to the pool over budget, never refused, outside the
    /// floor and the cap).
    reserved: AtomicU64,
    last_access: AtomicU64,
    /// The cache's own count of clean, unpinned bytes it could give up: a hint the cache keeps.
    evictable: AtomicU64,
    member: Weak<dyn PoolMember>,
}

impl DbNode {
    fn used(&self) -> u64 {
        self.total.load(Ordering::Acquire)
    }

    fn tier(&self, kind: Kind) -> &AtomicU64 {
        match kind {
            Kind::Tier1 => &self.tier1,
            Kind::Tier2 => &self.tier2,
        }
    }
}

impl OrgNode {
    fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }
}

/// The pool.
pub struct CachePool {
    cfg: PoolConfig,
    /// Every byte charged to every Database, plus the spill buffers.
    used: AtomicU64,
    epoch: AtomicU64,
    admissions: AtomicU64,
    orgs: RwLock<Vec<Arc<OrgNode>>>,
}

/// A Database considered as a victim: how much it may be asked for, and how good a victim it is
/// (larger scores are asked first).
struct Candidate {
    db: Arc<DbNode>,
    allowance: u64,
    score: (u8, u128, u128, u128),
}

/// How many admissions make an epoch (the pool's coarse clock for idleness).
const ADMISSIONS_PER_EPOCH: u64 = 1024;
/// Victims one admission may ask before it gives up.
const MAX_ROUNDS: usize = 64;

impl CachePool {
    pub fn new(cfg: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            used: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
            admissions: AtomicU64::new(0),
            orgs: RwLock::new(Vec::new()),
        })
    }

    pub fn budget(&self) -> u64 {
        self.cfg.budget
    }

    /// The bytes charged now.
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    /// Advances the pool's coarse clock by one epoch (admissions advance it too).
    pub fn advance_epoch(&self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub fn register_org(self: &Arc<Self>, cfg: OrgConfig) -> Result<OrgHandle, PoolError> {
        if cfg.cap < cfg.floor || cfg.weight == 0 {
            return Err(PoolError::BadConfig);
        }
        let mut orgs = self.orgs.write();
        let floors: u64 = orgs.iter().map(|org| org.cfg.floor).sum();
        if floors + cfg.floor > self.cfg.budget {
            return Err(PoolError::FloorsExceedPool);
        }
        let node = Arc::new(OrgNode {
            cfg,
            used: AtomicU64::new(0),
            dbs: RwLock::new(Vec::new()),
        });
        orgs.push(node.clone());
        Ok(OrgHandle {
            pool: self.clone(),
            node,
        })
    }

    fn now(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Charges `bytes` with no check: the Database's totals, then the pool's.
    fn charge_unchecked(&self, db: &DbNode, bytes: u64, kind: Kind) {
        db.total.fetch_add(bytes, Ordering::AcqRel);
        db.org.used.fetch_add(bytes, Ordering::AcqRel);
        db.tier(kind).fetch_add(bytes, Ordering::AcqRel);
        self.used.fetch_add(bytes, Ordering::AcqRel);
    }

    /// Returns up to `bytes` of `kind` held by `db`.
    fn uncharge(&self, db: &DbNode, bytes: u64, kind: Kind) {
        let released = sub_saturating(db.tier(kind), bytes);
        sub_saturating(&db.total, released);
        sub_saturating(&db.org.used, released);
        sub_saturating(&self.used, released);
    }

    /// The Database to ask for bytes for `requester`, with the most it may be asked for: never
    /// one the floors protect, never one with nothing evictable; cold first, then by distance
    /// above the floor.
    fn pick_victim(
        &self,
        requester: &DbNode,
        asked_in_vain: &[Arc<DbNode>],
    ) -> Option<(Arc<DbNode>, u64)> {
        let now = self.now();
        let orgs = self.orgs.read();
        let mut best: Option<Candidate> = None;
        for org in orgs.iter() {
            let org_used = org.used();
            let same_org = Arc::ptr_eq(org, &requester.org);
            if !same_org && org_used <= org.cfg.floor {
                continue;
            }
            // Another organization keeps its floor; the requester's own may rebalance.
            let org_allowance = if same_org {
                u64::MAX
            } else {
                org_used - org.cfg.floor
            };
            let org_excess = org_used.saturating_sub(org.cfg.floor) as u128;
            let dbs = org.dbs.read();
            for db in dbs.iter() {
                if std::ptr::eq(Arc::as_ptr(db), requester as *const DbNode)
                    || asked_in_vain.iter().any(|asked| Arc::ptr_eq(asked, db))
                {
                    continue;
                }
                let evictable = db
                    .evictable
                    .load(Ordering::Acquire)
                    .min(db.tier1.load(Ordering::Acquire));
                let used = db.used();
                if evictable == 0 || used <= db.cfg.floor {
                    continue;
                }
                let allowance = evictable.min(used - db.cfg.floor).min(org_allowance);
                let idle = now.saturating_sub(db.last_access.load(Ordering::Acquire))
                    >= self.cfg.idle_epochs;
                // Larger is a better victim. Idle first (class 1), by the bytes it could give;
                // then the active, by the organization's excess over its weight (scaled by a
                // common factor so weights compare without division), then the Database's.
                let score = if idle {
                    (1u8, allowance as u128, 0, 0)
                } else {
                    let scaled = org_excess * (u32::MAX as u128) / org.cfg.weight as u128;
                    (0u8, 0, scaled, (used - db.cfg.floor) as u128)
                };
                if best.as_ref().is_none_or(|current| score > current.score) {
                    best = Some(Candidate {
                        db: db.clone(),
                        allowance,
                        score,
                    });
                }
            }
        }
        best.map(|candidate| (candidate.db, candidate.allowance))
    }

    /// Takes `need` bytes back from others for `requester`; returns the bytes freed.
    fn make_room(&self, requester: &DbNode, need: u64) -> u64 {
        let mut freed = 0;
        // Members that had nothing to give when asked: not asked again in this admission (their
        // hint is theirs to keep: pages unpin, and they can give later).
        let mut asked_in_vain: Vec<Arc<DbNode>> = Vec::new();
        for _ in 0..MAX_ROUNDS {
            if freed >= need {
                break;
            }
            // The pool's locks are released before the victim is asked.
            let Some((victim, allowance)) = self.pick_victim(requester, &asked_in_vain) else {
                break;
            };
            let Some(member) = victim.member.upgrade() else {
                asked_in_vain.push(victim);
                continue;
            };
            let got = member.evict_bytes((need - freed).min(allowance), allowance);
            if got == 0 {
                asked_in_vain.push(victim);
            }
            freed += got;
        }
        freed
    }
}

fn sub_saturating(counter: &AtomicU64, bytes: u64) -> u64 {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let taken = current.min(bytes);
        match counter.compare_exchange_weak(
            current,
            current - taken,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return taken,
            Err(seen) => current = seen,
        }
    }
}

/// Adds `bytes` to `counter` in one step unless the sum would pass `limit`.
fn add_within(counter: &AtomicU64, bytes: u64, limit: u64) -> bool {
    counter
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            current.checked_add(bytes).filter(|sum| *sum <= limit)
        })
        .is_ok()
}

/// A registered organization. Dropping it removes it from the pool's tree (its Databases keep
/// their own handles, and return their bytes when they drop).
pub struct OrgHandle {
    pool: Arc<CachePool>,
    node: Arc<OrgNode>,
}

impl OrgHandle {
    pub fn register_db(
        &self,
        cfg: DbConfig,
        member: Weak<dyn PoolMember>,
    ) -> Result<DbHandle, PoolError> {
        if cfg.cap < cfg.floor || cfg.readers_floor > cfg.floor {
            return Err(PoolError::BadConfig);
        }
        let mut dbs = self.node.dbs.write();
        let floors: u64 = dbs.iter().map(|db| db.cfg.floor).sum();
        if floors + cfg.floor > self.node.cfg.floor {
            return Err(PoolError::FloorsExceedOrganization);
        }
        let node = Arc::new(DbNode {
            cfg,
            org: self.node.clone(),
            total: AtomicU64::new(0),
            tier1: AtomicU64::new(0),
            tier2: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            last_access: AtomicU64::new(self.pool.now()),
            evictable: AtomicU64::new(0),
            member,
        });
        dbs.push(node.clone());
        Ok(DbHandle {
            pool: self.pool.clone(),
            node,
        })
    }

    /// The bytes this organization holds now.
    pub fn used(&self) -> u64 {
        self.node.used()
    }
}

impl Drop for OrgHandle {
    fn drop(&mut self) {
        self.pool
            .orgs
            .write()
            .retain(|org| !Arc::ptr_eq(org, &self.node));
    }
}

/// A registered Database. Dropping it returns every byte it holds to the pool and removes it
/// from the tree at once: nothing of it is swept later.
pub struct DbHandle {
    pool: Arc<CachePool>,
    node: Arc<DbNode>,
}

impl DbHandle {
    /// Claims `bytes` under this Database's cap and its organization's cap, each in one atomic
    /// step; nothing is held if either is refused.
    fn claim_under_caps(&self, bytes: u64) -> bool {
        let db = &*self.node;
        if !add_within(&db.total, bytes, db.cfg.cap) {
            return false;
        }
        if !add_within(&db.org.used, bytes, db.org.cfg.cap) {
            sub_saturating(&db.total, bytes);
            return false;
        }
        true
    }

    fn unclaim(&self, bytes: u64) {
        let db = &*self.node;
        sub_saturating(&db.total, bytes);
        sub_saturating(&db.org.used, bytes);
    }

    /// Asks for `bytes` of `kind`. Never waits.
    pub fn admit(&self, bytes: u64, kind: Kind) -> Admission {
        let pool = &self.pool;
        let db = &*self.node;
        if pool.admissions.fetch_add(1, Ordering::AcqRel) % ADMISSIONS_PER_EPOCH
            == ADMISSIONS_PER_EPOCH - 1
        {
            pool.advance_epoch();
        }
        // The ceilings: a Database and its organization each hold at most their cap. At a cap a
        // Database makes room among its own shared pages (down to its readers' floor) or is
        // refused.
        if !self.claim_under_caps(bytes) {
            let over = (db.used() + bytes)
                .saturating_sub(db.cfg.cap)
                .max((db.org.used() + bytes).saturating_sub(db.org.cfg.cap));
            let own = db
                .tier1
                .load(Ordering::Acquire)
                .saturating_sub(db.cfg.readers_floor);
            if over > 0 && own > 0 {
                self.evict_own(over.min(own), own);
            }
            if !self.claim_under_caps(bytes) {
                return Admission::Refused(Refusal::AtCap);
            }
        }
        // The budget, claimed in one step; room is made among others when it is short.
        let budget = pool.cfg.budget;
        if !add_within(&pool.used, bytes, budget) {
            let need = (pool.used() + bytes).saturating_sub(budget);
            pool.make_room(db, need);
            if !add_within(&pool.used, bytes, budget) {
                // No room. A Database's floor is guaranteed against every other Database and
                // organization (the floors nest, so it holds whatever its siblings hold): within
                // it the request is admitted over budget; beyond it, refused. (This request is
                // already in the Database's and organization's totals.)
                if db.used() <= db.cfg.floor {
                    pool.used.fetch_add(bytes, Ordering::AcqRel);
                    db.tier(kind).fetch_add(bytes, Ordering::AcqRel);
                    self.touch();
                    return Admission::GrantedOverBudget;
                }
                self.unclaim(bytes);
                return Admission::Refused(Refusal::PoolFull);
            }
        }
        db.tier(kind).fetch_add(bytes, Ordering::AcqRel);
        self.touch();
        Admission::Granted
    }

    /// Charges `bytes` without asking: a writer that cannot spill (every page of its own is
    /// pinned) still needs them. Beyond the budget until others release.
    pub fn charge_forced(&self, bytes: u64, kind: Kind) {
        self.pool.charge_unchecked(&self.node, bytes, kind);
        self.touch();
    }

    pub fn release(&self, bytes: u64, kind: Kind) {
        self.pool.uncharge(&self.node, bytes, kind);
    }

    /// Notes that this Database was used just now (it is not idle).
    pub fn touch(&self) {
        self.node
            .last_access
            .store(self.pool.now(), Ordering::Release);
    }

    /// The cache's count of clean, unpinned bytes it could give up.
    pub fn set_evictable(&self, bytes: u64) {
        self.node.evictable.store(bytes, Ordering::Release);
    }

    pub fn tier1(&self) -> u64 {
        self.node.tier1.load(Ordering::Acquire)
    }

    pub fn tier2(&self) -> u64 {
        self.node.tier2.load(Ordering::Acquire)
    }

    pub fn used(&self) -> u64 {
        self.node.used()
    }

    /// Whether a writer of this Database should spill now: its Database or organization is at
    /// its cap, or the pool is above its high-water mark and the writer holds more than the
    /// minimum a writer is allowed to keep (a tiny writer never spills for the pool's sake).
    pub fn should_spill(&self) -> bool {
        let db = &*self.node;
        if db.used() >= db.cfg.cap || db.org.used() >= db.org.cfg.cap {
            return true;
        }
        self.pool.used() >= self.pool.cfg.spill_high_water
            && db.tier2.load(Ordering::Acquire) > self.pool.cfg.writer_min_bytes
    }

    /// Reserves `bytes` of transient spill buffer: charged to the pool beyond the budget if it
    /// must be, never refused, never a reason to spill again; returned when the reservation
    /// drops.
    pub fn reserve_spill(&self, bytes: u64) -> SpillReservation {
        self.node.reserved.fetch_add(bytes, Ordering::AcqRel);
        self.pool.used.fetch_add(bytes, Ordering::AcqRel);
        SpillReservation {
            pool: self.pool.clone(),
            node: self.node.clone(),
            bytes,
        }
    }

    /// A ledger for a writer's private bytes: whatever it still holds when it drops goes back
    /// to the pool, so no error or abort path can leak pool memory.
    pub fn tier2_ledger(&self) -> Tier2Ledger {
        Tier2Ledger {
            pool: self.pool.clone(),
            node: self.node.clone(),
            charged: 0,
        }
    }

    /// Makes room among this Database's own shared pages.
    fn evict_own(&self, want: u64, limit: u64) {
        if let Some(member) = self.node.member.upgrade() {
            member.evict_bytes(want, limit);
        }
    }
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        let db = &*self.node;
        let held = db.tier1.swap(0, Ordering::AcqRel) + db.tier2.swap(0, Ordering::AcqRel);
        let total = db.total.swap(0, Ordering::AcqRel);
        // The spill reservations return themselves; the pool takes back what the Database held.
        sub_saturating(&self.pool.used, held);
        sub_saturating(&db.org.used, total);
        db.org.dbs.write().retain(|d| !Arc::ptr_eq(d, &self.node));
    }
}

/// Transient spill-buffer bytes, charged over budget and returned on drop.
pub struct SpillReservation {
    pool: Arc<CachePool>,
    node: Arc<DbNode>,
    bytes: u64,
}

impl Drop for SpillReservation {
    fn drop(&mut self) {
        let released = sub_saturating(&self.node.reserved, self.bytes);
        sub_saturating(&self.pool.used, released);
    }
}

/// The charges for one writer's private pages (see `DbHandle::tier2_ledger`).
pub struct Tier2Ledger {
    pool: Arc<CachePool>,
    node: Arc<DbNode>,
    charged: u64,
}

impl Tier2Ledger {
    /// Notes `bytes` charged to the Database after an admission was granted.
    pub fn note_charged(&mut self, bytes: u64) {
        self.charged += bytes;
    }

    /// Returns `bytes` the writer released.
    pub fn release(&mut self, bytes: u64) {
        let released = bytes.min(self.charged);
        self.charged -= released;
        self.pool.uncharge(&self.node, released, Kind::Tier2);
    }

    pub fn charged(&self) -> u64 {
        self.charged
    }
}

impl Drop for Tier2Ledger {
    fn drop(&mut self) {
        let remaining = self.charged;
        self.charged = 0;
        self.pool.uncharge(&self.node, remaining, Kind::Tier2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::atomic::AtomicU64;
    use crate::sync::OnceLock;

    const MIB: u64 = 1 << 20;

    /// A Database's cache for the tests: `clean` bytes it could give up, of the `tier1` it holds.
    struct Mock {
        handle: OnceLock<DbHandle>,
        clean: AtomicU64,
        /// While set, every page is pinned: asked to evict, it gives nothing.
        pinned: crate::sync::atomic::AtomicBool,
    }

    impl PoolMember for Mock {
        fn evict_bytes(&self, want: u64, limit: u64) -> u64 {
            if self.pinned.load(Ordering::Acquire) {
                return 0;
            }
            let want = want.min(limit);
            let handle = self.handle.get().expect("registered");
            let mut clean = self.clean.load(Ordering::Acquire);
            loop {
                let take = clean.min(want);
                match self.clean.compare_exchange(
                    clean,
                    clean - take,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        handle.release(take, Kind::Tier1);
                        handle.set_evictable(clean - take);
                        return take;
                    }
                    Err(seen) => clean = seen,
                }
            }
        }
    }

    impl Mock {
        /// Admits `bytes` of shared pages the cache could later give up.
        fn load(&self, bytes: u64) -> Admission {
            let handle = self.handle.get().unwrap();
            let admission = handle.admit(bytes, Kind::Tier1);
            if !matches!(admission, Admission::Refused(_)) {
                let clean = self.clean.fetch_add(bytes, Ordering::AcqRel) + bytes;
                handle.set_evictable(clean);
            }
            admission
        }
    }

    fn pool(budget: u64) -> Arc<CachePool> {
        CachePool::new(PoolConfig {
            budget,
            spill_high_water: budget * 9 / 10,
            idle_epochs: 2,
            writer_min_bytes: 4 * MIB,
        })
    }

    fn org(pool: &Arc<CachePool>, floor: u64, cap: u64) -> OrgHandle {
        pool.register_org(OrgConfig {
            floor,
            cap,
            weight: 1,
        })
        .unwrap()
    }

    fn db(org: &OrgHandle, floor: u64, cap: u64) -> Arc<Mock> {
        let mock = Arc::new(Mock {
            handle: OnceLock::new(),
            clean: AtomicU64::new(0),
            pinned: Default::default(),
        });
        let member: Weak<dyn PoolMember> = Arc::downgrade(&mock) as Weak<dyn PoolMember>;
        let handle = org
            .register_db(
                DbConfig {
                    floor,
                    cap,
                    readers_floor: floor / 2,
                },
                member,
            )
            .unwrap();
        assert!(mock.handle.set(handle).is_ok());
        mock
    }

    #[test]
    fn floors_must_fit_the_pool_and_the_organization() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 60 * MIB, 100 * MIB);
        assert_eq!(
            pool.register_org(OrgConfig {
                floor: 50 * MIB,
                cap: 100 * MIB,
                weight: 1
            })
            .err(),
            Some(PoolError::FloorsExceedPool)
        );
        assert_eq!(
            pool.register_org(OrgConfig {
                floor: 10 * MIB,
                cap: 5 * MIB,
                weight: 1
            })
            .err(),
            Some(PoolError::BadConfig)
        );
        let _first = db(&a, 40 * MIB, 80 * MIB);
        let member: Weak<dyn PoolMember> = Weak::<Mock>::new() as Weak<dyn PoolMember>;
        assert_eq!(
            a.register_db(
                DbConfig {
                    floor: 30 * MIB,
                    cap: 60 * MIB,
                    readers_floor: 0
                },
                member
            )
            .err(),
            Some(PoolError::FloorsExceedOrganization)
        );
    }

    #[test]
    fn bytes_are_charged_released_and_returned_when_a_database_drops() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let one = db(&a, 5 * MIB, 100 * MIB);
        assert_eq!(one.load(20 * MIB), Admission::Granted);
        assert_eq!(pool.used(), 20 * MIB);
        one.handle.get().unwrap().release(5 * MIB, Kind::Tier1);
        assert_eq!(pool.used(), 15 * MIB);
        let reservation = one.handle.get().unwrap().reserve_spill(3 * MIB);
        assert_eq!(pool.used(), 18 * MIB);
        drop(reservation);
        assert_eq!(pool.used(), 15 * MIB);
        drop(one);
        assert_eq!(pool.used(), 0, "a Database's bytes leave with it");
    }

    #[test]
    fn a_ledger_returns_what_it_still_holds_when_it_drops() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let one = db(&a, 5 * MIB, 100 * MIB);
        let handle = one.handle.get().unwrap();
        let mut ledger = handle.tier2_ledger();
        assert_eq!(handle.admit(8 * MIB, Kind::Tier2), Admission::Granted);
        ledger.note_charged(8 * MIB);
        ledger.release(3 * MIB);
        assert_eq!(pool.used(), 5 * MIB);
        drop(ledger);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn an_organization_above_its_floor_is_asked_and_one_at_its_floor_is_not() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let b = org(&pool, 30 * MIB, 100 * MIB);
        let c = org(&pool, 10 * MIB, 100 * MIB);
        let da = db(&a, 5 * MIB, 100 * MIB);
        let db_ = db(&b, 10 * MIB, 100 * MIB);
        let dc = db(&c, 5 * MIB, 100 * MIB);
        assert_eq!(da.load(60 * MIB), Admission::Granted); // 50 MiB above its floor
        assert_eq!(db_.load(30 * MIB), Admission::Granted); // exactly its floor
        assert_eq!(pool.used(), 90 * MIB);
        // c wants 30 MiB with 10 free: it must come from a, never from b.
        assert_eq!(dc.load(30 * MIB), Admission::Granted);
        assert_eq!(
            db_.handle.get().unwrap().tier1(),
            30 * MIB,
            "b was at its floor"
        );
        assert_eq!(da.handle.get().unwrap().tier1(), 40 * MIB, "a gave 20 MiB");
    }

    #[test]
    fn idle_organizations_lend_their_memory_to_a_busy_one() {
        let pool = pool(510 * MIB);
        // 100 idle organizations each hold 5 MiB above a floor of zero.
        let idle: Vec<_> = (0..100)
            .map(|_| {
                let o = org(&pool, 0, 100 * MIB);
                let d = db(&o, 0, 100 * MIB);
                assert_eq!(d.load(5 * MIB), Admission::Granted);
                (o, d)
            })
            .collect();
        let busy_org = org(&pool, 0, 510 * MIB);
        let busy = db(&busy_org, 0, 510 * MIB);
        for _ in 0..3 {
            pool.advance_epoch(); // the idle ones are idle, the busy one is not
        }
        busy.handle.get().unwrap().touch();
        for _ in 0..30 {
            assert_ne!(
                busy.load(5 * MIB),
                Admission::Refused(Refusal::PoolFull),
                "it must be able to borrow"
            );
        }
        assert_eq!(busy.handle.get().unwrap().tier1(), 150 * MIB);
        drop(idle);
    }

    #[test]
    fn a_database_with_nothing_evictable_is_skipped_for_one_that_has_something() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        let da = db(&a, 0, 100 * MIB);
        let db_ = db(&b, 0, 100 * MIB);
        let dc = db(&c, 0, 100 * MIB);
        // a is far above its floor but all of it is pinned or private: nothing evictable.
        let ha = da.handle.get().unwrap();
        assert_eq!(ha.admit(70 * MIB, Kind::Tier2), Admission::Granted);
        assert_eq!(db_.load(30 * MIB), Admission::Granted);
        assert_eq!(dc.load(20 * MIB), Admission::Granted);
        assert_eq!(
            db_.handle.get().unwrap().tier1(),
            10 * MIB,
            "taken from b, which had clean pages"
        );
        assert_eq!(ha.tier2(), 70 * MIB);
    }

    #[test]
    fn a_floor_is_admitted_over_budget_when_others_pinned_bytes_fill_the_pool() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 200 * MIB);
        let b = org(&pool, 20 * MIB, 200 * MIB);
        let da = db(&a, 0, 200 * MIB);
        let db_ = db(&b, 20 * MIB, 200 * MIB);
        da.handle
            .get()
            .unwrap()
            .charge_forced(120 * MIB, Kind::Tier2); // pinned and private
        assert!(pool.used() > pool.budget());
        assert_eq!(db_.load(10 * MIB), Admission::GrantedOverBudget);
        assert_eq!(db_.load(10 * MIB), Admission::GrantedOverBudget);
        assert_eq!(
            db_.load(1),
            Admission::Refused(Refusal::PoolFull),
            "beyond its floor it gets nothing"
        );
    }

    #[test]
    fn at_its_cap_a_database_evicts_its_own_pages_down_to_the_readers_floor_or_is_refused() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let d = db(&a, 10 * MIB, 30 * MIB); // readers floor 5 MiB
        assert_eq!(d.load(30 * MIB), Admission::Granted);
        assert_eq!(
            d.load(10 * MIB),
            Admission::Granted,
            "made room among its own"
        );
        assert_eq!(d.handle.get().unwrap().tier1(), 30 * MIB);
        let big = d.handle.get().unwrap();
        assert_eq!(
            big.admit(40 * MIB, Kind::Tier2),
            Admission::Refused(Refusal::AtCap)
        );
    }

    #[test]
    fn a_writer_spills_at_its_cap_or_over_the_high_water_but_a_tiny_one_never_for_the_pool() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let heavy = db(&a, 0, 100 * MIB);
        let tiny = db(&a, 0, 100 * MIB);
        let h = heavy.handle.get().unwrap();
        let t = tiny.handle.get().unwrap();
        assert_eq!(h.admit(60 * MIB, Kind::Tier2), Admission::Granted);
        assert_eq!(t.admit(2 * MIB, Kind::Tier2), Admission::Granted);
        assert!(!h.should_spill());
        assert_eq!(h.admit(30 * MIB, Kind::Tier2), Admission::Granted); // 92 MiB: over high water
        assert!(h.should_spill(), "a heavy writer spills early");
        assert!(
            !t.should_spill(),
            "a tiny writer does not thrash for the pool"
        );
    }

    #[test]
    fn a_victim_gives_only_its_excess_over_the_floor_never_more() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let da = db(&a, 10 * MIB, 100 * MIB);
        let db_ = db(&b, 0, 100 * MIB);
        assert_eq!(da.load(98 * MIB), Admission::Granted);
        // b wants 50 MiB; the pool has 2 free; a can give 88 MiB (down to its floor of 10).
        assert_eq!(db_.load(50 * MIB), Admission::Granted);
        assert_eq!(da.handle.get().unwrap().tier1(), 50 * MIB);
        // b asks for 60 more, a page-sized step at a time: a can only give 40 (down to 10), and
        // the rest is refused.
        let refused = (0..60)
            .filter(|_| db_.load(MIB) == Admission::Refused(Refusal::PoolFull))
            .count();
        assert_eq!(refused, 20);
        assert_eq!(
            da.handle.get().unwrap().tier1(),
            10 * MIB,
            "a keeps its floor"
        );
        assert_eq!(
            db_.handle.get().unwrap().tier1(),
            90 * MIB,
            "b took the excess a could give"
        );
    }

    #[test]
    fn an_organization_at_its_floor_rebalances_among_its_own_databases() {
        let pool = pool(40 * MIB);
        let a = org(&pool, 20 * MIB, 40 * MIB);
        let b = org(&pool, 20 * MIB, 40 * MIB);
        let one = db(&a, 5 * MIB, 40 * MIB);
        let two = db(&a, 5 * MIB, 40 * MIB);
        let other = db(&b, 20 * MIB, 40 * MIB);
        assert_eq!(one.load(20 * MIB), Admission::Granted); // a is exactly at its floor
        assert_eq!(other.load(20 * MIB), Admission::Granted); // b is exactly at its floor
                                                              // `two` is within its own floor, but `one` is far above its own: it lends inside a.
        assert_eq!(two.load(5 * MIB), Admission::Granted);
        assert_eq!(one.handle.get().unwrap().tier1(), 15 * MIB);
        assert_eq!(
            other.handle.get().unwrap().tier1(),
            20 * MIB,
            "b is untouched"
        );
    }

    #[test]
    fn a_refusal_at_the_organization_cap_leaves_the_database_uncharged() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 10 * MIB); // the organization's cap is below its Database's
        let d = db(&a, 0, 100 * MIB);
        let h = d.handle.get().unwrap();
        assert_eq!(h.admit(8 * MIB, Kind::Tier2), Admission::Granted);
        assert_eq!(
            h.admit(5 * MIB, Kind::Tier2),
            Admission::Refused(Refusal::AtCap)
        );
        assert_eq!(h.used(), 8 * MIB, "the refused bytes were never charged");
        assert_eq!(a.used(), 8 * MIB);
        assert_eq!(pool.used(), 8 * MIB);
    }

    #[test]
    fn a_database_within_its_floor_is_admitted_even_when_its_siblings_overshoot_the_organization() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 20 * MIB, 100 * MIB);
        let b = org(&pool, 0, 200 * MIB);
        let x = db(&a, 10 * MIB, 100 * MIB);
        let y = db(&a, 10 * MIB, 100 * MIB);
        let pinned = db(&b, 0, 200 * MIB);
        // y holds 30 MiB of private bytes (nothing evictable): the organization is above its floor.
        assert_eq!(
            y.handle.get().unwrap().admit(30 * MIB, Kind::Tier2),
            Admission::Granted
        );
        pinned
            .handle
            .get()
            .unwrap()
            .charge_forced(80 * MIB, Kind::Tier2);
        assert!(pool.used() > pool.budget());
        assert!(a.used() > 20 * MIB);
        assert_eq!(
            x.load(5 * MIB),
            Admission::GrantedOverBudget,
            "x's own floor is guaranteed"
        );
        assert_eq!(x.load(5 * MIB), Admission::GrantedOverBudget);
        assert_eq!(
            x.load(1),
            Admission::Refused(Refusal::PoolFull),
            "beyond its floor, nothing"
        );
    }

    #[test]
    fn organization_totals_follow_charges_releases_and_drops() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let d = db(&a, 5 * MIB, 100 * MIB);
        assert_eq!(d.load(20 * MIB), Admission::Granted);
        assert_eq!(a.used(), 20 * MIB);
        d.handle.get().unwrap().release(5 * MIB, Kind::Tier1);
        assert_eq!(a.used(), 15 * MIB);
        drop(d);
        assert_eq!(
            a.used(),
            0,
            "a dropped Database leaves nothing in its organization"
        );
    }

    #[test]
    fn a_writer_at_a_cap_spills() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let d = db(&a, 0, 20 * MIB);
        let h = d.handle.get().unwrap();
        assert_eq!(h.admit(19 * MIB, Kind::Tier2), Admission::Granted);
        assert!(!h.should_spill());
        assert_eq!(h.admit(MIB, Kind::Tier2), Admission::Granted);
        assert!(h.should_spill(), "at its cap");
        let small = org(&pool, 0, 10 * MIB);
        let e = db(&small, 0, 100 * MIB);
        assert_eq!(
            e.handle.get().unwrap().admit(10 * MIB, Kind::Tier2),
            Admission::Granted
        );
        assert!(
            e.handle.get().unwrap().should_spill(),
            "its organization is at its cap"
        );
    }

    #[test]
    fn idle_databases_are_asked_before_active_ones_whatever_their_excess() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        let idle = db(&a, 0, 100 * MIB);
        let active = db(&b, 0, 100 * MIB);
        let asker = db(&c, 0, 100 * MIB);
        assert_eq!(idle.load(20 * MIB), Admission::Granted);
        assert_eq!(active.load(80 * MIB), Admission::Granted); // far more excess than `idle`
        for _ in 0..3 {
            pool.advance_epoch();
        }
        active.handle.get().unwrap().touch();
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(
            idle.handle.get().unwrap().tier1(),
            10 * MIB,
            "the idle one lent first"
        );
        assert_eq!(active.handle.get().unwrap().tier1(), 80 * MIB);
    }

    #[test]
    fn at_its_cap_a_database_keeps_its_readers_floor() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let d = db(&a, 10 * MIB, 30 * MIB); // readers floor 5 MiB
        assert_eq!(d.load(30 * MIB), Admission::Granted);
        assert_eq!(d.load(28 * MIB), Admission::Refused(Refusal::AtCap));
        assert_eq!(
            d.handle.get().unwrap().tier1(),
            5 * MIB,
            "its readers' floor stayed"
        );
    }

    /// A member that, while asked to evict, takes the pool's registry write lock (a Database
    /// opening or closing elsewhere): it must not deadlock, so no pool lock is held meanwhile.
    struct Busy {
        pool: Arc<CachePool>,
        inner: Arc<Mock>,
    }

    impl PoolMember for Busy {
        fn evict_bytes(&self, want: u64, limit: u64) -> u64 {
            let passing = org(&self.pool, 0, MIB);
            drop(passing);
            self.inner.evict_bytes(want, limit)
        }
    }

    #[test]
    fn no_pool_lock_is_held_while_a_member_evicts() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let pool = pool(100 * MIB);
            let a = org(&pool, 0, 100 * MIB);
            let b = org(&pool, 0, 100 * MIB);
            let inner = Arc::new(Mock {
                handle: OnceLock::new(),
                clean: AtomicU64::new(0),
                pinned: Default::default(),
            });
            let busy = Arc::new(Busy {
                pool,
                inner: inner.clone(),
            });
            let member: Weak<dyn PoolMember> = Arc::downgrade(&busy) as Weak<dyn PoolMember>;
            let handle = a
                .register_db(
                    DbConfig {
                        floor: 0,
                        cap: 100 * MIB,
                        readers_floor: 0,
                    },
                    member,
                )
                .unwrap();
            assert!(inner.handle.set(handle).is_ok());
            assert_eq!(inner.load(90 * MIB), Admission::Granted);
            let asker = db(&b, 0, 100 * MIB);
            let result = asker.load(30 * MIB);
            tx.send(result).unwrap();
            drop(busy);
        });
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(20)),
            Ok(Admission::Granted),
            "evicting while another registers must not deadlock"
        );
    }

    #[test]
    fn a_database_whose_pages_were_pinned_lends_again_once_they_unpin() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let lender = db(&a, 0, 100 * MIB);
        let asker = db(&b, 0, 100 * MIB);
        assert_eq!(lender.load(100 * MIB), Admission::Granted);
        lender.pinned.store(true, Ordering::Release);
        assert_eq!(asker.load(10 * MIB), Admission::Refused(Refusal::PoolFull));
        // The readers finish: nothing told the pool, yet the next admission can take from it.
        lender.pinned.store(false, Ordering::Release);
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(lender.handle.get().unwrap().tier1(), 90 * MIB);
    }

    #[test]
    fn a_member_that_gives_nothing_is_passed_over_for_the_next_victim() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        let stuck = db(&a, 0, 100 * MIB);
        let lender = db(&b, 0, 100 * MIB);
        let asker = db(&c, 0, 100 * MIB);
        assert_eq!(stuck.load(60 * MIB), Admission::Granted); // the better victim: more excess
        assert_eq!(lender.load(40 * MIB), Admission::Granted);
        stuck.pinned.store(true, Ordering::Release);
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(lender.handle.get().unwrap().tier1(), 30 * MIB);
        assert_eq!(stuck.handle.get().unwrap().tier1(), 60 * MIB);
    }

    #[test]
    fn a_member_that_is_gone_but_not_yet_unregistered_is_passed_over() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        // A Database whose cache is dropping: its handle is still registered, its member gone.
        let gone: Weak<dyn PoolMember> = Weak::<Mock>::new() as Weak<dyn PoolMember>;
        let handle = a
            .register_db(
                DbConfig {
                    floor: 0,
                    cap: 100 * MIB,
                    readers_floor: 0,
                },
                gone,
            )
            .unwrap();
        assert_eq!(handle.admit(60 * MIB, Kind::Tier1), Admission::Granted);
        handle.set_evictable(60 * MIB);
        let lender = db(&b, 0, 100 * MIB);
        let asker = db(&c, 0, 100 * MIB);
        assert_eq!(lender.load(40 * MIB), Admission::Granted);
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(lender.handle.get().unwrap().tier1(), 30 * MIB);
        drop(handle);
    }

    /// The oracle: random admissions, releases, idleness and Database churn across organizations,
    /// checking after every step that the books balance and that no admission by one organization
    /// took bytes from another that was at or below its floor, or from a Database at or below its
    /// floor inside the requester's own organization.
    #[test]
    fn the_model_never_takes_what_a_floor_guarantees_and_the_books_balance() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(7);
        for round in 0..40 {
            let pool = pool(200 * MIB);
            let orgs: Vec<OrgHandle> = (0..4)
                .map(|i| org(&pool, (10 + 10 * i as u64) * MIB, 150 * MIB))
                .collect();
            let mut dbs: Vec<(usize, Arc<Mock>, u64)> = Vec::new();
            for (i, o) in orgs.iter().enumerate() {
                for _ in 0..2 {
                    let floor = (4 + 3 * i as u64) * MIB;
                    dbs.push((i, db(o, floor, 120 * MIB), floor));
                }
            }
            for step in 0..400 {
                if rng.random_range(0..40) == 0 {
                    pool.advance_epoch();
                }
                let k = rng.random_range(0..dbs.len());
                let (oi, requester, _) = &dbs[k];
                let before_org: Vec<u64> = orgs.iter().map(|o| o.used()).collect();
                let before_db: Vec<u64> = dbs
                    .iter()
                    .map(|(_, d, _)| d.handle.get().unwrap().used())
                    .collect();
                match rng.random_range(0..5) {
                    0..=2 => {
                        let bytes = rng.random_range(1..=12) * MIB;
                        requester.load(bytes);
                    }
                    3 => {
                        let h = requester.handle.get().unwrap();
                        let give = rng.random_range(0..=6) * MIB;
                        let clean = requester.clean.load(Ordering::Acquire).min(give);
                        requester.clean.fetch_sub(clean, Ordering::AcqRel);
                        h.release(clean, Kind::Tier1);
                        h.set_evictable(requester.clean.load(Ordering::Acquire));
                    }
                    _ => requester.handle.get().unwrap().touch(),
                }
                let after_org: Vec<u64> = orgs.iter().map(|o| o.used()).collect();
                for (j, (oj, d, floor)) in dbs.iter().enumerate() {
                    let h = d.handle.get().unwrap();
                    if j == k {
                        continue;
                    }
                    if *oj != *oi {
                        let org_floor = (10 + 10 * *oj as u64) * MIB;
                        assert!(
                            after_org[*oj] >= before_org[*oj].min(org_floor),
                            "round {round} step {step}: org {oj} was taken below its floor by org {oi}"
                        );
                    }
                    assert!(
                        h.used() >= before_db[j].min(*floor),
                        "round {round} step {step}: a database was taken below its floor"
                    );
                }
                let sum: u64 = dbs
                    .iter()
                    .map(|(_, d, _)| d.handle.get().unwrap().used())
                    .sum();
                assert_eq!(
                    sum,
                    pool.used(),
                    "round {round} step {step}: the books balance"
                );
                // A request beyond the budget is only ever the floors' guarantee.
                if pool.used() > pool.budget() {
                    let floors: u64 = orgs
                        .iter()
                        .enumerate()
                        .map(|(i, _)| (10 + 10 * i as u64) * MIB)
                        .sum();
                    assert!(
                        floors <= pool.budget(),
                        "the floors fit the pool by construction"
                    );
                }
            }
            // Churn: closing every Database returns every byte.
            dbs.clear();
            assert_eq!(pool.used(), 0, "round {round}: closing returned every byte");
        }
    }

    #[test]
    fn concurrent_admissions_neither_deadlock_nor_leak() {
        let pool = pool(64 * MIB);
        let orgs: Vec<OrgHandle> = (0..4).map(|_| org(&pool, 4 * MIB, 64 * MIB)).collect();
        let dbs: Vec<Arc<Mock>> = orgs.iter().map(|o| db(o, 2 * MIB, 64 * MIB)).collect();
        std::thread::scope(|scope| {
            for t in 0..8u64 {
                let dbs = &dbs;
                scope.spawn(move || {
                    let mut x = 0x9E3779B97F4A7C15u64.wrapping_mul(t + 1);
                    for _ in 0..4000 {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let d = &dbs[(x % 4) as usize];
                        if (x >> 8) % 3 == 0 {
                            let h = d.handle.get().unwrap();
                            let give = d.clean.load(Ordering::Acquire).min(MIB);
                            let taken = d
                                .clean
                                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| {
                                    Some(c.saturating_sub(give))
                                })
                                .unwrap()
                                .min(give);
                            h.release(taken, Kind::Tier1);
                        } else {
                            d.load(MIB);
                        }
                    }
                });
            }
        });
        let sum: u64 = dbs.iter().map(|d| d.handle.get().unwrap().used()).sum();
        assert_eq!(sum, pool.used());
        drop(dbs);
        assert_eq!(pool.used(), 0);
    }
}
