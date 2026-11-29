//! The cache pool: one memory budget shared by every Database that joins it, divided among
//! organizations and Databases by floors and caps.
//!
//! Design: `autonomy-design/shared-page-cache.md`, sections 12, 12.1 and 13 (the auditor's
//! reviews A-559 to A-564 and A-570 to A-574). The pool owns the budget tree and the choice of
//! victims, and nothing else: the cached pages live in each Database's own cache, which gives
//! bytes back when the pool asks (`PoolMember::evict_bytes`). Nothing here waits. An admission
//! is granted, granted over budget because a floor guarantees it, or refused; the caller then
//! spills or goes without caching.
//!
//! Rules the tree keeps, under any interleaving of threads:
//! - the floors of all organizations fit the budget, and the floors of an organization's
//!   Databases fit its floor (checked at registration, and an organization stays registered
//!   until its last Database is gone);
//! - COMMITTED bytes (what a Database really holds) are kept apart from CLAIMED bytes
//!   (committed plus admissions in flight): caps and floors are claimed with one atomic step
//!   each, and victim selection looks only at committed bytes, so an admission that has not
//!   happened yet can never make a Database look like it holds evictable excess;
//! - every eviction is RESERVED before it is asked for (`evicting` on the Database and on its
//!   organization): concurrent evictions share a victim's excess between them and can never
//!   take it below a floor, nor a Database's own cache below its readers' floor;
//! - a Database within its floor is always admitted: over budget if it must be, over its
//!   organization's cap if it must be;
//! - victims are chosen cold first (idle past a window), then by distance above the floor over
//!   the weight among the active;
//! - no pool lock is held while a member is asked to evict, so a member may use its own locks
//!   freely; the registry holds `Weak` references, so a Database's drop is never delayed;
//! - every counter is moved in one order on the way up (pool, organization, Database, tier) and
//!   the reverse on the way down, and a byte leaves the pool's books exactly once, through
//!   whichever of a release, a ledger or a drop takes it out of its tier first;
//! - a claim or a reservation is a guard: a panic in a member's eviction leaks nothing.

use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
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
    /// Above this many PRIVATE bytes in the pool (writers' pages and spill buffers: what no
    /// eviction of shared pages can give back), a writer holding more than `writer_min_bytes`
    /// spills. Shared pages do not count: a warm pool full of idle databases' cached pages lets
    /// a writer borrow them (up to its caps) instead of spilling.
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
    /// The most this Database may hold (except by its floor's guarantee, which is never above
    /// it).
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
    /// The limits, which `OrgHandle::set_limits` may change while admissions run.
    floor: AtomicU64,
    cap: AtomicU64,
    weight: AtomicU32,
    /// The bytes its Databases hold.
    committed: AtomicU64,
    /// `committed` plus admissions in flight: what the cap is measured against.
    claimed: AtomicU64,
    /// Bytes other organizations' admissions are evicting from its Databases right now.
    evicting: AtomicU64,
    /// Set when its handle is dropped; it leaves the pool's tree with its last Database.
    detached: AtomicBool,
    dbs: RwLock<Vec<Arc<DbNode>>>,
}

/// A Database: a leaf of the budget tree.
struct DbNode {
    /// The limits, which `DbHandle::set_limits` may change while admissions run.
    floor: AtomicU64,
    cap: AtomicU64,
    readers_floor: AtomicU64,
    org: Arc<OrgNode>,
    /// The bytes this Database holds (`tier1 + tier2`): what a floor is measured against.
    committed: AtomicU64,
    /// `committed` plus admissions in flight: what the cap and the floor guarantee are claimed
    /// against.
    claimed: AtomicU64,
    tier1: AtomicU64,
    tier2: AtomicU64,
    /// Bytes being evicted from this Database right now (reserved before they are asked for).
    evicting: AtomicU64,
    /// Transient spill buffers (charged to the pool over budget, never refused, outside the
    /// floor and the cap).
    reserved: AtomicU64,
    last_access: AtomicU64,
    /// The cache's own count of clean, unpinned bytes it could give up: a hint the cache keeps.
    evictable: AtomicU64,
    member: Weak<dyn PoolMember>,
}

impl DbNode {
    fn floor(&self) -> u64 {
        self.floor.load(Ordering::Acquire)
    }

    fn cap(&self) -> u64 {
        self.cap.load(Ordering::Acquire)
    }

    fn readers_floor(&self) -> u64 {
        self.readers_floor.load(Ordering::Acquire)
    }

    fn limits(&self) -> DbConfig {
        DbConfig {
            floor: self.floor(),
            cap: self.cap(),
            readers_floor: self.readers_floor(),
        }
    }

    fn used(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }

    fn tier(&self, kind: Kind) -> &AtomicU64 {
        match kind {
            Kind::Tier1 => &self.tier1,
            Kind::Tier2 => &self.tier2,
        }
    }
}

impl OrgNode {
    fn floor(&self) -> u64 {
        self.floor.load(Ordering::Acquire)
    }

    fn cap(&self) -> u64 {
        self.cap.load(Ordering::Acquire)
    }

    fn weight(&self) -> u32 {
        self.weight.load(Ordering::Acquire)
    }

    fn limits(&self) -> OrgConfig {
        OrgConfig {
            floor: self.floor(),
            cap: self.cap(),
            weight: self.weight(),
        }
    }

    fn used(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }
}

/// The pool.
pub struct CachePool {
    cfg: PoolConfig,
    /// Every byte committed by every Database, plus the spill buffers.
    used: AtomicU64,
    /// The private part of `used`: every Database's Tier 2 bytes and the spill buffers.
    private: AtomicU64,
    epoch: AtomicU64,
    admissions: AtomicU64,
    orgs: RwLock<Vec<Arc<OrgNode>>>,
}

/// A Database considered as a victim: how good a victim it is (larger scores are asked first).
struct Candidate {
    db: Arc<DbNode>,
    score: (u8, u128, u128, u128),
}

/// Where a request for room may look.
#[derive(Clone, Copy)]
enum Scope<'a> {
    /// Any organization above its floor, and any Database above its floor.
    Anywhere,
    /// Only the requester's own organization's other Databases, above their floors.
    OwnOrganization,
    /// Only this organization's Databases above their floors (no requester: a limit was lowered).
    Organization(&'a Arc<OrgNode>),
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
            private: AtomicU64::new(0),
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
        // Detached organizations still count: their Databases are alive and guaranteed.
        let floors = orgs
            .iter()
            .try_fold(cfg.floor, |sum, org| sum.checked_add(org.floor()));
        if floors.is_none_or(|floors| floors > self.cfg.budget) {
            return Err(PoolError::FloorsExceedPool);
        }
        let node = Arc::new(OrgNode {
            floor: AtomicU64::new(cfg.floor),
            cap: AtomicU64::new(cfg.cap),
            weight: AtomicU32::new(cfg.weight),
            committed: AtomicU64::new(0),
            claimed: AtomicU64::new(0),
            evicting: AtomicU64::new(0),
            detached: AtomicBool::new(false),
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

    /// Makes `bytes` of `kind` committed for `db`, after the pool's `used` already counts them
    /// and `claimed` was raised: organization, Database, tier, in that order.
    fn commit(&self, db: &DbNode, bytes: u64, kind: Kind) {
        db.org.committed.fetch_add(bytes, Ordering::AcqRel);
        db.committed.fetch_add(bytes, Ordering::AcqRel);
        // Everything above the tier first: the tier is the gate a release takes its bytes
        // through, so the counters it then lowers are already raised.
        if kind == Kind::Tier2 {
            self.private.fetch_add(bytes, Ordering::AcqRel);
        }
        db.tier(kind).fetch_add(bytes, Ordering::AcqRel);
    }

    /// Charges `bytes` with no check at all: the pool, the claims, then the commit.
    fn charge_unchecked(&self, db: &DbNode, bytes: u64, kind: Kind) {
        self.used.fetch_add(bytes, Ordering::AcqRel);
        db.org.claimed.fetch_add(bytes, Ordering::AcqRel);
        db.claimed.fetch_add(bytes, Ordering::AcqRel);
        self.commit(db, bytes, kind);
    }

    /// Returns up to `bytes` of `kind` held by `db`. The tier is the gate: a byte that leaves it
    /// leaves every counter above it exactly once, whoever takes it out.
    fn uncharge(&self, db: &DbNode, bytes: u64, kind: Kind) {
        let released = sub_saturating(db.tier(kind), bytes);
        if kind == Kind::Tier2 {
            sub_exact(&self.private, released);
        }
        self.settle(db, released);
    }

    /// Takes `released` bytes, already out of their tier, out of everything above it.
    fn settle(&self, db: &DbNode, released: u64) {
        if released == 0 {
            return;
        }
        sub_exact(&db.committed, released);
        sub_exact(&db.claimed, released);
        sub_exact(&db.org.committed, released);
        sub_exact(&db.org.claimed, released);
        sub_exact(&self.used, released);
    }

    /// The best Database to ask for bytes for `requester` that has not already given nothing in
    /// this admission: never one the floors protect, never one with nothing evictable; cold
    /// first, then by distance above the floor. Looks at committed bytes only.
    fn pick_victim(
        &self,
        requester: Option<&DbNode>,
        scope: Scope<'_>,
        asked_in_vain: &[Arc<DbNode>],
    ) -> Option<Arc<DbNode>> {
        let now = self.now();
        let orgs = self.orgs.read();
        let mut best: Option<Candidate> = None;
        let home: Option<&Arc<OrgNode>> = match scope {
            Scope::Organization(org) => Some(org),
            _ => requester.map(|r| &r.org),
        };
        for org in orgs.iter() {
            let same_org = home.is_some_and(|home| Arc::ptr_eq(org, home));
            if matches!(scope, Scope::OwnOrganization | Scope::Organization(_)) && !same_org {
                continue;
            }
            let org_used = org.used();
            // Another organization keeps its floor; the requester's own may rebalance.
            if !same_org && org_used <= org.floor() {
                continue;
            }
            let org_excess = org_used.saturating_sub(org.floor()) as u128;
            let dbs = org.dbs.read();
            for db in dbs.iter() {
                if requester.is_some_and(|r| std::ptr::eq(Arc::as_ptr(db), r as *const DbNode))
                    || asked_in_vain.iter().any(|asked| Arc::ptr_eq(asked, db))
                {
                    continue;
                }
                let used = db.used();
                let floor = db.floor();
                if used <= floor || victim_room(db) == 0 {
                    continue;
                }
                let idle = now.saturating_sub(db.last_access.load(Ordering::Acquire))
                    >= self.cfg.idle_epochs;
                // Larger is a better victim. Idle first (class 1), by the bytes it could give;
                // then the active, by the organization's excess over its weight (scaled by a
                // common factor so weights compare without division), then the Database's.
                let score = if idle {
                    (1u8, victim_room(db) as u128, 0, 0)
                } else {
                    let scaled = org_excess * (u32::MAX as u128) / org.weight() as u128;
                    (0u8, 0, scaled, used.saturating_sub(floor) as u128)
                };
                if best.as_ref().is_none_or(|current| score > current.score) {
                    best = Some(Candidate {
                        db: db.clone(),
                        score,
                    });
                }
            }
        }
        best.map(|candidate| candidate.db)
    }

    /// Takes `need` bytes back from others for `requester`; returns the bytes freed.
    fn make_room(&self, requester: Option<&DbNode>, need: u64, scope: Scope<'_>) -> u64 {
        let mut freed = 0;
        // Members that had nothing to give when asked (or whose share was taken by others'
        // reservations): not asked again in this admission; their hint is theirs to keep.
        let mut asked_in_vain: Vec<Arc<DbNode>> = Vec::new();
        for _ in 0..MAX_ROUNDS {
            if freed >= need {
                break;
            }
            // The pool's locks are released before the victim is asked.
            let Some(victim) = self.pick_victim(requester, scope, &asked_in_vain) else {
                break;
            };
            let same_org = match scope {
                Scope::Organization(org) => Arc::ptr_eq(&victim.org, org),
                _ => requester.is_some_and(|r| Arc::ptr_eq(&victim.org, &r.org)),
            };
            let Some(reservation) = Reservation::victim(&victim, need - freed, !same_org) else {
                asked_in_vain.push(victim);
                continue;
            };
            let Some(member) = victim.member.upgrade() else {
                asked_in_vain.push(victim);
                continue;
            };
            let got = member.evict_bytes(reservation.take, reservation.take);
            drop(reservation);
            if got == 0 {
                asked_in_vain.push(victim);
            }
            freed += got;
        }
        freed
    }
}

/// The bytes a Database could give right now beyond what concurrent evictions already count on:
/// its shared pages, the cache's hint, its excess over its floor, less what is in flight.
fn victim_room(db: &DbNode) -> u64 {
    victim_room_raw(db).saturating_sub(db.evicting.load(Ordering::Acquire))
}

/// The same before the bytes in flight are subtracted: all a Database has above its floor that
/// it could give.
fn victim_room_raw(db: &DbNode) -> u64 {
    db.tier1
        .load(Ordering::Acquire)
        .min(db.evictable.load(Ordering::Acquire))
        .min(db.used().saturating_sub(db.floor()))
}

/// Bytes set aside to be evicted from a Database (and, from another organization, from its
/// organization): concurrent evictions can never reserve more than the excess between them. The
/// reservation ends when the guard drops, after the member has released what it freed.
struct Reservation {
    db: Arc<DbNode>,
    org: Option<Arc<OrgNode>>,
    db_take: u64,
    org_take: u64,
    take: u64,
}

impl Reservation {
    /// Reserves up to `want` bytes of `victim`'s excess over its floor, and (when
    /// `protect_org`, for another organization) of its organization's excess over the
    /// organization's floor. `None` when nothing can be reserved.
    fn victim(victim: &Arc<DbNode>, want: u64, protect_org: bool) -> Option<Self> {
        let db_take = Self::reserve(
            &victim.evicting,
            want,
            || victim_room(victim),
            || victim_room_raw(victim),
        )?;
        let org = &victim.org;
        if !protect_org {
            return Some(Self {
                db: victim.clone(),
                org: None,
                db_take,
                org_take: 0,
                take: db_take,
            });
        }
        let org_room = || org.used().saturating_sub(org.floor());
        let org_free = || org_room().saturating_sub(org.evicting.load(Ordering::Acquire));
        match Self::reserve(&org.evicting, db_take, org_free, org_room) {
            Some(org_take) => {
                // The Database's reservation shrinks to what the organization allows.
                if org_take < db_take {
                    sub_exact(&victim.evicting, db_take - org_take);
                }
                Some(Self {
                    db: victim.clone(),
                    org: Some(org.clone()),
                    db_take: org_take,
                    org_take,
                    take: org_take,
                })
            }
            None => {
                sub_exact(&victim.evicting, db_take);
                None
            }
        }
    }

    /// Reserves up to `want` bytes on `counter`, never more than the `room` there is in all.
    ///
    /// `free` is the room net of what is reserved already, read first to size the claim; the
    /// claim is then added with one atomic step and checked against `room` AFTER it: a
    /// concurrent eviction that finished in between lowered the room (its bytes left the books
    /// before its reservation did, and this addition synchronizes with that release), so the
    /// excess is handed back. Checking before a compare-and-swap would let a stale view of
    /// `free` pass (the counter is back to where it was: an ABA).
    fn reserve(
        counter: &AtomicU64,
        want: u64,
        free: impl Fn() -> u64,
        room: impl Fn() -> u64,
    ) -> Option<u64> {
        let take = want.min(free());
        if take == 0 {
            return None;
        }
        let before = counter.fetch_add(take, Ordering::AcqRel);
        let total = before.saturating_add(take);
        let room_now = room();
        if total <= room_now {
            return Some(take);
        }
        let refund = (total - room_now).min(take);
        sub_exact(counter, refund);
        let kept = take - refund;
        (kept > 0).then_some(kept)
    }

    /// Reserves exactly `want` or nothing.
    fn reserve_exact(
        counter: &AtomicU64,
        want: u64,
        free: impl Fn() -> u64,
        room: impl Fn() -> u64,
    ) -> bool {
        match Self::reserve(counter, want, free, room) {
            Some(taken) if taken == want => true,
            Some(taken) => {
                sub_exact(counter, taken);
                false
            }
            None => false,
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        sub_exact(&self.db.evicting, self.db_take);
        if let Some(org) = &self.org {
            sub_exact(&org.evicting, self.org_take);
        }
    }
}

/// Subtracts as much of `bytes` as `counter` holds, in one atomic step; returns what it took.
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

/// Subtracts bytes that must be there: every counter is raised before and lowered after what it
/// counts, so it cannot go under. In a test a violation is a failure; in a build the counter
/// stops at zero rather than wrapping.
fn sub_exact(counter: &AtomicU64, bytes: u64) {
    let taken = sub_saturating(counter, bytes);
    debug_assert_eq!(taken, bytes, "a pool counter went under zero");
}

/// Adds `bytes` to `counter` in one step unless the sum would pass `limit`.
fn add_within(counter: &AtomicU64, bytes: u64, limit: u64) -> bool {
    counter
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            current.checked_add(bytes).filter(|sum| *sum <= limit)
        })
        .is_ok()
}

/// A registered organization. Dropping it detaches it: it leaves the pool's tree once its last
/// Database is gone (until then its floor stays reserved and its Databases stay visible to the
/// victim selection).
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
        let floors = dbs
            .iter()
            .try_fold(cfg.floor, |sum, db| sum.checked_add(db.floor()));
        if floors.is_none_or(|floors| floors > self.node.floor()) {
            return Err(PoolError::FloorsExceedOrganization);
        }
        let node = Arc::new(DbNode {
            floor: AtomicU64::new(cfg.floor),
            cap: AtomicU64::new(cfg.cap),
            readers_floor: AtomicU64::new(cfg.readers_floor),
            org: self.node.clone(),
            committed: AtomicU64::new(0),
            claimed: AtomicU64::new(0),
            tier1: AtomicU64::new(0),
            tier2: AtomicU64::new(0),
            evicting: AtomicU64::new(0),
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

    /// The limits now in force.
    pub fn limits(&self) -> OrgConfig {
        self.node.limits()
    }

    /// Changes this organization's floor, cap and weight while it is in use. Validated exactly as
    /// registration is, and all or nothing: a refusal (`BadConfig`, `FloorsExceedPool`,
    /// `FloorsExceedOrganization` when the new floor is below its open Databases' floors) leaves
    /// the old limits in force and changes nothing else.
    ///
    /// Lowering the cap below the bytes held does not fail: the clean, unpinned shared pages of
    /// its Databases above their floors are evicted down to it before this returns, and the rest
    /// (a writer's private pages, pages a reader still holds) drain as writers spill and readers
    /// let go; admissions above the cap are refused until then. Raising a floor guarantees the
    /// bytes from then on (it does not fetch them); lowering one ends the guarantee at once.
    pub fn set_limits(&self, cfg: OrgConfig) -> Result<(), PoolError> {
        if cfg.cap < cfg.floor || cfg.weight == 0 {
            return Err(PoolError::BadConfig);
        }
        {
            // The same locks, in the same order, as registering and dropping.
            let orgs = self.pool.orgs.write();
            let dbs = self.node.dbs.write();
            let floors = orgs
                .iter()
                .filter(|org| !Arc::ptr_eq(org, &self.node))
                .try_fold(cfg.floor, |sum, org| sum.checked_add(org.floor()));
            if floors.is_none_or(|floors| floors > self.pool.cfg.budget) {
                return Err(PoolError::FloorsExceedPool);
            }
            let children = dbs
                .iter()
                .try_fold(0u64, |sum, db| sum.checked_add(db.floor()));
            if children.is_none_or(|children| children > cfg.floor) {
                return Err(PoolError::FloorsExceedOrganization);
            }
            self.node.floor.store(cfg.floor, Ordering::Release);
            self.node.cap.store(cfg.cap, Ordering::Release);
            self.node.weight.store(cfg.weight, Ordering::Release);
        }
        let over = self.node.used().saturating_sub(cfg.cap);
        if over > 0 {
            self.pool
                .make_room(None, over, Scope::Organization(&self.node));
        }
        Ok(())
    }
}

impl Drop for OrgHandle {
    fn drop(&mut self) {
        // Lock order everywhere: the pool's tree, then an organization's list.
        let mut orgs = self.pool.orgs.write();
        self.node.detached.store(true, Ordering::Release);
        if self.node.dbs.read().is_empty() {
            orgs.retain(|org| !Arc::ptr_eq(org, &self.node));
        }
    }
}

/// An admission's claim on the caps: undone when it drops unless it was committed, so a refusal
/// or a panic in a member's eviction leaves nothing claimed.
struct Claim<'a> {
    db: &'a DbNode,
    bytes: u64,
    /// Whether the organization's `claimed` was raised too (it is raised after the Database's,
    /// with a search for room between: a panic there must still undo the Database's).
    org_raised: bool,
    armed: bool,
}

impl<'a> Claim<'a> {
    /// A claim for which only the Database's `claimed` was raised so far.
    fn db_only(db: &'a DbNode, bytes: u64) -> Self {
        Self {
            db,
            bytes,
            org_raised: false,
            armed: true,
        }
    }

    /// A claim for which both the Database's and its organization's `claimed` were raised.
    fn new(db: &'a DbNode, bytes: u64) -> Self {
        Self {
            db,
            bytes,
            org_raised: true,
            armed: true,
        }
    }

    fn keep(mut self) {
        self.armed = false;
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.armed {
            sub_exact(&self.db.claimed, self.bytes);
            if self.org_raised {
                sub_exact(&self.db.org.claimed, self.bytes);
            }
        }
    }
}

/// A registered Database. Dropping it returns every byte it holds to the pool and removes it
/// from the tree at once: nothing of it is swept later.
pub struct DbHandle {
    pool: Arc<CachePool>,
    node: Arc<DbNode>,
}

impl DbHandle {
    /// Asks for `bytes` of `kind`. Never waits.
    pub fn admit(&self, bytes: u64, kind: Kind) -> Admission {
        let pool = &self.pool;
        let db = &*self.node;
        let org = &*db.org;
        if pool.admissions.fetch_add(1, Ordering::AcqRel) % ADMISSIONS_PER_EPOCH
            == ADMISSIONS_PER_EPOCH - 1
        {
            pool.advance_epoch();
        }
        // A request no state of the tree could satisfy is refused before anything is evicted.
        if bytes > db.cap() || bytes > org.cap() {
            return Admission::Refused(Refusal::AtCap);
        }
        // The guarantee first: a request that fits the Database's floor (counting everything
        // claimed against it) is admitted whatever the caps and the budget say.
        let guaranteed = add_within(&db.claimed, bytes, db.floor());
        let claim = if guaranteed {
            // Armed at once: the search for room below calls out to members, and a panic there
            // must give the Database's claim back.
            let mut claim = Claim::db_only(db, bytes);
            // A guaranteed claim passes the organization's cap only when its siblings have no
            // clean pages to give back first (floors nest inside the cap).
            if !add_within(&org.claimed, bytes, org.cap()) {
                let over = org
                    .claimed
                    .load(Ordering::Acquire)
                    .saturating_add(bytes)
                    .saturating_sub(org.cap());
                pool.make_room(Some(db), over, Scope::OwnOrganization);
                if !add_within(&org.claimed, bytes, org.cap()) {
                    org.claimed.fetch_add(bytes, Ordering::AcqRel);
                }
            }
            claim.org_raised = true;
            claim
        } else {
            match self.claim_under_caps(bytes, kind) {
                Ok(claim) => claim,
                Err(refusal) => return Admission::Refused(refusal),
            }
        };
        // The budget, claimed in one step; room is made among others when it is short.
        let budget = pool.cfg.budget;
        let mut over_budget = false;
        if !add_within(&pool.used, bytes, budget) {
            if !guaranteed && bytes > budget {
                return Admission::Refused(Refusal::PoolFull);
            }
            let need = pool.used().saturating_add(bytes).saturating_sub(budget);
            pool.make_room(Some(db), need, Scope::Anywhere);
            if !add_within(&pool.used, bytes, budget) {
                if !guaranteed {
                    return Admission::Refused(Refusal::PoolFull);
                }
                pool.used.fetch_add(bytes, Ordering::AcqRel);
                over_budget = true;
            }
        }
        pool.commit(db, bytes, kind);
        claim.keep();
        self.touch();
        if over_budget {
            Admission::GrantedOverBudget
        } else {
            Admission::Granted
        }
    }

    /// Claims `bytes` under this Database's cap and its organization's cap, making room among
    /// its own shared pages and among its organization's other Databases when a cap is hit.
    fn claim_under_caps(&self, bytes: u64, kind: Kind) -> Result<Claim<'_>, Refusal> {
        let db = &*self.node;
        let org = &*db.org;
        for attempt in 0..2 {
            if !add_within(&db.claimed, bytes, db.cap()) {
                if attempt == 1 {
                    return Err(Refusal::AtCap);
                }
                let over = db
                    .claimed
                    .load(Ordering::Acquire)
                    .saturating_add(bytes)
                    .saturating_sub(db.cap());
                self.make_room_in_own_cache(over, kind);
                continue;
            }
            if add_within(&org.claimed, bytes, org.cap()) {
                return Ok(Claim::new(db, bytes));
            }
            // The organization is at its cap: undo the Database's claim, rebalance among the
            // organization's Databases, and try once more.
            sub_exact(&db.claimed, bytes);
            if attempt == 1 {
                return Err(Refusal::AtCap);
            }
            let over = org
                .claimed
                .load(Ordering::Acquire)
                .saturating_add(bytes)
                .saturating_sub(org.cap());
            let freed = self.pool.make_room(Some(db), over, Scope::OwnOrganization);
            if freed < over {
                self.make_room_in_own_cache(over - freed, kind);
            }
        }
        Err(Refusal::AtCap)
    }

    /// Makes `over` bytes of room among this Database's own shared pages, if it can in full: a
    /// reader's page may replace its own cold pages down to nothing; a writer's private pages
    /// never take the readers' floor. Evicts nothing when it could not make `over` anyway.
    fn make_room_in_own_cache(&self, over: u64, kind: Kind) {
        let db = &*self.node;
        let protect = match kind {
            Kind::Tier1 => 0,
            Kind::Tier2 => db.readers_floor(),
        };
        let room = || db.tier1.load(Ordering::Acquire).saturating_sub(protect);
        let free = || room().saturating_sub(db.evicting.load(Ordering::Acquire));
        if over == 0 || free() < over {
            return;
        }
        if !Reservation::reserve_exact(&db.evicting, over, free, room) {
            return;
        }
        let reservation = Reservation {
            db: self.node.clone(),
            org: None,
            db_take: over,
            org_take: 0,
            take: over,
        };
        if let Some(member) = db.member.upgrade() {
            member.evict_bytes(reservation.take, reservation.take);
        }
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
        // Hot read paths call this: store only when the epoch moved, so a hit does not dirty
        // the Database's cache line more than once an epoch.
        let now = self.pool.now();
        if self.node.last_access.load(Ordering::Relaxed) != now {
            self.node.last_access.store(now, Ordering::Release);
        }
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

    /// The limits now in force.
    pub fn limits(&self) -> DbConfig {
        self.node.limits()
    }

    /// Changes this Database's floor, cap and readers' floor while it is in use. Validated as
    /// registration is, and all or nothing: a refusal (`BadConfig`, or `FloorsExceedOrganization`
    /// when its organization's floor cannot hold the new floor beside its siblings') leaves the
    /// old limits in force and changes nothing else.
    ///
    /// Lowering the cap below the bytes held does not fail: its clean, unpinned shared pages are
    /// evicted down to it before this returns, and the rest (private pages, pages a reader
    /// holds) drain as the writer spills (`should_spill` says so while it is over) and readers
    /// let go; admissions above the cap are refused until then. Raising the floor guarantees the
    /// bytes from then on (it does not fetch them); lowering it ends the guarantee at once.
    pub fn set_limits(&self, cfg: DbConfig) -> Result<(), PoolError> {
        if cfg.cap < cfg.floor || cfg.readers_floor > cfg.floor {
            return Err(PoolError::BadConfig);
        }
        {
            let dbs = self.node.org.dbs.write();
            let floors = dbs
                .iter()
                .filter(|db| !Arc::ptr_eq(db, &self.node))
                .try_fold(cfg.floor, |sum, db| sum.checked_add(db.floor()));
            if floors.is_none_or(|floors| floors > self.node.org.floor()) {
                return Err(PoolError::FloorsExceedOrganization);
            }
            self.node.floor.store(cfg.floor, Ordering::Release);
            self.node.cap.store(cfg.cap, Ordering::Release);
            self.node
                .readers_floor
                .store(cfg.readers_floor, Ordering::Release);
        }
        let over = self.node.used().saturating_sub(cfg.cap);
        if over > 0 {
            self.evict_own_up_to(over);
        }
        Ok(())
    }

    /// Evicts up to `want` bytes of this Database's own clean shared pages (all it can, not all
    /// or nothing), reserved like any other eviction.
    fn evict_own_up_to(&self, want: u64) {
        let db = &*self.node;
        let room = || db.tier1.load(Ordering::Acquire);
        let free = || room().saturating_sub(db.evicting.load(Ordering::Acquire));
        let Some(taken) = Reservation::reserve(&db.evicting, want, free, room) else {
            return;
        };
        let reservation = Reservation {
            db: self.node.clone(),
            org: None,
            db_take: taken,
            org_take: 0,
            take: taken,
        };
        if let Some(member) = db.member.upgrade() {
            member.evict_bytes(reservation.take, reservation.take);
        }
    }

    /// Whether a writer of this Database should spill now: its Database or organization is past
    /// its cap, or the pool's private bytes are above its high-water mark and the writer holds
    /// more than the minimum a writer is allowed to keep (a tiny writer never spills for the
    /// pool's sake).
    pub fn should_spill(&self) -> bool {
        let db = &*self.node;
        // Strictly past a cap (a lowered limit, a forced charge): only a writer can give that
        // back. AT the cap an admission still evicts shared pages: that is not a reason to spill.
        if db.used() > db.cap() || db.org.used() > db.org.cap() {
            return true;
        }
        self.pool.private.load(Ordering::Acquire) >= self.pool.cfg.spill_high_water
            && db.tier2.load(Ordering::Acquire) > self.pool.cfg.writer_min_bytes
    }

    /// Reserves `bytes` of transient spill buffer: charged to the pool beyond the budget if it
    /// must be, never refused, never a reason to spill again; returned when the reservation
    /// drops.
    pub fn reserve_spill(&self, bytes: u64) -> SpillReservation {
        self.pool.used.fetch_add(bytes, Ordering::AcqRel);
        self.pool.private.fetch_add(bytes, Ordering::AcqRel);
        self.node.reserved.fetch_add(bytes, Ordering::AcqRel);
        SpillReservation {
            pool: self.pool.clone(),
            node: self.node.clone(),
            bytes,
        }
    }

    /// A ledger for a writer's private bytes: whatever it still holds when it drops goes back
    /// to the pool, so no error, rollback or abort path can leak pool memory.
    pub fn tier2_ledger(&self) -> Tier2Ledger {
        Tier2Ledger {
            pool: self.pool.clone(),
            node: self.node.clone(),
            charged: 0,
        }
    }
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        let db = &*self.node;
        // Take the held bytes out of their tiers (a concurrent ledger release takes what it
        // finds there; each byte leaves the books once), then out of everything above them.
        let private = db.tier2.swap(0, Ordering::AcqRel);
        sub_exact(&self.pool.private, private);
        let held = db.tier1.swap(0, Ordering::AcqRel).saturating_add(private);
        self.pool.settle(db, held);
        // Unregister: the pool's tree first, then the organization's list.
        let mut orgs = self.pool.orgs.write();
        let mut dbs = db.org.dbs.write();
        dbs.retain(|d| !Arc::ptr_eq(d, &self.node));
        if db.org.detached.load(Ordering::Acquire) && dbs.is_empty() {
            drop(dbs);
            orgs.retain(|org| !Arc::ptr_eq(org, &db.org));
        }
    }
}

/// Transient spill-buffer bytes, charged over budget and returned on drop.
pub struct SpillReservation {
    pool: Arc<CachePool>,
    node: Arc<DbNode>,
    bytes: u64,
}

impl std::fmt::Debug for SpillReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillReservation")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl Drop for SpillReservation {
    fn drop(&mut self) {
        sub_exact(&self.node.reserved, self.bytes);
        sub_exact(&self.pool.private, self.bytes);
        sub_exact(&self.pool.used, self.bytes);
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
        self.charged = self.charged.saturating_add(bytes);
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
        /// While set, being asked to evict panics.
        panics: crate::sync::atomic::AtomicBool,
        /// Microseconds an eviction takes (widens races between concurrent evictions).
        delay: AtomicU64,
    }

    impl PoolMember for Mock {
        fn evict_bytes(&self, want: u64, limit: u64) -> u64 {
            if self.panics.load(Ordering::Acquire) {
                panic!("a member's eviction failed");
            }
            let delay = self.delay.load(Ordering::Acquire);
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_micros(delay));
            }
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
            panics: Default::default(),
            delay: Default::default(),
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
        assert!(
            !h.should_spill(),
            "AT its cap an admission still evicts shared pages: no reason to spill"
        );
        h.charge_forced(MIB, Kind::Tier2);
        assert!(h.should_spill(), "past its cap");
        let small = org(&pool, 0, 10 * MIB);
        let e = db(&small, 0, 100 * MIB);
        let eh = e.handle.get().unwrap();
        assert_eq!(eh.admit(10 * MIB, Kind::Tier2), Admission::Granted);
        assert!(!eh.should_spill(), "its organization is at its cap");
        eh.charge_forced(MIB, Kind::Tier2);
        assert!(eh.should_spill(), "its organization is past its cap");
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
    fn at_its_cap_a_writer_keeps_the_readers_floor_and_a_reader_replaces_its_own_pages() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let d = db(&a, 10 * MIB, 30 * MIB); // readers floor 5 MiB
        assert_eq!(d.load(30 * MIB), Admission::Granted);
        let h = d.handle.get().unwrap();
        // A writer's 28 MiB cannot be made without taking the readers' floor: nothing is
        // evicted for a request that cannot succeed.
        assert_eq!(
            h.admit(28 * MIB, Kind::Tier2),
            Admission::Refused(Refusal::AtCap)
        );
        assert_eq!(h.tier1(), 30 * MIB, "no cache was wiped for a refusal");
        // 25 MiB can: the readers' 5 MiB stay, and no more is given.
        assert_eq!(h.admit(25 * MIB, Kind::Tier2), Admission::Granted);
        assert_eq!(h.tier1(), 5 * MIB);
        assert_eq!(
            h.admit(1, Kind::Tier2),
            Admission::Refused(Refusal::AtCap),
            "the readers' floor is not the writer's"
        );
        // At the cap, a reader's page replaces a cold page of its own, even the last ones.
        assert_eq!(
            d.load(MIB),
            Admission::Granted,
            "a reader's page replaces a clean page"
        );
        assert_eq!(h.tier1(), 5 * MIB);
    }

    #[test]
    fn a_request_larger_than_any_cap_it_could_meet_evicts_nobody() {
        // A-574(2)
        let pool = pool(100 * MIB);
        let x = org(&pool, 0, 10 * MIB);
        let lender = db(&x, 0, 10 * MIB);
        let asker = db(&x, 0, 100 * MIB);
        assert_eq!(lender.load(8 * MIB), Admission::Granted);
        assert_eq!(
            asker.handle.get().unwrap().admit(12 * MIB, Kind::Tier1),
            Admission::Refused(Refusal::AtCap)
        );
        assert_eq!(
            lender.handle.get().unwrap().tier1(),
            8 * MIB,
            "its sibling's pages were not wiped for a request over the organization's cap"
        );
    }

    #[test]
    fn rebalancing_at_an_organization_cap_never_reaches_another_organization() {
        let pool = pool(200 * MIB);
        let x = org(&pool, 10 * MIB, 20 * MIB);
        let y = org(&pool, 0, 200 * MIB);
        let x1 = db(&x, 5 * MIB, 20 * MIB);
        let x2 = db(&x, 2 * MIB, 20 * MIB);
        let y1 = db(&y, 0, 200 * MIB);
        assert_eq!(y1.load(100 * MIB), Admission::Granted); // far more excess than x1's
        assert_eq!(x1.load(20 * MIB), Admission::Granted);
        assert_eq!(x2.load(4 * MIB), Admission::Granted);
        assert_eq!(x1.handle.get().unwrap().tier1(), 16 * MIB);
        assert_eq!(
            y1.handle.get().unwrap().tier1(),
            100 * MIB,
            "another organization's pages were not taken to make room under x's cap"
        );
    }

    #[test]
    fn admissions_advance_the_idle_clock() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        let idle = db(&a, 0, 100 * MIB);
        let active = db(&b, 0, 100 * MIB);
        let asker = db(&c, 0, 100 * MIB);
        assert_eq!(idle.load(20 * MIB), Admission::Granted);
        assert_eq!(active.load(80 * MIB), Admission::Granted);
        // The active Database keeps being used; nothing but admissions moves the clock.
        let h = active.handle.get().unwrap();
        for _ in 0..(4 * 1024) {
            // The first byte comes out of `idle` (the pool is full); after that it just fits.
            assert_ne!(
                h.admit(1, Kind::Tier2),
                Admission::Refused(Refusal::PoolFull)
            );
            h.release(1, Kind::Tier2);
        }
        h.touch();
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(
            idle.handle.get().unwrap().tier1(),
            10 * MIB,
            "the untouched Database is idle by now and lends first"
        );
        assert_eq!(active.handle.get().unwrap().tier1(), 80 * MIB);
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
                panics: Default::default(),
                delay: Default::default(),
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

    /// A member that, the first time it is asked, tells the test and waits to be let go, then
    /// gives nothing (its pages are pinned): it holds an admission inside `make_room` so the
    /// test can run another admission in that window.
    struct Gated {
        handle: OnceLock<DbHandle>,
        first: crate::sync::atomic::AtomicBool,
        entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        go: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl PoolMember for Gated {
        fn evict_bytes(&self, _want: u64, _limit: u64) -> u64 {
            if self.first.swap(false, Ordering::AcqRel) {
                if let Some(tx) = self.entered.lock().unwrap().take() {
                    tx.send(()).unwrap();
                }
                if let Some(rx) = self.go.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
            0
        }
    }

    fn gated(
        org: &OrgHandle,
        floor: u64,
        cap: u64,
        holding: u64,
    ) -> (
        Arc<Gated>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel();
        let g = Arc::new(Gated {
            handle: OnceLock::new(),
            first: crate::sync::atomic::AtomicBool::new(true),
            entered: std::sync::Mutex::new(Some(entered_tx)),
            go: std::sync::Mutex::new(Some(go_rx)),
        });
        let member: Weak<dyn PoolMember> = Arc::downgrade(&g) as Weak<dyn PoolMember>;
        let handle = org
            .register_db(
                DbConfig {
                    floor,
                    cap,
                    readers_floor: 0,
                },
                member,
            )
            .unwrap();
        assert_eq!(handle.admit(holding, Kind::Tier1), Admission::Granted);
        handle.set_evictable(holding);
        assert!(g.handle.set(handle).is_ok());
        (g, entered_rx, go_tx)
    }

    #[test]
    fn an_admission_in_flight_never_makes_a_database_look_like_it_holds_evictable_excess() {
        // A-570(a): A holds exactly its floor; it asks for more while the pool is full and
        // is held inside its search for room. Another organization's admission meanwhile
        // must not take from A: A's tentative claim is not bytes A holds.
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let c = org(&pool, 0, 100 * MIB);
        let da = db(&a, 10 * MIB, 100 * MIB);
        assert_eq!(da.load(10 * MIB), Admission::Granted);
        let (dc, entered, go) = gated(&c, 0, 100 * MIB, 90 * MIB);
        let db_ = db(&b, 0, 100 * MIB);
        let (result, other, kept) = std::thread::scope(|scope| {
            let asker = scope.spawn(|| da.load(6 * MIB));
            entered
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("in make_room");
            // A's admission is in flight. B asks for 5 MiB: A is at its floor, C gives nothing.
            let other = db_.load(5 * MIB);
            let kept = da.handle.get().unwrap().tier1();
            // Let the held admission go before anything is asserted, so a failure fails.
            go.send(()).unwrap();
            (asker.join().unwrap(), other, kept)
        });
        assert_eq!(other, Admission::Refused(Refusal::PoolFull));
        assert_eq!(kept, 10 * MIB, "A kept its floor bytes");
        assert_eq!(result, Admission::Refused(Refusal::PoolFull));
        assert_eq!(da.handle.get().unwrap().tier1(), 10 * MIB);
        assert_eq!(pool.used(), 100 * MIB);
        drop(dc);
    }

    #[test]
    fn concurrent_requests_within_a_floor_are_all_guaranteed_up_to_the_floor() {
        // A-570(b): 65 cold reads of one unit each against a floor of 64 units, the pool full of
        // others' private bytes: exactly 64 are admitted, the 65th refused, none by the
        // others' tentative claims.
        const UNIT: u64 = 4096;
        for round in 0..600 {
            let pool = pool(100 * UNIT);
            let a = org(&pool, 64 * UNIT, 1000 * UNIT);
            let other = org(&pool, 0, 1000 * UNIT);
            let reader = db(&a, 64 * UNIT, 1000 * UNIT);
            let hog = db(&other, 0, 1000 * UNIT);
            hog.handle
                .get()
                .unwrap()
                .charge_forced(150 * UNIT, Kind::Tier2); // over budget, unevictable
            let barrier = std::sync::Barrier::new(65);
            let results: Vec<Admission> = std::thread::scope(|scope| {
                let threads: Vec<_> = (0..65)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            reader.load(UNIT)
                        })
                    })
                    .collect();
                threads.into_iter().map(|t| t.join().unwrap()).collect()
            });
            let over = results
                .iter()
                .filter(|r| **r == Admission::GrantedOverBudget)
                .count();
            let refused = results
                .iter()
                .filter(|r| **r == Admission::Refused(Refusal::PoolFull))
                .count();
            assert_eq!((over, refused), (64, 1), "round {round}");
            assert_eq!(reader.handle.get().unwrap().tier1(), 64 * UNIT);
        }
    }

    #[test]
    fn concurrent_evictions_share_a_victims_excess_and_never_take_it_below_its_floor() {
        // A-570(c): a victim with 30 MiB of excess over its floor and 16 admissions of 20 MiB
        // at once: each is reserved a part of the excess; the sum never passes it.
        for round in 0..20 {
            let pool = pool(100 * MIB);
            let x = org(&pool, 50 * MIB, 100 * MIB);
            let victim = db(&x, 50 * MIB, 100 * MIB);
            victim.delay.store(3000, Ordering::Release);
            assert_eq!(victim.load(80 * MIB), Admission::Granted);
            let others: Vec<(OrgHandle, Arc<Mock>)> = (0..16)
                .map(|_| {
                    let o = org(&pool, 0, 100 * MIB);
                    let d = db(&o, 0, 100 * MIB);
                    (o, d)
                })
                .collect();
            let filler = org(&pool, 0, 100 * MIB);
            let fill = db(&filler, 0, 100 * MIB);
            assert_eq!(fill.load(20 * MIB), Admission::Granted); // the pool is full
            let barrier = std::sync::Barrier::new(16);
            std::thread::scope(|scope| {
                for (_, d) in &others {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        d.load(20 * MIB);
                    });
                }
            });
            assert!(
                victim.handle.get().unwrap().tier1() >= 50 * MIB,
                "round {round}: the victim was taken below its floor: {}",
                victim.handle.get().unwrap().tier1() / MIB
            );
            assert!(pool.used() <= pool.budget(), "round {round}");
        }
    }

    #[test]
    fn concurrent_evictions_never_take_a_database_below_its_own_floor_while_its_organization_has_excess(
    ) {
        // The Database's own floor, where the organization's excess is larger than the
        // Database's: 16 admissions of 15 MiB at once against a victim with 20 MiB of excess.
        for round in 0..20 {
            let pool = pool(200 * MIB);
            let x = org(&pool, 50 * MIB, 200 * MIB);
            let victim = db(&x, 10 * MIB, 200 * MIB);
            let big = db(&x, 40 * MIB, 200 * MIB); // 80 MiB of private bytes: not a victim
            victim.delay.store(3000, Ordering::Release);
            assert_eq!(victim.load(30 * MIB), Admission::Granted);
            big.handle
                .get()
                .unwrap()
                .charge_forced(80 * MIB, Kind::Tier2);
            let filler = org(&pool, 0, 200 * MIB);
            let fill = db(&filler, 0, 200 * MIB);
            assert_eq!(fill.load(90 * MIB), Admission::Granted); // the pool is full
            let others: Vec<(OrgHandle, Arc<Mock>)> = (0..16)
                .map(|_| {
                    let o = org(&pool, 0, 200 * MIB);
                    let d = db(&o, 0, 200 * MIB);
                    (o, d)
                })
                .collect();
            fill.pinned.store(true, Ordering::Release); // only the victim can give
            let barrier = std::sync::Barrier::new(16);
            std::thread::scope(|scope| {
                for (_, d) in &others {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        d.load(15 * MIB);
                    });
                }
            });
            assert!(
                victim.handle.get().unwrap().tier1() >= 10 * MIB,
                "round {round}: the victim was taken below its own floor: {}",
                victim.handle.get().unwrap().tier1() / MIB
            );
        }
    }

    #[test]
    fn a_database_dropping_while_its_ledger_releases_leaves_the_books_exact() {
        // A-572(1): the handle and a ledger take the same bytes out of their tier at once.
        for round in 0..400 {
            let pool = pool(100 * MIB);
            let a = org(&pool, 0, 100 * MIB);
            let sibling = db(&a, 0, 100 * MIB);
            sibling
                .handle
                .get()
                .unwrap()
                .charge_forced(20 * MIB, Kind::Tier2);
            let d = db(&a, 0, 100 * MIB);
            let handle = d.handle.get().unwrap();
            let mut ledger = handle.tier2_ledger();
            assert_eq!(handle.admit(10 * MIB, Kind::Tier2), Admission::Granted);
            ledger.note_charged(10 * MIB);
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    drop(ledger);
                });
                scope.spawn(move || {
                    barrier.wait();
                    drop(d);
                });
            });
            assert_eq!(pool.used(), 20 * MIB, "round {round}");
            assert_eq!(a.used(), 20 * MIB, "round {round}");
            assert_eq!(
                pool.private.load(Ordering::Acquire),
                20 * MIB,
                "round {round}: the private counter drifted"
            );
        }
    }

    #[test]
    fn a_member_that_panics_while_evicting_leaks_no_claim_and_no_reservation() {
        // A-572(3): the claim and the eviction reservation are guards.
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let b = org(&pool, 0, 10 * MIB);
        let victim = db(&a, 0, 100 * MIB);
        assert_eq!(victim.load(100 * MIB), Admission::Granted);
        victim.panics.store(true, Ordering::Release);
        let asker = db(&b, 0, 10 * MIB); // its cap equals one request: a leaked claim refuses
        let outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| asker.load(10 * MIB)));
        assert!(outcome.is_err(), "the member's panic propagates");
        assert_eq!(asker.handle.get().unwrap().used(), 0);
        victim.panics.store(false, Ordering::Release);
        assert_eq!(
            asker.load(10 * MIB),
            Admission::Granted,
            "nothing stayed claimed against the cap and nothing stayed reserved on the victim"
        );
        assert_eq!(victim.handle.get().unwrap().tier1(), 90 * MIB);
    }

    #[test]
    fn a_database_in_an_organization_at_its_cap_rebalances_from_its_siblings() {
        // A-571(1)
        let pool = pool(100 * MIB);
        let x = org(&pool, 10 * MIB, 20 * MIB);
        let x1 = db(&x, 5 * MIB, 20 * MIB);
        let x2 = db(&x, 2 * MIB, 20 * MIB);
        assert_eq!(x1.load(20 * MIB), Admission::Granted); // the organization is at its cap
        assert_eq!(
            x2.load(4 * MIB),
            Admission::Granted,
            "beyond its floor: from its sibling"
        );
        assert_eq!(x1.handle.get().unwrap().tier1(), 16 * MIB);
        assert_eq!(x2.handle.get().unwrap().tier1(), 4 * MIB);
        assert_eq!(x.used(), 20 * MIB);
    }

    #[test]
    fn a_database_within_its_floor_passes_its_organizations_cap_when_siblings_cannot_give() {
        // A-571(1), the pinned half: the sibling's bytes are private, so only the guarantee
        // can serve x2.
        let pool = pool(100 * MIB);
        let x = org(&pool, 10 * MIB, 20 * MIB);
        let x1 = db(&x, 5 * MIB, 20 * MIB);
        let x2 = db(&x, 2 * MIB, 20 * MIB);
        assert_eq!(
            x1.handle.get().unwrap().admit(20 * MIB, Kind::Tier2),
            Admission::Granted
        );
        assert_eq!(
            x2.load(2 * MIB),
            Admission::Granted,
            "its floor is guaranteed"
        );
        assert_eq!(
            x.used(),
            22 * MIB,
            "the cap gave way to the floor, by no more"
        );
        assert_eq!(
            x2.load(1),
            Admission::Refused(Refusal::AtCap),
            "beyond the floor it does not"
        );
    }

    #[test]
    fn an_organization_stays_in_the_tree_until_its_last_database_is_gone() {
        // A-573
        let pool = pool(100 * MIB);
        let a = org(&pool, 60 * MIB, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let hold = db(&a, 0, 100 * MIB);
        assert_eq!(hold.load(100 * MIB), Admission::Granted);
        drop(a); // the handle goes, the Database stays
        assert_eq!(
            pool.register_org(OrgConfig {
                floor: 50 * MIB,
                cap: 100 * MIB,
                weight: 1
            })
            .err(),
            Some(PoolError::FloorsExceedPool),
            "its floor is still reserved while its Database lives"
        );
        let asker = db(&b, 0, 100 * MIB);
        assert_eq!(
            asker.load(10 * MIB),
            Admission::Granted,
            "its pages are still lent out"
        );
        assert_eq!(hold.handle.get().unwrap().tier1(), 90 * MIB);
        drop(hold);
        assert!(
            pool.register_org(OrgConfig {
                floor: 50 * MIB,
                cap: 100 * MIB,
                weight: 1
            })
            .is_ok(),
            "gone with its last Database"
        );
    }

    #[test]
    fn huge_requests_neither_overflow_nor_thrash_the_pool() {
        // A-574(2)
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, u64::MAX);
        let b = org(&pool, 0, u64::MAX);
        let victim = db(&a, 0, u64::MAX);
        assert_eq!(victim.load(100 * MIB), Admission::Granted);
        let asker = db(&b, 0, u64::MAX);
        let h = asker.handle.get().unwrap();
        assert_eq!(
            h.admit(u64::MAX, Kind::Tier1),
            Admission::Refused(Refusal::PoolFull)
        );
        assert_eq!(
            h.admit(101 * MIB, Kind::Tier1),
            Admission::Refused(Refusal::PoolFull)
        );
        assert_eq!(
            victim.handle.get().unwrap().tier1(),
            100 * MIB,
            "nobody was evicted for it"
        );
        assert_eq!(
            pool.register_org(OrgConfig {
                floor: u64::MAX,
                cap: u64::MAX,
                weight: 1
            })
            .err(),
            Some(PoolError::FloorsExceedPool)
        );
        let mut ledger = h.tier2_ledger();
        ledger.note_charged(u64::MAX);
        ledger.note_charged(u64::MAX);
        assert_eq!(ledger.charged(), u64::MAX);
        ledger.release(u64::MAX);
    }

    #[test]
    fn a_stale_view_of_the_room_cannot_reserve_bytes_a_finished_eviction_already_took() {
        // A-575 (the ABA): thread 1 sized its claim from `free() == 20` and was suspended before
        // it added it; meanwhile another reservation took the 20, evicted them (the room fell to
        // zero), and ended (the counter is back at 0). Thread 1 must not then evict from below the
        // floor. `free` simulates that interleaving on its first call.
        let counter = AtomicU64::new(0);
        let room = AtomicU64::new(20);
        let first = std::cell::Cell::new(true);
        let taken = Reservation::reserve(
            &counter,
            20,
            || {
                let stale = room.load(Ordering::Acquire);
                if first.replace(false) {
                    counter.fetch_add(20, Ordering::AcqRel); // the other reservation
                    room.store(0, Ordering::Release); // its eviction finished: nothing is left
                    counter.fetch_sub(20, Ordering::AcqRel); // and it ended
                }
                stale
            },
            || room.load(Ordering::Acquire),
        );
        assert_eq!(taken, None, "the room was gone: nothing may be reserved");
        assert_eq!(
            counter.load(Ordering::Acquire),
            0,
            "and nothing stays reserved"
        );
    }

    #[test]
    fn reservations_share_the_room_between_them_and_hand_back_the_excess() {
        let counter = AtomicU64::new(5);
        // The room is 10 in all, 5 of it reserved already; a stale view says 20 are free.
        let taken = Reservation::reserve(&counter, 20, || 20, || 10);
        assert_eq!(taken, Some(5));
        assert_eq!(counter.load(Ordering::Acquire), 10);
        assert_eq!(Reservation::reserve(&counter, 1, || 1, || 10), None);
        assert_eq!(counter.load(Ordering::Acquire), 10);
        // An exact reservation takes all of what it wants or nothing.
        let counter = AtomicU64::new(0);
        assert!(!Reservation::reserve_exact(&counter, 30, || 30, || 20));
        assert_eq!(
            counter.load(Ordering::Acquire),
            0,
            "the partial was handed back"
        );
        assert!(Reservation::reserve_exact(&counter, 20, || 20, || 20));
        assert_eq!(counter.load(Ordering::Acquire), 20);
    }

    #[test]
    fn a_guaranteed_request_takes_back_from_its_siblings_before_it_passes_the_organization_cap() {
        // A-576: an organization with floor = cap = 20 MiB and ten Databases of floor 2 MiB.
        let pool = pool(200 * MIB);
        let x = org(&pool, 20 * MIB, 20 * MIB);
        let dbs: Vec<Arc<Mock>> = (0..10).map(|_| db(&x, 2 * MIB, 20 * MIB)).collect();
        assert_eq!(dbs[0].load(20 * MIB), Admission::Granted); // the organization is at its cap
        for d in &dbs[1..] {
            assert_eq!(d.load(2 * MIB), Admission::Granted, "its own floor");
        }
        assert_eq!(
            x.used(),
            20 * MIB,
            "the first Database gave back what the others' floors took"
        );
        assert_eq!(dbs[0].handle.get().unwrap().tier1(), 2 * MIB);
        for d in &dbs[1..] {
            assert_eq!(d.handle.get().unwrap().tier1(), 2 * MIB);
        }
    }

    #[test]
    fn floors_that_overflow_a_u64_are_refused() {
        let pool = CachePool::new(PoolConfig {
            budget: u64::MAX,
            spill_high_water: u64::MAX,
            idle_epochs: 2,
            writer_min_bytes: 0,
        });
        let a = pool
            .register_org(OrgConfig {
                floor: u64::MAX,
                cap: u64::MAX,
                weight: 1,
            })
            .unwrap();
        assert_eq!(
            pool.register_org(OrgConfig {
                floor: 1,
                cap: 1,
                weight: 1
            })
            .err(),
            Some(PoolError::FloorsExceedPool),
            "u64::MAX + 1 is not below u64::MAX"
        );
        let _first = db(&a, u64::MAX, u64::MAX);
        let member: Weak<dyn PoolMember> = Weak::<Mock>::new() as Weak<dyn PoolMember>;
        assert_eq!(
            a.register_db(
                DbConfig {
                    floor: 1,
                    cap: 1,
                    readers_floor: 0
                },
                member
            )
            .err(),
            Some(PoolError::FloorsExceedOrganization)
        );
    }

    fn org_cfg(floor: u64, cap: u64) -> OrgConfig {
        OrgConfig {
            floor,
            cap,
            weight: 1,
        }
    }

    fn db_cfg(floor: u64, cap: u64) -> DbConfig {
        DbConfig {
            floor,
            cap,
            readers_floor: floor / 2,
        }
    }

    #[test]
    fn an_organization_floor_follows_the_brains_that_open_and_close() {
        // WorkReef's rule: raise the organization floor before opening a brain, lower it after
        // closing one; a refusal is by name and changes nothing.
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let first = db(&a, 10 * MIB, 100 * MIB);
        let member: Weak<dyn PoolMember> = Weak::<Mock>::new() as Weak<dyn PoolMember>;
        assert_eq!(
            a.register_db(db_cfg(5 * MIB, 50 * MIB), member.clone())
                .err(),
            Some(PoolError::FloorsExceedOrganization)
        );
        a.set_limits(org_cfg(15 * MIB, 100 * MIB)).unwrap();
        assert_eq!(a.limits().floor, 15 * MIB);
        let second = a.register_db(db_cfg(5 * MIB, 50 * MIB), member).unwrap();
        // Lowering below its open Databases' floors is refused, whole.
        assert_eq!(
            a.set_limits(org_cfg(10 * MIB, 90 * MIB)),
            Err(PoolError::FloorsExceedOrganization)
        );
        assert_eq!(a.limits().floor, 15 * MIB, "the old floor stands");
        assert_eq!(a.limits().cap, 100 * MIB, "and the old cap with it");
        drop(second);
        a.set_limits(org_cfg(10 * MIB, 90 * MIB)).unwrap();
        assert_eq!(a.limits().cap, 90 * MIB);
        drop(first);
    }

    #[test]
    fn an_organization_floor_cannot_be_raised_past_the_pool_and_lowering_frees_room_for_others() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 60 * MIB, 100 * MIB);
        let b = org(&pool, 30 * MIB, 100 * MIB);
        assert_eq!(
            a.set_limits(org_cfg(80 * MIB, 100 * MIB)),
            Err(PoolError::FloorsExceedPool)
        );
        assert_eq!(a.limits().floor, 60 * MIB);
        assert_eq!(
            a.set_limits(org_cfg(10 * MIB, 5 * MIB)),
            Err(PoolError::BadConfig)
        );
        assert_eq!(
            a.set_limits(OrgConfig {
                floor: 1,
                cap: 2,
                weight: 0
            }),
            Err(PoolError::BadConfig)
        );
        assert_eq!(
            pool.register_org(org_cfg(20 * MIB, 50 * MIB)).err(),
            Some(PoolError::FloorsExceedPool)
        );
        a.set_limits(org_cfg(40 * MIB, 100 * MIB)).unwrap();
        let c = pool.register_org(org_cfg(20 * MIB, 50 * MIB)).unwrap();
        // u64 overflow is a refusal, not a wrap.
        assert_eq!(
            b.set_limits(org_cfg(u64::MAX, u64::MAX)),
            Err(PoolError::FloorsExceedPool)
        );
        drop(c);
    }

    #[test]
    fn a_database_floor_grows_within_its_organization_and_the_guarantee_follows() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 30 * MIB, 100 * MIB);
        let other = org(&pool, 0, 200 * MIB);
        let one = db(&a, 5 * MIB, 100 * MIB);
        let two = db(&a, 5 * MIB, 100 * MIB);
        let hog = db(&other, 0, 200 * MIB);
        hog.handle
            .get()
            .unwrap()
            .charge_forced(150 * MIB, Kind::Tier2); // the pool is over budget
        let h = one.handle.get().unwrap();
        assert_eq!(one.load(5 * MIB), Admission::GrantedOverBudget);
        assert_eq!(
            one.load(1),
            Admission::Refused(Refusal::PoolFull),
            "beyond its floor, nothing"
        );
        // Past what the organization can hold beside its sibling: refused, nothing changed.
        assert_eq!(
            h.set_limits(db_cfg(30 * MIB, 100 * MIB)),
            Err(PoolError::FloorsExceedOrganization)
        );
        assert_eq!(h.limits().floor, 5 * MIB);
        assert_eq!(one.load(1), Admission::Refused(Refusal::PoolFull));
        // Within it: from then on the larger floor is guaranteed.
        h.set_limits(db_cfg(25 * MIB, 100 * MIB)).unwrap();
        assert_eq!(one.load(20 * MIB), Admission::GrantedOverBudget);
        assert_eq!(h.tier1(), 25 * MIB);
        assert_eq!(
            h.set_limits(DbConfig {
                floor: 9,
                cap: 5,
                readers_floor: 1
            }),
            Err(PoolError::BadConfig)
        );
        assert_eq!(
            h.set_limits(DbConfig {
                floor: 5,
                cap: 9,
                readers_floor: 6
            }),
            Err(PoolError::BadConfig)
        );
        drop(two);
    }

    #[test]
    fn lowering_a_floor_ends_the_guarantee_at_once() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 20 * MIB, 100 * MIB);
        let b = org(&pool, 0, 100 * MIB);
        let held = db(&a, 20 * MIB, 100 * MIB);
        let asker = db(&b, 0, 100 * MIB);
        assert_eq!(held.load(100 * MIB), Admission::Granted);
        assert_eq!(asker.load(10 * MIB), Admission::Granted); // from its excess over 20 MiB
        assert_eq!(held.handle.get().unwrap().tier1(), 90 * MIB);
        held.handle
            .get()
            .unwrap()
            .set_limits(db_cfg(0, 100 * MIB))
            .unwrap();
        a.set_limits(org_cfg(0, 100 * MIB)).unwrap();
        assert_eq!(
            asker.load(80 * MIB),
            Admission::Granted,
            "nothing is guaranteed to it now"
        );
        assert_eq!(held.handle.get().unwrap().tier1(), 10 * MIB);
    }

    #[test]
    fn lowering_a_database_cap_evicts_what_it_can_before_returning_and_the_rest_drains() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 0, 100 * MIB);
        let d = db(&a, 0, 100 * MIB);
        let h = d.handle.get().unwrap();
        assert_eq!(d.load(40 * MIB), Admission::Granted); // clean shared pages
        assert_eq!(h.admit(30 * MIB, Kind::Tier2), Admission::Granted); // a writer's private bytes
        h.set_limits(db_cfg(0, 50 * MIB)).unwrap();
        assert_eq!(
            h.tier1(),
            20 * MIB,
            "evicted down to the new cap before it returned"
        );
        assert_eq!(h.tier2(), 30 * MIB, "private bytes are not touched");
        assert_eq!(pool.used(), 50 * MIB);
        // Lower again, below what private bytes alone hold: it evicts all it can and no more.
        h.set_limits(db_cfg(0, 10 * MIB)).unwrap();
        assert_eq!(h.tier1(), 0);
        assert_eq!(h.tier2(), 30 * MIB);
        assert!(h.should_spill(), "the writer is told to spill");
        assert_eq!(
            h.admit(MIB, Kind::Tier2),
            Admission::Refused(Refusal::AtCap)
        );
        assert_eq!(d.load(MIB), Admission::Refused(Refusal::AtCap));
        // The writer spills: the limit is met again, and admissions resume.
        h.release(25 * MIB, Kind::Tier2);
        assert!(!h.should_spill());
        assert_eq!(d.load(MIB), Admission::Granted);
    }

    #[test]
    fn lowering_an_organization_cap_evicts_from_its_databases_above_their_floors_only() {
        let pool = pool(200 * MIB);
        let x = org(&pool, 20 * MIB, 100 * MIB);
        let y = org(&pool, 0, 100 * MIB);
        let x1 = db(&x, 10 * MIB, 100 * MIB);
        let x2 = db(&x, 10 * MIB, 100 * MIB);
        let y1 = db(&y, 0, 100 * MIB);
        assert_eq!(x1.load(40 * MIB), Admission::Granted);
        assert_eq!(x2.load(30 * MIB), Admission::Granted);
        assert_eq!(y1.load(60 * MIB), Admission::Granted);
        x.set_limits(org_cfg(20 * MIB, 40 * MIB)).unwrap();
        assert_eq!(x.used(), 40 * MIB, "shed down to the new cap");
        assert!(x1.handle.get().unwrap().tier1() >= 10 * MIB);
        assert!(x2.handle.get().unwrap().tier1() >= 10 * MIB);
        assert_eq!(
            y1.handle.get().unwrap().tier1(),
            60 * MIB,
            "another organization is untouched"
        );
        // Below what its Databases' floors allow it to shed: it stops at the floors.
        x.set_limits(org_cfg(20 * MIB, 20 * MIB)).unwrap();
        assert_eq!(x.used(), 20 * MIB);
        assert_eq!(x1.handle.get().unwrap().tier1(), 10 * MIB);
        assert_eq!(x2.handle.get().unwrap().tier1(), 10 * MIB);
    }

    #[test]
    fn changing_limits_while_admissions_run_keeps_the_books_exact() {
        let pool = pool(64 * MIB);
        let a = org(&pool, 8 * MIB, 64 * MIB);
        let b = org(&pool, 8 * MIB, 64 * MIB);
        let dbs: Vec<Arc<Mock>> = vec![
            db(&a, 4 * MIB, 64 * MIB),
            db(&a, 4 * MIB, 64 * MIB),
            db(&b, 8 * MIB, 64 * MIB),
        ];
        let stop = crate::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            for t in 0..4u64 {
                let (dbs, stop) = (&dbs, &stop);
                scope.spawn(move || {
                    let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(t + 1);
                    while !stop.load(Ordering::Acquire) {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let d = &dbs[(x % 3) as usize];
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
            for round in 0..300u64 {
                let cap = if round % 2 == 0 { 64 * MIB } else { 12 * MIB };
                let _ = dbs[0]
                    .handle
                    .get()
                    .unwrap()
                    .set_limits(db_cfg(4 * MIB, cap));
                let _ = a.set_limits(org_cfg(
                    8 * MIB,
                    if round % 3 == 0 { 20 * MIB } else { 64 * MIB },
                ));
                let _ = b.set_limits(org_cfg(8 * MIB + (round % 4) * MIB, 64 * MIB));
            }
            stop.store(true, Ordering::Release);
        });
        let sum: u64 = dbs.iter().map(|d| d.handle.get().unwrap().used()).sum();
        assert_eq!(sum, pool.used(), "the books balance");
        assert_eq!(a.used() + b.used(), pool.used());
        drop(dbs);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn an_organization_weight_set_later_decides_who_lends_first() {
        // Equal excess: the organization registered first would lend (a tie). With a larger
        // weight it lends less, so the other one does.
        let pool = pool(200 * MIB);
        let b = org(&pool, 0, 200 * MIB);
        let a = org(&pool, 0, 200 * MIB);
        let c = org(&pool, 0, 200 * MIB);
        let in_b = db(&b, 0, 200 * MIB);
        let in_a = db(&a, 0, 200 * MIB);
        let asker = db(&c, 0, 200 * MIB);
        assert_eq!(in_b.load(50 * MIB), Admission::Granted);
        assert_eq!(in_a.load(50 * MIB), Admission::Granted);
        assert_eq!(asker.load(100 * MIB), Admission::Granted); // the pool is full
        b.set_limits(OrgConfig {
            floor: 0,
            cap: 200 * MIB,
            weight: 4,
        })
        .unwrap();
        assert_eq!(b.limits().weight, 4);
        assert_eq!(asker.load(10 * MIB), Admission::Granted);
        assert_eq!(
            in_a.handle.get().unwrap().tier1(),
            40 * MIB,
            "the lighter organization lent"
        );
        assert_eq!(in_b.handle.get().unwrap().tier1(), 50 * MIB);
    }

    #[test]
    fn a_readers_floor_changed_later_protects_the_readers_from_their_own_writer() {
        let pool = pool(100 * MIB);
        let a = org(&pool, 10 * MIB, 100 * MIB);
        let d = db(&a, 10 * MIB, 30 * MIB); // readers floor 5 MiB
        assert_eq!(d.load(30 * MIB), Admission::Granted);
        let h = d.handle.get().unwrap();
        h.set_limits(DbConfig {
            floor: 10 * MIB,
            cap: 30 * MIB,
            readers_floor: 10 * MIB,
        })
        .unwrap();
        assert_eq!(h.limits().readers_floor, 10 * MIB);
        assert_eq!(
            h.admit(25 * MIB, Kind::Tier2),
            Admission::Refused(Refusal::AtCap),
            "25 MiB would take the readers' new 10 MiB"
        );
        assert_eq!(h.tier1(), 30 * MIB, "nothing was evicted for a refusal");
        h.set_limits(DbConfig {
            floor: 10 * MIB,
            cap: 30 * MIB,
            readers_floor: 0,
        })
        .unwrap();
        assert_eq!(h.admit(25 * MIB, Kind::Tier2), Admission::Granted);
        assert_eq!(h.tier1(), 5 * MIB);
    }

    #[test]
    fn a_sibling_that_panics_during_a_guaranteed_requests_rebalancing_leaves_nothing_claimed() {
        // A-587: the guaranteed request raised its Database's claim, then searched its
        // organization for room, and a member panicked in that search.
        let pool = pool(100 * MIB);
        let x = org(&pool, 10 * MIB, 20 * MIB);
        let hog = org(&pool, 0, 300 * MIB);
        let x1 = db(&x, 5 * MIB, 20 * MIB);
        let x2 = db(&x, 2 * MIB, 20 * MIB);
        let big = db(&hog, 0, 300 * MIB);
        assert_eq!(x1.load(20 * MIB), Admission::Granted); // the organization is at its cap
        big.handle
            .get()
            .unwrap()
            .charge_forced(150 * MIB, Kind::Tier2); // the pool is over budget
        x1.panics.store(true, Ordering::Release);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| x2.load(2 * MIB)));
        assert!(outcome.is_err(), "the sibling's panic propagates");
        x1.panics.store(false, Ordering::Release);
        assert_eq!(x2.handle.get().unwrap().used(), 0);
        // Only the guarantee can serve it now (the pool is over budget): a leaked claim would
        // have used up the Database's 2 MiB floor.
        assert_eq!(x2.load(2 * MIB), Admission::GrantedOverBudget);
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
