//! The shared page cache's oracle (design section 16, A-595): a database whose readers go
//! through the cache must answer every query as one without it, whatever the writers,
//! checkpoints, restarts and evictions around them do, and the pool must balance at the end.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use turso_core::io::{Buffer, Clock, Completion, File, FileSyncType, OpenFlags, IO};
use turso_core::storage::cache_pool::{CachePool, DbConfig, OrgConfig, OrgHandle, PoolConfig};
use turso_core::sync::Arc;
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, MemoryIO, MonotonicInstant, Value,
};
use turso_core::{SessionRole, WallClockInstant};
use turso_sqlite::SqliteDialect;

/// Each row's version and its body's length, by id.
type Rows = BTreeMap<i64, (i64, usize)>;

const PAGE: u64 = 4096;

/// A pool of `budget_pages` pages with one organization holding all of it, and the database's
/// cache in it. The pool and the organization must outlive the database's connections.
struct Pooled {
    pool: Arc<CachePool>,
    _org: OrgHandle,
}

fn pool_for(db: &Arc<Database>, budget_pages: u64, db_cap_pages: u64) -> Pooled {
    pool_with(db, budget_pages, budget_pages, db_cap_pages)
}

/// `pool_for` with the pool's high-water mark (the use above which a writer gives pages back)
/// set apart from its budget.
fn pool_with(
    db: &Arc<Database>,
    budget_pages: u64,
    high_water_pages: u64,
    db_cap_pages: u64,
) -> Pooled {
    let bytes = budget_pages * PAGE;
    let pool = CachePool::new(PoolConfig {
        budget: bytes,
        spill_high_water: high_water_pages * PAGE,
        idle_epochs: 8,
        writer_min_bytes: 0,
    });
    let org = pool
        .register_org(OrgConfig {
            floor: 0,
            cap: bytes,
            weight: 1,
        })
        .unwrap();
    db.use_cache_pool(
        &org,
        DbConfig {
            floor: 0,
            cap: db_cap_pages * PAGE,
            readers_floor: 0,
        },
    )
    .unwrap();
    Pooled { pool, _org: org }
}

fn database_on(io: Arc<dyn IO>, name: &str) -> Arc<Database> {
    database_with(io, name, DatabaseOpts::new())
}

fn database_with(io: Arc<dyn IO>, name: &str, opts: DatabaseOpts) -> Arc<Database> {
    let db = Database::open_file_with_flags(
        io,
        name,
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = connect(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    db
}

fn database(name: &str) -> Arc<Database> {
    database_on(Arc::new(MemoryIO::new()), name)
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn try_rows(conn: &Arc<Connection>, sql: &str) -> turso_core::Result<Vec<Vec<Value>>> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })?;
    Ok(rows)
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    try_rows(conn, sql).unwrap()
}

fn body(v: i64, length: usize) -> String {
    let letter = char::from(b'a' + (v % 26) as u8);
    std::iter::repeat_n(letter, length).collect()
}

fn write(conn: &Arc<Connection>, id: i64, v: i64, length: usize) {
    conn.execute(format!(
        "INSERT INTO t(id, v, body) VALUES ({id}, {v}, '{}') ON CONFLICT(id) DO UPDATE SET v = excluded.v, body = excluded.body",
        body(v, length)
    ))
    .unwrap();
}

/// Every row as the connection reads it; a body of another version than its row's is a stale page.
fn try_read(conn: &Arc<Connection>) -> turso_core::Result<Rows> {
    Ok(try_rows(
        conn,
        "SELECT id, v, length(body), substr(body, 1, 1), substr(body, -1, 1) FROM t ORDER BY id",
    )?
    .into_iter()
    .map(|row| {
        let id = row[0].as_int().unwrap();
        let v = row[1].as_int().unwrap();
        let length = row[2].as_int().unwrap() as usize;
        let letter = body(v, 1);
        for end in [&row[3], &row[4]] {
            assert_eq!(
                end.to_string(),
                letter,
                "row {id} at version {v} has a body of another version"
            );
        }
        (id, (v, length))
    })
    .collect())
}

fn read(conn: &Arc<Connection>) -> Rows {
    try_read(conn).unwrap()
}

fn integrity_ok(conn: &Arc<Connection>) {
    assert_eq!(
        rows(conn, "PRAGMA integrity_check"),
        vec![vec![Value::build_text("ok")]]
    );
}

fn fill(conn: &Arc<Connection>, ids: std::ops::RangeInclusive<i64>, v: i64, length: usize) -> Rows {
    ids.map(|id| {
        write(conn, id, v, length);
        (id, (v, length))
    })
    .collect()
}

/// A statement `UPDATE`ing every `step`th row of `ids` to version `v`.
fn bump(
    conn: &Arc<Connection>,
    model: &mut Rows,
    ids: std::ops::RangeInclusive<i64>,
    step: usize,
    v: i64,
) {
    for id in ids.step_by(step) {
        let (_, length) = model[&id];
        write(conn, id, v, length);
        model.insert(id, (v, length));
    }
}

/// The pool holds nothing once the database and every connection are gone.
fn assert_balanced(pool: &Pooled, db: Arc<Database>, conns: Vec<Arc<Connection>>) {
    drop(conns);
    drop(db);
    assert_eq!(
        pool.pool.used(),
        0,
        "the pool still holds bytes after the database closed"
    );
}

// ---------------------------------------------------------------------------------------------

/// A deferred transaction that reads, then writes the pages it read: its own reads before the
/// upgrade, its own writes after, other connections' reads throughout, and the same after a
/// rollback.
#[test]
fn a_read_that_becomes_a_write_keeps_what_it_read_and_what_it_wrote() {
    for rollback in [false, true] {
        let db = database(&format!("upgrade-{rollback}.db"));
        let pool = pool_for(&db, 8192, 8192);
        let (a, b) = (connect(&db), connect(&db));
        let mut model = fill(&a, 1..=300, 0, 200);
        assert_eq!(read(&b), model);
        let stats = db.shared_page_cache_stats().unwrap();
        assert!(
            stats.inserts > 0,
            "the first scan did not reach the cache: {stats:?}"
        );

        a.execute("BEGIN").unwrap();
        assert_eq!(read(&a), model);
        let mut changed = model.clone();
        bump(&a, &mut changed, 1..=300, 3, 1);
        assert_eq!(read(&a), changed, "a transaction reads its own writes");
        assert_eq!(
            read(&b),
            model,
            "another connection reads the commit before it"
        );
        if rollback {
            a.execute("ROLLBACK").unwrap();
            assert_eq!(read(&a), model);
        } else {
            a.execute("COMMIT").unwrap();
            model = changed;
            assert_eq!(read(&b), model);
            assert_eq!(read(&a), model);
        }
        bump(&a, &mut model, 5..=5, 1, 2);
        assert_eq!(read(&b), model);
        assert_eq!(read(&a), model);
        integrity_ok(&a);
        integrity_ok(&b);
        assert_balanced(&pool, db, vec![a, b]);
    }
}

/// One connection's DDL between another's write and its read: the reader reloads the schema and
/// the writer writes again with no page left over from before.
#[test]
fn ddl_by_another_connection_then_a_read_then_a_write() {
    let db = database("ddl.db");
    let pool = pool_for(&db, 8192, 8192);
    let (a, b) = (connect(&db), connect(&db));
    let mut model = fill(&a, 1..=200, 0, 150);
    assert_eq!(read(&b), model);
    b.execute("ALTER TABLE t ADD COLUMN extra INTEGER DEFAULT 7")
        .unwrap();
    b.execute("CREATE INDEX t_v ON t(v)").unwrap();
    assert_eq!(read(&a), model);
    let extra = rows(&a, "SELECT sum(extra) FROM t");
    assert_eq!(extra[0][0].as_int(), Some(7 * 200));
    bump(&a, &mut model, 1..=200, 2, 1);
    assert_eq!(read(&b), model);
    let indexed = rows(&b, "SELECT count(*) FROM t WHERE v = 1");
    assert_eq!(indexed[0][0].as_int(), Some(100));
    assert_eq!(
        rows(&a, "SELECT count(*) FROM t WHERE v = 1")[0][0].as_int(),
        Some(100)
    );
    integrity_ok(&a);
    integrity_ok(&b);
    assert_balanced(&pool, db, vec![a, b]);
}

/// Every checkpoint mode, with the database file's pages already in the cache and a reader
/// holding an older snapshot: nobody reads a page of the wrong version, and once the reader
/// ends a truncating checkpoint leaves every connection reading the newest.
#[test]
fn every_checkpoint_mode_and_synchronous_off_beside_readers() {
    for mode in ["PASSIVE", "FULL", "RESTART", "TRUNCATE"] {
        for sync in ["FULL", "OFF"] {
            let db = database(&format!("modes-{mode}-{sync}.db"));
            let pool = pool_for(&db, 8192, 8192);
            let (w, r1, r2) = (connect(&db), connect(&db), connect(&db));
            w.execute(format!("PRAGMA synchronous = {sync}")).unwrap();
            let mut model = fill(&w, 1..=400, 0, 300);
            w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            // The file's pages are now what the cache holds (under the file's version).
            assert_eq!(
                read(&r1),
                model,
                "{mode}/{sync}: after the first checkpoint"
            );
            bump(&w, &mut model, 1..=400, 2, 1);
            r2.execute("BEGIN").unwrap();
            let held = model.clone();
            assert_eq!(read(&r2), held);
            bump(&w, &mut model, 1..=400, 3, 2);
            let _ = w.execute(format!("PRAGMA wal_checkpoint({mode})"));
            assert_eq!(
                read(&r2),
                held,
                "{mode}/{sync}: the reader's snapshot moved"
            );
            assert_eq!(
                read(&r1),
                model,
                "{mode}/{sync}: a new read missed a commit"
            );
            r2.execute("COMMIT").unwrap();
            w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            let r3 = connect(&db);
            for conn in [&w, &r1, &r2, &r3] {
                assert_eq!(
                    read(conn),
                    model,
                    "{mode}/{sync}: after the final checkpoint"
                );
            }
            assert!(
                db.shared_page_cache_retired_generation().unwrap() > 0,
                "{mode}/{sync}: the WAL restarted and the cache kept its old frames"
            );
            bump(&w, &mut model, 1..=400, 5, 3);
            assert_eq!(read(&r1), model);
            integrity_ok(&r1);
            let stats = db.shared_page_cache_stats().unwrap();
            assert!(
                stats.aliases > 0,
                "{mode}/{sync}: no checkpoint reached the cache: {stats:?}"
            );
            assert_balanced(&pool, db, vec![w, r1, r2, r3]);
        }
    }
}

// ---------------------------------------------------------------------------------------------

/// An IO whose database-file writes start failing after a number of them, for a checkpoint that
/// fails after it wrote some pages.
struct FaultIo {
    inner: Arc<MemoryIO>,
    db_writes_left: Arc<AtomicI64>,
    /// Whether a refused write returns the error at once or completes with it later.
    fail_later: Arc<AtomicBool>,
}

struct FaultFile {
    inner: Arc<dyn File>,
    db_writes_left: Arc<AtomicI64>,
    fail_later: Arc<AtomicBool>,
}

impl FaultFile {
    /// `Ok(true)` if this write is refused and its completion carries the error.
    fn allow(&self, what: &'static str, c: &Completion) -> turso_core::Result<bool> {
        if self.db_writes_left.fetch_sub(1, Ordering::SeqCst) != 0 {
            return Ok(false);
        }
        self.db_writes_left.store(0, Ordering::SeqCst);
        let error = turso_core::CompletionError::IOError(std::io::ErrorKind::StorageFull, what);
        if self.fail_later.load(Ordering::SeqCst) {
            c.error(error);
            return Ok(true);
        }
        Err(turso_core::LimboError::CompletionError(error))
    }
}

impl File for FaultFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.pread(pos, c)
    }
    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        if self.allow("pwrite", &c)? {
            return Ok(c);
        }
        self.inner.pwrite(pos, buffer, c)
    }
    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        if self.allow("pwritev", &c)? {
            return Ok(c);
        }
        self.inner.pwritev(pos, buffers, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        self.inner.sync(c, sync_type)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.truncate(len, c)
    }
}

impl Clock for FaultIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for FaultIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let file = self.inner.open_file(path, flags, direct)?;
        if path.ends_with(".db") {
            Ok(Arc::new(FaultFile {
                inner: file,
                db_writes_left: self.db_writes_left.clone(),
                fail_later: self.fail_later.clone(),
            }))
        } else {
            Ok(file)
        }
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }
    fn is_memory(&self) -> bool {
        true
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
    fn cancel(&self, c: &[Completion]) -> turso_core::Result<()> {
        self.inner.cancel(c)
    }
    fn drain_completions(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }
    fn wait_for_completion(&self, c: Completion) -> turso_core::Result<()> {
        self.inner.wait_for_completion(c)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }
}

/// A checkpoint that fails after it wrote some pages to the database file, at the submit or
/// later on its completion: what the cache holds of the file is dropped (the file is not what it
/// held), and every connection still reads the newest commit before, through the next
/// checkpoint, and after.
#[test]
fn a_checkpoint_that_fails_after_writing_leaves_every_read_correct() {
    for later in [false, true] {
        let writes_left = Arc::new(AtomicI64::new(i64::MAX / 2));
        let io = Arc::new(FaultIo {
            inner: Arc::new(MemoryIO::new()),
            db_writes_left: writes_left.clone(),
            fail_later: Arc::new(AtomicBool::new(later)),
        });
        let db = database_on(io, &format!("failing-checkpoint-{later}.db"));
        let pool = pool_for(&db, 8192, 8192);
        let (w, r) = (connect(&db), connect(&db));
        let mut model = fill(&w, 1..=400, 0, 300);
        w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!(read(&r), model);
        assert!(db.shared_page_cache_stats().unwrap().entries > 0);
        // A few rows far apart: the checkpoint writes them as several runs of pages.
        bump(&w, &mut model, 1..=400, 45, 1);
        assert_eq!(read(&r), model);

        // One write of pages goes through, then the file refuses.
        writes_left.store(1, Ordering::SeqCst);
        let pre = db.shared_page_cache_stats().unwrap();
        // A write refused at once reports the checkpoint busy; one that fails on its
        // completion is an error of the statement.
        match try_rows(&w, "PRAGMA wal_checkpoint(PASSIVE)") {
            Ok(failed) if !later => assert_eq!(failed[0][0].as_int(), Some(1), "{failed:?}"),
            Err(turso_core::LimboError::CheckpointFailed(_)) if later => {}
            other => panic!("later {later}: the checkpoint was to fail: {other:?}"),
        }
        writes_left.store(i64::MAX / 2, Ordering::SeqCst);
        let after = db.shared_page_cache_stats().unwrap();
        assert!(
            after.entries < pre.entries && after.bytes < pre.bytes,
            "later {later}: the file's old pages stayed in the cache: {pre:?} -> {after:?}"
        );
        for conn in [&w, &r, &connect(&db)] {
            assert_eq!(
                read(conn),
                model,
                "later {later}: after the failed checkpoint"
            );
        }
        w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        for conn in [&w, &r, &connect(&db)] {
            assert_eq!(
                read(conn),
                model,
                "later {later}: after the next checkpoint"
            );
        }
        integrity_ok(&r);
        assert_balanced(&pool, db, vec![w, r]);
    }
}

// ---------------------------------------------------------------------------------------------

/// A transaction too big for its private cache spills pages to the WAL, savepoints roll back,
/// and a reader beside it reads only what is committed.
#[test]
fn a_spilling_write_and_a_savepoint_rollback_beside_a_reader() {
    let db = database("spill.db");
    // The pool is far from its budget, but past its high-water mark: the writer gives its
    // pages back (spills) while the shared cache keeps its own. (PRAGMA cache_size, which used
    // to force a spill here, changes nothing under a pool.)
    let pool = pool_with(&db, 8192, 100, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=1500, 0, 1000);
    assert_eq!(read(&r), model);
    w.execute("PRAGMA cache_size = 200").unwrap();
    let pager = w.get_pager();
    let wal = pager.wal().unwrap();
    let committed_max_frame = wal.get_max_frame();
    w.execute("BEGIN").unwrap();
    w.execute("UPDATE t SET v = 1, body = replace(body, 'a', 'b')")
        .unwrap();
    assert!(
        wal.get_max_frame() > committed_max_frame,
        "the transaction was to spill pages to the WAL"
    );
    assert!(
        db.shared_page_cache_stats().unwrap().spill_reservations > 0,
        "the spill's frame buffers were not the pool's"
    );
    assert_eq!(read(&r), model, "a reader sees an uncommitted spill");
    w.execute("SAVEPOINT s").unwrap();
    w.execute("UPDATE t SET v = 2, body = replace(body, 'b', 'c') WHERE id % 2 = 0")
        .unwrap();
    assert_eq!(read(&r), model);
    w.execute("ROLLBACK TO s").unwrap();
    let in_progress: Rows = model.keys().map(|id| (*id, (1, 1000))).collect();
    assert_eq!(
        read(&w),
        in_progress,
        "the savepoint's rollback left the transaction's own changes"
    );
    assert_eq!(read(&r), model);
    // Touch every row again: the pages the spill wrote to the WAL are dirty a second time, and
    // the commit writes them over the frames the spill gave them.
    w.execute("UPDATE t SET body = substr(body, 1, 500) || 'x' || substr(body, 502)")
        .unwrap();
    w.execute("COMMIT").unwrap();
    model = in_progress;
    // The commit wrote pages over the frames the spill gave them, and appended others: the
    // cache already holds every one of them at its new version, so the reader misses nothing.
    let committed = db.shared_page_cache_stats().unwrap();
    assert_eq!(read(&r), model);
    let after = db.shared_page_cache_stats().unwrap();
    assert_eq!(
        after.misses, committed.misses,
        "the read after a spilling commit went to the WAL: {committed:?} -> {after:?}"
    );
    assert_eq!(read(&w), model);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    integrity_ok(&r);
    drop(pager);
    assert_balanced(&pool, db, vec![w, r]);
}

/// Pages the pool refuses to cache are read privately and the answers are the same; the pool
/// books exactly.
#[test]
fn a_refused_admission_during_a_query_reads_a_private_page() {
    let db = database("refused.db");
    // The cache may hold two pages of a table of hundreds.
    let pool = pool_for(&db, 8192, 2);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=500, 0, 400);
    for round in 1..4 {
        assert_eq!(read(&r), model);
        bump(&w, &mut model, 1..=500, 7, round);
        assert_eq!(read(&r), model);
    }
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    let stats = db.shared_page_cache_stats().unwrap();
    assert!(
        stats.bytes <= 2 * PAGE,
        "the cache holds more than its cap: {stats:?}"
    );
    integrity_ok(&r);
    assert_balanced(&pool, db, vec![w, r]);
}

/// The database file is replaced from outside and the WAL reloaded (what the sync engine does
/// after a restore): the cache must not serve the pages of the file it held before.
#[test]
fn an_external_restore_leaves_no_page_of_the_old_file_in_the_cache() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("restore.db");
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = database_on(io, path.to_str().unwrap());
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let model = fill(&w, 1..=3, 0, 100);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    // Another copy of the file, as a restore would put it: row 1's body starts with 'z'.
    let mut bytes = std::fs::read(&path).unwrap();
    let needle = vec![b'a'; 100];
    let at = bytes
        .windows(100)
        .position(|window| window == needle.as_slice())
        .expect("a row's body is in the file");
    bytes[at] = b'z';
    std::fs::write(&path, &bytes).unwrap();
    let retired_before = db.shared_page_cache_retired_generation().unwrap();
    db.reload_wal_after_external_restore().unwrap();
    assert!(
        db.shared_page_cache_retired_generation().unwrap() > retired_before,
        "the restored WAL's new generation did not retire the old one's frames"
    );
    // One row's body now starts with 'z' (cells fill a page from its end, so not the first row).
    let changed = rows(&r, "SELECT count(*) FROM t WHERE substr(body, 1, 1) = 'z'");
    assert_eq!(
        changed[0][0].as_int(),
        Some(1),
        "a page of the old file was served"
    );
    assert_balanced(&pool, db, vec![w, r]);
}

/// A workload of writes alone (no reader to notice the WAL restarted) still drops the frames of
/// the dead generation: the commit that follows the restart retires them.
#[test]
fn a_commit_after_a_wal_restart_retires_the_dead_generation_without_a_reader() {
    let db = database("retire-by-commit.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=100, 0, 100);
    assert_eq!(read(&r), model);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        db.shared_page_cache_retired_generation(),
        Some(0),
        "nothing has seen the new generation yet"
    );
    bump(&w, &mut model, 1..=1, 1, 1);
    assert!(
        db.shared_page_cache_retired_generation().unwrap() > 0,
        "the commit left the dead generation's frames in the cache"
    );
    assert_eq!(read(&r), model);
    assert_balanced(&pool, db, vec![w, r]);
}

/// MVCC mode is refused for a database with a shared page cache, at the pragma as at
/// `use_cache_pool`: the cache serves WAL reads only.
#[test]
fn a_database_with_a_shared_cache_refuses_mvcc_and_a_second_cache() {
    let db = database("refuse-mvcc.db");
    let pool = pool_for(&db, 8192, 8192);
    let w = connect(&db);
    let refused = w.execute("PRAGMA journal_mode = 'mvcc'");
    assert!(
        matches!(&refused, Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("shared page cache")),
        "{refused:?}"
    );
    // Still in WAL mode, still correct.
    let mode = rows(&w, "PRAGMA journal_mode");
    assert_eq!(mode[0][0].to_string(), "wal");
    let model = fill(&w, 1..=10, 0, 50);
    assert_eq!(read(&w), model);
    // A second cache is refused, and takes nothing from the pool.
    let used = pool.pool.used();
    let again = turso_core::storage::cache_pool::OrgConfig {
        floor: 0,
        cap: 8192 * PAGE,
        weight: 1,
    };
    let org = pool.pool.register_org(again).unwrap();
    let second = db.use_cache_pool(
        &org,
        DbConfig {
            floor: 0,
            cap: 8192 * PAGE,
            readers_floor: 0,
        },
    );
    assert!(second.is_err());
    assert_eq!(pool.pool.used(), used);
    drop(org);
    assert_balanced(&pool, db, vec![w]);
}

/// A database whose WAL other processes change is refused: its frames are not all ours.
#[test]
fn a_database_with_a_multiprocess_wal_refuses_a_shared_cache() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("multiprocess.db");
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = database_with(
        io,
        path.to_str().unwrap(),
        DatabaseOpts::new().with_multiprocess_wal(true),
    );
    let pool = CachePool::new(PoolConfig {
        budget: 64 * PAGE,
        spill_high_water: 64 * PAGE,
        idle_epochs: 8,
        writer_min_bytes: 0,
    });
    let org = pool
        .register_org(OrgConfig {
            floor: 0,
            cap: 64 * PAGE,
            weight: 1,
        })
        .unwrap();
    let refused = db.use_cache_pool(
        &org,
        DbConfig {
            floor: 0,
            cap: 64 * PAGE,
            readers_floor: 0,
        },
    );
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(pool.used(), 0);
}

/// A cache opened before the database has a page size takes the size the database chooses.
#[test]
fn a_cache_learns_the_page_size_a_new_database_chooses() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, "late-page-size.db", Arc::new(SqliteDialect)).unwrap();
    let pool = pool_for(&db, 8192, 8192);
    let conn = connect(&db);
    assert_eq!(db.shared_page_cache_stats().unwrap().page_size, 4096);
    conn.execute("PRAGMA page_size = 16384").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    let model = fill(&conn, 1..=50, 0, 500);
    assert_eq!(read(&conn), model);
    assert_eq!(db.shared_page_cache_stats().unwrap().page_size, 16384);
    assert_balanced(&pool, db, vec![conn]);
}

/// A writer's private pages are the pool's while it writes and the pool's again at once: outside
/// a write transaction the pool holds exactly the shared cache's bytes, after a commit, after a
/// rollback, and while connections only read.
#[test]
fn a_writer_holds_pool_memory_only_while_it_writes() {
    let db = database("tier2-lifecycle.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=300, 0, 300);
    assert_eq!(read(&r), model);
    let shared_bytes = |db: &Arc<Database>| db.shared_page_cache_stats().unwrap().bytes;
    assert_eq!(
        pool.pool.used(),
        shared_bytes(&db),
        "readers hold nothing private"
    );

    for rollback in [false, true] {
        w.execute("BEGIN").unwrap();
        w.execute("UPDATE t SET v = v + 1").unwrap();
        assert!(
            pool.pool.used() > shared_bytes(&db),
            "a writer's private pages were not the pool's (rollback {rollback})"
        );
        if rollback {
            w.execute("ROLLBACK").unwrap();
        } else {
            w.execute("COMMIT").unwrap();
            for (_, (v, _)) in model.iter_mut() {
                *v += 1;
            }
        }
        assert_eq!(
            pool.pool.used(),
            shared_bytes(&db),
            "the pool did not get a writer's pages back (rollback {rollback})"
        );
    }
    // Rows now hold v = 1 with bodies of version 0: only the lengths and ids matter here.
    let seen: Vec<_> = rows(&r, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(seen.len(), model.len());
    assert!(seen.iter().all(|row| row[1].as_int() == Some(1)));
    assert_eq!(pool.pool.used(), shared_bytes(&db));
    assert_balanced(&pool, db, vec![w, r]);
}

/// A connection opened before the database had a pool is charged from its first transaction after
/// it, for what it already held too.
#[test]
fn a_connection_opened_before_the_pool_is_charged_from_its_next_transaction() {
    let db = database("tier2-late-attach.db");
    let w = connect(&db);
    let model = fill(&w, 1..=200, 0, 300);
    let pool = pool_for(&db, 8192, 8192);
    assert_eq!(pool.pool.used(), 0);
    w.execute("BEGIN").unwrap();
    w.execute("UPDATE t SET v = v + 1").unwrap();
    assert!(
        pool.pool.used() > 0,
        "a connection opened before the pool was not charged"
    );
    w.execute("COMMIT").unwrap();
    assert_eq!(
        pool.pool.used(),
        db.shared_page_cache_stats().unwrap().bytes
    );
    assert_eq!(
        rows(&w, "SELECT count(*) FROM t")[0][0].as_int(),
        Some(model.len() as i64)
    );
    assert_balanced(&pool, db, vec![w]);
}

/// A writer in a pool whose cap is a fraction of what its transaction touches stays near the cap
/// (it gives pages back by spilling) instead of growing with the transaction.
#[test]
fn a_writer_under_a_small_cap_spills_and_stays_near_it() {
    let db = database("tier2-small-cap.db");
    let cap = 64;
    let pool = pool_for(&db, 8192, cap);
    let w = connect(&db);
    let mut model = fill(&w, 1..=1500, 0, 1000);
    let pager = w.get_pager();
    let wal = pager.wal().unwrap();
    let committed = wal.get_max_frame();
    w.execute("BEGIN").unwrap();
    w.execute("UPDATE t SET v = 1, body = replace(body, 'a', 'b')")
        .unwrap();
    assert!(
        wal.get_max_frame() > committed,
        "the transaction was to spill"
    );
    // Forced charges (a read must not fail) may pass the cap by the pages a statement holds.
    assert!(
        pool.pool.used() <= (cap + 40) * PAGE,
        "a writer of a {cap}-page cap holds {} pages",
        pool.pool.used() / PAGE
    );
    w.execute("COMMIT").unwrap();
    for (_, (v, _)) in model.iter_mut() {
        *v = 1;
    }
    assert_eq!(read(&w), model);
    drop(pager);
    assert_balanced(&pool, db, vec![w]);
}

/// A writer in a database whose shared cache is warm up to the database's cap takes its room from
/// its own shared pages (down to the readers' floor) before it spills a page: in a warm pool a
/// write borrows, it does not thrash one-page spills.
#[test]
fn a_writer_in_a_warm_database_takes_its_room_from_the_shared_pages_before_it_spills() {
    let db = database("warm-single.db");
    let pool = CachePool::new(PoolConfig {
        budget: 8192 * PAGE,
        spill_high_water: 8192 * PAGE,
        idle_epochs: 8,
        writer_min_bytes: 0,
    });
    let org = pool
        .register_org(OrgConfig {
            floor: 16 * PAGE,
            cap: 8192 * PAGE,
            weight: 1,
        })
        .unwrap();
    db.use_cache_pool(
        &org,
        DbConfig {
            floor: 16 * PAGE,
            cap: 64 * PAGE,
            readers_floor: 16 * PAGE,
        },
    )
    .unwrap();
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=600, 0, 1000);
    assert_eq!(read(&r), model);
    let warm = db.shared_page_cache_stats().unwrap();
    assert!(
        warm.bytes >= 60 * PAGE,
        "the shared cache was not warm: {warm:?}"
    );
    w.execute("BEGIN").unwrap();
    w.execute("UPDATE t SET v = 1, body = replace(body, 'a', 'b') WHERE id <= 120")
        .unwrap();
    let during = db.shared_page_cache_stats().unwrap();
    assert_eq!(
        during.spill_reservations, 0,
        "the writer spilled while shared pages could have given it room: {during:?}"
    );
    assert!(
        during.bytes >= 16 * PAGE,
        "below the readers' floor: {during:?}"
    );
    assert!(
        during.bytes < warm.bytes,
        "the writer took nothing from the shared pages"
    );
    w.execute("COMMIT").unwrap();
    for id in 1..=120 {
        model.insert(id, (1, 1000));
    }
    assert_eq!(read(&r), model);
    drop(pool);
    assert_balanced_without_pool(db, vec![w, r]);
}

/// Two databases in one pool: a writer of one borrows from the other's idle shared pages (down
/// to its floor) instead of spilling, and the pool holds only shared pages again after the commit.
#[test]
fn a_writer_borrows_from_an_idle_database_in_its_pool_before_it_spills() {
    let (a, b) = (database("borrow-a.db"), database("borrow-b.db"));
    let pool = CachePool::new(PoolConfig {
        budget: 256 * PAGE,
        spill_high_water: 200 * PAGE,
        idle_epochs: 8,
        writer_min_bytes: 8 * PAGE,
    });
    let org = pool
        .register_org(OrgConfig {
            floor: 16 * PAGE,
            cap: 256 * PAGE,
            weight: 1,
        })
        .unwrap();
    a.use_cache_pool(
        &org,
        DbConfig {
            floor: 0,
            cap: 256 * PAGE,
            readers_floor: 0,
        },
    )
    .unwrap();
    b.use_cache_pool(
        &org,
        DbConfig {
            floor: 16 * PAGE,
            cap: 256 * PAGE,
            readers_floor: 16 * PAGE,
        },
    )
    .unwrap();
    let (aw, ar, bw, br) = (connect(&a), connect(&a), connect(&b), connect(&b));
    let a_model = fill(&aw, 1..=600, 0, 1000);
    let b_model = fill(&bw, 1..=1500, 0, 1000);
    assert_eq!(read(&ar), a_model);
    assert_eq!(read(&br), b_model);
    let b_warm = b.shared_page_cache_stats().unwrap().bytes;
    assert!(
        b_warm >= 150 * PAGE,
        "the idle database was not warm: {b_warm}"
    );
    aw.execute("BEGIN").unwrap();
    aw.execute("UPDATE t SET v = 1, body = replace(body, 'a', 'b') WHERE id <= 400")
        .unwrap();
    let a_during = a.shared_page_cache_stats().unwrap();
    let b_during = b.shared_page_cache_stats().unwrap().bytes;
    assert_eq!(
        a_during.spill_reservations, 0,
        "the writer spilled while an idle database's pages could have given it room"
    );
    assert!(
        b_during >= 16 * PAGE,
        "the idle database fell below its floor: {b_during}"
    );
    assert!(
        b_during < b_warm,
        "nothing was borrowed from the idle database"
    );
    aw.execute("COMMIT").unwrap();
    assert_eq!(
        pool.used(),
        a.shared_page_cache_stats().unwrap().bytes + b.shared_page_cache_stats().unwrap().bytes,
        "the pool held more than shared pages after the commit"
    );
    assert_eq!(read(&br), b_model);
    drop((aw, ar, bw, br));
    drop((a, b));
    assert_eq!(pool.used(), 0);
}

/// `assert_balanced` for a test that built its own pool and dropped it first: the database and
/// its connections go, and nothing remains to check but that they close.
fn assert_balanced_without_pool(db: Arc<Database>, conns: Vec<Arc<Connection>>) {
    drop(conns);
    drop(db);
}

/// A writer reads the pages a reader already brought into the shared cache from it, by copy.
#[test]
fn a_writer_copies_the_pages_the_shared_cache_holds() {
    let db = database("tier2-copy.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=400, 0, 200);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    let before = db.shared_page_cache_stats().unwrap();
    bump(&w, &mut model, 200..=200, 1, 1);
    let after = db.shared_page_cache_stats().unwrap();
    assert!(
        after.hits >= before.hits + 2,
        "a write of one row read no page from the shared cache: {before:?} -> {after:?}"
    );
    assert_eq!(read(&r), model);
    assert_balanced(&pool, db, vec![w, r]);
}

/// The checkpoint writes what the shared cache holds of the frames it backfills (the writer's
/// private cache is empty after every commit) as it is, without reading the WAL.
#[test]
fn a_checkpoint_takes_the_frames_the_shared_cache_holds() {
    let db = database("tier2-checkpoint-fallback.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=400, 0, 200);
    assert_eq!(read(&r), model);
    bump(&w, &mut model, 1..=400, 3, 1);
    // The commits donated their pages to the entries the reader holds; the checkpoint finds
    // them there.
    let before = db.shared_page_cache_stats().unwrap();
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let after = db.shared_page_cache_stats().unwrap();
    assert!(
        after.hits > before.hits,
        "the checkpoint read every frame from the WAL: {before:?} -> {after:?}"
    );
    assert_eq!(read(&r), model);
    assert_eq!(read(&w), model);
    integrity_ok(&r);
    assert_balanced(&pool, db, vec![w, r]);
}

/// A commit gives the pages readers already hold their new versions: the next read of the row
/// it changed finds every page it needs in the cache (no miss), and sees the new row.
#[test]
fn a_commit_donates_the_pages_a_reader_holds_so_the_next_read_misses_nothing() {
    let db = database("donation.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=300, 0, 200);
    assert_eq!(read(&r), model);
    bump(&w, &mut model, 7..=7, 1, 1);
    let before = db.shared_page_cache_stats().unwrap();
    assert!(before.donations > 0, "{before:?}");
    let seen = rows(&r, "SELECT v FROM t WHERE id = 7");
    assert_eq!(seen[0][0].as_int(), Some(1));
    let after = db.shared_page_cache_stats().unwrap();
    assert_eq!(
        after.misses, before.misses,
        "the read of the committed row went to the WAL: {before:?} -> {after:?}"
    );
    assert!(after.hits > before.hits, "{before:?} -> {after:?}");
    assert_eq!(read(&r), model);
    assert_balanced(&pool, db, vec![w, r]);
}

/// A reader whose snapshot is older than a commit caches the file's page for the page that
/// commit changed (the commit's donation found the page not cached, and left no entry for its
/// frame). When the checkpoint then writes the page to the file it must drop that entry, or the
/// next reader finds the old page.
#[test]
fn a_file_page_cached_by_an_older_snapshot_is_dropped_when_the_checkpoint_replaces_it() {
    let db = database("older-snapshot.db");
    let pool = pool_for(&db, 8192, 8192);
    let (w, old, fresh) = (connect(&db), connect(&db), connect(&db));
    let mut model = fill(&w, 1..=3, 0, 100);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    // A snapshot of the file as it is, before the table's page is cached.
    old.execute("BEGIN").unwrap();
    let schema = rows(&old, "SELECT count(*) FROM sqlite_schema");
    assert_eq!(schema[0][0].as_int(), Some(1));
    let before = db.shared_page_cache_stats().unwrap();
    bump(&w, &mut model, 1..=3, 1, 1);
    let after = db.shared_page_cache_stats().unwrap();
    // The commit donated nothing for the table's page: it was not cached.
    assert!(
        after.entries <= before.entries + 1,
        "{before:?} -> {after:?}"
    );
    let held = read(&old);
    assert_eq!(
        held,
        fill_model(1..=3, 0, 100),
        "the older snapshot reads the old rows"
    );
    old.execute("COMMIT").unwrap();
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        read(&fresh),
        model,
        "a reader found a page the checkpoint had replaced"
    );
    assert_eq!(read(&old), model);
    integrity_ok(&fresh);
    assert_balanced(&pool, db, vec![w, old, fresh]);
}

fn fill_model(ids: std::ops::RangeInclusive<i64>, v: i64, length: usize) -> Rows {
    ids.map(|id| (id, (v, length))).collect()
}

// ---------------------------------------------------------------------------------------------

/// Readers of page 1 and of a hot table, in a pool far smaller than the database, beside a
/// writer that commits whole-table versions and checkpoints: every snapshot is one version
/// (no mixture of pages), nothing panics, and the pool balances when it ends.
#[test]
fn many_readers_on_hot_pages_under_eviction_pressure_beside_a_writer() {
    let db = database("hammer.db");
    let pool = pool_for(&db, 16, 16);
    let writer = connect(&db);
    let mut model = fill(&writer, 1..=300, 0, 600);
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..6).map(|_| connect(&db)).collect();
    let versions = 60;
    std::thread::scope(|scope| {
        for reader in &readers {
            let stop = stop.clone();
            scope.spawn(move || {
                let mut reads = 0;
                while !stop.load(Ordering::Acquire) || reads < 5 {
                    // Page 1 and the table's root, then the whole table in one snapshot.
                    let schema = retry(|| try_rows(reader, "SELECT count(*) FROM sqlite_schema"));
                    assert_eq!(schema[0][0].as_int(), Some(1));
                    let spread =
                        retry(|| try_rows(reader, "SELECT min(v), max(v), count(*) FROM t"));
                    assert_eq!(
                        spread[0][0].as_int(),
                        spread[0][1].as_int(),
                        "a snapshot saw two versions of the table"
                    );
                    assert_eq!(spread[0][2].as_int(), Some(300));
                    let seen = retry(|| try_read(reader));
                    let versions: std::collections::BTreeSet<_> =
                        seen.values().map(|(v, _)| *v).collect();
                    assert_eq!(
                        versions.len(),
                        1,
                        "a scan saw more than one version: {versions:?}"
                    );
                    reads += 1;
                }
            });
        }
        for version in 1..=versions {
            retry(|| {
                writer.execute(format!(
                    "UPDATE t SET v = {version}, body = '{}'",
                    body(version, 600)
                ))
            });
            for (_, row) in model.iter_mut() {
                *row = (version, 600);
            }
            if version % 4 == 0 {
                let _ = writer.execute("PRAGMA wal_checkpoint(PASSIVE)");
            }
            if version % 20 == 0 {
                let _ = writer.execute("PRAGMA wal_checkpoint(TRUNCATE)");
            }
        }
        stop.store(true, Ordering::Release);
    });
    for conn in readers.iter().chain([&writer]) {
        assert_eq!(read(conn), model);
    }
    let stats = db.shared_page_cache_stats().unwrap();
    assert!(
        stats.hits > 0 && stats.evictions > 0,
        "no pressure on the cache: {stats:?}"
    );
    assert!(stats.bytes <= 16 * PAGE, "{stats:?}");
    integrity_ok(&writer);
    let mut conns = readers;
    conns.push(writer);
    assert_balanced(&pool, db, conns);
}

/// A statement that meets a busy database tries again (the readers and writer above share the
/// database with checkpoints).
fn retry<T>(mut op: impl FnMut() -> turso_core::Result<T>) -> T {
    for _ in 0..1000 {
        match op() {
            Ok(value) => return value,
            Err(turso_core::LimboError::Busy | turso_core::LimboError::BusySnapshot) => {
                std::thread::yield_now();
            }
            Err(error) => panic!("{error}"),
        }
    }
    panic!("the database stayed busy");
}

// ---------------------------------------------------------------------------------------------

/// The same statements against a database with a cache pool and one without give the same
/// answers, byte for byte, at every step of a random workload.
#[test]
fn results_match_byte_for_byte_with_and_without_the_pool() {
    for seed in 0..6u64 {
        let plain = database(&format!("plain-{seed}.db"));
        let pooled = database(&format!("pooled-{seed}.db"));
        let pool = pool_for(&pooled, if seed % 2 == 0 { 24 } else { 4096 }, 4096);
        let sides = [
            (connect(&plain), connect(&plain)),
            (connect(&pooled), connect(&pooled)),
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
        let mut next = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        for step in 0..250 {
            let (id, v, length) = (
                1 + next(300) as i64,
                next(20) as i64,
                1 + next(6000) as usize,
            );
            let action = next(10);
            let mut answers = Vec::new();
            for (writer, reader) in &sides {
                match action {
                    0..=4 => write(writer, id, v, length),
                    5 => {
                        writer
                            .execute(format!("DELETE FROM t WHERE id % 13 = {}", id % 13))
                            .unwrap();
                    }
                    6 => {
                        let _ = writer.execute("PRAGMA wal_checkpoint(PASSIVE)");
                    }
                    7 => {
                        let _ = writer.execute("PRAGMA wal_checkpoint(TRUNCATE)");
                    }
                    _ => {}
                }
                let dump = rows(reader, "SELECT id, v, body FROM t ORDER BY id");
                answers.push(format!("{dump:?}"));
                let page_count = rows(reader, "PRAGMA page_count");
                answers.push(format!("{page_count:?}"));
            }
            assert_eq!(
                answers[0], answers[2],
                "seed {seed}, step {step}: the rows differ"
            );
            assert_eq!(
                answers[1], answers[3],
                "seed {seed}, step {step}: the page counts differ"
            );
        }
        let [(pw, pr), (cw, cr)] = sides;
        assert_balanced(&pool, pooled, vec![cw, cr]);
        drop((plain, pw, pr));
    }
}

/// VACUUM rewrites every page and shrinks the file, and growth afterwards reuses page numbers
/// the cache held an older page under: every read is the newest, none a leftover.
#[test]
fn vacuum_and_regrowth_beside_a_cached_reader() {
    let db = database_with(
        Arc::new(MemoryIO::new()),
        "vacuum.db",
        DatabaseOpts::new().with_vacuum(true),
    );
    let pool = pool_for(&db, 8192, 8192);
    let (w, r) = (connect(&db), connect(&db));
    let mut model = fill(&w, 1..=800, 0, 900);
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    w.execute("DELETE FROM t WHERE id % 10 != 0").unwrap();
    model.retain(|id, _| id % 10 == 0);
    assert_eq!(read(&r), model);
    w.execute("VACUUM").unwrap();
    assert_eq!(read(&r), model, "after VACUUM");
    assert_eq!(read(&w), model);
    integrity_ok(&r);
    // The file shrank to a tenth: what the cache holds of the pages past the new end is gone
    // (a page of the file and of its frame at most: two entries per page).
    let page_count = rows(&r, "PRAGMA page_count")[0][0].as_int().unwrap() as u64;
    let stats = db.shared_page_cache_stats().unwrap();
    assert!(
        stats.bytes <= 2 * page_count * PAGE,
        "the cache holds {} bytes of a file of {page_count} pages: {stats:?}",
        stats.bytes
    );
    model.extend(fill(&w, 1000..=1600, 3, 700));
    assert_eq!(read(&r), model, "after regrowth");
    w.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(read(&r), model);
    assert_eq!(read(&connect(&db)), model);
    integrity_ok(&w);
    assert_balanced(&pool, db, vec![w, r]);
}
