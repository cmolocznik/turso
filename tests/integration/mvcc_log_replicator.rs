//! A log replicator receives each committed transaction's MVCC logical-log
//! frame once it is written, in log order, naming its tables; a commit it
//! refuses, or whose frame is over its limit, fails with nothing written; a connection that applies replicated
//! commits is neither asked nor replicated; a replicator that is full makes
//! the writer wait; and a checkpoint writes the database file only through the
//! replicator's cut, which is where the database reopens, its log dropped.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use turso_core::mvcc::database::{CommitYieldPoint, PublishHook, PublishPoint};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{
    Completion, DatabaseOpts, LimboError, LogReplicator, ReplicatedFrame, StepResult,
};

use crate::common::{limbo_exec_rows, TempDatabase};

/// Keeps every frame; refuses commits while `refuse` is set, takes frames of
/// at most `limit` bytes when set, holds each frame's completion while `hold`
/// is, and gives `cut` to checkpoints when set.
#[derive(Default)]
struct Recorder {
    frames: Mutex<Vec<ReplicatedFrame>>,
    refuse: AtomicBool,
    limit: Mutex<Option<usize>>,
    hold: AtomicBool,
    held: Mutex<Vec<Completion>>,
    cut: Mutex<Option<u64>>,
}

impl Recorder {
    /// The commit timestamp of the last frame received.
    fn last_commit_ts(&self) -> u64 {
        self.frames.lock().unwrap().last().unwrap().commit_ts
    }

    fn cut_at(&self, cut: Option<u64>) {
        *self.cut.lock().unwrap() = cut;
    }
}

impl LogReplicator for Recorder {
    fn takes_commits(&self) -> bool {
        !self.refuse.load(Ordering::SeqCst)
    }

    fn frame_limit(&self) -> usize {
        self.limit.lock().unwrap().unwrap_or(usize::MAX)
    }

    fn replicate(&self, frame: ReplicatedFrame) -> Completion {
        self.frames.lock().unwrap().push(frame);
        if self.hold.load(Ordering::SeqCst) {
            let waiting = Completion::new_remote_wait();
            self.held.lock().unwrap().push(waiting.clone());
            return waiting;
        }
        Completion::new_yield()
    }

    fn checkpoint_cut(&self, newest: u64) -> u64 {
        self.cut.lock().unwrap().unwrap_or(newest)
    }
}

/// What a database a log replicator replicates is opened with.
fn replicated() -> DatabaseOpts {
    DatabaseOpts::new()
        .with_mvcc(true)
        .with_experimental_mvcc_passive_checkpoint(true)
        .with_mvcc_log_dropped_on_open(true)
        .with_index_method(true)
}

/// The database at `path`, new or opened again, replicated by `recorder`.
fn open_replicated(path: &Path, recorder: &Arc<Recorder>) -> TempDatabase {
    let db = TempDatabase::builder()
        .with_db_path(path)
        .with_opts(replicated())
        .build();
    db.db.set_log_replicator(recorder.clone()).unwrap();
    db
}

/// A new database named `name`, replicated by a new recorder.
fn leader(name: &str) -> (TempDatabase, Arc<Recorder>) {
    let db = TempDatabase::builder()
        .with_db_name(name)
        .with_opts(replicated())
        .build();
    let recorder = Arc::new(Recorder::default());
    db.db.set_log_replicator(recorder.clone()).unwrap();
    (db, recorder)
}

fn logical_log(db: &TempDatabase) -> Vec<u8> {
    std::fs::read(db.path.with_extension("db-log")).unwrap()
}

/// The frames are the log's last bytes, in order; each names its own commit
/// timestamp, which no other has; and each frame's CRC chain starts where the
/// one before ended. Group commit writes concurrent transactions' frames in
/// the order they reached its queue, which need not be their timestamps'.
fn assert_frames_are_the_log(db: &TempDatabase, frames: &[ReplicatedFrame]) {
    let written: Vec<u8> = frames
        .iter()
        .flat_map(|f| f.bytes.iter().copied())
        .collect();
    let log = logical_log(db);
    assert!(
        log.len() >= written.len() + 56,
        "the frames are longer than the log"
    );
    assert!(
        log.ends_with(&written),
        "the frames are not the log's bytes as written"
    );
    let mut timestamps = std::collections::HashSet::new();
    for frame in frames {
        // A frame's header: magic (4), payload size (8), op count (4), commit timestamp (8).
        let in_header = u64::from_le_bytes(frame.bytes[16..24].try_into().unwrap());
        assert_eq!(
            frame.commit_ts, in_header,
            "a frame's commit timestamp is not its own"
        );
        assert!(
            timestamps.insert(frame.commit_ts),
            "two frames of one commit timestamp"
        );
    }
    for pair in frames.windows(2) {
        let trailer = &pair[0].bytes[pair[0].bytes.len() - 8..];
        let crc_after = u32::from_le_bytes(trailer[..4].try_into().unwrap());
        assert_eq!(
            pair[1].crc_before, crc_after,
            "a frame's CRC chain does not continue"
        );
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

#[test]
fn each_commit_s_frame_reaches_the_replicator_as_written_and_names_its_table() {
    let (db, recorder) = leader("log_replicator_frames.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    for i in 0..3 {
        conn.execute(format!("INSERT INTO things VALUES ({i}, 'thing {i}')"))
            .unwrap();
    }
    let frames = recorder.frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 4, "the table and three rows");
    assert_frames_are_the_log(&db, &frames);
    for frame in &frames[1..] {
        assert!(
            contains(&frame.bytes, b"things"),
            "a row's frame does not name its table"
        );
    }

    // A checkpoint empties the log; the next write is its first, header and
    // frame together, and the replicator still gets the frame alone.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("INSERT INTO things VALUES (3, 'after')")
        .unwrap();
    let after = recorder.frames.lock().unwrap().last().unwrap().clone();
    let log = logical_log(&db);
    assert_eq!(
        log.len(),
        56 + after.bytes.len(),
        "the log is its header and one frame"
    );
    assert_eq!(&log[56..], &after.bytes[..]);
}

#[test]
fn concurrent_commits_reach_the_replicator_in_log_order() {
    let (db, recorder) = leader("log_replicator_concurrent.db");
    db.connect_limbo()
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let db = Arc::new(db);
    let (writers, each) = (8, 25);
    let threads: Vec<_> = (0..writers)
        .map(|w| {
            let db = db.clone();
            std::thread::spawn(move || {
                let conn = db.connect_limbo();
                let mut committed = Vec::new();
                for i in 0..each {
                    conn.execute("BEGIN CONCURRENT").unwrap();
                    conn.execute(format!(
                        "INSERT INTO things VALUES ({}, 'w{w}')",
                        w * each + i
                    ))
                    .unwrap();
                    conn.execute("COMMIT").unwrap();
                    committed.push(conn.last_commit_ts().unwrap());
                }
                committed
            })
        })
        .collect();
    let mut committed: Vec<u64> = threads
        .into_iter()
        .flat_map(|thread| thread.join().unwrap())
        .collect();
    let frames = recorder.frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 1 + writers * each);
    assert_frames_are_the_log(&db, &frames);
    // Each writer's last commit timestamp is its own frame's, whichever
    // group-commit leader wrote the frame.
    let mut written: Vec<u64> = frames[1..].iter().map(|f| f.commit_ts).collect();
    committed.sort_unstable();
    written.sort_unstable();
    assert_eq!(committed, written);
}

#[test]
fn a_commit_the_replicator_refuses_fails_and_leaves_nothing() {
    let (db, recorder) = leader("log_replicator_refused.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let log_before = logical_log(&db);
    assert!(db.db.takes_commits());
    // One no replicator replicates takes every commit.
    let alone = TempDatabase::builder()
        .with_db_name("log_replicator_none.db")
        .with_opts(replicated())
        .build();
    assert!(alone.db.takes_commits());
    recorder.refuse.store(true, Ordering::SeqCst);
    // A writer may ask first.
    assert!(!db.db.takes_commits());
    let refused = conn.execute("INSERT INTO things VALUES (1, 'refused')");
    assert!(matches!(refused, Err(LimboError::ReadOnly)), "{refused:?}");
    assert_eq!(
        logical_log(&db),
        log_before,
        "a refused commit wrote to the log"
    );
    assert_eq!(recorder.frames.lock().unwrap().len(), 1);
    // A read still runs, and sees nothing of it.
    let rows = limbo_exec_rows(&conn, "SELECT count(*) FROM things");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(0)]]);

    recorder.refuse.store(false, Ordering::SeqCst);
    conn.execute("INSERT INTO things VALUES (2, 'taken')")
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT id FROM things");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(2)]]);
    assert_eq!(recorder.frames.lock().unwrap().len(), 2);
}

/// A frame's size is known within the nine bytes its end offset's varint may
/// take beyond the fewest: a frame at the limit less those goes through, one
/// past the limit is refused before it is written, and the database goes on.
#[test]
fn a_commit_whose_frame_is_over_the_replicator_s_limit_fails_and_leaves_nothing() {
    let (db, recorder) = leader("log_replicator_limit.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, body BLOB)")
        .unwrap();
    conn.execute("INSERT INTO things VALUES (1, zeroblob(1000))")
        .unwrap();
    let sized = recorder.frames.lock().unwrap().last().unwrap().bytes.len();
    *recorder.limit.lock().unwrap() = Some(sized + 9);

    conn.execute("INSERT INTO things VALUES (2, zeroblob(1000))")
        .unwrap();
    assert_eq!(recorder.frames.lock().unwrap().len(), 3);
    assert!(recorder.frames.lock().unwrap()[2].bytes.len() <= sized + 9);

    let log_before = logical_log(&db);
    for statement in [
        "INSERT INTO things VALUES (3, zeroblob(1010))",
        "BEGIN CONCURRENT",
    ] {
        let refused = conn.execute(statement);
        if statement.starts_with("BEGIN") {
            refused.unwrap();
            conn.execute("INSERT INTO things VALUES (4, zeroblob(1010))")
                .unwrap();
            let refused = conn.execute("COMMIT");
            assert!(matches!(refused, Err(LimboError::TooBig)), "{refused:?}");
        } else {
            assert!(matches!(refused, Err(LimboError::TooBig)), "{refused:?}");
        }
    }
    assert_eq!(
        logical_log(&db),
        log_before,
        "a commit over the limit wrote to the log"
    );
    assert_eq!(recorder.frames.lock().unwrap().len(), 3);
    let rows = limbo_exec_rows(&conn, "SELECT id FROM things");
    assert_eq!(
        rows,
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );

    conn.execute("INSERT INTO things VALUES (5, zeroblob(1000))")
        .unwrap();
    let frames = recorder.frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 4);
    assert_frames_are_the_log(&db, &frames);
}

/// Writers whose commits are over the limit now and then fail alone: every
/// other commit reaches the replicator, the frames still the log in order.
#[test]
fn concurrent_commits_over_the_limit_fail_alone() {
    let (db, recorder) = leader("log_replicator_limit_concurrent.db");
    db.connect_limbo()
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, body BLOB)")
        .unwrap();
    *recorder.limit.lock().unwrap() = Some(4096);
    let db = Arc::new(db);
    let (writers, each) = (6, 20);
    let threads: Vec<_> = (0..writers)
        .map(|w| {
            let db = db.clone();
            std::thread::spawn(move || {
                let conn = db.connect_limbo();
                let mut taken = Vec::new();
                for i in 0..each {
                    let id = w * each + i;
                    let size = if i % 5 == 4 { 8192 } else { 100 };
                    conn.execute("BEGIN CONCURRENT").unwrap();
                    conn.execute(format!(
                        "INSERT INTO things VALUES ({id}, zeroblob({size}))"
                    ))
                    .unwrap();
                    match conn.execute("COMMIT") {
                        Ok(()) => taken.push(id),
                        Err(LimboError::TooBig) => assert_eq!(size, 8192),
                        Err(other) => panic!("{other:?}"),
                    }
                }
                taken
            })
        })
        .collect();
    let mut taken: Vec<usize> = threads
        .into_iter()
        .flat_map(|thread| thread.join().unwrap())
        .collect();
    taken.sort_unstable();
    assert_eq!(taken.len(), writers * each * 4 / 5);
    let frames = recorder.frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 1 + taken.len());
    assert!(frames.iter().all(|frame| frame.bytes.len() <= 4096));
    assert_frames_are_the_log(&db, &frames);
    let conn = db.connect_limbo();
    let rows = limbo_exec_rows(&conn, "SELECT id FROM things ORDER BY id");
    let ids: Vec<usize> = rows
        .into_iter()
        .map(|row| match row[0] {
            rusqlite::types::Value::Integer(id) => id as usize,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(ids, taken);
}

#[test]
fn a_connection_that_applies_replicated_commits_is_neither_asked_nor_replicated() {
    let (db, recorder) = leader("log_replicator_applier.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    recorder.refuse.store(true, Ordering::SeqCst);
    let applier = db.connect_limbo();
    applier.set_applies_replicated_commits(true);
    applier
        .execute("INSERT INTO things VALUES (1, 'from the leader')")
        .unwrap();
    assert_eq!(
        recorder.frames.lock().unwrap().len(),
        1,
        "the applier's frame was replicated"
    );
    // Its row is in the log, and in the table.
    assert!(contains(&logical_log(&db), b"from the leader"));
    let rows = limbo_exec_rows(&conn, "SELECT id FROM things");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(1)]]);
    // Every other connection is still refused.
    let refused = conn.execute("INSERT INTO things VALUES (2, 'refused')");
    assert!(matches!(refused, Err(LimboError::ReadOnly)), "{refused:?}");
}

/// An `OPTIMIZE INDEX` on a connection that applies replicated commits merges, in its steps, on
/// a database that takes no commits of its own, and none of its steps reaches the replicator: a
/// follower keeps its indexes alone, the applier leaving the leader's index operations out
/// (the forge's decision 103). On any other connection the same merge is refused.
#[test]
fn an_optimize_on_a_connection_that_applies_replicated_commits_is_neither_asked_nor_replicated() {
    let (db, recorder) = leader("log_replicator_optimize.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, text TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_by_trigram ON docs USING trigram (text)")
        .unwrap();
    for i in 0..3 {
        conn.execute(format!("INSERT INTO docs VALUES ({i}, 'text number {i}')"))
            .unwrap();
    }
    conn.execute("DELETE FROM docs WHERE id = 1").unwrap();
    recorder.refuse.store(true, Ordering::SeqCst);
    let frames = recorder.frames.lock().unwrap().len();
    conn.set_index_merges_whole(true);
    let refused = conn.execute("OPTIMIZE INDEX docs_by_trigram");
    assert!(matches!(refused, Err(LimboError::ReadOnly)), "{refused:?}");

    let applier = db.connect_limbo();
    applier.set_applies_replicated_commits(true);
    applier.set_index_merges_whole(true);
    let log = logical_log(&db).len();
    let before = applier.last_commit_ts();
    applier.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    assert!(logical_log(&db).len() > log, "the merge wrote nothing");
    // Its connection reports where its steps' last commit is.
    let merged = applier.last_commit_ts();
    assert!(merged > before, "{merged:?} after {before:?}");
    assert!(merged > Some(recorder.last_commit_ts()));
    assert_eq!(
        recorder.frames.lock().unwrap().len(),
        frames,
        "a step of the merge was replicated"
    );
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE code_match(text, 'number') ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            vec![rusqlite::types::Value::Integer(0)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );
}

/// The thread's CPU time so far, in clock ticks (`USER_HZ`, 100 a second), as Linux counts it.
#[cfg(target_os = "linux")]
fn thread_cpu_ticks() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
    let after = &stat[stat.rfind(')').unwrap() + 2..];
    let fields: Vec<&str> = after.split(' ').collect();
    // `utime` and `stime`, the 14th and 15th fields of the line.
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

/// A blocking commit that waits on its replicator, a wait another thread completes, parks its
/// thread, never spinning it on the IO.
#[cfg(target_os = "linux")]
#[test]
fn a_blocking_commit_that_waits_parks_its_thread() {
    let (db, recorder) = leader("log_replicator_parks.db");
    db.connect_limbo()
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    recorder.hold.store(true, Ordering::SeqCst);
    let db = Arc::new(db);
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            let conn = db.connect_limbo();
            let began = thread_cpu_ticks();
            conn.execute("INSERT INTO things VALUES (1, 'waits')")
                .unwrap();
            thread_cpu_ticks() - began
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while recorder.held.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the frame never reached the replicator"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(1000));
    for held in recorder.held.lock().unwrap().drain(..) {
        held.complete(0);
    }
    let ticks = writer.join().unwrap();
    // A second of waiting: a spinning thread takes about 100 ticks of it.
    assert!(ticks < 30, "the waiting commit took {ticks} ticks of CPU");
}

/// A statement reset after a row of a `RETURNING` write commits the write, and a commit that waits
/// on its replicator parks the thread, never spinning it on the IO.
#[cfg(target_os = "linux")]
#[test]
fn a_reset_that_commits_a_half_read_write_parks_its_thread() {
    let (db, recorder) = leader("log_replicator_reset_parks.db");
    db.connect_limbo()
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    recorder.hold.store(true, Ordering::SeqCst);
    let db = Arc::new(db);
    let (stepped, row) = std::sync::mpsc::channel();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            let conn = db.connect_limbo();
            let mut stmt = conn
                .prepare("INSERT INTO things VALUES (1, 'waits') RETURNING id")
                .unwrap();
            assert!(matches!(stmt.step().unwrap(), turso_core::StepResult::Row));
            stepped.send(()).unwrap();
            let began = thread_cpu_ticks();
            let waiting = std::time::Instant::now();
            stmt.reset().unwrap();
            (thread_cpu_ticks() - began, waiting.elapsed())
        })
    };
    row.recv_timeout(Duration::from_secs(10)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while recorder.held.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the frame never reached the replicator"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(1000));
    for held in recorder.held.lock().unwrap().drain(..) {
        held.complete(0);
    }
    let (ticks, waited) = writer.join().unwrap();
    // The commit is not done before its replicator has the frame.
    assert!(
        waited >= Duration::from_millis(900),
        "the reset returned after {waited:?}, before its replicator took the frame"
    );
    // A second of waiting: a spinning thread takes about 100 ticks of it.
    assert!(ticks < 30, "the waiting reset took {ticks} ticks of CPU");
}

#[test]
fn a_full_replicator_makes_the_writer_wait() {
    let (db, recorder) = leader("log_replicator_full.db");
    db.connect_limbo()
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    recorder.hold.store(true, Ordering::SeqCst);
    let db = Arc::new(db);
    let (done, finished) = std::sync::mpsc::channel();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            let result = db
                .connect_limbo()
                .execute("INSERT INTO things VALUES (1, 'waits')");
            done.send(result.is_ok()).unwrap();
        })
    };
    // Its frame is with the replicator, which holds it: the commit waits.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while recorder.held.lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the frame never reached the replicator"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        finished.recv_timeout(Duration::from_millis(300)).is_err(),
        "the commit did not wait"
    );

    for held in recorder.held.lock().unwrap().drain(..) {
        held.complete(0);
    }
    assert_eq!(finished.recv_timeout(Duration::from_secs(10)), Ok(true));
    writer.join().unwrap();
}

/// A table with a `path_trie` index, whose method writes B-trees of its own:
/// every frame still names a table the object map knows, so its commits go
/// through with portable metadata on.
#[test]
fn a_path_trie_index_commits_under_a_log_replicator() {
    let (db, recorder) = leader("log_replicator_path_trie.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE files (path TEXT, seq INTEGER, size INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX files_by_path ON files USING path_trie (path, seq)")
        .unwrap();
    for (i, path) in ["a/x.rs", "a/y.rs", "b/z.rs"].iter().enumerate() {
        conn.execute(format!("INSERT INTO files VALUES ('{path}', {i}, 1)"))
            .unwrap();
    }
    conn.execute("DELETE FROM files WHERE path = 'a/x.rs'")
        .unwrap();
    let frames = recorder.frames.lock().unwrap().clone();
    assert_frames_are_the_log(&db, &frames);
    let rows = frames
        .iter()
        .filter(|f| contains(&f.bytes, b"files"))
        .count();
    assert!(rows >= 4, "the rows' frames do not name their table");
}

fn rows(conn: &Arc<turso_core::Connection>) -> Vec<(i64, String)> {
    limbo_exec_rows(conn, "SELECT id, name FROM things ORDER BY id")
        .into_iter()
        .map(|row| match &row[..] {
            [rusqlite::types::Value::Integer(id), rusqlite::types::Value::Text(name)] => {
                (*id, name.clone())
            }
            other => panic!("{other:?}"),
        })
        .collect()
}

fn named(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|(id, name)| (*id, name.to_string()))
        .collect()
}

/// A checkpoint writes the commits at or below the replicator's cut and none
/// after it, while the running database still sees them all. The database
/// reopens from its file: at the cut, its log dropped, and its clock going on
/// from there.
#[test]
fn a_checkpoint_writes_through_the_replicator_s_cut_where_the_database_reopens() {
    let (db, recorder) = leader("log_replicator_cut.db");
    let path = db.path.clone();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO things VALUES (1, 'at the cut')")
        .unwrap();
    let cut = recorder.last_commit_ts();
    conn.execute("INSERT INTO things VALUES (2, 'after the cut')")
        .unwrap();
    recorder.cut_at(Some(cut));
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(db.db.mvcc_checkpointed_through(), Some(cut));
    assert_eq!(
        rows(&conn),
        named(&[(1, "at the cut"), (2, "after the cut")]),
        "the running database lost a commit above the cut"
    );
    drop(conn);
    drop(db);
    // The log is not read: one whose header is torn opens as well.
    let log = path.with_extension("db-log");
    let mut bytes = std::fs::read(&log).unwrap();
    bytes[..8].copy_from_slice(b"torn hdr");
    std::fs::write(&log, bytes).unwrap();

    let recorder = Arc::new(Recorder::default());
    let db = open_replicated(&path, &recorder);
    let conn = db.connect_limbo();
    assert_eq!(rows(&conn), named(&[(1, "at the cut")]));
    assert_eq!(db.db.mvcc_checkpointed_through(), Some(cut));
    assert!(
        logical_log(&db).len() <= 56,
        "the reopened database kept its log"
    );
    conn.execute("INSERT INTO things VALUES (3, 'replayed')")
        .unwrap();
    assert!(recorder.last_commit_ts() > cut);
    assert_eq!(rows(&conn), named(&[(1, "at the cut"), (3, "replayed")]));
}

/// A database no checkpoint has written reopens as its file is: empty, even
/// of the tables its log made, and whatever its log holds, a torn header too.
#[test]
fn a_database_never_checkpointed_reopens_empty_whatever_its_log_holds() {
    let (db, recorder) = leader("log_replicator_never_checkpointed.db");
    let path = db.path.clone();
    recorder.cut_at(Some(0));
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO things VALUES (1, 'in the log alone')")
        .unwrap();
    drop(conn);
    drop(db);
    let log = path.with_extension("db-log");
    let mut bytes = std::fs::read(&log).unwrap();
    assert!(bytes.len() > 56, "the log holds no frame");
    bytes[..8].copy_from_slice(b"torn hdr");
    std::fs::write(&log, bytes).unwrap();

    let db = open_replicated(&path, &Arc::new(Recorder::default()));
    let conn = db.connect_limbo();
    let tables = limbo_exec_rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE name = 'things'",
    );
    assert!(tables.is_empty(), "{tables:?}");
    assert_eq!(db.db.mvcc_checkpointed_through(), Some(0));
}

/// A row overwritten above the cut keeps, through garbage collection and
/// checkpoints at the cut, the version a checkpoint there writes; once the cut
/// passes the overwrite, the next checkpoint writes that.
fn an_overwritten_row_reopens_as(cut_passes_the_overwrite: bool) -> Vec<(i64, String)> {
    let name = format!("log_replicator_overwrite_{cut_passes_the_overwrite}.db");
    let (db, recorder) = leader(&name);
    let path = db.path.clone();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO things VALUES (1, 'at the cut')")
        .unwrap();
    recorder.cut_at(Some(recorder.last_commit_ts()));
    conn.execute("UPDATE things SET name = 'above the cut' WHERE id = 1")
        .unwrap();
    let store = db.db.get_mv_store().clone().unwrap();
    for _ in 0..2 {
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        store.drop_unused_row_versions();
    }
    if cut_passes_the_overwrite {
        recorder.cut_at(None);
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    }
    drop(store);
    drop(conn);
    drop(db);
    let db = open_replicated(&path, &Arc::new(Recorder::default()));
    rows(&db.connect_limbo())
}

#[test]
fn a_row_overwritten_above_the_cut_reopens_with_its_value_at_the_cut() {
    assert_eq!(
        an_overwritten_row_reopens_as(false),
        named(&[(1, "at the cut")])
    );
}

#[test]
fn a_row_overwritten_above_the_cut_reopens_overwritten_once_the_cut_passes() {
    assert_eq!(
        an_overwritten_row_reopens_as(true),
        named(&[(1, "above the cut")])
    );
}

fn pragma(conn: &Arc<turso_core::Connection>, name: &str) -> i64 {
    match &limbo_exec_rows(conn, &format!("PRAGMA {name}"))[..] {
        [row] => match &row[..] {
            [rusqlite::types::Value::Integer(value)] => *value,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// Page 1 is written as of the cut too: a `user_version` set and a table made
/// above it reopen as they were at the cut, the schema cookie with them, until
/// the cut passes them.
fn page_one_reopens_as(cut_passes_them: bool) -> (i64, i64, i64) {
    let name = format!("log_replicator_page_one_{cut_passes_them}.db");
    let (db, recorder) = leader(&name);
    let path = db.path.clone();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO things VALUES (1, 'at the cut')")
        .unwrap();
    recorder.cut_at(Some(recorder.last_commit_ts()));
    let cookie_at_cut = pragma(&conn, "schema_version");
    conn.execute("PRAGMA user_version = 7").unwrap();
    conn.execute("CREATE TABLE later (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    if cut_passes_them {
        recorder.cut_at(None);
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    }
    let cookie_now = pragma(&conn, "schema_version");
    assert!(cookie_now > cookie_at_cut);
    drop(conn);
    drop(db);
    let db = open_replicated(&path, &Arc::new(Recorder::default()));
    let conn = db.connect_limbo();
    let later = limbo_exec_rows(&conn, "SELECT name FROM sqlite_schema WHERE name = 'later'");
    let cookie = pragma(&conn, "schema_version");
    let expected_cookie = if cut_passes_them {
        cookie_now
    } else {
        cookie_at_cut
    };
    assert_eq!(cookie, expected_cookie, "page 1's schema cookie");
    (pragma(&conn, "user_version"), later.len() as i64, cookie)
}

#[test]
fn page_one_reopens_as_it_was_at_the_cut() {
    let (user_version, later_tables, _) = page_one_reopens_as(false);
    assert_eq!((user_version, later_tables), (0, 0));
}

#[test]
fn page_one_reopens_as_the_commits_left_it_once_the_cut_passes_them() {
    let (user_version, later_tables, _) = page_one_reopens_as(true);
    assert_eq!((user_version, later_tables), (7, 1));
}

/// The bytes held by a database's logical-log files.
fn log_files_size(db: &TempDatabase) -> u64 {
    let base = db.path.with_extension("db-log");
    let mut paths = vec![base.clone()];
    for slot in 1..4 {
        paths.push(std::path::PathBuf::from(format!(
            "{}.{slot}",
            base.display()
        )));
    }
    paths
        .iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .map(|meta| meta.len())
        .sum()
}

/// A replicated log rolls, though its frames carry portable changes: when
/// every checkpoint's cut keeps a commit back, the log's files hold a few
/// frames, not every frame ever written.
#[test]
fn a_replicated_log_that_every_checkpoint_keeps_a_commit_of_stays_bounded() {
    let (db, recorder) = leader("log_replicator_rolls.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let payload = "x".repeat(4096);
    for i in 0..60 {
        let below = recorder.last_commit_ts();
        conn.execute(format!("INSERT INTO things VALUES ({i}, '{payload}')"))
            .unwrap();
        recorder.cut_at(Some(below));
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    }
    let size = log_files_size(&db);
    assert!(
        size < 64 * 1024,
        "the log's files hold {size} bytes after 60 commits of 4 KB"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM things"),
        vec![vec![rusqlite::types::Value::Integer(60)]]
    );

    // Opened without dropping its log, the database replays the rolled
    // segments' portable frames above the file's cut.
    let path = db.path.clone();
    drop(conn);
    drop(db);
    let db = TempDatabase::builder()
        .with_db_path(&path)
        .with_opts(
            DatabaseOpts::new()
                .with_mvcc(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
        .build();
    assert_eq!(
        limbo_exec_rows(&db.connect_limbo(), "SELECT count(*) FROM things"),
        vec![vec![rusqlite::types::Value::Integer(60)]]
    );
}

/// A connection reports the commit timestamp of its last frame, an applier's
/// too, which is how a follower records where each replicated entry ended: a
/// checkpoint through it covers that commit. A transaction that wrote nothing
/// leaves it as it was.
#[test]
fn a_connection_reports_the_commit_timestamp_of_its_last_frame() {
    let (db, recorder) = leader("log_replicator_last_commit.db");
    let conn = db.connect_limbo();
    assert_eq!(conn.last_commit_ts(), None);
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    assert_eq!(conn.last_commit_ts(), Some(recorder.last_commit_ts()));

    let applier = db.connect_limbo();
    applier.set_applies_replicated_commits(true);
    applier
        .execute("INSERT INTO things VALUES (1, 'applied')")
        .unwrap();
    let applied = applier.last_commit_ts().unwrap();
    assert!(applied > recorder.last_commit_ts());
    applier.execute("BEGIN CONCURRENT").unwrap();
    limbo_exec_rows(&applier, "SELECT count(*) FROM things");
    applier.execute("COMMIT").unwrap();
    assert_eq!(applier.last_commit_ts(), Some(applied), "a read moved it");

    recorder.cut_at(Some(applied));
    conn.execute("INSERT INTO things VALUES (2, 'after')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(db.db.mvcc_checkpointed_through(), Some(applied));
}

/// A log replicator is installed only on a database whose checkpoints run
/// beside writers and whose log is dropped on open.
#[test]
fn a_log_replicator_needs_passive_checkpoints_and_its_log_dropped_on_open() {
    let mvcc = DatabaseOpts::new().with_mvcc(true);
    for (name, opts) in [
        ("neither", mvcc),
        (
            "passive",
            mvcc.with_experimental_mvcc_passive_checkpoint(true),
        ),
        ("dropped", mvcc.with_mvcc_log_dropped_on_open(true)),
    ] {
        let db = TempDatabase::builder()
            .with_db_name(format!("log_replicator_needs_{name}.db"))
            .with_opts(opts)
            .build();
        let refused = db.db.set_log_replicator(Arc::new(Recorder::default()));
        assert!(
            matches!(refused, Err(LimboError::InvalidArgument(_))),
            "{name}: {refused:?}"
        );
    }
}

/// Copies `conn`'s database file as one read sees it into the file at `to`.
fn copy_file_to(conn: &Arc<turso_core::Connection>, to: &Path) -> turso_core::FileCopy {
    let mut bytes = Vec::new();
    let copy = conn
        .copy_file(&mut |offset, page| {
            let offset = offset as usize;
            assert_eq!(offset, bytes.len(), "pages are handed over in order");
            bytes.extend_from_slice(page);
            Ok(())
        })
        .unwrap();
    assert_eq!(bytes.len() as u64, copy.pages * copy.page_size as u64);
    std::fs::write(to, bytes).unwrap();
    copy
}

fn integrity(conn: &Arc<turso_core::Connection>) -> String {
    match &limbo_exec_rows(conn, "PRAGMA integrity_check")[0][0] {
        rusqlite::types::Value::Text(text) => text.clone(),
        other => panic!("{other:?}"),
    }
}

/// A copy of the file, as one read sees it, is the file at its checkpoint's cut: it names that
/// cut, and a database opened from it, its log dropped, holds exactly the commits at or below
/// it, as the database's own file does, and none the log holds above it.
#[test]
fn a_file_copy_opens_with_exactly_the_commits_at_its_cut() {
    let (db, recorder) = leader("file_copy_at_cut.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    for id in 1..=50 {
        conn.execute(format!("INSERT INTO things VALUES ({id}, 'at {id}')"))
            .unwrap();
    }
    let cut = recorder.last_commit_ts();
    for id in 51..=60 {
        conn.execute(format!("INSERT INTO things VALUES ({id}, 'above {id}')"))
            .unwrap();
    }
    recorder.cut_at(Some(cut));
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(db.db.mvcc_checkpointed_through(), Some(cut));

    let to = db.path.with_file_name("file_copy_at_cut_copy.db");
    let copy = copy_file_to(&db.connect_limbo(), &to);
    assert_eq!(copy.through, Some(cut));
    assert_eq!(rows(&conn).len(), 60, "the running database keeps them all");
    let opened = open_replicated(&to, &Arc::new(Recorder::default()));
    let read = opened.connect_limbo();
    let expected: Vec<(i64, String)> = (1..=50).map(|id| (id, format!("at {id}"))).collect();
    assert_eq!(rows(&read), expected);
    assert_eq!(opened.db.mvcc_checkpointed_through(), Some(cut));
    assert_eq!(integrity(&read), "ok");
    // A copy is refused inside a transaction, whose read is not one of its own.
    let busy = db.connect_limbo();
    busy.execute("BEGIN").unwrap();
    assert!(busy.copy_file(&mut |_, _| Ok(())).is_err());
}

/// Copies taken while a writer commits and checkpoints run each hold one checkpoint's cut:
/// exactly the rows committed at or below it, every page of them consistent.
#[test]
fn a_file_copy_beside_writers_and_checkpoints_holds_one_cut() {
    let (db, _recorder) = leader("file_copy_beside_writers.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let committed: Arc<Mutex<Vec<(i64, u64)>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let conn = db.connect_limbo();
        let committed = committed.clone();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut id = 0i64;
            while !stop.load(Ordering::SeqCst) && id < 4000 {
                id += 1;
                conn.execute(format!(
                    "INSERT INTO things VALUES ({id}, '{}')",
                    "x".repeat(700)
                ))
                .unwrap();
                committed
                    .lock()
                    .unwrap()
                    .push((id, conn.last_commit_ts().unwrap()));
                if id % 25 == 0 {
                    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
                }
            }
        })
    };
    let mut copies = Vec::new();
    for n in 0..6 {
        while committed.lock().unwrap().len() < 300 * (n + 1) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let to = db
            .path
            .with_file_name(format!("file_copy_beside_writers_{n}.db"));
        let copy = copy_file_to(&db.connect_limbo(), &to);
        copies.push((to, copy));
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    let committed = committed.lock().unwrap().clone();
    let mut cuts = std::collections::BTreeSet::new();
    for (to, copy) in copies {
        let through = copy.through.unwrap();
        cuts.insert(through);
        let opened = open_replicated(&to, &Arc::new(Recorder::default()));
        let read = opened.connect_limbo();
        assert_eq!(integrity(&read), "ok", "the copy at {through}");
        let ids: Vec<i64> = rows(&read).into_iter().map(|(id, _)| id).collect();
        let expected: Vec<i64> = committed
            .iter()
            .filter(|(_, ts)| *ts <= through)
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(ids, expected, "the copy at {through}");
    }
    assert!(cuts.len() > 1, "the copies were all at one cut: {cuts:?}");
}

/// A checkpoint that passes the copy's cut while the copy runs changes neither the pages it
/// copies nor the cut it names: both are the read's.
#[test]
fn a_checkpoint_during_a_file_copy_changes_neither_its_pages_nor_its_cut() {
    let (db, _recorder) = leader("file_copy_checkpoint_during.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    for id in 1..=20 {
        conn.execute(format!("INSERT INTO things VALUES ({id}, 'before {id}')"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let before = db.db.mvcc_checkpointed_through().unwrap();
    let writer = db.connect_limbo();
    let mut bytes = Vec::new();
    let mut first = true;
    let copy = db
        .connect_limbo()
        .copy_file(&mut |_, page| {
            if first {
                first = false;
                for id in 21..=40 {
                    writer
                        .execute(format!("INSERT INTO things VALUES ({id}, 'during {id}')"))
                        .unwrap();
                }
                writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            }
            bytes.extend_from_slice(page);
            Ok(())
        })
        .unwrap();
    assert!(
        db.db.mvcc_checkpointed_through().unwrap() > before,
        "the checkpoint passed the copy's cut"
    );
    assert_eq!(copy.through, Some(before));
    let to = db
        .path
        .with_file_name("file_copy_checkpoint_during_copy.db");
    std::fs::write(&to, bytes).unwrap();
    let opened = open_replicated(&to, &Arc::new(Recorder::default()));
    let read = opened.connect_limbo();
    let expected: Vec<(i64, String)> = (1..=20).map(|id| (id, format!("before {id}"))).collect();
    assert_eq!(rows(&read), expected);
    assert_eq!(integrity(&read), "ok");
}

/// Stops a state machine once at each of the points it is given.
#[derive(Debug)]
struct ParkAt(Mutex<Vec<YieldPoint>>);

impl YieldInjector for ParkAt {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        let mut left = self.0.lock().unwrap();
        match left.iter().position(|p| *p == point) {
            Some(at) => {
                left.remove(at);
                true
            }
            None => false,
        }
    }
}

/// A replicated database with a table `things` of `rows` rows that no checkpoint has given a
/// root page, made after a table and a checkpoint that use pages of the file, so that the root
/// page the next checkpoint gives `things` is not the negative of its id (a table made first has
/// that id).
fn database_with_a_table_awaiting_its_root(
    name: &str,
    rows: usize,
) -> (TempDatabase, Arc<Recorder>) {
    let (db, recorder) = leader(name);
    let setup = db.connect_limbo();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE filler (id INTEGER PRIMARY KEY, text TEXT)")
        .unwrap();
    setup.execute("BEGIN CONCURRENT").unwrap();
    for id in 0..60 {
        setup
            .execute(format!(
                "INSERT INTO filler VALUES ({id}, '{}')",
                "filler ".repeat(100)
            ))
            .unwrap();
    }
    setup.execute("COMMIT").unwrap();
    setup.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    setup
        .execute("CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    setup.execute("BEGIN CONCURRENT").unwrap();
    for id in 1..=rows {
        setup
            .execute(format!("INSERT INTO things VALUES ({id}, 'row {id}')"))
            .unwrap();
    }
    setup.execute("COMMIT").unwrap();
    (db, recorder)
}

/// A commit of `write` that has its end timestamp and has not begun to build its frame, parked,
/// and a passive checkpoint that gives `things` its root page. At `at` in the checkpoint's
/// publication the commit takes `steps_in_publication` steps, then it finishes after the
/// checkpoint. Returns what the steps in the publication returned and the frames the replicator
/// got.
fn commit_beside_a_publish(
    name: &str,
    rows: usize,
    write: &str,
    at: PublishPoint,
    steps_in_publication: usize,
) -> (Vec<Result<StepResult, LimboError>>, Vec<ReplicatedFrame>) {
    let (db, recorder) = database_with_a_table_awaiting_its_root(name, rows);
    let writer = db.connect_limbo();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute(write).unwrap();
    writer.set_yield_injector(Some(Arc::new(ParkAt(Mutex::new(vec![
        CommitYieldPoint::BuildLogRecordStart.point(),
        CommitYieldPoint::LogRecordPrepared.point(),
    ])))));
    let commit = Arc::new(Mutex::new(writer.prepare("COMMIT").unwrap()));
    let first = commit.lock().unwrap().step();
    assert!(
        matches!(first, Ok(StepResult::Yield)),
        "the commit parks before it builds its frame: {first:?}"
    );

    let steps = Arc::new(Mutex::new(Vec::new()));
    let (hook_commit, hook_steps) = (commit.clone(), steps.clone());
    let store = db.db.get_mv_store().clone().unwrap();
    *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |reached| {
        if reached == at {
            for _ in 0..steps_in_publication {
                let step = hook_commit.lock().unwrap().step();
                hook_steps.lock().unwrap().push(step);
            }
        }
    })));
    db.connect_limbo()
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    *store.publish_hook.lock().unwrap() = None;
    let steps = std::mem::take(&mut *steps.lock().unwrap());
    if steps.iter().all(|step| step.is_ok()) {
        commit.lock().unwrap().run_ignore_rows().unwrap();
    }
    let frames = recorder.frames.lock().unwrap().clone();
    (steps, frames)
}

/// The frames of the same commit of `write` after the checkpoint, beside no other step.
fn commit_after_a_checkpoint(name: &str, rows: usize, write: &str) -> Vec<ReplicatedFrame> {
    let (db, recorder) = database_with_a_table_awaiting_its_root(name, rows);
    db.connect_limbo()
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    let writer = db.connect_limbo();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute(write).unwrap();
    writer.execute("COMMIT").unwrap();
    let frames = recorder.frames.lock().unwrap().clone();
    frames
}

/// A passive checkpoint publishes the root it gave a table in three steps (the root map, then the
/// `sqlite_schema` versions of the MVCC store, then the shared schema), and a commit that is
/// building its frame beside it may read the table's id from the map after the first and name
/// it from the schemas before the second. The commit still names its table.
#[test]
fn a_commit_building_its_frame_as_a_checkpoint_binds_its_tables_root_still_names_it() {
    let (steps, frames) = commit_beside_a_publish(
        "table_id_race_bound.db",
        2,
        "INSERT INTO things VALUES (100, 'raced')",
        PublishPoint::RootsBound,
        1,
    );
    assert!(
        matches!(steps.as_slice(), [Ok(StepResult::Yield)]),
        "the commit's build did not end: {steps:?}"
    );
    let frame = frames.last().unwrap();
    assert!(
        contains(&frame.bytes, b"things") && contains(&frame.bytes, b"raced"),
        "the frame does not name its table"
    );
}

/// The same, with the `sqlite_schema` versions already patched and the shared schema not.
#[test]
fn a_commit_building_its_frame_as_a_checkpoint_patches_its_tables_schema_row_still_names_it() {
    let (steps, frames) = commit_beside_a_publish(
        "table_id_race_patched.db",
        2,
        "INSERT INTO things VALUES (100, 'raced')",
        PublishPoint::SchemaRowsPatched,
        1,
    );
    assert!(
        matches!(steps.as_slice(), [Ok(StepResult::Yield)]),
        "the commit's build did not end: {steps:?}"
    );
    let frame = frames.last().unwrap();
    assert!(
        contains(&frame.bytes, b"things") && contains(&frame.bytes, b"raced"),
        "the frame does not name its table"
    );
}

/// A delete names its table to carry the key of its row (`portable_delete_op_extension...`), and
/// a miss there is no error: the delete is written without its key. A commit of more entries than
/// one step of its build takes builds the deletes of its first step beside the publication, and
/// ends its build after it, when every store names the table: the frame still has every delete's
/// key, as one built after the checkpoint has.
#[test]
fn deletes_built_as_a_checkpoint_binds_their_tables_root_still_carry_their_keys() {
    const ROWS: usize = 1100;
    let (steps, frames) = commit_beside_a_publish(
        "table_id_race_deletes.db",
        ROWS,
        "DELETE FROM things",
        PublishPoint::RootsBound,
        2,
    );
    assert!(
        steps.iter().all(|step| step.is_ok()),
        "the commit's build failed: {steps:?}"
    );
    let raced = frames.last().unwrap();
    let after = commit_after_a_checkpoint("table_id_race_control.db", ROWS, "DELETE FROM things");
    let after = after.last().unwrap();
    assert!(
        raced.bytes.len().abs_diff(after.bytes.len()) < ROWS,
        "the raced frame is {} bytes, one built after the checkpoint {}: deletes lost their keys",
        raced.bytes.len(),
        after.bytes.len()
    );
}

/// The root page `sqlite_schema` gives table `name`: negative until a checkpoint gives it a page.
fn root_page_of(conn: &Arc<turso_core::Connection>, name: &str) -> i64 {
    match &limbo_exec_rows(
        conn,
        &format!("SELECT rootpage FROM sqlite_schema WHERE name = '{name}'"),
    )[..]
    {
        [row] => match row[0] {
            rusqlite::types::Value::Integer(root) => root,
            ref other => panic!("{name}'s root page is {other:?}"),
        },
        rows => panic!("{name} is not a table: {rows:?}"),
    }
}

/// A commit of the first `taken_before` steps of its build, a checkpoint, then the rest of the
/// commit: the entries built before the checkpoint carry the id a table was made with, those
/// built after it the negative of the root page the checkpoint gave. Returns the frames.
fn commit_across_a_checkpoint(
    name: &str,
    rows: usize,
    write: &str,
    taken_before: usize,
) -> Vec<ReplicatedFrame> {
    let (db, recorder) = database_with_a_table_awaiting_its_root(name, rows);
    let writer = db.connect_limbo();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute(write).unwrap();
    writer.set_yield_injector(Some(Arc::new(ParkAt(Mutex::new(vec![
        CommitYieldPoint::BuildLogRecordStart.point(),
        CommitYieldPoint::LogRecordPrepared.point(),
    ])))));
    let mut commit = writer.prepare("COMMIT").unwrap();
    assert!(
        matches!(commit.step(), Ok(StepResult::Yield)),
        "the commit parks before it builds its frame"
    );
    for _ in 0..taken_before {
        commit.step().unwrap();
    }
    db.connect_limbo()
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    commit.run_ignore_rows().unwrap();
    let frames = recorder.frames.lock().unwrap().clone();
    frames
}

/// A table is named for each id its commit's entries carry it as: built across a checkpoint, a
/// commit's entries carry a table as the id it was made with and then as its root page's negative,
/// and the frame's object map holds an entry for each (a few bytes), none lost with the keys of
/// the deletes.
#[test]
fn a_commit_that_logs_a_table_as_two_ids_names_it_for_both() {
    const ROWS: usize = 1100;
    let frame_len = |frames: Vec<ReplicatedFrame>| frames.last().unwrap().bytes.len();
    let before = frame_len(commit_across_a_checkpoint(
        "table_id_race_ids_before.db",
        ROWS,
        "DELETE FROM things",
        3,
    ));
    let after = frame_len(commit_after_a_checkpoint(
        "table_id_race_ids_after.db",
        ROWS,
        "DELETE FROM things",
    ));
    let across = frame_len(commit_across_a_checkpoint(
        "table_id_race_ids_across.db",
        ROWS,
        "DELETE FROM things",
        2,
    ));
    assert!(
        before.abs_diff(after) < 3,
        "a frame of one id is {before} bytes, or {after}"
    );
    assert!(
        across > after && across - after < 16,
        "a frame of both ids is {across} bytes, of one {after}"
    );
}

/// The root page a passive checkpoint gives `things` in a database made by
/// `database_with_a_table_awaiting_its_root`.
fn root_page_the_checkpoint_gives_things(name: &str) -> i64 {
    let (db, _) = database_with_a_table_awaiting_its_root(name, 2);
    let conn = db.connect_limbo();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    root_page_of(&conn, "things")
}

/// `things` awaiting its root page, and a transaction that makes empty tables, up to the one whose
/// id is `offset` from the negative of the root page the checkpoint will give `things`, and
/// writes `things`; its commit parked after its end timestamp. An id and a root page of two tables
/// can be the same number: ids are handed out before root pages are known, and a checkpoint moves
/// the next id below a root page only when it publishes it. Returns the database, its replicator,
/// the connection with the transaction open, the parked commit's statement and that root page.
fn a_commit_that_made_tables_up_to_the_id_of_things_root(
    name: &str,
    writes_the_last_table: bool,
) -> (TempDatabase, Arc<Recorder>, turso_core::Statement, i64) {
    let offset = 0;
    let root = root_page_the_checkpoint_gives_things(&format!("{name}.probe"));
    let (db, recorder) = database_with_a_table_awaiting_its_root(name, 2);
    let writer = db.connect_limbo();
    writer.execute("BEGIN CONCURRENT").unwrap();
    let mut made_up_to = None;
    for made in 0..root {
        let table = format!("made_{made}");
        writer
            .execute(format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT)"
            ))
            .unwrap();
        let id = root_page_of(&writer, &table);
        assert!(id < 0, "a table made after the checkpoint has no root page");
        assert!(
            id >= -root + offset,
            "no table was made with the id {}",
            -root + offset
        );
        if id == -root + offset {
            made_up_to = Some(table);
            break;
        }
    }
    let last = made_up_to.unwrap_or_else(|| panic!("no table was made with the id {}", -root));
    if writes_the_last_table {
        writer
            .execute(format!("INSERT INTO {last} VALUES (1, 'other')"))
            .unwrap();
    }
    writer
        .execute("INSERT INTO things VALUES (100, 'one')")
        .unwrap();
    let commit = parked_commit(&writer);
    (db, recorder, commit, root)
}

/// `conn`'s transaction's commit, parked after its end timestamp and before it builds its frame.
fn parked_commit(conn: &Arc<turso_core::Connection>) -> turso_core::Statement {
    conn.set_yield_injector(Some(Arc::new(ParkAt(Mutex::new(vec![
        CommitYieldPoint::BuildLogRecordStart.point(),
    ])))));
    let mut commit = conn.prepare("COMMIT").unwrap();
    assert!(
        matches!(commit.step(), Ok(StepResult::Yield)),
        "the commit parks before it builds its frame"
    );
    commit
}

/// A table made by the commit with the id that is the negative of `things`' root page has a
/// schema row of the frame that names that id, and so does `things`' data: the frame's object map
/// cannot name both, so the commit is refused, and leaves nothing.
#[test]
fn a_commit_that_makes_a_table_with_the_log_id_of_another_is_refused() {
    let (db, recorder, mut commit, root) =
        a_commit_that_made_tables_up_to_the_id_of_things_root("table_id_race_made_table.db", false);
    db.connect_limbo()
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    let refused = commit.run_ignore_rows();
    assert!(
        matches!(&refused, Err(LimboError::InternalError(why)) if why.contains("for both")),
        "the table made with the id {} is not refused: {refused:?}",
        -root
    );
    assert!(
        recorder
            .frames
            .lock()
            .unwrap()
            .iter()
            .all(|frame| !contains(&frame.bytes, b"made_")),
        "a refused commit has a frame"
    );
}

/// The same table, written: two tables of the commit's entries have the one log id.
#[test]
fn a_commit_of_two_tables_with_one_log_id_is_refused() {
    let (db, recorder, mut commit, root) =
        a_commit_that_made_tables_up_to_the_id_of_things_root("table_id_race_two_tables.db", true);
    db.connect_limbo()
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    let refused = commit.run_ignore_rows();
    assert!(
        matches!(&refused, Err(LimboError::InternalError(why)) if why.contains("both logged as")),
        "the table written with the id {} is not refused: {refused:?}",
        -root
    );
    assert!(
        recorder
            .frames
            .lock()
            .unwrap()
            .iter()
            .all(|frame| !contains(&frame.bytes, b"other")),
        "a refused commit has a frame"
    );
}
