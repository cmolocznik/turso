//! Under open snapshots, a passive GC drops the version-store copy of a row that every reader has
//! in its B-tree. No statement may tell when that happens, between its instructions or inside one.
//!
//! Every test makes the drop by hand: another connection commits and runs a passive checkpoint at
//! a fixed point of the statement.

use super::test_db::MvccTestDbNoConn;
use crate::common::ExecRows;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use turso_core::io::MemoryIO;
use turso_core::mvcc::database::CursorWriteHook;
use turso_core::{Connection, DatabaseOpts, LimboError};

type Row = (i64, i64, i64, String);

fn connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn
}

/// A database with rows 1 to 3 of `t` in the B-tree and their copies still in the version store,
/// and a connection in a transaction that reads them from the B-tree. An older reader kept the
/// copies through the checkpoint and has ended, so the next checkpoint drops them. `then` is
/// committed after the checkpoint and before the transaction begins.
fn covered_rows(then: &[&str]) -> (Arc<MvccTestDbNoConn>, Arc<Connection>) {
    let db = MvccTestDbNoConn::new_with_random_db_and_io(
        Arc::new(MemoryIO::new()),
        DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
    );
    let writer = connect(&db);
    for sql in [
        "CREATE TABLE t(id INTEGER PRIMARY KEY, p INT, n INT, w TEXT)",
        "CREATE INDEX tp ON t(p, n)",
        "CREATE TABLE beside(id INTEGER PRIMARY KEY, n INT)",
        "INSERT INTO beside VALUES (1, 0)",
    ] {
        writer.execute(sql).unwrap();
    }
    let older = connect(&db);
    older.execute("BEGIN CONCURRENT").unwrap();
    older.execute("SELECT * FROM beside").unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 7, 1, 'a'), (2, 7, 2, 'b'), (3, 8, 3, 'c')")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    for sql in then {
        writer.execute(sql).unwrap();
    }
    let conn = connect(&db);
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("SELECT * FROM beside").unwrap();
    older.execute("COMMIT").unwrap();
    (Arc::new(db), conn)
}

/// Commits a write to another table and runs a passive checkpoint, whose GC drops the copies.
/// Returns how many rows of the version store it unlinked.
fn drop_copies(db: &MvccTestDbNoConn) -> usize {
    let conn = connect(db);
    let store = db.get_mvcc_store();
    conn.execute("UPDATE beside SET n = n + 1").unwrap();
    let before = store.debug_gc_snapshot().rows_slots;
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    before - store.debug_gc_snapshot().rows_slots
}

/// Drops the copies at the cursor write with the number `at`, counted from now. Returns the
/// numbers of cursor writes and of rows unlinked so far.
fn drop_copies_at_write(
    db: &Arc<MvccTestDbNoConn>,
    at: Option<usize>,
) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let (writes, unlinked) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let hook = {
        let (db, writes, unlinked) = (Arc::downgrade(db), writes.clone(), unlinked.clone());
        CursorWriteHook(Box::new(move || {
            if Some(writes.fetch_add(1, Ordering::SeqCst)) == at {
                let db = db.upgrade().unwrap();
                unlinked.fetch_add(drop_copies(&db), Ordering::SeqCst);
            }
        }))
    };
    *db.get_mvcc_store().before_cursor_write_hook.lock().unwrap() = Some(hook);
    (writes, unlinked)
}

fn rows(conn: &Arc<Connection>) -> Vec<Row> {
    conn.exec_rows("SELECT id, p, n, w FROM t NOT INDEXED ORDER BY id")
}

/// The index entries `(p, n, id)`, read through the index alone.
fn entries(conn: &Arc<Connection>) -> Vec<(i64, i64, i64)> {
    conn.exec_rows("SELECT p, n, id FROM t INDEXED BY tp WHERE p > 0 ORDER BY p, n")
}

fn assert_integrity_ok(conn: &Arc<Connection>, when: &str) {
    let result: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(result, [("ok".to_string(),)], "{when}");
}

const UPSERT: &str = "INSERT INTO t VALUES (2, 5, 5, 'x') ON CONFLICT(id) DO UPDATE SET w = 'new'";

/// Statements of one transaction that write rows the B-tree covers. `UPSERT` writes straight over
/// the row; UPDATE and REPLACE delete it first.
const WRITES: &[&[&str]] = &[
    &[UPSERT],
    // The version over the row of the B-tree says so, or this delete would not reach the B-tree,
    // and the row would be back after the checkpoint.
    &[UPSERT, "DELETE FROM t WHERE id = 2"],
    // The row is the B-tree's again.
    &["SAVEPOINT s", UPSERT, "ROLLBACK TO s", "RELEASE s"],
    &["UPDATE t SET w = 'new' WHERE id = 2"],
    &["UPDATE t SET w = w || '!'"],
    &["UPDATE t SET p = 9 WHERE id = 2"],
    &["UPDATE t SET id = 12 WHERE id = 2"],
    &["INSERT OR REPLACE INTO t VALUES (2, 5, 5, 'new')"],
    &["DELETE FROM t WHERE p = 7"],
    &[
        "DELETE FROM t WHERE id = 2",
        "INSERT INTO t VALUES (2, 5, 5, 'new')",
    ],
];

/// A GC that drops a row's copy between the look of a cursor at the row and its write changes
/// nothing: not what the transaction sees, nor what it commits, checkpoints and finds after a
/// reopen. An upsert found the copy, lost it, and panicked, as its write had nothing to supersede.
#[test]
fn a_write_over_a_copy_dropped_meanwhile_lands_on_the_row_of_the_b_tree() {
    let mut dropped = 0;
    for statements in WRITES {
        let run = |at: Option<usize>| {
            let when = format!("{statements:?}, dropped at write {at:?}");
            let (db, conn) = covered_rows(&[]);
            let (writes, unlinked) = drop_copies_at_write(&db, at);
            for sql in *statements {
                conn.execute(sql)
                    .unwrap_or_else(|e| panic!("{when}: {sql}: {e}"));
            }
            *db.get_mvcc_store().before_cursor_write_hook.lock().unwrap() = None;
            let seen = (rows(&conn), entries(&conn));
            conn.execute("COMMIT")
                .unwrap_or_else(|e| panic!("{when}: COMMIT: {e}"));
            assert_eq!((rows(&conn), entries(&conn)), seen, "{when}, committed");
            assert_integrity_ok(&conn, &when);
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            assert_eq!((rows(&conn), entries(&conn)), seen, "{when}, checkpointed");
            assert_integrity_ok(&conn, &when);
            drop(conn);
            let mut db = Arc::into_inner(db).unwrap();
            db.restart();
            let conn = db.connect();
            assert_eq!((rows(&conn), entries(&conn)), seen, "{when}, reopened");
            assert_integrity_ok(&conn, &when);
            (
                seen,
                writes.load(Ordering::SeqCst),
                unlinked.load(Ordering::SeqCst),
            )
        };
        let (expected, writes, _) = run(None);
        assert!(writes > 0, "{statements:?} writes through a cursor");
        for at in 0..writes {
            let (seen, _, unlinked) = run(Some(at));
            assert_eq!(seen, expected, "{statements:?}, dropped at write {at}");
            dropped += usize::from(unlinked > 0);
        }
    }
    assert!(
        dropped >= WRITES.len(),
        "the GC dropped copies {dropped} times"
    );
}

/// Two transactions write the row the GC takes the copy of: one of them is refused, at its write or
/// at its commit, and the row is the other's.
#[test]
fn one_of_two_writes_over_a_copy_dropped_meanwhile_wins() {
    let mut dropped = 0;
    for at in 0.. {
        let (db, conn) = covered_rows(&[]);
        let other = connect(&db);
        other.execute("BEGIN CONCURRENT").unwrap();
        other.execute("SELECT * FROM beside").unwrap();
        let (writes, unlinked) = drop_copies_at_write(&db, Some(at));
        conn.execute(UPSERT).unwrap();
        if writes.load(Ordering::SeqCst) <= at {
            break;
        }
        dropped += usize::from(unlinked.load(Ordering::SeqCst) > 0);
        let of_other = other
            .execute("UPDATE t SET w = 'other' WHERE id = 2")
            .and_then(|_| other.execute("COMMIT"));
        let of_one = conn.execute("COMMIT");
        let winner = match (of_one, of_other) {
            (Ok(_), Err(LimboError::WriteWriteConflict)) => "new",
            (Err(LimboError::WriteWriteConflict), Ok(_)) => "other",
            outcome => panic!("dropped at write {at}: {outcome:?}"),
        };
        let conn = db.connect();
        assert_eq!(rows(&conn)[1].3, winner, "dropped at write {at}");
        assert_integrity_ok(&conn, winner);
    }
    assert!(dropped > 0);
}

/// Sixty-four entries committed after the checkpoint, behind the covered ones with the same `p`.
const NEW_ENTRIES: &[&str] =
    &["INSERT INTO t SELECT value, 7, value, 'n' FROM generate_series(100, 163)"];

/// Counts the entries with `p = 7` once for each instruction of the count, with the copies dropped
/// before that instruction. Returns the counts, and how often the version store kept a copy of all
/// 64 new entries while the count left out some of them.
fn counts_with_a_drop_before_each_instruction(drop_index_copies: bool) -> (Vec<i64>, usize) {
    let (mut counts, mut missed_beside_copies) = (Vec::new(), 0);
    for at in 0.. {
        let (db, conn) = covered_rows(NEW_ENTRIES);
        let store = db.get_mvcc_store();
        store
            .index_copies_drop_under_snapshots
            .store(drop_index_copies, Ordering::SeqCst);
        let ran = Arc::new(AtomicUsize::new(0));
        let handler = {
            let (db, ran) = (Arc::downgrade(&db), ran.clone());
            move || {
                if ran.fetch_add(1, Ordering::SeqCst) == at {
                    drop_copies(&db.upgrade().unwrap());
                }
                false
            }
        };
        conn.set_progress_handler(1, Some(Box::new(handler)));
        let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t INDEXED BY tp WHERE p = 7");
        conn.set_progress_handler(0, None);
        if ran.load(Ordering::SeqCst) <= at {
            return (counts, missed_beside_copies);
        }
        let of_the_table: Vec<(i64,)> =
            conn.exec_rows("SELECT count(*) FROM t NOT INDEXED WHERE p = 7");
        assert_eq!(of_the_table, [(66,)], "the table has them all");
        if count[0].0 < 64 && store.debug_gc_snapshot().index_versions >= 64 {
            missed_beside_copies += 1;
        }
        counts.push(count[0].0);
    }
    unreachable!()
}

/// An index's copies stay under open snapshots, so no moment of a checkpoint changes a count.
#[test]
fn an_index_count_is_whole_whenever_a_passive_checkpoint_runs() {
    let (counts, _) = counts_with_a_drop_before_each_instruction(false);
    assert!(counts.len() > 64 * 2, "{} instructions", counts.len());
    assert!(counts.iter().all(|count| *count == 66), "{counts:?}");
}

/// Why an index's copies stay (`MvStore::gc_index_chain_now`), with their drop put back: the
/// cursor stands on the copy of the first covered entry, the drop takes it, and the next `IdxGT`
/// finds no record and ends the loop. The count is 0, and all 64 new entries have their copies.
///
/// This shows a fault that only the test seam lets happen. An index cursor that takes covered
/// entries from the B-tree turns it into the test above.
#[test]
fn an_index_count_ends_at_a_dropped_copy_if_index_copies_drop_under_snapshots() {
    let (counts, missed_beside_copies) = counts_with_a_drop_before_each_instruction(true);
    assert!(counts.contains(&0), "{counts:?}");
    assert!(
        missed_beside_copies > 0,
        "the copies of the entries it missed were there: {counts:?}"
    );
}

/// The same of a delete: it lands on the copy of an index entry, the drop takes it, and the delete
/// ends no version and writes no tombstone. The row is gone and its entry stays.
#[test]
fn an_index_entry_outlives_its_row_if_index_copies_drop_under_snapshots() {
    let left = |drop_index_copies: bool| {
        let mut left = Vec::new();
        for at in 0.. {
            let (db, conn) = covered_rows(&[]);
            db.get_mvcc_store()
                .index_copies_drop_under_snapshots
                .store(drop_index_copies, Ordering::SeqCst);
            let (writes, _) = drop_copies_at_write(&db, Some(at));
            conn.execute("DELETE FROM t WHERE id = 2").unwrap();
            conn.execute("COMMIT").unwrap();
            if writes.load(Ordering::SeqCst) <= at {
                break;
            }
            assert_eq!(rows(&conn).len(), 2, "the row is gone");
            left.extend(entries(&conn).into_iter().filter(|entry| entry.2 == 2));
        }
        left
    };
    assert_eq!(left(false), []);
    assert_eq!(left(true), [(7, 2, 2)]);
}
