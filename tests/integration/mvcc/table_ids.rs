//! The id a table or index is made with and the root page a checkpoint gives another are never
//! the same number.
//!
//! Until a checkpoint gives it a root page, a table is named by its id: in `sqlite_schema`, in the
//! logical log and in the MVCC store. After it, the log and `sqlite_schema` name it by the page.
//! Every test makes its interleaving by hand: another connection runs its statements inside the
//! checkpoint, at a fixed point of it.

use super::test_db::MvccTestDbNoConn;
use crate::common::ExecRows;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;
use turso_core::io::PlatformIO;
use turso_core::mvcc::database::checkpoint::CheckpointYieldPoint;
use turso_core::mvcc::database::{
    CommitYieldPoint, LogRecord, MVTableId, PublishHook, PublishPoint, Row, RowID, RowKey,
    RowVersion, TxTimestampOrID, FIRST_TABLE_ID, MAX_ROOT_PAGE,
};
use turso_core::mvcc::persistent_storage::logical_log::LogicalLog;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::types::{ImmutableRecord, Text};
use turso_core::{
    Completion, ConnectOpts, Connection, Database, DatabaseOpts, LimboError, NamespaceId,
    OpenFlags, SessionRole, StepResult, Value,
};
use turso_sqlite::SqliteDialect;

/// Enough tables for their ids to reach the root pages a checkpoint gives after the pages of
/// `filler`, if ids are counted down from -2.
const TABLES: usize = 40;

/// Runs a closure once, when the checkpoint of the connection it is given to has taken its
/// snapshot and collected the rows of the tables, and has made no B-tree yet.
struct AfterSnapshot(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl std::fmt::Debug for AfterSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AfterSnapshot")
    }
}

impl YieldInjector for AfterSnapshot {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        if point == CheckpointYieldPoint::AfterCollectTableRows.point() {
            let run = self.0.lock().unwrap().take();
            if let Some(run) = run {
                run();
            }
        }
        false
    }
}

/// A passive checkpoint that runs `beside` after its snapshot.
fn checkpoint_beside(db: &MvccTestDbNoConn, beside: impl FnOnce() + Send + 'static) {
    checkpoint_of_mode_beside(db, "PASSIVE", beside);
}

fn checkpoint_of_mode_beside(
    db: &MvccTestDbNoConn,
    mode: &str,
    beside: impl FnOnce() + Send + 'static,
) {
    let checkpointer = db.connect();
    let injector = Arc::new(AfterSnapshot(Mutex::new(Some(Box::new(beside)))));
    checkpointer.set_yield_injector(Some(injector.clone()));
    checkpointer
        .execute(format!("PRAGMA wal_checkpoint({mode})"))
        .unwrap();
    checkpointer.set_yield_injector(None);
    assert!(
        injector.0.lock().unwrap().is_none(),
        "the checkpoint did not reach the point"
    );
}

/// Parks a commit at a point of it.
#[derive(Debug)]
struct ParkOnceAt(CommitYieldPoint, AtomicBool);

impl YieldInjector for ParkOnceAt {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        point == self.0.point() && !self.1.swap(true, Ordering::SeqCst)
    }
}

/// The ids and root pages that the checkpoints keep for the log, and the replay boundary they are
/// written for; none if the row is not there.
fn logged_roots(conn: &Arc<Connection>) -> Option<(u64, Vec<(i32, u32)>)> {
    let kept: Vec<(String,)> =
        conn.exec_rows("SELECT hex(v) FROM __turso_internal_mvcc_meta WHERE k = 'logged_roots'");
    let [(hex,)] = kept.as_slice() else {
        assert_eq!(kept, []);
        return None;
    };
    // Little-endian numbers: the last byte first.
    let number = |from: usize, bytes: usize| {
        (0..bytes).rev().fold(0, |number, n| {
            let at = (from + n) * 2;
            number << 8 | u64::from_str_radix(&hex[at..at + 2], 16).unwrap()
        })
    };
    let roots = (8..hex.len() / 2)
        .step_by(8)
        .map(|at| (number(at, 4) as i32, number(at + 4, 4) as u32));
    Some((number(0, 8), roots.collect()))
}

fn root_page(conn: &Arc<Connection>, table: &str) -> i64 {
    let roots: Vec<(i64,)> = conn.exec_rows(&format!(
        "SELECT rootpage FROM sqlite_schema WHERE name = '{table}'"
    ));
    roots[0].0
}

fn replay_boundary(conn: &Arc<Connection>) -> u64 {
    let kept: Vec<(i64,)> =
        conn.exec_rows("SELECT v FROM __turso_internal_mvcc_meta WHERE k = 'persistent_tx_ts_max'");
    kept[0].0 as u64
}

fn open_file(path: &str) -> turso_core::Result<Arc<Database>> {
    Database::open_file_with_flags(
        Arc::new(PlatformIO::new()?),
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
        None,
        Arc::new(SqliteDialect),
    )
}

fn connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn
}

/// A database whose file has more pages than it has tables, so that the next root pages are
/// ahead of the ids handed out so far.
fn database_with_pages() -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = connect(&db);
    conn.execute("CREATE TABLE filler (id INTEGER PRIMARY KEY, text TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO filler
         SELECT value, printf('%.700c', 'x') FROM generate_series(1, 60)",
    )
    .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    conn.close().unwrap();
    db
}

fn table(n: usize) -> String {
    format!("made_{n}")
}

fn make_tables(conn: &Arc<Connection>, columns: &str) {
    for n in 0..TABLES {
        conn.execute(format!("CREATE TABLE {} ({columns})", table(n)))
            .unwrap();
    }
}

/// `(id, name)` of every row of `table`.
fn rows(conn: &Arc<Connection>, table: &str) -> Vec<(i64, String)> {
    conn.exec_rows(&format!("SELECT id, name FROM {table} ORDER BY id"))
}

fn assert_integrity_ok(conn: &Arc<Connection>) {
    let result: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(result, [("ok".to_string(),)]);
}

/// Checks `check` on the database as it is, reopened, checkpointed after that, and reopened again.
/// `check` is given the connection to read through and which of these it is.
fn check_over_reopens(mut db: MvccTestDbNoConn, check: impl Fn(&Arc<Connection>, &str)) {
    check(&db.connect(), "as it is");
    db.restart();
    let conn = db.connect();
    check(&conn, "reopened");
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    check(&conn, "checkpointed after the reopen");
    assert_integrity_ok(&conn);
    drop(conn);
    db.restart();
    let conn = db.connect();
    check(&conn, "reopened again");
    assert_integrity_ok(&conn);
}

/// Forty tables get their root pages from one checkpoint, and beside it a commit writes a row to
/// each: the row is logged under the id its table was made with, as the table has no page yet.
/// Reopened, each table has the row written to it and no other's.
#[test]
fn rows_committed_beside_the_checkpoint_that_gives_their_table_a_page_are_in_it_after_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    make_tables(&conn, "id INTEGER PRIMARY KEY, name TEXT");
    let writer = connect(&db);
    checkpoint_beside(&db, move || {
        writer.execute("BEGIN CONCURRENT").unwrap();
        for n in 0..TABLES {
            writer
                .execute(format!("INSERT INTO {0} VALUES ({n}, '{0}')", table(n)))
                .unwrap();
        }
        writer.execute("COMMIT").unwrap();
    });
    drop(conn);
    check_over_reopens(db, |conn, when| {
        let of_others: Vec<_> = (0..TABLES)
            .flat_map(|n| {
                let rows = rows(conn, &table(n));
                rows.into_iter().map(move |(_, of)| (table(n), of))
            })
            .filter(|(table, of)| table != of)
            .collect();
        assert_eq!(
            of_others,
            [],
            "{when}: (table, the table its row was written to)"
        );
        let without: Vec<_> = (0..TABLES)
            .map(table)
            .filter(|name| rows(conn, name).is_empty())
            .collect();
        assert_eq!(without, [""; 0], "{when}: tables that lost their row");
    });
}

/// One table, whose id is no page of the file: its row is not lost either.
#[test]
fn a_row_committed_beside_the_checkpoint_that_gives_its_table_a_page_outlives_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    checkpoint_beside(&db, move || {
        conn.execute("INSERT INTO first VALUES (1, 'beside')")
            .unwrap();
    });
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "beside".to_string())], "{when}");
    });
}

/// The same with entries of indexes, which are decoded by the index their id names.
#[test]
fn index_entries_committed_beside_the_checkpoint_that_makes_their_index_are_in_it_after_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    make_tables(&conn, "id INTEGER PRIMARY KEY, name TEXT UNIQUE");
    let writer = connect(&db);
    checkpoint_beside(&db, move || {
        for n in 0..TABLES {
            writer
                .execute(format!("INSERT INTO {0} VALUES ({n}, '{0}')", table(n)))
                .unwrap();
        }
    });
    drop(conn);
    check_over_reopens(db, |conn, when| {
        for n in 0..TABLES {
            let name = table(n);
            assert_eq!(rows(conn, &name), [(n as i64, name.clone())], "{when}");
            let found: Vec<(i64,)> =
                conn.exec_rows(&format!("SELECT id FROM {name} WHERE name = '{name}'"));
            assert_eq!(found, [(n as i64,)], "{when}: {name} by its index");
        }
    });
}

/// Tables altered beside the checkpoint that gives them their root pages: the commit writes their
/// `sqlite_schema` rows with the ids they were made with. Reopened, they keep the rows the
/// checkpoint wrote to those pages.
#[test]
fn tables_altered_beside_the_checkpoint_that_gives_them_a_page_keep_their_rows_over_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    make_tables(&conn, "id INTEGER PRIMARY KEY, name TEXT");
    for n in 0..TABLES {
        conn.execute(format!("INSERT INTO {0} VALUES (1, '{0}')", table(n)))
            .unwrap();
    }
    let writer = connect(&db);
    checkpoint_beside(&db, move || {
        for n in 0..TABLES {
            writer
                .execute(format!("ALTER TABLE {} ADD COLUMN more TEXT", table(n)))
                .unwrap();
        }
    });
    drop(conn);
    check_over_reopens(db, |conn, when| {
        for n in 0..TABLES {
            let name = table(n);
            let read: Vec<(i64, String)> =
                conn.exec_rows(&format!("SELECT id, name FROM {name} WHERE more IS NULL"));
            assert_eq!(read, [(1, name)], "{when}");
        }
    });
}

/// A table dropped beside that checkpoint is gone, with the B-tree it was given.
#[test]
fn a_table_dropped_beside_the_checkpoint_that_gives_it_a_page_is_gone_after_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    for name in ["first", "second"] {
        conn.execute(format!(
            "CREATE TABLE {name} (id INTEGER PRIMARY KEY, name TEXT UNIQUE)"
        ))
        .unwrap();
        conn.execute(format!("INSERT INTO {name} VALUES (1, '{name}')"))
            .unwrap();
    }
    checkpoint_beside(&db, move || {
        conn.execute("DELETE FROM second").unwrap();
        conn.execute("DROP TABLE first").unwrap();
    });
    check_over_reopens(db, |conn, when| {
        assert!(conn.prepare("SELECT * FROM first").is_err(), "{when}");
        assert_eq!(rows(conn, "second"), [], "{when}");
    });
}

/// The same beside a TRUNCATE checkpoint, which in a database with passive checkpoints lets
/// commits run beside it too.
#[test]
fn a_row_committed_beside_a_truncate_checkpoint_outlives_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    checkpoint_of_mode_beside(&db, "TRUNCATE", move || {
        conn.execute("INSERT INTO first VALUES (1, 'beside')")
            .unwrap();
    });
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "beside".to_string())], "{when}");
    });
}

fn copy_files(from: &Path, into: &Path) {
    for file in std::fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), into.join(file.file_name())).unwrap();
    }
}

/// The files as a crash leaves them between the checkpoint's commit and its publication: the root
/// page of the id that the row beside it was logged under came with that commit.
#[test]
fn a_row_committed_beside_a_checkpoint_is_there_after_a_crash_before_the_publication() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let path = Path::new(db.path()).to_path_buf();
    let image = tempfile::TempDir::new().unwrap();
    let copy_to = image.path().join(path.file_name().unwrap());
    let into = image.path().to_path_buf();
    let store = db.get_mvcc_store();
    *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |reached| {
        if reached == PublishPoint::RootsBound {
            copy_files(path.parent().unwrap(), &into);
        }
    })));
    checkpoint_beside(&db, move || {
        conn.execute("INSERT INTO first VALUES (1, 'beside')")
            .unwrap();
    });
    *store.publish_hook.lock().unwrap() = None;
    let crashed = open_file(copy_to.to_str().unwrap()).unwrap();
    let conn = crashed
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(rows(&conn, "first"), [(1, "beside".to_string())]);
    assert_integrity_ok(&conn);
}

/// A table altered beside the checkpoint that gives it its root page: the commit writes its
/// `sqlite_schema` row with the id it was made with. The next checkpoint keeps the B-tree.
#[test]
fn a_table_altered_beside_the_checkpoint_that_gives_it_a_page_keeps_its_rows_over_the_next() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'before')")
        .unwrap();
    checkpoint_beside(&db, move || {
        conn.execute("ALTER TABLE first ADD COLUMN more TEXT")
            .unwrap();
    });
    let conn = db.connect();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_integrity_ok(&conn);
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "before".to_string())], "{when}");
    });
}

/// Tables made beside a checkpoint stay in the log alone, while the checkpoint gives `first` a
/// root page: one that is the negative of an id of theirs, if ids and pages can be the same
/// number. The database opens again, and holds what was written.
#[test]
fn tables_made_beside_a_checkpoint_that_gives_another_a_page_do_not_stop_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let maker = connect(&db);
    checkpoint_beside(&db, move || {
        make_tables(&maker, "id INTEGER PRIMARY KEY, name TEXT")
    });
    conn.execute("INSERT INTO first VALUES (1, 'first')")
        .unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "first".to_string())], "{when}");
        for n in 0..TABLES {
            assert_eq!(rows(conn, &table(n)), [], "{when}");
        }
    });
}

/// The same tables and `first`, all written by one commit.
#[test]
fn a_commit_of_a_table_with_a_page_and_of_tables_without_one_is_whole_after_a_reopen() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let maker = connect(&db);
    checkpoint_beside(&db, move || {
        make_tables(&maker, "id INTEGER PRIMARY KEY, name TEXT")
    });
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'first')")
        .unwrap();
    for n in 0..TABLES {
        conn.execute(format!("INSERT INTO {0} VALUES (1, '{0}')", table(n)))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "first".to_string())], "{when}");
        for n in 0..TABLES {
            assert_eq!(rows(conn, &table(n)), [(1, table(n))], "{when}");
        }
    });
}

/// The ids and root pages of the user's tables and indexes.
fn roots(conn: &Arc<Connection>) -> Vec<(String, i64)> {
    conn.exec_rows(
        "SELECT name, rootpage FROM sqlite_schema WHERE rootpage <> 0 AND name NOT LIKE '\\_\\_turso%' ESCAPE '\\'",
    )
}

/// The id of a table that only the log has is not given again after a reopen, and no id is the
/// negative of a page.
#[test]
fn a_reopened_database_gives_ids_below_those_in_its_log() {
    let mut db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        .unwrap();
    drop(conn);
    for n in 0..3 {
        db.restart();
        let conn = connect(&db);
        conn.execute(format!(
            "CREATE TABLE {} (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
            table(n)
        ))
        .unwrap();
    }
    let ids: Vec<i64> = roots(&connect(&db))
        .into_iter()
        .map(|(_, root)| root)
        .filter(|root| *root < 0)
        .collect();
    assert_eq!(ids.len(), 8, "{ids:?}");
    assert!(ids[0] <= FIRST_TABLE_ID, "{ids:?}");
    assert!(ids.windows(2).all(|pair| pair[1] < pair[0]), "{ids:?}");
}

/// Tables dropped and made again, a trigram index with B-trees of its own, and a VACUUM, each
/// with a part in the B-trees and a part in the log alone.
#[test]
fn tables_made_again_indexed_and_vacuumed_are_whole_after_a_reopen() {
    let mut db = MvccTestDbNoConn::new_with_random_db_with_opts(
        DatabaseOpts::new()
            .with_experimental_mvcc_passive_checkpoint(true)
            .with_index_method(true)
            .with_vacuum(true),
    );
    let conn = connect(&db);
    let make = "CREATE TABLE docs (id INTEGER PRIMARY KEY, name TEXT)";
    let index = "CREATE INDEX docs_by_trigram ON docs USING trigram (name)";
    conn.execute(make).unwrap();
    conn.execute(index).unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'of the first')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    conn.execute("DROP TABLE docs").unwrap();
    conn.execute(make).unwrap();
    conn.execute(index).unwrap();
    conn.execute("INSERT INTO docs VALUES (2, 'of the second')")
        .unwrap();
    drop(conn);
    db.restart();
    let docs = |conn: &Arc<Connection>, when: &str, expected: &[(i64, &str)]| {
        let expected: Vec<_> = expected
            .iter()
            .map(|(id, name)| (*id, name.to_string()))
            .collect();
        assert_eq!(rows(conn, "docs"), expected, "{when}");
        let found: Vec<(i64, String)> = conn
            .exec_rows("SELECT id, name FROM docs WHERE code_match(name, 'of the') ORDER BY id");
        assert_eq!(found, expected, "{when}: by the index");
    };
    let conn = connect(&db);
    docs(&conn, "reopened", &[(2, "of the second")]);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("VACUUM").unwrap();
    conn.execute("CREATE TABLE after_vacuum (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO after_vacuum VALUES (1, 'after')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 'of the third')")
        .unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        docs(conn, when, &[(2, "of the second"), (3, "of the third")]);
        assert_eq!(
            rows(conn, "after_vacuum"),
            [(1, "after".to_string())],
            "{when}"
        );
    });
}

/// The ids of an attached database are its own.
#[test]
fn tables_of_an_attached_database_are_whole_after_a_reopen() {
    let mut db = MvccTestDbNoConn::new_with_random_db_with_opts(
        DatabaseOpts::new()
            .with_experimental_mvcc_passive_checkpoint(true)
            .with_attach(true),
    );
    let aux_dir = tempfile::TempDir::new().unwrap();
    let attach = format!(
        "ATTACH '{}' AS aux",
        aux_dir.path().join("aux.db").display()
    );
    let conn = connect(&db);
    conn.execute(&attach).unwrap();
    conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
    for name in ["main.things", "aux.things"] {
        conn.execute(format!(
            "CREATE TABLE {name} (id INTEGER PRIMARY KEY, name TEXT)"
        ))
        .unwrap();
        conn.execute(format!("INSERT INTO {name} VALUES (1, '{name}')"))
            .unwrap();
    }
    conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)").unwrap();
    for name in ["main.things", "aux.things"] {
        conn.execute(format!("INSERT INTO {name} VALUES (2, '{name}')"))
            .unwrap();
    }
    drop(conn);
    db.restart();
    let conn = connect(&db);
    conn.execute(&attach).unwrap();
    for name in ["main.things", "aux.things"] {
        assert_eq!(
            rows(&conn, name),
            [(1, name.to_string()), (2, name.to_string())]
        );
    }
}

/// The lowest id the log can name is given; the one after it is an error, not an id that wraps
/// round, and the database goes on. The checkpoint that gives `last` a page keeps its id for the
/// log, and the one after the next commit forgets it. A reopen gives the ids again.
#[test]
fn a_table_is_refused_once_every_id_is_given() {
    let mut db = database_with_pages();
    let conn = connect(&db);
    db.get_mvcc_store()
        .set_next_table_id_for_testing(i32::MIN.into());
    conn.execute("CREATE TABLE last (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    assert!(roots(&conn).contains(&("last".to_string(), i32::MIN.into())));
    let refused = |conn: &Arc<Connection>| {
        let error = conn
            .execute("CREATE TABLE refused (id INTEGER PRIMARY KEY)")
            .unwrap_err();
        assert!(
            error.to_string().contains("no id is left for a new table"),
            "{error}"
        );
    };
    refused(&conn);
    refused(&conn);
    conn.execute("INSERT INTO last VALUES (1, 'one')").unwrap();
    drop(conn);
    db.restart();
    let conn = connect(&db);
    refused(&conn);
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    drop(conn);
    db.restart();
    let conn = connect(&db);
    refused(&conn);
    conn.execute("INSERT INTO last VALUES (2, 'two')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    drop(conn);
    db.restart();
    let conn = connect(&db);
    let expected = [(1, "one".to_string()), (2, "two".to_string())];
    assert_eq!(rows(&conn, "last"), expected);
    conn.execute("CREATE TABLE taken (id INTEGER PRIMARY KEY)")
        .unwrap();
}

/// A file with a root page past the last one is refused as it becomes an MVCC database: the
/// negative of the page would be an id.
#[test]
fn a_file_with_a_root_page_among_the_ids_is_refused() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("large.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t (id INTEGER PRIMARY KEY);
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET rootpage = {} WHERE name = 't';",
            MAX_ROOT_PAGE + 1
        ))
        .unwrap();
    drop(sqlite);
    let db = open_file(path.to_str().unwrap()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let error = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("page 1073741824 cannot be the root of a table or index"),
        "{error}"
    );
}

/// Writes `fields`, each at its offset, into the header of the closed file of `db`.
fn change_header(db: &MvccTestDbNoConn, fields: &[(u64, u32)]) -> std::fs::File {
    let file = std::fs::File::options()
        .write(true)
        .open(db.path())
        .unwrap();
    for (offset, value) in fields {
        file.write_all_at(&value.to_be_bytes(), *offset).unwrap();
    }
    file
}

const PAGE_COUNT: u64 = 28;
const FIRST_FREELIST_PAGE: u64 = 32;
const FREELIST_COUNT: u64 = 36;

/// `first` made in `db`, whose file has no page left that can be a root: its checkpoint fails with
/// `expected`, and the table stays in the log.
fn check_that_no_root_page_is_left(mut db: MvccTestDbNoConn, expected: &str) {
    db.restart();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'one')").unwrap();
    for _ in 0..2 {
        let error = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(rows(&conn, "first"), [(1, "one".to_string())]);
    }
    drop(conn);
    db.restart();
    assert_eq!(rows(&connect(&db), "first"), [(1, "one".to_string())]);
}

/// A closed database whose pages are all in its file.
fn closed_database() -> MvccTestDbNoConn {
    let mut db = database_with_pages();
    db.connect()
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    db.close();
    db
}

/// A file ends at the last page that can be a root.
#[test]
fn a_checkpoint_does_not_grow_a_file_past_the_last_root_page() {
    let db = closed_database();
    change_header(&db, &[(PAGE_COUNT, MAX_ROOT_PAGE as u32)]);
    check_that_no_root_page_is_left(db, "database or disk is full");
}

/// A page past it that the freelist has, of a file that grew before it was an MVCC database, is no
/// root either. (The file is sparse.)
#[test]
fn a_checkpoint_takes_no_root_page_past_the_last_from_the_freelist() {
    let db = closed_database();
    let past = MAX_ROOT_PAGE as u32 + 1;
    let file = change_header(
        &db,
        &[
            (PAGE_COUNT, past),
            (FIRST_FREELIST_PAGE, past),
            (FREELIST_COUNT, 1),
        ],
    );
    file.set_len(u64::from(past) * 4096).unwrap();
    drop(file);
    check_that_no_root_page_is_left(db, "page 1073741824 cannot be the root of a table or index");
}

/// `PRAGMA max_page_count` says and sets no more than that.
#[test]
fn max_page_count_of_an_mvcc_database_ends_at_the_last_root_page() {
    let db = database_with_pages();
    let conn = connect(&db);
    let count = |sql: &str| -> i64 {
        let read: Vec<(i64,)> = conn.exec_rows(sql);
        read[0].0
    };
    assert_eq!(count("PRAGMA max_page_count"), MAX_ROOT_PAGE);
    assert_eq!(count("PRAGMA max_page_count = 4000000000"), MAX_ROOT_PAGE);
    assert_eq!(count("PRAGMA max_page_count = 5000"), 5000);
    assert_eq!(count("PRAGMA max_page_count"), 5000);
}

/// Tables whose ids are given as the version before gave them: down from the negative of the
/// last page.
fn make_tables_with_ids_among_the_pages(db: &MvccTestDbNoConn, from: i64, columns: &str) {
    db.get_mvcc_store().set_next_table_id_for_testing(from);
    let conn = connect(db);
    make_tables(&conn, columns);
    assert!(roots(&conn).contains(&(table(0), from)));
}

/// A log of a version that counted the ids down from -2 opens: its tables and indexes are found
/// under ids of the new range, the same after each reopen, and new tables get others.
#[test]
fn a_log_with_ids_among_the_root_pages_opens() {
    let mut db = database_with_pages();
    make_tables_with_ids_among_the_pages(&db, -100, "id INTEGER PRIMARY KEY, name TEXT UNIQUE");
    let conn = connect(&db);
    for n in 0..TABLES {
        conn.execute(format!("INSERT INTO {0} VALUES ({n}, '{0}')", table(n)))
            .unwrap();
    }
    conn.execute(format!("ALTER TABLE {} ADD COLUMN more TEXT", table(3)))
        .unwrap();
    conn.execute(format!("DELETE FROM {}", table(4))).unwrap();
    conn.execute(format!("DROP TABLE {}", table(5))).unwrap();
    drop(conn);
    db.restart();
    let conn = connect(&db);
    let reopened = roots(&conn);
    for (name, root) in reopened.iter().filter(|(name, _)| name.contains("made")) {
        assert!(*root <= FIRST_TABLE_ID, "{name}: {root}");
    }
    drop(conn);
    db.restart();
    let conn = connect(&db);
    assert_eq!(roots(&conn), reopened);
    conn.execute(format!(
        "CREATE TABLE {} (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
        table(5)
    ))
    .unwrap();
    conn.execute(format!("INSERT INTO {0} VALUES (5, '{0}')", table(5)))
        .unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        for n in (0..TABLES).filter(|n| *n != 4) {
            let name = table(n);
            assert_eq!(rows(conn, &name), [(n as i64, name.clone())], "{when}");
            let found: Vec<(i64,)> =
                conn.exec_rows(&format!("SELECT id FROM {name} WHERE name = '{name}'"));
            assert_eq!(found, [(n as i64,)], "{when}: {name} by its index");
        }
        assert_eq!(rows(conn, &table(4)), [], "{when}");
    });
}

/// `first`, with a root page, and tables made after it by the version before, one of them with
/// the negative of that page as its id.
fn database_with_an_id_that_is_a_root_page() -> MvccTestDbNoConn {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let root = roots(&conn)
        .into_iter()
        .find_map(|(name, root)| (name == "first").then_some(root))
        .unwrap();
    assert!(root > 3, "{root}");
    make_tables_with_ids_among_the_pages(&db, 3 - root, "id INTEGER PRIMARY KEY, name TEXT");
    assert!(roots(&conn).contains(&(table(3), -root)));
    drop(conn);
    db
}

/// A log that gives a table the id that is a root page of the file is refused as it is, and not
/// only once an entry has the number. Opened, it would take commits to `first`, whose entries have
/// that number too, and the open after that could not tell whose they are.
#[test]
fn a_log_that_makes_a_table_with_the_id_of_a_root_page_is_refused_at_once() {
    for first_is_written in [false, true] {
        let mut db = database_with_an_id_that_is_a_root_page();
        if first_is_written {
            connect(&db)
                .execute("INSERT INTO first VALUES (1, 'first')")
                .unwrap();
        }
        for _ in 0..2 {
            let error = db.restart_result().unwrap_err();
            assert!(
                matches!(&error, LimboError::Corrupt(why) if why.contains("which is also the root page")),
                "{error}"
            );
        }
    }
}

/// One that opens goes on taking commits, whichever page their tables have: a page gets to be a
/// root by a checkpoint, and that covers the rows with the old ids.
#[test]
fn an_old_log_that_opens_takes_commits_to_every_root_page() {
    const FROM: i64 = 60;
    let mut db = database_with_pages();
    make_tables_with_ids_among_the_pages(&db, -FROM, "id INTEGER PRIMARY KEY, name TEXT");
    let fill = |conn: &Arc<Connection>, rows: usize| {
        conn.execute(format!(
            "INSERT INTO filler (text)
             SELECT printf('%.700c', 'x') FROM generate_series(1, {rows})"
        ))
        .unwrap();
    };
    db.restart();
    fill(&connect(&db), 1);
    db.restart();
    let conn = connect(&db);
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    fill(&conn, 40);
    for n in 0..TABLES {
        conn.execute(format!(
            "CREATE TABLE later_{n} (id INTEGER PRIMARY KEY, name TEXT)"
        ))
        .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let among_the_old_ids = roots(&conn)
        .iter()
        .filter(|(_, root)| (FROM..FROM + TABLES as i64).contains(root))
        .count();
    assert!(among_the_old_ids > 5, "{:?}", roots(&conn));
    for n in 0..TABLES {
        conn.execute(format!("INSERT INTO later_{n} VALUES ({n}, 'later_{n}')"))
            .unwrap();
    }
    drop(conn);
    check_over_reopens(db, |conn, when| {
        let filled: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM filler");
        assert_eq!(filled, [(101,)], "{when}");
        for n in 0..TABLES {
            assert_eq!(rows(conn, &table(n)), [], "{when}");
            let later = format!("later_{n}");
            assert_eq!(rows(conn, &later), [(n as i64, later.clone())], "{when}");
        }
    });
}

/// Tables and indexes made and dropped by one commit, whose `sqlite_schema` rows the log does not
/// have, are no reason to refuse the log.
#[test]
fn a_commit_that_makes_and_drops_tables_is_replayed() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE kept (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO kept VALUES (1, 'one')").unwrap();
    for begin in ["BEGIN", "BEGIN CONCURRENT"] {
        conn.execute(begin).unwrap();
        make_tables(&conn, "id INTEGER PRIMARY KEY, name TEXT UNIQUE");
        conn.execute("CREATE INDEX dropped ON kept (name)").unwrap();
        for n in 0..TABLES {
            conn.execute(format!("INSERT INTO {0} VALUES (1, '{0}')", table(n)))
                .unwrap();
        }
        conn.execute(format!("INSERT INTO kept VALUES (NULL, '{begin}')"))
            .unwrap();
        for n in 0..TABLES {
            conn.execute(format!("DROP TABLE {}", table(n))).unwrap();
        }
        conn.execute("DROP INDEX dropped").unwrap();
        conn.execute("COMMIT").unwrap();
    }
    drop(conn);
    check_over_reopens(db, |conn, when| {
        let names: Vec<_> = rows(conn, "kept")
            .into_iter()
            .map(|(_, name)| name)
            .collect();
        assert_eq!(names, ["one", "BEGIN", "BEGIN CONCURRENT"], "{when}");
    });
}

/// A table dropped and made again by one transaction, in the same row of `sqlite_schema`, by the
/// version before: the row it dropped came from the B-tree, so it is a new table.
#[test]
fn an_old_log_that_drops_a_table_and_makes_it_again_opens() {
    let mut db = database_with_pages();
    let conn = connect(&db);
    let make = "CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)";
    conn.execute(make).unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'before')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    drop(conn);
    db.restart();
    db.get_mvcc_store().set_next_table_id_for_testing(-100);
    let conn = connect(&db);
    let rowid = |conn: &Arc<Connection>| -> Vec<(i64,)> {
        conn.exec_rows("SELECT rowid FROM sqlite_schema WHERE name = 'first'")
    };
    let before = rowid(&conn);
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP TABLE first").unwrap();
    conn.execute(make).unwrap();
    conn.execute("INSERT INTO first VALUES (2, 'after')")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(rowid(&conn), before);
    assert!(roots(&conn).contains(&("first".to_string(), -100)));
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(2, "after".to_string())], "{when}");
    });
}

/// The ids that a checkpoint kept for the log are forgotten by the next one that covers the
/// commits beside it.
#[test]
fn the_next_checkpoint_forgets_the_ids_logged_beside_the_last() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let id = root_page(&conn, "first") as i32;
    let writer = connect(&db);
    checkpoint_beside(&db, move || {
        writer
            .execute("INSERT INTO first VALUES (1, 'beside')")
            .unwrap();
    });
    let kept = vec![(id, root_page(&conn, "first") as u32)];
    assert_eq!(logged_roots(&conn), Some((replay_boundary(&conn), kept)));
    conn.execute("INSERT INTO first VALUES (2, 'after')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(logged_roots(&conn), Some((replay_boundary(&conn), vec![])));
    drop(conn);
    check_over_reopens(db, |conn, when| {
        let expected = [(1, "beside".to_string()), (2, "after".to_string())];
        assert_eq!(rows(conn, "first"), expected, "{when}");
    });
}

/// A commit that is still in flight as the next checkpoint begins holds its snapshot back, below
/// the publication that the commit did not see: that checkpoint keeps the id the commit logged.
#[test]
fn a_checkpoint_below_a_commit_in_flight_keeps_the_id_the_commit_logged() {
    let db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let writer = connect(&db);
    let in_flight = Arc::new(Mutex::new(None));
    let parked = in_flight.clone();
    checkpoint_beside(&db, move || {
        conn.execute("INSERT INTO first VALUES (1, 'beside')")
            .unwrap();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute("INSERT INTO first VALUES (2, 'in flight')")
            .unwrap();
        writer.set_yield_injector(Some(Arc::new(ParkOnceAt(
            CommitYieldPoint::LogRecordPrepared,
            AtomicBool::new(false),
        ))));
        let mut commit = writer.prepare("COMMIT").unwrap();
        assert!(matches!(commit.step(), Ok(StepResult::Yield)));
        *parked.lock().unwrap() = Some(commit);
    });
    let conn = connect(&db);
    let (cutoff, kept) = logged_roots(&conn).unwrap();
    assert_eq!(kept.len(), 1);
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let next = replay_boundary(&conn);
    assert!(next > cutoff, "{next} is not above {cutoff}");
    assert_eq!(logged_roots(&conn), Some((next, kept)));
    let mut commit = in_flight.lock().unwrap().take().unwrap();
    commit.run_ignore_rows().unwrap();
    drop((commit, conn));
    check_over_reopens(db, |conn, when| {
        let expected = [(1, "beside".to_string()), (2, "in flight".to_string())];
        assert_eq!(rows(conn, "first"), expected, "{when}");
    });
}

/// `first` is written and dropped beside the checkpoint that gives it a root page, and `second`
/// made. The next checkpoint, still below the publication, destroys the one's B-tree and makes the
/// other's: what it keeps names `second` alone, which may have the page of `first`.
#[test]
fn a_checkpoint_that_destroys_a_table_forgets_the_id_it_was_logged_by() {
    let db = database_with_pages();
    let conn = connect(&db);
    let create = |name| format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY, name TEXT)");
    conn.execute(create("first")).unwrap();
    let id_of_second = root_page(&conn, "first") as i32 - 1;
    let second = create("second");
    checkpoint_beside(&db, move || {
        conn.execute("INSERT INTO first VALUES (1, 'first')")
            .unwrap();
        conn.execute("DROP TABLE first").unwrap();
        conn.execute(second).unwrap();
        assert_eq!(root_page(&conn, "second"), i64::from(id_of_second));
    });
    let conn = connect(&db);
    let writer = connect(&db);
    checkpoint_beside(&db, move || {
        writer
            .execute("INSERT INTO second VALUES (2, 'second')")
            .unwrap();
    });
    let kept = vec![(id_of_second, root_page(&conn, "second") as u32)];
    assert_eq!(logged_roots(&conn), Some((replay_boundary(&conn), kept)));
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert!(conn.prepare("SELECT * FROM first").is_err(), "{when}");
        assert_eq!(rows(conn, "second"), [(2, "second".to_string())], "{when}");
    });
}

/// The file still has the id of `first` for a log that has no entry left. A table made after the
/// reopen does not get that id: its entries would be read as those of `first`.
#[test]
fn an_id_kept_for_the_log_is_not_given_to_another_table_after_a_reopen() {
    let mut db = database_with_pages();
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'first')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(logged_roots(&conn).unwrap().1.len(), 1);
    drop(conn);
    db.restart();
    let conn = connect(&db);
    conn.execute("CREATE TABLE second (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO second VALUES (2, 'second')")
        .unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert_eq!(rows(conn, "first"), [(1, "first".to_string())], "{when}");
        assert_eq!(rows(conn, "second"), [(2, "second".to_string())], "{when}");
    });
}

/// VACUUM gives the tables other root pages, and leaves the row with the old ones behind.
#[test]
fn a_vacuum_does_not_copy_the_root_pages_kept_for_the_log() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(
        DatabaseOpts::new()
            .with_experimental_mvcc_passive_checkpoint(true)
            .with_vacuum(true),
    );
    let conn = connect(&db);
    for name in ["first", "second"] {
        conn.execute(format!(
            "CREATE TABLE {name} (id INTEGER PRIMARY KEY, name TEXT)"
        ))
        .unwrap();
        conn.execute(format!("INSERT INTO {name} VALUES (1, '{name}')"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(logged_roots(&conn).unwrap().1.len(), 2);
    conn.execute("DROP TABLE first").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("VACUUM").unwrap();
    assert_eq!(logged_roots(&conn), None);
    conn.execute("INSERT INTO second VALUES (2, 'more')")
        .unwrap();
    drop(conn);
    check_over_reopens(db, |conn, when| {
        assert!(conn.prepare("SELECT * FROM first").is_err(), "{when}");
        let expected = [(1, "second".to_string()), (2, "more".to_string())];
        assert_eq!(rows(conn, "second"), expected, "{when}");
    });
}

/// A commit takes its timestamp under the clock's lock. The publication holds it in every mode, as
/// commits run beside a TRUNCATE too: one with a timestamp above it has seen the root pages.
#[test]
fn a_checkpoint_of_every_mode_publishes_under_the_clocks_lock() {
    for mode in ["PASSIVE", "TRUNCATE", "RESTART"] {
        let db = database_with_pages();
        let conn = connect(&db);
        conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        let store = db.get_mvcc_store();
        let reached = Arc::new(Mutex::new(Vec::new()));
        let (at, of) = (reached.clone(), Arc::downgrade(&store));
        *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |point| {
            let locked = of.upgrade().unwrap().clock_is_locked_for_testing();
            at.lock().unwrap().push((point, locked));
        })));
        conn.execute(format!("PRAGMA wal_checkpoint({mode})"))
            .unwrap();
        *store.publish_hook.lock().unwrap() = None;
        let expected =
            [PublishPoint::RootsBound, PublishPoint::SchemaRowsPatched].map(|point| (point, true));
        assert_eq!(*reached.lock().unwrap(), expected, "{mode}");
    }
}

/// Appends a frame to the log of `db`, which is closed and opened again: as `ops` say, each with
/// the table's id, the rowid, the row and whether it deletes it.
fn reopen_with_frame(
    db: &mut MvccTestDbNoConn,
    ops: &[(i64, i64, ImmutableRecord, bool)],
) -> turso_core::Result<()> {
    let store = db.get_mvcc_store();
    let io = db.get_db().io.clone();
    let file = store.get_logical_log_file();
    let c = file.truncate(0, Completion::new_trunc(|_| {})).unwrap();
    io.wait_for_completion(c).unwrap();
    let commit_ts = 1u64 << 40;
    let at = Some(TxTimestampOrID::Timestamp(commit_ts));
    let versions: Vec<_> = ops
        .iter()
        .map(|(table_id, rowid, record, deletes)| {
            let id = RowID::new(MVTableId::from(*table_id), RowKey::Int(*rowid));
            let row = Row::new_table_row(id.clone(), record.as_blob()).unwrap();
            let (begin, end) = if *deletes { (None, at) } else { (at, None) };
            (id, RowVersion::new(1, begin, end, row.data, false))
        })
        .collect();
    let mut log = LogicalLog::new(file.clone(), io.clone(), None);
    let c = log
        .log_tx(LogRecord::for_test(commit_ts, &versions, None))
        .unwrap();
    io.wait_for_completion(c).unwrap();
    drop((log, file, store));
    db.restart_result()
}

fn text_record(text: &str) -> ImmutableRecord {
    ImmutableRecord::from_values(&[Value::Text(Text::new(text.to_string()))], 1).unwrap()
}

/// `first` was altered beside the checkpoint that gave it its root page, by the version before: the
/// log has the id it was made with again. It cannot be told from a table made anew in its place, so
/// the log is refused. Read as a new table, it would have none of the rows of `first`.
#[test]
fn an_old_log_that_does_not_say_whether_a_table_is_a_new_one_is_refused() {
    let mut db = database_with_pages();
    let conn = connect(&db);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let rowid: Vec<(i64,)> =
        conn.exec_rows("SELECT rowid FROM sqlite_schema WHERE name = 'filler'");
    drop(conn);
    let sql = "CREATE TABLE filler (id INTEGER PRIMARY KEY, text TEXT, more TEXT)";
    let text = |text: &str| Value::Text(Text::new(text.to_string()));
    let row = [
        text("table"),
        text("filler"),
        text("filler"),
        Value::from_i64(-100),
        text(sql),
    ];
    let row = ImmutableRecord::from_values(&row, row.len()).unwrap();
    let error = reopen_with_frame(&mut db, &[(-1, rowid[0].0, row, false)]).unwrap_err();
    assert!(
        matches!(&error, LimboError::Corrupt(why) if why.contains("does not say whether they are the same")),
        "{error}"
    );
}

/// An entry whose id neither the log nor the file says anything of is an error: replayed, its row
/// would be in no table, and the next checkpoint would find no root page for it.
#[test]
fn a_log_entry_of_no_table_is_refused() {
    for id in [FIRST_TABLE_ID - 500, -500] {
        let mut db = database_with_pages();
        connect(&db)
            .execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let error = reopen_with_frame(&mut db, &[(id, 1, text_record("lost"), false)]).unwrap_err();
        assert!(
            matches!(&error, LimboError::Corrupt(why) if why.contains("of which table or index")),
            "{error}"
        );
    }
}

/// Versions that wrote the rows of a frame in the order of their tables also logged those of a
/// table that the frame makes and drops, with the delete of its row in `sqlite_schema` alone.
/// Those rows are of no table, and the database opens.
#[test]
fn an_old_log_with_rows_of_a_table_its_commit_dropped_opens() {
    let mut db = database_with_pages();
    connect(&db)
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let ops = [
        (-500, 1, text_record("dropped"), false),
        (-1, 700, text_record(""), true),
    ];
    reopen_with_frame(&mut db, &ops).unwrap();
    let count: Vec<(i64,)> = connect(&db).exec_rows("SELECT count(*) FROM filler");
    assert_eq!(count, [(60,)]);
}

/// When a checkpoint runs, seen from the transaction that changes the schema.
#[derive(Debug, Clone, Copy)]
enum Moment {
    /// Before the instruction of the statement with this number. If it has fewer, between the
    /// statement and the commit.
    Instruction(usize),
    /// At a point of the commit.
    Commit(CommitYieldPoint),
}

/// Runs `run` before the instruction of `conn` with the number `at`, counted from now.
/// `set_progress_handler(0, None)` ends it.
fn before_instruction(conn: &Connection, at: usize, run: impl Fn() + Send + Sync + 'static) {
    let seen = AtomicUsize::new(0);
    conn.set_progress_handler(
        1,
        Some(Box::new(move || {
            if seen.fetch_add(1, Ordering::SeqCst) == at {
                run();
            }
            false
        })),
    );
}

/// A checkpoint gives a table its root page at every moment of a transaction that changes the
/// schema: before each instruction of a statement, after it, and at the points of the commit. For
/// each moment `make` makes a table, by the name it is given. `change` gives that statement, and
/// one that the transaction runs after it. After the commit, `check` is given the connection, the
/// table's name and the moment. It has to leave as many tables as there were: with one more, a
/// statement can have more instructions. Returns the name of the last table.
fn checkpoint_at_every_moment(
    db: &MvccTestDbNoConn,
    make: impl Fn(&Arc<Connection>, &str),
    change: impl Fn(&str) -> [String; 2],
    check: impl Fn(&Arc<Connection>, &str, &str),
) -> String {
    let conn = connect(db);
    let checkpointer = connect(db);
    let ran = Arc::new(AtomicUsize::new(0));
    let checkpoints = ran.clone();
    let checkpoint = move || {
        checkpointer
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
        checkpoints.fetch_add(1, Ordering::SeqCst);
    };
    let of_commit = [
        CommitYieldPoint::CommitValidation,
        CommitYieldPoint::BuildLogRecordStart,
        CommitYieldPoint::LogRecordPrepared,
        CommitYieldPoint::BeforeGlobalHeaderUpdate,
        CommitYieldPoint::BeforeFinishCommittedTx,
    ];
    let mut name = String::new();
    let mut turn = 0;
    for begin in ["BEGIN", "BEGIN CONCURRENT"] {
        let instructions = (0..).map(Moment::Instruction);
        for moment in of_commit
            .map(Moment::Commit)
            .into_iter()
            .chain(instructions)
        {
            name = table(turn);
            turn += 1;
            make(&conn, &name);
            // The transaction has its snapshot before the checkpoint.
            conn.execute(begin).unwrap();
            rows(&conn, &name);
            let before = ran.load(Ordering::SeqCst);
            let has_run = || ran.load(Ordering::SeqCst) > before;
            if let Moment::Instruction(at) = moment {
                before_instruction(&conn, at, checkpoint.clone());
            }
            let [change, after_it] = change(&name);
            conn.execute(change).unwrap();
            conn.set_progress_handler(0, None);
            conn.execute(after_it).unwrap();
            let is_last = match moment {
                Moment::Instruction(at) if !has_run() => {
                    assert!(at > 10, "the statement has {at} instructions");
                    checkpoint();
                    true
                }
                Moment::Instruction(_) => false,
                Moment::Commit(point) => {
                    let park = ParkOnceAt(point, AtomicBool::new(false));
                    conn.set_yield_injector(Some(Arc::new(park)));
                    false
                }
            };
            let mut commit = conn.prepare("COMMIT").unwrap();
            loop {
                match commit.step().unwrap() {
                    StepResult::Yield if !has_run() => checkpoint(),
                    StepResult::Yield => {}
                    StepResult::IO => db.get_db().io.step().unwrap(),
                    StepResult::Done => break,
                    other => panic!("{other:?}"),
                }
            }
            drop(commit);
            if let Moment::Commit(_) = moment {
                conn.set_yield_injector(None);
            }
            let when = format!("{begin}, a checkpoint at {moment:?}");
            assert!(has_run(), "{when}: the commit does not reach it");
            check(&conn, &name, &when);
            if is_last {
                break;
            }
        }
    }
    name
}

/// A table with one row, which has the table's name.
fn make_table_with_a_row(conn: &Arc<Connection>, name: &str) {
    conn.execute(format!(
        "CREATE TABLE {name} (id INTEGER PRIMARY KEY, name TEXT, spare TEXT)"
    ))
    .unwrap();
    conn.execute(format!("INSERT INTO {name} VALUES (1, '{name}', 'spare')"))
        .unwrap();
}

/// Changes a table while a checkpoint gives it its root page, at every moment of the change, and
/// writes a second row to it. Reads both with `select` from the log, as a crash after the commit
/// leaves the files, and after the next checkpoint, which makes and destroys B-trees as the rows of
/// `sqlite_schema` say. `renamed` is the name the table has then.
fn check_a_table_changed_beside_a_checkpoint(
    change: impl Fn(&str) -> String,
    renamed: impl Fn(&str) -> String,
    select: impl Fn(&str) -> String,
) {
    let db = database_with_pages();
    let written = |name: &str| [(1, name.to_string()), (2, "after".to_string())];
    let before = std::cell::RefCell::new(None);
    let last = checkpoint_at_every_moment(
        &db,
        |conn, name| {
            if let Some(before) = before.take() {
                conn.execute(format!("DROP TABLE {before}")).unwrap();
            }
            make_table_with_a_row(conn, name);
        },
        |name| {
            let renamed = renamed(name);
            let insert = format!("INSERT INTO {renamed} (id, name) VALUES (2, 'after')");
            [change(name), insert]
        },
        |_, name, when| {
            let path = Path::new(db.path());
            let image = tempfile::TempDir::new().unwrap();
            copy_files(path.parent().unwrap(), image.path());
            let copy = image.path().join(path.file_name().unwrap());
            let crashed = open_file(copy.to_str().unwrap()).unwrap();
            for (db, when) in [
                (&crashed, format!("{when}, after a crash")),
                (&db.get_db(), format!("{when}, after the next checkpoint")),
            ] {
                let conn = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                if !Arc::ptr_eq(db, &crashed) {
                    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
                }
                let read: Vec<(i64, String)> = conn.exec_rows(&select(name));
                assert_eq!(read, written(name), "{when}");
                assert_integrity_ok(&conn);
            }
            before.replace(Some(renamed(name)));
        },
    );
    check_over_reopens(db, |conn, when| {
        let read: Vec<(i64, String)> = conn.exec_rows(&select(&last));
        assert_eq!(read, written(&last), "{when}");
    });
}

/// A table altered while a checkpoint gives it its root page keeps its rows. The statement reads
/// the row of `sqlite_schema` with the id the table was made with, and can write it back after the
/// checkpoint has put the root page there.
#[test]
fn a_table_altered_as_a_checkpoint_gives_it_a_page_keeps_its_rows() {
    check_a_table_changed_beside_a_checkpoint(
        |name| format!("ALTER TABLE {name} ADD COLUMN more TEXT"),
        str::to_string,
        |name| format!("SELECT id, name FROM {name} WHERE more IS NULL"),
    );
}

#[test]
fn a_table_renamed_as_a_checkpoint_gives_it_a_page_keeps_its_rows() {
    check_a_table_changed_beside_a_checkpoint(
        |name| format!("ALTER TABLE {name} RENAME TO {name}_renamed"),
        |name| format!("{name}_renamed"),
        |name| format!("SELECT id, name FROM {name}_renamed"),
    );
}

#[test]
fn a_column_renamed_as_a_checkpoint_gives_its_table_a_page_keeps_its_values() {
    check_a_table_changed_beside_a_checkpoint(
        |name| format!("ALTER TABLE {name} RENAME COLUMN spare TO kept"),
        str::to_string,
        |name| format!("SELECT id, name FROM {name} WHERE kept = 'spare' OR id = 2"),
    );
}

/// This one also writes every row of the table.
#[test]
fn a_column_dropped_as_a_checkpoint_gives_its_table_a_page_leaves_the_others() {
    check_a_table_changed_beside_a_checkpoint(
        |name| format!("ALTER TABLE {name} DROP COLUMN spare"),
        str::to_string,
        |name| format!("SELECT * FROM {name}"),
    );
}

#[test]
fn an_index_made_as_a_checkpoint_gives_its_table_a_page_has_its_rows() {
    check_a_table_changed_beside_a_checkpoint(
        |name| format!("CREATE INDEX {name}_by_name ON {name} (name)"),
        str::to_string,
        |name| format!("SELECT id, name FROM {name} WHERE name IN ('{name}', 'after') ORDER BY id"),
    );
}

/// The publication binds the root page to the id, then puts it into the row of `sqlite_schema`, and
/// then into the shared schema. An ALTER TABLE held before each of its instructions in turn goes on
/// between two of these steps, up to its end: the table keeps its rows, and its page is not taken
/// for one of a dropped table.
#[test]
fn a_table_altered_between_the_steps_of_a_publication_keeps_its_rows() {
    let db = database_with_pages();
    let mut turn = 0;
    for step in [PublishPoint::RootsBound, PublishPoint::SchemaRowsPatched] {
        for at in 0.. {
            let name = table(turn);
            turn += 1;
            let conn = connect(&db);
            make_table_with_a_row(&conn, &name);
            conn.execute("BEGIN").unwrap();
            rows(&conn, &name);
            let (held, is_held) = mpsc::channel();
            let (go_on, goes_on) = mpsc::channel();
            let (ended, has_ended) = mpsc::channel();
            let goes_on = Mutex::new(goes_on);
            before_instruction(&conn, at, move || {
                held.send(()).unwrap();
                goes_on.lock().unwrap().recv().unwrap();
            });
            let alter = format!("ALTER TABLE {name} ADD COLUMN more TEXT");
            let altering = std::thread::spawn(move || {
                conn.execute(alter).unwrap();
                // Ends the handler, and `held` with it.
                conn.set_progress_handler(0, None);
                ended.send(()).unwrap();
                conn
            });
            let is_last = is_held.recv().is_err();
            let when = format!("{step:?}, the statement goes on at instruction {at}");
            if !is_last {
                let store = db.get_mvcc_store();
                *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |point| {
                    if point == step {
                        go_on.send(()).unwrap();
                        has_ended
                            .recv_timeout(Duration::from_secs(30))
                            .expect("the statement waits for the publication");
                    }
                })));
                connect(&db)
                    .execute("PRAGMA wal_checkpoint(PASSIVE)")
                    .unwrap();
                *store.publish_hook.lock().unwrap() = None;
            }
            let conn = altering.join().unwrap();
            // At the later step the statement can have ended the old version with no new one yet.
            let dropped = db.get_db().clone_schema().dropped_root_pages.clone();
            let is_listed = dropped.contains(&root_page(&conn, &name));
            assert!(step != PublishPoint::RootsBound || !is_listed, "{when}");
            conn.execute("COMMIT").unwrap();
            // The checkpoint freed the page of the table of the last turn, and could take it for
            // this one: what the schema of the transaction said of it is not true any more.
            let dropped = db.get_db().clone_schema().dropped_root_pages.clone();
            assert!(is_last || dropped.is_empty(), "{when}: {dropped:?}");
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            assert_eq!(rows(&conn, &name), [(1, name.clone())], "{when}");
            assert_integrity_ok(&conn);
            conn.execute(format!("DROP TABLE {name}")).unwrap();
            if is_last {
                assert!(at > 10, "the statement has {at} instructions");
                break;
            }
        }
    }
}

/// A connection that takes over the shared schema before the publication has patched it finds the
/// root pages itself, and with them the names of the tables that are looked up by root page.
#[test]
fn a_schema_adopted_during_a_publication_names_a_table_by_its_root_page() {
    let db = database_with_pages();
    let adopting = connect(&db);
    let _: Vec<(i64,)> = adopting.exec_rows("SELECT count(*) FROM filler");
    let conn = connect(&db);
    make_table_with_a_row(&conn, "first");
    let id = root_page(&conn, "first");
    let seen = Arc::new(Mutex::new(None));
    let sees = seen.clone();
    let store = db.get_mvcc_store();
    *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |reached| {
        if reached == PublishPoint::RootsBound {
            adopting.prepare("SELECT id FROM first").unwrap();
            *sees.lock().unwrap() = Some(adopting.current_schema());
        }
    })));
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    *store.publish_hook.lock().unwrap() = None;
    let schema = seen.lock().unwrap().take().unwrap();
    let page = root_page(&conn, "first");
    assert!(id < 0 && page > 0, "{id} and {page}");
    assert_eq!(schema.table_name_for_root_page(page), Some("first"));
    assert_eq!(schema.table_name_for_root_page(id), None);
}

/// An ALTER TABLE that writes the row of `sqlite_schema` between two steps of a publication: the
/// version it ends has the id, and the new one the root page. Its commit has to wait for the
/// publication, which makes the two alike. Taken for a DROP of the one and a CREATE of the other,
/// the rows written after the ALTER would be missing in the log.
#[test]
fn a_commit_waits_for_the_publication_that_its_alter_table_ran_into() {
    let db = database_with_pages();
    let conn = connect(&db);
    make_table_with_a_row(&conn, "first");
    conn.execute("BEGIN").unwrap();
    rows(&conn, "first");
    let committing = Arc::new(Mutex::new(None));
    let started = committing.clone();
    let store = db.get_mvcc_store();
    *store.publish_hook.lock().unwrap() = Some(PublishHook(Box::new(move |reached| {
        if reached != PublishPoint::RootsBound {
            return;
        }
        conn.execute("ALTER TABLE first DROP COLUMN spare").unwrap();
        conn.execute("INSERT INTO first VALUES (2, 'after')")
            .unwrap();
        let (committed, has_committed) = mpsc::channel();
        let conn = conn.clone();
        *started.lock().unwrap() = Some(std::thread::spawn(move || {
            conn.execute("COMMIT").unwrap();
            let _ = committed.send(());
        }));
        let waited = has_committed.recv_timeout(Duration::from_millis(200));
        assert!(waited.is_err(), "the commit did not wait");
    })));
    connect(&db)
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    *store.publish_hook.lock().unwrap() = None;
    let committing = committing.lock().unwrap().take().unwrap();
    committing.join().unwrap();
    drop(store);
    // What the log has of it is all that the reopen reads: there was no checkpoint since.
    check_over_reopens(db, |conn, when| {
        let expected = [(1, "first".to_string()), (2, "after".to_string())];
        assert_eq!(rows(conn, "first"), expected, "{when}");
    });
}

fn assert_integrity_ok_when(conn: &Arc<Connection>, database: &str, when: &str) {
    let result: Vec<(String,)> = conn.exec_rows(&format!("PRAGMA {database}.integrity_check"));
    assert_eq!(result, [("ok".to_string(),)], "{when}");
}

/// The shared schema of `db` has the root page of `table`, not the id it was made with.
fn assert_shares_the_root_page(db: &Database, table: &str, when: &str) {
    let schema = db.clone_schema();
    let root_page = schema
        .get_btree_table(NamespaceId::ROOT, table)
        .unwrap()
        .root_page;
    assert!(root_page > 0, "{when}: {root_page}");
}

/// The page of a table dropped while a checkpoint gives it one is in the file until the next
/// checkpoint frees it, and `PRAGMA integrity_check` knows that.
#[test]
fn the_page_of_a_table_dropped_as_a_checkpoint_gives_it_one_is_accounted_for() {
    let db = database_with_pages();
    let is_gone = |conn: &Arc<Connection>, name: &str, when: &str| {
        let select = format!("SELECT * FROM {name}");
        assert!(conn.prepare(select).is_err(), "{when}");
    };
    let last = checkpoint_at_every_moment(
        &db,
        |conn, name| {
            make_table_with_a_row(conn, name);
            conn.execute(format!("CREATE INDEX {name}_by_name ON {name} (name)"))
                .unwrap();
        },
        |name| {
            let insert = "INSERT INTO filler (text) VALUES ('beside')";
            [format!("DROP TABLE {name}"), insert.to_string()]
        },
        |_, name, when| {
            let conn = connect(&db);
            is_gone(&conn, name, when);
            assert_integrity_ok_when(&conn, "main", when);
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            assert_integrity_ok_when(&conn, "main", when);
        },
    );
    check_over_reopens(db, |conn, when| is_gone(conn, &last, when));
}

/// The transaction changes another table. The schema that it shares when it commits has the root
/// page the table got meanwhile, so the page is accounted for when the connection drops the table,
/// or one that starts with that schema.
#[test]
fn a_schema_change_beside_a_checkpoint_does_not_take_back_a_root_page() {
    let db = database_with_pages();
    connect(&db)
        .execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
        .unwrap();
    checkpoint_at_every_moment(
        &db,
        |conn, name| {
            // The statement is the same in each turn.
            conn.execute("DROP TABLE other").unwrap();
            conn.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
                .unwrap();
            make_table_with_a_row(conn, name);
            make_table_with_a_row(conn, &format!("{name}_2"));
        },
        |_| {
            let change = "ALTER TABLE other ADD COLUMN more TEXT";
            [change, "INSERT INTO other (more) VALUES ('')"].map(String::from)
        },
        |conn, name, when| {
            assert_shares_the_root_page(&db.get_db(), name, when);
            db.connect().execute(format!("DROP TABLE {name}")).unwrap();
            assert_integrity_ok_when(&db.connect(), "main", when);
            conn.execute(format!("DROP TABLE {name}_2")).unwrap();
            assert_integrity_ok_when(conn, "main", when);
        },
    );
}

/// The same for an attached database, whose schema is shared on another path.
#[test]
fn a_schema_change_of_an_attached_database_does_not_take_back_a_root_page() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(
        DatabaseOpts::new()
            .with_experimental_mvcc_passive_checkpoint(true)
            .with_attach(true),
    );
    let aux_dir = tempfile::TempDir::new().unwrap();
    let path = aux_dir.path().join("aux.db");
    // ATTACH takes this one, which has passive checkpoints.
    let aux = open_file(path.to_str().unwrap()).unwrap();
    let attached = || {
        let conn = connect(&db);
        conn.execute(format!("ATTACH '{}' AS aux", path.display()))
            .unwrap();
        conn
    };
    let conn = attached();
    conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
    for name in ["other", "first"] {
        conn.execute(format!(
            "CREATE TABLE aux.{name} (id INTEGER PRIMARY KEY, name TEXT)"
        ))
        .unwrap();
    }
    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE aux.other ADD COLUMN more TEXT")
        .unwrap();
    attached()
        .execute("PRAGMA aux.wal_checkpoint(PASSIVE)")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_shares_the_root_page(&aux, "first", "attached");
    attached().execute("DROP TABLE aux.first").unwrap();
    assert_integrity_ok_when(&attached(), "aux", "dropped after the commit");
}
