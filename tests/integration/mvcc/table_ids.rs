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
use std::sync::{Arc, Mutex};
use turso_core::io::PlatformIO;
use turso_core::mvcc::database::checkpoint::CheckpointYieldPoint;
use turso_core::mvcc::database::{FIRST_TABLE_ID, MAX_ROOT_PAGE};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenFlags, SessionRole,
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
    let checkpointer = db.connect();
    let injector = Arc::new(AfterSnapshot(Mutex::new(Some(Box::new(beside)))));
    checkpointer.set_yield_injector(Some(injector.clone()));
    checkpointer
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    checkpointer.set_yield_injector(None);
    assert!(
        injector.0.lock().unwrap().is_none(),
        "the checkpoint did not reach the point"
    );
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
/// each: the row is logged under the id its table was made with, as the table has no page yet, and
/// the reopened database does not replay the row of `sqlite_schema` that says the id. If ids and
/// pages can be the same number, the row lands in the table that was given that page, without an
/// error.
#[test]
fn a_row_committed_beside_a_checkpoint_is_in_no_other_table_after_a_reopen() {
    let mut db = database_with_pages();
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
    db.restart();
    let conn = db.connect();
    let of_others: Vec<_> = (0..TABLES)
        .flat_map(|n| {
            let rows = rows(&conn, &table(n));
            rows.into_iter().map(move |(_, of)| (table(n), of))
        })
        .filter(|(table, of)| table != of)
        .collect();
    assert_eq!(of_others, [], "(table, the table its row was written to)");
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
/// round, and the database goes on. A checkpoint and a reopen free the ids.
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
    assert_eq!(rows(&conn, "last"), [(1, "one".to_string())]);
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

/// `first` was altered beside the checkpoint that gave it its root page, by the version before: the
/// log has the id it was made with again. It cannot be told from a table made anew in its place, so
/// the log is refused. Read as a new table, it would have none of the rows of `first`.
#[test]
fn an_old_log_that_does_not_say_whether_a_table_is_a_new_one_is_refused() {
    let mut db = database_with_pages();
    db.get_mvcc_store().set_next_table_id_for_testing(-100);
    let conn = connect(&db);
    conn.execute("CREATE TABLE first (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO first VALUES (1, 'before')")
        .unwrap();
    checkpoint_beside(&db, move || {
        conn.execute("ALTER TABLE first ADD COLUMN more TEXT")
            .unwrap();
    });
    let error = db.restart_result().unwrap_err();
    assert!(
        matches!(&error, LimboError::Corrupt(why) if why.contains("does not say whether they are the same")),
        "{error}"
    );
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
