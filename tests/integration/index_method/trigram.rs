//! The `trigram` index method: `code_match` returns the same rows through the index as a plain
//! scan does, whatever was inserted, updated and deleted before, and in how many statements.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use core_tester::common::rng_from_time_or_env;
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::common::{limbo_exec_rows_fallible, ExecRows, TempDatabase};

const TABLE: &str = "CREATE TABLE docs (path TEXT, text TEXT)";
const INDEX: &str = "CREATE INDEX docs_by_trigram ON docs USING trigram (text)";

/// Pieces of texts: words, code, a multi-byte letter, and line ends.
const PIECES: &[&str] = &[
    "fn main() {",
    "let x = 1;",
    "let y = 22;",
    "struct Foo",
    "impl Foo for Bar",
    "hello world",
    "Hello",
    "café",
    "abc",
    "abcd",
    "bcd",
    "}",
    " ",
    "\n",
    "\n",
];

/// Expressions of every kind the planner meets: literals, classes, alternations, repetitions,
/// anchors, flags, ones with no trigram and ones nothing matches.
const PATTERNS: &[&str] = &[
    r"fn\s+main",
    r"(?i)foo",
    r"abc",
    r"ab.d",
    r"x = [0-9]",
    r"^let",
    r"(?m)^impl",
    r"(hello|world)",
    r"café",
    r"[^a]bc",
    r"zzz",
    r".",
    r"struct \w+",
    r"y = 2+;",
    r"(?s)main.*Bar",
    r"o w",
    r"\bfor\b",
    r"[A-Z]ello",
];

fn random_text(rng: &mut ChaCha8Rng) -> String {
    (0..rng.next_u32() % 8)
        .map(|_| PIECES[rng.next_u32() as usize % PIECES.len()])
        .collect()
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn matching(conn: &Arc<turso_core::Connection>, pattern: &str) -> Vec<String> {
    let rows: Vec<(String,)> = conn.exec_rows(&format!(
        "SELECT path FROM docs WHERE code_match(text, {}) ORDER BY path",
        quoted(pattern)
    ));
    rows.into_iter().map(|(path,)| path).collect()
}

/// Applies a random history to a table with the index and to one without: inserts of one text
/// and of many in one statement, rewrites, a replacement of a row the same statement added, and
/// deletions. Every expression gives the same rows from both.
fn the_index_agrees_with_a_plain_scan(
    plain: &Arc<turso_core::Connection>,
    indexed: &Arc<turso_core::Connection>,
    steps: u32,
) {
    the_index_agrees_with_a_plain_scan_merging(plain, indexed, steps, None);
}

/// [`the_index_agrees_with_a_plain_scan`], with `OPTIMIZE INDEX` run every `merge_every` steps.
fn the_index_agrees_with_a_plain_scan_merging(
    plain: &Arc<turso_core::Connection>,
    indexed: &Arc<turso_core::Connection>,
    steps: u32,
    merge_every: Option<u32>,
) {
    let (mut seeds, _) = rng_from_time_or_env();
    let seed = seeds.next_u64();
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut next_path = 0u32;
    let mut present: Vec<u32> = Vec::new();
    for step in 1..=steps {
        let statement = match rng.next_u32() % 6 {
            0 | 1 if !present.is_empty() => {
                let path = present[rng.next_u32() as usize % present.len()];
                format!(
                    "UPDATE docs SET text = {} WHERE path = 'p{path}'",
                    quoted(&random_text(&mut rng))
                )
            }
            2 if !present.is_empty() => {
                let index = rng.next_u32() as usize % present.len();
                let path = present.swap_remove(index);
                format!("DELETE FROM docs WHERE path = 'p{path}'")
            }
            3 => {
                // A row added twice in one statement: the second replaces the first.
                next_path += 1;
                present.push(next_path);
                let rowid = 1_000_000 + next_path;
                format!(
                    "INSERT OR REPLACE INTO docs (rowid, path, text) VALUES ({rowid}, 'p{next_path}', {}), ({rowid}, 'p{next_path}', {})",
                    quoted(&random_text(&mut rng)),
                    quoted(&random_text(&mut rng))
                )
            }
            _ => {
                let rows: Vec<String> = (0..1 + rng.next_u32() % 5)
                    .map(|_| {
                        next_path += 1;
                        present.push(next_path);
                        format!("('p{next_path}', {})", quoted(&random_text(&mut rng)))
                    })
                    .collect();
                format!("INSERT INTO docs VALUES {}", rows.join(", "))
            }
        };
        plain.execute(&statement).unwrap();
        indexed.execute(&statement).unwrap();
        if merge_every.is_some_and(|every| step % every == 0) {
            indexed.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
        }

        if step % 5 == 0 || step == steps {
            for pattern in PATTERNS {
                assert_eq!(
                    matching(indexed, pattern),
                    matching(plain, pattern),
                    "seed {seed}, after {statement:?}: pattern {pattern}"
                );
            }
        }
    }
    let rows: Vec<(String,)> = indexed.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)], "seed {seed}");
}

#[turso_macros::test(mvcc)]
fn code_match_gives_the_same_rows_with_and_without_the_index(tmp_db: TempDatabase) {
    let builder = TempDatabase::builder()
        .with_opts(tmp_db.db_opts)
        .with_flags(tmp_db.db_flags)
        .with_init_sql(TABLE);
    let plain_db = builder.clone().build();
    let index_db = builder.build();
    let plain = plain_db.connect_limbo();
    let indexed = index_db.connect_limbo();
    indexed.execute(INDEX).unwrap();
    the_index_agrees_with_a_plain_scan(&plain, &indexed, 400);
}

/// With an IO that finishes nothing until it is stepped, and a cache of a few small pages, the
/// index's reads and writes are interrupted and entered again at every B-tree operation.
#[cfg(feature = "io_memory_yield")]
#[test]
fn code_match_gives_the_same_rows_when_every_io_waits() {
    use turso_sqlite::SqliteDialect;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, };

    let open = |name: &str| {
        let db = Database::open_file_with_flags(
            Arc::new(MemoryYieldIO::new()),
            name,
            OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
        conn.execute("PRAGMA page_size = 512").unwrap();
        conn.execute("PRAGMA cache_size = 12").unwrap();
        conn.execute(TABLE).unwrap();
        (db, conn)
    };
    let (_plain_db, plain) = open("trigram_plain.db");
    let (_index_db, indexed) = open("trigram_indexed.db");
    indexed.execute(INDEX).unwrap();
    the_index_agrees_with_a_plain_scan(&plain, &indexed, 250);
}

#[turso_macros::test]
fn a_query_with_code_match_reads_the_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let plan: Vec<(i64, i64, i64, String)> =
        conn.exec_rows("EXPLAIN QUERY PLAN SELECT path FROM docs WHERE code_match(text, 'abc')");
    assert!(
        plan.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX METHOD")),
        "{plan:?}"
    );
}

#[turso_macros::test]
fn an_index_made_after_the_rows_holds_them(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(
        "INSERT INTO docs VALUES ('a', 'fn main() {}'), ('b', 'struct Foo'), ('c', NULL), ('d', X'616263')",
    )
    .unwrap();
    conn.execute(INDEX).unwrap();
    assert_eq!(matching(&conn, r"fn\s+main"), vec!["a".to_string()]);
    assert_eq!(matching(&conn, r"(?i)FOO"), vec!["b".to_string()]);
    // A value that is not text, here a blob, is in no answer, as `code_match` gives it NULL.
    assert_eq!(
        matching(&conn, r"."),
        vec!["a".to_string(), "b".to_string()]
    );
}

/// A row whose value is not text is in no list, and leaves none behind: removed, or given a
/// text, it is as a row that always held what it holds now.
#[turso_macros::test]
fn a_row_that_is_not_text_is_never_indexed(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    conn.execute("INSERT INTO docs VALUES ('a', X'616263'), ('b', NULL), ('c', 'abc')")
        .unwrap();
    conn.execute("DELETE FROM docs WHERE path = 'a'").unwrap();
    assert_eq!(matching(&conn, "."), vec!["c".to_string()]);
    conn.execute("UPDATE docs SET text = 'abc' WHERE path = 'b'")
        .unwrap();
    assert_eq!(
        matching(&conn, "abc"),
        vec!["b".to_string(), "c".to_string()]
    );
    conn.execute("UPDATE docs SET text = NULL WHERE path = 'c'")
        .unwrap();
    conn.execute("DELETE FROM docs WHERE path = 'c'").unwrap();
    assert_eq!(matching(&conn, "."), vec!["b".to_string()]);
}

#[turso_macros::test]
fn an_expression_that_is_not_one_is_refused(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    conn.execute("INSERT INTO docs VALUES ('a', 'abc')")
        .unwrap();
    let query = "SELECT path FROM docs WHERE code_match(text, '(')";
    assert!(limbo_exec_rows_fallible(&tmp_db, &conn, query).is_err());
}

#[turso_macros::test]
fn an_index_takes_one_column_and_the_option_min_layer_only(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    assert!(conn
        .execute("CREATE INDEX two ON docs USING trigram (path, text)")
        .is_err());
    assert!(conn
        .execute("CREATE INDEX opt ON docs USING trigram (text) WITH (depth = 2)")
        .is_err());
    // The merge policy's smallest level, in texts, from 1 to 10,000,000.
    for refused in ["0", "-5", "'x'", "10000001", "1.5", "NULL"] {
        assert!(
            conn.execute(format!(
                "CREATE INDEX bad ON docs USING trigram (text) WITH (min_layer = {refused})"
            ))
            .is_err(),
            "min_layer = {refused} was taken"
        );
    }
    conn.execute("CREATE INDEX leveled ON docs USING trigram (text) WITH (min_layer = 100)")
        .unwrap();
}

/// The option sets the merge policy, and it is the index's after a reopen of the database: with a
/// smallest level of one text, the merged segment of eight and seven of one are of two levels and
/// merge no more, which the default level (everything under 10,000 texts is one) does not do.
#[test]
fn the_smallest_level_is_kept_by_the_index_across_a_reopen() {
    let tmp_db = mvcc_index_db("trigram-min-layer.db");
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute("CREATE INDEX docs_by_trigram ON docs USING trigram (text) WITH (min_layer = 1)")
        .unwrap();
    let insert = |conn: &Arc<turso_core::Connection>, n: u32| {
        conn.execute(format!(
            "INSERT INTO docs VALUES ('p{n}', 'text number {n} of the segments')"
        ))
        .unwrap();
    };
    for n in 0..8 {
        insert(&conn, n);
    }
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    for n in 8..15 {
        insert(&conn, n);
    }
    let path = tmp_db.path.clone();
    drop(conn);
    drop(tmp_db);
    let reopened = TempDatabase::builder()
        .with_db_path(&path)
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let conn = reopened.connect_limbo();
    // The option is in the index's definition.
    let sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'docs_by_trigram'");
    assert!(sql[0].0.contains("min_layer = 1"), "{}", sql[0].0);
    // And is the policy: counters count in debug builds only.
    #[cfg(debug_assertions)]
    {
        let examined = run_counting(&conn, "OPTIMIZE INDEX docs_by_trigram");
        // Seven segments of one text and one of eight are two levels: nothing to merge, and the
        // run reads the list of segments only.
        assert!(
            examined < 100,
            "the reopened index merged: {examined} entries examined"
        );
        // An eighth segment of one text makes a level of eight.
        insert(&conn, 15);
        let examined = run_counting(&conn, "OPTIMIZE INDEX docs_by_trigram");
        assert!(
            examined > 300,
            "eight segments of a level were not merged: {examined}"
        );
    }
}

/// A merge by the policy, with no setting to merge every segment, of segments checkpointed into
/// the B-tree ends, and the index answers as a plain scan does: its sources come in the order the
/// policy gives them, which is not their ids', and its cursors, shared by the readers of one
/// segment and the writes of the step, must find each entry wherever its key is.
#[test]
fn a_merge_by_the_policy_of_checkpointed_segments_ends_and_answers_as_before() {
    let tmp_db = mvcc_index_db("trigram-policy-checkpointed.db");
    let plain_db = TempDatabase::builder().with_init_sql(TABLE).build();
    let (indexed, plain) = (tmp_db.connect_limbo(), plain_db.connect_limbo());
    indexed.execute(TABLE).unwrap();
    indexed.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(77);
    let mut n = 0;
    for round in 0..3 {
        // Nine segments of a level, one of them of three texts, merged by the policy once
        // they are in the B-tree.
        for segment in 0..9 {
            let rows = if segment == 4 { 3 } else { 1 };
            let values: Vec<String> = (0..rows)
                .map(|_| {
                    n += 1;
                    format!("('p{n}', {})", quoted(&random_text(&mut rng)))
                })
                .collect();
            let statement = format!("INSERT INTO docs VALUES {}", values.join(", "));
            plain.execute(&statement).unwrap();
            indexed.execute(&statement).unwrap();
        }
        indexed.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        indexed
            .execute("OPTIMIZE INDEX docs_by_trigram")
            .unwrap_or_else(|err| panic!("round {round}: {err}"));
        for pattern in PATTERNS {
            assert_eq!(
                matching(&indexed, pattern),
                matching(&plain, pattern),
                "round {round}, pattern {pattern}"
            );
        }
    }
}

fn mvcc_index_db(name: &str) -> TempDatabase {
    TempDatabase::builder()
        .with_db_name(name)
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build()
}

/// Writers adding, rewriting and removing texts in concurrent transactions commit side by side:
/// each statement's segment and each tombstone are entries of their own.
#[test]
fn writers_commit_side_by_side_under_mvcc() {
    let tmp_db = mvcc_index_db("trigram-side-by-side.db");
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();
    first.execute(TABLE).unwrap();
    first.execute(INDEX).unwrap();
    first
        .execute("INSERT INTO docs VALUES ('a', 'fn main() {}'), ('b', 'struct Foo')")
        .unwrap();

    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    first
        .execute("INSERT INTO docs VALUES ('c', 'impl Foo for Bar')")
        .unwrap();
    second
        .execute("INSERT INTO docs VALUES ('d', 'hello world')")
        .unwrap();
    first
        .execute("UPDATE docs SET text = 'fn main() { hello }' WHERE path = 'a'")
        .unwrap();
    second.execute("DELETE FROM docs WHERE path = 'b'").unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();

    let reader = tmp_db.connect_limbo();
    assert_eq!(matching(&reader, "Foo"), vec!["c".to_string()]);
    assert_eq!(
        matching(&reader, "hello"),
        vec!["a".to_string(), "d".to_string()]
    );
    assert_eq!(matching(&reader, r"fn\s+main"), vec!["a".to_string()]);
}

#[cfg(feature = "io_memory_yield")]
fn rows_and_waits(
    conn: &Arc<turso_core::Connection>,
    io: &dyn turso_core::IO,
    query: &str,
) -> (usize, usize) {
    use turso_core::StepResult;

    let mut statement = conn.prepare(query).unwrap();
    let (mut rows, mut waits) = (0, 0);
    loop {
        match statement.step().unwrap() {
            StepResult::Row => rows += 1,
            StepResult::Done => return (rows, waits),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                waits += 1;
                io.step().unwrap();
            }
            StepResult::Interrupt | StepResult::Busy => panic!("{query} was interrupted"),
        }
    }
}

/// With a cache far smaller than the index, a query waits for IO about once per page it reads.
/// Returns the waits of a query for a word one text holds, and of one every text matches, in a
/// table of `texts` texts written in eight statements, so in eight segments.
#[cfg(feature = "io_memory_yield")]
fn waits_among(texts: usize) -> (usize, usize) {
    use turso_sqlite::SqliteDialect;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, };

    let io = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        &format!("trigram_reads_{texts}.db"),
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
    conn.execute("PRAGMA page_size = 512").unwrap();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(7);
    let per_statement = texts / 8;
    for batch in 0..8 {
        let rows: Vec<String> = (0..per_statement)
            .map(|n| {
                let words: Vec<String> = (0..12)
                    .map(|_| format!("w{}", rng.next_u32() % 5000))
                    .collect();
                format!("('p{batch}_{n}', '{}')", words.join(" "))
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("UPDATE docs SET text = text || ' needle' WHERE path = 'p3_5'")
        .unwrap();

    let query = |pattern: &str, expected_rows: usize| {
        let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
        conn.execute("PRAGMA cache_size = 12").unwrap();
        let (rows, waits) = rows_and_waits(
            &conn,
            io.as_ref(),
            &format!("SELECT path FROM docs WHERE code_match(text, '{pattern}')"),
        );
        assert_eq!(rows, expected_rows, "{pattern}");
        waits
    };
    (query("needle", 1), query("w", texts))
}

/// What a query costs follows the trigrams it names and what it returns, not the size of the
/// index: among eight times as many texts, a query for a word one text holds waits about as
/// often, while one every text matches waits several times as often.
#[cfg(feature = "io_memory_yield")]
#[test]
fn a_query_reads_only_its_trigrams_lists() {
    let (needle_small, every_small) = waits_among(400);
    let (needle_large, every_large) = waits_among(3200);
    // Each B-tree a query reads may be a level or two taller in the larger table, in each of
    // its eight segments' seeks.
    let taller = 8 * 6;
    assert!(
        needle_large <= needle_small + taller,
        "one text: {needle_small} waits among 400, {needle_large} among 3200"
    );
    assert!(
        every_large >= every_small * 4,
        "every text: {every_small} waits among 400, {every_large} among 3200"
    );
    assert!(
        needle_large * 10 < every_large,
        "{needle_large} against {every_large}"
    );
}

/// The same random history with `OPTIMIZE INDEX` run now and then, each merge in steps of a few
/// hundred bytes, so that it stops within its texts, within its lists and within a trigram:
/// merges change no answer.
#[cfg(feature = "test_helper")]
#[turso_macros::test(mvcc)]
fn merges_change_no_answer(tmp_db: TempDatabase) {
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(Some(300));
    let builder = TempDatabase::builder()
        .with_opts(tmp_db.db_opts)
        .with_flags(tmp_db.db_flags)
        .with_init_sql(TABLE);
    let plain_db = builder.clone().build();
    let index_db = builder.build();
    let plain = plain_db.connect_limbo();
    let indexed = index_db.connect_limbo();
    indexed.execute(INDEX).unwrap();
    the_index_agrees_with_a_plain_scan_merging(&plain, &indexed, 400, Some(9));
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(None);
}

/// Writers add, rewrite and remove texts between the steps of a merge under MVCC, each step
/// committing on its own: every answer after is a plain scan's.
#[cfg(feature = "test_helper")]
#[test]
fn writers_go_on_between_the_steps_of_a_merge() {
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(Some(200));
    let tmp_db = mvcc_index_db("trigram-merge-steps.db");
    let plain_db = TempDatabase::builder().with_init_sql(TABLE).build();
    let plain = plain_db.connect_limbo();
    let writer = tmp_db.connect_limbo();
    writer.execute(TABLE).unwrap();
    writer.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(11);
    let mut next = 0;
    let mut write = |rng: &mut ChaCha8Rng| {
        next += 1;
        let statement = match rng.next_u32() % 3 {
            0 if next > 3 => format!(
                "UPDATE docs SET text = {} WHERE path = 'p{}'",
                quoted(&random_text(rng)),
                rng.next_u32() % next
            ),
            1 if next > 3 => format!("DELETE FROM docs WHERE path = 'p{}'", rng.next_u32() % next),
            _ => format!(
                "INSERT INTO docs VALUES ('p{next}', {})",
                quoted(&random_text(rng))
            ),
        };
        plain.execute(&statement).unwrap();
        // As the steps of the merge do, in a concurrent transaction.
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer.execute(&statement).unwrap();
        writer.execute("COMMIT").unwrap();
    };
    // Twelve segments of a few texts each.
    for _ in 0..12 {
        for _ in 0..3 {
            write(&mut rng);
        }
    }
    let optimizer = tmp_db.connect_limbo();
    let mut optimize = optimizer.prepare("OPTIMIZE INDEX docs_by_trigram").unwrap();
    // Each write is a segment of its own, which a later merge takes: writing at every wait, the
    // run would never be done. The writes stop after forty.
    let mut waits = 0;
    loop {
        match optimize.step().unwrap() {
            turso_core::StepResult::Done => break,
            turso_core::StepResult::Row => {}
            _ => {
                waits += 1;
                assert!(waits < 100_000, "the merges never ended");
                if waits <= 40 {
                    write(&mut rng);
                }
                optimize.wait_io().unwrap();
            }
        }
    }
    assert!(waits > 40, "the merges took {waits} waits");
    let reader = tmp_db.connect_limbo();
    for pattern in PATTERNS {
        assert_eq!(
            matching(&reader, pattern),
            matching(&plain, pattern),
            "pattern {pattern}"
        );
    }
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(None);
}

/// After `OPTIMIZE INDEX` a query for a word one text holds seeks in one segment instead of
/// many, and waits for IO far less often.
#[cfg(feature = "io_memory_yield")]
#[test]
fn a_merged_index_is_read_in_fewer_seeks() {
    use turso_sqlite::SqliteDialect;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, };

    let io = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "trigram_merged_reads.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
    conn.execute("PRAGMA page_size = 512").unwrap();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(5);
    for statement in 0..16 {
        let rows: Vec<String> = (0..20)
            .map(|n| {
                let words: Vec<String> = (0..12)
                    .map(|_| format!("w{}", rng.next_u32() % 5000))
                    .collect();
                format!("('p{statement}_{n}', '{}')", words.join(" "))
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("UPDATE docs SET text = text || ' needle' WHERE path = 'p3_5'")
        .unwrap();
    let waits = || {
        let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
        conn.execute("PRAGMA cache_size = 12").unwrap();
        let (rows, waits) = rows_and_waits(
            &conn,
            io.as_ref(),
            "SELECT path FROM docs WHERE code_match(text, 'needle')",
        );
        assert_eq!(rows, 1);
        waits
    };
    let before = waits();
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let after = waits();
    assert!(
        after * 3 < before,
        "{before} waits in 17 segments, {after} merged"
    );
}

/// A merge drops the texts removed before it: neither their entries nor their numbers in the
/// lists are copied, so a query reads no more for them. Of 8,000 texts holding `gone`, all but
/// the 50 of the last statement are removed; merged, a query for it waits about as often as one
/// for `kept`, which only those 50 hold.
#[cfg(feature = "io_memory_yield")]
#[test]
fn a_merge_drops_the_texts_removed_before_it() {
    use turso_sqlite::SqliteDialect;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, };

    let io = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "trigram_dropped_reads.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
    conn.execute("PRAGMA page_size = 512").unwrap();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    for statement in 0..16 {
        let rows: Vec<String> = (0..500)
            .map(|n| {
                let kept = if statement == 15 && n < 50 {
                    " kept"
                } else {
                    ""
                };
                format!("('p{statement}_{n}', 'gone w{n}{kept}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("DELETE FROM docs WHERE text NOT LIKE '%kept%'")
        .unwrap();
    let waits = |pattern: &str| {
        let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
        conn.execute("PRAGMA cache_size = 12").unwrap();
        let (rows, waits) = rows_and_waits(
            &conn,
            io.as_ref(),
            &format!("SELECT path FROM docs WHERE code_match(text, '{pattern}')"),
        );
        assert_eq!(rows, 50, "{pattern}");
        waits
    };
    let before = waits("gone");
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let (gone, kept) = (waits("gone"), waits("kept"));
    assert!(
        gone * 2 < kept * 3,
        "merged, {gone} waits for gone against {kept} for kept ({before} for gone before)"
    );
}

/// A merge copies its texts within its step's budget too, not only its lists: with a budget of
/// one byte, each text copied and each removed is a step, so a merge of 400 texts yields between
/// steps at least 800 times.
#[cfg(feature = "test_helper")]
#[test]
fn a_merge_copies_texts_a_step_at_a_time() {
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(Some(1));
    let tmp_db = mvcc_index_db("trigram-step-budget.db");
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    for statement in 0..8 {
        let rows: Vec<String> = (0..50)
            .map(|n| format!("('p{statement}_{n}', 'abcd')"))
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    let mut optimize = conn.prepare("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let mut yields = 0;
    loop {
        match optimize.step().unwrap() {
            turso_core::StepResult::Done => break,
            turso_core::StepResult::Yield => {
                yields += 1;
                optimize.wait_io().unwrap();
            }
            turso_core::StepResult::Row => {}
            _ => optimize.wait_io().unwrap(),
        }
    }
    drop(optimize);
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(None);
    assert!(yields >= 800, "{yields} steps");
    assert_eq!(matching(&conn, "abcd").len(), 400);
}

/// A run of `OPTIMIZE INDEX` whose claim of a merge's segments commits after another run claimed
/// and merged them loses that commit, as each claim is one key both write (a materialized
/// conflict, Fekete et al., TODS 30(2), 2005), and goes on from what the other left. Both end,
/// every answer is a plain scan's, and the index merges on.
#[cfg(feature = "test_helper")]
#[test]
fn two_merging_at_once_claim_no_segment_twice() {
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(Some(200));
    let tmp_db = mvcc_index_db("trigram-two-merging.db");
    let plain_db = TempDatabase::builder().with_init_sql(TABLE).build();
    let plain = plain_db.connect_limbo();
    let writer = tmp_db.connect_limbo();
    writer.execute(TABLE).unwrap();
    writer.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(13);
    for n in 0..24 {
        let statement = format!(
            "INSERT INTO docs VALUES ('p{n}', {})",
            quoted(&random_text(&mut rng))
        );
        plain.execute(&statement).unwrap();
        writer.execute(&statement).unwrap();
        if n % 5 == 4 {
            let statement = format!("DELETE FROM docs WHERE path = 'p{}'", n - 2);
            plain.execute(&statement).unwrap();
            writer.execute(&statement).unwrap();
        }
    }
    let (first, second) = (tmp_db.connect_limbo(), tmp_db.connect_limbo());
    let ran = Arc::new(AtomicBool::new(false));
    turso_core::index_method::set_before_claiming_commit_for_test(Some(Box::new({
        let ran = ran.clone();
        move || {
            // A whole other run, between the first run's claim and its commit.
            second.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
            ran.store(true, Ordering::SeqCst);
        }
    })));
    first.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    assert!(
        ran.load(Ordering::SeqCst),
        "the other run never ran beside it"
    );
    first.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let reader = tmp_db.connect_limbo();
    for pattern in PATTERNS {
        assert_eq!(
            matching(&reader, pattern),
            matching(&plain, pattern),
            "pattern {pattern}"
        );
    }
    turso_core::index_method::trigram::set_trigram_step_bytes_for_test(None);
}

/// On a connection told to merge whole (the forge's decision 103), `OPTIMIZE INDEX` merges
/// segments its policy leaves alone, three of them here, and drops every text removed before it:
/// a query for a word only those texts held then reads a fraction of what it did while their
/// lists stayed to be read. A lone segment holding a removed text is merged on its own too.
#[cfg(feature = "io_memory_yield")]
#[test]
fn a_whole_merge_drops_every_removed_text_where_the_policy_merges_nothing() {
    use turso_sqlite::SqliteDialect;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, };

    let io = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "trigram_whole_merge.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
    conn.execute("PRAGMA page_size = 512").unwrap();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    for statement in 0..3 {
        let rows: Vec<String> = (0..300)
            .map(|n| {
                let word = match (statement, n % 3) {
                    (1, _) => "qqgonexx",
                    (2, 0) => "qqsecond",
                    _ => "keep",
                };
                format!("('p{statement}_{n}', '{word} w{n}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("DELETE FROM docs WHERE text LIKE '%qqgonexx%'")
        .unwrap();
    let waits = |pattern: &str, expected: usize| {
        let conn = db.connect(ConnectOpts::new(turso_core::SessionRole::Superuser)).unwrap();
        conn.execute("PRAGMA cache_size = 12").unwrap();
        let (rows, waits) = rows_and_waits(
            &conn,
            io.as_ref(),
            &format!("SELECT path FROM docs WHERE code_match(text, '{pattern}')"),
        );
        assert_eq!(rows, expected, "{pattern}");
        waits
    };
    // Its policy merges no level of fewer than eight: the removed texts' lists stay.
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let (unmerged, never) = (waits("qqgonexx", 0), waits("zzvvyyww", 0));
    assert!(
        unmerged > never * 3,
        "unmerged: {unmerged} waits for gone, {never} for never"
    );

    conn.set_index_merges_whole(true);
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let (gone, never) = (waits("qqgonexx", 0), waits("zzvvyyww", 0));
    // The waits for pages vary with the layout the random segment ids give the trees, by about
    // a third (14 to 20 here, 84 to 89 unmerged, over 600 runs): reading the removed texts'
    // lists would cost most of what it did unmerged.
    assert!(
        gone * 3 < unmerged,
        "merged whole: {gone} waits for gone, {never} for never, {unmerged} unmerged"
    );
    assert_eq!(matching(&conn, "keep w7$").len(), 2);

    // A lone segment that holds a removed text is merged on its own.
    let held = waits("qqsecond", 100);
    conn.execute("DELETE FROM docs WHERE text LIKE '%qqsecond%'")
        .unwrap();
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    let (second, never) = (waits("qqsecond", 0), waits("zzvvyyww", 0));
    // As above: 10 to 15 here, 67 to 72 held.
    assert!(
        second * 3 < held,
        "a lone segment: {second} waits for the removed word, {never} for never, {held} held"
    );
    assert_eq!(matching(&conn, "keep w7$").len(), 2);
}

#[cfg(debug_assertions)]
/// What `OPTIMIZE INDEX` and queries examine, counted by the cursors of the index method as the
/// statement's metrics count them (a debug build's counters): the entries of the MVCC skiplist and
/// the rows of the B-tree they looked at, visible or not.
fn run_counting(conn: &Arc<turso_core::Connection>, sql: &str) -> u64 {
    let mut statement = conn.prepare(sql).unwrap();
    loop {
        match statement.step().unwrap() {
            turso_core::StepResult::Done => break,
            turso_core::StepResult::Row => {}
            _ => statement.wait_io().unwrap(),
        }
    }
    statement.metrics().cursor_work.entries_examined()
}

/// A statement's metrics count what its index method's cursors examine, a query's and an
/// `OPTIMIZE INDEX` step's too (a debug build's counters): they counted the statement's own
/// cursors only.
// The counters count in debug builds only.
#[cfg(debug_assertions)]
#[test]
fn a_statement_counts_what_its_index_method_cursors_examine() {
    let tmp_db = mvcc_index_db("trigram-counted.db");
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(5);
    for n in 0..3 {
        conn.execute(format!(
            "INSERT INTO docs VALUES ('p{n}', {})",
            quoted(&words_text(&mut rng))
        ))
        .unwrap();
    }
    assert!(run_counting(&conn, "SELECT path FROM docs WHERE code_match(text, 'w1')") > 0);
    conn.set_index_merges_whole(true);
    assert!(run_counting(&conn, "OPTIMIZE INDEX docs_by_trigram") > 0);
}

#[cfg(debug_assertions)]
/// A text of words from a small vocabulary: the trigrams of each text are shared with many.
fn words_text(rng: &mut ChaCha8Rng) -> String {
    (0..60)
        .map(|_| format!("w{}", rng.next_u32() % 400))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(debug_assertions)]
/// A database whose `postings` rows of `dead` segments are dead: checkpointed into the B-tree, the
/// texts they held then removed, and a merge of every segment (which drops the removed texts and
/// deletes the segments' rows) not yet checkpointed, so the rows are shadowed in the B-tree and
/// have tombstones in the skiplist. Then two segments of the same live texts whatever `dead` is.
fn with_dead_segments(dead: usize) -> (TempDatabase, Arc<turso_core::Connection>) {
    let tmp_db = mvcc_index_db(&format!("trigram-dead-{dead}.db"));
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(21);
    for n in 0..dead {
        let rows: Vec<String> = (0..6)
            .map(|m| format!("('dead{n}_{m}', {})", quoted(&words_text(&mut rng))))
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("DELETE FROM docs").unwrap();
    conn.set_index_merges_whole(true);
    conn.execute("OPTIMIZE INDEX docs_by_trigram").unwrap();
    conn.set_index_merges_whole(false);
    // The same live texts whatever `dead` was: two segments.
    let mut live = ChaCha8Rng::seed_from_u64(22);
    for n in 0..2 {
        let rows: Vec<String> = (0..6)
            .map(|m| format!("('live{n}_{m}', {})", quoted(&words_text(&mut live))))
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    (tmp_db, conn)
}

/// A merge, and a query, read the segments they read and no more: what they examine does not grow
/// with the segments whose rows were deleted before them and are not yet out of the B-tree
/// (`FORK.md`, "trigram: reads bounded to a segment"). Walking past the dead rows made a merge of
/// ten-text segments take minutes after two merges.
// The counters count in debug builds only.
#[cfg(debug_assertions)]
#[test]
fn a_merge_and_a_query_examine_no_dead_segment() {
    let (_few, few) = with_dead_segments(2);
    let (_many, many) = with_dead_segments(12);
    let query = "SELECT path FROM docs WHERE code_match(text, 'w7 w11 w13')";
    let few_query = run_counting(&few, query);
    let many_query = run_counting(&many, query);
    few.set_index_merges_whole(true);
    many.set_index_merges_whole(true);
    let optimize = "OPTIMIZE INDEX docs_by_trigram";
    let (few_merge, many_merge) = (run_counting(&few, optimize), run_counting(&many, optimize));
    eprintln!(
        "examined: a query {few_query} with 2 dead segments, {many_query} with 12; a merge {few_merge} and {many_merge}"
    );
    assert!(
        many_query <= few_query + few_query / 4 + 64,
        "a query examined {few_query} entries beside 2 dead segments and {many_query} beside 12"
    );
    assert!(
        many_merge <= few_merge + few_merge / 4 + 64,
        "a merge examined {few_merge} entries beside 2 dead segments and {many_merge} beside 12"
    );
}

#[cfg(debug_assertions)]
/// Eight segments of three texts each; segment `k` uses its own four letters, so the trigrams of
/// the segments are disjoint and, in order, one block of 64 after another. Checkpointed into the
/// B-tree.
fn eight_segments_of_their_own_letters(name: &str) -> (TempDatabase, Arc<turso_core::Connection>) {
    let tmp_db = mvcc_index_db(name);
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(31);
    for k in 0..8u8 {
        let letters: Vec<char> = (0..4).map(|n| (b'a' + 4 * k + n) as char).collect();
        let rows: Vec<String> = (0..3)
            .map(|m| {
                let text: String = (0..400)
                    .map(|_| letters[rng.next_u32() as usize % 4])
                    .collect();
                format!("('s{k}_{m}', '{text}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    (tmp_db, conn)
}

#[cfg(debug_assertions)]
/// Makes a merge's steps hold at most `bytes`, on this thread, until it is dropped.
struct StepBytes;

#[cfg(debug_assertions)]
impl StepBytes {
    fn of(bytes: usize) -> Self {
        turso_core::index_method::trigram::set_trigram_step_bytes_for_test(Some(bytes));
        Self
    }
}

#[cfg(debug_assertions)]
impl Drop for StepBytes {
    fn drop(&mut self) {
        turso_core::index_method::trigram::set_trigram_step_bytes_for_test(None);
    }
}

#[cfg(debug_assertions)]
/// Three segments of one text each, of 12,000 letters of thirteen: about 2,000 lists each, which
/// a merge's cleanup removes in a few hundred steps of 1,000 bytes. Checkpointed into the B-tree.
fn three_large_segments(name: &str) -> (TempDatabase, Arc<turso_core::Connection>) {
    let tmp_db = mvcc_index_db(name);
    let conn = tmp_db.connect_limbo();
    conn.execute(TABLE).unwrap();
    conn.execute(INDEX).unwrap();
    let mut rng = ChaCha8Rng::seed_from_u64(41);
    for k in 0..3u8 {
        let text: String = (0..12_000)
            .map(|_| (b'a' + 13 * (k % 2) + (rng.next_u32() % 13) as u8) as char)
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES ('big{k}', '{text}')"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    (tmp_db, conn)
}

/// A merge in small steps examines little more than a merge in one: a step of the cleanup of the
/// merged segments' rows goes on after the rows the step before it removed, and does not walk
/// them again (it walked all of them: 168,000 entries in steps of 4,000 bytes, against 38,000).
// The counters count in debug builds only.
#[cfg(debug_assertions)]
#[test]
fn a_cleanup_in_small_steps_does_not_walk_what_the_steps_before_it_removed() {
    let (_whole_db, whole) = three_large_segments("trigram-cleanup-whole.db");
    let (_small_db, small) = three_large_segments("trigram-cleanup-small.db");
    whole.set_index_merges_whole(true);
    small.set_index_merges_whole(true);
    let optimize = "OPTIMIZE INDEX docs_by_trigram";
    let one_step = run_counting(&whole, optimize);
    let many_steps = {
        let _steps = StepBytes::of(4000);
        run_counting(&small, optimize)
    };
    eprintln!("examined: a merge in big steps {one_step}, in steps of 4000 bytes {many_steps}");
    assert!(
        many_steps <= one_step * 2,
        "a merge examined {one_step} entries in big steps and {many_steps} in steps of 4000 bytes"
    );
}

/// A source whose entries are all behind the trigram a merge is at is looked in no more: of eight
/// sources of disjoint trigrams, 512 trigrams in all, a merge makes (counting an mvcc and a
/// B-tree seek for each, and those of its writes) 7,500 seeks, and 10,900 when each source is
/// looked in for every trigram.
// The counters count in debug builds only.
#[cfg(debug_assertions)]
#[test]
fn a_merge_looks_no_more_in_a_source_that_has_nothing_after_the_trigram() {
    let (_db, conn) = eight_segments_of_their_own_letters("trigram-exhausted.db");
    conn.set_index_merges_whole(true);
    let mut statement = conn.prepare("OPTIMIZE INDEX docs_by_trigram").unwrap();
    loop {
        match statement.step().unwrap() {
            turso_core::StepResult::Done => break,
            turso_core::StepResult::Row => {}
            _ => statement.wait_io().unwrap(),
        }
    }
    let seeks = statement.metrics().cursor_work.seeks();
    eprintln!("seeks of a merge of eight sources of 64 trigrams each: {seeks}");
    assert!(
        seeks < 9_000,
        "a merge of eight sources and 512 trigrams made {seeks} seeks"
    );
}

/// An eq-only seek on an index key that finds its row shadowed, or none, goes no further than the
/// rows that share its key: the unique index's check of each insert in a table whose rows were all
/// checkpointed and deleted examined every dead row after the key (a probe of N dead rows took
/// O(N), the N inserts O(N^2)). The work of inserting 4N keys is within six times that of N.
#[cfg(debug_assertions)]
#[test]
fn an_eq_only_index_seek_does_not_walk_the_shadowed_rows_after_its_key() {
    let examined = |keys: usize| {
        let tmp_db = mvcc_index_db(&format!("trigram-eq-only-{keys}.db"));
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE u (k INTEGER, v TEXT)").unwrap();
        conn.execute("CREATE UNIQUE INDEX u_k ON u (k)").unwrap();
        let rows: Vec<String> = (0..keys).map(|k| format!("({k}, 'x')")).collect();
        conn.execute(format!("INSERT INTO u VALUES {}", rows.join(", ")))
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("DELETE FROM u").unwrap();
        (0..keys)
            .map(|k| run_counting(&conn, &format!("INSERT INTO u VALUES ({k}, 'y')")))
            .sum::<u64>()
    };
    let (small, large) = (examined(150), examined(600));
    eprintln!("examined: 150 inserts {small}, 600 inserts {large}");
    assert!(
        large <= small * 6,
        "150 inserts over dead rows examined {small} entries, 600 examined {large}"
    );
}
