use turso_core::index_method::fts::FtsIndexAttachment;
use turso_core::index_method::IndexMethodConfiguration;
use turso_core::schema::IndexColumn;
use turso_core::security::roles::SessionRole;
use turso_core::sync::Arc;
use turso_core::CollationSeq;
use turso_core::Connection;
use turso_core::LimboError;
use turso_core::Value;
use turso_sqlite::SqliteDialect;

/// 25 documents inserted by one statement, so the index holds them in one segment in id order:
/// ids 1 to 20 match 'hello' and the rest do not, and every match is in category 0 but the last,
/// id 20, in category 1.
fn documents_in_categories() -> Arc<Connection> {
    let db = turso_core::Database::open(
        Arc::new(turso_core::MemoryIO::new()),
        ":memory:",
        turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::default().with_index_method(true)),
    )
    .unwrap();
    let conn = db
        .connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT, cat INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    let rows: Vec<String> = (1..=25i64)
        .map(|id| {
            let body = if id <= 20 {
                "hello ".repeat((id % 3 + 1) as usize) + "world"
            } else {
                "goodbye world".to_string()
            };
            format!("({id}, '{body}', {})", i64::from(id == 20))
        })
        .collect();
    conn.execute(format!("INSERT INTO docs VALUES {}", rows.join(", ")))
        .unwrap();
    conn
}

fn collected(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

/// An FTS pattern with LIMIT applies the LIMIT to the matches it gives out, so it cannot serve a
/// query whose aggregate or DISTINCT comes before the LIMIT: the aggregate counts every match, and
/// the DISTINCT keeps every category.
#[test]
fn fts_limit_applies_after_aggregates_and_distinct() {
    let conn = documents_in_categories();
    assert_eq!(
        collected(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'hello') LIMIT 5"
        ),
        vec![vec![Value::from_i64(20)]]
    );
    let mut categories = collected(
        &conn,
        "SELECT DISTINCT cat FROM docs WHERE fts_match(body, 'hello') LIMIT 2",
    );
    categories.sort_by_key(|row| row[0].as_int());
    assert_eq!(
        categories,
        vec![vec![Value::from_i64(0)], vec![Value::from_i64(1)]]
    );
}

/// Nine documents inserted by one statement, mentioning 'hello' once, twice or three times, so
/// their FTS scores take three values.
fn scored_documents() -> Arc<Connection> {
    let db = turso_core::Database::open(
        Arc::new(turso_core::MemoryIO::new()),
        ":memory:",
        turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::default().with_index_method(true)),
    )
    .unwrap();
    let conn = db
        .connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX notes_fts ON notes USING fts(body)")
        .unwrap();
    let rows: Vec<String> = (1..=9i64)
        .map(|id| format!("({id}, '{}world')", "hello ".repeat((id % 3 + 1) as usize)))
        .collect();
    conn.execute(format!("INSERT INTO notes VALUES {}", rows.join(", ")))
        .unwrap();
    conn
}

fn rows_of(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

/// Fifteen documents, three of which (ids 5, 10 and 15) mention 'hello' three times and twelve
/// once, so their scores take two values. Each list of `statements` is one INSERT, so one segment
/// holding its documents in the order given.
fn tied_documents(statements: &[Vec<i64>]) -> Arc<Connection> {
    let db = turso_core::Database::open(
        Arc::new(turso_core::MemoryIO::new()),
        ":memory:",
        turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::default().with_index_method(true)),
    )
    .unwrap();
    let conn = db
        .connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX notes_fts ON notes USING fts(body)")
        .unwrap();
    for ids in statements {
        let rows: Vec<String> = ids
            .iter()
            .map(|id| {
                let body = if id % 5 == 0 {
                    "hello hello hello world"
                } else {
                    "hello world"
                };
                format!("({id}, '{body}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO notes VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn
}

/// Hits with equal scores come in rowid order, and a LIMIT that cuts through them keeps the
/// lowest rowids, whatever order the documents were written in and however many segments hold
/// them: a segment's place among the segments is the order of a random id, and a document's
/// place in its segment is the order it was written in, so neither may order a result.
#[test]
fn hits_with_equal_scores_come_in_rowid_order_however_they_were_written() {
    let ascending: Vec<i64> = (1..=15).collect();
    let descending: Vec<i64> = ascending.iter().rev().copied().collect();
    // Five segments of three documents, each written against its rowids.
    let scattered: Vec<Vec<i64>> = (0..5)
        .map(|k| descending.iter().copied().filter(|id| id % 5 == k).collect())
        .collect();
    let want: Vec<i64> = [5, 10, 15]
        .into_iter()
        .chain((1..=15).filter(|id| id % 5 != 0))
        .collect();
    let scored = "SELECT id, fts_score(body, 'hello') AS score FROM notes \
                  WHERE fts_match(body, 'hello') ORDER BY score DESC";
    for (way, statements) in [vec![ascending], vec![descending], scattered]
        .iter()
        .enumerate()
    {
        let conn = tied_documents(statements);
        let ids = |sql: &str| -> Vec<i64> {
            rows_of(&conn, sql)
                .into_iter()
                .map(|row| row[0].as_int().unwrap())
                .collect()
        };
        // Below the number of documents the best are kept in a heap as they are met.
        for limit in [1usize, 2, 3, 4, 7, 14] {
            assert_eq!(
                ids(&format!("{scored} LIMIT {limit}")),
                want[..limit],
                "way {way}, LIMIT {limit}"
            );
        }
        // At it or with none, every match is sorted.
        assert_eq!(ids(&format!("{scored} LIMIT 15")), want, "way {way}, LIMIT 15");
        assert_eq!(ids(scored), want, "way {way}, no LIMIT");
    }
}

/// The score the FTS index provides for a query is a computed value with no column collation, so
/// a DISTINCT, a compound SELECT and an IN subquery over it plan and run.
#[test]
fn fts_score_from_the_index_has_no_column_collation() {
    let conn = scored_documents();
    let score = "fts_score(body, 'hello')";
    let matching = "FROM notes WHERE fts_match(body, 'hello')";
    assert_eq!(
        rows_of(&conn, &format!("SELECT DISTINCT {score} {matching}")).len(),
        3
    );
    assert_eq!(
        rows_of(
            &conn,
            &format!("SELECT {score} {matching} UNION SELECT {score} {matching}")
        )
        .len(),
        3
    );
    assert_eq!(
        rows_of(
            &conn,
            &format!(
                "SELECT count(*) FROM (SELECT {score} AS s {matching}) WHERE s IN (SELECT {score} {matching})"
            )
        ),
        vec![vec![Value::from_i64(9)]]
    );
}

#[test]
fn field_weights_reject_non_finite_and_non_positive_values() {
    let mut accepted = Vec::new();
    for weight in [
        "NaN",
        "nan",
        "+NaN",
        "-NaN",
        "inf",
        "+inf",
        "-inf",
        "Infinity",
        "+INFINITY",
        "-infinity",
        "1e39",
        "-1e39",
        "0",
        "-0",
        "-1",
        "1e-46",
    ] {
        let result = FtsIndexAttachment::new(
            &SqliteDialect,
            IndexMethodConfiguration {
                table_name: "w".to_string(),
                index_name: "wx".to_string(),
                columns: turso_core::alloc::vec![
                    IndexColumn::new("title", 0, CollationSeq::BINARY),
                    IndexColumn::new("body", 1, CollationSeq::BINARY)
                ],
                parameters: turso_core::HashMap::from_iter([(
                    "weights".to_string(),
                    Value::from_text(format!("title={weight},body=1")),
                )]),
            },
        );
        match result {
            Ok(_) => accepted.push(weight),
            Err(error) => assert!(
                matches!(error, LimboError::ParseError(_)),
                "{weight}: {error}"
            ),
        }
    }
    assert!(
        accepted.is_empty(),
        "accepted invalid weights: {accepted:?}"
    );
}

/// Drive a resumable step to its end, waiting on the I/O it asks for.
#[cfg(feature = "test_helper")]
fn drive<T>(
    io: &Arc<dyn turso_core::IO>,
    mut step: impl FnMut() -> turso_core::types::IOResultOr<T>,
) -> T {
    loop {
        match step().unwrap() {
            turso_core::types::IOResult::Done(value) => return value,
            turso_core::types::IOResult::IO(completion) => completion.wait(io.as_ref()).unwrap(),
        }
    }
}

/// The bytes of every row of the FTS index `docs_fts`'s backing store, read in a transaction.
#[cfg(feature = "test_helper")]
pub(super) fn backing_bytes(
    conn: &Arc<Connection>,
    io: &Arc<dyn turso_core::IO>,
) -> std::collections::HashSet<Vec<u8>> {
    conn.execute("BEGIN").unwrap();
    conn.prepare("SELECT count(*) FROM docs")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let mut dumper = turso_core::index_method::fts::FtsBackingRowDumper::new(
        conn,
        turso_core::MAIN_DB_ID,
        "docs_fts",
    )
    .unwrap();
    drive(io, || dumper.step());
    let rows = std::mem::take(&mut dumper.row_bytes)
        .into_iter()
        .collect::<std::collections::HashSet<Vec<u8>>>();
    drop(dumper);
    conn.execute("COMMIT").unwrap();
    rows
}

/// REINDEX makes an FTS index afresh from the table's rows: after documents are deleted and the
/// index made again, a search finds the documents left alone, and under `secure_delete` none of the
/// segment files and tombstones of the index it replaced is left in the checkpointed file, in WAL
/// and in MVCC mode.
#[cfg(feature = "test_helper")]
#[test]
fn reindex_makes_the_index_afresh_and_leaves_none_of_the_old_one_in_the_file() {
    use std::collections::HashSet;
    use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags, PlatformIO};
    let ids = |conn: &Arc<Connection>, term: &str| -> Vec<i64> {
        conn.prepare(format!(
            "SELECT id FROM docs WHERE fts_match(body, '{term}') ORDER BY id"
        ))
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect()
    };
    for mvcc in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reindex.db");
        let io: Arc<dyn turso_core::IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io.clone(),
            path.to_str().unwrap(),
            OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(turso_core::SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        conn.execute("PRAGMA secure_delete = ON").unwrap();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        for batch in 0..8 {
            let values: Vec<String> = (batch * 50..batch * 50 + 50)
                .map(|id| {
                    format!(
                        "({id}, 'shared words of document mark{id} and some more text {}')",
                        "filler ".repeat(id as usize % 7)
                    )
                })
                .collect();
            conn.execute(format!("INSERT INTO docs VALUES {}", values.join(",")))
                .unwrap();
        }
        conn.execute("DELETE FROM docs WHERE id % 3 = 0").unwrap();
        let old = backing_bytes(&conn, &io);
        conn.execute("DELETE FROM docs WHERE id % 2 = 0").unwrap();
        conn.execute("REINDEX docs_fts").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!(ids(&conn, "mark40"), Vec::<i64>::new(), "mvcc={mvcc}");
        assert_eq!(ids(&conn, "mark41"), vec![41], "mvcc={mvcc}");
        assert_eq!(ids(&conn, "mark39"), Vec::<i64>::new(), "mvcc={mvcc}");
        assert_eq!(
            ids(&conn, "shared").len(),
            (0..400).filter(|id| id % 2 == 1 && id % 3 != 0).count(),
            "mvcc={mvcc}"
        );
        let new = backing_bytes(&conn, &io);
        drop(conn);
        drop(db);
        let kept = old
            .iter()
            .filter(|blob| blob.len() >= 16 && new.contains(*blob))
            .count();
        assert_eq!(
            kept, 0,
            "mvcc={mvcc}: the index made again holds {kept} rows of the one it replaced"
        );
        let gone: Vec<&Vec<u8>> = old.iter().filter(|blob| blob.len() >= 16).collect();
        assert!(
            gone.len() > 8,
            "mvcc={mvcc}: the old index held only {} rows",
            gone.len()
        );
        let file = std::fs::read(&path).unwrap();
        let prefixes: HashSet<&[u8]> = gone.iter().map(|blob| &blob[..16]).collect();
        let seen: HashSet<&[u8]> = file.windows(16).filter(|w| prefixes.contains(w)).collect();
        let left = gone
            .iter()
            .filter(|blob| {
                seen.contains(&blob[..16]) && file.windows(blob.len()).any(|w| w == blob.as_slice())
            })
            .count();
        assert_eq!(
            left,
            0,
            "mvcc={mvcc}: {left} of {} rows of the old index left in the file",
            gone.len()
        );
    }
}

/// An index whose columns are all filter columns has no searched column; the error says so, as it
/// does when a filter column comes first among several, not that the query patterns built from no
/// columns do not parse (the auditor's A-489).
#[test]
fn an_fts_index_of_only_filter_columns_is_refused_with_its_own_message() {
    let db = turso_core::Database::open(
        Arc::new(turso_core::MemoryIO::new()),
        ":memory:",
        turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::default().with_index_method(true)),
    )
    .unwrap();
    let conn = db
        .connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, tag TEXT, body TEXT)")
        .unwrap();
    let error = conn
        .execute("CREATE INDEX only_filters ON docs USING fts(tag) WITH (filter_fields = 'tag')")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("needs at least one searched column"),
        "the index was refused for another reason: {error}"
    );
}

/// A scored query under a `rowid_among` blob gives the best of the documents the blob names,
/// scored as the index scores them with no filter: where the blob names many of them, each match
/// is tested as it is reported, and where it names few, the named documents alone are visited.
#[test]
fn a_scored_query_under_a_rowid_among_blob_gives_the_best_of_the_named_documents() {
    use turso_core::vector::among::blob;
    use turso_core::{ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags};
    let db = Database::open_file_with_flags(
        Arc::new(MemoryIO::new()),
        "fts-among.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(turso_core::SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    // Document `id` says "alpha" once for each of its low three bits set, among filler words.
    for batch in 0..4 {
        let values: Vec<String> = (batch * 250 + 1..=batch * 250 + 250)
            .map(|id: i64| {
                let alphas = "alpha ".repeat((id % 8).count_ones() as usize);
                format!("({id}, '{alphas}filler words of document number{id}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", values.join(",")))
            .unwrap();
    }
    conn.execute("DELETE FROM docs WHERE id % 10 = 0").unwrap();
    let scored = |sql: String| -> Vec<(i64, f64)> {
        conn.prepare(sql)
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| (row[0].as_int().unwrap(), row[1].as_float()))
            .collect()
    };
    let every = scored(
        "SELECT id, fts_score(body, 'alpha') AS score FROM docs ORDER BY score DESC LIMIT 2000"
            .to_string(),
    );
    assert!(every.len() > 400);
    let hex = |blob: Vec<u8>| -> String {
        let digits: String = blob.iter().map(|byte| format!("{byte:02x}")).collect();
        format!("X'{digits}'")
    };
    type Named = Box<dyn Fn(i64) -> bool>;
    let cases: Vec<(&str, Vec<u8>, Named)> = vec![
        ("a third of the documents", blob(false, 0, (1..=1000).step_by(3)), Box::new(|id| id % 3 == 1)),
        ("a few documents", blob(false, 0, 500..520), Box::new(|id| (500..520).contains(&id))),
        ("all but a third", blob(true, 0, (1..=1000).step_by(3)), Box::new(|id| id % 3 != 1)),
        ("ids above a shift", blob(false, 2, [7, 100, 201]), Box::new(|id| [7, 100, 201].contains(&(id >> 2)))),
        ("no document", blob(false, 0, [5000]), Box::new(|_| false)),
    ];
    for (case, rows, named) in cases {
        let got = scored(format!(
            "SELECT id, fts_filtered_score(body, 'alpha', {}) AS score FROM docs ORDER BY score DESC LIMIT 10",
            hex(rows)
        ));
        let among: Vec<(i64, f64)> = every.iter().copied().filter(|(id, _)| named(*id)).collect();
        assert_eq!(got.len(), among.len().min(10), "{case}");
        assert!(got.iter().all(|(id, _)| named(*id)), "{case}: a document outside the blob");
        // The scores are the unfiltered ones, and none left out scores above the last kept.
        for (id, score) in &got {
            let (_, unfiltered) = every.iter().find(|(other, _)| other == id).unwrap();
            assert!((score - unfiltered).abs() < 1e-6, "{case}: document {id}");
        }
        if let Some((_, last)) = got.last() {
            let better = among.iter().filter(|(_, score)| *score > last + 1e-6).count();
            assert!(better < 10, "{case}: {better} named documents score above the last kept");
        }
    }
}

/// A blob that names few of a segment's documents is answered from those documents alone,
/// found by their rowid terms: whatever the query's shape (one term, several, a term written
/// twice, a phrase, a required term, a second weighted field), whatever the ids (one, a
/// scattered few, an id of several rowids, one below zero), the rows and scores are those of
/// the unfiltered query cut to the named documents, and an erased document is not among them.
#[test]
fn a_blob_that_names_few_documents_is_answered_from_them_alone_whatever_the_query() {
    use turso_core::vector::among::blob;
    use turso_core::{ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags};
    let db = Database::open_file_with_flags(
        Arc::new(MemoryIO::new()),
        "fts-among-few.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(turso_core::SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(title, body) WITH (weights = 'title=2.0,body=1.0')")
        .unwrap();
    // Document `id` says "alpha" once for each of its low three bits set; every seventh says
    // "beta gamma" together and every seventh after it says both words apart; every fifth has
    // "alpha" for a title. Ids run from -8 to 3999, a thousand a statement.
    let text = |id: i64| {
        let alphas = "alpha ".repeat((id.rem_euclid(8)).count_ones() as usize);
        let pair = match id.rem_euclid(7) {
            0 => "beta gamma ",
            3 => "gamma spacer beta ",
            _ => "",
        };
        let title = if id.rem_euclid(5) == 0 { "alpha" } else { "untitled" };
        format!("({id}, '{title}', '{alphas}{pair}filler words of document number{}')", id.rem_euclid(1000))
    };
    for ids in [(-8..992), (992..1992), (1992..2992), (2992..4000)] {
        let values: Vec<String> = ids.map(text).collect();
        conn.execute(format!("INSERT INTO docs VALUES {}", values.join(","))).unwrap();
    }
    conn.execute("DELETE FROM docs WHERE id % 10 = 0").unwrap();
    let scored = |sql: String| -> Vec<(i64, f64)> {
        conn.prepare(sql)
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| (row[0].as_int().unwrap(), row[1].as_float()))
            .collect()
    };
    let hex = |blob: Vec<u8>| -> String {
        let digits: String = blob.iter().map(|byte| format!("{byte:02x}")).collect();
        format!("X'{digits}'")
    };
    type Named = Box<dyn Fn(i64) -> bool>;
    let scattered: Vec<u64> = (0..20).map(|i| 7 + i * 199).collect();
    let cases: Vec<(&str, Vec<u8>, Named)> = vec![
        ("one document", blob(false, 0, [2107]), Box::new(|id| id == 2107)),
        ("an erased document", blob(false, 0, [2110]), Box::new(|_| false)),
        ("three scattered", blob(false, 0, [35, 1403, 3997]), Box::new(|id| [35, 1403, 3997].contains(&id))),
        ("twenty scattered", blob(false, 0, scattered.clone()), Box::new(move |id| id >= 0 && scattered.contains(&(id as u64)))),
        ("ids of four rowids", blob(false, 2, [7, 350, 900]), Box::new(|id| [7, 350, 900].contains(&(id >> 2)))),
        ("an id below zero", blob(false, 2, [(-2i64) as u64, 10]), Box::new(|id| [-2, 10].contains(&(id >> 2)))),
        ("no id at all", blob(false, 0, []), Box::new(|_| false)),
    ];
    let queries = ["alpha", "alpha beta", "alpha beta alpha", "\"beta gamma\"", "+gamma alpha", "gamma -alpha"];
    for columns in ["body", "title, body"] {
        for query in queries {
            let every = scored(format!(
                "SELECT id, fts_score({columns}, '{query}') AS score FROM docs WHERE fts_match({columns}, '{query}') ORDER BY score DESC LIMIT 100000"
            ));
            assert!(every.len() > 100, "{columns} {query}: {} matches", every.len());
            for (case, rows, named) in &cases {
                let got = scored(format!(
                    "SELECT id, fts_filtered_score({columns}, '{query}', {}) AS score FROM docs ORDER BY score DESC LIMIT 10",
                    hex(rows.clone())
                ));
                let among: Vec<(i64, f64)> = every.iter().copied().filter(|(id, _)| named(*id)).collect();
                let at = format!("{columns} / {query} / {case}");
                assert_eq!(got.len(), among.len().min(10), "{at}: {got:?} of {among:?}");
                for (id, score) in &got {
                    let unfiltered = among.iter().find(|(other, _)| other == id).unwrap_or_else(|| panic!("{at}: document {id} is not a named match"));
                    assert!((score - unfiltered.1).abs() <= unfiltered.1.abs() * 1e-5, "{at}: document {id} scores {score}, unfiltered {}", unfiltered.1);
                }
                if let Some((_, last)) = got.last() {
                    let better = among.iter().filter(|(_, score)| *score > last + last.abs() * 1e-5).count();
                    assert!(better < 10, "{at}: {better} named documents score above the last kept");
                }
            }
        }
    }
    // A phrase is its two words together: a document that has both apart is no match of it,
    // named or not.
    let phrase = scored(format!(
        "SELECT id, fts_filtered_score(body, '\"beta gamma\"', {}) AS score FROM docs ORDER BY score DESC LIMIT 10",
        hex(blob(false, 0, [7, 3, 14, 17]))
    ));
    assert_eq!(phrase.iter().map(|(id, _)| *id).collect::<std::collections::BTreeSet<_>>(), [7, 14].into_iter().collect());
}

/// A LIMIT value that an FTS pattern cannot coerce to an integer is a datatype mismatch, as for a
/// plain LIMIT, and not a constraint error.
#[test]
fn fts_limit_that_is_not_an_integer_is_a_datatype_mismatch() {
    let conn = documents_in_categories();
    for sql in [
        "SELECT id FROM docs WHERE fts_match(body, 'hello') LIMIT 'abc'",
        "SELECT id FROM docs WHERE fts_match(body, 'hello') LIMIT 2.5",
    ] {
        let err = conn
            .prepare(sql)
            .unwrap()
            .run_collect_rows()
            .expect_err(sql);
        assert!(
            matches!(err, LimboError::DatatypeMismatch),
            "{sql}: expected a datatype mismatch, got {err:?}"
        );
    }
}

/// MATCH takes no ESCAPE clause. SQLite rejects `col MATCH 'q' ESCAPE 'z'`, so the rewrite to
/// fts_match() must not drop the ESCAPE and run the query.
#[test]
fn fts_match_with_escape_is_an_error() {
    let conn = documents_in_categories();
    for sql in [
        "SELECT id FROM docs WHERE body MATCH 'hello' ESCAPE 'z'",
        "SELECT id FROM docs WHERE body NOT MATCH 'hello' ESCAPE 'z'",
    ] {
        let err = conn.prepare(sql).expect_err(sql);
        assert!(
            matches!(&err, LimboError::ParseError(msg) if msg == "wrong number of arguments to function MATCH()"),
            "{sql}: expected a parse error, got {err:?}"
        );
    }
}
