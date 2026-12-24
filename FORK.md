# This fork

Upstream Turso (`tursodatabase/turso`) with the changes below on top. Since 2026-10-29 nothing goes
upstream: the fork keeps up with upstream and keeps its own changes.

- `main` mirrors upstream `main`. It only fast-forwards and holds no commit of ours. It is moved by
  hand, and can be behind what `workreef` holds.
- `workreef`, the fork's default branch, is upstream plus every change below
  (`git log --no-merges main..workreef`). The forge and WorkReef cognition both build from it;
  the forge's former branch, `commit-replicator`, is folded into it.
- Upstream is merged into `workreef` by hand, by the fork's agent sessions, not by a job: nothing
  merges automatically. `workreef` holds upstream through `8f48234ef` (2026-12-24), merged
  that day. A merge is committed and pushed only
  once the merged tree compiles with its tests, passes the core and FTS suites, the integration
  suite, the bindings' (with the features `fts`, `conn_raw_api` and `statement_metrics` too), the
  sync engine's and the sdk-kit's, clippy with every feature, `ivf_crash`'s kill rounds under WAL,
  MVCC and MVCC with four writers, and `mvcc_rolling`'s over a logical log that rolls, and has been
  audited. The merge's commit message names what it took and the checks it passed.
  `fork/sync-upstream.sh` and `fork/turso-sync.timer` are files in this tree for running those
  checks as a job. No unit is installed anywhere.
- Upstream moved SQL parsing out of `core` on 2026-11-04 (`turso_sqlite`, `turso_ast`), so `core`'s
  own unit tests can no longer run SQL. The fork's tests that do live in `tests/integration`, as
  upstream's moved there.
- `fork/repro` holds the harnesses the entries below cite (`ivf_crash`, `mvcc_reopen`,
  `read_changes`, `wal_growth` and the rest), a crate of its own on the compiler WorkReef
  cognition builds with.

Each entry is one change of ours: when it landed and in which commits, what it changes, why, and
what proves it. A change lands here in the commit that makes it. When upstream takes a change or
fixes the same thing its own way, the entry moves to "Taken upstream".

## Fixes

### The checkpoint trigger counts only uncheckpointed log bytes
2026-10-28 `3776ed6be`.
`core/mvcc/persistent_storage/mod.rs`, `core/mvcc/database/checkpoint_state_machine.rs`. A
passive checkpoint truncates the logical log only when no commit landed after its snapshot, so
under steady writes the log keeps its size; `should_checkpoint` compared that size with the
threshold, so once tripped it stayed tripped and every later commit started another checkpoint.
The storage now keeps a checkpoint floor, the offset the last checkpoint covered (sampled with its
snapshot, raised once the durable boundary has advanced, reset by any truncate), and counts only
the bytes past it. Truncation is unchanged: it still tests the highest appended commit.
Test: `mvcc::database::test_passive_checkpoint_that_keeps_the_log_counts_only_uncovered_bytes`.
Upstream `main`: "316 checkpointed bytes of a 373-byte log still counted against the threshold".
On 0.8.3, 2 writers at a 256 KB threshold: inline writer commit p99 165-194 ms → 9.4-12.8 ms. On
upstream `main` the same A/B shows no gain: 15 idle runs each of `fork/repro`'s `mvcc_inline` (2
writers, 4,000 commits, 256 KB threshold) put the writer commit p99 median at 13.5 ms without the
fix and 14.1 ms with it.

### An exact rowid seek walked every shadowed B-tree row after its target
2026-10-28 `6387b9142`, 2026-10-30 `9060c9eca`; upstream PR #10949 holds both, as `d94a7d320` and
`4813f6096`.
`core/mvcc/cursor.rs`. An eq-only `TableRowId` seek that reached a B-tree row shadowed by a newer
MVCC version advanced to the next B-tree row, and kept going while rows were shadowed. Over a
checkpointed table whose rows were all updated, point lookups went quadratic: on upstream `main`
(`e9a8b0d25`), 2,000, 4,000 and 8,000 lookups took 222, 920 and 3,571 ms, against 16, 31 and 66 ms
with the fix (`fork/repro`'s `shadow_seek`). An exact seek has at most one B-tree match, so it now
stops when that row is shadowed or the row reached is not its target; the MVCC side still supplies
the newer version.
Test: `mvcc::database::test_exact_rowid_seek_over_shadowed_btree_rows`, which counts each
exact seek's B-tree steps through the cursor's yield hook: the seek for row 1 takes 155 on upstream
`main` and 2 with the fix.
The PR's automated review found a visible target checked twice, once by the rule and again by the
seek's match; `9060c9eca` folds the rule into that match, so a row is checked once. With a
shadowed target left to advance again, the seek for row 1 takes 306 steps.

### An overflow chain was copied into its payload a byte at a time
2026-10-28 `5b3da8244`.
`core/storage/btree.rs`, `process_overflow_read`. Each page of a record's overflow chain was
appended through `try_extend` over a byte iterator, which on stable is `Vec::extend` over
`Copied<slice::Iter<u8>>` and compiled to a loop writing one byte at a time, the payload regrowing
as pages came in: ivf_rq queries over 5.6 KB block rows spent about 14% of their time in it. The
payload is now reserved at its full size when the chain is first read, and each page is copied in
with `extend_from_slice` after a fallible `try_reserve`, as `copy_payload_range` does. At 256 probes
over glove-100 the blocks' reads took 3,535 µs a query instead of 4,524. No behaviour changes, so
no new test; every read of an overflowing record goes through it.

### An MVCC database killed between a checkpoint's two truncations would not open
2026-10-29 `f9a068905`.
`core/mvcc/database/mod.rs`, the recovery of an interrupted checkpoint. A Truncate checkpoint (the
default under MVCC) empties the logical log, syncs it, and then truncates the WAL, so a crash
between the two leaves an empty log beside WAL frames the checkpoint had already backfilled into
the synced database file. Opening such a database failed with "WAL has committed frames but
logical log header is missing" unless passive checkpoints were enabled, where the same state is
the steady one. On upstream `main` (`6d8f8b18a`) `fork/repro`'s `mvcc_reopen` (an MVCC table
written by a process killed at a random 0.1 to 1.5 s, PRAGMA wal_checkpoint(TRUNCATE) every few
commits) left a database that would not open within 3, 6 and 7 kills on three seeds. Upstream's
passive checkpoint (`7e8aa5c58`) had made recovery accept this state; `b80c92fb9` then refused it
again outside passive mode. Nothing in it is lost or left to replay, so recovery now backfills the
WAL and writes a fresh header whatever the mode. With the fix the three seeds pass 200 kills each.
Test: `mvcc::database::test_reopen_after_crash_between_logical_log_and_wal_truncation`, which
stops a checkpoint once the log is empty and the WAL file still holds its frames, and reopens.
Found by the ivf_rq kill harness below.

### Under MVCC a statement that reads no database stranded its connection's transaction
2026-10-30 `763113a6a`.
`core/vdbe/mod.rs` (`ProgramState::can_autocommit_now`), `core/vdbe/execute.rs`,
`core/connection.rs`, `core/statement.rs`. Under MVCC a connection's statements share one implicit
transaction, which in autocommit mode the last of them to finish ends. Every root statement counted
toward that, and only the statements that had run a Transaction instruction could end it, so a
statement that reads no database held the transaction open for the others and could not end it
itself: `SELECT 1`, or an OPTIMIZE INDEX stepped on a connection of its own. When it finished last,
the transaction stayed open, the connection's later reads kept that transaction's snapshot, and a
write deferred to it was never committed. While such a statement ran, every read on its connection
shared one snapshot and every write on it waited for the statement to finish.

A statement now takes part in the transaction from its first Transaction instruction until it
finishes (`Connection::take_txn_part`, `ProgramState::txn_part`), and only the statements taking
part are counted (`Connection::n_active_txn_statements`). A COMMIT or ROLLBACK takes part while it
ends the transaction, so a COMMIT waiting mid-commit keeps another statement from ending the
transaction under it.

Tests, in `tests/integration/statement_lifecycle.rs`, all under MVCC:
- `test_writer_beside_a_statement_reading_no_table_commits_at_its_halt`
- `test_reads_beside_a_statement_reading_no_table_see_commits_made_between_them`
- `test_reader_ends_the_transaction_beside_a_statement_reading_no_table`
- `test_writer_after_a_finished_read_commits_at_its_halt`
- `test_read_of_a_pragma_function_ends_the_transaction_it_began`: the helper statement a
  table-valued pragma runs takes no part
- `test_reader_dropped_while_commit_waits_leaves_the_transaction_to_it`

`a_rebuild_beside_an_open_write_waits_for_it_and_is_made` (ivf_rq, the entry "An ivf_rq rebuild
under MVCC claims only where no other write is unseen") again steps OPTIMIZE INDEX on the connection
it reads from, where it found this.

Fail-first, one mutation at a time over the core lib tests at `763113a6a`, 6 of 6 red:
- every root statement counting, as before: the first three tests and the ivf_rq test;
- a Transaction instruction taking no part: 4 tests, upstream's sibling-reader test among them;
- COMMIT taking no part: the COMMIT test;
- a statement that finished keeping its part until reset: 6 tests;
- a helper statement taking a part: the pragma test;
- a part never uncounted: most of the MVCC suite.
A seventh, a reset releasing the part, changed no test: every road that resets a running
statement has released it already, and a statement that restarts rightly keeps it. That line is not
in the fix.

### Under MVCC a writer beside a reader deferred its commit, and a rollback could take it back
2026-10-30 `40bdb6de4`, `95635eeab`.
`core/mvcc/database/mod.rs`, `core/mvcc/cursor.rs`, `core/vdbe/mod.rs`, `core/vdbe/execute.rs`,
`core/connection.rs`, `core/statement.rs`, `core/storage/pager.rs`. A writer that finished while
other statements of its connection read the shared implicit MVCC transaction deferred its commit to
the last of them. Its caller saw success before the write was durable or visible to other
connections, and if the transaction then ended in a rollback the write was lost: a reader dropped
mid-scan, or a later writer failing without a statement savepoint. Upstream pinned both losses in
tests (`test_mvcc_completed_writer_changes_lost_when_last_reader_abandoned`,
`..._when_joining_writer_errors`) and described this fix in a FIXME in `halt`. The transaction also
held the exclusive transaction as long as any statement read it, so every other connection's writer
waited for the reader to finish.

A writer now commits at its own halt, as SQLite's does. If other statements still take part in the
transaction when the commit lands, it goes on for them in a successor
(`MvStore::begin_successor_tx`). The successor's begin timestamp is drawn while the writer still
holds the exclusive transaction, and nothing has committed since the readers' snapshot (the
exclusive transaction refuses a stale one), so the successor sees exactly what they saw, the
writer's rows included. It reads through the same WAL read mark and takes over the
blocking-checkpoint read lock. Each MVCC cursor reads through its transaction's lineage
(`MvccTxnLineage`) and moves to the successor before its next read. A write asserts that its
transaction has not gone on: while a statement writes, another writer of its connection is busy and
a COMMIT or ROLLBACK is refused.
- **A writer that wrote nothing** gives up the exclusive transaction, and the readers keep the
  transaction as it was.
- **A writer's rollback** beside readers undoes its own writes alone, and they go on in a successor
  with the view they had before it wrote (`Connection::rollback_writes_continued`). ROLLBACK, and an
  `OR ROLLBACK` conflict, still end the whole transaction, and a statement still reading fails at its
  next step, as SQLite's do.
- **A commit dropped mid-way** beside readers hands them a successor too, and only the writer's other
  writes are undone: the readers keep their read transactions in every database, where the abandoned
  commit's cleanup used to end them (`CommitState::cleanup_abandoned_mvcc_commit`).
- **The decision** is taken when the commit lands or is dropped, from the statements taking part
  then, and a commit step that yields and runs again draws no second successor. A transaction kept
  for readers who left while the commit waited is ended with it.
- **While a commit is in flight**, until it has ended or handed on its transaction, the connection's
  other root statements yield (`Statement::wait_for_sibling_commit`). A sequence's inner commit is its
  own statement's.
- **Attached databases**: an attached database's transaction goes on in a successor of its own,
  walked in database order. Beside an MVCC main every attached database runs MVCC (ATTACH makes a
  fresh one MVCC), and TEMP, the one database that uses WAL, keeps its read transaction for the
  readers.

Tests, under MVCC, in `tests/integration/statement_lifecycle.rs` but the last two:
- `test_completed_writer_commits_beside_a_sibling_mvcc_reader` (upstream's deferral test, turned);
- `test_mvcc_completed_writer_changes_survive_an_abandoned_reader` and
  `test_mvcc_completed_writer_changes_survive_a_failing_joined_writer` (the two pinned losses);
- `test_reader_keeps_its_view_beside_a_committed_writer`: through a cursor it opens at each key and
  through one open since its start, the reader finds the writer's row and not a row another
  connection commits after it;
- `test_a_resumed_commit_draws_one_successor`, `test_reader_waits_while_a_sibling_commit_is_in_flight`,
  `test_reader_dropped_while_a_writer_commits_leaves_no_successor`;
- `test_writer_dropped_mid_write_beside_a_reader_rolls_back_only_its_rows`,
  `test_writer_writing_nothing_beside_a_reader_gives_up_the_exclusive_transaction`;
- `test_writer_dropped_mid_commit_beside_a_reader_leaves_it_its_transaction`,
  `test_commit_dropped_mid_commit_beside_a_reader_leaves_it_both_views`: a commit dropped while it
  waits mid-way;
- `test_successor_holds_a_blocking_checkpoint_off_until_its_reader_ends`: the successor holds MVCC's
  stop-the-world gate until its reader ends;
- `test_reader_keeps_its_attached_view_beside_a_committed_writer` (both cursors),
  `test_a_transaction_kept_for_a_reader_gone_during_the_commit_ends_with_it`,
  `test_reader_reads_on_in_an_attached_memory_database_beside_a_committed_writer`,
  `..._beside_a_failed_writer`, `test_reader_from_before_begin_reads_on_after_commit`;
- `test_reader_keeps_its_temp_read_transaction_beside_a_committed_writer` and
  `..._beside_a_failed_writer`: TEMP's read transaction stays with the reader and ends with it;
- `fts_writes_commit_with_a_writer_beside_a_reader` (FTS);
- in `tests/integration/mvcc/database.rs`,
  `test_continued_commit_landing_after_the_other_left_leaves_no_successor` and
  `test_continued_commit_dropped_after_the_other_left_leaves_no_successor`: a commit that lands, or
  is dropped, after the statement it would have gone on for has left.
Fail-first, one mutation at a time over the core lib tests at `d36a04607`, 19 of 19 red:
- a writer deferring its commit to the readers beside it, as before: 15 tests;
- the commit leaving no successor, so the transaction ends under the readers: 9 tests;
- cursors reading on in the transaction they opened in: the two view tests;
- the successor not taking over the blocking-checkpoint read lock: the checkpoint test;
- a writer that wrote nothing keeping the exclusive transaction: its test;
- a writer's rollback ending the transaction under the readers: 2 tests;
- statements not waiting while a sibling commit is in flight: its test;
- a successor drawn whether or not a statement still reads: the two `test_continued_commit_*` tests;
- a commit step run again drawing a second successor: its test;
- the end of the commit leaving a transaction kept for readers who left: its test;
- an attached database's commit leaving no successor: the two attached tests;
- the attached commits taken by first entry instead of in database order: the two attached tests
  hang;
- a commit counting as in flight until its state machine is dropped: upstream's
  `test_auto_checkpoint_refreshes_index_metadata_after_schema_change` hangs;
- a sequence's inner commit holding its own statement off: the two sequence tests hang;
- ROLLBACK leaving the readers a successor: its test;
- the abandoned commit's cleanup tearing the transaction down whatever the commit handed on: 2 tests;
- a commit handed on leaving the abandoned writer's other writes in place: 3 tests;
- a commit, or a rollback, ending TEMP's read transaction under the readers: one TEMP test each.
  At first these two changed no test: the tests named for an attached WAL database attached an
  in-memory database, and that runs MVCC. `95635eeab` added the TEMP tests, which fail under them,
  and named the in-memory tests for what they test.

### A yield point of one state machine was a point of another's too
2026-10-30 `f96c8fea8`. `core/mvcc/yield_points.rs`, `core/mvcc/yield_hooks.rs` and each family of
yield points. A `YieldPoint` was its ordinal and its family's point count, so two families with the
same count shared every point. `CommitYieldPoint` and `CursorYieldPoint` both have nine:
`LogRecordPrepared` was `SeekStart` and `BeforeFinishCommittedTx` was `ExistsBtreeFallback`.
Without `fts`, `IndexMethodYieldPoint`'s two points were `TransactionYieldPoint`'s. A test's
`FixedYieldInjector` matches points alone, so a test asking a commit to yield mid-way yielded at the
first cursor point of the same number, an INSERT's existence check, before the commit began. Every
such test of a commit in flight held a statement mid-write instead. Each family now names its state
machine (`YieldPointMarker::DOMAIN`, `YieldDomain`), and a point is its domain, ordinal and count.
The concurrent simulator's plans read the ordinal and the count as before.

Found by the fail-first of the entry before: a resumed commit that drew a second successor past the
exclusive transaction changed no test, because no test's commit ever resumed there.

Tests, in `tests/integration/mvcc/database.rs`:
- `test_insert_in_middle_commit_of_create_index_returns_err` (upstream's) yields where it says, mid
  commit of the CREATE INDEX, where an INSERT beginning is refused Busy;
- `test_insert_begun_during_create_index_build_is_refused_at_commit` keeps the case the test reached
  before, at the cursor point it yielded at: an INSERT begun while the index builds is refused at
  its COMMIT.
Fail-first at `95635eeab`: with every family's points taking the commit's domain again, so that
points of different machines collide, upstream's test fails, 1 of the core lib suite's 2,673.

### Under writes that never pause, neither log stayed bounded
2026-10-31 `e3736211a`, `06477fa5b`, `7db9477d9`, `2ea9a3362`.
`core/storage/wal.rs`, `core/mvcc/database/checkpoint_state_machine.rs`,
`core/mvcc/database/mod.rs`, `core/mvcc/database/background_checkpoint.rs`. In a two-minute round
of `fork/repro`'s `mvcc_rolling` (four writers committing without pause under synchronous NORMAL, a
64 KB threshold, the background checkpoint on), the rolled logical log grew to 1.96 GB and the WAL
to 4.66 GB, both about linearly. Three causes, each fixed:
- **A WAL restart waited for every reader of the database file.** A writer restarted the WAL only
  while no other connection of its process read the database file under read mark 0:
  `try_restart_log_for_write` upgraded the writer's own lock on read mark 0. Those readers read the
  database file alone, and a backfill still needs read mark 0 exclusively, so a restart cannot
  change what they read. Beside transactions that overlap without pause, as an MVCC database's do,
  some reader always held read mark 0 once the WAL was fully backfilled. A reader in another
  process never stopped the restart (upstream's `restart_ignores_db_file_readers`), and now one in
  the same process does not either, as in SQLite's `walRestartLog`. Test:
  `storage::wal::test::test_db_file_reader_of_another_connection_allows_wal_restart_but_stops_backfill`
  (before: the write appended at frame 13 after frame 12).
- **A checkpoint's frames waited for a backfill that never came.** A passive checkpoint backfills
  its frames right after its commit, and readers of the database file refuse that while they read.
  The next checkpoint then began on a WAL not fully backfilled and appended to it. A passive
  checkpoint now first backfills what an earlier one left, then takes its snapshot, so that its
  write restarts the WAL. Test:
  `mvcc::database::test_a_passive_checkpoint_backfills_what_the_last_one_left_and_restarts_the_wal`
  (before: from frame 7 to frame 14, with no restart).
- **Commits outran the checkpoint.** A commit with the log `BEHIND` thresholds behind checkpointed
  inline only when no checkpoint ran, and under writes that never pause one nearly always does. It
  now waits for the checkpoint running on its database to end, parked as a group-commit waiter is,
  unless that checkpoint is stepped on its own thread. It then checkpoints inline if the log is
  still behind. Test:
  `mvcc::database::background_checkpoint::tests::test_a_commit_far_behind_waits_for_the_checkpoint_running_on_its_database`
  (with the wait taken out, 1,000 commits returned while the pool's checkpoint was held, ending
  306,063 bytes behind at a 4 KB threshold).
Measured on mt1 (cores 0-9 of a Xeon E5-2640 v4), in rounds of about 60 s with `mvcc_rolling`'s
`THRESHOLD` (`26b125fde`), alternating before and after, each round begun at a load under 12 of the
40 CPUs. At the 64 KB threshold, two rounds each: before, the log reached 20.6 and 22.5 MB, the WAL
572 and 814 MB, at 25.2k and 31.2k rows a second; after, 0.4 MB, 1.2 and 0.7 MB, at 37.8k and 38.3k.
At the default threshold (4,120,000 bytes), four rounds each: before, the log reached 30.8-43.9 MB
and the WAL 488 MB-1.28 GB; after, 19.6-23.4 MB and 15.8-22.5 MB. The rows a second were level,
33.7k, 38.3k and 39.0k before against 38.0k, 39.8k and 41.5k after, with one round each way at
about 25k while another job raised the load past 20. On this laptop, whose disk stalls fsyncs for
seconds under load (33 s once during the round), the writers now wait the stalls out: in a
two-minute round, 5.4k rows a second against 81k, with the log at most 0.5 MB and the WAL 45 MB
against 1.96 GB and 4.66 GB.

### A checkpoint asked for beside a running one did nothing and reported success
2026-10-31 `3bd2d58fc`. `core/mvcc/database/checkpoint_state_machine.rs`,
`core/mvcc/database/background_checkpoint.rs`. Under passive checkpoints one checkpoint runs on a
database at a time, and one that found another running returned at once with an empty result. That
suits a commit's own checkpoint, whose work the running one does. But `PRAGMA wal_checkpoint`,
`Connection::checkpoint` and the checkpoint before a journal mode change got the same result, and
the pragma reported it as not busy: a TRUNCATE that did nothing reported success, the logical log
left as it was. The blocking path, whose lock refuses a second checkpoint, reports Busy (upstream's
`test_flag_off_truncate_busy_when_lock_contended`). The background checkpoint makes the overlap
common. WorkReef cognition's erasure check found it once it turned the pool on: after TRUNCATE
checkpoints that reported success, the planted text had not reached the database file, and the
erased words were still in the logical log. Now only a commit's own checkpoint leaves the work to
the running one; any other reports Busy. A pool turn that meets a running checkpoint gives way to it
on that Busy, in place of a check before its checkpoint that left a window between the two.
Tests: `mvcc::database::test_passive_truncate_beside_a_running_checkpoint_reports_busy`. A
passive checkpoint stopped after its first step holds the database. On another connection, PRAGMA
wal_checkpoint(TRUNCATE) and `Connection::checkpoint` must each report Busy and leave the log as it
was, and once the running one ends a TRUNCATE empties the log. On the code before, the pragma
returned success. The pool's `test_a_turn_beside_another_checkpoint_waits_for_it` now meets the
running checkpoint at its gate. Both mutations are red, one at a time: the gate's empty result
restored fails both tests, and a pool turn that counts Busy as a failure fails the pool's.

### Beside writers, a TRUNCATE left what came before it in the logical log
2026-10-31 `eeeeedc1e`. `core/mvcc/database/checkpoint_state_machine.rs`,
`core/mvcc/persistent_storage/logical_log.rs`, `core/mvcc/persistent_storage/mod.rs`,
`core/vdbe/execute.rs`. Under passive checkpoints writers commit while a checkpoint runs. When a
commit landed after a TRUNCATE's snapshot, the TRUNCATE kept the log segment holding it, and with it
every frame from before the TRUNCATE, and still reported success. A deletion checkpointed that way
left the deleted rows' values in the log's files until some later checkpoint freed the segment, and
nothing told the caller when that happened. WorkReef cognition's erasure check found it beside a
writer committing every 10 ms: 20 runs of 20 left the erased values in the log.

Now an explicit TRUNCATE runs checkpoint passes until the log holds no segment of the generation it
began beside, or an older one:
- The first pass empties the WAL and seals that segment, or readies a file to roll into, and a later
  pass frees it. The TRUNCATE returns once nothing committed before it began is left in the WAL or
  the log.
- The later passes write only what was committed after the first one's snapshot, so they run as
  passive passes: a reader of the WAL, which a TRUNCATE must wait out, does not hold them back. A
  first version ran every pass as a TRUNCATE. Beside a writer committing every millisecond,
  WorkReef's check then stayed Busy for 30 s, where a single pass had got through.
- It holds `checkpoint_in_progress` from its first pass to its last, so no other checkpoint runs in
  between.
- A pass that leaves the log as it found it can free no more, as when a commit made before the
  TRUNCATE has not finished. The TRUNCATE then reports Busy, never a success that leaves those frames
  in the files. Stepped again after Busy, the same `PRAGMA wal_checkpoint` goes on toward its first
  attempt's goal, so commits made since it began do not hold it back. A new call of
  `Connection::checkpoint` starts afresh.

The log counts the segments it begins, a roll or a truncate beginning the next
(`LogicalLog::generation`), and reports which it holds (`DurableStorage::logical_log_hold`). A
storage that does not count them reads as one segment. A commit's own checkpoint and the pool's are
passive, and unchanged.

Tests:
- `storage::erasure::a_truncating_checkpoint_beside_a_writer_leaves_no_deleted_value_in_any_file`:
  rows are inserted, half of them checkpointed into the file, and deleted, and a TRUNCATE runs beside
  a writer that commits once each of its passes has taken its snapshot. No deleted value is left in
  the database file, the WAL or any of the log's files, and every live value and every row
  committed beside it is found. On the code before, 200 deleted values were left in the log.
- `mvcc::rolling_log::test_a_truncate_that_cannot_free_what_came_before_it_reports_busy`:
  a commit still being made, below every other, keeps any snapshot from covering them. The TRUNCATE
  rolls the log, can free no more and reports Busy, its frames kept; once the commit is made, the
  next TRUNCATE empties the log. On the code before, it reported success.
- `mvcc::rolling_log::test_a_truncates_later_passes_run_beside_a_reader_of_the_wal`:
  a reader begins on another connection once a later pass has written the WAL, and the TRUNCATE
  completes beside it. With every pass a TRUNCATE, it reported Busy.
- `mvcc::rolling_log::test_a_busy_truncate_stepped_again_goes_on_toward_its_first_goal`:
  a TRUNCATE statement that reported Busy is stepped again after more commits and finishes in one
  pass. Started afresh, it took more.
- Upstream's `test_passive_truncate_keeps_log_frames_committed_after_snapshot` now checks that the
  first pass keeps the commit that landed after its snapshot and that the next pass checkpoints it,
  leaving the log empty. With upstream's bug (#8076) restored, it still fails.

Each mutation is red, one at a time: no goal; the goal one generation short; success where a pass
moved nothing; the gate taken again for each pass; the later passes run as TRUNCATEs; a busy retry
that forgets its goal; later passes that do not look at the log; and upstream's #8076 bug.

### A TRUNCATE needed a moment with no reader at all
2026-10-31 `14aa899e1`. `core/storage/wal.rs`, `core/mvcc/database/checkpoint_state_machine.rs`,
`core/mvcc/database/mod.rs`, `core/mvcc/database/background_checkpoint.rs`, `core/vdbe/execute.rs`,
`core/vdbe/mod.rs`, `core/statement.rs`, `core/timer.rs`. A TRUNCATE checkpoint took read mark 0 and
the write lock when it started and kept read mark 0 to its end, so every reader that began meanwhile
pinned a WAL read mark, and resetting the WAL needed read marks 1 to 4 free. It finished only at a
moment with no reader of either kind, and otherwise reported Busy, which a busy timeout turned into
sleeps and retries. Beside a writer committing every millisecond, WorkReef cognition's erasure
check, retrying it on Busy, completed 17 TRUNCATEs of 20. The slowest took 41.6 s, and 3 did not
finish in 45 s. And with the background checkpoint on, a long capture kept the pool checkpointing
back to back, taking the database's checkpoint again between one and the next: its smoke's TRUNCATE
stayed Busy for its whole 30 s busy timeout.

Now a TRUNCATE under passive checkpoints, stepped with a waker on a connection with a busy timeout,
follows SQLite's rule, and waits for what holds it parked, not asleep:
- It copies the WAL as FULL does and publishes the backfill, which lets read mark 0 go. It then
  restarts and truncates the WAL beside readers of the database file (`Wal::restart_and_truncate`).
  Readers that begin after the backfill read the database file and never hold it; only readers of
  frames it copied can, and they end.
- Where something holds it, it parks: the checkpoint or write lock, a reader of the database file
  while it copies, a reader pinned below a frame it copies, a reader on a read mark when it
  restarts, another checkpoint running on another thread, or a commit still in flight that its
  pass could not cover, so that the pass freed nothing (`MvStore::park_until_commits_end`, woken as
  each transaction leaves in `remove_tx`). The statement suspends on a completion that the release
  or the end ending that wait completes (`WalCoordination::park_until`, which judges the wait from
  the locks' words without taking one), and goes on where it stopped once woken. Nothing polls.
- It parks for at most its busy timeout, counted from its first park. A timer then ends the park
  (`core/timer.rs`, which the SDK kit's busy waits now use too, in place of their own), and the
  statement reports Busy with every lock let go and no busy-handler retry, as the wait it would
  sleep through is spent. Without a busy timeout it reports Busy at once, as SQLite does; with a
  busy handler of the caller's own, it reports Busy to that handler.
- The checkpoint pool gives way to an explicit checkpoint waiting for the one running: before each
  of its checkpoints it looks, and defers its turn while one waits
  (`MvStore::explicit_checkpoint_waits`).
- Stepped without a waker, a caller that cannot suspend gets Busy at once, as before, and its busy
  handler decides: a blocked thread could not be woken by a reader on that same thread.
- Reset or dropped, a parked statement lets its locks go.

Beside the same 1 ms writer, stepped as an async host steps it with a 30 s busy timeout, 20
TRUNCATEs of 20 completed: median 58 ms, slowest 102 ms. Each parked two to four times, for 2 to
7 ms in all, and none reported Busy or slept.

Tests, each stepping `PRAGMA wal_checkpoint(TRUNCATE)` with a waker that counts its wakes:
- `mvcc::rolling_log::test_a_truncate_parks_on_a_reader_of_the_wal_until_that_reader_ends`:
  a reader of the frames the TRUNCATE copies keeps it parked, and stepped again it stays parked.
  Nothing wakes it while that reader reads, not even a reader that begins meanwhile on the
  database file. The first reader's end wakes it, and it ends while the later reader still reads.
- `..._parks_on_a_reader_of_the_database_file_until_it_ends` and
  `..._parks_on_a_reader_pinned_below_its_frames_until_it_ends`: the two waits before its copy.
- `..._parks_on_a_checkpoint_running_on_another_thread`: it waits for that checkpoint to end.
- `..._parks_on_a_commit_its_pass_cannot_cover_until_that_commit_ends`: the commit's state alone
  does not wake it; its end does, and the TRUNCATE then frees the log.
- `test_a_parked_truncate_reports_busy_at_its_busy_timeout_and_lets_its_locks_go`: woken at its
  busy timeout while its reader still reads, it reports Busy and holds nothing; run again once the
  reader ends, it ends.
- `test_a_truncate_without_a_busy_timeout_reports_busy_beside_a_reader` and
  `test_a_truncate_with_a_busy_handler_of_its_own_asks_it_rather_than_park`.
- `test_a_parked_truncate_reset_lets_its_locks_go`: after a reset, the next checkpoint runs.
- `background_checkpoint::tests::test_the_pool_gives_way_to_an_explicit_checkpoint_waiting_for_it`:
  a TRUNCATE parked on the pool's checkpoint, which owes another, is woken by its end and runs
  before the pool's next one, which defers.
- `test_a_truncate_stepped_without_a_waker_reports_busy_beside_a_reader`.

Each mutation is caught, one at a time: no wake; never parking; waking every waiter on every
release; no park for the starting locks, for a pinned reader or for the restart; a restart that
holds read mark 0, which hangs beside a reader of the database file; parking without a waker,
which hangs a blocking caller beside its own reader; a pool that never gives way, or a waiting
checkpoint never counted, either of which parks the TRUNCATE again behind the pool's next turn; a
park with no deadline, or with no timer at it; a spent park that the busy handler retries, or that
keeps its locks; a park on a connection with a busy handler of its own; a pass that freed nothing
reporting Busy, as before; a transaction's end that wakes nothing; and a wait that does not count
the commits still preparing.

### A dropped transaction the engine had ended poisoned its connection
2026-11-22 `a1190165a`, on branch `commit-replicator`; upstream `main` has the same code.
`bindings/rust/src/connection.rs`. A `Transaction` dropped unfinished marks its connection to roll
back on its next use. When the engine had already ended the transaction, as an `OR ROLLBACK`
conflict does, or a write a database that no longer takes commits refuses, that `ROLLBACK` failed
with "cannot rollback - no transaction is active" and returned before the mark was cleared: every
later statement on the connection failed so, for good. The forge's writer met it as its node
lost the lead and took it back, and wrote nothing more. A connection in autocommit has no
transaction left to end, so the mark is cleared and nothing runs, as rusqlite's
`Transaction::finish_` skips the rollback when the connection is in autocommit.
Test: `a_transaction_the_engine_rolled_back_and_was_dropped_leaves_its_connection_working`
(`bindings/rust/tests/integration_tests.rs`), through a statement and through a batch: each
failed so without the fix.

### A reader carried past an explicit COMMIT left a transaction that took the next write
2026-12-04, in the merge of upstream `ae5a785a0`.
`core/vdbe/mod.rs`, `ProgramState::can_autocommit_now`. Under MVCC a statement that read inside an
explicit transaction began none, so it owned no cleanup. A COMMIT beside it handed it a successor
(see "Under MVCC a writer beside a reader deferred its commit"), and when it finished or was
dropped nobody ended that successor: the connection was in autocommit mode with a transaction
still open. The connection's next INSERT joined it, returned Ok and was never committed. Another
connection did not see the row, and it was gone after a restart. Measured on `221739773`:
`SAVEPOINT s`, five inserts, a SELECT stepped to its first row, COMMIT, the SELECT dropped,
`INSERT INTO t VALUES (5)`: the same connection counted 6, another counted 5, and the reopened
database held 5. In autocommit mode the last statement holding a part in the transaction now ends
it whether or not it began it. Found by upstream's
`statements_of_a_connection_wait_for_its_yielded_commit`, which leaves such a reader open and
counts the rows after a restart. An interrupt or an error takes a statement out of the transaction
at once (`Statement::finish_step`), before the reset that runs its cleanup, so the statement
remembers that it left a part (`ProgramState::left_txn_part`) and its reset ends the transaction
as well. Test: `a_write_after_a_reader_carried_past_a_commit_is_committed`, with the reader
dropped, run to its end and interrupted.

### Upstream refuses a statement beside a commit; the fork has it wait, through the checkpoint too
2026-12-04, in the merge of upstream `ae5a785a0`.
`core/statement.rs`, `Statement::_step`. Upstream now fails a statement stepped while a commit of
its connection is in progress with `StatementsInProgress`, from the commit's first yield until its
state machine is gone (`Connection::n_active_mvcc_commits`), which covers the auto-checkpoint a
commit runs after it lands and the attached databases it still has to commit. The fork's rule for
the same moment is that the statement yields and goes on once the commit has landed
(`Statement::wait_for_sibling_commit`), and it ended at the landing. It now lasts as long as
upstream's refusal does, on upstream's counter (the fork's own `mv_commits_in_flight` is gone), so
the window upstream closed is closed here as well: an INSERT run during the auto-checkpoint was
lost, and a ROLLBACK then removed an attached transaction the COMMIT went on to report committed.
A wait only ends if somebody steps the commit. A blocking run (`Connection::execute`, the
`run_*` loops, the SDK's synchronous step) on the thread that stepped the commit last can never
see it land, so `Statement::wait_io` refuses it there with `StatementsInProgress`, as upstream
refuses every statement; on another thread it gives up its time slice between steps.
`Connection::close` is refused as upstream refuses it. Upstream's three tests of the rule
(`statements_of_a_connection_wait_for_its_yielded_commit`, `..._a_yielded_nextval_commit`,
`..._the_auto_checkpoint_of_its_commit`) expect a step that yields where they expected the error,
and the first expects the error from `Connection::execute`.

### Kept cached pages beside a sync pull: committed frames taken away, and pages cut off the end
2026-12-04, in the merge of upstream `ae5a785a0`.
`core/storage/wal.rs` (`FramePages::commit`, `uncommit`, `WalFile::frame_record_moved`). Upstream
now lets other connections run while a sync pull reverts the database beside them (`de6e68e9c`).
"A read keeps the cached pages no other connection wrote" held three assumptions the pull broke.
- Only uncommitted frames are ever taken away. A pull rolls the log back to its revert watermark,
  taking committed frames another connection read, and writes other pages in their place. The
  record now knows how many frames are committed (`WalCoordination::frames_committed`, before each
  commit is published): a rollback or a frame written over below that mark advances the record's
  epoch, and every connection's next read drops its whole cache. A transaction's rollback of its
  own frames advances nothing.
- Every changed page has a frame. A commit that shrinks the database writes none for the pages it
  cuts off, so a connection kept one cached past the end, and when the database grew into that
  page number again `allocate_page_with` panicked in the page cache ("Attempted to insert
  different page with same key"); a read of the page would have been served the old copy. The
  record keeps the database size each commit carries, and a commit that shrinks it, or that does
  not tell its size, advances the epoch. The committer keeps its own cache across a commit that
  cut nothing off, as it always has; after one that may have, it drops it like everyone else.
- A snapshot that compares equal means nothing changed. A revert can land on the frame a
  connection last read, so a read also compares the record's epoch with the one it last read in.
Measured on upstream's `concurrent_readers::readers_during_wal_page_pull` and
`..._and_checkpoint` (`sync/engine/tests/mvcc_logical_pull`): the page-cache panic in 29 of 30
runs before, none in 40 after. Those two tests still fail now and then with
`pull in round N: TursoError(Busy)`, the pull's 5 s busy timeout: 5 of 40 runs here, 9 of 40 on
upstream `ae5a785a0` itself. Tests: `storage::wal::frame_pages_tests`.

### Upstream's version 3 log headers switched off the rolling log
2026-11-28. `core/mvcc/persistent_storage/logical_log.rs` (`LogicalLog::new_header`),
`sync/engine/src/database_sync_operations.rs`. A log rolls only while its frames carry no portable
changes, which its header says by being version 2 (`LogicalLog::rolls`), unless a log replicator
takes the frames. Upstream began starting every new log as version 3 (`0db45d633`, 2026-11-17), so
that a copy built from appended bytes never needs the header rewritten, and no log rolled any more.
A log that rolls now starts as version 2 again, unless a replicator takes its frames or its first
frame carries portable changes, and upgrades as before. The sync engine reads a version 2 log as the
plain log it is: a pull of it fails with the same "no portable changes" error as a version 3 log of
plain frames.
Since 2026-12-04 (`39c29b098`) upstream also gives an empty log a version 3 header at its first frame and
at a truncate; a log with segments to roll through keeps its version there, until a frame with portable
changes upgrades it.
Also in the merge of 2026-11-28: a log read with the wrong key is refused, as upstream's encrypted frames refuse
it, where our reader used to end the log at the first frame it could not authenticate.
Tests: `persistent_storage::rolling_tests` (ten, among them `an_encrypted_log_rolls_and_recovery_decrypts_every_segment`,
which also checks the wrong key), `mvcc::rolling_log` in `tests/integration`, and
`plain_frames::pull_of_plain_frames_fails` in the sync engine's `mvcc_logical_pull` tests.

### Two checkpoint behaviours WorkReef Cognition relies on, held by tests of their own
2026-11-28. `tests/integration/wal/test_wal.rs`. In WAL mode, a commit's automatic checkpoint waits
while a reader holds a snapshot instead of failing the commit, and an explicit
`PRAGMA wal_checkpoint(TRUNCATE)` beside a reader is refused (busy, "database is locked") and
succeeds once the reader ends. MVCC has them already (`truncate_checkpoint_is_busy_while_a_reader_transaction_is_open`
and the passive checkpoint tests). Tests:
`wal::test_wal::an_automatic_checkpoint_waits_for_a_reader_and_never_fails_the_commit` and
`wal::test_wal::a_truncate_checkpoint_is_refused_while_a_reader_holds_a_snapshot`. Not yet shown
failing on a mutant.

### A purge's erasure of the logical log is durable: the checkpoint keeps its fsync
2026-11-28. `core/mvcc/database/checkpoint.rs` (`CheckpointState::FsyncLogicalLog`),
`core/mvcc/persistent_storage/{mod.rs,logical_log.rs}` (`sync_beside_appends`, `Slot::Free::unsynced`).
Upstream stopped fsyncing the logical log after a checkpoint truncates it: a crash that loses the
truncation brings the old frames back, but recovery skips frames at or below the checkpoint, so SQL
cannot see them. The bytes are still in the file, and the forge's purge records its erasure after a
TRUNCATE succeeds, so after a crash the record would stand over bytes that were not erased (the
auditor's A-486). The checkpoint keeps the fsync, run beside the commits' appends, between the log's
truncate and the WAL's, and each segment file a checkpoint frees carries a mark, new on every freeing,
until an fsync has covered its truncate (listed for an fsync only once the truncate has succeeded, so
no fsync clears it early and none of an earlier freeing clears a later one: A-490), so a rolled log's
sealed segments are erased durably too. A failed fsync fails the checkpoint. A log's generation
advances with its offset once its truncate has succeeded, not when it is issued (A-487).
Tests, in `tests/integration/storage/erasure.rs`, each on `UnreliableIo`, which loses every write no
fsync has covered:
`a_truncating_checkpoint_leaves_no_erased_byte_in_the_durable_log_after_a_crash`,
`a_truncating_checkpoint_leaves_no_erased_byte_in_a_freed_log_segment_after_a_crash` and
`a_truncating_checkpoint_fails_when_the_fsync_of_the_log_fails`; and
`mvcc::database::a_commit_lands_while_a_passive_checkpoint_is_parked_in_its_log_sync` (no commit
waits out the fsync).
Unit tests in `logical_log`:
`test_a_freed_segments_truncate_is_fsynced_after_it_succeeds_and_by_no_earlier_fsync` and
`test_the_generation_advances_only_once_the_truncate_has_succeeded`.
Each mutation is caught: no fsync state (all three crash tests fail); freed files not listed for the
fsync (the freed-segment test fails); listed before the truncate succeeded and a generation advanced
at once (the two unit tests fail).
Also from the audit of the merge: a restored encrypted database validates the key against every
segment of its log, not only the first (A-488; not covered by a test: the scenario needs a log
encrypted under another key than its database file); an FTS index of only filter columns is refused
with its own message (A-489); a header upgrade counts `portable_changes_required` as a frame does.
Two of upstream's tests assumed the checkpoint does not fsync the log and are adapted: the attach test
(`attach::test_attached_mvcc_auto_checkpoint_uses_attached_pager_and_sync_mode`) checks the commit's
fsync with no checkpoint in the way, and the power-loss test
(`mvcc::database::test_power_loss_after_checkpoint_recovery_skips_checkpointed_log_frames`) takes its
crash image at the log's fsync, before the truncation is durable.

### A transaction writes each page to the WAL once
2026-11-29 `e3099c719`.
`core/storage/wal.rs`, `core/storage/pager.rs`. A write transaction whose dirty pages do not fit the
page cache spills them to the WAL, and the WAL took a new frame for every spill of a page, and one
more at the commit, which also read every spilled page back and wrote it again. WorkReef's brain
test (32,768 rows into three tables with 132 indexes, one transaction, 2,000-page cache) wrote
3,339,972 frames for a database of 28,387 pages: 117.7 frames a page, a 13.8 GB WAL, 250 s.
SQLite writes that fill in 28,467 frames and 15.6 s. A connection that never sets
`PRAGMA cache_size` holds 2,000 pages (`PageCache::default()`, `DEFAULT_PAGE_CACHE_SIZE_IN_PAGES`),
though the pragma reads back -2000, the header's default, which only fills the connection's
`cache_size` field; only the pragma resizes the cache (`Pager::change_page_cache_size`). A run of
the repro with no pragma makes the read and write calls of a run at `cache_size=2000` (344,704 and
456,809 against 345,444 and 456,082) and not those of a run at 500 pages (764,142 and 817,029). The
forge sets no cache size, so a large landing into index-heavy tables met the same amplification at
2,000 pages. (An earlier version of this entry, and a correction to it, each said otherwise.)

A spill and the commit now write a page over the frame this transaction already gave it, as
SQLite's `walFrames` does (3.50.2, `sqlite3.c` 69892), except the page that carries the commit
marker, which is appended as in SQLite. The frames written over keep their old checksums, and every
frame after them chains from those, so the commit rewrites the chain from the first frame written
over to the last, before the WAL is synced (SQLite's `walRewriteChecksums`, 69843): a state of the
commit machine, `CommitState::RewriteChecksums`, whose reads and writes are completions, in batches
of 256 whole frames (headers and bodies, checked for their full length), so nothing blocks and
memory does not grow with the transaction. When a rewrite is owed, the commit's last frame goes to
disk without its commit marker, and the rewrite gives it the marker together with its true
checksum: the marker never lands beside a checksum that holds for the chain as it stood before
frames were written over, so a crash that lands that frame before theirs cannot commit a stale page
(the auditor's A-511). The rewrite's checksum is kept for `commit_prepared_frames`, and the
connection's chain is untouched until then, so a commit whose sync failed can be retried (A-512).
The pages written over are submitted before the appended frames. A raw frame after frames written
over first has the chain rewritten, which it then continues (A-514; refused until the merge of
2026-12-24, whose upstream tests ask for it). A frame written over, and every frame appended after
the first one was, is built without a checksum (zeroed until the rewrite gives it one): the
checksum is computed over a page body that a thrashing cache often writes over again before the
commit, and the rewrite recomputes it anyway. That is about 0.5 s of the 11 s of user time of the
repro's 32,768-row fill at a 2,000-page cache (5.6%; WorkReef's profile put 1.81 s of its slower
machine's 11.5 s extra in `recompute_wal_frame_checksum`). An I/O call of the rewrite that returns an error at
once, as `UnixFile` does for ENOSPC, leaves no half-done rewrite to resume: a retried commit starts
it over from the first frame written over (A-516), and a write transaction that ends leaves no
rewrite owed (A-517). `Wal` gains
`prepare_commit_frames`, `checksum_rewrite_needed` and `checksum_rewrite_step`; `PreparedFrames`
gains `overwrites` and `overwritten`. A frame at or below the committed mark is never written to,
and neither is a frame `write_frame_raw` wrote: a sync pull's frames sit above the committed mark
until its last frame commits them, and an earlier version of this change mistook them for spills.
A rollback to a savepoint keeps the rewrite owed by frames written over before it; the pager
already restores such a page as dirty (`rollback_to_snapshot`, as SQLite's `pager_playback_one_page`
does), so the commit writes it again. The commit replicator still receives every page of the
commit, now in page order. A commit with no spill and no repeated page is what it was.

Upstream has built the same since (2026-12-14, `9e9e3ca7a` to `d623f63ae`), for spills alone: its commit
still appends a frame for each page the transaction spilled, which it reads back for it. Ours covers the
commit too, so the merge of 2026-12-24 kept ours and took upstream's series out of `wal.rs` and
`pager.rs` (`Wal::write_frames_before_commit`, `rewrite_stale_checksums`, `TxChecksumChain`). Upstream's
integration tests of it are kept and run on ours, among them the power loss at each WAL write of a
transaction that wrote frames over (`wal::test_wal::test_power_loss_at_each_wal_write_…`).

What proves it: WorkReef's repro at 32,768 rows and a 2,000-page cache writes 28,153 frames for
28,184 pages in 19 s, and at 2,000 rows and a 200-page cache 1,878 frames for 1,908 pages (179,266
before); SQLite opens both and passes `integrity_check` with every row. Twenty-two unit tests in
`core/storage/wal.rs` (a page spilled twice, a commit over a spilled page, a rewrite across batches
and from a frame after the first, a last batch of one frame, a rollback, savepoint rollbacks, the
commit-marker page and the marker that waits for the rewrite, a retried commit, short reads and
writes, a committed frame, a raw frame, a raw session after frames written over, the written-over
page's state and the WAL's owed sync, writes and reads of the rewrite that fail at once) each fail on
a mutant of the code they cover (24 mutants run, all killed); five tests in `tests/integration/wal/test_wal.rs` (frames written against pages, SQLite
reading the WAL of a spilling commit, a crash image taken in the middle of a spilling transaction
that opens as the database before it, and an encrypted spilling commit recovered from its WAL under
its key) and one in `test_commit_replicator.rs` (a spilling commit's pages reach the replicator
once each, in page order).

### A commit's frame named its tables by an id a checkpoint could unbind
2026-11-30, on branch `fix-table-id`, in the commit that adds this entry.
`core/mvcc/database/mod.rs` (`populate_portable_changes`, `table_name_for_mv_table_id`,
`TableOrigins`), `core/mvcc/database/checkpoint.rs`.
Why: under full suite load a commit to the forge's state database failed with `portable changes
cannot resolve user data table id MVTableId(-165)` (`-139` on an earlier run) while a checkpoint
ran, and passed on a rerun (the auditor's A-665). A commit entry's table is logged as the id the
table was made with or, once a checkpoint has bound its root page in `table_id_to_rootpage`, as
the negative of that root page (`canonical_log_id`), read as the entry is built; the commit then
named each logged id for its frame by reading it as a root page in the connection's schema, the
shared schema and the live `sqlite_schema` versions of the MVCC store, and by the map last, which is
keyed by the id the table was made with. A checkpoint publishes in three steps beside commits (a
passive one, and a TRUNCATE one in a database opened with passive checkpoints, whose transactions
take no checkpoint lock): the root in the map, then the table's `sqlite_schema` version, then the
shared schema. A commit that read the map after the first and looked up the id before the second
found no table with that root page, and nothing under the negative in the map. The same race
wrote a delete without its row's key (its table found nowhere, and no error), and a logged id
that is also the id another table was made with named the commit's rows for that table: ids and
root pages are one number space, and ids are handed out before root pages are known.
What: a table is named by the id it was made with, kept from the write set (`TableOrigins`, only
when the commit writes portable changes), never by the id the log carries: by the frame's own
schema rows, then by the stores, each read by the table's own id and, on a miss, by the root the map
binds it to, read after the miss (a store that the publication passed between its reads has the
root, and the map has bound it by then: the order of the lookups is the order of the publication,
which `apply_checkpoint_publish_window` states and no reader may see go back), then, for a table the
frame drops or alters, by the schema row of its root. A delete names its table by the same id. A commit
whose entries give one log id to two tables, or that makes a table with the log id of one it writes,
is refused with an internal error, as its frame's object map could name only one. No lock and no
retry; the log format and the API are unchanged. `MvStore::publish_hook` (under `cfg(test)` and
`test_helper`) reports each step of a publication (`PublishPoint`) to a hook that can run another
transaction's steps in the middle of it.
Tests: in `tests/integration/mvcc_log_replicator.rs`, each run in about a second and none by timing:
a commit parked after its end timestamp builds its frame in the hook of a real passive checkpoint
after the map binds the root (it failed with `Corrupt(... MVTableId(-16))`) and after the
`sqlite_schema` version is patched; a commit of 1,100 deletes builds its first step's deletes
there (a frame 10,609 bytes long against 20,659 for one built after the checkpoint: the deletes had
lost their keys); a commit that builds across a checkpoint logs one table as two ids and its frame
names both; and the two refusals. Seen failing without the change: the first, the deletes and the
two refusals. The ids and root pages have a range each since 2026-12-24 (the entry below), so a
commit can no longer meet a refusal; the tests of the two now hold that the same commits are taken.

### A table's id could be the root page of another
2026-12-24, on branch `table-ids`, in the commit that adds this entry (audit A-1345).
`core/mvcc/database/mod.rs` (`FIRST_TABLE_ID`, `MAX_ROOT_PAGE`, `get_next_table_id`,
`move_ids_among_root_pages`), `core/mvcc/database/checkpoint.rs`, `core/storage/pager.rs`,
`core/vdbe/vacuum.rs`.
Why: the logical log names a B-tree by one negative `i32`: the negative of its root page, or before
it has one the id it was made with. Ids counted down from -2 (after a reopen from below the largest
root page), so a table could be made with the id -16 and a checkpoint could then give page 16 to
another. `bump_next_table_id_below` keeps only the ids that come after clear of a new page, not the
ones given. From there: a commit that wrote both tables was refused if it carried portable changes,
and taken if it did not; a database whose log makes the first and whose file has the second did not
open again (a panic, `both a negative root page and a positive root page: -16 & 16`); and a row
committed beside the checkpoint that gives its table a page, logged by the id, was put into the
other table by the reopen, without an error, as the row of `sqlite_schema` that says the id was not
replayed. One checkpoint with one commit beside it does the last.
What: root pages are `1..=2^30 - 1` and ids go from -2^30 down to `i32::MIN`: both fit the log's
`i32`, and the format is unchanged. `get_next_table_id` returns an error once the ids are used up,
where the log's writer panicked. A root page past the border is an error wherever one comes in: a
checkpoint's new B-tree (also from the freelist), a file as it becomes or opens as an MVCC database,
a VACUUM before it commits, and a `sqlite_schema` row of the log. An MVCC database ends at 2^30 - 1
pages (`PRAGMA max_page_count` says so; 4 TiB at 4 KiB a page), a WAL one where it did. A log of a
version before opens: an id among the root pages that a `sqlite_schema` row of it says is moved 2^30
down, the same at each replay, so a checkpoint after the reopen cannot give its number to another
table either. Where such an id is a root page of the file too, the log is `Corrupt` (it was a
panic), also if no other entry has the number yet: each commit to the table with that page adds one,
which could be of either table at the next open. A checkpoint at the end of the open would be a safe
way to take such a log, but only while neither table has another entry, and it would make each such
open write. Refusing takes nothing away: the version before did not open one either. It is `Corrupt`
too if such a row takes the place of the row of a table with a root page and the log does not show
that this one was dropped: a table altered beside the checkpoint that gave it the page looks the
same, and read as a new table it would lose its rows. That refuses one log too many, and has to: a
table dropped and made again by one transaction in the same row of `sqlite_schema`, with no reopen
since the checkpoint that gave it its page, as the log then does not say that the dropped row was in
the file. The sync engine keys the tables of a frame by the number without its sign
(`read_logical_replay_table_map`); the ranges keep those apart too. `TableOrigins` and its refusals
stay as a guard.
A row committed beside a checkpoint is no longer put into another table; that the reopen does not
lose it either is the next entry (A-1346).
Tests: `tests/integration/mvcc/table_ids.rs`, none by timing: the commits beside a checkpoint run
inside it, from a yield point. Seen failing without the change: the reopen after tables made beside
a checkpoint, the reopen after a commit of all of them (both the panic above), and the row in
another table (`made_0` had the row of `made_12`, and so on). The rest hold both ends of the ranges,
the ids after a reopen, logs with the old ids (those that open, and take commits to every page after
that, and those that are refused), tables made and dropped by one commit, DROP and re-create with a
trigram index, VACUUM and an attached database. In `tests/integration/mvcc_log_replicator.rs` the
two tests of the refusals ("both logged as", "for both") hold that the commit is taken and its frame
names every table. Tests that wrote a log by hand with an id of -100 or so write one of the range.
`test_recovery_replays_schema_op_after_data_op_in_frame` (upstream's) had its new table in the
`sqlite_schema` row of `t`, which no release wrote and the second refusal above is for; it is in the
next row now. Unit tests in `core/mvcc/database/tests.rs`: the borders, the ids after a bump, and
`TableOrigins`. Run `mvcc::table_ids` with `--cfg anodized_panic` too: the conditions of
`recover_replay_frame` compare the entries of a frame with the store, so `recover_process_frame`
gives them their ids before it.

### What is committed beside the checkpoint that gives its table a root page was lost by a reopen
2026-12-24, on branch `table-ids`, in the commit that adds this entry (audit A-1346).
`core/mvcc/database/mod.rs` (`LoggedRoot`, `resolve_logged_ids`), `core/mvcc/database/checkpoint.rs`
(`maybe_stage_logged_roots`, `apply_publish_window_ordered`), `core/vdbe/vacuum.rs`.
Why: a passive checkpoint runs beside commits. One with a timestamp above its snapshot logs a table
that the checkpoint is giving a root page by the id the table was made with. Recovery replays that
frame, but not the `sqlite_schema` row that says whose id it is, as the snapshot covers it. So the
reopened database had the rows under an id that no table has: they were gone without an error, and
the next checkpoint panicked (`Table ID does not have a root page`). An index entry or a DROP TABLE
of that kind failed the open (`Index with root page -5 not found in current schema`), and a table
altered beside the checkpoint lost all its rows. One commit beside one checkpoint is enough.
What: the checkpoint writes the id and root page of each B-tree it makes into the row `logged_roots`
of `__turso_internal_mvcc_meta`, in the pager transaction that makes them; recovery puts the root
page in the place of the id before it replays a frame, in the `sqlite_schema` rows too. The pairs
count for the replay boundary they were written with, so a version that does not know the row
leaves none that still count. A later checkpoint carries over those that a commit above its own
snapshot can have logged, without those of the B-trees it destroys, whose pages it can give to
others. Ids go on below the kept ones after a reopen. VACUUM copies none. An id that nothing
explains is `Corrupt` at the open, where it was a loss and a later panic; the panics on this path
are errors now.
A TRUNCATE or RESTART checkpoint in a database with passive checkpoints publishes under the clock's
lock too, as a passive one did: commits run beside it, and one that took its timestamp after the
publication's has to see the root pages.
Limits: a log that lost such a row before does not open now. An id is 8 bytes in the row, so a
checkpoint that makes 1,000 tables writes 8 KB more, once.
Tests: `tests/integration/mvcc/table_ids.rs`. Seen failing without the change: rows and index
entries committed beside the checkpoint (one table, and forty), tables altered and one dropped
beside it, and the files as a crash leaves them between the checkpoint's commit and its publication.
The same beside a TRUNCATE passed without it. Also: a checkpoint held below the publication by a
commit in flight carries the pair over, one that destroys the table does not, the next one forgets
it, an id kept is not given again, VACUUM, the clock's lock in every mode, an entry of no table, and
an old log with rows of a table its commit dropped. `logged_roots_are_read_as_written` in
`core/mvcc/database/tests.rs`.

### A table altered beside the checkpoint that gives it a root page was emptied by the next one
2026-12-24, on branch `table-ids`, in the commit that adds this entry (audit A-1353).
`core/mvcc/database/mod.rs` (`with_published_root`), `core/mvcc/database/checkpoint.rs`
(`publish_checkpointed_schema_roots`).
Why: an ALTER TABLE reads the row of `sqlite_schema` and writes it back some instructions later. If
a passive checkpoint published the table's root page in between, it wrote back the id the table was
made with, next to the version that had the page. The next checkpoint took the one for a DROP and
the other for a CREATE, and replaced the B-tree with an empty one: every row of the table gone,
live, without an error, and `PRAGMA integrity_check` said ok. Upstream's fix (#8077, `20dd1c153b`)
patches the versions that are in the chain when the root page is published; this one came after.
What: a version of a `sqlite_schema` row gets the published root page as it is inserted, under the
lock of its chain. The publication, which has the clock's lock throughout, binds the page in
`table_id_to_rootpage` first and then takes the lock of the chain to patch it. So an insert that has
the chain before the publication is patched there, and one that has it after finds the page in the
map; no order leaves a version with the id, and no transaction has to be aborted for it. The map is
read without a lock, so nothing waits for the publication with a chain locked. Between the two steps
an ALTER leaves a chain in which the old version has the id and the new one the page. The commit
cannot see that, as it takes its timestamp under the clock's lock, so after the publication; and
`BuildLogRecord` compares the two by the root page they resolve to, as it would leave the rows
written after the ALTER out of the log if it took them for two B-trees. The publication counts the
new version as the newest, or it would list the page as one of a dropped table.
`resolve_schema_negative_roots`, with which a connection adopts the shared schema, moves the names
in `table_names_by_root_page` along (`conn_raw_api`): a portable change asks there for the id first,
and an entry left for the id would name the table as it was called before a later RENAME.
Tests: `tests/integration/mvcc/table_ids.rs`, a checkpoint before every instruction of the
statement, after it, and at five points of the commit, for BEGIN and BEGIN CONCURRENT, read from the
log after a crash and again after the next checkpoint. Seen failing without the change: ADD COLUMN,
RENAME TO and RENAME COLUMN, each at four instructions, and DROP COLUMN (`left: [] right: [(1,
"first")]` after the next checkpoint). CREATE INDEX lost nothing.
`a_table_altered_between_the_steps_of_a_publication_keeps_its_rows` holds the statement before every
instruction and lets it go on inside the publication, after the page is bound and after the row is
patched; `a_commit_waits_for_the_publication_that_its_alter_table_ran_into` has the commit begin
there: without the lock and the comparison in `BuildLogRecord` the reopen had no row of the table;
either one alone keeps them.

### `PRAGMA integrity_check` said "never used" of the page of a table dropped beside a checkpoint
2026-12-24, on branch `table-ids`, in the commit that adds this entry.
`core/database.rs` (`with_published_roots`), `core/connection.rs`, `core/vdbe/execute.rs`
(`track_dropped_root_page`).
Why: the page of a dropped table stays in the file until the next checkpoint, and
`dropped_root_pages` of the schema says so to `integrity_check`. The page was missing there in two
cases, and the check reported `Page 16: never used` of a sound file until the next checkpoint. A
DROP whose schema still had the id of the table left the page out, although a checkpoint had made it
meanwhile. And a transaction that changed the schema of any table beside a checkpoint put its older
copy in the place of the shared schema as it committed, without the root pages and dropped pages the
checkpoint had published there; a connection that began with that copy and dropped such a table left
its page out too. No data was at risk.
What: DROP asks the MVCC store for the root page, and a commit that shares its schema first takes
over what was published since its copy was made, under the lock of the shared schema.
Tests: `tests/integration/mvcc/table_ids.rs`, the last three, seen failing without the change: DROP
TABLE with a checkpoint at every moment of its transaction, ALTER TABLE of another table with the
DROP after it, and the same in an attached database.
`portable_changes_name_a_renamed_table_after_a_schema_change_beside_a_checkpoint` in
`tests/integration/mvcc/database.rs`: the names by root page go along with the pages.

### The written condition of the version GC did not know the drop under open snapshots
2026-12-24, on branch `table-ids`, in the commit that adds this entry.
`core/mvcc/database/mod.rs` (`gc_removed_only_dead_versions`).
Why: since `d25ad92b24` (2026-11-12) a passive GC drops the last current version of a table row
while snapshots are open, if each of them reads the row from the B-tree. Upstream's condition
(`80fea41894`) allows that drop only when none is open, so a build with `--cfg anodized_panic`
panicked on every one. Six integration tests did; the core's unit tests do not come there.
What: the condition takes the bounds that the GC decides by, and allows such a drop only if the
version committed at or below what every open transaction reads from the B-tree, and their read
marks reach the frame that has it. With no snapshot open it asks for the frame as well, which
upstream's does not. No GC changed.
Tests: `the_gc_condition_refuses_a_current_version_that_a_reader_needs` in
`core/mvcc/database/tests.rs`, built with that flag, and `mvcc::database` of the integration tests
with it.

### An open scan left out a row its own transaction had written with a refusing write
2026-12-24, on branch `missread-fix`, in the commit that adds this entry.
`core/mvcc/database/mod.rs` (`insert_version_refusing`).
Why: a scan holds the next entry of the version store, and looks for it again if its transaction has
written since. It learns that from `table_rows_epoch` first and asks the transaction only if that
has risen. A refusing insert (`refuse_unseen`) did not raise it, since `858f2d5427` (2026-10-30)
made it apart from the other. A scan before a row that only the B-tree held, which such a write then
gave a new version, found the B-tree row superseded and never looked for the version: the row was
missing from the answer. Only the cursors `ivf_rq` opens on its own tables write that way, and
nothing is known to have read wrongly; any other write of a table row in between, by anyone, hid it.
What: a refusing insert raises the epoch as every other does.
Tests: `a_scan_sees_a_refusing_write_of_its_own_transaction` in `tests/integration/mvcc/database.rs`,
seen failing without the change (`["a", "c"]` for three rows).

### A write panicked when the GC dropped the copy of the row under it
2026-12-24, on branch `missread-fix`, in the commit that adds this entry (audit A-1355).
`core/mvcc/cursor.rs` (`insert`), `core/mvcc/database/mod.rs` (`supersede_or_insert_row`,
`insert_version_of_tx`, `insert_index_version`).
Why: a cursor's insert looked in the version store for the version its transaction reads, let the
lock of the chain go, and then took it again to end that version and add the new one. Since
`d25ad92b24` (2026-11-12) a passive GC drops the copy of a row that every open transaction has in
its B-tree, the writer's too, and could do so between the two. The write then had nothing to
supersede, and `read found a visible version but update could not supersede it` panicked, in a
release build as well. A checkpoint on another thread is all it takes. Of the SQL statements tried,
only `INSERT ... ON CONFLICT DO UPDATE` writes straight over the row; UPDATE and REPLACE delete it
first. `ivf_rq` writes over rows of its own tables in the same way (`Step::Put`, by reading).
What: the look and the write are one step under one lock of the chain, in the path that every insert
of a cursor takes, so that a row of `sqlite_schema` still gets its published root page there. If the
version is there it is superseded as before; if it is gone, the new one goes in as a version over a
row of the B-tree, as when the GC had run before the write. The space for the new version is
reserved before the old one is ended. A version whose creator aborted meanwhile ends the write with
CommitDependencyAborted, where a moment before the abort was marked it panicked too.
A cursor's delete decides under one lock already: a table cursor on a covered row stands on the
B-tree's row, and writes a tombstone if the copy is gone. An index's copies do not drop while a
transaction is open.
Tests: `tests/integration/mvcc/passive_drop.rs`: ten transactions, each with the drop at every write
of a cursor in turn, read before and after the commit, after a checkpoint and after a reopen; and
two transactions that write the row. Both seen failing without the change, with the panic above. If
the new version does not say that the B-tree has the row, an upsert followed by a DELETE brings the
row back at the next checkpoint, and the first test fails.

### Why an index's copies stay in the version store while a snapshot is open
2026-12-24, on branch `missread-fix`, in the commit that adds this entry (audit A-1354). No
behaviour changed. `core/mvcc/database/mod.rs` (`gc_index_chain_now`).
Why: since `d25ad92b24` (2026-11-12) a passive GC drops the copies of rows that every open
transaction has in its B-tree. `c42b086d87` (2026-11-13) took indexes out of that again, after
vector staging's covering-index count had read 0 for 64 entries just committed, whose copies were
all in the store; the read that missed them was not found.
What was found: an index cursor stands on the copy of an entry that its B-tree covers too, where a
table cursor takes the row from the B-tree. If the drop takes the copy between two instructions, the
entry has no record, and `IdxGT` takes that for the end of the index: every entry after it is
missed, with its copy still in the store. In the same way `Column` reads NULL, and a delete writes
no tombstone, so the entry of a deleted row stays in the B-tree. The cause is shown by reproduction,
on the parent of `c42b086d87` and with the drop put back on this tree, so upstream's rewrite of the
cursor (`0d4c78b480`) did not end it. That it was the case of 2026-11-13 is inferred: the symptom is
the same, but it takes an older covered entry ahead of the 64, and the statement of that day is not
known. Until an index cursor takes covered entries from the B-tree, the copies have to stay.
Tests: `tests/integration/mvcc/passive_drop.rs`, with a passive checkpoint before every instruction
of the count: whole as it is, and 0 with the drop put back by a test seam, which only these tests
set; and the entry that a delete leaves behind.

## Additions

### Background checkpoint (`PRAGMA mvcc_background_checkpoint`)
2026-10-28 `b207b3dec`; 2026-10-30 `1c934b336`, one pool for many databases.
`core/mvcc/database/background_checkpoint.rs`, wired in `core/mvcc/database/mod.rs`; the pragma
in `sqlite/parser/src/ast.rs`, `core/pragma.rs`, `core/translate/pragma.rs`, `core/connection.rs`.
On, the commit that crosses the MVCC checkpoint threshold hands the checkpoint to its store's
checkpoint pool and returns, so no writer pays for one. Off by default, since the pool's threads
step the IO backend beside the host's own. Encrypted databases and ones read through an external
page codec keep their inline checkpoint, so key material stays on the connections given it.

A pool (`CheckpointPool`) runs the checkpoints of any number of databases on a bounded number of
threads. Every store starts on the process's shared pool, which runs a quarter of the available
parallelism at a time, at least one checkpoint and at most eight; a store can be given another
(`MvStore::set_checkpoint_pool`), one per storage device for instance. Threads start as work comes
in and stop after ten idle seconds. A database waits in the queue at most once and is checkpointed
by one thread at a time; a commit asking while it is queued or checkpointed sets a bit and takes no
lock. The queue is served in turn: a database still past its threshold after 50 ms of checkpoints
goes back to the end of it while another waits. The pool holds a database by a weak reference and
opens a connection for each turn, without the connect-time statistics query, so it neither keeps a
closed database alive nor counts as one of its connections between turns. An attached database
hands its checkpoints to its store's pool too.

What a thread used to sleep for is a timer, and an idle thread keeps them all, so the pool waits on
one timer whatever the number of databases; timers due within 10 ms fire together. After a turn
that left a log a checkpoint could not truncate, the pool looks at the log 100 ms later and, once it
has stayed the same size, checkpoints to empty it. A turn that fails, or finds another checkpoint
running on its database, is retried 10 ms later, the delay doubling up to a second, holding no
thread. Once a database's uncheckpointed log reaches four thresholds, whether the pool fell behind
or its turns fail, its commits hand nothing to the pool. Each waits for a checkpoint running on the
database on another thread to end, then checkpoints inline if the log is still that far behind
(`7db9477d9`, "Under writes that never pause, neither log stayed bounded"). A turn that panics is
caught: the pool counts it, turns that database's background checkpoint off, and goes on serving
the others. A pool whose thread limit is zero lets go of its databases and their commits checkpoint
inline. `CheckpointPool::stats` reports the threads, the queue, the timers, and the checkpoints,
failures, deferrals, inline checkpoints and panics, with the time spent checkpointing and waiting in
the queue.

Two defects of the thread per store are gone. At `mvcc_checkpoint_threshold = 0` an empty log counts
as past the threshold, so the thread checkpointed it forever; the pool stops once the log is covered.
And its test failed 2 times in 160 runs: after a checkpoint that emptied the log, commits under the
threshold leave a small log that no request follows, by design, and the test waited for an empty
log. The test now holds the pool's checkpoint after its snapshot and commits behind it, which makes
the checkpoint keep the log, and waits for the pool to empty it once the writes pause.

Tests, in `tests/integration/mvcc/background_checkpoint.rs`, each on a pool of its own:
- `test_background_checkpoint_runs_off_the_commit_and_truncates_when_writes_pause`,
  `test_a_kept_log_waits_for_its_writes_to_pause`, `test_background_checkpoint_is_off_by_default`;
- `test_one_pool_checkpoints_many_databases_on_its_threads`: 24 databases on two threads;
- `test_databases_wait_in_the_queue_while_every_thread_is_busy`: three databases ask while the one
  thread is held in a turn: they wait in the queue, no second thread starts, and one dropped while
  it waits leaves the queue at once;
- `test_a_database_dropped_with_a_timer_armed_leaves_the_timers`;
- `test_a_database_past_its_threshold_after_a_slice_gives_way_to_another`;
- `test_a_failing_checkpoint_is_retried_later_and_holds_no_thread`, through a failure point at
  `CheckpointYieldPoint::BeforeCollectTableRows`;
- `test_commits_checkpoint_inline_while_the_pool_is_far_behind_on_their_database`,
  `test_a_turn_beside_another_checkpoint_waits_for_it`,
  `test_at_a_threshold_of_zero_the_pool_stops_once_the_log_is_covered`;
- `test_a_dropped_database_leaves_its_pool_and_the_idle_threads_stop`,
  `test_a_store_moved_to_another_pool_leaves_the_first`, `test_a_turn_that_panics_is_contained`,
  `test_a_pool_without_threads_leaves_checkpoints_to_the_commits`,
  `test_an_attached_database_checkpoints_on_its_pool`.
A flake hunt runs every test whose path names rolling or background_checkpoint, 8 runs side by side,
25 times each. The first found `test_a_failing_checkpoint_is_retried_later_and_holds_no_thread`
failing 2 times in 200: it let the pool's turns succeed before the commits it expected to
checkpoint inline, so a turn could checkpoint first and no commit had to. Its turns now fail until
those commits are done. On mt1 at `26b125fde`, 200 of 200 runs passed. On this laptop the hunt fails
whole batches at once, every process at the same instant, during its disk's fsync stalls (one
checkpoint took 23.9 s), so a hunt there does not measure the tests: 600 of 600 runs passed in one
hour at `95635eeab`, and 176 of 200 and 151 of 200 in others.
Fail-first, one mutation at a time over the pool's and the rolling log's tests at `f5a429b2e`,
12 of 12 red:
- a database past its threshold keeps the thread whoever waits: the slice test;
- a failed or deferred turn is retried at once, without backing off: the retry test and the kept
  log's;
- commits never checkpoint inline however far behind the pool is: the retry test and the inline
  one;
- a turn checkpoints beside another checkpoint: its test;
- threads start past the limit: the queue test;
- at a threshold of zero an empty log is past it: the zero-threshold test;
- a kept log is never looked at again: 4 tests;
- a dropped or moved store stays in the pool: the timer test and the queue test;
- a pool without threads still takes requests: its test;
- only the main database hands its checkpoints off: the attached database's test;
- a turn that panics takes its thread down: its test;
- a kept log is checkpointed at each look, whether or not writes went on: the kept log's test.

mt1, the bench's `mvcc_control` with the thread per store (2 writers, a maintainer rewriting 64-row
batches, a reader; 256 KB threshold), 20 runs each way, all passing: writer commit p99 19.9 ms inline
→ 5.3 ms with the thread (medians of the runs; worst run 25.3 → 6.9 ms), worst commit 28.7 → 9.1 ms
(medians), and the log 0 bytes after writes pause in all 20 runs against 160 KB left inline. Every
commit over 100 ms is matched by an fsync of about its length in the same run. `ivf_mvcc`
(8 writers × 4,000 vectors of 128 dimensions under maintenance) passed its 520 checks in all 7
runs, 97-110 s each with the thread against 137-211 s inline.

### The logical log rolls under writes that never pause
2026-10-30 `fdcdb1259`, `dd5a85501`; `fork/repro`'s `mvcc_rolling`, `f5a429b2e`.
`core/mvcc/persistent_storage/logical_log.rs`, `core/mvcc/persistent_storage/mod.rs`, recovery and
the completion of an interrupted checkpoint in `core/mvcc/database/mod.rs`,
`core/storage/journal_mode.rs`. A passive checkpoint truncates the logical log only when no commit
landed after its snapshot, which under writes that never pause never happens: the log kept every
frame it was ever given, so it grew without bound, and recovery replayed all of it. In three
rounds of up to 30 s of `fork/repro`'s `mvcc_rolling` at `95635eeab` (four writers committing
without pause, a 64 KB threshold), the log reached 850 MB with the roll taken out and 377 MB with
it: the roll alone keeps the log in few files, not in small ones. "Under writes that never pause,
neither log stayed bounded" bounds their size.

The log of every MVCC database's default storage (`Storage::new_rolling`) now rolls through four
files, `.db-log` and `.db-log.1` to `.db-log.3`. A checkpoint that has to keep frames seals the
segment being written, at once or, while a frame is being written, as soon as it lands, and the
next frame goes to a free file. That segment's header holds where it sits in the log
(`LogSegment`, in the header's reserved bytes, under flag bit 0): its number, which no file has
held before; its predecessor's number; the log offset and running CRC its predecessor ended with,
which it starts at and chains from; and the newest commit before it. A later checkpoint that
covers every commit of a sealed segment truncates its file, which a later roll reuses; once every
commit is covered the log resets as before, into a numbered segment. The fsync of a commit also
covers the frames written before a roll, which are in the sealed segment's file. The first roll
readies a file, creating and fsyncing it, and the next rolls into it. A log whose frames carry
portable changes does not roll, as their readers follow a single file. Offsets the checkpoint
threshold counts run across segments.

Recovery reads every file's header and begins at the newest segment, going back through the
predecessors while a segment's prior commits include one no checkpoint covered; a needed
predecessor that is missing fails the open. It replays those segments as one log. A segment that
does not begin where its predecessor ended, with the CRC it ended with, was written past a torn
tail: it is not replayed, its file is freed, and the next segment takes a number past it. Completing
an interrupted checkpoint at open rewrites the newest segment's header, in its own file. As a
leftover `.db-log` already does, a log file in any slot keeps a WAL-mode database from opening.

Tests:
- `core/mvcc/persistent_storage/rolling_tests.rs`, over a log of its own:
  `a_log_that_has_to_keep_frames_rolls_and_the_next_checkpoint_frees_it` (200 checkpoints that each
  keep a commit: two segments, under 2 KB), `recovery_replays_every_segment_and_writing_goes_on_in_the_newest`,
  `a_sealed_segment_torn_before_its_successor_ends_the_log`,
  `recovery_refuses_a_log_whose_needed_older_segment_is_missing`,
  `recovery_begins_after_the_segments_a_checkpoint_covered`,
  `a_recovery_follows_the_chain_past_a_successor_left_by_a_torn_segment`,
  `a_roll_asked_while_a_frame_is_written_happens_once_it_lands`,
  `a_reset_after_rolling_outranks_a_segment_freed_before_it`, and
  `a_sync_after_a_roll_makes_the_sealed_segment_durable`, on files that lose at a power loss what
  no sync covered; `an_encrypted_log_rolls_and_recovery_decrypts_every_segment`, whose segments
  each have a salt of their own;
- `tests/integration/mvcc/rolling_log.rs`, through passive checkpoints that each see a commit land
  after their snapshot: `test_a_log_every_checkpoint_has_to_keep_rolls_and_stays_bounded` (60
  checkpoints, then a restart), `test_recovery_replays_a_log_rolled_over_segments`,
  `test_a_restart_after_the_first_file_was_freed_keeps_the_newer_segments`,
  `test_a_database_beside_log_files_left_by_another_refuses_to_open`,
  `test_a_rolled_log_reopened_without_passive_checkpoints_is_cleared_by_a_blocking_one`;
- `test_the_pool_keeps_the_log_bounded_under_writes_that_never_pause`, in the background
  checkpoint's tests: 50 pool checkpoints that each keep an 8 KB commit, then a restart.
Fail-first, one mutation at a time over the pool's and the rolling log's tests at `f5a429b2e`,
16 of 16 red:
- the log never rolls: 14 tests;
- recovery reads the first file alone: 9 tests;
- completing an interrupted checkpoint rewrites the newest header into the first file: 2 tests;
- a segment's predecessor is the latest segment that begins before it: the torn-successor test;
- a segment written past a torn tail is replayed: 2 tests;
- a missing predecessor recovery needs is passed over: the missing-segment test;
- numbering starts over after a recovery: 3 tests;
- a sync covers only the segment being written: the sync test;
- the log rolls under a frame being written, or a roll asked then never happens: the
  frame-in-flight test, under each;
- sealed segments are never freed: 7 tests;
- a reset after rolling writes an unnumbered header: the reset test;
- a rolled segment does not carry the newest commit before it: 7 tests;
- a segment at offset zero is followed back like any other: 3 tests;
- the open counts the first log file alone: the test of a database beside another's log files;
- recovery leaves the files it does not replay as they are: 2 tests.
`dd5a85501`'s two tests, at `d36a04607`, 4 of 4 red: the readers of the segments after the first
decrypting nothing, and a rolled segment taking its predecessor's salt, fail the encrypted test; a
checkpoint that clears the whole log keeping the sealed segments fails the blocking-checkpoint
test; recovery forgetting the sealed segments before the one it goes on writing in fails it and a
recovery test.
Killed mid-write by `fork/repro`'s `mvcc_rolling` at `26b125fde`, 30 rounds of up to 3 s and 3 of
up to 30 s all reopened with `PRAGMA integrity_check` ok and every reported commit held, the log's
files at most 534 KB; with the roll taken out, 3 rounds of up to 30 s held up to 49 MB. The upstream
sync runs the short rounds (`d36a04607`).

### Logical-log fsync stats
2026-10-28 `dde381edb`.
`core/mvcc/persistent_storage/mod.rs`. `mvcc::persistent_storage::logical_log_sync_stats()`
returns the count, total and longest µs of logical-log fsyncs. A durable commit cannot be faster
than its fsync, so a commit no slower than the longest fsync waited on the disk.

### The `ivf_rq` index method
2026-10-28 to 2026-10-29: `4174498fa` (the index and its registration), `303f05e78` (the MVCC
cursor's forward bound), `effd5c1db` (filtered queries), and the commits after them that touch
`core/index_method/ivf_rq.rs` (`git log main..workreef -- core/index_method/ivf_rq.rs`).
`core/index_method/ivf_rq.rs`, registered in `core/index_method/mod.rs` and `core/ext/mod.rs`;
its rowid walks use a forward bound (`CursorTrait::set_forward_bound`, implemented by the MVCC
cursor in `core/mvcc/cursor.rs`) so they stop at their range's end instead of stepping through
the rows after it. A RaBitQ IVF vector index over rowid backing tables, transactional under MVCC.
Tests: `index_method::ivf_rq::tests`.

Two defects found by reading it, each reproduced by a test that failed before its fix:
- A deleted or updated vector's code stayed in its packed block, and that stale copy counted toward
  the 1-bit bar the live entries must reach: a query near 16 vectors packed and then updated away
  returned no rows. A delete now names the block in the vector's dead row, a query skips those
  copies before they score, and maintenance takes a block off the dead rows when it rewrites it
  and compacts a block holding 8 stale copies.
- The fast scan summed in 16 bits, which wraps past 1024 padded dimensions: at 3,072 dimensions the
  query's own vector summed to -88.5 instead of 400.7. It sums in 32 bits.

Four gaps, each closed with tests that fail with the gap put back:
- Any WHERE term the pattern did not cover kept the query off the index. An index method can now
  declare `filtered_queries` (`core/index_method/mod.rs`): the planner keeps the query's ORDER BY
  and LIMIT after those terms, passes the cursor one more value, and tells it of each row they
  accept (`Insn::IndexMethodAccept`, calling `IndexMethodCursor::query_accept`;
  `core/translate/main_loop/open.rs`). ivf_rq gives out rows in order of exact distance, in rounds
  of four times the rows and partitions of the last, until no row still to come can displace one of
  the LIMIT nearest accepted. The planner (`find_table_access_plan` in
  `core/translate/optimizer/mod.rs`) plans the query without the pattern first and uses the
  pattern only where the method's cost estimate, given the share of rows the plan keeps
  (`IndexMethodCostContext::filter_selectivity`), is below that plan's cost plus its sort: a rowid
  lookup and a selective indexed filter keep their plans. Single-table SELECTs only. A DISTINCT or
  aggregate query keeps its plan without the index, by the fix for an index method's LIMIT above;
  ivf_rq's `a_distinct_query_applies_its_limit_after_its_distinct` covers it, and an ivf_rq LIMIT
  of 0 or below now gives no rows or every row, where it gave one.
- Building was quadratic: every partition came from bisecting splits of one. A statement inserting
  1,024 rows or more into an index trained for under a quarter of the partitions they call for,
  CREATE INDEX over a populated table among them, now rebuilds it: k-means over a sample, balanced
  on the sample so no partition starts past the split bound or under the retirement bound, then one
  pass coding every vector into packed blocks.
- Maintenance ran only on OPTIMIZE INDEX, one job per call. Every statement that writes the index
  now does the maintenance its writes made due, up to one job per row written (40 statements of 100
  random rows needed 0.47 a row; one job per 64 rows left all 4,000 rows in one partition), and one
  OPTIMIZE INDEX does every job. A job claims its partition first and keeps an undo log; on a
  write-write conflict it reverts and leaves the rows to the writer holding them.
- Partitions drifted: a split left its neighbours' entries where they were, entries that stayed kept
  codes against the old centroid, and nothing merged. A split now rechecks its 8 nearest neighbours,
  moving each entry to its nearest partition and recoding those that stay, and a partition left
  under a sixteenth of the split bound retires into its neighbours. Over a uniform blob of 3,000
  vectors, 1.7% end up outside their nearest partition, against 5.3% rechecking 4 neighbours and
  9.7% rechecking none.

The query path, measured on glove-100 (1,183,514 vectors, 2,000 queries, one query at a time on the
laptop's performance core 4, alternating builds), after ScaNN, the RaBitQ library and FAISS were run
on the same data on mt1 (`/home/me/cognition-data/ann`): at the same 5.9% of the data scanned ScaNN
reached 0.907 recall@10 and ivf_rq 0.885, so the partitions were not what lost; the cost of each
scanned vector was, about 3.5 ns for ScaNN on mt1 against over 100 for ivf_rq.
- A candidate's code was a point read of its vector's row, about 1 µs each at this size: at 64
  probes and a rerank of ten times the LIMIT, 2,930 of the query's 5,523 µs. A block now holds each
  entry's extended code after its scan groups and the query refines in memory, and the vector's row
  no longer vouches for the entry: the dead rows, read for each partition before its blocks, name
  every stale copy, as the tests of revised and deleted vectors check. 181 to 364 queries a second,
  and 85 to 123 at 256 probes. `a_query_refines_its_candidates_without_a_point_read` counts the
  point reads a query makes (264 for 263 refined candidates before, the model's generation alone
  after) and `a_block_unpacks_to_the_codes_it_packed` checks the codes round-trip. The
  filtered-query cost estimate prices a code at the planner's price of a table row scaled by its
  bytes against its vector's (222 codes to a page at 768 dimensions) and a rerank at one page.
- A block is decoded and scored where its cursor holds it, from the page's own bytes when the cell
  fits its page (`walk_held`, `held_payload`, `version_and_codes`; one walk, `walk`, serves the
  key-only, held and copied reads). The counters and timers cost a load each unless `MEASURE` is
  on; on, they were about 7% of a query.

Then, measured on that core against ScaNN and the RaBitQ library run on it too
(`/home/me/cognition-data/tmp/ann/samecore*.sh`, results in `samecore/`), queries a second at
recall@10 0.90 / 0.95, from 585 / 336:
- Each entry carries a 7-bit extended RaBitQ code whose top bit is its 1-bit code, stored once; an
  entry is scored from its 7-bit code as soon as its 1-bit estimate raised by its error bound
  reaches the worst of the `refine * LIMIT` best 7-bit estimates so far, the RaBitQ library's order,
  and those best are reranked exactly: 688 / 376. At a refine of one the query finds 97% of the
  exact top ten, where 4-bit codes found 89%.
- The bound test runs over a group of 32 entries at once, AVX2 in f64 with the scalar test's
  decisions, and the lower bits' product is an AVX2 kernel: 796 / 439.
- CREATE INDEX writes each code past its first 1,024 rows once, straight into its block, where
  every row was written as a tail entry and then again: the file is 704 MB, all of it in use, where
  it was 1,262 MB with 558 MB free: 817 / 451.
- A partition's bookkeeping, dead rows, tail and blocks lie under one key range,
  `partition << 42 | kind << 40 | id`, read with one seek where it took three: 857 / 472.
- The blocks of the partitions queries probe are held in memory, shared by the index's cursors,
  within `cache_mib` (default 256): each partition's under a version its bookkeeping draws afresh
  at every rewrite, so a snapshot scores only blocks of its own version. Past the budget a
  partition is held only when queries probed it lately more often than the one it would push out.
  WAL queries no longer probe retired partitions: 947 / 525.
- Partitions number four times the square root of the rows, as the library's IVF index has them,
  trained by spherical k-means over unit vectors, 20 Lloyd iterations seeded from distinct samples
  past 64 centroids, and a rebuild codes its vectors over the cores: 1,248 / 691 (the square root,
  spherical: 1,044-1,100 / 544-590; four times it, plain k-means: 1,074 / 582).
- The centroids are also held in tiles of 64, dimension-major, so the nearest partition to a group
  of 16 vectors is found a tile at a time and a query ranks from the tiles' products: builds 3x
  faster (26 s against 81-83), queries unchanged.
- The rowids and 7-bit parts of a group's members that reach the bar are prefetched before the
  first is refined: 4 to 7% faster at every setting, 1,393 / 756.
- A fast-scanned member is summed exactly only within the quantization's error of the bar, where
  the exact sum can drop it; elsewhere its fast-scan sum serves its 7-bit estimate, as the library
  takes it (`a_query_sums_exactly_only_the_members_near_the_bar`): 1,436 / 762.
- The start of each held block is prefetched when a probe finds the blocks held, overlapping the
  reads of the partition's dead rows and tail: 10 to 17% faster, 1,585 / 872.
- The ranking reads the centroids rounded to bfloat16, half the bytes: 1,622 / 880.
- The ranking reads them rounded to int8 at each centroid's own scale, a quarter of the bytes, and
  ranks the best quarter again as many as it takes, and thirty-two, exactly before it cuts
  (`a_query_probes_the_partitions_nearest_it_exactly`): within the runs' spread of bfloat16.
- A query probes its partitions nearest first, so its bar rises soonest and fewer entries of the
  later partitions are refined: 7 to 11% faster at every setting, 1,766 / 881.
- A partition's bookkeeping, dead rows and tail are held beside its blocks with the snapshot they
  were read under, and a probe under another snapshot scores the partition from memory, reading no
  page, while no transaction writing the index is open and both snapshots are at or past the last
  commit that wrote the partition. Inserts and deletes leave the version alone, so two writers into
  one partition never write one row, and the version can't say whether its tail or dead rows moved.
  Each transaction is entered in a record every attachment of the index shares before its first
  write to the partitions table reaches a page, and taken off as it ends, raising the partitions it
  wrote to the commit position then: the WAL's last committed frame under its checkpoint sequence,
  or a timestamp drawn from the MVCC clock. A rolled-back one is raised too, as a rollback can follow
  a commit made durable before its statement was dropped; a WAL writer's rows are not held, its
  snapshot counting frames a rollback gives back. Off in attached databases and under multiprocess
  WAL, whose other processes' commits run no hook here. The next probe is resolved and the start of
  its blocks prefetched while each is scored, as the page reads used to hide that latency: 21 to 32%
  faster at every setting, 2,159 / 1,136
  (`held_rows_serve_later_snapshots_until_a_commit_writes_their_partition`, which also checks a
  commit inside a transaction, a rollback, OPTIMIZE INDEX and a checkpoint that restarts the WAL,
  `a_snapshot_never_takes_rows_held_under_a_later_one`, `held_rows_come_and_go_with_their_blocks`).
ScaNN runs 3,121 / 1,365 and the RaBitQ library at 7 bits 2,808 / 1,272 on the same core: ivf_rq is
1.3x / 1.1x behind the library, from 4.8x / 3.8x. The index is 181 bytes a vector at 100
dimensions, the library's 140.

An index created `WITH (rerank = 0)` answers with its best 7-bit estimates at their estimated
distances and reads no table row, so the table's vectors need not be in memory for a query. At a
refine of one it returns the rerank's own rows, which the rerank only orders, 3 to 8% faster (Cohere
at 48 probes 3,726-3,737 a second against 3,447-3,478); at more, recall falls
(`a_query_without_the_rerank_answers_from_its_estimates_and_reads_no_table_row`).

Vectors are padded to a multiple of 32 rather than to a power of two, rotated as the library's
FhtKac rotator does where the width is not one: four rounds of sign flips, each followed by a
transform of the largest power-of-two span, leading and trailing in turn, and a step of a Kac walk.
A 768-dimensional code is 692 bytes, not 916. On a 200,000-vector slice of Cohere at 768
dimensions the index is 213 MB instead of 264, recall at a refine of two is unchanged to the third
place, and queries run 8 to 17% faster at each setting: 1,752-1,796 a second at 48 probes (0.908)
against 1,579-1,671, 1,302-1,340 at 96 (0.955) against 1,176-1,225.
`a_rotation_pads_to_a_multiple_of_32_and_keeps_lengths_and_products`. With the changes after it,
the Cohere slice runs 3,803 / 2,394 queries a second at recall@10 0.90 / 0.95 on one core, against
3,774 / 2,785 for the RaBitQ library at 7 bits and 1,942 / 1,061 for ScaNN; at 768 dimensions the
bfloat16 ranking alone was worth 24% at 0.90, the ranking having read 6 MB of f32 centroids a query,
probing nearest first 12% more, and the held rows 4 to 29%, more the more partitions a query
probes.

A statement's maintenance shares the partitions where it found work its jobs did not cover with the
index's other cursors, and the next statements survey as many of them as they may do jobs, so that
work no longer waits for a statement that writes its partition or for OPTIMIZE INDEX
(`work_a_statement_left_due_is_done_by_the_next`, which left "partition 5 has a tail of 16"
before).

At 4 KB pages a 64-entry block of 128-dimensional codes is 8.4 KB and of 768-dimensional ones 44 KB,
so every block read assembles an overflow chain, and a 3 KB 768-dimensional table row takes a page
to itself; at 64 KB pages each fits one page. The page size is the database's, so it is the
application's choice; the measurements above are at 64 KB.

Building without the balancing, or splitting only past the split bound, gives more recall a probe
but slower queries at each recall target (Cohere at 0.90: 2,540 and 2,839 against 3,007), so the
balancing stays. The library's higher recall at the same probes is its probes scanning more: over
the same Cohere vectors FAISS's spherical k-means, as its runs train it, leaves its lists
unbalanced, and at 48 probes they hold 4.3% of the vectors against ivf_rq's 2.9%; at the same share
scanned ivf_rq's partitions find more of the top ten (0.910 against 0.901 near 2.9%, 0.957 against
0.951 near 5.8%), and its estimates lose none of them (`tmp/ann/partcmp/partcmp.py`). Still owed: the
rest of the gap at one query at a time, which is the cost of each scanned vector (about 56 ns all in
at 768 dimensions against the library's 30); the build takes 26 s on glove-100 over the laptop's
cores. A probe reads from pages only the partitions an open transaction has written (see
`OPTIMIZE INDEX` in steps).

### `OPTIMIZE INDEX` in steps
2026-10-29 `634a20562`, `076aaa87b`, `71e92960a`, `e24c165f0`, `869453d67`.
`core/index_method/optimize_steps.rs`, `Insn::IndexMethodOptimizeSteps`, translated in
`translate_optimize` (`core/translate/index.rs`), `Connection::connect_beside`. An index method can
declare `optimize_in_steps` (`core/index_method/mod.rs`); ivf_rq does. Outside a transaction,
`OPTIMIZE INDEX` of such indexes then holds no transaction of its own: it opens a connection beside
the statement's, with its key, page codec, synchronous level and automatic WAL maintenance, and
runs the method's work there one step to a transaction (`IndexMethodCursor::optimize_step`):
`BEGIN CONCURRENT` under MVCC, `BEGIN IMMEDIATE` under WAL, the first step a read transaction that
only finds the work. It yields between steps. A step that finds the write lock held reports busy
to the statement's busy handler and goes on from where it was; one whose commit loses to a
concurrent transaction is done again, up to 16 in a row. Inside a transaction, or for an index in
the temp database or an attached database with a key or codec of its own, it does all the work in
the statement's transaction, as before. Dropping the statement drops the step connection, which
rolls back a step in flight.

Before, `OPTIMIZE INDEX` did every job in one write transaction: under WAL every writer waited for
all of it, and under MVCC it held the exclusive transaction, so every concurrent commit made
during it failed. ivf_rq's steps do up to 16 jobs and start none past 10 ms once they have done
one; the first surveys every partition and does no job, and each later one surveys at most 16 of
the partitions known to be moving and 16 of those runs left work due in. Tests:
`optimize_gives_way_to_writers_between_its_steps` (a writer stepped beside it commits between its
steps; failed before with "ended without once giving way to a writer"),
`an_optimize_dropped_between_steps_leaves_the_rest_to_the_next` (failed before: "did all its work
in one step"), `optimize_inside_a_transaction_does_its_work_there`.

Measured on glove-100 (355,054 rows indexed, then 118,351 more inserted with statement maintenance
off, so 4.8-5.1 thousand jobs were due; 4 KB pages, synchronous NORMAL; a writer committing 20
one-row transactions a second and two readers at 128 probes beside it, on efficiency cores;
`ivfrq-load optimize`, `tmp/ann/optimize.sh`, `tmp/ann/load/optimize/*.wal2.*`, `*.mvcc2.*`). Under
WAL, in one transaction OPTIMIZE took 4.5 s and the writer's longest transaction 4.1 s, blocked for
the whole run (11.8 s of 17.8 s in an earlier run); in steps it took 17.3 s, the writer kept its pace
(347 transactions, none failed, p50 1.9 ms, p99 233 ms, longest 630 ms, against p99 17 ms and a
longest 22 ms before OPTIMIZE started), and the readers ran 1,597 queries a second against 878.
Under MVCC in one transaction OPTIMIZE took 10.8 s, and the `BEGIN CONCURRENT` writer beside it
committed once, 3,975 of its commits failing against OPTIMIZE's exclusive transaction, while the
readers ran 200 queries a second; in steps it took 7.8 s, the writer committed all 156 of its
transactions at its pace (p99 16 ms, longest 19.5 ms, none failed) and the readers ran 2,015. Every
commit emptied the other connections' page caches until a read kept the pages no other connection
wrote (below). On in-memory files (`IO=memory`), which take this host's disk out, that took stepped
OPTIMIZE under WAL from 6.9 and 8.5 s to 5.1 and 7.7 s, and the readers beside it from 1,365 and
1,201 queries a second to 1,898 and 1,789. The same runs showed a writer waiting on the write lock
while OPTIMIZE stepped: p99 532 ms to 1.7 s, longest 1.2 to 2.0 s, against 233 ms and 630 ms on the
file. A step took the lock again a moment after its commit, while a writer it had refused slept in
its busy handler. The WAL now counts the write locks its connections take and the times one is
refused (`Wal::write_lock_turns`), and a step that refused a writer leaves the lock until another
connection takes it, or for 100 ms, the default busy handler's longest sleep (`GIVE_WAY`). In
memory, three runs each: the writer's p99 24.3-25.9 ms and longest 34 ms, against p99 1.1-2.7 s and
longest 1.4-2.7 s, keeping its pace (126-134 transactions against 47-76), with OPTIMIZE taking
6.3-6.7 s against 5.0 and the readers beside it unchanged or faster.
`a_writer_refused_during_a_step_of_optimize_takes_the_lock_before_the_next_steps`: a writer on its
own thread inserting every 2 ms beside OPTIMIZE INDEX on another waited, before, while 68 steps
took the lock (340 and 352 with no pause between its inserts); now at most 2.

A statement's busy handler budget spanned all its waits, so a stepped OPTIMIZE INDEX gave up after a
few waits that each kept within its busy timeout. Each step's taking of the lock now ends its wait
for the busy handler (`ProgramState::lock_wait_over`), and the next wait starts afresh:
`a_stepped_optimize_waits_for_each_writer_within_its_busy_timeout` (a 100 ms timeout and a writer
holding the lock 30 ms at each of 8 steps; it failed at the third). Without the reset the fairness
test passes, but the run's own busy sleeps reach 100 ms and it takes 77 s instead of 4.

A step takes the partitions no other
transaction holds: up to 16 of those known to be moving and 16 of those left due, the latter
from where the last step stopped, passing over any another transaction holds or committed past
the step's snapshot; a step that finds all the work left held does none and waits, and after 64
such steps in a row the statement ends (`OptimizeProgress`). The first steps took the 16
lowest-numbered due partitions whatever held them, and a step that could do none of their jobs
ended the run: beside the writer, OPTIMIZE stopped after 0.8 s with 96,645 tail entries left
(`optimize_works_around_the_partitions_an_open_transaction_holds`, which left 30 tails unpacked
outside the 16 partitions a writer's open transaction held).

Under MVCC a maintenance job could write a partition's rows that another transaction had committed
past the job's snapshot and then lose at commit, first committer winning, failing the whole
transaction, a writer's included; the engine's write-time check sees only uncommitted versions. A
job now leaves for later a partition another open transaction has written, or one committed past
its snapshot (`IvfRqCursor::claimable`), by the index's record of its writers, which now also
records the generation row and keeps across a schema reload the highest position it knew
(`FLOORS`). `concurrent_writers_maintaining_the_index_all_commit`: three `BEGIN CONCURRENT`
writers inserting and deleting, their statements interleaved at random, all commit; with every
job claiming its partitions a writer's COMMIT failed with WriteWriteConflict, as the writer beside
the stepped OPTIMIZE did. A delete or update of a vector that maintenance moved after the writing
transaction's snapshot still failed with WriteWriteConflict until 2026-10-30 (below, "A write of an
`ivf_rq` index that meets maintenance leaves the vector to it").

Held rows of a partition no open writer has written now serve other snapshots
(`an_open_writer_keeps_from_the_held_rows_only_the_partitions_it_wrote`: a full-probe query beside
a one-row insert read 46 partitions' pages before, one after). `a_random_workload_keeps_every_answer_exact`
runs three connections' transactions and autocommit statements, inserting, deleting, updating,
rolling back and querying, beside OPTIMIZE INDEX in steps, interleaved at random under WAL and
MVCC, and checks each answer against the exact top ten of its snapshot and own writes (741 queries
over the two default seeds of each mode; IVF_RQ_WORKLOAD_SEEDS for more). With the held rows served
whatever writer was open, it failed at once.

### A read keeps the cached pages no other connection wrote
2026-10-29 `4ddd4353a`.
`core/storage/wal.rs` (`FramePages`, `ReadChanges`, `WalCoordination::read_changes`,
`WalFile::keep_unread_changes`), `core/storage/pager.rs` (`Pager::forget_changes`). A read that
found the WAL changed since its connection's last read cleared the connection's whole page cache,
so each commit or checkpoint of one connection cost every other connection all its cached pages.
The in-process WAL now records the page each frame holds, for the current generation and the last
8 that a restart retired (up to 2^18 frames), and a read evicts only the pages of the frames
between its connection's previous snapshot and its new one. Within a generation a committed frame
never changes and a checkpoint copies frames to the database file as they are, so those pages are
all that changed. A read still clears the whole cache when a frame in that range was never recorded
(frames recovered when the WAL was opened), when a generation it spans is no longer kept, when more
than 2^16 frames or more pages than the cache holds changed, when one of the pages is dirty, locked
or pinned, under the process-shared WAL, and after `reload_wal_after_external_restore`.

A checkpoint that restarts the WAL (`restart_log`, `try_restart_log_before_write`) moves its
connection's snapshot into the new generation without a read. MVCC's checkpoint calls the WAL's
checkpoint directly when it has nothing of its own to write, so after another connection's
checkpoint wrote and backfilled frames, the restarting connection's snapshot skipped frames it had
never read. While any change cleared the whole cache, the next change cleared those pages too (on
upstream `main` the randomized workload below passes 40 seeds in each mode); kept, they were read
stale ("inconsistent overflow chain observed during payload read"). The connection now keeps what
its restart skipped, and its next read drops those pages.

Tests, in `core/storage/pager.rs`: `a_read_keeps_the_pages_another_connection_did_not_write`
(a read after a one-row update kept 3 of 156 cached pages before; WAL and MVCC, within a generation
and across a restart), `a_restart_past_frames_a_connection_never_read_drops_their_pages` (read the
rows' old versions without the restart's changes kept), and
`reads_beside_writes_and_checkpoints_see_every_commit`: four connections writing rows up to two
pages long, reading in and out of transactions, rolling back and checkpointing in every mode,
interleaved at random with 64-page caches and checked against a model of each snapshot
(`READ_CHANGES_SEEDS`, default 2 a mode). It failed at MVCC seed 0 before the restart's changes
were kept, and fails with a retired generation's frames skipped. `fork/repro`'s `read_changes` runs
the same workload through the public API: 300 seeds in each mode pass.

Measured with `tmp/ann/ivfrq/src/bin/page-reads.rs`: two readers looking up random rows of a
200,000-row table (200-byte bodies, 20,000-page caches) beside a writer updating one row a
transaction, on efficiency cores 6-8, 20 s a run, against 9c6a6b3d5 with the two alternating. On
in-memory files (`IO=memory`), three rounds: under WAL, with the writer at 20 transactions a second
the readers ran 878,604-1,071,885 lookups a second against 618,256-738,833 (p99 2.4-2.9 µs against
3.9-4.7), and with the writer unthrottled 708,223-783,524 against 352,957-441,632, the writer
committing 12-25% more (1.32-1.49 million in 20 s against 1.06-1.30 million). On a file
(synchronous NORMAL), two rounds: 995,167 and 1,057,091 against 683,438 and 661,707 at 20 a second,
972,745 and 977,055 against 619,041 and 570,100 unthrottled. Under MVCC a commit writes no WAL
frames and only checkpoints change the readers' pages: 472,691 against 472,770 at 20 a second on
the file, and with the writer unthrottled and a checkpoint every 256 KB 141,169-243,115 against
159,846-212,798 in memory. On the file both builds now and then had reads stall 10-17 s under MVCC
with the writer unthrottled (4 runs of 22 with the change, 1 of 22 without), with slow fsyncs
beside them; on in-memory files neither build's longest read passed 19 ms.

In `ivfrq-load optimize` on in-memory files (glove-100, 355,054 rows indexed and 118,351 more
waiting, stepped), the readers ran 690 and 729 queries a second against 384 and 418 beside the
writer before OPTIMIZE, 1,789 and 1,898 against 1,201 and 1,365 during it (p99 6.3-6.9 ms against
13-14) and 3,162 and 3,304 against 2,725 and 2,859 after it under WAL; under MVCC 1,147 against 988
during it, OPTIMIZE taking 8.9 s against 10.1. On the file (710,108 rows and 236,702 more) the
disk decided the runs: the writer stalled 1.1 and 1.3 s in the build without the change and 17.6
and 22.5 s in the one with it, which no in-memory run showed.

### Checking an `ivf_rq` index against its table
2026-10-29 `22d5d2322`, `56decd6c8`, `f79b852dd`.
`ivf_rq::check(connection, index)` (`core/index_method/ivf_rq.rs`) reads an index whole, in the
connection's open transaction or one of its own, and reports each way it disagrees with its table
or with itself: a row with a vector and no row in the index, or the reverse; a code missing from
where the vector's row in the index says, or held there twice; a copy in a block that is neither
the live code nor on its vector's dead row; a dead row naming a block that holds no copy, or the
block that holds the live code; a code that is not its row's vector coded against the centroid
version it names, or that names a version the index does not hold; bookkeeping whose packed count
differs from its blocks, a block past the next sequence, a move range outside the blocks, and a
retired partition that holds anything. It holds a location per row and reads each indexed row's
vector once. `PRAGMA integrity_check` walks the backing tables' B-trees but skips index-method
indexes' contents. Tests: `the_check_finds_the_index_consistent_after_every_kind_of_write` (WAL and
MVCC, every live code coded again and compared), `the_check_reports_each_way_the_index_can_disagree_with_its_table`
(seven corruptions, each reported), and the check now ends `a_random_workload_keeps_every_answer_exact`
and `concurrent_writers_maintaining_the_index_all_commit`.

`fork/repro`'s `ivf_crash` kills a process writing an index (inserts, updates, deletes, alone and in
transactions it commits or rolls back, stepped OPTIMIZE INDEX, checkpoints; a real file, synchronous
NORMAL) at a random 0.2-2.5 s, reopens the database, and checks it: `PRAGMA integrity_check`,
`ivf_rq::check`, and the top ten of three queries, every candidate reranked, against a brute-force
scan. One thread: 200 of 200 rounds under WAL (to 351,834 rows) and 200 of 200 under MVCC (to
542,741 rows). Four writers beside a thread running OPTIMIZE INDEX: 60 of 60 under WAL (one round
went 2 s without a commit, one thread in an fsync of this host's disk) and 30 of 30 under MVCC
(13,016 commits, 609 transactions rolled back on conflicts, 327 OPTIMIZE runs).

Its workload found, before any kill, that a split rolled back with its transaction left the
partition it opened among those the next statements survey (`SharedState::due`), and the model,
reloaded without the split, held no centroid for it. `Model::state` called such a partition live,
so a statement found it live and empty, retired it and wrote past the end of the model's states:
the process panicked. A partition the model holds no centroid for is now retired as far as any job
goes, but for an untrained index's origin, and a retirement of one the model does not hold is an
error rather than a panic. `transactions_rolled_back_over_maintenance_leave_the_index_consistent`
(one connection, a sixth of its transactions rolled back) failed within 2 s before the fix.

The partitions table holds four kinds of rows under one key range, and only a partition's
bookkeeping filled all eight of its columns: a dead row held one value and a tail entry or block
two, the rest reading NULL, while the backing table declares every column NOT NULL. `PRAGMA
integrity_check` reported NULL values in every ivf_rq database with a tail, a block or a stale
copy. Every row now fills the columns its kind does not use with zeros; readers read by position
and are unchanged. `the_check_finds_the_index_consistent_after_every_kind_of_write` asserts
`PRAGMA integrity_check`; without the fill it fails with "NULL value in
__turso_internal_v_ivf_partitions.c1".

### A write of an `ivf_rq` index that meets maintenance leaves the vector to it
2026-10-30 `966402498`, `bbfcec22e` (the first's subject overclaims: see "Still open" below).
`core/index_method/ivf_rq.rs`. Maintenance moves and recodes vectors' rows beside open
transactions: each statement does the maintenance its writes made due, and OPTIMIZE INDEX runs in
steps on a connection of its own. Under MVCC a delete or update of a vector that maintenance had
moved after the writing transaction's snapshot, or was moving, failed with a write-write conflict,
though no other write touched the table's row.
`deletes_and_updates_of_vectors_maintenance_moved_after_the_snapshot_commit`: a `BEGIN CONCURRENT`
transaction holds its snapshot while OPTIMIZE INDEX packs and moves a 1,500-row backlog, then
deletes half the rows whose codes moved and updates the other half; before, its DELETE failed with
WriteWriteConflict.

A write of the index now reads its rowid's redo rows first, in a fourth backing table keyed by rowid
and sequence and usually empty. With none it writes as before, keeping each row's prior state. A
write that meets a row maintenance changed after the snapshot, or holds, undoes what it wrote and
writes the rowid's first redo row instead: a key nothing else writes, recording its transaction's
MVCC begin timestamp. While a rowid has redo rows, each write of it adds one more and writes nothing
else. A query passes over any code of such a rowid and reads its vector from the table, in every
round of a filtered query and with or without the rerank. The rowids are held across snapshots as a
partition's rows are, so a query over held partitions still reads no page.

Maintenance settles redo rows before any other job, reading a batch of them per job it may do. A
run that may do no job, like the first step of OPTIMIZE INDEX, still reads one batch, so OPTIMIZE
INDEX ends as soon as none is left. A settle removes the redo rows first, which claims the rowid
from any other run settling it, then kills the code and codes the table row's vector afresh where it
has one. A settle that meets a row another transaction holds is undone, and the run goes on without
that rowid. A run passes over its own transaction's redo rows, whose settle could only meet what
their writes met. A job that codes a vector afresh and finds its table row gone, or without a
vector, kills the code when the rowid has redo rows. A rebuild leaves such rowids to their settles.

Tests, each failing with its part of the change taken out (2026-10-30, nine mutations, each red and
then restored from HEAD by hash):
- the conflict test above;
- `rows_left_to_maintenance_are_answered_from_their_table_rows_until_settled`: WAL and MVCC; 120
  rows are left to maintenance, then deleted and updated while settles are held. Every answer is
  exact and the check is consistent; OPTIMIZE INDEX then settles them all. It fails when queries
  score these rows' codes, or do not read their vectors, or when OPTIMIZE INDEX ends with redo
  rows left;
- `a_filtered_query_reads_rows_left_to_maintenance_from_the_table`;
- `a_job_finding_a_row_left_to_maintenance_gone_kills_its_code`: a split's moves kill all forty;
- `a_rebuild_leaves_rows_with_redo_rows_to_their_settle`;
- `held_rows_serve_later_snapshots_until_a_commit_writes_their_partition` and the other seek-count
  tests, which failed while every query read the redo rows from pages;
- `optimize_settles_every_row_left_to_maintenance`: 1,100 rowids, more than one step settles; it
  fails when OPTIMIZE INDEX ends with redo rows left;
- `optimize_with_nothing_due_ends_at_its_first_step`: under WAL, beside a transaction holding the
  write lock. Before the first step read the redo rows, OPTIMIZE INDEX with nothing due took a
  second step, which waits for the write lock; that hung `a_random_workload_keeps_every_answer_exact`;
- the conflict test's one-row updates, made while their transaction has 750 rows left to maintenance,
  read at most 2 rows by key each. Without the pass over a transaction's own redo rows, one read
  4,162: its maintenance tried to settle them and met its own writes.

Still open, from `fork/repro`'s `ivf_crash`: four writers and OPTIMIZE INDEX under MVCC, 12 kill
rounds on seed 4242, each passing its checks. Before the fix: 700 conflicts in 11,475 commits.
After: 533 in 11,591, with 11 writes left to maintenance. All the remaining conflicts happen at the
COMMIT of an explicit `BEGIN CONCURRENT` transaction; none at a statement. In a 6-second traced run,
921 of 937 were the MVCC store refusing a concurrent commit while a non-CONCURRENT write transaction
held its exclusive lock (`CommitState::Initial`). Under MVCC an autocommit write, `BEGIN` or `BEGIN
IMMEDIATE` begins such a transaction (`TransactionMode::Write`), and eight in ten of the harness's
writes are autocommit. The other 16 lost first-committer validation on index rows that their own
statements' maintenance wrote (bookkeeping rows, the generation row, vectors' rows). They include two
transactions each inserting a row the other had inserted and not yet committed, which the store
detects only at commit. The next entry closes that class.

### ivf_rq's writes refuse rows other transactions wrote unseen, and its jobs wait only on jobs
2026-10-30 `c01598a1e` (a first check, apart from the write, replaced), `957f67921`, `858f2d542`.
`core/mvcc/database/mod.rs`, `core/mvcc/cursor.rs`, `core/storage/btree.rs`,
`core/index_method/ivf_rq.rs`. Under MVCC, the store checks an insert, a version over a row only the
B-tree holds, and a delete of such a row only at commit. A write of an index row inside a writer's
transaction could therefore lose there, failing the whole transaction, though a maintenance job
could have been undone or the writer's change left to maintenance. Two writers in `BEGIN
CONCURRENT` transactions beside OPTIMIZE INDEX lost 14 commits in 10 s this way. A cursor can now
ask for refusing writes (`CursorTrait::refuse_unseen_writes`): its inserts, versions over B-tree
rows, and deletes of table rows check, under the row's lock, for a write the transaction's snapshot
does not include (`chain_has_unseen_write`), and fail at once with WriteWriteConflict, writing
nothing (`MvStore::insert_row`, `insert_btree_resident_row`, `delete_row`). ivf_rq asks it of its
backing tables' cursors. Other tables keep their optimistic writes.
`test_refusing_writes_fail_at_the_write_over_unseen_writes` fails with the check disabled. The
first version of the check ran apart from the insert, so another thread could insert between the
two.

A job left for later every partition an open transaction had written. So under MVCC, writers that
kept transactions open on the same partitions kept maintenance off them for good: four writers in
`BEGIN CONCURRENT` transactions left an index of one partition and 425,658 tail entries after 12
rounds of `ivf_crash`. Writes of table rows write fresh index rows, plus the rows of a vector a job
moves, which the refusing writes now catch. The index's record of its writers therefore keeps apart
the partitions maintenance jobs wrote. A job now leaves for later only a partition another
transaction's job holds, or one where a job committed past its snapshot.
`maintenance_works_the_partitions_an_open_writer_wrote` (OPTIMIZE INDEX beside a writer whose open
transaction inserted 1,000 rows across the backlog's partitions) fails under the old rule. A redo
row's write is now entered in that record like any other. Without it, the conflict test's query
served redo rows held from before the writes and failed with "a vector's row names a row the table
lacks".

Measured with `ivf_crash` on `858f2d542`, 12 kill rounds each on seed 4242, every round passing its
checks:

| writers | commits | conflicts | left to maintenance | index at the end |
|---|---|---|---|---|
| 2, every write `BEGIN CONCURRENT` | 5,512 | 0 | 16 | 43,128 rows, 438 partitions |
| 4, every write `BEGIN CONCURRENT` | 19,790 | 1, an update statement | 70 | 150,278 rows, 29 partitions |
| 4, eight in ten autocommit | 13,432 | 712, 711 at COMMIT | 16 | 90,993 rows, 921 partitions |

Still open:
- **The exclusive lock.** The 711 commit conflicts are the MVCC store refusing a concurrent commit
  while an exclusive transaction holds its lock. An exclusive transaction skips conflict
  validation, so the store cannot let a concurrent commit land beside it. The rule for writers
  under MVCC is that every write runs in `BEGIN CONCURRENT`; `ivf_crash` takes `CONCURRENT=1` for
  that.
- **Splits starve under four contending writers: 29 partitions for 150,278 rows.** Every split
  writes the model's generation row, so splits serialize across the index, and a transaction whose
  snapshot predates the latest split cannot split at all. Over 8 traced seconds:
  - 19,344 splits were refused at their claims, 5,199 of them on the model alone;
  - 1,337 of the 1,390 started were undone at a write, on the generation and centroid rows and
    bookkeeping rows;
  - 51 finished.

  Two writers keep up. The generation row is gone ("ivf_rq splits of different partitions commit
  side by side" below), and a split of a partition every writer fills no longer starves ("An ivf_rq
  split marks its neighbours instead of claiming them").

### OPTIMIZE INDEX in steps rebuilds an `ivf_rq` index its rows outgrew
2026-10-30 `41f8dd865`. `core/index_method/ivf_rq.rs`. A rebuild was chosen only after a survey of
every partition, and only the first step of OPTIMIZE INDEX, which does no job, surveyed them all.
So a stepped OPTIMIZE INDEX split an outgrown index a partition at a time: run alone on a
four-writer `ivf_crash` database, it took 206 s to split 29 partitions holding 150,278 rows into
1,259. A run that surveyed every partition now records whether a rebuild is due; the next step
surveys them all again and makes it, and OPTIMIZE INDEX does not end while one is due. On another
such database (`ivf_crash optimize`), 10 partitions holding 87,891 rows became 1,185 in 1.2 s,
consistent and with no work left. `optimize_in_steps_rebuilds_an_index_its_rows_outgrew` (WAL and
MVCC, 3,000 rows in one partition's tail) fails without the change.

### `rowid_among` names the rows an index may answer with, and every ivf_rq round stops on its yield
2026-12-04 `111a416a3`, `d32abb943`, `3d2374e62`, `c33bc6a6f`, `2594e1153`.
`core/vector/among.rs`, `core/index_method/ivf_rq.rs`, `core/index_method/fts/filter.rs`.
`rowid_among(rowid, blob)` is a scalar and a query pattern of ivf_rq
(`... WHERE rowid_among(rowid, ?) ORDER BY distance LIMIT ?`); `fts_filtered_score` takes the same
blob as its filter. The blob is a mode byte (allow or deny), a shift byte and a 64-bit Roaring
bitmap: a rowid is tested by its bits above the shift, so one bitmap of entity ids names the rows
of every table keyed by them. ivf_rq tests a member against it before it scores the member's code.
Up to `EXACT_ROWS` (256) named ids are scored from the table with no index read. A held partition
none of whose members is named is passed over unread. Every round, filtered or not, goes on past
its first probes until `PATIENCE` reserve partitions in a row (an eighth of the live ones, between
8 and 128) that held admitted rows keep no estimate; the cover on screened rows is left to sweeps
(`COVER_OVERRIDE`). Measured on 171,331 vectors of 768 dimensions, refine 2, recall of the exact
answer: unfiltered 0.992 of the nearest 10 and 0.9966 of the nearest 100 at 1.1 and 2.8 ms (the
cover found 0.926 and 0.957); among a fifth, a twentieth and a hundredth of the rows from 0.9860
and 0.9954 at 1.4 to 4.5 ms. Tests: `vector::among` (5),
`a_query_among_named_rows_answers_with_their_nearest`; integration `index_method` 265 of 265.
`fts_filtered_score` under a blob (2026-12-04, the commit after `309a053f6`) counts nothing over
the named documents: its BM25 statistics are the index's own, each match the scorers report is
tested against the blob, and where the blob names at most one in 32 of a segment's documents the
named ones alone are visited. On 171,331 documents in one segment, the nearest 10: 2.7 ms under a
fifth, 3.1 ms under a hundredth, 2.5 ms under 55 documents, where an unfiltered query takes 2.4 ms
(before: 6 to 9 ms). A JSON filter still counts every statistic over the set it admits. Test:
`a_scored_query_under_a_rowid_among_blob_gives_the_best_of_the_named_documents`.

### No byte of a deleted row stays in the database's files
2026-10-30 `f29ba6995`, `39fc410c2`, `d99dec0ce`. `core/storage/btree.rs`, `core/storage/pager.rs`,
`core/translate/pragma.rs`, `core/translate/index.rs`. A deleted row's bytes used to stay in the
database file:
- in the freed range of its page, of which only the first four bytes became a freeblock header;
- in the gaps that defragmentation, a root split and a rebalance's trim left behind;
- on freed pages, which went to the freelist as they were;
- on new pages, which took a pooled buffer's old bytes to disk.

Erasure now holds at three levels:
- **Inside a page, always.** A b-tree page zeroes every byte a delete frees, fragments and
  freeblock headers included, every byte defragmentation or a root split moves a cell off, and the
  pointers a rebalance trims. A page made empty is zeroed whole, and a new page starts from zeroed
  memory. This costs a memset per freed cell, and every b-tree test exercises it: core 2,603 and
  FTS 2,643 pass.
- **Freed pages, under `PRAGMA secure_delete = ON`.** Each page the database frees is also zeroed
  and written back, as in SQLite. `FAST` and `OFF` leave freed pages as they were. The setting holds
  for every connection to the database, because a checkpoint writes the pages of other
  connections' deletes. It resets to `OFF` at open.
- **Index methods, through `REINDEX idx`.** It makes an `ivf_rq` or FTS index afresh, under WAL and
  MVCC: the backing tables are dropped with every page they held, created again and filled from the
  table's rows.
  - ivf_rq trains its centroids from the rows left. A centroid is a mean of the vectors it was
    trained over, and ivf_rq never removes centroid rows.
  - FTS indexes only the documents left.
  - Without REINDEX, a deleted vector's code stays in its block until compaction, as a deleted
    document stays in its segment until a merge.

`PRAGMA wal_checkpoint(TRUNCATE)` copies the WAL into the database file and truncates it to 0
bytes; under MVCC it first checkpoints the logical log into the b-trees and takes from the log every
frame committed before it began. Under passive checkpoints beside writers, the log keeps only the
commits that came after. So erasing rows takes:

```sql
PRAGMA secure_delete = ON;          -- once per open of the database
DELETE FROM memories WHERE ...;
REINDEX memories_embedding;         -- each ivf_rq and FTS index of the table
PRAGMA wal_checkpoint(TRUNCATE);
```

Set a busy timeout. Under passive checkpoints, a TRUNCATE stepped with a waker, as an async caller
steps it, then waits for what holds it, parked until the release that ends the wait, for at most
that timeout. A blocking caller gets Busy instead, and with the busy timeout the statement retries
itself and keeps its goal, where a new statement starts afresh.

`tests/integration/storage/erasure.rs` reads the checkpointed files back. Its checker walks every b-tree,
overflow chain and freelist page of the database file and reports every nonzero byte that none of
them holds. The tests:
- `deleted_rows_leave_no_byte_in_the_files_after_a_truncating_checkpoint`: rows are inserted,
  rewritten and deleted, many checkpointed into the file before they go, and every value carries
  markers, one at a blob's end on an overflow page. Under WAL and MVCC the file holds no stray byte,
  the WAL and the log are empty, no dead marker is in any file and every live one is found.
- `freed_pages_keep_their_bytes_unless_secure_delete_is_on`: the same under `OFF` leaves dead
  markers and stray bytes on the freed pages and nowhere else, so the checker and the scan are seen
  to find them.
- `dropped_and_cleared_tables_leave_no_byte_in_the_file`,
  `pages_taken_off_the_freelist_leave_no_pointer_behind`, and the page test
  `defragmentation_keeps_no_copy_of_a_cell_it_moved` on the full and the fast path.
- `ivf_rq` and FTS `reindex_makes_the_index_afresh_and_leaves_none_of_the_old_one_in_the_file`:
  half the rows are deleted and the index made again. The new index shares no row with the old
  one and answers exactly from the rows left, and none of the old codes, dead rows, centroids or
  segment files is found in the file.

Fail-first: removing each zeroing in turn fails a test, 12 of 12, and so does a REINDEX that
refills without dropping. Two zeroings no test could fail turned out redundant, an emptied page
and a parent taking its child's cells being zero already, and went.

What the files hold is all this covers:
- the pending-byte page, past 1 GiB, and pointer-map pages rely on a new page starting zeroed,
  which no test reaches;
- memory, the page cache and MVCC's row versions until their garbage collection, holds a deleted
  row until it is reused;
- a file system or device that keeps freed blocks may keep what a truncation released.

### ivf_rq splits of different partitions commit side by side
2026-10-30 `5cf12df1a`, `78caecfae`, `28726660e`, `00a233dce`. `core/index_method/ivf_rq.rs`. Every
split, retirement and rebuild wrote the model's one generation row and claimed the whole model. So
splits ran one at a time across the index, and a transaction whose snapshot predated the last split
could not split at all.

Each partition now has a directory row in the centroids table, at key `-2 - p`: its current centroid
version, its state, and a tag drawn afresh by each change to either.
- **Sharing the model.** This process's writers record which partitions' parts of the model they
  change, with the commit position, kept in position order. A cursor whose snapshot no change
  separates from the model it holds reads nothing. Otherwise it reads the directory rows of the
  partitions in doubt alone and compares their tags. Where writers are not recorded here, another
  process or a whole-index change, it reads every directory row.
- **Claims.** A split claims its partition, its neighbours and the slot it opens, the lowest
  retired or vacant slot no other job holds, in one locked check. Concurrent splits of partitions
  apart therefore open different slots and write no row in common. A split rolled back leaves its
  slot vacant for the next.
- **WAL writers.** A WAL writer's model is never held, as rows it reads are not: its snapshot
  position counts its own frames, which a rollback reuses. REINDEX and DROP INDEX mark every
  partition changed, so a cursor holding the model they replace reads the whole directory.
- **Format.** An index of the earlier format is refused, with a hint to REINDEX it. `check()`
  verifies every directory row against its partition's bookkeeping and centroids.

Tests:
- `splits_of_partitions_apart_in_open_transactions_both_commit`: MVCC, two clusters, two open
  transactions each growing a partition of its own past the split bound. 62 partitions become 64;
  on the old code 63, the second split refused at its claim.
- `a_rolled_back_split_leaves_a_vacant_slot_a_later_split_takes`,
  `where_writers_are_not_recorded_a_query_reads_the_whole_directory` (multiprocess WAL),
  `an_index_of_the_earlier_format_is_refused_until_reindexed`,
  `a_held_model_doubts_the_partitions_changed_past_its_snapshot_and_no_others`, and `check()` cases
  for a deleted directory row and a wrong state.
- `a_query_refines_its_candidates_without_a_point_read` reads no directory row after a warm-up
  query.
- `a_model_read_while_a_reindex_ran_is_not_used_after_it` (WAL and MVCC): a reader reads the model
  while a REINDEX that leaves fewer partitions runs, then inserts 200 rows after it commits; the
  index checks consistent and a fresh connection finds the exact top ten.

Fail-first, one mutation at a time over the module's 69 tests. Each fails a test, 9 of 9:
- doubting none of the partitions changed past the snapshot: 28 tests, the held-model test among
  them;
- doubting none an open writer of this process changed: `concurrent_writers_maintaining_the_index_all_commit`
  and `transactions_rolled_back_over_maintenance_leave_the_index_consistent`;
- holding a WAL writer's model: `an_index_of_the_earlier_format_is_refused_until_reindexed` and the
  rollback test;
- a REINDEX that does not mark every partition changed: the REINDEX reader test, with 149 check
  findings, such as a directory row naming a centroid version the index does not hold;
- a split taking a slot another job holds: `a_rolled_back_split_leaves_a_vacant_slot_a_later_split_takes`
  and `splits_of_partitions_apart_in_open_transactions_both_commit`;
- a held model keeping a partition whose directory row is gone: the rollback test;
- a REINDEX keeping the shared model: `reindex_makes_the_index_afresh_and_leaves_none_of_the_old_one_in_the_file`;
- a partition changed again keeping its earlier place in the order, or the boundary taking changes
  at the snapshot itself: the held-model test.

Measured with `ivf_crash` on seed 4242, 12 kill rounds under four writers whose every write is
`BEGIN CONCURRENT`. The build before these commits (`b21b5637c`) and the build after them ran
alternately on the same eight cores, every round passing its checks:

| build | commits | OPTIMIZE INDEX runs finished | index at the end |
|---|---|---|---|
| before, first run | 19,210 | 3 | 147,193 rows, 5 partitions |
| after, first run | 14,810 | 31 | 111,756 rows, 2 partitions |
| before, second run | 17,234 | 8 | 135,199 rows, 4 partitions |
| after, second run | 15,035 | 29 | 114,477 rows, 1 partition |

The same run ended at 29 partitions on `858f2d542`, and an after-run not alternated with a before
ended at 85: a run whose first splits get through keeps splitting, and one whose don't stays at a
few partitions. With one writer, 30 rounds on seed 2, the index ended at 184,573 rows in 1,442
partitions before and 165,085 rows in 1,364 after, in 66 s and 63 s.

A split of a partition every writer fills still starved. It claimed its partition, its eight
nearest neighbours and a slot. In an index of a few partitions that is every partition, while each
writer's statement packs the tails it wrote. A trace of an after-run counted, per round of 0.5 to
2.3 s:
- split claims refused 12 to 3,571 times against 0 to 2 made, none for want of a slot and none
  undone at a write;
- pack claims made 74 to 621 times and refused 851 to 25,344 times.

OPTIMIZE INDEX tried the rebuild such an index is due, and its claim was refused 18 to 869 times a
round. The three rebuilds it claimed in one round each failed at a write, which ended the
statement. The next two entries close both.

### Waits sleep instead of spinning
2026-10-30 `8059358cb`, `c595227a6`, `aa59e4aa3`, `00a233dce`. `core/statement.rs`,
`core/incremental_blob.rs`, `core/vdbe/mod.rs`, `core/vdbe/execute.rs`,
`core/index_method/optimize_steps.rs`, `sdk-kit/src/rsapi.rs`, `sdk-kit/src/timer.rs`. Three waits
each spun a core for as long as they lasted:
- **Busy waits in blocking runners.** A statement waiting on a lock returns `StepResult::Sleep` with
  its busy handler's next delay. `run_ignore_rows`, `run_collect_rows`, `run_with_row_callback`,
  `run_one_step_blocking`, the incremental blob's step and the SDK kit in sync mode answered it by
  stepping the IO, which returns at once on a backend with nothing pending. The JDBC driver steps
  through `run_one_step_blocking`. Against a held write lock and a 60 ms busy timeout,
  `run_ignore_rows` stepped the IO 1,244,558 times. They now sleep the delay through `IO::sleep`.
  Every backend's monotonic clock is real time, simulators included.
- **Busy waits in async mode.** The engine wakes the caller as it returns Sleep, so the `turso`
  crate's statement was polled again at once: 28,337 polls over a 60 ms wait. The SDK kit now
  records when the delay ends, has one timer thread wake the waker then, and answers steps before
  that with IO without reaching the engine. A caller that passes no waker still steps again when it
  chooses.
- **OPTIMIZE INDEX giving way.** Under WAL a step that refused a writer the write lock leaves the
  lock to it until the writer takes it or 100 ms pass. The step waited by yielding: beside a writer
  inserting at a steady rate it yielded 760,514 times in 5 s. It now asks for a 1 ms sleep between
  looks, which the statement reports as Sleep (`ProgramStep::Sleep`).

Tests: `blocking_runners_sleep_out_a_busy_wait`, `blob_open_sleeps_out_a_busy_wait`, the SDK kit's
`sync_steps_sleep_out_a_busy_wait` and the `turso` crate's
`a_busy_wait_is_polled_again_when_each_delay_ends` each bound the steps or polls of a 60 ms busy
wait. Every OPTIMIZE INDEX in the ivf_rq tests runs through a helper that fails past ten thousand
yields, and `a_writer_refused_during_a_step_of_optimize_takes_the_lock_before_the_next_steps`
fails there with the yielding wait. Fail-first: putting back each of the six waits fails its test,
6 of 6 (the counts above, and 888,173 steps in the SDK kit's sync mode).

Not covered: a caller of the C API in async mode passes no waker, so it still steps again when it
chooses; the other language bindings' own step loops are as upstream left them.

### An ivf_rq split marks its neighbours instead of claiming them
2026-10-30 `38846b4f2`. `core/index_method/ivf_rq.rs`. A split claimed its partition, its eight
nearest neighbours and the slot it opens, which in an index of a few partitions is every partition,
so under four writers a split of a partition every writer filled starved ("ivf_rq splits of
different partitions commit side by side" above).

A split now claims its partition and the slot it opens alone. On each neighbour it writes a mark: a
row of the partitions table of the bookkeeping kind, numbered past the bookkeeping by one plus the
slot it opened. A mark is entered as a write of the index and as no job's claim, and no other job
writes it, so it holds the neighbour against no other transaction's job. The neighbour's next job
of any kind takes its marks up:
- a live partition checks all its blocks again from the first, as the split's write of its
  bookkeeping used to make it;
- one with no block goes straight to the job's plan;
- the job's writes remove the marks.

Surveys, `settled()`, the due list OPTIMIZE INDEX steps over, the rebuild's clear, the query probe
and `check()` tell a mark from bookkeeping, and `check()` counts them.

Tests:
- `a_split_beside_a_neighbour_another_transaction_holds_is_made_and_marks_it` (MVCC): one
  transaction holds a pack of the partition nearest one that another transaction grows past the
  split bound. The split commits, and the grower takes up every mark but the held neighbour's. The
  holder then packs the neighbour again, and OPTIMIZE INDEX leaves no mark. The grown partition is
  found by inserting the grower's rows in a probe transaction that rolls back, as the index ranks
  partitions by its loss, not by distance.
- `a_query_of_a_marked_partition_scores_the_blocks_held_for_it`: a query whose answer is twelve rows
  packed in one partition, around a mark planted beside a row coded into the partition's tail.
- `optimize_in_steps_rebuilds_an_index_its_rows_outgrew` plants a mark on a slot the rebuild leaves
  vacant and finds it gone.

Fail-first, one mutation at a time over the module's tests, 7 of 7:
- a split claiming its neighbours again: the held-neighbour test;
- a job taking up a mark without checking the partition's blocks again: 4 tests,
  `vectors_live_in_their_nearest_partition` among them;
- marks left by the job that took them up: OPTIMIZE INDEX never settled, and 18 tests had failed
  when the run reached its 900 s bound;
- a survey reading a mark as bookkeeping: 17 tests;
- a rebuild keeping the marks: the rebuild test;
- a mark entered as a job's claim on the neighbour: the held-neighbour test, the holder's pack
  refused;
- a query reading a mark as bookkeeping: the marked-partition query test. Two weaker forms of it had
  passed under this mutation. Ranked by dot product, the top ten at a partition's members need not
  lie in that partition. And a mark planted through SQL is no write the index's record sees, so the
  query's held rows of the partition went on serving it, and it never read the mark.

Measured with `ivf_crash` (`THREADS=4 CONCURRENT=1`, MVCC, 12 kill rounds on seed 4242), three
builds alternating on the same eight cores, every round passing its checks: the build before this
entry (`4cff6126d`), this commit's, and the next entry's (`01435fa75`).

| build | index at the end | commits | failures (conflicts) | OPTIMIZE INDEX runs finished |
|---|---|---|---|---|
| before, run 1 | 137,217 rows, 49 partitions | 18,024 | 10 (3) | 8 |
| before, run 2 | 92,490 rows, 33 partitions | 12,155 | 9 (4) | 7 |
| before, run 3 | 98,426 rows, 29 partitions | 12,813 | 6 (3) | 8 |
| marks, run 1 | 131,403 rows, 1,167 partitions | 17,030 | 6 (2) | 44 |
| marks, run 2 | 135,181 rows, 1,188 partitions | 17,816 | 7 (3) | 55 |
| marks, run 3 | 81,853 rows, 822 partitions | 10,843 | 3 (2) | 48 |
| marks and the rebuild entry, run 1 | 135,407 rows, 1,186 partitions | 17,251 | 0 (0) | 94 |
| marks and the rebuild entry, run 2 | 183,442 rows, 1,376 partitions | 23,728 | 0 (0) | 133 |
| marks and the rebuild entry, run 3 | 228,732 rows, 1,532 partitions | 28,866 | 1 (1) | 169 |

The partitions trained for those row counts are about 1,140 to 1,910. The failures past the
conflicts are OPTIMIZE INDEX statements failing, its rebuilds at a write, which the next entry
closes. With one writer, 30 rounds on seed 2, the index ended at 152,542 rows in 1,296 partitions
before and at 134,689 rows in 1,232 partitions with both entries, in 66 s and 64 s.

### An ivf_rq rebuild under MVCC claims only where no other write is unseen
2026-10-30 `a6bcf1e1b`, `01435fa75`. `core/index_method/ivf_rq.rs`,
`core/index_method/optimize_steps.rs`, `core/index_method/mod.rs`, `fork/repro`. A rebuild rewrites
every row of the index with no undo, so under MVCC it failed at the first row another transaction
had written, open or committed past its snapshot. That failed OPTIMIZE INDEX, and a statement
inserting `BULK_AT` rows or more, whose own maintenance can choose the rebuild, failed with it.
Under four writers every rebuild claimed met such a write (the entry before last).

A rebuild is now claimed only where no other transaction has written the index unseen, redo rows
aside (`Writes::quiet`): none open has written another row of it or holds a job, and none that ended
wrote one past the rebuild's snapshot. The claim marks its writer rebuilding in the same lock. Until
the rebuild is made, every other write of the index is left to redo, as one that meets a job is,
and no other maintenance starts.
- **OPTIMIZE INDEX** announces a rebuild due that it cannot claim. The announcement holds the other
  writes to redo too, and the next steps, each under a fresh snapshot, wait for the transactions
  that wrote the index to end. A waiting step does nothing else, reports
  `OptimizeProgress::Draining`, sleeps 1 ms before the next, and counts among the 64 steps that may
  wait in a row. The rebuild comes before the redo rows, which keep coming.
- **An announcement lapses** when its connection is gone or when the steps have not renewed it
  within `REBUILD_LEASE` (1 s), so an OPTIMIZE INDEX left unstepped holds no writer longer.
- **A statement's maintenance** leaves a rebuild it cannot claim to OPTIMIZE INDEX.

Tests, all under MVCC:
- `a_rebuild_beside_an_open_write_waits_for_it_and_is_made`: OPTIMIZE INDEX, stepped beside an open
  transaction that rewrote a row, announces the rebuild and sleeps between steps. A write made
  meanwhile is left to redo. A writer of twenty rows left open starts no maintenance, and once the
  first transaction commits the rebuild is made beside it.
- `optimize_waiting_on_an_open_write_ends_with_the_rebuild_due`: past the steps waiting in a row
  OPTIMIZE INDEX ends, and writes are coded again.
- `an_announced_rebuild_left_unstepped_lapses`: past its lease, and once its statement is dropped.
- `a_statement_beside_an_open_write_leaves_its_rebuild_to_optimize`: an INSERT of 2,000 rows into
  an outgrown index beside an open write commits and leaves the rebuild to OPTIMIZE INDEX. In a
  quiet index it makes the rebuild, and a write after it is coded while its transaction is open.

Fail-first, one mutation at a time over the `index_method` tests, 10 of 10:
- the claim taking no account of others' unseen writes, the rebuild as it was: all four, with
  `WriteWriteConflict` from OPTIMIZE INDEX and from the INSERT;
- writes beside an announced rebuild made, not left to redo: 2 tests;
- other transactions' maintenance going on beside it: the open writer's settle of another's redo
  row kept the rebuild from being claimed;
- a rebuild made holding writes to redo until its transaction ends: the statement test's quiet
  case;
- an announcement that never lapses: the lapse test;
- one that outlives its connection: 2 tests;
- OPTIMIZE INDEX announcing none: 2 tests;
- waiting steps not counted among those waiting in a row: OPTIMIZE INDEX never ended;
- waiting steps not sleeping: 3 tests;
- the redo rows before a rebuild due: a waiting step settled a redo row.

The first test found that a statement reading no database stranded the implicit MVCC transaction
a sibling opened beside it: a read made on the test's connection while that connection's OPTIMIZE
INDEX ran opened the transaction, and after both had ended the connection's reads still saw that
read's snapshot, without the rebuild. It stepped OPTIMIZE INDEX on a connection of its own until
`763113a6a` fixed that ("Under MVCC a statement that reads no database stranded its connection's
transaction", under Fixes).

Measured in the table of the entry before (`ivf_crash` now reports `optimize_failures` and
`rebuilds`): in each of the three four-writer runs with both entries, no OPTIMIZE INDEX failed and
the one rebuild due was made in the first round, when the index first held about 20,000 rows. In
that round 1,298 to 1,572 writes were left to redo while the rebuild waited and was made, against 0
to 9 in each later round.

### FTS filtered scoring, filter columns and embedder tokenizers (`fts_filtered_score`)
2026-11-11, branch `fts-cognition` on `b235afd8f`. `core/index_method/fts/mod.rs`,
`core/index_method/fts/filter.rs`, `tests/integration/index_method/fts_filtered.rs`; the function in
`core/function.rs`, `core/dialect/sqlite/mod.rs`, `core/util.rs`,
`core/translate/expr/translator.rs` and `core/vdbe/execute.rs`.
WorkReef cognition ranks words over only the memories a recall is admitted to, with every BM25
statistic counted over that set (Clay, 2026-11-11: "yes tantivy route in our fork is the
ruling"). An FTS index takes integer filter columns (`filter_fields`, optional i64 fast fields)
and one packed event-interval column (`interval_field`, a BLOB of at most 16 little-endian
`(from, to)` pairs, a bytes fast field), each column its own tokenizer (`tokenizers`), and
tokenizers an embedder registers by name for the process (`register_tokenizer`; `tantivy` is
re-exported for it). `SELECT rowid, fts_filtered_score(cols, ?1 query, ?2 filter) AS score FROM t
ORDER BY score DESC LIMIT ?3` evaluates the JSON filter (`all`, `any`, `in`, `range`, `null`,
`within`) per segment into a document set, counts the document count, the field-norm token
totals and every query term's document frequency over it, and takes the top documents with
Tantivy's pruning scorers under those statistics. Searched columns come before filter columns;
a filtered function with no FTS index is an error. Proof: `tests/integration/index_method/fts_filtered.rs` — the top documents
equal an exact BM25 oracle over the admitted set on random corpora in WAL and MVCC (deletes,
updates that move a document's filter values, OPTIMIZE merges), statistics follow the filter,
concurrent writers, a rollback and a merge, refused filters and columns, a registered tokenizer,
and OPTIMIZE INDEX after a DELETE leaving none of the erased document's segment rows in the store
or the file under `secure_delete`.

2026-11-11 later, same branch: the store's BM25 exactly. A query string that is a JSON object
(`{"field": col, "should": [..], "must": [..]}`) is pre-analyzed terms taken verbatim, a
BooleanQuery of term queries with frequencies (never re-tokenized; a repeated term counts once;
`must` terms are required and score). The filter gains `not` and `not_in` (a missing value is
not in any set) and `rowid` as a column. The cut at the LIMIT is tie-complete: every document
scoring exactly the last kept one is returned, so rows may outnumber the LIMIT and the embedder
orders ties by its own key. A `sum_field` column (a 32-byte BLOB, stored as four u64 fast fields)
and `SELECT fts_filtered_population(cols, ?1) AS population FROM t ORDER BY population DESC
LIMIT 1` give the admitted population: a BLOB of the document count (u64 big-endian) and the
little-endian 256-bit wrapping sum of the admitted documents' sum values; a filtered query keeps
the population it counted for a population query of the same filter on the same segment set.
Field norms are Tantivy's (exact to 40 tokens, then quantized): the oracle quantizes with
`FieldNormReader::{fieldnorm_to_id, id_to_fieldnorm}`, reachable through the re-exported `tantivy`.

2026-11-11, later still: the cut is exactly the LIMIT, with equal scores ordered by an embedder tie
key (`tie_field`, a 16-byte BLOB read as a big-endian u128, stored as two u64 fast fields; a
missing value orders last), or by the rowid where the index has none. A document tied with the
lowest kept score still reaches the heap (the scorers' threshold sits one f32 step below it) and
enters only when its key orders before the last kept one. The tie-complete cut is gone: on real
memories with identical text its rows grew with the population. An inspection report,
`SELECT fts_segments(cols, ?1) AS report FROM t ORDER BY report DESC LIMIT 1` (tests and the
`fts_inspect` feature only), lists the visible segments with their document, live and tombstone
counts and whether a probed term is in each term dictionary, so a test can show an erased
document's term gone after OPTIMIZE INDEX.

2026-11-11, last: a term query's score is deterministic. The pruning scorers add a document's term
scores in whatever order they meet them, and f32 addition is not associative, so three or more
terms could differ by an ulp from a sum in any fixed order. The selection now keeps every hit within
a slack (1e-5 relative) of the lowest kept score, scores the kept hits again as the f32 sum of each
term's score (a term query of its own under the same statistics) in clause order (the `must` terms
as given, then the `should` terms as given, repeats dropped), and cuts by that score, then the tie
key. Proof: `many_term_queries_sum_in_clause_order_bit_for_bit`, 3 to 12 terms against an f32
oracle built on Tantivy's `Bm25Weight`.

### The raw WAL API through `turso::Connection` (`conn_raw_api`)
2026-11-17. `bindings/rust/Cargo.toml`, `bindings/rust/src/connection.rs`, `sdk-kit/src/rsapi.rs`. Core's raw WAL
API (`wal_state`, `wal_get_frame`, `wal_insert_begin`, `wal_insert_frame`, `wal_insert_end`, behind core's
`conn_raw_api`) was reachable only through `turso_core::Connection`; a program that opens its databases through the
`turso` crate held no road to it, because `turso::Connection` keeps its sdk-kit connection private and the sdk-kit
connection keeps its core one. WorkReef cognition ships each brain's committed WAL frames to object storage and
restores from them, over databases it opens through `turso`. The binding gains a `conn_raw_api` feature whose five
methods forward to the core connection (`TursoConnection::core_connection`, the one accessor added to sdk-kit), each
with core's own semantics; nothing else changes and nothing is on by default.
Test: `bindings/rust/tests/wal_raw_api.rs` (`cargo test -p turso --features conn_raw_api --test wal_raw_api`): twenty
committed rows' frames read from one database and inserted into a fresh one read back whole.

### A prepared statement's execution metrics through `turso::Statement` (`statement_metrics`)
2026-11-22. `core/lib.rs`, `sdk-kit/src/rsapi.rs`, `bindings/rust/src/lib.rs`, `bindings/rust/Cargo.toml`. Core keeps
per-statement execution metrics (`Statement::metrics` / `reset_metrics`: rows read, b-tree table and index seeks,
sorts, ...), but `StatementMetrics` sat in the private `vdbe` module and neither the sdk-kit statement nor
`turso::Statement` reached it. WorkReef cognition measures the rows each brain query walks, to hold every read to
its matching set rather than the whole store. Core re-exports `StatementMetrics`; `TursoStatement` and
`turso::Statement` gain `metrics()` (`None` once finalized) and `reset_metrics()`, the binding's behind a new
`statement_metrics` feature that is off by default; core's semantics are unchanged.
Test: `bindings/rust/tests/statement_metrics.rs` (`cargo test -p turso --features statement_metrics --test
statement_metrics`): a 200-row index range reports 200 to 202 rows read and no sort, `reset_metrics` zeroes the
counters, and an unindexed ORDER BY reports its sort over all 500 rows.

### The `path_trie` index method and `path_sync`
2026-11-19, on branch `path-trie`, in the commit that adds this entry.
`core/index_method/path_trie.rs`, registered in `core/index_method/mod.rs` and `core/ext/mod.rs`;
the scalar function `path_sync` in `core/function.rs`, the SQLite dialect, the expression
translator and `core/vdbe/execute.rs`; `globset` joins `turso_core`'s dependencies. Both need the
`json` feature. User docs: `docs/sql-reference/functions/path.mdx`.
Why: the forge keeps one row per file of its main branch, with the number of the landing that
last changed it, and syncs a workspace's part of the tree by glob patterns: everything once, then
only what changed since the landing on disk (the forge's `FORGE-PATH-INDEX.md`). A B-tree keyed
by path narrows a query only by its pattern's literal start, and reads every row under it to find
the few that changed.
What: `path_sync(path, seq, patterns, since)` is true for a row whose path matches any glob of a
JSON array (globset's rules, `*` not crossing `/`) and, unless `since` is NULL, whose `seq` is above
it. `CREATE INDEX .. USING path_trie (path, seq)` serves it from a prefix tree keyed by path
component, kept in two key-only B-trees on a table of the method's own: a directory's entries by
name, and by sequence number newest first. A directory's entry holds the highest sequence number
beneath it, which each insert raises on the directories above the row. A query follows the
patterns down the tree, skips a directory no pattern can match, and with `since` reads a directory's
entries newest first and stops at the first that is not newer. Every returned path is confirmed
with the whole patterns, so the split patterns may only read too much.
A name written with escapes (`[*]`, as `globset::escape` writes it, or `\*`) is one exact name to
the walk: a seek, not a scan of its directory.
One writer at a time: every insert and delete replaces one counter entry, so a second transaction
writing the index at once meets a write conflict instead of leaving a directory removed with a
file in it.
Not done: it has had none of `ivf_crash`'s kill rounds, and no cost run.
Tests: `index_method::path_trie` in `tests/integration` (ten, two of them under
`io_memory_yield`) and `index_method::path_trie::tests` in `turso_core` (four); `turso_core`'s
unit suite, 4,218 tests, and the 163 of `index_method::` in `tests/integration` pass with it.
- The same rows as a plain scan: a table with the index and one without take the same 600 random
  inserts, updates, moves and deletes, some of names with glob characters (`[id]`, `a*b`, `q?`),
  and every `path_sync` query gives the same rows from both,
  under WAL, under MVCC, and (`io_memory_yield`) over an IO that finishes nothing until stepped,
  with a 12-page cache. That last run found a delete whose seek stopped at the end of a leaf, its
  key being the divider in the page above: the delete now advances as `seek_internal` does.
- What a query reads (`io_memory_yield`): in a table of 400 directories of 20 files, against one of
  50, a query for every file waited for IO 814 times against 90, one for a single changed file 7
  against 6, and one for a single directory 9 against 8.
- A second writer at once is refused under MVCC; removing the counter's replacement from deletes
  makes that test fail with both writers committed.
- An index made on a table that has rows holds them. The first version kept its B-trees on the
  indexed table, as `toy_vector_sparse_ivf` does, and `CREATE INDEX` filled them from the table's
  rows.

### `path_trie`: writers of different rows commit side by side
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`core/index_method/path_trie.rs`; user docs `docs/sql-reference/functions/path.mdx`. It replaces
the prefix tree of the entry above.
Why: the forge's writers run in `BEGIN CONCURRENT` under MVCC, and the index serialized them
twice over. Every insert and delete replaced one counter entry, and every insert raised the
sequence number of each directory entry above its row, so two writers under one top-level
directory rewrote the same entries. A review by Codex found two more faults, both reproduced here
by tests that fail on the prefix tree. Two writers adding one path to an empty index both
committed: no counter entry existed yet to conflict on, and a key-only backing index is not
conflict-checked at commit, which only unique indexes are. A class that matches `/` (`a[!x]b`
matches `a/b`) was taken as one component, so the walk never reached `a/b`.
What: each row has entries of its own, and no two rows share one, in two key-only B-trees:
- `by_path` holds (path, seq, rowid), one entry per row. A query without `since` reads the range of
  each pattern's literal directory, or the one path a pattern of exact names names.
- `by_directory` holds (directory, direct child, seq, rest of the path, rowid), one entry for each
  directory above the row down to `depth` levels below the root (`WITH (depth = n)`, 0 to 64,
  default 2). This is a closure table cut off at that depth. A query with `since` reads, for each
  pattern, its literal directory's entries above `since`, or, for a deeper literal directory, the
  entries of the directory `depth` levels down that holds it. A pattern whose rest is one component
  with no class reads only the direct children.
Every candidate is checked against the whole pattern, and rows two patterns both reach are given
once. Inserts and deletes write and remove a row's entries without reading any. Two rows may have
one path: a UNIQUE index on the column keeps paths unique, and refuses a second writer of a path
even while both transactions are open. An index made by the prefix tree must be dropped and made
again: its backing stores have other names, and the error opening one says so.
Cost: on this repository's 4,671 tracked paths in 628 directories, 18,479 entries at depth 2 against
10,598, and at most 884,057 bytes of path text against 171,336. A change of a row's path or
sequence number rewrites all of its entries. Storing only rowids in `by_directory`, and reading a
candidate's path from its row, would cut the text; not done.
Not done: `ivf_crash`'s kill rounds, and a cost run.
Tests: `index_method::path_trie` in `tests/integration` (eighteen, two under `io_memory_yield`) and
`index_method::path_trie::tests` in `turso_core` (five).
- Writers of different paths under one directory, inserting and updating in `BEGIN CONCURRENT`,
  both commit, and the index holds the table's rows after. The prefix tree failed it with a write
  conflict.
- A writer that deletes a directory's last file and one that adds a file there both commit, and
  every query gives the added file. The prefix tree refused the second writer.
- Two rows may have one path; with a UNIQUE index on the path, a second concurrent writer of one
  path is refused.
- Globs that cross a `/` without `**` (`a[!x]b`, `a[^x]b`, `a[.-0]b`, `[!q]/*`, `{a,b/c}/x.rs`,
  `a{/x,}/b`) and others give the same rows as a plain scan. The prefix tree missed `a/b`.
- The random history of 600 inserts, updates, moves and deletes gives the same rows as a plain scan
  under WAL, under MVCC, over an IO that finishes nothing until stepped, and at depths 0, 1, 3 and
  6. A depth that is no whole number from 0 to 64, or another option, is refused.
- What a query reads still follows what it returns (`io_memory_yield`): a table eight times as
  large reads about as many pages for one changed file or one directory.
- The plan reads every row the whole patterns match, for 23 globs, 27 paths, five depths and three
  values of `since`.
- Each part is seen failing without it: a class read as unable to cross `/`, a deep pattern reading
  direct-child entries, the root's entry marked direct, rows given twice, `since` not checked on
  `by_path` ranges, a prefix range that never ends (the read-cost test), a delete that leaves its
  directory entries, and no direct-children range.

### A commit replicator receives each commit before it is visible
2026-11-20, on branch `commit-replicator` (from `path-trie`), in the commit that
adds this entry. `core/storage/commit_replicator.rs` (`CommitReplicator`, `ReplicatedCommit`,
`ReplicatedPage`), `Database::set_commit_replicator` in `core/database.rs`, and the commit state
`WaitReplicated` in `core/storage/pager.rs`.
Why: the forge replicates its databases through Raft as dqlite replicates SQLite's WAL. Each
commit's pages go into the Raft log, and a commit becomes visible on the leader only once a quorum
holds it (the forge's `FORGE.md` §6, decision 73). That needs the commit's pages before they are
published, and each page's image before the transaction, so that an entry can carry a page as its
change.
What: a database with a replicator installed keeps the image of each page a write transaction
dirties, as the transaction found it, copied at the page's first `add_dirty`. A page the
transaction adds is zeros, as it is allocated. Once the commit's frames are prepared, and before any
is written, the replicator receives the commit's pages, before and after, and the database's size,
and the commit waits on the completion it returns (`WaitReplicated`). If that completion succeeds,
the frames are written, synced and published as before. If it fails, the commit fails with its
error, and the caller rolls the transaction back: no reader saw it, and no frame of it is in the
WAL for a crash to recover. The writer holds the
write lock throughout, so commits reach the replicator one at a time, in the order they commit.
Once the frames are published, the replicator's `published` is called: the commit is durable on
this database's disk too, which a replicator needs before it counts the commit applied here. A
commit the replicator took whose frames then cannot be written or synced stops the process with a
panic, whatever `data_sync_retry` says: the replicator holds the commit, and this database must
not carry on without it. Frames inserted with `wal_insert_frame`, as a follower applies a commit,
publish themselves and never reach it. A follower reads a page's image with `try_wal_watermark_read_page` and writes a
commit with `wal_insert_begin`, `wal_insert_frame` and `wal_insert_end`.
Limits: `set_commit_replicator` refuses an MVCC database, whose commits go through the logical
log. Page 1 of a new database is written to the database file when the database is first
initialized, outside any commit, so every replica writes its own, the same one.
Not done: `ivf_crash`'s kill rounds, and a cost run.
Tests: `wal::test_commit_replicator` in `tests/integration` (four).
- A follower given each commit's pages holds the leader's database, the same `dbhash`. The
  workload covers overflow pages, a transaction spilled through a 16-page cache, a savepoint rolled
  back inside a commit, a rolled-back transaction and a dropped index. Every page's image before
  matches the follower's.
- A reader does not see a commit its replicator holds, and does once the replicator lets it through.
- A commit its replicator fails is rolled back, and the commits after it replicate.
- A crash just after a commit its replicator failed leaves no trace of it: a copy of the database
  and its WAL, taken then, opens without it. The first version called the replicator after the
  commit's frames were written and synced, and this test found the failed commit in the copy.
- A database takes one replicator.
- The replicator is told when each commit it let through is published, and of none it failed.
- A replicated commit whose fsync fails stops the process. Without a replicator, the same failure
  under `data_sync_retry` fails the commit. `UnreliableIo` gains `fail_syncs_of`, an injected
  fsync error.
- Each part is seen failing without it. With the replicator never called, the three tests that
  replicate fail. With a page's image taken at every `add_dirty` instead of the first, or with
  the clear when a write transaction begins removed, the follower's images before no longer match.
  With the replicator's error ignored, the failed commit stays.

### A log replicator receives each MVCC commit's frame once it is written
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`core/mvcc/log_replicator.rs` (`LogReplicator`, `ReplicatedFrame`), `Database::set_log_replicator`
in `core/database.rs`, `Connection::set_applies_replicated_commits` in `core/connection.rs`, and the
commit states `Initial`, `WriteLogicalLog` and `MarkLogRecordWritten` in `core/mvcc/database/mod.rs`.
In the Rust binding, `Builder::with_mvcc`, `Builder::with_log_replicator` and
`Connection::set_applies_replicated_commits`; the SDK maps the feature name `mvcc` to
`DatabaseOpts::with_mvcc`.
Why: the forge replaces its WAL replication with the MVCC logical log's (its `FORGE.md` §6,
decision 76). The commit replicator above holds each commit until a quorum has it, so commits go
one at a time behind a Raft round trip: 56 commits a second on the leader of three. Under MVCC a
commit appends its frame to the logical log, with group commit, and goes on. Raft gets the frames
as they are written and batches them, and the order is kept by a durable watermark outside the
database.
What: a database in MVCC mode with a replicator installed gives it each transaction's frame once
the frame's write is confirmed (`MarkLogRecordWritten`), in the order of the log: the frame's bytes,
its commit timestamp, and the log's running CRC before it. The bytes are the frame alone, without
the log header that a log file's first write carries. Every replicated frame carries portable
metadata, so that the database applying it can name its tables. The writer waits on the completion
the replicator returns only when that completion is not complete already, which is how a full
replicator slows its writers down. As each commit with writes starts, the replicator is asked
whether the database takes commits. One it refuses fails with `LimboError::ReadOnly` before it takes
a timestamp, with nothing written. A connection marked as applying replicated commits, as a
follower's applier is, is neither asked nor replicated.
Limits: group commit writes concurrent transactions' frames in the order they reached its queue,
which need not be their commit timestamps' order. Only transactions that depend on none of each
other's writes are written out of timestamp order, so applying frames in log order gives the same
rows. `set_log_replicator` needs MVCC mode and the `conn_raw_api` feature, whose portable metadata
names the tables. Embedded only.
Not done: `ivf_crash`'s kill rounds, and a cost run.
Tests: `mvcc_log_replicator` in `tests/integration` (six), and `test_log_replicator` in
`bindings/rust/tests` (two).
- Each commit's frame reaches the replicator. The frames are exactly the log's last bytes, each
  names its own commit timestamp, the CRC chain continues from frame to frame, and each row's frame
  names its table. After a checkpoint empties the log, the next frame, written with the log's
  header, still reaches the replicator alone.
- Eight concurrent writers' frames, written by group commit leaders for one another, reach it in
  log order. The first version of this test expected rising commit timestamps, and failed: the log
  is not in timestamp order.
- A commit the replicator refuses fails with `ReadOnly`, writes nothing to the log, and is not
  seen. The next commit, taken, goes through.
- A connection that applies replicated commits commits while the replicator refuses others, and
  its frame does not reach the replicator.
- A replicator that holds its completion makes the writer wait until it completes it.
- A table with a `path_trie` index commits under a replicator, and its frames name the table.
- Through the binding, a commit waits for room that a task of the replicator's own makes later,
  on a one-thread runtime. A replicator on a WAL database is refused.
- Each part is seen failing without it: frames never handed over, the refusal ignored, the applier
  asked, the pacing completion ignored, portable metadata not forced on, the log header left on a
  first write's frame, and, in the binding, the replicator not installed, `mvcc` not passed, and
  the applier flag not passed through.

### A checkpoint writes through the log replicator's cut, and the database reopens from its file
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`LogReplicator::checkpoint_cut` in `core/mvcc/log_replicator.rs`; `snapshot_at_cut` in
`core/mvcc/database/checkpoint_state_machine.rs`; `DatabaseOpts::drop_mvcc_log_on_open`,
`Database::mvcc_checkpointed_through` and the refusal in `Database::set_log_replicator` in
`core/database.rs`; the dropped log in `maybe_recover_logical_log` and the completion of an
interrupted checkpoint in `core/mvcc/database/mod.rs`. In the Rust binding,
`Builder::with_log_replicator` turns on passive checkpoints and the dropped log, and
`Database::mvcc_checkpointed_through` reports the file's cut; the SDK maps the feature name
`mvcc_log_dropped_on_open` to `DatabaseOpts::with_mvcc_log_dropped_on_open`.
Why: in the forge's decision 76 (its `FORGE.md` §6), a checkpoint is a Raft snapshot. Each node
checkpoints a database only through a cut: the end of a committed Raft entry, with every earlier
frame at or below its timestamp and every later one above. The node records the cut's timestamp
with its Raft index first. A node that restarts, or a leader that is deposed, opens each database
from its file alone, and Raft replays from the cut's index, so frames no quorum took are gone. A
design that rewound in place was rejected first. It capped checkpoints at a restart record and
stopped recovery at a recorded frame. Codex found it loses data: garbage collection drops the
version a capped checkpoint needs, under blocking checkpoints, and frames kept in the log name new
tables by ids a restart rebuilds differently.
What: a checkpoint asks the database's replicator for the cut it writes through, giving the newest
commit it could write (`checkpoint_snapshot_ts`: every commit at or below it is committed and its
frame written). It writes every commit at or below the cut and none above, and publishes the cut as
the file's boundary. The default cut is the newest. A database opened with `drop_mvcc_log_on_open`
reads its boundary from the file, empties every file of its logical log without reading it, and
starts its clock after the boundary. So a torn or corrupt log opens, and so does an interrupted
checkpoint whose log header is torn. A replicator is installed only on a database with passive
checkpoints and its log dropped on open. Under passive checkpoints, garbage collection keeps a
superseded version until a checkpoint has written its overwrite or delete. So a row overwritten
above the cut keeps the version the cut needs.
Limits: page 1 is written as of the cut by the next entry's change. The cut must be one no frame
written after it, in log order, is at or below: frames are in group-commit order, not timestamp
order, and choosing such a cut is the replicator's work. A replicator that never moves its cut keeps
the log growing; one that moves it keeps a rolling log bounded (the entry after next). Embedded
only.
Not done: the forge's replicator that picks cuts; `ivf_crash`'s kill rounds over a dropped log.
Tests: in `tests/integration/mvcc_log_replicator.rs`, whose replicated databases now open with
passive checkpoints and the log dropped:
- A checkpoint at a cut below a later commit writes the commit at the cut and not the later one,
  while the running database sees both. The database reopens with the first alone, reports the cut,
  keeps no frame, goes on above the cut, and opens even with its log header torn.
- A database never checkpointed reopens empty, without even its tables, with its log header torn
  and its WAL empty.
- A row overwritten above the cut, through two checkpoints at the cut and garbage collection
  after each, reopens with its value at the cut. Once the cut passes the overwrite, the next
  checkpoint writes it.
- A replicator is refused on an MVCC database with neither option, with passive checkpoints alone,
  and with the dropped log alone.
- Through the binding, `test_log_replicator`'s third test: a database reopens at its replicator's
  cut.
Each part is seen failing without it: the cut ignored (two tests), the log replayed, the log's files
kept, the header read when dropped, the torn header failing an interrupted checkpoint's completion,
the refusal gone, either option not required, and, in the binding, either option not passed.

### A checkpoint through a cut writes page 1 as of the cut
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`headers_above_the_file`, `keep_header_above_the_file`, `header_at_cut` and
`forget_headers_through` in `core/mvcc/database/mod.rs`, kept at `FinalizeCommit`; the page 1 a
checkpoint stages, and the forgetting once its boundary is published, in
`core/mvcc/database/checkpoint_state_machine.rs`.
Why: a checkpoint staged page 1's MVCC-authored fields from the live header: the schema cookie,
`user_version`, the application id and the two vacuum fields. Codex found that a database opened
from its file alone, through a checkpoint at a cut, could then reopen with a `user_version` a
migration above the cut set and no table of the migration. the forge keeps its schema's version
in `user_version`.
What: in a database opened with `drop_mvcc_log_on_open`, each commit that writes the header (a
`SetCookie`, as a schema change or `PRAGMA user_version` does) keeps it by its commit timestamp. A
checkpoint writes page 1's MVCC-authored fields from the newest kept header at or below its cut.
When none is kept, page 1 already holds the header as of the cut and keeps it. Once the checkpoint
publishes its boundary, the headers at or below it are forgotten. The live header, which every
transaction begins from, is unchanged. Other databases stage page 1 as before.
Limits: a header written with no transaction (`with_header_mut` with no transaction id) is not kept.
Tests: in `tests/integration/mvcc_log_replicator.rs`, a `user_version` set and a table made above
the cut. A checkpoint at the cut reopens with neither, and with the schema cookie as it was at the
cut. Once the cut passes them, the next checkpoint reopens with both and the new cookie. Each part
is seen failing without it: page 1 from the live header, headers not kept (both tests, and the
first through the cookie a table below the cut bumped), every header forgotten at a checkpoint,
and the cut's own commit's header left out.

### A frame reaches the log replicator while its transaction is still preparing
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`CommitState::MarkLogRecordWritten` in `core/mvcc/database/mod.rs`.
Why: a checkpoint asks the replicator for its cut, assuming that every commit at or below the newest
it could write has its frame with the replicator. Codex found a commit that counts as committed
first. A group-commit leader that writes a waiter's frame after the waiter's commit was dropped
finishes that commit itself, when it marks the record written, and only then handed the frame to
the replicator. A checkpoint on another thread could take its snapshot in between.
What: the leader hands the frame to the replicator before it marks the record written. The writer
still waits on the replicator's completion after the mark, as before.
Tests: `an_abandoned_waiter_s_frame_reaches_the_replicator_while_it_is_still_preparing` in
`tests/integration/mvcc/group_commit.rs`, built with `conn_raw_api`
(`cargo test -p turso_core --features conn_raw_api`). It holds two commits in one group and drops
the waiter's after the leader issued its write. The replicator then notes whether each frame's
transaction is `Preparing` as the frame arrives. On the code before, the waiter's frame arrived
after its transaction had committed.

### A replicated log rolls, though its frames carry portable changes
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`LogicalLog::rolls` and `roll_with_portable_changes` in `core/mvcc/persistent_storage/logical_log.rs`;
`DurableStorage::roll_with_portable_changes` in `core/mvcc/persistent_storage/mod.rs`;
`MvStore::roll_replicated_log`, called by `Database::set_log_replicator`.
Why: a log whose frames carry portable changes never rolled, because the sync engine's readers
follow its single file ("The logical log rolls under writes that never pause"). A replicated
database's frames always carry them. Its checkpoints write through a cut that keeps the commits
after it in the log, so under writes that never pause the log was never truncated.
What: a log replicator takes each frame as it is written, so once one is installed the log rolls
with portable changes too, through the segment files and checkpoints it rolls through otherwise. A
header upgrade still pending keeps it from rolling, as before.
Limits: the sync engine does not read a replicated database's log, whose segments its readers do
not follow. With four files and a cut that does not move, the active segment grows, as any rolling
log's does.
Tests: `a_replicated_log_that_every_checkpoint_keeps_a_commit_of_stays_bounded` in
`tests/integration/mvcc_log_replicator.rs`. It makes 60 commits of 4 KB with a checkpoint after
each, whose cut keeps the newest back. The log's files stay under 64 KB, and opened without
dropping its log, the database replays the rolled segments' portable frames and holds all 60
rows. Without the roll, the files held every frame and the test fails.

### A connection reports the commit timestamp of its last frame
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`Connection::last_commit_ts` in `core/connection.rs`, set at `CommitState::FinalizeCommit` in
`core/mvcc/database/mod.rs`; `Connection::last_commit_ts` in the Rust binding and the SDK kit.
Why: a follower applies each replicated entry on its applier connection, whose frames do not
reach its log replicator. To give checkpoints cuts at entry ends, it records each entry's end:
the commit timestamp its last commit got in the follower's own database (Codex: "give the serial
applier a local commit receipt").
What: every MVCC commit that writes a frame sets its connection's last commit timestamp to its
own, also when a group-commit leader wrote the frame. A transaction that wrote nothing never takes a
place in the log and leaves it as it was. `None` before the first.
Limits: the timestamp is in the clock of the database the connection last committed to, so a
connection that commits to attached MVCC databases mixes clocks.
Tests: in `tests/integration/mvcc_log_replicator.rs`:
- A connection's last commit timestamp is its frame's. An applier's is past the leader's last.
  A read-only transaction leaves it as it was, and a checkpoint cut there covers exactly that
  commit.
- In the eight concurrent writers' test, the timestamps the writers report are exactly the
  frames' timestamps.
- Through the binding, the applier's commit has one.
Each is seen failing without it: the timestamp never set (two tests), and the newest commit's set
in place of the connection's own (the concurrent test).

### An MVCC checkpoint refused its backfill truncated the log before its WAL commit was synced
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`CheckpointState::SyncRefusedWal` in `core/mvcc/database/checkpoint_state_machine.rs`.
Why: Codex found it, reviewing the forge's checkpoints as Raft snapshots, whose Raft entries
are dropped only once a checkpoint past them is durable. A passive checkpoint writes its rows to
the WAL in a pager commit, which under `synchronous=NORMAL` issues no fsync. The WAL backfill owes
that fsync (issue #7952's fix), but beside a reader of the database file it returns Busy before
issuing it. The checkpoint then went on to truncate the logical log and sync that truncation. A
power loss kept the truncated log and lost the unsynced WAL tail. A row a `synchronous=FULL`
commit had made durable in the log was gone, and the boundary published as durable was not.
What: when the backfill is refused, the checkpoint fsyncs the WAL before it truncates the logical
log, except under `synchronous=OFF`.
Test: `an_mvcc_checkpoint_refused_its_backfill_syncs_the_wal_before_truncating_the_log` in
`tests/integration/checkpoint_crash_atomicity.rs`, on `UnreliableIo`. A `synchronous=FULL` commit
leaves no write of its log unsynced. A reader holds the database file, and a passive checkpoint
under `NORMAL` runs; the test checks that the database file is unchanged, so the backfill was
refused. The files are then cut back to what was synced and reopened: on the code before, the row
was gone.
Not done: `mvcc_rolling`'s kill rounds.

### Another database's replicated MVCC frames apply row by row
2026-11-20, on branch `commit-replicator`, in the commit that adds this entry.
`ReplicatedLogApplier` in `sync/engine/src/replicated_log.rs`; `parse_mvcc_frame` and
`decode_mvcc_frame_txns`, taken out of `decode_raw_mvcc_logical_log_to_file`, in
`sync/engine/src/database_sync_operations.rs`. Embedded only: a Rust API of the sync engine.
Why: the forge's followers apply the frames the leader's log replicator receives (its decision
76). A frame names its tables by the leader's table ids, which another database does not share.
Its portable changes name each table, which is how this engine replays the log a sync client
pulls.
What: the applier takes frames as a log replicator receives them and applies their transactions,
in order, as one transaction of its database. It runs on a connection that applies replicated
commits, so the database's own log replicator neither refuses the commits nor receives their
frames. Rows are replayed through SQL by table name and keep their rowids, and the database's own
writes keep its indexes, index methods' included: a frame's index operations and internal tables
are left out, as in a sync pull. It returns the transaction's commit timestamp, or `None` if
nothing was committed. A frame must be one whole frame with portable changes, and its CRC must
continue from the CRC it says comes before it. Otherwise nothing of the call is applied.
Tests: in `replicated_log.rs`:
- A follower that applies a leader's frames, in two calls, holds its rows. This covers inserts,
  updates, deletes, `user_version`, a table without a primary key, a unique column, and an index
  and a `path_trie` index that find them.
- A call whose second frame's CRC does not continue applies nothing, not even its first frame.
- Two frames sent as one are refused, and so is a frame of a log that keeps no portable changes.
Each is seen failing without its part:
- the CRC unchecked;
- committing on an error;
- the length unchecked;
- a frame with no portable changes taken as empty;
- rowids not kept;
- a commit reported for frames that committed nothing;
- the connection not marked as the applier.

Changed 2026-11-22: the applier waits for its statements' IO in place. It drove the replay's
coroutine with `db.io.step()` at each yield, a blocking caller stepping the IO in a loop of its
own, which spins on a backend whose step does nothing. Now it runs the replay on a blocking coroutine (`Coro::blocking`): a statement that
returns IO or a yield waits through `Statement::wait_io`,
and a busy wait sleeps through the IO, in place (`Coro::wait_for`, which a host's coroutine still
answers by yielding to it). A replay that yields anyway is an error. Tested: a follower on `MemoryYieldIO`, which finishes nothing until stepped, with its rows
checkpointed into its file and opened again cold, applies updates and deletes whose reads wait.
Seen failing without the in-place wait (the replay never finishes), with the replay yielding as
before, and with the blocking mode ignored. A busy wait's sleep is not tested.

Changed 2026-11-23: a run of a transaction's inserts into one table applies as one statement.
Replayed a row at a time, each insert was a statement of its own, and the trigram index writes one
segment per statement: a follower held a segment per text where its leader held one per
statement, and its queries read each one. Now `DatabaseReplaySession::replay_all` (in
`sync/engine/src/database_tape.rs`) replays a run of inserts into one table, of records of one
length, as one multi-row upsert, of at most SQLite's 32,766 bound values. An insert whose key holds
a NULL still goes alone, its row removed first. Everything else replays as before, and so does a
sync pull. Tested in `replicated_log.rs`: after a leader's statements of 20 texts each, into two
tables with trigram indexes, `OPTIMIZE INDEX` on the follower merges nothing, as on the leader
(under eight segments), and both answer alike. A run of 20,000 rows, two statements' worth,
applies whole. Seen failing with a run cut at every row: the follower merges.

### A replicated delete names its row's key
2026-11-21, on branch `commit-replicator`, in the commit that adds this entry.
`Connection::portable_logical_changes_enabled` in `core/connection.rs`.
Why: the forge's nodes stopped replaying their Raft logs at the first delete of a row keyed by
other than its rowid, as its `actors` table's rows are keyed by an id. The applier refused the
delete, which named only a rowid, and a follower's rowids need not be the leader's. A replicated
frame named its tables, but the switch that adds a delete's key, and that keeps the deleted row in
a tombstone over a checkpointed row so that the key can be read from it, was still only the
connection's own, off.
What: a connection whose commits a log replicator takes writes portable logical changes whether
they are enabled or not, so its deletes carry their rows' keys and its tombstones the rows they
delete. A connection that applies replicated commits is unchanged.
Tests: in `replicated_log.rs`, a follower finds rows keyed by other than the rowid by their keys,
through an update, a delete of a row still in the log and a delete of a checkpointed row. Seen
failing without the change (the applier refuses the delete), and with only the delete's key added
(the checkpointed row's tombstone holds no row to read its key from).

### A log replicator limits a frame's size, and a commit over it fails before it is written
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`LogReplicator::frame_limit` in `core/mvcc/log_replicator.rs`; `LogicalLog::frame_len_bound` in
`core/mvcc/persistent_storage/logical_log.rs` and `DurableStorage::frame_len_bound`; the end of
the commit state `BuildLogRecord` in `core/mvcc/database/mod.rs`; `TursoError::TooBig` in
`sdk-kit/src/rsapi.rs` and `Error::TooBig` in the Rust binding.
Why: the forge's replica carries frames in Raft entries of at most 4 MiB (its `FORGE.md`
decision 77). A frame larger than any entry was already in the leader's log when the replica
saw it, so the replica could only stop, and the node started again without the commit. etcd
refuses a request over `--max-request-bytes` before it is proposed.
What: the replicator names the largest frame it takes, any by default. Once a commit's log record
is built, its frame's size is reckoned, and a commit whose frame would be larger fails with
`LimboError::TooBig`, SQLite's `SQLITE_TOOBIG`, before anything of it is written: it rolls back as
a commit that fails validation does, alone or in a transaction, beside group commit's other
writers. A connection that applies replicated commits is not limited. The size is reckoned with
the portable extension's end offset at its widest varint, so it is never under the frame written
and at most nine bytes over it; in debug builds every frame written is checked to be so. The SDK
gives the error as `TursoError::TooBig` (`TURSO_ERROR` in the C API, `Error` in Python), and the
Rust binding as `Error::TooBig`.
Limits: a commit within nine bytes under the limit may be refused though its frame would have
fitted.
Tests: in `mvcc_log_replicator` (two) and `test_log_replicator` (one).
- A frame the size of one taken, less the nine bytes, goes through; one ten bytes larger fails as
  too big, in autocommit and in `BEGIN CONCURRENT`, with the log and the replicator untouched and
  its rows unseen, and the next commit goes through with the frames still the log in order.
- Six concurrent writers, a fifth of whose commits are too large, see exactly those fail; every
  other commit reaches the replicator, every frame under the limit, the frames the log in order,
  and the table holds exactly the commits taken.
- Through the binding, the error is `Error::TooBig`, and the next commit goes through.
- Each part is seen failing without it: the check skipped, the size reckoned without the
  extension, the trailer or the extended header, or with the end offset at its narrowest, or 100
  bytes high, and the SDK or the binding giving the error as a plain one.

### A database says whether its node takes commits
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`Database::takes_commits` in `core/database.rs`.
Why: the forge's object store records when each object was last written, so that its collector
(its `FORGE.md` decision 100) never deletes one an upload relies on. Only the group's leader
collects, and only its writes count; on a node that follows, a write is refused as read-only, and
the refused commit leaves the connection needing a rollback. A writer whose writes are optional
needs to know before it writes.
What: `Database::takes_commits` is true without a log replicator, and otherwise as the
replicator's `takes_commits` says, as each writing commit asks it.
Tests: in `mvcc_log_replicator` (one).
- A database no replicator replicates takes commits; one whose replicator takes them does, and
  stops as the replicator refuses them, before a write is refused as read-only. Each part is seen
  failing without it: the answer without a replicator reversed, and the replicator not asked.

### A database's file is copied as one read sees it, with the cut it holds
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`Connection::copy_file` and `FileCopy` in `core/file_copy.rs`; `MvStore::durable_at_begin_of` in
`core/mvcc/database/mod.rs`, no longer for tests alone.
Why: the forge cuts each node's Raft log as etcd does (its `FORGE.md` decision 102). A follower
the log no longer reaches is sent the leader's database files, as etcd streams its backend's
database from a bbolt read transaction (`Tx.WriteTo`). Each file must be copied consistently while
writers and checkpoints go on, and the copy must say the cut it is at, so the follower knows where
in the Raft log to go on from.
What: `Connection::copy_file` begins a transaction and reads, which pins the pages the file is at
and, under MVCC, the checkpoint boundary they hold (`durable_at_begin`). It then reads every page
through the pager, as `sqlite_dbpage` does, and hands each to the caller with its offset, in order.
The page the lock byte falls on goes as zeros, as SQLite never writes it. The transaction is then
rolled back. Under MVCC the copy is the B-tree as that checkpoint left it, with its boundary in its
own metadata table and none of the logical log, so a database opened from it with its log dropped
on open holds exactly the commits at or below `FileCopy::through`. The boundary is the one the read
pinned, not the latest: a checkpoint may publish a later one while the copy runs, and the copy
does not hold it.
Limits: the copy goes through the page cache. A connection in a transaction is refused, since the
copy's read must be its own. Embedded only.
Tests: in `mvcc_log_replicator` (three).
- A copy at a cut below later commits names the cut. A database opened from it holds exactly the
  commits through the cut and passes `integrity_check`, while the running database keeps them all;
  a connection in a transaction is refused.
- Six copies taken while a writer commits and checkpoints every 25 commits each hold one cut, and
  not all the same one: exactly the rows committed at or below it, and `integrity_check` passes.
- A checkpoint that passes the copy's cut while the copy runs, after its first page, changes neither
  its pages nor the cut it names.
Each part is seen failing without it: the transaction (pages from different reads), the read that
pins it, and the pinned boundary, which the live one fails.

### The `trigram` index method and `code_match`
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`core/index_method/trigram/` (`mod.rs`, the method; `plan.rs`, an expression's trigram query),
registered in `core/index_method/mod.rs` and `core/ext/mod.rs`; the scalar function `code_match` in
`core/function.rs`, the SQLite dialect, the expression translator, `core/translate/schema.rs` and
`core/vdbe/execute.rs`. User docs: `docs/sql-reference/functions/code.mdx`.
Why: the forge searches the code of a repository's main branch by regular expression, as Google
Code Search and zoekt do. `fts` keeps every visible segment in memory while a query runs, because
Tantivy reads through synchronous callbacks, so an index of a repository's code would be read whole
by every search.
What: `code_match(text, pattern)` is 1 where the regular expression (the `regex` crate's syntax)
matches somewhere in `text`, 0 where it does not, NULL where either is not text. `CREATE INDEX ..
USING trigram (text)` serves it as Code Search does (Russ Cox, "Regular Expression Matching with a
Trigram Index", 2012): each text's trigrams, three bytes of its UTF-8, go into a list per trigram;
the expression becomes a query over trigrams that every text it matches satisfies, a port of
codesearch's `index/regexp.go` (BSD-3-Clause, The Go Authors) to `regex-syntax`'s HIR; the index
reads the lists the query names, runs the expression on each text they admit, and returns exactly
the rows `code_match` is 1 for. The lists are in immutable segments, as Lucene keeps its postings:
each statement that adds texts writes one when it ends, its texts numbered from 0, and each
trigram's numbers 128 to a row, each after the first as the varint of its distance from the one
before. A query seeks, in each segment, only its trigrams' rows. A removed text is a tombstone of
its identity (the segment it was added in, and its rowid), so no segment is written again. Five
key-only B-trees on a table of the method's own: segments, postings, each segment's texts, each
text's identity by rowid, and tombstones. Segment ids come from the database's IO random source,
as `fts`'s do. Writers of different statements write no entry in common: under MVCC they commit
side by side.
Not done: merging segments, so a query seeks in every segment; `ivf_crash`'s kill rounds; a cost run.
Tests: `index_method::trigram` in `tests/integration` (ten, two of them under `io_memory_yield`)
and `index_method::trigram` in `turso_core` (six). `turso_core`'s unit suite passes with it, and
the 182 of `index_method::` in `tests/integration`. Of 19 mutants of the method and its
planner, 18 fail a test; the other, leaving out a concatenation's union of prefixes when its first
side can be empty, changes no query, as such a side's prefixes always hold the empty string.
- The same rows as a plain scan: a table with the index and one without take the same 400 random
  inserts of one text and of many in a statement, rewrites, deletions, and a row a statement adds
  twice (the second replacing the first), and 18 expressions of every kind (classes,
  alternations, repetitions, anchors, `(?i)`, `(?m)`, `(?s)`, none with a trigram, none matching)
  give the same rows from both, under WAL, under MVCC, and (`io_memory_yield`) over an IO that
  finishes nothing until stepped, with a 12-page cache.
- What a query reads (`io_memory_yield`): in eight segments of 400 texts and of 3,200, a query for
  a word one text holds waited for IO 30 and 62 times, and one every text matches 117 and 888.
- Writers adding, rewriting and removing texts in concurrent transactions commit side by side.
- A row that is not text is in no list and leaves none behind, removed or given a text.
- A segment's candidates: an AND of trigrams is the texts holding all of them, an OR those holding
  any, and a query naming none every text.
- The planner gives every query of codesearch's own table (`index/regexp_test.go`), a class of
  more than 100 characters is any character, `c[ab]+c` admits `cabc`, and on 3,000 random
  expressions every text one matches, of more than 20,000, satisfies its query.

### `trigram`: segments merged in steps
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`core/index_method/trigram/merge.rs`, and the query in `core/index_method/trigram/mod.rs`.
Why: every statement that adds texts is a segment, and a query seeks in each, so an index written
a statement at a time is read in as many seeks per trigram as it has segments. the forge writes it
in small statements, as its replicated databases refuse a commit larger than one entry of the Raft
log, 4 MiB, and so a merge must be written in steps no larger either.
What: `OPTIMIZE INDEX` merges segments, in steps (`optimize_in_steps`), each writing at most a
mebibyte, as the forge's object store writes a large object a mebibyte at a time. Which segments
is Tantivy's `LogMergePolicy`, with its defaults: levels a factor of 2^0.75 apart in size, sizes
under 10,000 texts counted as 10,000, a level of eight or more merged, smallest first, and no
segment larger than 10,000,000 texts made or merged. A merge claims its segments (`claims`: a second
merge claiming one loses its commit; a claim is never read, since one exists only beside its
merge's rows, which a run finds and carries on before it chooses), copies their texts to the new segment numbered after those of
the segments before, noting in `dropped` each one removed by then, writes the merged lists a trigram
at a time, stopping within a trigram whose list is larger than a step and resuming at its next
block, makes the new segment visible and the old ones not in one step, and then removes the old
rows, the dropped texts' tombstones and its own rows. Its progress is its rows of `merges`, so a
merge another run began, or one cut short, is carried on. Until the swap a query reads the old
segments; a text removed during the merge keeps its identity in the new one, where its tombstone
hides it too. A number a dropped text left unused is passed over by a query.
Not done: `ivf_crash`'s kill rounds; a cost run.
Tests: in `index_method::trigram` in `tests/integration`, six more, under `test_helper` and
`io_memory_yield`, and one more in `turso_core`. Each was seen failing on a mutant of the merge:
15 mutants, of which the claims read was dead code, now removed, and the rest are caught.
- Merges change no answer: the random history of the entry above with `OPTIMIZE INDEX` every nine
  statements, each merge in steps of 300 bytes, so within texts, lists and trigrams, under WAL and
  MVCC.
- Writers add, rewrite and remove texts between the steps of a merge, in concurrent transactions.
- Two runs stepped by turns claim no segment twice, and both end.
- After `OPTIMIZE INDEX`, a query for a word one text holds, in 17 segments, waits for IO a third as
  often or less.
- A merge drops the texts removed before it: of 8,000 texts holding a word, all but 50 removed,
  merged, a query for it waits for IO as often as one for a word only the 50 hold (16 and 16;
  1,367 against 35 when a removed text is copied, 167 against 33 when its number stays in the
  lists).
- A merge copies texts within its step's budget too: with a budget of one byte, a merge of 400
  texts takes at least 800 steps.
- The policy: eight segments of a level merge, seven do not, the smallest level first, sizes
  within 2^0.75 are one level, levels apart in size do not mix, no merge passes the largest size.

### `trigram`: a merge of every segment, dropping every removed text
2026-11-22, on branch `commit-replicator`, in the commit that adds this entry.
`Connection::set_index_merges_whole` in `core/connection.rs`, passed to the step connection in
`core/index_method/optimize_steps.rs`; `choose_whole` and the `Lone` state in
`core/index_method/trigram/merge.rs`.
Why: the forge erases what it purges from every file (its `FORGE.md` decision 103). A text
removed from a trigram index leaves its numbers in the lists of its segment until a merge drops
it, and the merge policy may never take that segment. The trigrams of a secret can give it back.
Rebuilding the index with `REINDEX` is one transaction, larger than a replicated database's commit
may be.
What: a connection told to (`set_index_merges_whole(true)`) has `OPTIMIZE INDEX` of a trigram index
merge every segment into one, as Lucene's `forceMerge(1)`, in the same bounded steps as any merge,
as many at a time as one segment holds. A lone segment is merged on its own if any text was
removed, and left as it is if none was. The step connection the engine opens beside the
statement's takes the setting from it.
Limits: it rewrites the whole index. Other index methods choose as before.
Tests: in `index_method::trigram` (one, under `io_memory_yield`).
- Three segments, below the policy's level of eight: without the setting the removed texts' lists
  stay to be read; with it, a query for their word reads under a third of the pages it read while
  they stayed. A word removed from the lone segment then is dropped too, and the answers stay the
  same.
Each part is seen failing without it: the setting ignored, the setting not passed to the step
connection, a removed text copied into the merged segment (the merge never ends), a removed
text's number kept in the lists (36 waits of 85), and a lone segment never merged.
Merging two at a time instead of all is the same, since `OPTIMIZE INDEX` merges until nothing is
left.
Changed 2026-11-28 (owner's permission, test only): the test compared the removed word's waits with
a never-held word's, at most twice them. Both vary with the pages' layout, which the segments'
random ids shape, so it failed about one run in ten (38 and 65 of 600 for its two parts), nothing
wrong. It now compares with what the same query read before the merge: at most 20 of 84 and 15 of
67 over 600 runs, against the third it allows.

### A replicated commit's applier, refused by another's write lock, is left in no transaction
2026-11-23. `sync/engine/src/replicated_log.rs`. A follower's own transactions, a checkpoint or its index's merge,
may hold its database's write lock when a replicated entry arrives. The applier's `BEGIN IMMEDIATE` is then
refused with `Busy` before anything begins (every MVCC `Busy` is in a begin path, and a commit's auto-checkpoint
failing does not fail the commit: `core/mvcc/database/mod.rs`), so the caller may try the same frames again once
the lock is free and they apply once. A `COMMIT` that fails and leaves its transaction open is now rolled back, so
the applier's next frames begin a transaction of their own rather than fail inside that one. The forge retries
`Busy` on the same database's frames (the forge's `Machine::apply_frames`, audit A-21).
Test: `replicated_log::tests::frames_refused_by_another_s_write_lock_apply_once_when_tried_again`: with another
connection's `BEGIN IMMEDIATE` held, the apply is `Busy`, the applier is in no transaction and committed nothing;
after its `ROLLBACK` the same frames apply once.

### A replicated commit's applier writes beside other writers
2026-11-28. `sync/engine/src/replicated_log.rs`. The applier began every call's transaction `IMMEDIATE`, so a
follower's own writer, its index's merge, had to run on the applier's connection, between its calls, and
applying waited for each merge step (60 s and more seen, the forge's followers). The applier now begins
`CONCURRENT`, unless a frame changes the schema or the database header, which runs `IMMEDIATE` as every such
change does. A writer of a row the frames write refuses the call as a conflict (`WriteWriteConflict`,
`BusySnapshot`, `Conflict`, or `Busy` where another holds the write lock), nothing committed, the connection in
no transaction (it rolls back only a transaction the refusal left open), and the same frames apply once when
tried again. Frames are decoded once, up front (`DecodedFrames`), and `DecodedFrames::changes_schema` tells a
caller which calls must run alone.
Test: `replicated_log::tests::frames_apply_beside_another_writer_and_wait_for_one_of_their_rows`: a writer's open
concurrent transaction on another table leaves the apply going; one that wrote a row the frames write refuses
them whole, and they apply once it ends. `frames_refused_by_another_s_write_lock_apply_once_when_tried_again`
now takes a conflict as well as `Busy`.

### Two merges beside each other took the same segments (index method keys never conflicted)
2026-11-28. `core/mvcc/database/mod.rs`, `core/index_method/optimize_steps.rs`. MVCC's commit validation checked
index keys for write-write conflicts only where the index was `UNIQUE`. An index method's backing B-trees are not
declared so, yet hold one entry a key, so two concurrent transactions could write the same key and both commit.
The trigram merge relies on that conflict: each claim is one key two merges of a segment both write. Beside each
other, as the forge's leader ran its merge by the policy beside a purge's whole merge, both claimed and merged
the same segments, and every later `OPTIMIZE INDEX` failed `an entry to remove is missing`. A key without an
appended rowid (a backing B-tree's, or a `WITHOUT ROWID` primary key) is now checked whole, a `NULL` in it a
value like any other, by a direct lookup with no prefix key built. Owner's permission 2026-11-28, designed to
the forge's auditor (bus #1194, #1198, #1199).
Test: `index_method::trigram::two_merging_at_once_claim_no_segment_twice`, now deterministic: a `test_helper`
hook (`set_before_claiming_commit_for_test`) runs a whole second `OPTIMIZE INDEX` between a first run's claim and
its commit; the first loses the commit and goes on. It failed `an entry to remove is missing` before this change,
and does with the claims removed. Its old form, two runs stepped by turns, passed with the claims removed.

### A wait another thread completes, and a blocking wait that parks on it
2026-11-28. `core/io/completions.rs`, `core/io/mod.rs`, `core/statement.rs`, `sdk-kit/src/rsapi.rs`. A
completion that another thread finishes (`Completion::new_remote_wait`: a log replicator's backpressure, a
replicator stopped, a commit replicator's quorum, and the registry's waits on an open or a close) was waited
for by stepping the IO in a loop, which spins a core where a step has nothing to deliver. A statement now has
`wait_io`, which parks the thread until such a wait is completed, stepping the IO between parks. Every
blocking wait uses it or the same park: `Statement::run_*`, a statement's reset that commits a half-read
`RETURNING` write, `IO::wait_for_completion` and `drain_completions`, and `sdk-kit`'s blocking `step`.
Tests: `mvcc_log_replicator::a_blocking_commit_that_waits_parks_its_thread` (Linux): a commit held a second
takes under 30 CPU ticks; stepping in a loop took 100. Likewise for the reset, the completion waits and the
blocking `sdk-kit` step (see the tests named in this commit).

### A future takes its statement without waiting
2026-11-28. `bindings/rust/src/lib.rs`, `connection.rs`, `rows.rs`. A future of the binding locked its
statement's mutex in its poll, so a statement used from two places at once held an executor thread until
the other let go. It takes it without waiting, and a held one is the misuse it is.
Tests: `a_statement_used_from_two_places_at_once_is_refused_at_once_never_waited_for` and
`a_step_and_an_execute_poll_met_with_the_statement_held_return_the_misuse_at_once` (`turso` unit tests).

### An open waits, on a completion, while another open or a close of its file is under way
2026-11-28. `core/database.rs`, `core/multiprocess_tests.rs`. `Database::drop` took the registry's entry out
as the last handle dropped, before the database's files closed. A file's lock is the process's (`fcntl`), and
closing any descriptor of the file drops every lock the process holds on it: an open in that window locked
the file, and the old files' close then unlocked it, so another process could open the database while this
one had it open. The same hole opened between two opens: both found nothing registered, both opened the file,
and the one that took the other's database closed its descriptor. And an open that waited did so by handing
back a yield (`Completion::new_yield`), which is finished at once: an executor's task never pended and starved
the other tasks of its thread, and a blocking open spun a core on the registry's lock until the other end.
Now each entry carries a completion another thread finishes (`new_remote_wait`): `Opening(done)` while an
open is under way, `Ready(weak, done)` from registration until the database's files have closed, and a handle
that no longer upgrades is a database closing. The open's mark (`OpeningMark`, the last field of its state)
and the database's (`Closed`, the last field of `Database`) drop after what they cover has closed, take their
entry out if it is still theirs, and finish the completion. An open that finds either waits on it, pending in
its executor or parked in a blocking open, and looks again. `Database::open` reserves a file that exists, in
the lookup that finds nothing registered and before it opens (and locks) the file; a failed open lets go of its
storage before its mark lets another open go. Upstream has the same code. Not covered: a file that does not
exist yet is keyed only once created, so two opens that create it at once still race.
Tests (Linux, real files), each seen failing with its part removed:
`an_open_waits_for_a_closing_database_of_its_file_and_keeps_its_lock` (the entry removed at the last handle's
drop, as before), `an_async_open_waits_for_a_closing_database_pending_on_its_completion` (a yield handed
back), `an_open_waits_for_the_open_of_its_file_under_way_and_takes_its_database`,
`a_blocking_open_waits_for_the_open_of_its_file_under_way_without_opening_it`,
`an_open_reserves_its_file_before_it_opens_it`, `a_failed_open_closes_its_file_before_it_lets_another_open_go`
(the lock still held as the mark is let go), and the opening state's drop finishing its completion.

### `TursoDatabase::open` asks the registry before it opens its file
2026-11-28, owner's permission. `sdk-kit/src/rsapi.rs`, `core/database.rs`. The open of the SDK, the path
the Rust binding and the forge take, opened its file and took its lock first, and asked the registry after
(`Database::open_async`). Closing any descriptor of a file drops every lock the process holds on it, so a
database of the file closing, or this open's own file closed unused beside a database already open (a
registry hit kept the file in the open's state until the `TursoDatabase` dropped), dropped the lock of a
database in use: another process could open it. `Database::reserve_open(state, io, path, options)` is the
registry's part of an open that opens the file itself: it returns a completion to wait on while an open of
the file is under way or a database of it is closing, the database already registered (then the open takes
it and opens no file), or the go-ahead with the file reserved in `state`, which `open_async` then uses. The
SDK's `open` calls it before `io.open_file`, parks on the wait or returns it to an asynchronous caller, and
makes its IO once, not at each entry of the phase. `Database::while_closing_for_test` (`test_helper`) holds
a closing database for a test. Upstream has the same code.
Tests (Linux, real files), each seen failing with the open of the file first again:
`a_blocking_open_waits_for_a_closing_database_of_its_file`, `an_async_open_pends_on_a_closing_database_of_its_file`
(pending on the close, the file not opened, the reopened database's lock held after the old files closed) and
`a_second_open_of_a_file_takes_its_open_database_and_opens_nothing` (the first's lock held after the second
is dropped).

### io_uring runs completion callbacks without the ring's lock
2026-11-28. `core/io/io_uring.rs`. `drain_cq` ran every completion's callback while holding the ring
state's mutex, so a callback that submits more IO, which takes that mutex, waited on itself forever. The
CQEs are taken under the lock and their callbacks run once it is released; a writev's partial completion is
still resubmitted under the lock, and its progress wake and its final outcome reported after it, the wake
through a handle of the completion taken under the lock: once a write is resubmitted another thread may
reap its entry and finish the completion as soon as the lock is released (audit A-482). Upstream has the
same code.
Test: `io::io_uring::tests::a_callback_may_submit_io`: without the change the callback's write never runs.
The progress wake outside the lock is not tested: a file never returns the short write that resubmits.

### A statement that ends owing nothing costs less
2026-11-28. `core/vdbe/mod.rs`, `core/vdbe/execute.rs`. `Program::abort`, which every reset runs, returns
at once for a statement that ran to `Done` owing nothing: no operation, commit, `VACUUM`, subjournal or
fresh MVCC transaction under way and its cleanup decision cleared, unless another database may hold a
transaction left open in autocommit. `OpenWrite` takes the opcode's pager and the statement's cached MVCC
store, as `OpenRead` does; `Transaction` borrows the connection instead of cloning its `Arc`; and
`ProgramState::reset` resets a field only when it holds something. Upstream has none of these.
Instructions per row (a WAL database in memory, 200,000 rows in transactions of 100, a statement a row,
user instructions counted by `perf` on one core, three runs each agreeing to the instruction): key-order
insert 11,598 to 11,242 (-3.1%), shuffled insert 32,316 to 31,960 (-1.1%), lookup 8,931 to 8,739
(-2.1%), update 22,847 to 22,491 (-1.6%), delete 21,803 to 21,447 (-1.6%).
Test: `statement_lifecycle::a_done_statement_s_reset_ends_a_transaction_left_on_another_database` (fails when the
early return ignores the other databases). The early return's conditions on a state a `Done` statement
never holds are guards no test reaches.

### A shared page cache and a cache pool

Readers of a database that was given a cache pool (`Database::use_cache_pool`) read pages from one
immutable, versioned cache that all its connections share (Tier 1), and a writer's private pages (Tier 2)
are counted in the same pool, so memory flows between databases by floors and caps. Without a pool
nothing changes for readers or writers. The pool is a tree (pool, organization, database); a
writer's pages are charged to it through a ledger on the connection's page cache; `PRAGMA cache_size`
changes nothing for a pooled database. `PoolConfig::spill_high_water` counts PRIVATE bytes (writers' pages
and spill buffers), not the pool's total use: a warm pool of cached pages makes a writer borrow, not spill.

What this changes for EVERY WAL database, pooled or not: the in-process WAL finds a page's frame
through a lock-free `FrameIndex` instead of the old frame cache; the `Page` API is split (`get_contents`
reads through `&`, `get_contents_mut` writes through `&mut`); a failed checkpoint that wrote to the
database file tells the cache (a no-op without one); `checksum_buffer` copies a shared buffer instead
of writing into it. Refused with a pool: MVCC mode, a WAL other processes share, a second call.
Modules: `core/storage/cache_pool.rs`, `shared_page_cache.rs`, `frame_index.rs`; tests in
`tests/integration/storage/shared_cache.rs`. Audited piece by piece (the auditor's A-559 to A-616); the
design is in `autonomy-design/shared-page-cache.md` of the scm-explore notes. Open: the scratch buffer a
cache miss reads into is not wiped before reuse (matters for encrypted databases only).

### Two blobs of an index key compare without decoding them
2026-11-30, in the commit that adds this entry.
`core/types.rs` (`ValueIterator::peek_blob`), `core/mvcc/database/mod.rs` (`SortableIndexKey::compare_columns`).
Why: the forge's keys are blobs: every object id, every segment id of the `trigram` index. The
comparison of the MVCC skiplist's keys had fast paths for integers and for texts under a text
collation and none for a blob, so each comparison of a blob column decoded both values and went
through the collation: in a single catch-up of 600 texts, 61% of the CPU was comparing index keys,
and the general path's own lines (`ValueRef::cmp`, `read_value_serial_type`, `compare_payload_generic`,
`cmp_in_column`) 15.6% of it.
What: two blobs, under a `CollationSeq::Text` collation (a collation orders texts only; SQLite compares
blobs by their bytes), compare by their bytes, in both sort orders. A blob against another kind, a
custom type's order and a corrupt record take the general path as before.
Tests: `mvcc::database::tests::blob_keys_compare_without_the_general_path` counts a thread's
general-path column comparisons (a test build's counter) over blob keys of every length class, both
orders, BINARY and NOCASE, and the answers against `compare_immutable`; it fails (154 comparisons on
the general path) with the new path left out. `index_key_order_matches_compare_immutable` has blobs of
one and two serial-type bytes, empty, a prefix of another, and above a text's bytes.

### A statement's metrics count what its index method's cursors examine
2026-11-30, in the commit that adds this entry.
`core/index_method/mod.rs` (`IndexMethodContext::with_work_counters`), `core/index_method/backing_store.rs`,
`core/index_method/optimize_steps.rs`, `core/vdbe/execute.rs`, `core/vdbe/metrics.rs` (`CursorWorkRef::add`).
Why: `Statement::metrics().cursor_work` (entries and rows examined, seeks, visibility checks; a
debug build's counters) counted the cursors the statement opened itself. An index method's cursors
are made through its context and counted nothing; an `OPTIMIZE INDEX` runs its steps as statements of a
connection beside the statement's, and counted nothing of them. A merge that walked millions of
deleted rows showed none.
What: the context carries the statement's counters, the backing store's cursors count into them, and
an `OPTIMIZE INDEX` adds each step's counts to the statement's. Release builds count nothing, as before.
Tests: `a_statement_counts_what_its_index_method_cursors_examine` (zero before).

### `trigram`: reads bounded to their segment, a cleanup that resumes, sources dropped from a merge, and a minimum level of the merge policy
2026-11-30, in the commit that adds this entry.
`core/index_method/trigram/mod.rs`, `merge.rs`; `core/mvcc/cursor.rs`, `core/mvcc/database/mod.rs`
(`seek_index`), `core/storage/btree.rs` (`CursorTrait::set_prefix_bound`).
Why: the forge's code search, in its attribution probe, ran one merge thread at 100% of a core for
over two seconds of a hundred landings: 42% of a leader's landing CPU, and a third merge of ten-text
segments that did not end in two minutes, and took 0.3 s with a checkpoint between. A merge deletes
every row of the segments it consumes; until a checkpoint takes them out they are in the B-tree,
shadowed by tombstones in the skiplist, and a seek that lands in them walks them one by one (the
cursor's own `FIXME` in `_advance_btree_forward`). Three paths reached them (the auditor's A-651):
an `eq_only` seek on an index key, which `CheckRow` advanced past every shadowed row after it,
though only a row that shares the key's columns can match; a read that starts in one segment and
ends in the next one's rows, however many deleted ones lie there, in the B-tree and in the skiplist;
and a cleanup that began again at its first row each step of a mebibyte and walked every row the
steps before it removed. And the policy: Tantivy's, which counts a segment of fewer than 10,000
texts as of 10,000, so ten-text segments (a landing's) are one level, rewritten whole each time seven
more arrive: 7.5 texts rewritten per text taken in at 100 segments, 71 at 1,000, 84 at 10,000.
What: (1) an index cursor takes an optional prefix bound (`set_prefix_bound`): a forward scan ends after
the last entry whose first columns are the bound's, in the B-tree (`CheckRow` and `_advance_btree_forward`)
and in the skiplist (`seek_index`'s range ends at it, as an eq-only seek's does); a B-tree cursor
reads on, and a reader checks its rows. The trigram `Reader` sets it to the segment, merge or origin
it reads (`Reader::within`); the writes of a step (`Writes::drain`) clear it, and an eq-only seek
ignores it, as `seek_index` does: a bound set for a read must not hide the row a point lookup is for
(the auditor's A-659: a policy merge of checkpointed segments ended `Corrupt`, "an entry to remove is
missing", the sources coming in descending id order). (2) An `eq_only` seek on an index key goes one
row at a time past a shadowed one and ends at the first row that does not share its columns
(A-660: the advance that skips shadowed rows walked every dead row after the key). (3) The cleanup's
progress row records the part, the source and the last entry removed (`Resume`), and each step goes
on after it; a cleanup begun by an earlier build (phase 3, an empty place) is read and deleted as it
was (A-661). (4) A merge's postings step marks a source
exhausted when its look for a trigram finds none of its entries at or after it, and looks in it no
more. (5) `CREATE INDEX .. USING trigram (text) WITH (min_layer = N)`, N from 1 to 10,000,000 (default
10,000, as before): a segment of fewer than N texts is of N to the policy; refused otherwise. The
forge sets 100: 1.6, 2.5 and 4.3 texts rewritten per text at 100, 1,000 and 10,000 landings.
Tests (all in `tests/integration/index_method/trigram.rs` but the policy's), each seen failing without
its part: `a_merge_and_a_query_examine_no_dead_segment` (twelve dead segments, the rows checkpointed into
the B-tree and then deleted by a merge: a query examined 10,368 entries beside two and 30,951 beside
four, a merge 692,103 and 2,064,518; now 60 and 92, 4,249 and 4,476, whatever the dead segments);
`a_cleanup_in_small_steps_does_not_walk_what_the_steps_before_it_removed` (a merge of three
2,000-list segments in steps of 4,000 bytes examined 168,000 entries, 38,000 with the cursor, against
28,700 in big steps); `a_merge_looks_no_more_in_a_source_that_has_nothing_after_the_trigram` (10,938
seeks, 7,466);
`a_merge_by_the_policy_of_checkpointed_segments_ends_and_answers_as_before` (three rounds of nine
checkpointed segments merged by the policy, the answers those of a plain scan: `Corrupt` without A-659's
two parts); `an_eq_only_index_seek_does_not_walk_the_shadowed_rows_after_its_key` (a unique index's
inserts over checkpointed, deleted rows: 22,800 entries for 150 and 361,201 for 600, now 449 and 1,799);
`an_index_takes_one_column_and_the_option_min_layer_only` and
`the_smallest_level_is_kept_by_the_index_across_a_reopen` (the option's range, and a policy that
holds after the database is closed and opened); and in `turso_core`
`a_minimum_level_that_fits_the_segments_bounds_the_rewriting` (71.2 and 2.5 texts rewritten per text
at 1,000 segments of ten, with the level of 10,000 and of 100) and
`a_cleanups_progress_round_trips_and_an_older_one_is_read_as_the_start`. The tests that read the
counters are for debug builds (the counters count nothing in a release build). The whole `index_method::trigram`
module of `tests/integration` passes (16, the two random-history merge tests over a minute each in a
debug build).
Not done: the other index methods take no bound (`fts`, `ivf_rq`, `path_trie` read as before); a
checkpoint of single trees after a merge (a checkpoint is the database's, and the log replicator's
cut applies to all of it).

### `fts_ceiling` and the `length_scale` index option
2026-12-05. `core/index_method/fts/mod.rs` (`FtsCursor::query_ceiling`, `Lengthened`), with the
function's name in `core/function.rs`, `core/functions/builtin.rs`, `core/util.rs`,
`core/translate/expr/translator.rs` and `core/vdbe/execute.rs`. For the store's fused recall
(`cognition/next/rank`), which weighs the keyword search by how much of the question its best hit
holds and measured better with other BM25 constants than tantivy's.
- **`fts_ceiling(cols, ?query)`**, query pattern 9 (the inspection pattern moves to 10):
  `SELECT fts_ceiling(text, ?1) AS ceiling FROM t ORDER BY ceiling DESC LIMIT 1` gives one row,
  the most any document could score for the query: the sum over its term clauses of the term's
  BM25 weight (`Bm25Weight::max_score`), which a document reaches as the term's frequency in it
  grows, times the weight of the term's field. The weights are built from the same statistics
  `fts_score` uses, the index's `length_scale` included, so every score is at or under it. A term
  no document holds counts at the weight of a term in no document (the question asked for it and
  no hit can hold it); an excluded clause (`-term`) counts nothing; an empty index gives 0. A hit's score divided by it is the share of the query the hit holds. Before it the
  store asked one top-1 search per question word: 2 to 9 ms a question against 0.2 to 0.8 ms.
- **`WITH (length_scale = c)`**, a number from 0.01 to 100, default 1 (tantivy's scoring,
  unchanged). tantivy fixes BM25's k1 at 1.2 and b at 0.75 as private constants and normalizes a
  term's frequency by `k1 * (1 - b + b * length / average)`. Every weight the index builds takes
  its statistics through `Lengthened`, which multiplies the average document length by `c`: the
  constant part stays 0.3 and the length part is divided by `c`, which is the scoring of
  k1 = 0.3 + 0.9 / c and b = (0.9 / c) / k1. At 3 that is k1 0.6 and b 0.5. Measured in
  `cognition/next/bench/examples/recall_lab` (exact legs, fused nDCG@10 on SciFact, NFCorpus,
  FiQA, TREC-COVID, LoCoMo turns): 0.843 / 0.379 / 0.355 / 0.808 / 0.531 at tantivy's constants,
  0.840 / 0.380 / 0.371 / 0.830 / 0.560 at 0.6 and 0.5, 0.843 / 0.381 / 0.375 / 0.833 / 0.558 at
  Lucene's 0.9 and 0.4, which no scale reaches.
Tests (`tests/integration/index_method/fts_filtered.rs`):
`the_ceiling_is_the_sum_of_the_terms_weights_and_bounds_every_score`,
`length_scale_divides_the_length_part_of_the_normalization` (scores against the formula at 1 and
at 3, and an out-of-range scale refused).

### `fts`: a sum of terms is searched exactly, and equal scores are cut by rowid
2026-12-06. `core/index_method/fts/sum.rs` (new) and `core/index_method/fts/mod.rs`
(`FtsCursor::query_filtered`, the ordered arm of `query_start`, `term_query`, `sum_of`,
`ScoredHit`). For the store's recall, which rests on the first hits of a keyword search and found
them different between two builds of one brain.

Three things were wrong, measured on 590,118 rows and 3,120 questions, first 20 hits, the index at
`length_scale = 3`, two builds of the same rows compared row for row:
- **Equal scores came in index order.** tantivy's `TopDocs` and the filtered search's own heap cut
  a tie by `(segment, document)`, and a segment's place is the order of a random id. 1,592
  questions gave different lists on the two builds.
- **The pruned search left out hits that belong in the answer.** tantivy stores one
  `(fieldnorm_id, term_freq)` pair a block of postings, the document of the block that scores
  highest under the segment's own average length when it is written
  (`postings/serializer.rs`, `write_block`), and Block-Max WAND skips a block by that pair's score
  under the query's weight. A query that scores under another average, which `length_scale` and a
  filter's admitted set both give it, can score another document of the block higher, so the pair
  is no bound. Against every match scored, 43 questions lost a row that stands in the first 20
  (the best of them 7th, its score 7.9% above the cut); with the scale taken out at query time,
  none.
- **One document's score differed in its last bits.** The pruning scorers add a document's term
  scores in the order they meet them. Between the two builds 1,055 scores differed by 1 to 4 ulps,
  which reorders near ties.

What changed:
- **`sum.rs`** searches any query that is a sum of terms: a parsed query of plain terms
  (`sum_of`: one term, or `should` terms of which one must match), and every JSON term query
  (`must`, `should`, and a `phrase` that admits without scoring). A document's score is the f32
  sum of its terms' scores in the order the query wrote them, so it is the same whichever search
  finds it. The search is MaxScore over tantivy's public `BlockSegmentPostings`, with bounds that
  hold under any statistics: a term's is its weight, and a block's is worked out from its stored
  pair. With `M` the pair's factor under the segment's average, `K = 1/M - 1`, `a` the constant
  part of a factor's length term and `c` the query's average over the segment's, no document of
  the block scores a factor above `1 / (1 + K/c)` where `c >= 1`, or above `M` (`K <= a`) or
  `1 / (1 + K/c + a(1 - 1/c))` where `c < 1`. Bounds are summed in f64 and raised by a part in
  ten thousand against f32 rounding, and a document is passed over only where its bound is
  strictly below the lowest kept score. Nothing stored changes, so no index is built again.
- It serves the unfiltered ordered search with and without a LIMIT, the search among the rows of
  a `rowid_among` blob (driven by the named documents where they are few), and the search under a
  JSON filter. `rescore_in_clause_order`, the slack band beside the heap and `disjunct_weights`
  are gone.
- **Any other query** (a boost, a parsed phrase, a required or excluded clause, a nested one)
  keeps tantivy's scorers. Its pruning is used only where the query scores under the index's own
  statistics (`length_scale` of 1 and no filter); otherwise every match is scored.
- **`ScoredHit`** orders by score, then the tie key, then the rowid ascending; a segment's or a
  document's place orders nothing. `TieKeys::Rowid` holds no column.

Measured after, same brains: the pruned search equals every match scored on all 3,120 questions,
ids and score bits, on both builds, and the two builds give identical lists. Time of the keyword
search a question, median by family: 0.8 to 5.5 ms, against 0.8 to 3.4 ms for tantivy's pruning
(which lost rows) and 1.2 to 19.2 ms for tantivy scoring every match. The engine with no LIMIT is
slower than tantivy's union (1.6 to 48 ms): it walks its lists a document at a time.

Tests (`tests/integration/index_method/`):
`fts_filtered::a_filtered_sum_of_terms_equals_the_oracle_at_every_limit_under_any_length_scale`
(tantivy's own `Bm25Weight` as the oracle, scale 0.5, 1 and 3, random filters, required terms,
five segments with erased documents, limits 1 to all: ids and score bits),
`fts_filtered::an_unfiltered_sum_cut_at_a_limit_is_the_head_of_the_sum_uncut` (the same scales;
the oracle while nothing was deleted; blobs naming a third, all but a third and a few),
`fts_filtered::a_sum_over_two_columns_cut_at_a_limit_is_the_head_of_the_sum_uncut`,
`fts_filtered::equal_scores_and_equal_tie_keys_come_in_rowid_order_however_they_were_written`,
`fts::hits_with_equal_scores_come_in_rowid_order_however_they_were_written`. The suite's earlier
oracle tests of the filtered search pass unchanged.

### The page cache gives up its oldest unreferenced page, not its newest
2026-12-06. `core/storage/page_cache.rs` (`PageCache::_insert`). For the store, where a connection
that had read its `places` (two ordered scans and a count) answered the questions that read many
rows about twice as slow for the rest of its life.

The cache is a clock: a ring, a hand that sweeps it following `next`, and a page given up when the
hand finds it unreferenced. A new page was inserted **after** the hand, which in the sweep's
direction is right in front of it. So once the cache was full, the page the hand examined next
was the one read a moment ago: it was given up at the next miss unless it had been asked for
again in between, and the pages that were in the cache before it filled were never reached. A full
cache held its old pages for good and each new page for one or two more reads.

Measured with counters in the cache (taken out again) on a 400 MB database of 16 KiB pages, 600
questions that verify phrases against rows, the default cache of 2,000 pages:

| | misses | evictions | of them, a page read at most two reads earlier | time a question, median |
|---|---|---|---|---|
| nothing scanned first | 15,057 | 11,161 | 8,432 | 4.3 ms |
| two tables scanned first (1,894 pages) | 196,429 | 194,427 | 191,837 | 5.3 ms, 7.1 ms over the first quarter |
| nothing scanned, a cache of 200 pages | 376,498 | 374,402 | 370,632 | 6.4 ms |

A new page is now inserted just **behind** the hand, the place the sweep reaches last, so the hand
meets pages in the order they came in and a referenced page still gets its further rounds. The
same three runs after: 8,522, 8,508 and 23,835 misses; 4.2, 4.2 and 4.2 ms; no page given up that
was read fewer than three reads earlier.

Tests (`core/storage/page_cache.rs`): `a_page_read_into_a_full_cache_outlives_the_pages_before_it`
(a full cache of unreferenced pages, then twice its capacity read: after every read the newest
pages are the ones held). `clock_second_chance_decrements_tail_then_evicts_next` and
`test_sieve_second_chance_preserves_marked_page` asserted that the newest unreferenced page was
the one given up; they now assert the oldest.

## Taken upstream

### Lost wakeup in `Completion::set_waker`
Ours 2026-10-28 to 2026-10-30 (`c07ac5ffc`, `c2e1ee261`, `0829e6128`, `9046b8b59`); upstream took the
first part on 2026-11-15 as `1262f752b` ("register a completion's waker before testing whether it
finished"). The merge of 2026-11-28 took upstream's `core/io/completions.rs`. Our three further tests,
which cover what the first part leaves (a waker registering again from its wake, two tasks waiting on
one completion, wakers let go when it wakes), are kept in that file and pass on upstream's code:
`io::completions::tests::a_waker_registering_again_from_its_wake_does_not_deadlock`,
`..::two_tasks_waiting_on_one_completion_are_each_woken_once_when_it_finishes` and
`..::a_completion_lets_its_wakers_go_when_it_wakes`, beside upstream's
`shuttle_set_waker_racing_complete_always_wakes`.

### An index method's LIMIT applied before an aggregate or DISTINCT
Ours 2026-10-28 `e6fd95447`; upstream took it the same day as `ad8e4895f`, the same patch.
`index_method::fts::tests::fts_limit_applies_after_aggregates_and_distinct` came with it.

### A COMMIT or ROLLBACK ended on its instruction's re-entry lets its transaction go
Ours 2026-11-28; upstream fixed it on 2026-12-08 as `bdd6062af` ("finish a COMMIT that waits for IO like
one that does not"), through one method of the connection, `Connection::finish_transaction`, which the
rollbacks use too. The merge of 2026-12-24 took upstream's and dropped our `transaction_ended`. Our
test, `functions::test_cdc::a_commit_that_waits_lets_its_cdc_transaction_id_go` (`io_memory_yield`), is
kept: a COMMIT's re-entry after a yield kept the CDC transaction id, so the next transaction's changes
were captured under the last one's.

### A value an index method provides failed the collation lookup
Ours 2026-10-28 `917f0acbd`; upstream took it the same day as `c6f1cafdd`, the same patch.
`index_method::fts::tests::fts_score_from_the_index_has_no_column_collation` came with it.

## Considered and not taken

### A top-level `prepare_internal` write, and the cache clear that drops it
2026-12-04, from the audit of the merge of upstream `ae5a785a0`. Both are upstream's as they are.
`Connection::prepare_internal` prepares a nested statement (`StatementOrigin::InternalHelper`):
it begins and commits no transaction, because the statement it runs inside does. Run at top
level, as upstream's `table_overlay` test does to insert its stored row, a write stays in dirty
cached pages and reaches no log. `Pager::clear_page_cache(false)` clears the dirty mark of every
dirty page before it clears the cache, so a read that drops the whole cache drops that write
without a word. The fork met it when a committer's first commit made its own next read drop its
cache: the test's stored row was gone. The committer no longer does that
(`WalCoordination::frames_committed`), and the two are left: making the clear refuse dirty pages
panics upstream's own test, and the store prepares no internal statement.

### Parking a commit that waits on a commit dependency
Instead of returning an explicit yield, park the waiting commit on a completion that the
transaction resolving its last dependency completes. On a multi-threaded host this cut user CPU
36% in our workload. It breaks hosts that run every connection cooperatively on one thread: the
writer being waited on can only run once the host regains control, which an explicit yield gives
it and a parked wait does not. Upstream pins this down in
`connect_async_yields_instead_of_spinning_on_preparing_commit_dependency`, which hangs with the
change.

### `PRAGMA wal_autocheckpoint` intercept
Our 0.8.3 copy intercepted `wal_autocheckpoint` to turn the WAL auto-checkpoint off per
connection. Upstream `main` implements the pragma.

### SQLite's auto-checkpoint trigger
Under WAL a commit runs the passive auto-checkpoint once more than the threshold (1,000 frames) is
not yet backfilled (`WalFile::should_checkpoint`); SQLite runs it after every commit once the WAL
holds the threshold. A reader on an older snapshot stops a passive checkpoint short of the WAL's
end, and the WAL restarts only after a whole backfill, so beside overlapping readers Turso's WAL
grows without bound. `fork/repro`'s `wal_growth` (one writer inserting a 200-byte row a
transaction, readers counting the table, 6 s, synchronous NORMAL) restarted the WAL 0-4 times and
grew it to 74,693-253,953 frames (0.3-1.0 GB); with SQLite's trigger the same build restarted it
9-26 times and held it to 1,068-1,102 frames. The trigger costs the writer a checkpoint and its two
fsyncs after nearly every commit while readers hold the WAL: 23,842 commits against 74,601 beside
one reader, 9,051 against 219,790 beside four. Not taken. Four writers and no reader starve both
engines: neither restarted in most 6 s runs, and SQLite 3.51.2 reached 341,741-576,519 frames.
