# MVCC Recovery and Checkpoint Semantics

This document describes the MVCC recovery and checkpoint behavior as implemented in
`core/mvcc/database/mod.rs` and `core/mvcc/database/checkpoint.rs`.

The checkpoint model is stop-the-world (blocking checkpoint lock).

## Durable Artifacts

Startup decisions use five durable artifacts:
- Main database file (`.db`)
- WAL file (`.db-wal`)
- MVCC logical log (`.db-log`)
- MVCC metadata table row: `__turso_internal_mvcc_meta(k='persistent_tx_ts_max')`
- MVCC metadata table row: `__turso_internal_mvcc_meta(k='logged_roots')`, once a passive
  checkpoint has given a table or index its root page

The logical-log header (56 bytes) contains format metadata and a CRC chain seed:
magic, version, flags, hdr_len, salt (u64), reserved, hdr_crc32c.
The salt is regenerated on each log truncation; frame CRCs are chained
(`crc32c_append(prev_frame_crc, data)`) with the initial seed derived from the salt.

`persistent_tx_ts_max` in `__turso_internal_mvcc_meta`is the durable replay boundary, stored inside the main database file/WAL.
Recovery replays logical-log frames only when `commit_ts > persistent_tx_ts_max`.

## How the Log Names a B-tree

A log entry names its table or index by a negative `i32`: the negative of its root page once a
checkpoint has published one, before that the id it was made with (`sqlite_schema.rootpage` says
the same). The two ranges never meet:

| Numbers | What they name |
|---|---|
| `-1` | `sqlite_schema` |
| `-(2^30 - 1) ..= -2` | the root page with that number (`MAX_ROOT_PAGE` is 2^30 - 1) |
| `i32::MIN ..= -2^30` | a table or index by its id (`FIRST_TABLE_ID` is -2^30, counted down) |

A root page past the one end and an id past the other are errors. After a reopen the ids go on
below the lowest one in the log or in `logged_roots`.

A passive checkpoint runs beside commits. One with a timestamp above its snapshot logs the id of a
table that the checkpoint is giving a root page, and its frame is replayed; the `sqlite_schema` row
that says whose id it is, is not, as the snapshot covers it. So the checkpoint writes `logged_roots`
in the pager transaction that makes the B-trees: a blob of the replay boundary it writes (`u64`),
then the id (`i32`) and root page (`u32`) of each B-tree, little-endian. Recovery puts the negative
of the root page in the place of each of those ids before it replays a frame. The pairs count only
for the replay boundary they were written with. A later checkpoint carries over those that a commit
above its own snapshot can have logged, without those of the B-trees it destroys, and drops the
rest; VACUUM copies none. The publication takes its timestamp from the clock, under the lock that
commits take theirs under, so a commit above it logs the root page.

An id that is in no row of `sqlite_schema`, in the file or the log, and not in `logged_roots` is
`Corrupt`.

Versions before counted the ids down from -2, among the negatives of the root pages. A log of theirs
is read by the `sqlite_schema` rows in it: an id one of them says is moved down by 2^30. The log is
`Corrupt` where it does not say which table is meant: such an id is also a root page of the file, so
the next commit to the table with that page would be logged by the same number, or such a row takes
the place of the row of a table with a root page and nothing in the frame says that table was
dropped.

## Bootstrap Order

`MvStore::bootstrap()` runs in this order:
1. `maybe_complete_interrupted_checkpoint()`
2. `reparse_schema()`
3. Ensure metadata table exists (or fail closed in invalid states)
4. Build in-memory table-id/root-page mapping from schema
5. `maybe_recover_logical_log()`
6. Promote bootstrap connection to regular MVCC connection

Any committed WAL state is reconciled before logical-log replay.
The replay boundary comes from the metadata row.

## Startup Case Classification

Recovery classifies startup state using two checks:
- Does the WAL have committed frames? (`wal.get_max_frame_in_wal() > 0`)
- What does `try_read_header()` return? (`Valid`, `Invalid`, or `NoLog`)

| Case | Startup artifacts | Recovery behavior |
|---|---|---|
| 1 | WAL has committed frames + log header valid | Complete interrupted checkpoint: backfill WAL into DB, sync DB, truncate WAL. Then run logical-log recovery with metadata cutoff. |
| 2 | WAL has committed frames + log header missing (`NoLog`) | Complete interrupted checkpoint (as case 1), then write a fresh log header. A TRUNCATE checkpoint leaves this state when killed between steps 8 and 10; the log is only cleared once the WAL holds every frame it had. Passive checkpoints leave it as their steady state. |
| 3 | WAL has committed frames + log header invalid/torn | Fail closed with `Corrupt`. |
| 4 | WAL has no committed frames | Truncate/discard WAL tail bytes and continue logical-log recovery. |
| 5 | No WAL + log header invalid/torn | Fail closed with `Corrupt`. |
| 6 | No WAL + valid header, no frames (size <= `LOG_HDR_SIZE`) | No replay needed; timestamp state comes from metadata row. |
| 7 | No WAL + empty log (0 bytes / `NoLog`) | Timestamp state loaded from metadata row if present; no replay. |

A read-only open cannot write, so it handles cases 1 and 2 without completing the
checkpoint: it leaves the WAL in place, reads the pages and the metadata row through
it, and replays the logical-log frames above that boundary in memory only. This is
the state a read-write open reaches after completing the checkpoint. Cases 3 and 5
fail closed as in a read-write open.

Notes:
- After checkpoint, the log is truncated to 0 bytes. On restart this is case 7.
- Torn tail in log body is treated as EOF (prefix frames remain valid).
- First invalid frame during forward scan terminates the scan (prefix preserved), matching SQLite WAL availability semantics.
- Missing or corrupt metadata row is treated as corruption when the metadata table is expected to exist.

## Checkpoint Sequence (Blocking Model)

1. Acquire blocking checkpoint lock.
2. Begin pager transaction.
3. Write committed MVCC table/index versions into pager.
4. Upsert metadata row `persistent_tx_ts_max` in the same pager transaction (a passive checkpoint
   also `logged_roots`).
5. Commit pager transaction. WAL now contains committed frames for both data and the metadata row. In-memory `durable_txid_max` advances on this transition.
6. Checkpoint WAL (backfill WAL frames into DB file).
7. Fsync DB file (unless `SyncMode::Off`).
8. Truncate logical log to 0 (salt regenerated in memory; header written with next frame).
9. Truncate WAL.
10. Finalize: GC checkpointed versions, release lock.

WAL truncation is last. Until the DB file is durable, the WAL remains the
authoritative recovery source.

The logical log needs no fsync after step 8. If a crash loses the truncation,
the old frames come back, but their `commit_ts` is at or below
`persistent_tx_ts_max`, so recovery skips them (invariant 5).

A switch from MVCC to WAL mode (`PRAGMA journal_mode = 'wal'`) is different. It
fsyncs the logical log after the checkpoint, before it writes the WAL-mode
header, because a database in WAL mode does not open while its logical log has
frames.

## Correctness Invariants

1. Startup reaches one consistent state or fails closed; no best-effort ambiguity.
2. Committed WAL state is never ignored.
3. Invalid logical-log tail frames are never replayed.
4. Torn or invalid-tail bytes are never interpreted as committed operations.
5. Replay applies only frames with `commit_ts > persistent_tx_ts_max`.
6. `persistent_tx_ts_max` is advanced atomically with pager commit during checkpoint.
7. Same-process checkpoint retries resume from the pager-committed boundary even if later checkpoint phases fail.
8. Logical clock is reseeded to `max(persistent_tx_ts_max, max_replayed_log_commit_ts) + 1`.
9. After interrupted-checkpoint reconciliation, WAL is truncated.

## SyncMode::Off

`SyncMode::Off` skips fsync calls. This weakens durability but does not change
logical ordering or fail-closed validation behavior.

## Test Coverage

Key tests in `tests/integration/mvcc/`:
- `test_bootstrap_completes_interrupted_checkpoint_with_committed_wal`
- `test_bootstrap_rejects_committed_wal_without_log_file`
- `test_bootstrap_rejects_torn_log_header_with_committed_wal`
- `test_bootstrap_handles_committed_wal_when_log_truncated`
- `test_bootstrap_ignores_wal_frames_without_commit_marker`
- `test_bootstrap_rejects_corrupt_log_header_without_wal`
- `test_read_only_open_reads_wal_left_by_passive_checkpoint`
- `test_read_only_open_after_interrupted_checkpoint_reads_wal_in_place`
- `test_read_only_open_rejects_torn_log_header_with_committed_wal`
- `test_empty_log_recovery_loads_checkpoint_watermark`
- `test_meta_checkpoint_case_10_metadata_upsert_is_atomic_with_pager_commit`
- `test_meta_checkpoint_case_11_auto_checkpoint_failure_after_commit_remains_recoverable`

Logical-log corruption and torn-tail tests are in `core/mvcc/persistent_storage/logical_log.rs`.
