//! # Turso bindings for Rust
//!
//! Turso is an in-process SQL database engine, compatible with SQLite.
//!
//! ## Getting Started
//!
//! To get started, you first need to create a [`Database`] object and then open a [`Connection`] to it, which you use to query:
//!
//! ```rust,no_run
//! # async fn run() {
//! use turso::Builder;
//!
//! let db = Builder::new_local(":memory:").build().await.unwrap();
//! let conn = db.connect().unwrap();
//! conn.execute("CREATE TABLE IF NOT EXISTS users (email TEXT)", ()).await.unwrap();
//! conn.execute("INSERT INTO users (email) VALUES ('alice@example.org')", ()).await.unwrap();
//! # }
//! ```
//!
//! You can also prepare statements with the [`Connection`] object and then execute the [`Statement`] objects:
//!
//! ```rust,no_run
//! # async fn run() {
//! # use turso::Builder;
//! # let db = Builder::new_local(":memory:").build().await.unwrap();
//! # let conn = db.connect().unwrap();
//! let mut stmt = conn.prepare("SELECT * FROM users WHERE email = ?1").await.unwrap();
//! let mut rows = stmt.query(["foo@example.com"]).await.unwrap();
//! let row = rows.next().await.unwrap().unwrap();
//! let value = row.get_value(0).unwrap();
//! println!("Row: {:?}", value);
//! # }
//! ```

#[cfg(all(feature = "mimalloc", not(target_family = "wasm"), not(miri)))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

pub mod batch;
pub mod connection;
pub mod params;
mod rows;
pub mod transaction;
pub mod value;

#[cfg(feature = "sync")]
pub mod sync;

pub use batch::{BatchResult, BatchStatement, IntoBatchStatement};
pub use connection::Connection;
use turso_sdk_kit::rsapi::TursoError;
pub use turso_sdk_kit::IoBackend;
pub use value::Value;

pub use params::params_from_iter;
pub use params::IntoParams;

use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Poll;

// Re-exports rows
pub use crate::rows::{Row, Rows};

// Re-export turso_core
pub use turso_core as core;

/// Assert that a type implements both Send and Sync at compile time.
/// Usage: assert_send_sync!(MyType);
/// Usage: assert_send_sync!(Type1, Type2, Type3);
macro_rules! assert_send_sync {
    ($($t:ty),+ $(,)?) => {
        #[cfg(test)]
        $(const _: () = {
            const fn _assert_send<T: ?Sized + Send>() {}
            const fn _assert_sync<T: ?Sized + Sync>() {}
            _assert_send::<$t>();
            _assert_sync::<$t>();
        };)+
    };
}

pub(crate) use assert_send_sync;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("SQL conversion failure: `{0}`")]
    ToSqlConversionFailure(BoxError),
    #[error("Query returned no rows")]
    QueryReturnedNoRows,
    #[error("Conversion failure: `{0}`")]
    ConversionFailure(String),
    #[error("{0}")]
    Busy(String),
    #[error("{0}")]
    BusySnapshot(String),
    #[error("{0}")]
    Interrupt(String),
    #[error("{0}")]
    Error(String),
    #[error("{0}")]
    Misuse(String),
    #[error("{0}")]
    Constraint(String),
    #[error("{0}")]
    Readonly(String),
    #[error("{0}")]
    DatabaseFull(String),
    #[error("{0}")]
    NotAdb(String),
    #[error("{0}")]
    Corrupt(String),
    /// A string, blob or commit larger than a limit allows: SQLite's
    /// `SQLITE_TOOBIG`, as for a commit whose frame is larger than the
    /// database's log replicator takes.
    #[error("{0}")]
    TooBig(String),
    #[error("I/O error ({1}): {0}")]
    IoError(std::io::ErrorKind, &'static str),
    /// A value has the wrong type for the operation (SQLITE_MISMATCH), for
    /// example a non-integer value written to an INTEGER PRIMARY KEY column.
    #[error("{0}")]
    Mismatch(String),
    /// A statement of a [`batch`](crate::Connection::batch) failed.
    /// Carries the zero-based index of the failing statement within the
    /// batch, the underlying error, and the per-statement results.
    #[error("batch statement {index} failed: {error}")]
    BatchStatementFailed {
        index: usize,
        error: Box<Error>,
        /// One entry per statement of the batch, in order: the result of
        /// each statement that completed, or `None` for the failing
        /// statement and the statements that did not run. In a
        /// non-transactional batch the completed statements' effects are
        /// committed; in a transactional batch they were rolled back unless
        /// this error is wrapped in [`Error::BatchRollbackFailed`].
        /// Empty when the batch failed before reaching the database.
        results: Vec<Option<BatchResult>>,
    },
    /// The batch failed and the attempt to roll back its transaction also
    /// failed. Both errors are preserved because the connection's transaction
    /// state is unknown.
    #[error("{error}; rollback also failed: {rollback_error}")]
    BatchRollbackFailed {
        error: Box<Error>,
        rollback_error: Box<Error>,
    },
}

impl From<turso_sdk_kit::rsapi::TursoError> for Error {
    fn from(value: turso_sdk_kit::rsapi::TursoError) -> Self {
        match value {
            turso_sdk_kit::rsapi::TursoError::Busy(err) => Error::Busy(err),
            turso_sdk_kit::rsapi::TursoError::BusySnapshot(err) => Error::BusySnapshot(err),
            turso_sdk_kit::rsapi::TursoError::Interrupt(err) => Error::Interrupt(err),
            turso_sdk_kit::rsapi::TursoError::Error(err) => Error::Error(err),
            turso_sdk_kit::rsapi::TursoError::Misuse(err) => Error::Misuse(err),
            turso_sdk_kit::rsapi::TursoError::Constraint(err) => Error::Constraint(err),
            turso_sdk_kit::rsapi::TursoError::Readonly(err) => Error::Readonly(err),
            turso_sdk_kit::rsapi::TursoError::DatabaseFull(err) => Error::DatabaseFull(err),
            turso_sdk_kit::rsapi::TursoError::NotAdb(err) => Error::NotAdb(err),
            turso_sdk_kit::rsapi::TursoError::Corrupt(err) => Error::Corrupt(err),
            turso_sdk_kit::rsapi::TursoError::TooBig(err) => Error::TooBig(err),
            turso_sdk_kit::rsapi::TursoError::IoError(kind, op) => Error::IoError(kind, op),
            turso_sdk_kit::rsapi::TursoError::Mismatch(err) => Error::Mismatch(err),
        }
    }
}

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub type Result<T> = std::result::Result<T, Error>;
pub type EncryptionOpts = turso_sdk_kit::rsapi::EncryptionOpts;

/// A builder for `Database`.
pub struct Builder {
    path: String,
    read_only: bool,
    enable_encryption: bool,
    enable_attach: bool,
    enable_custom_types: bool,
    enable_index_method: bool,
    enable_materialized_views: bool,
    enable_vacuum: bool,
    enable_autovacuum: bool,
    enable_multiprocess_wal: bool,
    enable_without_rowid: bool,
    enable_mvcc_passive_checkpoint: bool,
    vfs: IoBackend,
    encryption_opts: Option<turso_sdk_kit::rsapi::EncryptionOpts>,
    io: Option<Arc<dyn turso_core::IO>>,
    commit_replicator: Option<Arc<dyn turso_core::CommitReplicator>>,
    enable_mvcc: bool,
    log_replicator: Option<Arc<dyn turso_core::LogReplicator>>,
}

impl Builder {
    /// Create a new local database.
    pub fn new_local(path: &str) -> Self {
        Self {
            path: path.to_string(),
            read_only: false,
            enable_encryption: false,
            enable_attach: false,
            enable_custom_types: false,
            enable_index_method: false,
            enable_materialized_views: false,
            enable_vacuum: false,
            enable_autovacuum: false,
            enable_multiprocess_wal: false,
            enable_without_rowid: false,
            enable_mvcc_passive_checkpoint: false,
            vfs: IoBackend::Default,
            encryption_opts: None,
            io: None,
            commit_replicator: None,
            enable_mvcc: false,
            log_replicator: None,
        }
    }

    pub fn experimental_encryption(mut self, encryption_enabled: bool) -> Self {
        self.enable_encryption = encryption_enabled;
        self
    }

    pub fn with_encryption(mut self, opts: turso_sdk_kit::rsapi::EncryptionOpts) -> Self {
        self.encryption_opts = Some(opts);
        self
    }

    /// Kept for backwards compatibility. Triggers are now always enabled.
    pub fn experimental_triggers(self, _triggers_enabled: bool) -> Self {
        self
    }

    pub fn experimental_attach(mut self, attach_enabled: bool) -> Self {
        self.enable_attach = attach_enabled;
        self
    }

    /// Kept for backwards compatibility. Strict tables are now always enabled.
    pub fn experimental_strict(self, _strict_enabled: bool) -> Self {
        self
    }

    pub fn experimental_custom_types(mut self, custom_types_enabled: bool) -> Self {
        self.enable_custom_types = custom_types_enabled;
        self
    }

    /// Kept for backwards compatibility. Generated columns are now always enabled.
    pub fn experimental_generated_columns(self, _gencols_enabled: bool) -> Self {
        self
    }

    pub fn experimental_index_method(mut self, index_method_enabled: bool) -> Self {
        self.enable_index_method = index_method_enabled;
        self
    }

    pub fn experimental_materialized_views(mut self, enabled: bool) -> Self {
        self.enable_materialized_views = enabled;
        self
    }

    pub fn experimental_vacuum(mut self, enabled: bool) -> Self {
        self.enable_vacuum = enabled;
        self
    }

    pub fn experimental_autovacuum(mut self, enabled: bool) -> Self {
        self.enable_autovacuum = enabled;
        self
    }

    pub fn experimental_multiprocess_wal(mut self, enabled: bool) -> Self {
        self.enable_multiprocess_wal = enabled;
        self
    }

    pub fn experimental_without_rowid(mut self, enabled: bool) -> Self {
        self.enable_without_rowid = enabled;
        self
    }

    pub fn experimental_mvcc_passive_checkpoint(mut self, enabled: bool) -> Self {
        self.enable_mvcc_passive_checkpoint = enabled;
        self
    }

    pub fn with_io(mut self, vfs: impl Into<IoBackend>) -> Self {
        self.vfs = vfs.into();
        self
    }

    /// Can pass custom IO implementation
    pub fn with_io_impl(mut self, io: Arc<dyn turso_core::IO>) -> Self {
        self.io = Some(io);
        self
    }

    /// Gives every commit of the database to `replicator` before the commit
    /// becomes visible, and fails the commit if the replicator fails it
    /// (`turso_core::CommitReplicator`). It is installed before the database's
    /// first write. Embedded only: a serverless database's commits happen on
    /// its server.
    pub fn with_commit_replicator(
        mut self,
        replicator: Arc<dyn turso_core::CommitReplicator>,
    ) -> Self {
        self.commit_replicator = Some(replicator);
        self
    }

    /// Opens the database in MVCC mode, switching a database that is not in
    /// it yet.
    pub fn with_mvcc(mut self, enabled: bool) -> Self {
        self.enable_mvcc = enabled;
        self
    }

    /// Gives `replicator` each committed transaction's MVCC logical-log frame
    /// once it is written, lets it refuse commits, and lets it give the cut each
    /// checkpoint writes through (`turso_core::LogReplicator`). It needs
    /// [`Self::with_mvcc`], and is installed before the database's first commit.
    /// The database then checkpoints beside its writers, and opens from its
    /// file alone, its logical log dropped: the replication replays the rest.
    /// Embedded only: a serverless database's log is on its server.
    pub fn with_log_replicator(mut self, replicator: Arc<dyn turso_core::LogReplicator>) -> Self {
        self.log_replicator = Some(replicator);
        self
    }

    /// Open the database without write access.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    fn build_features_string(&self) -> Option<String> {
        let mut features = Vec::new();
        if self.enable_encryption {
            features.push("encryption");
        }
        if self.enable_attach {
            features.push("attach");
        }
        if self.enable_custom_types {
            features.push("custom_types");
        }
        if self.enable_index_method {
            features.push("index_method");
        }
        if self.enable_materialized_views {
            features.push("views");
        }
        if self.enable_vacuum {
            features.push("vacuum");
        }
        if self.enable_autovacuum {
            features.push("autovacuum");
        }
        if self.enable_multiprocess_wal {
            features.push("multiprocess_wal");
        }
        if self.enable_without_rowid {
            features.push("without_rowid");
        }
        if self.enable_mvcc_passive_checkpoint || self.log_replicator.is_some() {
            features.push("mvcc_passive_checkpoint");
        }
        if self.log_replicator.is_some() {
            features.push("mvcc_log_dropped_on_open");
        }
        if self.enable_mvcc {
            features.push("mvcc");
        }
        if features.is_empty() {
            return None;
        }
        Some(features.join(","))
    }

    /// Build the database.
    #[allow(unused_variables, clippy::arc_with_non_send_sync)]
    pub async fn build(self) -> Result<Database> {
        let features = self.build_features_string();
        let commit_replicator = self.commit_replicator;
        let log_replicator = self.log_replicator;
        let db =
            turso_sdk_kit::rsapi::TursoDatabase::new(turso_sdk_kit::rsapi::TursoDatabaseConfig {
                path: self.path,
                experimental_features: features,
                async_io: true,
                encryption: self.encryption_opts,
                vfs: self.vfs,
                io: self.io,
                db_file: None,
                page_codec: None,
                open_flags: if self.read_only {
                    turso_core::OpenFlags::ReadOnly
                } else {
                    turso_core::OpenFlags::default()
                },
            });
        while let Some(io_c) = db.open()?.io() {
            // At this point IO must already be created
            let io = db
                .io()
                .expect("IO must have been set on the first call to db open");
            io_c.wait_async(io.as_ref())
                .await
                .map_err(TursoError::from)?;
        }
        if let Some(replicator) = commit_replicator {
            db.db_core()?
                .set_commit_replicator(replicator)
                .map_err(TursoError::from)?;
        }
        if let Some(replicator) = log_replicator {
            db.db_core()?
                .set_log_replicator(replicator)
                .map_err(TursoError::from)?;
        }
        Ok(Database { inner: db })
    }
}

/// A database.
///
/// The `Database` object points to a database and allows you to connect to it
#[derive(Clone)]
pub struct Database {
    inner: Arc<turso_sdk_kit::rsapi::TursoDatabase>,
}

impl Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database").finish()
    }
}

impl Database {
    /// The newest commit timestamp whose rows the database file holds: what
    /// the last checkpoint wrote, or, just after the database opens, what the
    /// file held. `None` unless in MVCC mode. Embedded only.
    pub fn mvcc_checkpointed_through(&self) -> Result<Option<u64>> {
        Ok(self.inner.db_core()?.mvcc_checkpointed_through())
    }

    /// Connect to the database.
    pub fn connect(&self) -> Result<Connection> {
        let conn = self.inner.connect()?;
        Ok(Connection::create(conn, None))
    }

    /// The embedded engine's database: for its raw WAL API, through which a
    /// follower applies the commits a leader's replicator received
    /// (`wal_insert_begin`, `wal_insert_frame`, `wal_insert_end`). Embedded
    /// only: a serverless database has no engine in the process.
    pub fn core(&self) -> Result<Arc<turso_core::Database>> {
        Ok(self.inner.db_core()?)
    }
}

/// A prepared statement.
#[derive(Clone)]
pub struct Statement {
    conn: Connection,
    inner: Arc<Mutex<Box<turso_sdk_kit::rsapi::TursoStatement>>>,
}

struct Execute {
    stmt: Statement,
    _operation_guard: Option<connection::ConnectionOperationGuard>,
}

assert_send_sync!(Execute);

impl Future for Execute {
    type Output = Result<u64>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        loop {
            match self.stmt.step(0, cx)? {
                Poll::Ready(Some(_)) => continue,
                Poll::Ready(None) => {
                    let n_change = self.stmt.held()?.n_change();
                    return Poll::Ready(Ok(n_change as u64));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Statement {
    /// The statement, taken without waiting, as every future of the binding takes it: a poll
    /// never waits on a lock another holds across its work. Its mutex is held only while the
    /// statement is reset, bound or stepped, so a holder means it is being used from two places
    /// at once, which the SDK refuses as misuse: that is returned at once.
    fn held(&self) -> Result<std::sync::MutexGuard<'_, Box<turso_sdk_kit::rsapi::TursoStatement>>> {
        match self.inner.try_lock() {
            Ok(stmt) => Ok(stmt),
            Err(std::sync::TryLockError::WouldBlock) => Err(Error::Misuse(
                "a statement used from two places at once".to_string(),
            )),
            Err(std::sync::TryLockError::Poisoned(e)) => panic!("{e}"),
        }
    }

    fn step(&self, columns: usize, cx: &mut std::task::Context<'_>) -> Poll<Result<Option<Row>>> {
        let mut stmt = self.held()?;
        match stmt.step(Some(cx.waker()))? {
            turso_sdk_kit::rsapi::TursoStatusCode::Row => {
                let mut values = smallvec::SmallVec::with_capacity(columns);
                for i in 0..columns {
                    let value = stmt.row_value(i)?;
                    values.push(value);
                }
                Poll::Ready(Ok(Some(Row { values })))
            }
            turso_sdk_kit::rsapi::TursoStatusCode::Done => Poll::Ready(Ok(None)),
            turso_sdk_kit::rsapi::TursoStatusCode::Io => {
                stmt.run_io()?;
                if let Some(extra_io) = &self.conn.extra_io {
                    extra_io(cx.waker().clone())?;
                }
                Poll::Pending
            }
        }
    }
    /// Query the database with this prepared statement.
    pub async fn query(&mut self, params: impl IntoParams) -> Result<Rows> {
        let operation_guard = self.conn.acquire_shared_operation()?;
        self.query_with_operation_guard(params, Some(operation_guard))
            .await
    }

    pub(crate) async fn query_without_operation_guard(
        &mut self,
        params: impl IntoParams,
    ) -> Result<Rows> {
        self.query_with_operation_guard(params, None).await
    }

    async fn query_with_operation_guard(
        &mut self,
        params: impl IntoParams,
        operation_guard: Option<connection::ConnectionOperationGuard>,
    ) -> Result<Rows> {
        self.reset()?;

        let mut stmt = self.held()?;
        let params = params.into_params()?;
        match params {
            params::Params::None => (),
            params::Params::Positional(values) => {
                for (i, value) in values.into_iter().enumerate() {
                    stmt.bind_positional(i + 1, value.into())?;
                }
            }
            params::Params::Named(values) => {
                for (name, value) in values.into_iter() {
                    let position = stmt.named_position(name)?;
                    stmt.bind_positional(position, value.into())?;
                }
            }
        }
        let rows = Rows::new(self.clone(), operation_guard);
        Ok(rows)
    }

    /// Execute this prepared statement.
    pub async fn execute(&mut self, params: impl IntoParams) -> Result<u64> {
        let operation_guard = self.conn.acquire_shared_operation()?;
        self.execute_with_operation_guard(params, Some(operation_guard))
            .await
    }

    pub(crate) async fn execute_without_operation_guard(
        &mut self,
        params: impl IntoParams,
    ) -> Result<u64> {
        self.execute_with_operation_guard(params, None).await
    }

    async fn execute_with_operation_guard(
        &mut self,
        params: impl IntoParams,
        operation_guard: Option<connection::ConnectionOperationGuard>,
    ) -> Result<u64> {
        {
            // Reset the statement before executing
            self.held()?.reset()?;
        }
        let params = params.into_params()?;
        match params {
            params::Params::None => (),
            params::Params::Positional(values) => {
                for (i, value) in values.into_iter().enumerate() {
                    let mut stmt = self.held()?;
                    stmt.bind_positional(i + 1, value.into())?;
                }
            }
            params::Params::Named(values) => {
                for (name, value) in values.into_iter() {
                    let mut stmt = self.held()?;
                    let position = stmt.named_position(name)?;
                    stmt.bind_positional(position, value.into())?;
                }
            }
        }

        let execute = Execute {
            stmt: self.clone(),
            _operation_guard: operation_guard,
        };
        execute.await
    }

    /// Returns the number of columns in the result set.
    pub fn column_count(&self) -> usize {
        self.inner.lock().unwrap().column_count()
    }

    /// Returns the name of the column at the given index.
    pub fn column_name(&self, idx: usize) -> Result<String> {
        let stmt = self.inner.lock().unwrap();
        if idx >= stmt.column_count() {
            return Err(Error::Misuse(format!(
                "column index {idx} out of bounds (statement has {} columns)",
                stmt.column_count()
            )));
        }
        Ok(stmt
            .column_name(idx)
            .expect("column index must be within valid range"))
    }

    /// Returns the names of all columns in the result set.
    pub fn column_names(&self) -> Vec<String> {
        let stmt = self.inner.lock().unwrap();
        let n = stmt.column_count();
        (0..n)
            .map(|i| {
                stmt.column_name(i)
                    .expect("column index must be within valid range")
            })
            .collect()
    }

    /// Returns the index of the column with the given name.
    pub fn column_index(&self, name: &str) -> Result<usize> {
        let stmt = self.inner.lock().unwrap();
        let n = stmt.column_count();
        for i in 0..n {
            let col_name = stmt
                .column_name(i)
                .expect("column index must be within valid range");
            if col_name.as_str().eq_ignore_ascii_case(name) {
                return Ok(i);
            }
        }
        Err(Error::Misuse(format!(
            "column '{name}' not found in result set"
        )))
    }

    /// Returns columns of the result of this prepared statement.
    pub fn columns(&self) -> Vec<Column> {
        columns_of(&self.inner.lock().unwrap())
    }

    /// [`columns`](Self::columns), for a future: taken as [`held`](Self::held) takes it.
    pub(crate) fn columns_held(&self) -> Result<Vec<Column>> {
        let stmt = self.held()?;
        Ok(columns_of(&stmt))
    }

    /// Reset internal statement state after previous execution so it can be reused again
    pub fn reset(&self) -> Result<()> {
        let mut stmt = self.held()?;
        stmt.reset()?;
        Ok(())
    }

    /// The statement's execution metrics (rows read, b-tree seeks, sorts, ...), accumulated
    /// across its executions until `reset_metrics`; `None` once the statement is finalized.
    #[cfg(feature = "statement_metrics")]
    pub fn metrics(&self) -> Option<turso_core::StatementMetrics> {
        self.inner.lock().unwrap().metrics()
    }

    /// Zero the statement's execution metrics.
    #[cfg(feature = "statement_metrics")]
    pub fn reset_metrics(&self) {
        self.inner.lock().unwrap().reset_metrics();
    }

    /// Returns the number of rows modified (insert/delete operations) by the most recent executed statement.
    pub fn n_change(&self) -> u64 {
        self.inner.lock().unwrap().n_change() as u64
    }

    /// Execute a query that returns the first [`Row`].
    ///
    /// # Errors
    ///
    /// - Returns `QueryReturnedNoRows` if no rows were returned.
    pub async fn query_row(&mut self, params: impl IntoParams) -> Result<Row> {
        let mut rows = self.query(params).await?;

        let first_row = rows.next().await?.ok_or(Error::QueryReturnedNoRows)?;
        // Discard remaining rows so that the statement is executed to completion
        // Otherwise Drop of the statement will cause transaction rollback
        while rows.next().await?.is_some() {}
        Ok(first_row)
    }
}

/// Column information.
#[derive(Debug, Clone)]
pub struct Column {
    name: String,
    decl_type: Option<String>,
}

impl Column {
    /// Return the name of the column.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the type of the column.
    pub fn decl_type(&self) -> Option<&str> {
        self.decl_type.as_deref()
    }
}

pub trait IntoValue {
    fn into_value(self) -> Result<Value>;
}

#[derive(Debug, Clone)]
pub enum Params {
    None,
    Positional(Vec<Value>),
    Named(Vec<(String, Value)>),
}

pub struct Transaction {}

/// The columns of `stmt`'s result.
fn columns_of(stmt: &turso_sdk_kit::rsapi::TursoStatement) -> Vec<Column> {
    let n = stmt.column_count();
    let mut cols = Vec::with_capacity(n);
    for i in 0..n {
        let name = stmt
            .column_name(i)
            .expect("column index must be within valid range");
        let decl_type = stmt.column_decltype(i);
        cols.push(Column { name, decl_type });
    }
    cols
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    /// Runs `f` while another thread holds `stmt`'s mutex, as a step of it from another place does,
    /// that thread letting go once `f` has returned, or after a bound if `f` waits for it instead.
    fn while_held<T>(stmt: &Statement, f: impl FnOnce() -> T) -> T {
        let inner = stmt.inner.clone();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _held = inner.lock().unwrap();
            held_tx.send(()).unwrap();
            let _ = done_rx.recv_timeout(std::time::Duration::from_secs(5));
        });
        held_rx.recv().unwrap();
        let out = f();
        let _ = done_tx.send(());
        holder.join().unwrap();
        out
    }

    /// A step of a statement and a poll of an execute, reached directly with the statement's mutex
    /// held elsewhere, each return the misuse at once, not only past the guards `query`, `execute`
    /// and the next row take first; let go, the step yields its row and the execute ends.
    #[test]
    fn a_step_and_an_execute_poll_met_with_the_statement_held_return_the_misuse_at_once() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let db = rt.block_on(Builder::new_local(":memory:").build()).unwrap();
        let conn = db.connect().unwrap();
        let stmt = rt.block_on(conn.prepare("SELECT 1")).unwrap();
        let elsewhere = stmt.clone();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let stepped = |cx: &mut std::task::Context<'_>| match stmt.step(1, cx) {
            Poll::Ready(r) => r.map(|row| row.is_some()),
            Poll::Pending => Err(Error::Error("pending".to_string())),
        };
        let step_held = while_held(&elsewhere, || stepped(&mut cx));
        let step = stepped(&mut cx);
        let mut execute = Execute {
            stmt: elsewhere.clone(),
            _operation_guard: None,
        };
        let mut polled =
            |cx: &mut std::task::Context<'_>| match std::pin::Pin::new(&mut execute).poll(cx) {
                Poll::Ready(r) => r,
                Poll::Pending => Err(Error::Error("pending".to_string())),
            };
        let poll_held = while_held(&elsewhere, || polled(&mut cx));
        stmt.reset().unwrap();
        let poll = polled(&mut cx);
        assert!(misused(&step_held), "a step, held: {step_held:?}");
        assert_eq!(step.ok(), Some(true), "a step once let go");
        assert!(
            misused(&poll_held),
            "an execute's poll, held: {poll_held:?}"
        );
        assert_eq!(poll.ok(), Some(0), "an execute's poll once let go");
    }

    fn misused<T: std::fmt::Debug>(result: &Result<T>) -> bool {
        matches!(result, Err(Error::Misuse(m)) if m == "a statement used from two places at once")
    }

    /// A statement held by another place: the binding's futures take its mutex without waiting
    /// and return the misuse at once, the next row, an execute and a query alike; let go, the same
    /// calls go on as before.
    #[test]
    fn a_statement_used_from_two_places_at_once_is_refused_at_once_never_waited_for() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let db = rt.block_on(Builder::new_local(":memory:").build()).unwrap();
        let conn = db.connect().unwrap();
        let mut stmt = rt.block_on(conn.prepare("SELECT 1")).unwrap();
        // The same statement, its mutex shared, for the other place to hold.
        let elsewhere = stmt.clone();
        let mut rows = rt.block_on(stmt.query(())).unwrap();
        let next_held = while_held(&elsewhere, || rt.block_on(rows.next()).map(|r| r.is_some()));
        let next = rt.block_on(rows.next()).map(|r| r.is_some());
        drop(rows);
        let execute_held = while_held(&elsewhere, || rt.block_on(stmt.execute(())));
        let execute = rt.block_on(stmt.execute(()));
        let query_held = while_held(&elsewhere, || rt.block_on(stmt.query(())).map(|_| ()));
        assert!(misused(&next_held), "the next row, held: {next_held:?}");
        assert_eq!(next.ok(), Some(true), "the next row once let go");
        assert!(misused(&execute_held), "an execute, held: {execute_held:?}");
        assert_eq!(execute.ok(), Some(0), "an execute once let go");
        assert!(misused(&query_held), "a query, held: {query_held:?}");
    }

    #[tokio::test]
    async fn test_database_persistence() -> Result<()> {
        let temp_file = NamedTempFile::new().unwrap();
        let db_path = temp_file.path().to_str().unwrap();

        // First, create the database, a table, and insert some data
        {
            let db = Builder::new_local(db_path).build().await?;
            let conn = db.connect()?;
            conn.execute(
                "CREATE TABLE test_persistence (id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
                (),
            )
            .await?;
            conn.execute("INSERT INTO test_persistence (name) VALUES ('Alice');", ())
                .await?;
            conn.execute("INSERT INTO test_persistence (name) VALUES ('Bob');", ())
                .await?;
        } // db and conn are dropped here, simulating closing

        // Now, re-open the database and check if the data is still there
        let db = Builder::new_local(db_path).build().await?;
        let conn = db.connect()?;

        let mut rows = conn
            .query("SELECT name FROM test_persistence ORDER BY id;", ())
            .await?;

        let row1 = rows.next().await?.expect("Expected first row");
        assert_eq!(row1.get_value(0)?, Value::Text("Alice".to_string()));

        let row2 = rows.next().await?.expect("Expected second row");
        assert_eq!(row2.get_value(0)?, Value::Text("Bob".to_string()));

        assert!(rows.next().await?.is_none(), "Expected no more rows");

        Ok(())
    }

    #[tokio::test]
    async fn test_database_persistence_many_frames() -> Result<()> {
        let temp_file = NamedTempFile::new().unwrap();
        let db_path = temp_file.path().to_str().unwrap();

        const NUM_INSERTS: usize = 100;
        const TARGET_STRING_LEN: usize = 1024; // 1KB

        let mut original_data = Vec::with_capacity(NUM_INSERTS);
        for i in 0..NUM_INSERTS {
            let prefix = format!("test_string_{i:04}_");
            let padding_len = TARGET_STRING_LEN.saturating_sub(prefix.len());
            let padding: String = "A".repeat(padding_len);
            original_data.push(format!("{prefix}{padding}"));
        }

        // First, create the database, a table, and insert many large strings
        {
            let db = Builder::new_local(db_path).build().await?;
            let conn = db.connect()?;
            conn.execute(
                "CREATE TABLE test_large_persistence (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL);",
                (),
            )
            .await?;

            for data_val in &original_data {
                conn.execute(
                    "INSERT INTO test_large_persistence (data) VALUES (?);",
                    params::Params::Positional(vec![Value::Text(data_val.clone())]),
                )
                .await?;
            }
        } // db and conn are dropped here, simulating closing

        {
            // Now, re-open the database and check if the data is still there
            let db = Builder::new_local(db_path).build().await?;
            let conn = db.connect()?;

            let mut rows = conn
                .query("SELECT data FROM test_large_persistence ORDER BY id;", ())
                .await?;

            for (i, value) in original_data.iter().enumerate().take(NUM_INSERTS) {
                let row = rows
                    .next()
                    .await?
                    .unwrap_or_else(|| panic!("Expected row {i} but found None"));
                assert_eq!(
                    row.get_value(0)?,
                    Value::Text(value.clone()),
                    "Mismatch in retrieved data for row {i}"
                );
            }

            assert!(
                rows.next().await?.is_none(),
                "Expected no more rows after retrieving all inserted data"
            );

            // Delete the WAL file only and try to re-open and query
            let wal_path = format!("{db_path}-wal");
            std::fs::remove_file(&wal_path)
                .map_err(|e| eprintln!("Warning: Failed to delete WAL file for test: {e}"))
                .unwrap();
        }

        // Attempt to re-open the database after deleting WAL and assert that table is missing.
        let db_after_wal_delete = Builder::new_local(db_path).build().await?;
        let conn_after_wal_delete = db_after_wal_delete.connect()?;

        let query_result_after_wal_delete = conn_after_wal_delete
            .query("SELECT data FROM test_large_persistence ORDER BY id;", ())
            .await;

        match query_result_after_wal_delete {
            Ok(_) => panic!(
                "Query succeeded after WAL deletion and DB reopen, but was expected to fail because the table definition should have been in the WAL."
            ),
            Err(Error::Error(msg)) => {
                assert!(
                    msg.contains("no such table: test_large_persistence"),
                    "Expected 'test_large_persistence not found' error, but got: {msg}"
                );
            }
            Err(e) => panic!(
                "Expected SqlExecutionFailure for 'no such table', but got a different error: {e:?}"
            ),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_rows_column_names() -> Result<()> {
        let db = Builder::new_local(":memory:").build().await?;
        let conn = db.connect()?;
        conn.execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);",
            (),
        )
        .await?;
        conn.execute(
            "INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.org');",
            (),
        )
        .await?;

        let rows = conn.query("SELECT id, name, email FROM users;", ()).await?;

        // columns()
        let columns = rows.columns();
        let names: Vec<&str> = columns.iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["id", "name", "email"]);

        // column_count()
        assert_eq!(rows.column_count(), 3);

        // column_name()
        assert_eq!(rows.column_name(0)?, "id");
        assert_eq!(rows.column_name(1)?, "name");
        assert_eq!(rows.column_name(2)?, "email");
        assert!(rows.column_name(3).is_err());

        // column_names()
        assert_eq!(rows.column_names(), vec!["id", "name", "email"]);

        // column_index()
        assert_eq!(rows.column_index("id")?, 0);
        assert_eq!(rows.column_index("name")?, 1);
        assert_eq!(rows.column_index("email")?, 2);
        assert_eq!(rows.column_index("EMAIL")?, 2); // case-insensitive
        assert!(rows.column_index("nonexistent").is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_database_persistence_write_one_frame_many_times() -> Result<()> {
        let temp_file = NamedTempFile::new().unwrap();
        let db_path = temp_file.path().to_str().unwrap();

        for i in 0..100 {
            {
                let db = Builder::new_local(db_path).build().await?;
                let conn = db.connect()?;

                conn.execute("CREATE TABLE IF NOT EXISTS test_persistence (id INTEGER PRIMARY KEY, name TEXT NOT NULL);", ()).await?;
                conn.execute("INSERT INTO test_persistence (name) VALUES ('Alice');", ())
                    .await?;
            }
            {
                let db = Builder::new_local(db_path).build().await?;
                let conn = db.connect()?;

                let mut rows_iter = conn
                    .query("SELECT count(*) FROM test_persistence;", ())
                    .await?;
                let rows = rows_iter.next().await?.unwrap();
                assert_eq!(rows.get_value(0)?, Value::Integer(i as i64 + 1));
                assert!(rows_iter.next().await?.is_none());
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_parallel_writes_and_wal_size() -> Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let db_path_str = db_path.to_str().unwrap();

        let db = Builder::new_local(db_path_str).build().await?;
        let conn = db.connect()?;
        conn.execute(
            "CREATE TABLE test_data (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);",
            (),
        )
        .await?;

        // Generate a ~200KB payload
        let payload = "X".repeat(200 * 1024);

        // Parallel writes: spawn 8 connections, each inserting 5 rows
        let mut handles = Vec::new();
        for conn_id in 0..8u32 {
            let db = db.clone();
            let payload = payload.clone();
            handles.push(tokio::spawn(async move {
                let conn = db.connect().unwrap();
                for row_id in 0..5u32 {
                    let tag = format!("conn{conn_id}_row{row_id}");
                    let data = format!("{tag}_{payload}");
                    loop {
                        match conn
                            .execute(
                                "INSERT INTO test_data (payload) VALUES (?);",
                                params::Params::Positional(vec![Value::Text(data.clone())]),
                            )
                            .await
                        {
                            Ok(_) => break,
                            Err(Error::Busy(_)) => {
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                                continue;
                            }
                            Err(e) => panic!("Insert failed: {e:?}"),
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // Sequential writes: 3 more large inserts
        for i in 0..3 {
            let data = format!("sequential_{i}_{payload}");
            conn.execute(
                "INSERT INTO test_data (payload) VALUES (?);",
                params::Params::Positional(vec![Value::Text(data)]),
            )
            .await?;
        }

        // Verify row count: 8*5 + 3 = 43
        let mut rows = conn.query("SELECT count(*) FROM test_data;", ()).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get_value(0)?, Value::Integer(43));

        // Report WAL size
        let wal_path = format!("{db_path_str}-wal");
        let wal_size = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        eprintln!(
            "WAL size after all writes: {} bytes ({:.2} KB)",
            wal_size,
            wal_size as f64 / 1024.0
        );
        assert!(wal_size > 0, "WAL file should exist and be non-empty");

        Ok(())
    }

    /// Counts the polls of the future it wraps.
    struct Polled<F> {
        future: std::pin::Pin<Box<F>>,
        polls: usize,
    }

    impl<F: std::future::Future> std::future::Future for Polled<F> {
        type Output = (F::Output, usize);

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<Self::Output> {
            self.polls += 1;
            match self.future.as_mut().poll(cx) {
                Poll::Ready(output) => Poll::Ready((output, self.polls)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    /// A statement refused the write lock waits out each delay its busy handler asks for on a
    /// timer: it is polled again when the delay ends, where the engine's own wake had it polled
    /// again at once until the busy timeout passed.
    #[tokio::test]
    async fn a_busy_wait_is_polled_again_when_each_delay_ends() -> Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("busy.db");
        let db = Builder::new_local(db_path.to_str().unwrap())
            .build()
            .await?;
        let holder = db.connect()?;
        holder.execute("CREATE TABLE t (x)", ()).await?;
        holder.execute("BEGIN IMMEDIATE", ()).await?;
        let waiter = db.connect()?;
        waiter.busy_timeout(std::time::Duration::from_millis(60))?;
        let insert = Polled {
            future: Box::pin(waiter.execute("INSERT INTO t VALUES (1)", ())),
            polls: 0,
        };
        let (inserted, polls) = insert.await;
        assert!(matches!(inserted, Err(Error::Busy(_))), "{inserted:?}");
        assert!(
            polls < 64,
            "the insert was polled {polls} times over its 60 ms busy wait"
        );
        holder.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_builder_experimental_autovacuum() -> Result<()> {
        let temp_file = NamedTempFile::new().unwrap();
        let db_path = temp_file.path().to_str().unwrap();

        {
            let db = Builder::new_local(db_path)
                .experimental_autovacuum(true)
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute("PRAGMA auto_vacuum = FULL;", ()).await?;
            conn.execute("CREATE TABLE t(x);", ()).await?;
            conn.execute("INSERT INTO t VALUES (1);", ()).await?;
        }

        {
            let db = Builder::new_local(db_path).build().await?;
            let conn = db.connect()?;
            let result = conn.execute("INSERT INTO t VALUES (2);", ()).await;
            assert!(matches!(result, Err(Error::Readonly(_))));
        }

        {
            let db = Builder::new_local(db_path)
                .experimental_autovacuum(true)
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute("INSERT INTO t VALUES (2);", ()).await?;

            let mut rows = conn.query("SELECT count(*) FROM t;", ()).await?;
            let row = rows.next().await?.unwrap();
            assert_eq!(row.get_value(0)?, Value::Integer(2));
        }

        Ok(())
    }
}
