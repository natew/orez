// one sqlite file per namespace under --data-dir, each owned by a dedicated
// worker thread. every operation for a namespace (pull, push, admin sql,
// invalidate) is submitted to that one thread and runs serially on its
// Connection, so the plan's "one writer per namespace" invariant is
// structural. there is exactly one thread that can touch a namespace's db, so
// no lock and no SQLITE_BUSY. pull commits use WAL + synchronous=FULL, so
// reopening the same file resumes from every cookie we published.
//
// admin transactions (multi-request BEGIN/.../COMMIT over /admin/sql) are owned
// by the worker, not the client. the worker runs the actual BEGIN, COMMIT, and
// ROLLBACK; the scheduler's active_transaction flips only after that SQL
// succeeds, and it releases the namespace only once the connection is back in
// autocommit, so scheduler state and the connection's real transaction state
// cannot drift apart. steps that name the wrong transaction, a duplicate begin,
// a begin while another transaction owns the namespace, or a step with no
// transaction open are rejected instead of run. a lost admin client (its reply
// channel closes, or it stalls past the lease) is rolled back and unblocks the
// namespace.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use rusqlite::{Connection, OpenFlags};
use tokio::sync::oneshot;

use sync_core::{DbError, Row, SyncDb};

use crate::SqliteDurability;
use crate::db::RusqliteDb;
use crate::retain::{ReplicaFile, RetentionError, RetentionPolicy, SweepOutcome, plan_deletions};

// how an admin transaction ends. the worker runs the real COMMIT or ROLLBACK;
// the client only names the outcome (never the raw SQL), so scheduler state and
// the connection's transaction state cannot drift apart.
#[derive(Clone, Copy)]
pub enum TxEnd {
    Commit,
    Rollback,
}

// an admin-transaction step the worker refused to run or that failed: a
// duplicate/foreign begin, a step naming a transaction that does not own the
// namespace, or the step's SQL failing. status is the HTTP status the
// /admin/sql handler returns (409 for a protocol conflict, 500 for SQL failure).
#[derive(Debug)]
pub struct AdminTxError {
    pub status: u16,
    pub message: String,
}

impl AdminTxError {
    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: 409,
            message: message.into(),
        }
    }

    fn sql(err: DbError) -> Self {
        Self {
            status: 500,
            message: err.0,
        }
    }
}

// a unit of work for a namespace's worker thread.
enum Job {
    // a non-transactional operation (pull, push, one-shot admin sql, invalidate,
    // reset). runs only when no admin transaction owns the namespace. the closure
    // captures its own reply channel, so it stays generic over the return type.
    Plain {
        projection: bool,
        run: Box<dyn FnOnce(&Connection) + Send>,
    },
    // open a server-owned admin transaction keyed by id.
    Begin {
        id: String,
        reply: oneshot::Sender<Result<(), AdminTxError>>,
    },
    // run one statement inside the admin transaction id.
    Query {
        id: String,
        run: TxQueryFn,
        reply: oneshot::Sender<Result<(Vec<Row>, u64), AdminTxError>>,
    },
    // end the admin transaction id with a commit or rollback.
    End {
        id: String,
        end: TxEnd,
        reply: oneshot::Sender<Result<bool, AdminTxError>>,
    },
}

// the boxed statement a Query step runs inside its admin transaction.
type TxQueryFn = Box<dyn FnOnce(&Connection) -> Result<Vec<Row>, DbError> + Send>;

#[derive(Clone)]
struct ActiveTransaction {
    id: String,
    total_changes: u64,
}

// initializes a worker connection. the callback decides whether application
// initialization is needed and always converges the engine schema/triggers.
// spawn wraps it in one transaction.
pub type InitFn = Arc<dyn Fn(&mut dyn SyncDb) -> Result<(), String> + Send + Sync>;

pub struct Namespace {
    sender: std::sync::mpsc::Sender<Job>,
    transaction_active: Arc<AtomicBool>,
}

impl Namespace {
    fn send(&self, job: Job) {
        self.sender
            .send(job)
            .unwrap_or_else(|_| panic!("namespace worker thread is gone"));
    }

    // run a closure on the namespace's writer thread and await its result. the
    // closure gets the raw Connection; callers wrap it in RusqliteDb and own
    // transaction begin/commit/rollback themselves. waits its turn behind any
    // active admin transaction.
    pub async fn run<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&Connection) -> T + Send + 'static,
        T: Send + 'static,
    {
        self.run_plain(false, f).await
    }

    pub async fn run_admin_sql<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&Connection) -> T + Send + 'static,
        T: Send + 'static,
    {
        self.run_plain(true, f).await
    }

    async fn run_plain<T, F>(&self, projection: bool, f: F) -> T
    where
        F: FnOnce(&Connection) -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        self.send(Job::Plain {
            projection,
            run: Box::new(move |conn| {
                let _ = tx.send(f(conn));
            }),
        });
        rx.await.expect("namespace worker dropped the reply")
    }

    // open a server-owned admin transaction. the worker runs BEGIN and only marks
    // the namespace owned by id once it succeeds, so a failed begin never wedges
    // pull/push traffic. a begin while any transaction is active is rejected
    // (duplicate id, or another transaction already owns the namespace). once this
    // returns Ok, every other namespace operation waits until the matching End, so
    // pull/push cannot be folded into the transaction.
    pub async fn tx_begin(&self, id: String) -> Result<(), AdminTxError> {
        let (reply, rx) = oneshot::channel();
        self.send(Job::Begin { id, reply });
        rx.await.expect("namespace worker dropped the reply")
    }

    // run one statement inside the admin transaction id. rejected (not run) if id
    // is not the transaction that currently owns the namespace. returns the rows
    // the statement produced and how many rows it changed, so an admin client can
    // tell a write that matched its target from one that silently matched nothing.
    pub async fn tx_query<F>(&self, id: String, f: F) -> Result<(Vec<Row>, u64), AdminTxError>
    where
        F: FnOnce(&Connection) -> Result<Vec<Row>, DbError> + Send + 'static,
    {
        let (reply, rx) = oneshot::channel();
        self.send(Job::Query {
            id,
            run: Box::new(f),
            reply,
        });
        rx.await.expect("namespace worker dropped the reply")
    }

    // end the admin transaction id. the worker runs the real COMMIT/ROLLBACK and
    // releases the namespace only once the connection is back in autocommit, so a
    // failed commit cannot leave a transaction open. rejected if id does not own
    // the namespace.
    pub async fn tx_end(&self, id: String, end: TxEnd) -> Result<bool, AdminTxError> {
        let (reply, rx) = oneshot::channel();
        self.send(Job::End { id, end, reply });
        rx.await.expect("namespace worker dropped the reply")
    }
}

// how many rows the statement itself matched. sqlite counts trigger-written rows
// in total_changes but not in changes, so a write that fires a capture trigger
// inflates the delta past what the caller asked about. changes() is the count the
// caller means, but it holds the previous write's value through a read, so the
// delta is what decides whether this statement wrote at all.
pub(crate) fn rows_changed(conn: &Connection, before: u64) -> u64 {
    if conn.total_changes() > before {
        conn.changes()
    } else {
        0
    }
}

const STATEMENT_CACHE_CAPACITY: usize = 512;

fn open_connection(path: &Path, tuning: crate::SqliteTuning) -> Result<Connection, String> {
    let conn = Connection::open(path).map_err(|e| e.to_string())?;
    conn.execute_batch(
        // journal_size_limit truncates the WAL back to at most this size after a
        // checkpoint instead of leaving it at its high-water mark, so an
        // occasional large transaction cannot permanently bloat a replica's
        // `-wal`. it composes with the default wal_autocheckpoint (1000 pages).
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA busy_timeout = 5000;
         PRAGMA journal_size_limit = 8388608;
         PRAGMA foreign_keys = OFF;",
    )
    .map_err(|e| e.to_string())?;
    // cache_size is negative-KiB; mmap_size is a byte ceiling, not a
    // reservation. both are per-connection, so every namespace worker needs
    // them (and only here — application SQL cannot set pragmas).
    conn.pragma_update(None, "cache_size", -tuning.page_cache_kb)
        .map_err(|e| e.to_string())?;
    conn.pragma_update(None, "mmap_size", tuning.mmap_bytes)
        .map_err(|e| e.to_string())?;
    // RusqliteDb prepares every statement through this cache. rusqlite's
    // default of 16 is smaller than the engine's working set (pull, push,
    // membership, seed, and a host's admin writes per table), so the LRU would
    // evict before reuse and every call would re-parse.
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
    Ok(conn)
}

// return the connection to autocommit, rolling back if a transaction is still
// open. returns true once no transaction is open. used to guarantee the worker
// never releases the namespace while the connection is still mid-transaction.
fn force_autocommit(conn: &Connection) -> bool {
    if conn.is_autocommit() {
        return true;
    }
    let _ = conn.execute_batch("ROLLBACK");
    conn.is_autocommit()
}

// the worker loop: pull one job at a time off the channel and run it on the one
// connection. active_transaction identifies the admin transaction that owns the
// namespace and remembers SQLite's total-change count at BEGIN. it is set only
// after BEGIN succeeds and cleared only after the connection is back in
// autocommit, so it always mirrors the connection's real transaction state.
fn worker_loop(
    conn: Connection,
    receiver: std::sync::mpsc::Receiver<Job>,
    lease: Duration,
    transaction_active: Arc<AtomicBool>,
    durability: SqliteDurability,
) {
    let mut active_transaction: Option<ActiveTransaction> = None;
    let mut deferred_sync = false;
    let mut set_sync = |projection| {
        let defer = projection && durability == SqliteDurability::DeferredProjection;
        if defer != deferred_sync {
            conn.pragma_update(None, "synchronous", if defer { "NORMAL" } else { "FULL" })?;
            deferred_sync = defer;
        }
        Ok::<(), rusqlite::Error>(())
    };
    // plain work that arrived while a transaction owned the namespace, and
    // everything queued behind the running job.
    let mut backlog = Backlog::default();
    // while an admin transaction is active, the wall-clock instant its lease
    // expires. only meaningful while active_transaction is Some.
    let mut lease_deadline = Instant::now();

    loop {
        match active_transaction.clone() {
            // an admin transaction owns the connection: run only its own steps,
            // defer unrelated plain work, reject begins and steps that name a
            // different transaction, and reclaim the namespace if the lease
            // expires with no next step.
            Some(active) => {
                // enforce the lease before receiving. recv_timeout(0) returns an
                // already-queued job rather than Timeout, so once the deadline has
                // passed a sustained backlog of plain jobs (deferred one per loop)
                // could otherwise starve the timeout forever after the owner is
                // lost. checking the deadline first guarantees reclaim regardless of
                // backlog.
                let now = Instant::now();
                let job = if now >= lease_deadline {
                    None
                } else {
                    match receiver.recv_timeout(lease_deadline.saturating_duration_since(now)) {
                        Ok(job) => Some(job),
                        Err(RecvTimeoutError::Timeout) => None,
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                };
                let Some(job) = job else {
                    // the lease expired (deadline passed, or the wait timed out) with
                    // no next step: the admin client stalled or disconnected. roll
                    // back and unblock; if the rollback itself cannot clear the
                    // transaction, keep ownership and retry next lease rather than
                    // resume pull/push on a dirty connection.
                    if force_autocommit(&conn) {
                        active_transaction = None;
                        transaction_active.store(false, Ordering::Release);
                    } else {
                        lease_deadline = Instant::now() + lease;
                    }
                    continue;
                };
                match job {
                    Job::Query { id, run, reply } if id == active.id => {
                        let before = conn.total_changes();
                        let outcome = run(&conn).map(|rows| (rows, rows_changed(&conn, before)));
                        if reply.send(outcome.map_err(AdminTxError::sql)).is_ok() {
                            lease_deadline = Instant::now() + lease;
                        } else if force_autocommit(&conn) {
                            // the admin client disconnected mid-transaction: roll
                            // back now instead of holding the namespace to the lease.
                            active_transaction = None;
                            transaction_active.store(false, Ordering::Release);
                        } else {
                            lease_deadline = Instant::now() + lease;
                        }
                    }
                    Job::End { id, end, reply } if id == active.id => {
                        let sql = match end {
                            TxEnd::Commit => "COMMIT",
                            TxEnd::Rollback => "ROLLBACK",
                        };
                        let outcome = conn.execute_batch(sql);
                        // a failed commit (e.g. a deferred FK violation) leaves the
                        // transaction open; force it closed before releasing, and
                        // if even that fails keep ownership so pull/push never runs
                        // on a dirty connection.
                        if force_autocommit(&conn) {
                            active_transaction = None;
                            transaction_active.store(false, Ordering::Release);
                        } else {
                            lease_deadline = Instant::now() + lease;
                        }
                        let result = outcome
                            .map(|_| {
                                matches!(end, TxEnd::Commit)
                                    && conn.total_changes() > active.total_changes
                            })
                            .map_err(|e| AdminTxError::sql(DbError(e.to_string())));
                        let _ = reply.send(result);
                    }
                    // a step naming a transaction that does not own the namespace.
                    // reject rather than defer, or the client would hang forever.
                    Job::Query { id, reply, .. } => {
                        let _ = reply.send(Err(AdminTxError::conflict(format!(
                            "no active transaction {id}"
                        ))));
                    }
                    Job::End { id, reply, .. } => {
                        let _ = reply.send(Err(AdminTxError::conflict(format!(
                            "no active transaction {id}"
                        ))));
                    }
                    // a second begin while a transaction owns the namespace: a
                    // duplicate of the owner, or a foreign transaction. both are
                    // ownership conflicts, not queued work.
                    Job::Begin { id, reply } => {
                        let message = if id == active.id {
                            format!("transaction {id} is already active")
                        } else {
                            format!("transaction {} already owns this namespace", active.id)
                        };
                        let _ = reply.send(Err(AdminTxError::conflict(message)));
                    }
                    // plain work waits its turn.
                    plain => backlog.push(plain),
                }
            }
            // no admin transaction: take everything queued, then run the job the
            // backlog schedules next.
            None => {
                if backlog.is_empty() {
                    match receiver.recv() {
                        Ok(job) => backlog.push(job),
                        Err(_) => break,
                    }
                }
                while let Ok(job) = receiver.try_recv() {
                    backlog.push(job);
                }
                let Some(job) = backlog.pop() else {
                    continue;
                };
                match job {
                    Job::Plain { projection, run } => {
                        set_sync(projection)
                            .expect("cannot set namespace durability outside a transaction");
                        run(&conn);
                    }
                    Job::Begin { id, reply } => {
                        let total_changes = conn.total_changes();
                        match set_sync(true).and_then(|()| conn.execute_batch("BEGIN")) {
                            Ok(()) => {
                                transaction_active.store(true, Ordering::Release);
                                if reply.send(Ok(())).is_ok() {
                                    // state changes only after BEGIN succeeded and the
                                    // client is still there to own the transaction.
                                    active_transaction =
                                        Some(ActiveTransaction { id, total_changes });
                                    lease_deadline = Instant::now() + lease;
                                } else {
                                    // client vanished during begin: undo it so the
                                    // namespace is never blocked on a dead session.
                                    if !force_autocommit(&conn) {
                                        active_transaction =
                                            Some(ActiveTransaction { id, total_changes });
                                        lease_deadline = Instant::now() + lease;
                                    } else {
                                        transaction_active.store(false, Ordering::Release);
                                    }
                                }
                            }
                            Err(e) => {
                                // a failed BEGIN should normally leave autocommit on. if
                                // the connection was already dirty, force it clean before
                                // releasing plain work; keep ownership and retry on the
                                // lease if SQLite cannot roll it back yet.
                                if !force_autocommit(&conn) {
                                    transaction_active.store(true, Ordering::Release);
                                    active_transaction =
                                        Some(ActiveTransaction { id, total_changes });
                                    lease_deadline = Instant::now() + lease;
                                }
                                let _ = reply.send(Err(AdminTxError::sql(DbError(e.to_string()))));
                            }
                        }
                    }
                    // a query/end step with no transaction open to belong to.
                    Job::Query { id, reply, .. } => {
                        let _ = reply.send(Err(AdminTxError::conflict(format!(
                            "no active transaction {id}"
                        ))));
                    }
                    Job::End { id, reply, .. } => {
                        let _ = reply.send(Err(AdminTxError::conflict(format!(
                            "no active transaction {id}"
                        ))));
                    }
                }
            }
        }
    }
}

// jobs waiting for the worker. client work (pulls, pushes) runs ahead of admin
// writes and transaction begins, so a launch burst's queued writes cannot hold a
// pull for seconds: a client job waits for at most the one admin job (or admin
// transaction) running ahead of it. admin work keeps its arrival order and is
// never starved: an admin job waits only for the client jobs queued when it
// reached the front, plus those that arrived while the previous admin job ran.
#[derive(Default)]
struct Backlog {
    client: VecDeque<Job>,
    admin: VecDeque<Job>,
    // client jobs that still run before the oldest admin job
    client_turns: usize,
    admin_ran: bool,
}

impl Backlog {
    fn is_empty(&self) -> bool {
        self.client.is_empty() && self.admin.is_empty()
    }

    fn push(&mut self, job: Job) {
        if matches!(
            job,
            Job::Plain {
                projection: true,
                ..
            } | Job::Begin { .. }
        ) {
            if self.admin.is_empty() {
                self.client_turns = self.client.len();
            }
            self.admin.push_back(job);
        } else {
            self.client.push_back(job);
        }
    }

    fn pop(&mut self) -> Option<Job> {
        if std::mem::take(&mut self.admin_ran) {
            self.client_turns = self.client.len();
        }
        if (self.admin.is_empty() || self.client_turns > 0)
            && let Some(job) = self.client.pop_front()
        {
            self.client_turns = self.client_turns.saturating_sub(1);
            return Some(job);
        }
        let job = self.admin.pop_front()?;
        self.admin_ran = true;
        Some(job)
    }
}

// spawn a namespace's worker thread. returns both the Namespace handle (the send
// side callers use) and the thread's JoinHandle, which the Manager keeps so it
// can join on eviction: dropping the Namespace closes the channel and the worker
// exits, and joining guarantees the connection is closed before the same file is
// reopened.
fn spawn(
    name: &str,
    path: PathBuf,
    init: InitFn,
    lease: Duration,
    tuning: crate::SqliteTuning,
) -> Result<(Namespace, JoinHandle<()>), String> {
    let (sender, receiver) = std::sync::mpsc::channel::<Job>();
    let transaction_active = Arc::new(AtomicBool::new(false));
    let worker_transaction_active = transaction_active.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();
    let handle = std::thread::Builder::new()
        .name(format!("ns-{name}"))
        .spawn(move || {
            let conn = match open_connection(&path, tuning) {
                Ok(c) => c,
                Err(e) => {
                    let _ = ready_tx.send(Err(e));
                    return;
                }
            };
            {
                if let Err(error) = conn.execute_batch("BEGIN IMMEDIATE") {
                    let _ = ready_tx.send(Err(error.to_string()));
                    return;
                }
                let mut db = RusqliteDb::new(&conn);
                if let Err(e) = init(&mut db) {
                    let _ = conn.execute_batch("ROLLBACK");
                    let _ = ready_tx.send(Err(e));
                    return;
                }
                if let Err(error) = conn.execute_batch("COMMIT") {
                    let _ = conn.execute_batch("ROLLBACK");
                    let _ = ready_tx.send(Err(error.to_string()));
                    return;
                }
            }
            if ready_tx.send(Ok(())).is_err() {
                return;
            }
            worker_loop(
                conn,
                receiver,
                lease,
                worker_transaction_active,
                tuning.durability,
            );
        })
        .map_err(|e| e.to_string())?;
    ready_rx
        .recv()
        .map_err(|e| format!("namespace worker failed to start: {e}"))??;
    Ok((
        Namespace {
            sender,
            transaction_active,
        },
        handle,
    ))
}

// a namespace name must be a safe filename component (no path traversal, no
// separators). harness namespaces are `rust-<ts>-<rand>` so this only rejects
// hostile input.
fn sanitize(ns: &str) -> Result<String, String> {
    if ns.is_empty() || ns.len() > 128 {
        return Err(format!("invalid namespace {ns:?}"));
    }
    if ns
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        Ok(ns.to_string())
    } else {
        Err(format!("invalid namespace {ns:?}"))
    }
}

// a live namespace worker plus the bookkeeping retention needs: the join handle
// to tear it down on eviction, and the last time a request touched it.
struct Entry {
    ns: Arc<Namespace>,
    handle: JoinHandle<()>,
    last_access: Instant,
}

pub struct Manager {
    data_dir: PathBuf,
    namespaces: Mutex<HashMap<String, Entry>>,
    init: InitFn,
    // idle-between-steps budget for an admin transaction before the worker
    // reclaims the namespace (see worker_loop).
    admin_tx_lease: Duration,
    sqlite_tuning: crate::SqliteTuning,
}

impl Manager {
    pub fn new(
        data_dir: PathBuf,
        init: InitFn,
        admin_tx_lease: Duration,
        sqlite_tuning: crate::SqliteTuning,
    ) -> Self {
        Self {
            data_dir,
            namespaces: Mutex::new(HashMap::new()),
            init,
            admin_tx_lease,
            sqlite_tuning,
        }
    }

    // get-or-create the namespace's worker. creation opens the file and checks
    // its initializer version, which is quick and only happens once per
    // namespace per process.
    // holding the lock across spawn (which opens the connection) makes get,
    // eviction, and the file sweep mutually exclusive, so a namespace's file is
    // never open by two connections at once.
    pub fn get(&self, ns: &str) -> Result<Arc<Namespace>, String> {
        let key = sanitize(ns)?;
        let mut map = self.namespaces.lock().unwrap();
        if let Some(entry) = map.get_mut(&key) {
            entry.last_access = Instant::now();
            return Ok(entry.ns.clone());
        }
        let path = self.data_dir.join(format!("{key}.sqlite"));
        let (namespace, handle) = spawn(
            &key,
            path,
            self.init.clone(),
            self.admin_tx_lease,
            self.sqlite_tuning,
        )?;
        let namespace = Arc::new(namespace);
        map.insert(
            key,
            Entry {
                ns: namespace.clone(),
                handle,
                last_access: Instant::now(),
            },
        );
        Ok(namespace)
    }

    pub fn persisted_namespaces(&self) -> Result<Vec<String>, String> {
        let mut namespaces = Vec::new();
        for entry in std::fs::read_dir(&self.data_dir).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            if !entry
                .file_type()
                .map_err(|error| error.to_string())?
                .is_file()
            {
                continue;
            }
            let name = entry.file_name();
            let Some(namespace) = name.to_str().and_then(|name| name.strip_suffix(".sqlite"))
            else {
                continue;
            };
            if sanitize(namespace).is_ok() {
                namespaces.push(namespace.to_string());
            }
        }
        namespaces.sort_unstable();
        Ok(namespaces)
    }

    // run one retention pass: evict idle workers, then delete on-disk replicas
    // that are abandoned (older than max_age) or over the total-size budget
    // (oldest first). safe to call at startup (empty map -> pure on-disk sweep)
    // and on a timer. `now` is injected for testing.
    pub fn retain(&self, policy: &RetentionPolicy, now: SystemTime) -> SweepOutcome {
        if !policy.is_enabled() {
            return SweepOutcome::default();
        }
        let mut outcome = SweepOutcome::default();
        outcome.evicted = self.evict_idle(policy.idle_ttl());
        if policy.deletes_files() {
            self.sweep_files(policy, now, &mut outcome);
        }
        outcome
    }

    // drop workers idle past the ttl and referenced only by the map (no in-flight
    // request holds an Arc). dropping the Arc closes the worker's channel; joining
    // under the lock guarantees the connection is closed before any get() can
    // reopen the same file. returns how many were evicted.
    fn evict_idle(&self, idle_ttl: Duration) -> usize {
        let now = Instant::now();
        let mut map = self.namespaces.lock().unwrap();
        let stale: Vec<String> = map
            .iter()
            .filter(|(_, e)| {
                Arc::strong_count(&e.ns) == 1
                    && !e.ns.transaction_active.load(Ordering::Acquire)
                    && now.duration_since(e.last_access) >= idle_ttl
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut evicted = 0;
        for key in stale {
            if let Some(entry) = map.remove(&key) {
                drop(entry.ns);
                let _ = entry.handle.join();
                evicted += 1;
            }
        }
        evicted
    }

    // delete replica files for namespaces no live worker holds open. a namespace
    // in the map is skipped: its file is in use and, being live, is by definition
    // recently touched. returns (files deleted, bytes freed).
    fn sweep_files(&self, policy: &RetentionPolicy, now: SystemTime, outcome: &mut SweepOutcome) {
        let live = self.live_keys();
        let dir = match std::fs::read_dir(&self.data_dir) {
            Ok(dir) => dir,
            Err(error) => {
                outcome.record_error(RetentionError::new(&self.data_dir, error));
                return;
            }
        };
        // one candidate per namespace: its main `.sqlite` file. `-wal`/`-shm`
        // sidecars and any non-sqlite files are folded in or skipped.
        let mut keys: Vec<String> = Vec::new();
        let mut files: Vec<ReplicaFile> = Vec::new();
        for entry in dir {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    outcome.record_error(RetentionError::new(&self.data_dir, error));
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(key) = name.strip_suffix(".sqlite") else {
                continue;
            };
            if live.contains(key) {
                continue;
            }
            let (size, mtime) = match replica_footprint(&self.data_dir, key) {
                Ok(footprint) => footprint,
                Err(error) => {
                    outcome.record_error(error);
                    continue;
                }
            };
            keys.push(key.to_string());
            files.push(ReplicaFile { size, mtime });
        }

        for idx in plan_deletions(&files, policy, now) {
            let key = &keys[idx];
            // re-check liveness under the lock right before unlinking: a get()
            // may have recreated this namespace since the scan. holding the lock
            // across the unlink keeps a racing get() from reopening mid-delete.
            let map = self.namespaces.lock().unwrap();
            if map.contains_key(key) {
                continue;
            }
            let result = delete_replica(&self.data_dir, key);
            drop(map);
            match result {
                Ok(freed) if freed > 0 => {
                    outcome.deleted += 1;
                    outcome.bytes_freed += freed;
                }
                Ok(_) => {}
                Err(error) => outcome.record_error(error),
            }
        }
    }

    fn live_keys(&self) -> HashSet<String> {
        self.namespaces.lock().unwrap().keys().cloned().collect()
    }
}

// (total bytes, newest mtime) across a replica's main + `-wal` + `-shm` files.
fn replica_footprint(dir: &Path, key: &str) -> Result<(u64, SystemTime), RetentionError> {
    let mut size = 0;
    let mut mtime = SystemTime::UNIX_EPOCH;
    for suffix in ["", "-wal", "-shm"] {
        let path = dir.join(format!("{key}.sqlite{suffix}"));
        match std::fs::metadata(&path) {
            Ok(meta) => {
                size += meta.len();
                let modified = meta
                    .modified()
                    .map_err(|error| RetentionError::new(&path, error))?;
                if modified > mtime {
                    mtime = modified;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(RetentionError::new(&path, error)),
        }
    }
    Ok((size, mtime))
}

// checkpoint before unlinking so the main file remains complete if a sidecar
// unlink succeeds and a later unlink fails. the main file is removed last, so
// a recreated database can never inherit an old WAL.
fn delete_replica(dir: &Path, key: &str) -> Result<u64, RetentionError> {
    let main = dir.join(format!("{key}.sqlite"));
    let conn = Connection::open_with_flags(
        &main,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|error| RetentionError::new(&main, error))?;
    conn.busy_timeout(Duration::ZERO)
        .map_err(|error| RetentionError::new(&main, error))?;
    let busy: i64 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .map_err(|error| RetentionError::new(&main, error))?;
    if busy != 0 {
        return Err(RetentionError::new(
            &main,
            "WAL checkpoint is blocked by another connection",
        ));
    }
    drop(conn);

    unlink_checkpointed_replica(dir, key)
}

fn unlink_checkpointed_replica(dir: &Path, key: &str) -> Result<u64, RetentionError> {
    let mut freed = 0;
    for suffix in ["-wal", "-shm", ""] {
        let path = dir.join(format!("{key}.sqlite{suffix}"));
        let len = match std::fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(RetentionError::after_unlink(&path, error, freed)),
        };
        match std::fs::remove_file(&path) {
            Ok(()) => freed += len,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(RetentionError::after_unlink(&path, error, freed)),
        }
    }
    Ok(freed)
}

#[cfg(test)]
mod tests {
    // direct coverage of the admin-transaction scheduler on a bare namespace
    // worker, where the lease and the connection are controllable in ways the
    // HTTP surface cannot reach. the library_api.rs integration suite covers the
    // same protocol end to end through /admin/sql.
    use super::*;

    use sync_core::schema::{TableSpec, Tables};

    // a launch burst queues admin writes faster than the worker drains them. a
    // pull that arrives behind that backlog runs after at most the one write
    // already scheduled, and the writes keep their arrival order.
    #[test]
    fn client_jobs_overtake_queued_admin_writes() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let job = |label: &'static str, projection: bool| {
            let order = order.clone();
            Job::Plain {
                projection,
                run: Box::new(move |_| order.lock().unwrap().push(label)),
            }
        };
        let conn = Connection::open_in_memory().unwrap();
        let mut backlog = Backlog::default();
        for label in ["w1", "w2", "w3"] {
            backlog.push(job(label, true));
        }
        let run = |backlog: &mut Backlog| match backlog.pop() {
            Some(Job::Plain { run, .. }) => run(&conn),
            _ => panic!("expected plain work"),
        };
        run(&mut backlog);
        backlog.push(job("pull", false));
        while !backlog.is_empty() {
            run(&mut backlog);
        }
        assert_eq!(*order.lock().unwrap(), ["w1", "pull", "w2", "w3"]);
    }
    use sync_core::value::ZeroColumnType;
    use sync_core::{Preflight, SqlValue};

    fn test_namespace(lease: Duration) -> (tempfile::TempDir, Namespace) {
        namespace_with_init(
            lease,
            Arc::new(|db: &mut dyn SyncDb| {
                db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
                    .map_err(|e| e.0)
            }),
        )
    }

    fn namespace_with_init(lease: Duration, init: InitFn) -> (tempfile::TempDir, Namespace) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.sqlite");
        let (ns, _handle) =
            spawn("test", path, init, lease, crate::SqliteTuning::default()).unwrap();
        (dir, ns)
    }

    fn test_manager() -> (tempfile::TempDir, Manager) {
        let dir = tempfile::tempdir().unwrap();
        let init: InitFn = Arc::new(|db: &mut dyn SyncDb| {
            db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
                .map_err(|e| e.0)
        });
        let manager = Manager::new(
            dir.path().to_path_buf(),
            init,
            Duration::from_secs(5),
            crate::SqliteTuning::default(),
        );
        (dir, manager)
    }

    fn sqlite_count(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.ends_with(".sqlite"))
            })
            .count()
    }

    // a policy that would evict and delete everything, used to prove the guards
    // (liveness, strong-count) are what spare a namespace, not a lenient policy.
    fn aggressive_policy() -> RetentionPolicy {
        RetentionPolicy::exclusive(Duration::ZERO, 0, Duration::ZERO, Duration::from_secs(600))
    }

    #[test]
    fn concurrent_writers_are_serialized_with_consistent_lmids_and_change_log() {
        const THREADS: usize = 8;
        const WRITES_PER_THREAD: i64 = 32;

        let tables = Tables::new().with(
            "item",
            TableSpec {
                columns: vec![
                    ("id".into(), ZeroColumnType::String),
                    ("label".into(), ZeroColumnType::String),
                ],
                primary_key: vec!["id".into()],
                encrypted_columns: Default::default(),
                encrypted_physical_columns: Default::default(),
            },
        );
        let init_tables = tables.clone();
        let dir = tempfile::tempdir().unwrap();
        let manager = Arc::new(Manager::new(
            dir.path().to_path_buf(),
            Arc::new(move |db: &mut dyn SyncDb| {
                db.exec(
                    "CREATE TABLE IF NOT EXISTS item (id TEXT PRIMARY KEY, label TEXT NOT NULL)",
                    &[],
                )
                .map_err(|error| error.0)?;
                sync_core::init_schema(db, &init_tables).map_err(|error| error.0)
            }),
            Duration::from_secs(5),
            crate::SqliteTuning::default(),
        ));
        let start = Arc::new(std::sync::Barrier::new(THREADS));
        let worker_threads = Arc::new(Mutex::new(HashSet::new()));
        let active_closures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_active_closures = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let writers: Vec<_> = (0..THREADS)
            .map(|thread_id| {
                let manager = manager.clone();
                let start = start.clone();
                let worker_threads = worker_threads.clone();
                let active_closures = active_closures.clone();
                let max_active_closures = max_active_closures.clone();
                std::thread::spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    start.wait();
                    let namespace = manager.get("race").unwrap();
                    for mutation_id in 1..=WRITES_PER_THREAD {
                        let client_id = format!("writer-{thread_id}");
                        let item_id = format!("{thread_id}-{mutation_id}");
                        let worker_threads = worker_threads.clone();
                        let active_closures = active_closures.clone();
                        let max_active_closures = max_active_closures.clone();
                        let outcome = runtime.block_on(namespace.run(move |conn| {
                            worker_threads
                                .lock()
                                .unwrap()
                                .insert(std::thread::current().id());
                            let active = active_closures
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                                + 1;
                            max_active_closures
                                .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
                            std::thread::yield_now();
                            let outcome = (|| {
                                conn.execute_batch("BEGIN")
                                    .map_err(|error| error.to_string())?;
                                let result = (|| -> Result<(), String> {
                                    let mut db = RusqliteDb::new(conn);
                                    let decision = sync_core::preflight(
                                        &mut db,
                                        "shared-group",
                                        &client_id,
                                        mutation_id,
                                        "shared-user",
                                    )
                                    .map_err(|error| {
                                        format!("engine {}: {}", error.status, error.message)
                                    })?;
                                    if decision != Preflight::Applied {
                                        return Err(format!(
                                            "unexpected replay for {client_id}:{mutation_id}"
                                        ));
                                    }
                                    db.exec(
                                        "INSERT INTO item (id, label) VALUES (?, ?)",
                                        &[
                                            SqlValue::Text(item_id),
                                            SqlValue::Text(format!("mutation {mutation_id}")),
                                        ],
                                    )
                                    .map_err(|error| error.0)?;
                                    sync_core::finalize(
                                        &mut db,
                                        "shared-group",
                                        &client_id,
                                        mutation_id,
                                    )
                                    .map_err(|error| {
                                        format!("engine {}: {}", error.status, error.message)
                                    })
                                })();
                                let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
                                conn.execute_batch(end).map_err(|error| error.to_string())?;
                                result
                            })();
                            active_closures.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                            outcome
                        }));
                        outcome.unwrap_or_else(|error| {
                            panic!("writer {thread_id} mutation {mutation_id} failed: {error}")
                        });
                    }
                })
            })
            .collect();

        for writer in writers {
            writer.join().expect("concurrent writer thread panicked");
        }

        assert_eq!(
            worker_threads.lock().unwrap().len(),
            1,
            "one namespace must execute every closure on one worker thread"
        );
        assert_eq!(
            max_active_closures.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "namespace database closures must never overlap"
        );

        let expected = i64::try_from(THREADS).unwrap() * WRITES_PER_THREAD;
        let namespace = manager.get("race").unwrap();
        let observed = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(namespace.run(move |conn| {
                let scalar = |sql: &str| {
                    conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                        .unwrap()
                };
                (
                    scalar("SELECT count(*) FROM item"),
                    scalar(&format!(
                        "SELECT count(*) FROM _zsync_clients
                         WHERE clientGroupID = 'shared-group'
                           AND lastMutationID = {WRITES_PER_THREAD}"
                    )),
                    scalar(
                        "SELECT count(*)
                         FROM _zsync_log_segments AS segment,
                              json_each(segment.payload, '$.transactions') AS tx
                         WHERE json_array_length(json_extract(tx.value, '$.changes')) > 0",
                    ),
                    scalar(
                        "SELECT count(*)
                         FROM _zsync_log_segments AS segment,
                              json_each(segment.payload, '$.transactions') AS tx
                         WHERE json_array_length(json_extract(tx.value, '$.changes')) = 0",
                    ),
                    scalar(
                        "WITH transactions AS (
                           SELECT CAST(json_extract(tx.value, '$.version') AS INTEGER) AS version,
                                  tx.value AS envelope
                           FROM _zsync_log_segments AS segment,
                                json_each(segment.payload, '$.transactions') AS tx
                         )
                         SELECT count(*)
                         FROM transactions AS acknowledgement
                         LEFT JOIN transactions AS effect
                           ON effect.version = acknowledgement.version - 1
                         WHERE json_array_length(json_extract(acknowledgement.envelope, '$.changes')) = 0
                           AND (
                               COALESCE(json_array_length(json_extract(effect.envelope, '$.changes')), 0) != 1
                           )",
                    ),
                    scalar(
                        "SELECT count(DISTINCT json_extract(tx.value, '$.version'))
                         FROM _zsync_log_segments AS segment,
                              json_each(segment.payload, '$.transactions') AS tx",
                    ),
                    scalar(
                        "SELECT COALESCE(MAX(CAST(json_extract(tx.value, '$.version') AS INTEGER)), 0)
                         FROM _zsync_log_segments AS segment,
                              json_each(segment.payload, '$.transactions') AS tx",
                    ),
                )
            }));

        assert_eq!(
            observed.0, expected,
            "every application write must commit once"
        );
        assert_eq!(observed.1, i64::try_from(THREADS).unwrap());
        assert_eq!(
            observed.2, expected,
            "every write needs one touched-key envelope"
        );
        assert_eq!(observed.3, expected, "every write needs one LMID envelope");
        assert_eq!(observed.4, 0, "a different job interleaved before an lmid");
        assert_eq!(observed.5, expected * 2, "ledger versions must be unique");
        assert_eq!(
            observed.6,
            expected * 2,
            "ledger versions must stay contiguous"
        );
    }

    #[test]
    fn retain_evicts_idle_and_sweeps_files() {
        let (dir, manager) = test_manager();
        // create three replicas; drop each Arc so only the map references them.
        for ns in ["proj-a", "proj-b", "proj-c"] {
            let _ = manager.get(ns).unwrap();
        }
        assert_eq!(sqlite_count(dir.path()), 3);

        // a future `now` so every replica's mtime is unambiguously in the past.
        let outcome = manager.retain(
            &aggressive_policy(),
            SystemTime::now() + Duration::from_secs(10),
        );
        assert_eq!(outcome.evicted, 3);
        assert_eq!(outcome.deleted, 3);
        assert!(outcome.bytes_freed > 0);
        assert_eq!(sqlite_count(dir.path()), 0, "all sidecars removed too");
        assert!(manager.live_keys().is_empty());
    }

    #[test]
    fn retain_spares_a_live_namespace() {
        let (dir, manager) = test_manager();
        // hold the Arc: the namespace is referenced (strong_count > 1) and live in
        // the map, so neither eviction nor the file sweep may touch it, even under
        // the most aggressive policy.
        let held = manager.get("proj-live").unwrap();
        let outcome = manager.retain(
            &aggressive_policy(),
            SystemTime::now() + Duration::from_secs(10),
        );
        assert_eq!(outcome.evicted, 0);
        assert_eq!(outcome.deleted, 0);
        assert_eq!(sqlite_count(dir.path()), 1);
        assert!(manager.live_keys().contains("proj-live"));
        drop(held);
    }

    #[tokio::test]
    async fn retain_spares_a_transaction_between_requests() {
        let (_dir, manager) = test_manager();
        let namespace = manager.get("proj-transaction").unwrap();
        namespace.tx_begin("owner".into()).await.unwrap();
        drop(namespace);

        let outcome = manager.retain(
            &aggressive_policy(),
            SystemTime::now() + Duration::from_secs(10),
        );
        assert_eq!(outcome.evicted, 0);
        assert_eq!(outcome.deleted, 0);
        let namespace = manager.get("proj-transaction").unwrap();
        namespace
            .tx_end("owner".into(), TxEnd::Rollback)
            .await
            .unwrap();
        drop(namespace);
        assert_eq!(
            manager
                .retain(&aggressive_policy(), SystemTime::now())
                .evicted,
            1
        );
    }

    #[test]
    fn default_retention_preserves_an_external_database() {
        let (dir, manager) = test_manager();
        let path = dir.path().join("proj-external.sqlite");
        let external = Connection::open(&path).unwrap();
        external
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE external_writes (id INTEGER PRIMARY KEY);
                 INSERT INTO external_writes VALUES (1);",
            )
            .unwrap();

        let outcome = manager.retain(
            &RetentionPolicy::default(),
            SystemTime::now() + Duration::from_secs(4 * 24 * 60 * 60),
        );

        assert!(outcome.is_empty());
        assert!(path.exists());
        external
            .execute("INSERT INTO external_writes VALUES (2)", [])
            .unwrap();
        drop(external);

        let reopened = Connection::open(path).unwrap();
        let count: i64 = reopened
            .query_row("SELECT count(*) FROM external_writes", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn exclusive_retention_spares_a_locked_external_reader() {
        let (dir, manager) = test_manager();
        let path = dir.path().join("proj-locked.sqlite");
        let external = Connection::open(&path).unwrap();
        external
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE external_writes (id INTEGER PRIMARY KEY);
                 INSERT INTO external_writes VALUES (1);
                 BEGIN;
                 SELECT * FROM external_writes;",
            )
            .unwrap();

        let outcome = manager.retain(
            &aggressive_policy(),
            SystemTime::now() + Duration::from_secs(10),
        );

        assert_eq!(outcome.deleted, 0);
        assert_eq!(outcome.errors().len(), 1);
        assert!(
            outcome.errors()[0]
                .to_string()
                .contains("WAL checkpoint is blocked")
        );
        assert!(path.exists());
        external.execute_batch("COMMIT").unwrap();
        external
            .execute("INSERT INTO external_writes VALUES (2)", [])
            .unwrap();
        drop(external);

        let reopened = Connection::open(path).unwrap();
        let count: i64 = reopened
            .query_row("SELECT count(*) FROM external_writes", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn one_delete_error_does_not_block_other_replicas() {
        let (dir, manager) = test_manager();
        let broken = dir.path().join("broken.sqlite");
        let healthy = dir.path().join("healthy.sqlite");
        std::fs::create_dir(&broken).unwrap();
        let conn = Connection::open(&healthy).unwrap();
        conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        drop(conn);

        let outcome = manager.retain(
            &aggressive_policy(),
            SystemTime::now() + Duration::from_secs(10),
        );

        assert_eq!(outcome.deleted, 1);
        assert_eq!(outcome.errors().len(), 1);
        assert!(broken.is_dir());
        assert!(!healthy.exists());
    }

    #[test]
    fn retain_disabled_is_a_noop() {
        let (dir, manager) = test_manager();
        let _ = manager.get("proj-a").unwrap();
        let outcome = manager.retain(&RetentionPolicy::disabled(), SystemTime::now());
        assert!(outcome.is_empty());
        assert_eq!(sqlite_count(dir.path()), 1);
        assert!(manager.live_keys().contains("proj-a"));
    }

    #[test]
    fn partial_unlink_failure_is_returned_and_keeps_the_main_file() {
        let dir = tempfile::tempdir().unwrap();
        let key = "proj-partial";
        let main = dir.path().join(format!("{key}.sqlite"));
        let wal = dir.path().join(format!("{key}.sqlite-wal"));
        let shm = dir.path().join(format!("{key}.sqlite-shm"));
        std::fs::write(&main, b"checkpointed main").unwrap();
        std::fs::write(&wal, b"stale wal").unwrap();
        std::fs::create_dir(&shm).unwrap();

        let error = unlink_checkpointed_replica(dir.path(), key).unwrap_err();

        assert_eq!(error.bytes_freed(), 9);
        assert!(!wal.exists());
        assert!(main.exists());
        assert!(shm.is_dir());
    }

    fn count(rows: &[Row]) -> i64 {
        match rows[0].get("n") {
            Some(SqlValue::Integer(n)) => *n,
            other => panic!("expected integer count, got {other:?}"),
        }
    }

    async fn pragma_value(ns: &Namespace, pragma: &str) -> i64 {
        let sql = format!("PRAGMA {pragma}");
        let column = pragma.to_string();
        let rows = ns
            .run(move |c| {
                let mut db = RusqliteDb::new(c);
                db.query(&sql, &[]).unwrap()
            })
            .await;
        match rows[0].get(&column) {
            Some(SqlValue::Integer(n)) => *n,
            other => panic!("expected integer {pragma}, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn namespace_connections_apply_default_sqlite_tuning() {
        let (_dir, manager) = test_manager();
        let ns = manager.get("tuned").unwrap();
        assert_eq!(pragma_value(&ns, "cache_size").await, -65536);
        assert_eq!(pragma_value(&ns, "mmap_size").await, 268435456);
    }

    #[tokio::test]
    async fn namespace_connections_honor_custom_sqlite_tuning() {
        let dir = tempfile::tempdir().unwrap();
        let init: InitFn = Arc::new(|db: &mut dyn SyncDb| {
            db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
                .map_err(|e| e.0)
        });
        let manager = Manager::new(
            dir.path().to_path_buf(),
            init,
            Duration::from_secs(5),
            crate::SqliteTuning {
                page_cache_kb: 131072,
                mmap_bytes: 1073741824,
                durability: SqliteDurability::DeferredProjection,
            },
        );
        let ns = manager.get("tuned").unwrap();
        assert_eq!(pragma_value(&ns, "cache_size").await, -131072);
        assert_eq!(pragma_value(&ns, "mmap_size").await, 1073741824);
        let synchronous = |conn: &Connection| {
            conn.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(ns.run_admin_sql(synchronous).await, 1);
        ns.tx_begin("projection".into()).await.unwrap();
        let (rows, _) = ns
            .tx_query("projection".into(), |conn| {
                RusqliteDb::new(conn).query("PRAGMA synchronous", &[])
            })
            .await
            .unwrap();
        assert_eq!(rows[0].values, vec![sync_core::SqlValue::Integer(1)]);
        ns.tx_end("projection".into(), TxEnd::Commit).await.unwrap();
        assert_eq!(ns.run(synchronous).await, 2);
    }

    async fn row_count(ns: &Namespace, table: &str) -> i64 {
        let sql = format!("SELECT count(*) AS n FROM {table}");
        let rows = ns
            .run(move |c| {
                let mut db = RusqliteDb::new(c);
                db.query(&sql, &[]).unwrap()
            })
            .await;
        count(&rows)
    }

    #[tokio::test]
    async fn admin_tx_commit_persists_and_rollback_discards() {
        let (_dir, ns) = test_namespace(Duration::from_secs(5));
        // commit path
        ns.tx_begin("t1".into()).await.unwrap();
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (1, 'a')", &[])
        })
        .await
        .unwrap();
        assert!(ns.tx_end("t1".into(), TxEnd::Commit).await.unwrap());
        assert_eq!(row_count(&ns, "t").await, 1);

        // rollback path leaves the committed row alone and drops its own write
        ns.tx_begin("t2".into()).await.unwrap();
        ns.tx_query("t2".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (2, 'b')", &[])
        })
        .await
        .unwrap();
        assert!(!ns.tx_end("t2".into(), TxEnd::Rollback).await.unwrap());
        assert_eq!(row_count(&ns, "t").await, 1);

        // a read-only commit publishes no new rows.
        ns.tx_begin("t3".into()).await.unwrap();
        ns.tx_query("t3".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("SELECT * FROM t", &[])
        })
        .await
        .unwrap();
        assert!(!ns.tx_end("t3".into(), TxEnd::Commit).await.unwrap());
    }

    #[tokio::test]
    async fn admin_tx_wrong_id_is_rejected() {
        let (_dir, ns) = test_namespace(Duration::from_secs(5));
        ns.tx_begin("t1".into()).await.unwrap();
        let err = ns
            .tx_query("t2".into(), |c| {
                let mut db = RusqliteDb::new(c);
                db.query("INSERT INTO t (id, v) VALUES (9, 'leak')", &[])
            })
            .await
            .unwrap_err();
        assert_eq!(err.status, 409);
        let err = ns.tx_end("t2".into(), TxEnd::Commit).await.unwrap_err();
        assert_eq!(err.status, 409);
        // the real transaction is untouched and still commits its own write.
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (1, 'a')", &[])
        })
        .await
        .unwrap();
        ns.tx_end("t1".into(), TxEnd::Commit).await.unwrap();
        assert_eq!(row_count(&ns, "t").await, 1);
    }

    #[tokio::test]
    async fn admin_tx_begin_while_active_is_rejected() {
        let (_dir, ns) = test_namespace(Duration::from_secs(5));
        ns.tx_begin("t1".into()).await.unwrap();
        // duplicate id
        let err = ns.tx_begin("t1".into()).await.unwrap_err();
        assert_eq!(err.status, 409);
        // foreign id while owned
        let err = ns.tx_begin("t2".into()).await.unwrap_err();
        assert_eq!(err.status, 409);
        // the first transaction is still the owner: its work commits normally.
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (1, 'a')", &[])
        })
        .await
        .unwrap();
        ns.tx_end("t1".into(), TxEnd::Commit).await.unwrap();
        assert_eq!(row_count(&ns, "t").await, 1);
    }

    #[tokio::test]
    async fn admin_tx_step_without_begin_is_rejected() {
        let (_dir, ns) = test_namespace(Duration::from_secs(5));
        let err = ns
            .tx_query("t1".into(), |c| {
                let mut db = RusqliteDb::new(c);
                db.query("SELECT 1", &[])
            })
            .await
            .unwrap_err();
        assert_eq!(err.status, 409);
        let err = ns.tx_end("t1".into(), TxEnd::Commit).await.unwrap_err();
        assert_eq!(err.status, 409);
    }

    #[tokio::test]
    async fn admin_tx_failed_begin_does_not_wedge() {
        let (_dir, ns) = test_namespace(Duration::from_secs(10));
        // open a raw transaction the scheduler does not track, so the next
        // server-owned BEGIN fails with "cannot start a transaction within a
        // transaction".
        ns.run(|c| c.execute_batch("BEGIN").unwrap()).await;
        let err = ns.tx_begin("t1".into()).await.unwrap_err();
        assert_eq!(err.status, 500, "failed begin should surface a 500");
        // the worker must clean the unexpected transaction before releasing
        // plain work, rather than merely clearing its scheduler state.
        let probe = tokio::time::timeout(Duration::from_millis(500), ns.run(|c| c.is_autocommit()));
        assert!(probe.await.expect("failed begin wedged the namespace"));
    }

    #[tokio::test]
    async fn admin_tx_failed_commit_unblocks() {
        // a deferred foreign-key violation makes COMMIT (not the insert) fail,
        // leaving the transaction open. the worker must force it closed and
        // release the namespace.
        let (_dir, ns) = namespace_with_init(
            Duration::from_secs(10),
            Arc::new(|db: &mut dyn SyncDb| {
                db.exec("CREATE TABLE parent (id INTEGER PRIMARY KEY)", &[])
                    .map_err(|e| e.0)?;
                db.exec(
                    "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER \
                     REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
                    &[],
                )
                .map_err(|e| e.0)
            }),
        );
        // open_connection defaults foreign_keys off; enable enforcement outside any
        // transaction so the deferred constraint fires at commit.
        ns.run(|c| c.execute_batch("PRAGMA foreign_keys = ON").unwrap())
            .await;
        ns.tx_begin("t1".into()).await.unwrap();
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO child (id, parent_id) VALUES (1, 999)", &[])
        })
        .await
        .unwrap();
        let err = ns.tx_end("t1".into(), TxEnd::Commit).await.unwrap_err();
        assert_eq!(
            err.status, 500,
            "deferred FK violation should fail the commit"
        );
        // forced rollback ran, so the namespace is usable at once and nothing
        // persisted.
        let probe = tokio::time::timeout(Duration::from_millis(500), row_count(&ns, "child"));
        assert_eq!(probe.await.expect("failed commit wedged the namespace"), 0);
    }

    #[tokio::test]
    async fn admin_tx_lease_reclaims_lost_client() {
        // a lost client (disconnect / timeout / session loss all reduce to "no end
        // step arrives") must not wedge the namespace: the lease rolls the
        // transaction back and resumes pull/push.
        let (_dir, ns) = test_namespace(Duration::from_millis(150));
        ns.tx_begin("t1".into()).await.unwrap();
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (1, 'pending')", &[])
        })
        .await
        .unwrap();
        // never send end. a plain job queued now waits for the transaction, then
        // runs once the lease reclaims it.
        let probe = tokio::time::timeout(Duration::from_secs(5), row_count(&ns, "t"));
        assert_eq!(
            probe.await.expect("lease did not unblock the namespace"),
            0,
            "the pending insert must be rolled back on reclaim"
        );
        // a late step for the reclaimed transaction is rejected, not accepted into
        // whatever transaction runs next.
        let err = ns
            .tx_query("t1".into(), |c| {
                let mut db = RusqliteDb::new(c);
                db.query("SELECT 1", &[])
            })
            .await
            .unwrap_err();
        assert_eq!(err.status, 409);
    }

    #[tokio::test]
    async fn admin_tx_disconnect_mid_step_recovers() {
        // the admin client drops its request future mid-transaction. whether the
        // worker notices at reply time or at the lease, the namespace must recover
        // and the pending write must be rolled back.
        let (_dir, ns) = test_namespace(Duration::from_millis(150));
        let ns = Arc::new(ns);
        ns.tx_begin("t1".into()).await.unwrap();
        {
            // this future sends its Query job, then is dropped before awaiting the
            // reply, closing the reply channel.
            let ns = ns.clone();
            let dropped = ns.tx_query("t1".into(), |c| {
                let mut db = RusqliteDb::new(c);
                db.query("INSERT INTO t (id, v) VALUES (1, 'pending')", &[])
            });
            drop(tokio::time::timeout(Duration::from_millis(1), dropped).await);
        }
        // the namespace recovers and the insert did not survive.
        let probe = tokio::time::timeout(Duration::from_secs(5), row_count(&ns, "t"));
        assert_eq!(probe.await.expect("disconnect wedged the namespace"), 0);
    }

    #[tokio::test]
    async fn admin_tx_disconnect_during_begin_recovers() {
        let (_dir, ns) = test_namespace(Duration::from_millis(150));
        let ns = Arc::new(ns);
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        // hold the worker so the begin request is definitely queued before its
        // caller disappears.
        let blocker = {
            let ns = ns.clone();
            tokio::spawn(async move {
                ns.run(move |_| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
            })
        };
        entered_rx.await.unwrap();

        let begin = {
            let ns = ns.clone();
            tokio::spawn(async move { ns.tx_begin("gone".into()).await })
        };
        tokio::task::yield_now().await;
        begin.abort();
        release_tx.send(()).unwrap();
        blocker.await.unwrap();

        let probe = tokio::time::timeout(Duration::from_secs(5), ns.run(|c| c.is_autocommit()));
        assert!(probe.await.expect("begin disconnect wedged the namespace"));
    }

    #[tokio::test]
    async fn admin_tx_lease_not_starved_by_plain_flood() {
        // a sustained backlog of plain jobs must not starve the lease. with a
        // continuous feed, recv_timeout never sees an empty channel, so the reclaim
        // has to come from the pre-receive deadline check, not a recv timeout.
        let (_dir, ns) = test_namespace(Duration::from_millis(100));
        let ns = Arc::new(ns);
        ns.tx_begin("t1".into()).await.unwrap();
        ns.tx_query("t1".into(), |c| {
            let mut db = RusqliteDb::new(c);
            db.query("INSERT INTO t (id, v) VALUES (1, 'pending')", &[])
        })
        .await
        .unwrap();

        // feed plain reads continuously for longer than the lease. each is deferred
        // while the now-ownerless transaction holds the namespace.
        let mut floods = Vec::new();
        for _ in 0..150 {
            let ns = ns.clone();
            floods.push(tokio::spawn(async move { row_count(&ns, "t").await }));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // every flood read completes (the lease reclaimed the namespace despite the
        // backlog) and sees the rolled-back state.
        for flood in floods {
            let seen = tokio::time::timeout(Duration::from_secs(5), flood)
                .await
                .expect("plain flood starved the lease")
                .unwrap();
            assert_eq!(seen, 0, "the pending insert must be rolled back on reclaim");
        }
    }
}
