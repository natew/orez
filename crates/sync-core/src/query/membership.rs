// durable query-aware state and the recomputation + membership-diff algorithm
// (the plan's "First algorithm: recomputation and membership diff (CVR-lite)").
// created only when a host enables the feature (init_query_schema), so the
// baseline M1 surface is untouched. all functions assume the host has a
// transaction open; none emits BEGIN/COMMIT.
//
// model (everything scoped per client GROUP, since a replica is shared across a
// group's tabs):
// - _zsync_queries:    (group, hash) -> transformed AST + root table + dependency
//                      tables + transform version. scoped by group because the
//                      hash is client-chosen: a global row would let one group's
//                      permission-transformed AST overwrite another group's under
//                      the same hash and leak forbidden rows (invariant 15).
// - _zsync_desires:    (group, client, hash) -> the client's query-state version
// - _zsync_query_rows: (group, hash) -> the rows currently in that query's result
// - _zsync_row_refs:   (group, rowTable, rowPk) -> how many of the group's active
//                      queries reference the row; the row is delivered while the
//                      count is positive and deleted only when it reaches zero
//                      (invariant 14). each membership transition carries the
//                      watermark that observed it: addedVersion while live, and a
//                      refcount-0 TOMBSTONE with removedVersion after departure.
//                      a recompute delivers a transition inline only to the client
//                      whose pull observed it, so every other client in the group
//                      (its own replica, an older cookie) must find the
//                      transition here — otherwise its cookie advances past a
//                      departure it never received and the row ghosts forever.
//                      tombstones at or below the retain floor are pruned; a
//                      client below the floor gets a full response anyway.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::db::{Row, SqlValue, SyncDb};
use crate::error::EngineError;
use crate::schema::{TableSpec, Tables, quote_ident, storage_predicate};
use crate::value::{zero_pk_id, zero_row};

use super::ast::{Ast, Condition, CorrelatedSubquery, OrderPart};
use super::compile::{compile_predicate_probe, compile_related_of};
use super::{compile, parse_ast};

// bound parameters one statement may carry: the Durable Object SQL limit
const SQL_BIND_LIMIT: usize = 100;

// union branches one statement may carry: workerd hard-sets
// SQLITE_LIMIT_COMPOUND_SELECT to 5 (stock SQLite defaults to 500), so a
// bind-budgeted union that is fine locally 500s on the DO past 5 branches.
const SQL_COMPOUND_TERM_LIMIT: usize = 5;

// bind a pk column (parsed from a canonical pk json) as a sqlite value
pub(crate) fn json_pk_to_sql(v: Option<&Value>) -> SqlValue {
    match v {
        None | Some(Value::Null) => SqlValue::Null,
        Some(Value::Bool(b)) => SqlValue::Integer(if *b { 1 } else { 0 }),
        Some(Value::Number(n)) => n
            .as_i64()
            .map(SqlValue::Integer)
            .unwrap_or_else(|| SqlValue::Real(n.as_f64().unwrap_or(0.0))),
        Some(Value::String(s)) => SqlValue::Text(s.clone()),
        Some(other) => SqlValue::Text(other.to_string()),
    }
}

fn text(s: impl Into<String>) -> SqlValue {
    SqlValue::Text(s.into())
}

// canonical pk encoding lives in `value` so membership keys, delete ids, and
// realtime topics all share one build-independent encoder.
use crate::value::canonical_pk;

// raw (non-zero-typed) primary-key object of a live row, for keying membership
// and for building del ids
fn raw_pk(spec: &TableSpec, row: &crate::db::Row) -> Value {
    let mut pk = serde_json::Map::new();
    for col in &spec.primary_key {
        let v = match row.get(col) {
            Some(SqlValue::Null) | None => Value::Null,
            Some(SqlValue::Integer(i)) => json!(i),
            Some(SqlValue::Real(f)) => crate::value::f64_to_json(*f),
            Some(SqlValue::Text(s)) => json!(s),
            Some(SqlValue::Blob(b)) => json!(String::from_utf8_lossy(b)),
        };
        pk.insert(col.clone(), v);
    }
    Value::Object(pk)
}

// the current query-aware schema version. bump when a query-aware table changes
// shape, and add the forward migration in migrate_query_schema.
//
// v3: rowPk switched from serde_json's build-dependent map order to the
// schema's declared primary-key order (see value::canonical_pk). single-column
// pks encode identically, but a composite pk written by a wasm build sorted its
// columns, so those stored keys no longer match a recompute. the query-aware
// tables rebuild from the next desiredQueriesPatch, so the version bump resets
// them instead of migrating each key.
//
// v4: _zsync_row_refs gained addedVersion/removedVersion so membership
// transitions replay to every client of a group, not only the one whose pull
// observed them. the reset path rebuilds the tables at the new shape.
//
// v5: the SQLite compiler stopped sending long simple LIKE patterns through
// GLOB. reset derived query state and bump the epoch so groups wedged by a
// previously stored long pattern resend their desires through the fixed
// compiler without requiring a fresh browser context.
//
// v6: _zsync_query_rows and _zsync_row_refs became WITHOUT ROWID. a rowid table
// keeps its composite primary key in a second b-tree, so every membership insert
// or delete wrote two rows and Cloudflare billed both. a v5 store is rebuilt in
// place by copy and rename, keeping every row, so no client resyncs.
//
// v7: _zsync_queries gained retainInactive, added in place.
//
// v8: _zsync_query_state gained rootCount, added in place, so non-binding
// simple queries can update membership from only the touched rows.
pub(crate) const QUERY_SCHEMA_VERSION: i64 = 8;

// the per-row membership tables, keyed only by their primary key. the statement
// head is a parameter so the v5 rebuild can create the new shape beside the old
// table, and fail on a stray one rather than write into it.
fn query_rows_table_sql(head: &str) -> String {
    format!(
        "{head} (
            clientGroupID TEXT NOT NULL,
            hash TEXT NOT NULL,
            rowTable TEXT NOT NULL,
            rowPk TEXT NOT NULL,
            PRIMARY KEY (clientGroupID, hash, rowTable, rowPk)
        ) WITHOUT ROWID"
    )
}

fn row_refs_table_sql(head: &str) -> String {
    format!(
        "{head} (
            clientGroupID TEXT NOT NULL,
            rowTable TEXT NOT NULL,
            rowPk TEXT NOT NULL,
            refcount INTEGER NOT NULL,
            addedVersion INTEGER NOT NULL,
            removedVersion INTEGER,
            PRIMARY KEY (clientGroupID, rowTable, rowPk)
        ) WITHOUT ROWID"
    )
}

fn table_exists(db: &mut dyn SyncDb, name: &str) -> Result<bool, EngineError> {
    let rows = db.query(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        &[text(name)],
    )?;
    Ok(!rows.is_empty())
}

fn read_query_meta_version(db: &mut dyn SyncDb) -> Result<i64, EngineError> {
    let rows = db.query(
        "SELECT CAST(version AS TEXT) AS v FROM _zsync_query_meta WHERE lock = 1",
        &[],
    )?;
    match rows.first().and_then(|r| r.get("v")) {
        Some(SqlValue::Text(s)) => Ok(s.parse().unwrap_or(0)),
        _ => Ok(0),
    }
}

// forward-only migration for the query-aware tables, driven by the stored schema
// version. CREATE TABLE IF NOT EXISTS cannot alter an existing table, so a shape
// change (e.g. the pre-CRITICAL-2 hash-only _zsync_queries with no clientGroupID)
// needs an explicit migration. the query-aware state is fully reconstructable from
// clients' next desiredQueriesPatch + recompute and the old rows carry no client
// group to backfill, so an out-of-date version RESETS the query-aware tables (init
// recreates them at the current version). v5 differs only in storage and is
// rebuilt in place instead. a version NEWER than this engine fails loud rather
// than silently downgrading. baseline _zsync_* tables are untouched.
fn migrate_query_schema(db: &mut dyn SyncDb) -> Result<(), EngineError> {
    // determine the stored version: from _zsync_query_meta if present, else infer
    // from the _zsync_queries shape (pre-versioning installs have no meta table —
    // a group-scoped _zsync_queries is v1, a hash-only one is v0). no query tables
    // at all means a fresh install with nothing to migrate.
    let stored_version = if table_exists(db, "_zsync_query_meta")? {
        read_query_meta_version(db)?
    } else {
        let queries_sql = db
            .query(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '_zsync_queries'",
                &[],
            )?
            .first()
            .and_then(|r| match r.get("sql") {
                Some(SqlValue::Text(s)) => Some(s.clone()),
                _ => None,
            });
        match queries_sql {
            Some(sql) if sql.contains("clientGroupID") => 1,
            Some(_) => 0,
            None => return Ok(()), // fresh install
        }
    };

    if stored_version > QUERY_SCHEMA_VERSION {
        return Err(EngineError::internal(format!(
            "query-schema version {stored_version} is newer than this engine's {QUERY_SCHEMA_VERSION}; refusing to downgrade"
        )));
    }
    if stored_version == QUERY_SCHEMA_VERSION {
        return Ok(());
    }
    if stored_version == 5 {
        rebuild_membership_without_rowid(db)?;
    }
    if stored_version >= 5 {
        let missing = !db
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_zsync_queries'
                   AND sql NOT LIKE '%retainInactive%'",
                &[],
            )?
            .is_empty();
        if missing {
            db.exec(
                "ALTER TABLE _zsync_queries ADD COLUMN retainInactive INTEGER NOT NULL DEFAULT 1",
                &[],
            )?;
        }
        let missing_count = !db
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_zsync_query_state'
                   AND sql NOT LIKE '%rootCount%'",
                &[],
            )?
            .is_empty();
        if missing_count {
            db.exec(
                "ALTER TABLE _zsync_query_state ADD COLUMN rootCount INTEGER",
                &[],
            )?;
        }
        return Ok(());
    }

    // out of date: reset the query-aware tables (init recreates them at the current
    // version) AND bump the epoch, so every client's cookie is stale and it
    // full-resyncs — re-sending its desired queries. without the epoch bump a
    // caught-up client fast-paths to {unchanged} forever and never re-sends its
    // already-acked patch, and the wiped membership can no longer delete its stale
    // rows (GAP-3a).
    for table in [
        "_zsync_queries",
        "_zsync_desires",
        "_zsync_query_ack",
        "_zsync_query_rows",
        "_zsync_row_refs",
        "_zsync_query_state",
        "_zsync_query_inactive",
        "_zsync_query_transform_group",
        "_zsync_query_transform_client",
        "_zsync_query_meta",
        "_zsync_wake_keys",
        "_zsync_wake_recipes",
        "_zsync_wake_meta",
    ] {
        db.exec(&format!("DROP TABLE IF EXISTS {table}"), &[])?;
    }
    crate::store::invalidate(db)?;
    Ok(())
}

// v5 to v6: the membership tables keep their columns and rows and only change
// storage, so copy each into its new shape and rename it over the old one. the
// host runs init in one transaction, so a failure leaves the v5 tables intact.
// dropping the old table drops its indexes; init recreates them over the copy.
fn rebuild_membership_without_rowid(db: &mut dyn SyncDb) -> Result<(), EngineError> {
    for (table, create, columns) in [
        (
            "_zsync_query_rows",
            query_rows_table_sql("CREATE TABLE _zsync_query_rows_v6"),
            "clientGroupID, hash, rowTable, rowPk",
        ),
        (
            "_zsync_row_refs",
            row_refs_table_sql("CREATE TABLE _zsync_row_refs_v6"),
            "clientGroupID, rowTable, rowPk, refcount, addedVersion, removedVersion",
        ),
    ] {
        db.exec(&create, &[])?;
        db.exec(
            &format!("INSERT INTO {table}_v6 ({columns}) SELECT {columns} FROM {table}"),
            &[],
        )?;
        db.exec(&format!("DROP TABLE {table}"), &[])?;
        db.exec(&format!("ALTER TABLE {table}_v6 RENAME TO {table}"), &[])?;
    }
    Ok(())
}

pub fn init_query_schema(db: &mut dyn SyncDb) -> Result<(), EngineError> {
    migrate_query_schema(db)?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_meta (
            lock INTEGER PRIMARY KEY CHECK (lock = 1),
            version INTEGER NOT NULL
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_queries (
            clientGroupID TEXT NOT NULL,
            hash TEXT NOT NULL,
            ast TEXT NOT NULL,
            rootTable TEXT NOT NULL,
            deps TEXT NOT NULL,
            transformVersion INTEGER NOT NULL DEFAULT 0,
            retainInactive INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY (clientGroupID, hash)
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_desires (
            clientGroupID TEXT NOT NULL,
            clientID TEXT NOT NULL,
            hash TEXT NOT NULL,
            clientVersion INTEGER NOT NULL,
            PRIMARY KEY (clientGroupID, clientID, hash)
        )",
        &[],
    )?;
    // the monotonic acknowledged query-state version per (group, client). the
    // gotQueries ack is read from here, NOT from the max over current desire rows:
    // a del/clear removes desires but must never regress the acked version
    // (MEDIUM-6). every applied desiredQueriesPatch advances it to max(stored,
    // patch.version).
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_ack (
            clientGroupID TEXT NOT NULL,
            clientID TEXT NOT NULL,
            version INTEGER NOT NULL,
            PRIMARY KEY (clientGroupID, clientID)
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_transform_group (
            clientGroupID TEXT PRIMARY KEY,
            version INTEGER NOT NULL
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_transform_client (
            clientGroupID TEXT NOT NULL,
            clientID TEXT NOT NULL,
            version INTEGER NOT NULL,
            PRIMARY KEY (clientGroupID, clientID)
        )",
        &[],
    )?;
    db.exec(
        &query_rows_table_sql("CREATE TABLE IF NOT EXISTS _zsync_query_rows"),
        &[],
    )?;
    db.exec(
        &row_refs_table_sql("CREATE TABLE IF NOT EXISTS _zsync_row_refs"),
        &[],
    )?;
    // the transition replay in every non-full pull filters by version; without
    // these each of its branches walks the group's whole membership each pull.
    db.exec(
        "CREATE INDEX IF NOT EXISTS _zsync_row_refs_added
         ON _zsync_row_refs (clientGroupID, addedVersion)",
        &[],
    )?;
    // the deactivation check and the active-query load filter desires by
    // (group, hash); the primary key leads with clientID, so without this
    // every pull walks the whole group's desires (clients x queries) and
    // Cloudflare bills every row scanned. desires change only when a client
    // edits its query set, so the write side costs one index row per patch.
    db.exec(
        "CREATE INDEX IF NOT EXISTS _zsync_desires_group_hash
         ON _zsync_desires (clientGroupID, hash)",
        &[],
    )?;
    db.exec(
        "CREATE INDEX IF NOT EXISTS _zsync_row_refs_removed
         ON _zsync_row_refs (clientGroupID, removedVersion) WHERE refcount = 0",
        &[],
    )?;
    // global retention pruning has no group predicate, so the replay index
    // above scans every retained tombstone. keep both range access paths:
    // one extra index entry per tombstone avoids that scan on every pull.
    // additive initialization upgrades existing databases without resetting
    // query state or changing the retention floor; restarts write no rows.
    db.exec(
        "CREATE INDEX IF NOT EXISTS _zsync_row_refs_removed_global
         ON _zsync_row_refs (removedVersion) WHERE refcount = 0",
        &[],
    )?;
    // marks a (group, query) whose membership has been computed at least once.
    // recomputation narrowing skips a query whose dependency tables were not
    // touched, EXCEPT one with no marker yet (a newly desired query, or one
    // whose AST changed and had its marker cleared), which always recomputes.
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_state (
            clientGroupID TEXT NOT NULL,
            hash TEXT NOT NULL,
            rootCount INTEGER,
            PRIMARY KEY (clientGroupID, hash)
        )",
        &[],
    )?;
    // a registered query no client desires any more, kept with its membership
    // since the watermark that found it undesired (see retire_inactive_queries).
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_query_inactive (
            clientGroupID TEXT NOT NULL,
            hash TEXT NOT NULL,
            since INTEGER NOT NULL,
            PRIMARY KEY (clientGroupID, hash)
        ) WITHOUT ROWID",
        &[],
    )?;
    // record the schema version so a future shape change can migrate forward.
    db.exec(
        "INSERT INTO _zsync_query_meta (lock, version) VALUES (1, ?)
         ON CONFLICT (lock) DO UPDATE SET version = excluded.version
         WHERE version <> excluded.version",
        &[SqlValue::Integer(QUERY_SCHEMA_VERSION)],
    )?;
    super::wake::init_wake_schema(db)
}

// register (or replace) a query for a client GROUP by its stable hash. validates
// + compiles the transformed AST so an invalid query is rejected here, not at
// pull time, and records the root table + dependency tables recomputation
// narrows on, plus the consumer-supplied transformation version.
//
// scoping by (group, hash) is a security boundary: the hash is client-chosen, so
// a globally-keyed row would let group B register a permissive AST under group
// A's hash and overwrite A's restricted (permission-transformed) definition,
// leaking forbidden rows on A's next pull (invariant 15). each group keeps its
// own definition; a change to the AST OR the transformation version clears just
// this group's computed markers so its next pull recomputes and can never retain
// a more-permissive older result.
pub fn register_query(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    hash: &str,
    ast_json: &Value,
    transform_version: i64,
    retain_inactive: bool,
) -> Result<(), EngineError> {
    let ast = parse_ast(ast_json)?;
    compile(&ast, tables)?; // validate + reject unsupported shapes here
    // the dependency set includes related-output and EXISTS child tables (not
    // just the root query's), so touched-table narrowing never skips a query
    // whose child rows changed.
    let mut dep_set = BTreeSet::new();
    super::ast::collect_dependency_tables(&ast, &mut dep_set);
    let deps = serde_json::to_string(&dep_set).unwrap();
    let ast_text = serde_json::to_string(ast_json).unwrap();

    let prev = db.query(
        "SELECT ast, CAST(transformVersion AS TEXT) AS tv, retainInactive FROM _zsync_queries
         WHERE clientGroupID = ? AND hash = ?",
        &[text(group), text(hash)],
    )?;
    let (prev_ast, prev_tv, prev_retain) = match prev.first() {
        Some(r) => (
            str_col(r.get("ast")).ok(),
            match r.get("tv") {
                Some(SqlValue::Text(s)) => s.parse::<i64>().unwrap_or(0),
                _ => 0,
            },
            r.get("retainInactive") == Some(&SqlValue::Integer(1)),
        ),
        None => (None, 0, retain_inactive),
    };
    // Zero keeps a query for the longest ttl any client asked for
    let retain_inactive = retain_inactive || prev_retain;
    let changed = prev_ast.as_deref() != Some(ast_text.as_str()) || prev_tv != transform_version;
    let retain = SqlValue::Integer(retain_inactive.into());

    if !changed && prev_retain != retain_inactive {
        db.exec(
            "UPDATE _zsync_queries SET retainInactive = ? WHERE clientGroupID = ? AND hash = ?",
            &[retain, text(group), text(hash)],
        )?;
    } else if changed {
        db.exec(
            "INSERT INTO _zsync_queries
               (clientGroupID, hash, ast, rootTable, deps, transformVersion, retainInactive)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (clientGroupID, hash) DO UPDATE SET ast = excluded.ast,
                 rootTable = excluded.rootTable, deps = excluded.deps,
                 transformVersion = excluded.transformVersion,
                 retainInactive = excluded.retainInactive",
            &[
                text(group),
                text(hash),
                text(ast_text),
                text(&ast.table),
                text(deps),
                SqlValue::Text(transform_version.to_string()),
                retain,
            ],
        )?;
        db.exec(
            "DELETE FROM _zsync_query_state WHERE clientGroupID = ? AND hash = ?",
            &[text(group), text(hash)],
        )?;
        super::wake::store_plan(db, tables, group, hash, &ast)?;
    }
    Ok(())
}

pub fn set_desire(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
    hash: &str,
    client_version: i64,
) -> Result<(), EngineError> {
    db.exec(
        "INSERT INTO _zsync_desires (clientGroupID, clientID, hash, clientVersion)
         VALUES (?, ?, ?, ?)
         ON CONFLICT (clientGroupID, clientID, hash) DO UPDATE SET clientVersion = excluded.clientVersion
         WHERE excluded.clientVersion > clientVersion",
        &[text(group), text(client), text(hash), SqlValue::Text(client_version.to_string())],
    )?;
    Ok(())
}

pub fn remove_desire(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
    hash: &str,
) -> Result<(), EngineError> {
    db.exec(
        "DELETE FROM _zsync_desires WHERE clientGroupID = ? AND clientID = ? AND hash = ?",
        &[text(group), text(client), text(hash)],
    )?;
    Ok(())
}

// clear all of a client's desired queries (a desiredQueriesPatch 'clear')
pub fn clear_desires(db: &mut dyn SyncDb, group: &str, client: &str) -> Result<(), EngineError> {
    db.exec(
        "DELETE FROM _zsync_desires WHERE clientGroupID = ? AND clientID = ?",
        &[text(group), text(client)],
    )?;
    Ok(())
}

pub(crate) fn delete_clients(
    db: &mut dyn SyncDb,
    group: &str,
    client_ids: &BTreeSet<String>,
) -> Result<(), EngineError> {
    if client_ids.is_empty() {
        return Ok(());
    }
    let placeholders = std::iter::repeat_n("?", client_ids.len())
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = Vec::with_capacity(client_ids.len() + 1);
    params.push(text(group));
    params.extend(client_ids.iter().map(text));
    for table in [
        "_zsync_desires",
        "_zsync_query_ack",
        "_zsync_query_transform_client",
    ] {
        db.exec(
            &format!(
                "DELETE FROM {table}
                 WHERE clientGroupID = ? AND clientID IN ({placeholders})"
            ),
            &params,
        )?;
    }
    // a sibling can retire this client before its last push arrives. mutation
    // order, deduplication and group ownership outlive its subscriptions.
    Ok(())
}

// Zero reports the live clients when connecting. retire only subscriptions;
// mutation counters and ownership must survive an inactive client's late push.
pub(crate) fn retain_active_clients(
    db: &mut dyn SyncDb,
    group: &str,
    active_clients: &BTreeSet<String>,
) -> Result<(), EngineError> {
    let active = text(serde_json::to_string(active_clients).unwrap());
    for table in [
        "_zsync_desires",
        "_zsync_query_ack",
        "_zsync_query_transform_client",
    ] {
        db.exec(
            &format!(
                "DELETE FROM {table} WHERE clientGroupID = ?
                 AND clientID NOT IN (SELECT value FROM json_each(?))"
            ),
            &[text(group), active.clone()],
        )?;
    }
    Ok(())
}

// the hashes a client currently desires (for the gotQueries acknowledgement)
pub(crate) fn desired_hashes(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
) -> Result<Vec<String>, EngineError> {
    let rows = db.query(
        "SELECT hash FROM _zsync_desires WHERE clientGroupID = ? AND clientID = ? ORDER BY hash",
        &[text(group), text(client)],
    )?;
    Ok(rows
        .iter()
        .filter_map(|r| str_col(r.get("hash")).ok())
        .collect())
}

// advance a client's acknowledged query-state version monotonically. called for
// every applied desiredQueriesPatch (put/del/clear alike), so the ack tracks the
// patch version independently of which desire rows currently exist and never
// regresses when del/clear shrink the desire set (MEDIUM-6).
pub(crate) fn advance_query_ack(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
    version: i64,
) -> Result<(), EngineError> {
    db.exec(
        "INSERT INTO _zsync_query_ack (clientGroupID, clientID, version)
         VALUES (?, ?, ?)
         ON CONFLICT (clientGroupID, clientID) DO UPDATE SET version = excluded.version
         WHERE excluded.version > version",
        &[
            text(group),
            text(client),
            SqlValue::Text(version.to_string()),
        ],
    )?;
    Ok(())
}

// the client's acknowledged query-state version: the monotonic value recorded by
// advance_query_ack (0 if it has never sent a desiredQueriesPatch). read from the
// durable ack row, NOT the max over current desires, so a del/clear cannot make
// the gotQueries ack regress.
pub(crate) fn client_query_version(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
) -> Result<i64, EngineError> {
    let rows = db.query(
        "SELECT CAST(version AS TEXT) AS v FROM _zsync_query_ack
         WHERE clientGroupID = ? AND clientID = ?",
        &[text(group), text(client)],
    )?;
    match rows.first().and_then(|r| r.get("v")) {
        Some(SqlValue::Text(s)) => Ok(s.parse().unwrap_or(0)),
        _ => Ok(0),
    }
}

// Drop the cached membership of every client group that stopped pulling.
//
// The floor is the retained-ledger boundary: a cookie at or above it can be
// served as a diff, one below it falls back to a full snapshot. A group that has
// not pulled since the floor passed it will rebuild its whole set on its next
// pull regardless, so its membership cache is dead weight.
//
// The liveness record lags. `touch_client_group` refreshes a group's seen
// watermark only when it has fallen below the floor the pull is about to set,
// so a group that pulled a moment ago can still carry a watermark up to one
// retention window old. The floor is raised by whichever group pulls first, so
// testing `seen >= floor` collected a live group whose turn came second: two
// clients pulling in alternation lost one of them every window. Allowing one
// window of lag makes the test exact again: a group last seen at or above
// `floor - retain_changes` has pulled within the current window and keeps its
// membership; one below it has not pulled for at least a full window.
//
// What is dropped is exactly what `reset_group` drops: the membership rows,
// the reference counts, and the computed markers, which are the tables that
// grow with history. What is kept is deliberate:
//
// - `_zsync_clients` holds lastMutationID, which is mutation dedup and must
//   outlive the cache. It is four short columns per client and does not grow
//   with history.
// - `_zsync_desires` and `_zsync_queries` are what a returning group pulls
//   with. A Zero client re-sends its queries only when it opens a connection;
//   a pull that merely carries a below-floor cookie brings no patch. With the
//   definitions gone that pull recomputed nothing, answered `clear`, and left
//   every view empty until the page reloaded. Both tables are one short row
//   per query, so retaining them costs nothing that grows with history.
pub(crate) fn collect_abandoned_client_groups(
    db: &mut dyn SyncDb,
    floor: i64,
    retain_changes: i64,
) -> Result<bool, EngineError> {
    let bound = floor - retain_changes;
    // orphaned membership goes with the next group that expires.
    let expired = db.query(
        "SELECT 1 FROM _zsync_client_group_seen WHERE watermark < ? LIMIT 1",
        &[crate::store::counter(bound)],
    )?;
    if expired.is_empty() {
        return Ok(false);
    }
    // one predicate, applied to each table: a group is live iff it was seen
    // within one retention window of the floor. A group with no seen row at
    // all is caught by the same test, which is what collects membership
    // orphaned by an older engine.
    for table in [
        "_zsync_query_rows",
        "_zsync_row_refs",
        "_zsync_query_state",
        "_zsync_query_inactive",
    ] {
        db.exec(
            &format!(
                "DELETE FROM {table} WHERE clientGroupID IN (
                   WITH RECURSIVE groups(id) AS (
                     SELECT MIN(clientGroupID) FROM {table}
                     UNION ALL
                     SELECT (SELECT MIN(clientGroupID) FROM {table} WHERE clientGroupID > groups.id)
                     FROM groups WHERE id IS NOT NULL
                   )
                   SELECT id FROM groups WHERE id IS NOT NULL AND id NOT IN (
                     SELECT clientGroupID FROM _zsync_client_group_seen WHERE watermark >= ?
                   )
                 )"
            ),
            &[crate::store::counter(bound)],
        )?;
    }
    db.exec(
        "DELETE FROM _zsync_client_group_seen WHERE watermark < ?",
        &[crate::store::counter(bound)],
    )?;
    Ok(true)
}

// drop a group's entire durable membership + reference counts after a server
// transform invalidates its authorization state.
pub(crate) fn reset_group(db: &mut dyn SyncDb, group: &str) -> Result<(), EngineError> {
    db.exec(
        "DELETE FROM _zsync_query_rows WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    db.exec(
        "DELETE FROM _zsync_row_refs WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    // clear the computed markers so a fresh re-sync recomputes every query
    db.exec(
        "DELETE FROM _zsync_query_state WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    db.exec(
        "DELETE FROM _zsync_query_inactive WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    Ok(())
}

/// Remove every durable client group and query-membership record owned by
/// `user_id`. The caller must wrap this in a transaction.
pub fn forget_user(db: &mut dyn SyncDb, user_id: &str) -> Result<usize, EngineError> {
    if !table_exists(db, "_zsync_clients")? {
        return Ok(0);
    }
    let groups: Vec<String> = db
        .query(
            "SELECT DISTINCT clientGroupID FROM _zsync_clients WHERE userID = ? ORDER BY clientGroupID",
            &[text(user_id)],
        )?
        .into_iter()
        .filter_map(|row| match row.get("clientGroupID") {
            Some(SqlValue::Text(group)) => Some(group.clone()),
            _ => None,
        })
        .collect();
    if groups.is_empty() {
        return Ok(0);
    }
    let has_seen = table_exists(db, "_zsync_client_group_seen")?;
    let has_query_meta = table_exists(db, "_zsync_query_meta")?;
    let has_wake_keys = has_query_meta && table_exists(db, "_zsync_wake_keys")?;
    for group in &groups {
        let g = [text(group)];
        if has_seen {
            db.exec(
                "DELETE FROM _zsync_client_group_seen WHERE clientGroupID = ?",
                &g,
            )?;
        }
        if has_query_meta {
            for table in [
                "_zsync_query_rows",
                "_zsync_row_refs",
                "_zsync_query_state",
                "_zsync_query_inactive",
                "_zsync_queries",
                "_zsync_desires",
                "_zsync_query_ack",
                "_zsync_query_transform_group",
                "_zsync_query_transform_client",
            ] {
                db.exec(&format!("DELETE FROM {table} WHERE clientGroupID = ?"), &g)?;
            }
        }
        if has_wake_keys {
            db.exec("DELETE FROM _zsync_wake_keys WHERE clientGroupID = ?", &g)?;
        }
        db.exec("DELETE FROM _zsync_clients WHERE clientGroupID = ?", &g)?;
    }
    Ok(groups.len())
}

// invalidate durable group state only when the server-owned group version
// changes. the return value is narrower: this replica's local query state needs
// a clear, including when a new client joins a group already on this version.
pub(crate) fn prepare_transform_version(
    db: &mut dyn SyncDb,
    group: &str,
    client: &str,
    version: i64,
) -> Result<bool, EngineError> {
    let group_rows = db.query(
        "SELECT CAST(version AS TEXT) AS v FROM _zsync_query_transform_group
         WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    let group_version =
        group_rows
            .first()
            .and_then(|row| row.get("v"))
            .and_then(|value| match value {
                SqlValue::Text(value) => value.parse::<i64>().ok(),
                _ => None,
            });

    if group_version != Some(version) {
        if group_version.is_some() {
            // keep per-client desires until each client checks in so qpull can
            // acknowledge targeted dels. a gotQueries clear drops Zero's local
            // named-query mapping and leaves correctly returned rows invisible.
            db.exec(
                "DELETE FROM _zsync_queries WHERE clientGroupID = ?",
                &[text(group)],
            )?;
            super::wake::forget_query(db, group, None)?;
            reset_group(db, group)?;
        }
        db.exec(
            "INSERT INTO _zsync_query_transform_group (clientGroupID, version) VALUES (?, ?)
             ON CONFLICT (clientGroupID) DO UPDATE SET version = excluded.version",
            &[text(group), SqlValue::Integer(version)],
        )?;
    }

    let client_rows = db.query(
        "SELECT CAST(version AS TEXT) AS v FROM _zsync_query_transform_client
         WHERE clientGroupID = ? AND clientID = ?",
        &[text(group), text(client)],
    )?;
    let client_version = client_rows
        .first()
        .and_then(|row| row.get("v"))
        .and_then(|value| match value {
            SqlValue::Text(value) => value.parse::<i64>().ok(),
            _ => None,
        });
    let reset_client_store = client_version != Some(version);
    if reset_client_store {
        db.exec(
            "INSERT INTO _zsync_query_transform_client (clientGroupID, clientID, version)
             VALUES (?, ?, ?)
             ON CONFLICT (clientGroupID, clientID) DO UPDATE SET version = excluded.version",
            &[text(group), text(client), SqlValue::Integer(version)],
        )?;
    }
    Ok(reset_client_store)
}

// canonicalize a change-log pk (json_object text) to the membership key form.
// an unknown table has no spec to order by, so its rows are skipped rather than
// keyed under a build-dependent encoding.
pub(crate) fn canonical_pk_text(tables: &Tables, table: &str, pk_text: &str) -> Option<String> {
    let spec = tables.get(table)?;
    Some(crate::value::canonical_pk_text(spec, pk_text))
}

struct ActiveQuery {
    hash: String,
    // parsed once here: every pull used to re-parse each query's stored JSON
    // two or three times (validate, recompute, narrow), which is pure CPU per
    // long-poll on a many-query group.
    ast: Ast,
    ast_text: String,
    transform_version: i64,
    root_table: String,
    deps: Vec<String>,
    desired: bool,
    // false when the client asked for ttl 0
    retain_inactive: bool,
    // the watermark a recompute first found this query undesired at
    inactive_since: Option<i64>,
}

const MAX_BOUNDARY_CACHE_ENTRIES: usize = 2048;
const BOUNDARY_TAIL_CAP: usize = 16;

#[derive(Clone, Debug)]
struct TailEntry {
    pk: String,
    vals: Vec<SqlValue>,
}

#[derive(Clone, Debug)]
struct CachedBoundary {
    watermark: i64,
    ast_text: String,
    transform_version: i64,
    // contiguous suffix of the sorted LIMIT N result in ascending query order;
    // non-empty, with tail.last() being the exact Nth (boundary) row.
    tail: Vec<TailEntry>,
}

const MAX_VALIDATED_GROUPS: usize = 256;

const MAX_VALIDATED_GROUPS_PER_GEN: usize = MAX_VALIDATED_GROUPS / 2;

/// Per-DO in-memory cache of the Nth (boundary) sort key for full simple LIMIT
/// queries, plus groups whose desired queries are already computed and validated
/// against the current schema. Keeps steady pulls O(|changed|) and unchanged
/// pulls O(1) with zero extra SQLite writes. Hosts must clear it on transaction
/// rollback, snapshot cutover, invalidation, or user erasure.
#[derive(Clone, Debug, Default)]
pub struct BoundaryCache {
    entries: BTreeMap<(String, String), CachedBoundary>,
    validated_schema: Option<u128>,
    validated_groups: BTreeSet<String>,
    validated_previous: BTreeSet<String>,
}

impl BoundaryCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.validated_schema = None;
        self.validated_groups.clear();
        self.validated_previous.clear();
    }

    pub fn clear_group(&mut self, group: &str) {
        self.entries.retain(|(g, _), _| g != group);
        self.validated_groups.remove(group);
        self.validated_previous.remove(group);
    }

    fn insert_validated_current(&mut self, group: &str) {
        if self.validated_groups.len() >= MAX_VALIDATED_GROUPS_PER_GEN {
            self.validated_previous = std::mem::take(&mut self.validated_groups);
        }
        self.validated_groups.insert(group.to_string());
    }

    pub(crate) fn is_group_validated(&mut self, group: &str, schema_fp: u128) -> bool {
        if self.validated_schema != Some(schema_fp) {
            return false;
        }
        if self.validated_groups.contains(group) {
            return true;
        }
        if self.validated_previous.remove(group) {
            self.insert_validated_current(group);
            return true;
        }
        false
    }

    pub(crate) fn mark_group_validated(&mut self, group: &str, schema_fp: u128) {
        if self.validated_schema != Some(schema_fp) {
            self.validated_groups.clear();
            self.validated_previous.clear();
            self.validated_schema = Some(schema_fp);
        }
        if self.validated_groups.contains(group) {
            return;
        }
        self.validated_previous.remove(group);
        self.insert_validated_current(group);
    }

    pub(crate) fn invalidate_group_validation(&mut self, group: &str) {
        self.validated_groups.remove(group);
        self.validated_previous.remove(group);
    }

    fn get(&self, group: &str, hash: &str) -> Option<&CachedBoundary> {
        self.entries.get(&(group.to_string(), hash.to_string()))
    }

    fn set(&mut self, group: &str, hash: &str, entry: CachedBoundary) {
        let key = (group.to_string(), hash.to_string());
        if !self.entries.contains_key(&key) && self.entries.len() >= MAX_BOUNDARY_CACHE_ENTRIES {
            // drop one arbitrary oldest-key entry to stay strictly bounded
            if let Some(first) = self.entries.keys().next().cloned() {
                self.entries.remove(&first);
            }
        }
        self.entries.insert(key, entry);
    }

    fn remove(&mut self, group: &str, hash: &str) {
        self.entries.remove(&(group.to_string(), hash.to_string()));
    }
}

// ordering terms for a simple query: its orderBy columns plus pk tie-breaker ASC,
// matching compile::order_by_terms so boundary comparisons agree with SQLite.
fn query_order_spec<'a>(ast: &'a Ast, spec: &'a TableSpec) -> Vec<(&'a str, bool)> {
    let mut parts: Vec<(&'a str, bool)> = Vec::new();
    let mut seen: BTreeSet<&'a str> = BTreeSet::new();
    for OrderPart { column, desc } in &ast.order_by {
        seen.insert(column.as_str());
        parts.push((column.as_str(), *desc));
    }
    for pk in &spec.primary_key {
        if !seen.contains(pk.as_str()) {
            parts.push((pk.as_str(), false));
        }
    }
    parts
}

fn boundary_values_for_row(ast: &Ast, spec: &TableSpec, row: &Row) -> Option<Vec<SqlValue>> {
    let mut vals = Vec::new();
    for (col, _) in query_order_spec(ast, spec) {
        let val = row.get(col).unwrap_or(&SqlValue::Null);
        match val {
            SqlValue::Real(f) if !f.is_finite() => return None,
            SqlValue::Blob(_) => return None,
            _ => vals.push(val.clone()),
        }
    }
    Some(vals)
}

// SQLite BINARY ordering across storage classes (NULL < Integer/Real < Text < Blob).
// Returns None on mixed Integer/Real, Blob, or NaN so callers fall back safely.
fn compare_sqlite_value(a: &SqlValue, b: &SqlValue) -> Option<Ordering> {
    fn class_rank(v: &SqlValue) -> u8 {
        match v {
            SqlValue::Null => 0,
            SqlValue::Integer(_) | SqlValue::Real(_) => 1,
            SqlValue::Text(_) => 2,
            SqlValue::Blob(_) => 3,
        }
    }
    let ra = class_rank(a);
    let rb = class_rank(b);
    if ra != rb {
        return Some(ra.cmp(&rb));
    }
    match (a, b) {
        (SqlValue::Null, SqlValue::Null) => Some(Ordering::Equal),
        (SqlValue::Integer(x), SqlValue::Integer(y)) => Some(x.cmp(y)),
        (SqlValue::Real(x), SqlValue::Real(y)) => {
            if x.is_nan() || y.is_nan() {
                None
            } else {
                x.partial_cmp(y)
            }
        }
        (SqlValue::Text(x), SqlValue::Text(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        _ => None,
    }
}

fn compare_row_to_boundary(
    row: &Row,
    boundary_vals: &[SqlValue],
    order_spec: &[(&str, bool)],
) -> Option<Ordering> {
    for ((col, desc), bval) in order_spec.iter().zip(boundary_vals.iter()) {
        let rval = row.get(col).unwrap_or(&SqlValue::Null);
        let ord = compare_sqlite_value(rval, bval)?;
        let directed = if *desc { ord.reverse() } else { ord };
        if directed != Ordering::Equal {
            return Some(directed);
        }
    }
    Some(Ordering::Equal)
}

// every query registered for the group: the ones a client desires and the
// undesired ones still retained, driven from the queries table (one row per
// query) with an EXISTS probe per query into desires. the old desires-driven
// JOIN walked every client's every desire (clients x queries scanned per pull);
// the probe touches one index row per query instead. _zsync_queries rows are
// unique by primary key, so no DISTINCT is needed.
// an undesired query whose stored AST no longer parses is returned by hash
// alone, to be dropped: nothing consumes it, so it must not fail the pull.
fn active_queries(
    db: &mut dyn SyncDb,
    group: &str,
) -> Result<(Vec<ActiveQuery>, Vec<String>), EngineError> {
    let rows = db.query(
        "SELECT q.hash AS hash, q.ast AS ast, q.rootTable AS rootTable, q.deps AS deps,
           CAST(q.transformVersion AS TEXT) AS tv,
           EXISTS (
             SELECT 1 FROM _zsync_desires d
             WHERE d.clientGroupID = q.clientGroupID AND d.hash = q.hash
           ) AS desired,
           q.retainInactive AS retainInactive,
           i.since AS since
         FROM _zsync_queries q
         LEFT JOIN _zsync_query_inactive i
           ON i.clientGroupID = q.clientGroupID AND i.hash = q.hash
         WHERE q.clientGroupID = ?",
        &[text(group)],
    )?;
    let mut out = Vec::new();
    let mut broken = Vec::new();
    for row in &rows {
        let hash = str_col(row.get("hash"))?;
        let ast_text = str_col(row.get("ast"))?;
        let root_table = str_col(row.get("rootTable"))?;
        let transform_version = match row.get("tv") {
            Some(SqlValue::Text(s)) => s.parse::<i64>().unwrap_or(0),
            _ => 0,
        };
        let deps: Vec<String> =
            serde_json::from_str(&str_col(row.get("deps"))?).unwrap_or_default();
        let desired = row.get("desired") == Some(&SqlValue::Integer(1));
        let ast = serde_json::from_str::<Value>(&ast_text)
            .map_err(|e| EngineError::internal(format!("stored query ast is not json: {e}")))
            .and_then(|ast_json| parse_ast(&ast_json));
        let ast = match ast {
            Ok(ast) => ast,
            Err(_) if !desired => {
                broken.push(hash);
                continue;
            }
            Err(error) => return Err(error),
        };
        out.push(ActiveQuery {
            hash,
            ast,
            ast_text,
            transform_version,
            root_table,
            deps,
            desired,
            retain_inactive: row.get("retainInactive") == Some(&SqlValue::Integer(1)),
            inactive_since: match row.get("since") {
                Some(SqlValue::Integer(v)) => Some(*v),
                _ => None,
            },
        });
    }
    Ok((out, broken))
}

pub(crate) fn validate_active_queries(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
) -> Result<(), EngineError> {
    validate_queries(tables, &active_queries(db, group)?.0)
}

// only a desired query can fail a pull; an undesired one that stops validating
// is dropped instead (retire_inactive_queries).
fn validate_queries(tables: &Tables, queries: &[ActiveQuery]) -> Result<(), EngineError> {
    for query in queries.iter().filter(|query| query.desired) {
        super::opacity::validate_encrypted_column_usage(tables, &query.ast)?;
    }
    Ok(())
}

// the set of query hashes already computed at least once for the group, with
// the cached root member count for simple queries (None when unknown or inapplicable).
fn read_query_state(
    db: &mut dyn SyncDb,
    group: &str,
) -> Result<BTreeMap<String, Option<i64>>, EngineError> {
    let rows = db.query(
        "SELECT hash, CAST(rootCount AS TEXT) AS rc FROM _zsync_query_state WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    let mut out = BTreeMap::new();
    for r in &rows {
        if let Ok(hash) = str_col(r.get("hash")) {
            let count = match r.get("rc") {
                Some(SqlValue::Text(s)) => s.parse::<i64>().ok(),
                _ => None,
            };
            out.insert(hash, count);
        }
    }
    Ok(out)
}

fn set_query_state(
    db: &mut dyn SyncDb,
    group: &str,
    hash: &str,
    root_count: Option<i64>,
) -> Result<(), EngineError> {
    let count = root_count.map(SqlValue::Integer).unwrap_or(SqlValue::Null);
    db.exec(
        "INSERT INTO _zsync_query_state (clientGroupID, hash, rootCount) VALUES (?, ?, ?)
         ON CONFLICT (clientGroupID, hash) DO UPDATE SET rootCount = excluded.rootCount
         WHERE rootCount IS NOT excluded.rootCount",
        &[text(group), text(hash), count],
    )?;
    Ok(())
}

// only the durable root keys intersecting `keys`, for O(|changed|) delta updates.
fn read_query_row_keys_subset(
    db: &mut dyn SyncDb,
    group: &str,
    hash: &str,
    table: &str,
    keys: &[&str],
) -> Result<BTreeSet<String>, EngineError> {
    let mut out = BTreeSet::new();
    let chunk_size = SQL_BIND_LIMIT - 3;
    for chunk in keys.chunks(chunk_size) {
        let mut params = Vec::with_capacity(3 + chunk.len());
        params.push(text(group));
        params.push(text(hash));
        params.push(text(table));
        params.extend(chunk.iter().map(|&pk| text(pk)));
        for row in db.query(
            &format!(
                "SELECT rowPk FROM _zsync_query_rows
                 WHERE clientGroupID = ? AND hash = ? AND rowTable = ? AND rowPk IN ({})",
                vec!["?"; chunk.len()].join(", "),
            ),
            &params,
        )? {
            if let Ok(pk) = str_col(row.get("rowPk")) {
                out.insert(pk);
            }
        }
    }
    Ok(out)
}

fn has_any_subqueries(ast: &Ast) -> bool {
    let mut subs = Vec::new();
    all_subqueries(ast, &mut subs);
    !subs.is_empty()
}

fn pk_pool_json(spec: &TableSpec, keys: &[&str]) -> String {
    let pool: Vec<Value> = keys
        .iter()
        .map(|key| {
            let pk: Value = serde_json::from_str(key).unwrap_or(Value::Null);
            Value::Array(
                spec.primary_key
                    .iter()
                    .map(|col| pk.get(col).cloned().unwrap_or(Value::Null))
                    .collect(),
            )
        })
        .collect();
    Value::Array(pool).to_string()
}

fn str_col(v: Option<&SqlValue>) -> Result<String, EngineError> {
    match v {
        Some(SqlValue::Text(s)) => Ok(s.clone()),
        _ => Err(EngineError::internal("expected a text column")),
    }
}

// a query's durable member rows, as (rowTable, rowPk) keys (a query with
// related output has members in more than one table)
fn read_query_row_keys(
    db: &mut dyn SyncDb,
    group: &str,
    hash: &str,
) -> Result<BTreeSet<(String, String)>, EngineError> {
    let rows = db.query(
        "SELECT rowTable, rowPk FROM _zsync_query_rows WHERE clientGroupID = ? AND hash = ?",
        &[text(group), text(hash)],
    )?;
    let mut out = BTreeSet::new();
    for r in &rows {
        if let (Ok(t), Ok(pk)) = (str_col(r.get("rowTable")), str_col(r.get("rowPk"))) {
            out.insert((t, pk));
        }
    }
    Ok(out)
}

// Is this row currently delivered to this client group?
//
// The authorization fact behind a realtime field subscription. It is the SAME
// durable membership the group's transformed Zero queries produced, so a
// subscriber can never reach a row its queries did not already authorize, and
// no second permission language appears alongside Zero's.
//
// `pk` is the row's primary key as a JSON object; it is canonicalized here so a
// caller may pass columns in any order (a realtime topic key arrives from a
// client, where object key order is whatever the caller's literal used).
//
// A false answer is not necessarily a denial. During the optimistic-row race
// the client legitimately holds a row from its own mutation that the server has
// not recorded membership for yet, so a host answers that subscription pending
// and the client retries after its next pull.
pub fn row_membership(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    table: &str,
    pk: &Value,
) -> Result<bool, EngineError> {
    let Some(spec) = tables.get(table) else {
        return Ok(false);
    };
    let key = canonical_pk(spec, pk);
    Ok(read_ref(db, group, table, &key)? > 0)
}

// Does this client group belong to this user? Checked before membership so a
// caller cannot borrow another user's group id to read its rows.
pub fn group_belongs_to_user(
    db: &mut dyn SyncDb,
    group: &str,
    user_id: &str,
) -> Result<bool, EngineError> {
    let rows = db.query(
        "SELECT DISTINCT userID FROM _zsync_clients WHERE clientGroupID = ?",
        &[text(group)],
    )?;
    if rows.is_empty() {
        return Ok(false);
    }
    Ok(rows.iter().all(|row| match row.get("userID") {
        Some(SqlValue::Text(owner)) => owner == user_id,
        // a client row with no owner yet was claimed by this pull path already;
        // treat it as unowned rather than as belonging to everyone
        _ => false,
    }))
}

fn read_ref(db: &mut dyn SyncDb, group: &str, table: &str, pk: &str) -> Result<i64, EngineError> {
    let rows = db.query(
        "SELECT CAST(refcount AS TEXT) AS c FROM _zsync_row_refs
         WHERE clientGroupID = ? AND rowTable = ? AND rowPk = ?",
        &[text(group), text(table), text(pk)],
    )?;
    match rows.first().and_then(|r| r.get("c")) {
        Some(SqlValue::Text(s)) => Ok(s.parse().unwrap_or(0)),
        _ => Ok(0),
    }
}

// current refcounts for a set of (table, pk) keys in tiled row-value-IN
// reads: one statement per ~49 keys instead of one point lookup per key.
// missing keys read 0, exactly like read_ref.
fn batch_read_refs(
    db: &mut dyn SyncDb,
    group: &str,
    keys: &BTreeSet<(String, String)>,
) -> Result<BTreeMap<(String, String), i64>, EngineError> {
    let mut out: BTreeMap<(String, String), i64> = BTreeMap::new();
    let ordered: Vec<&(String, String)> = keys.iter().collect();
    for chunk in ordered.chunks((SQL_BIND_LIMIT - 1) / 2) {
        let mut params = Vec::with_capacity(1 + chunk.len() * 2);
        params.push(text(group));
        for (table, pk) in chunk {
            params.extend([text(table), text(pk)]);
        }
        for row in db.query(
            &format!(
                "SELECT rowTable, rowPk, CAST(refcount AS TEXT) AS c FROM _zsync_row_refs
                 WHERE clientGroupID = ? AND (rowTable, rowPk) IN ({})",
                vec!["(?, ?)"; chunk.len()].join(", "),
            ),
            &params,
        )? {
            let table = str_col(row.get("rowTable"))?;
            let pk = str_col(row.get("rowPk"))?;
            let count = match row.get("c") {
                Some(SqlValue::Text(s)) => s.parse().unwrap_or(0),
                _ => 0,
            };
            out.insert((table, pk), count);
        }
    }
    Ok(out)
}

// apply refcount changes, stamping membership transitions with the watermark
// that observed them. positive -> 0 keeps the row as a tombstone carrying
// removedVersion instead of deleting it, and 0 -> positive stamps addedVersion
// (clearing any tombstone), so a later pull from another client of the group
// can replay the transition against its own cookie. one multi-row upsert per
// ~16 rows instead of a read plus a write per row; each entry is (table, pk,
// new refcount, removedVersion-or-null). the caller never submits a row
// staying non-positive (no row and no arrival, or a tombstone staying one):
// writing one would corrupt tombstone replay.
//
// the CASEs derive the three outcomes from the conflicting row: a live row
// keeps its addedVersion, a revived one takes the new addedVersion and clears
// the tombstone, and a departure stamps removedVersion. a plain insert takes
// the excluded row whole, which is always an arrival (a non-positive never
// reaches an insert).
fn batch_apply_refs(
    db: &mut dyn SyncDb,
    group: &str,
    version: i64,
    writes: &[(String, String, i64, Option<i64>)],
) -> Result<(), EngineError> {
    for chunk in writes.chunks(SQL_BIND_LIMIT / 6) {
        let mut params = Vec::with_capacity(chunk.len() * 6);
        for (table, pk, count, removed) in chunk {
            params.extend([
                text(group),
                text(table),
                text(pk),
                SqlValue::Text(count.to_string()),
                SqlValue::Integer(version),
                match removed {
                    Some(v) => SqlValue::Integer(*v),
                    None => SqlValue::Null,
                },
            ]);
        }
        db.exec(
            &format!(
                "INSERT INTO _zsync_row_refs
                   (clientGroupID, rowTable, rowPk, refcount, addedVersion, removedVersion)
                 VALUES {}
                 ON CONFLICT (clientGroupID, rowTable, rowPk) DO UPDATE SET
                   refcount = excluded.refcount,
                   addedVersion = CASE WHEN _zsync_row_refs.refcount <= 0
                     THEN excluded.addedVersion ELSE _zsync_row_refs.addedVersion END,
                   removedVersion = CASE WHEN excluded.refcount <= 0
                     THEN excluded.removedVersion ELSE NULL END",
                vec!["(?, ?, ?, ?, ?, ?)"; chunk.len()].join(", "),
            ),
            &params,
        )?;
    }
    Ok(())
}

// the correlated subqueries whose rows a stock client needs to reproduce the
// query locally: every related-OUTPUT subquery, plus every positive
// correlated-EXISTS FILTER subquery. the client re-runs the whole query against
// its synced rows, so it must have the member rows that make each EXISTS true;
// without them its local EXISTS is false and the query collapses to empty.
// NOT EXISTS is skipped: a matching parent has no matching child by definition,
// so there are no rows to sync, and the client re-runs over the matching parent
// set the server already sent.
fn dependent_subqueries(ast: &Ast) -> Vec<&CorrelatedSubquery> {
    let mut subs: Vec<&CorrelatedSubquery> = Vec::new();
    if let Some(cond) = &ast.where_ {
        collect_positive_exists(cond, &mut subs);
    }
    for rel in &ast.related {
        subs.push(rel);
    }
    subs
}

fn collect_positive_exists<'a>(cond: &'a Condition, out: &mut Vec<&'a CorrelatedSubquery>) {
    match cond {
        Condition::Exists {
            negated: false,
            related,
        } => out.push(related),
        Condition::Exists { negated: true, .. } | Condition::Simple { .. } => {}
        Condition::And(conds) | Condition::Or(conds) => {
            for c in conds {
                collect_positive_exists(c, out);
            }
        }
    }
}

// walk a query's dependent subtree (related output + positive-EXISTS filter
// subqueries), adding every correlated child (and grandchild, recursively) row
// to the query's live member set. `parent_rows` are the rows of the parent
// row-set at this level; each dependent subquery is correlated to their
// distinct keys and its own rows become the parents for the next level down.
#[allow(clippy::too_many_arguments)]
fn collect_dependent_rows(
    db: &mut dyn SyncDb,
    tables: &Tables,
    parent_rows: &[Row],
    parent_table: &str,
    ast: &Ast,
    live: &mut BTreeSet<(String, String)>,
    values: &mut BTreeMap<(String, String), Row>,
    isolate_errors: bool,
) -> Result<(), EngineError> {
    for sub in dependent_subqueries(ast) {
        let mut seen = BTreeSet::new();
        let keys: Vec<Vec<SqlValue>> = parent_rows
            .iter()
            .filter_map(|row| {
                sub.parent_field
                    .iter()
                    .map(|field| row.get(field).filter(|v| **v != SqlValue::Null).cloned())
                    .collect::<Option<Vec<_>>>()
            })
            .filter(|key| seen.insert(format!("{key:?}")))
            .collect();
        if keys.is_empty() {
            continue;
        }
        let child_spec = tables.get(&sub.subquery.table).ok_or_else(|| {
            EngineError::internal(format!(
                "dependent child table '{}' missing",
                sub.subquery.table
            ))
        })?;
        let mut child_rows = Vec::new();
        for cr in compile_related_of(parent_table, sub, &keys, tables, SQL_BIND_LIMIT)? {
            child_rows.extend(query_member_rows(
                db,
                child_spec,
                &cr.sql,
                &cr.params,
                isolate_errors,
            )?);
        }
        collect_dependent_rows(
            db,
            tables,
            &child_rows,
            &sub.subquery.table,
            &sub.subquery,
            live,
            values,
            isolate_errors,
        )?;
        for row in child_rows {
            let key = canonical_pk(child_spec, &raw_pk(child_spec, &row));
            live.insert((sub.subquery.table.clone(), key.clone()));
            values.insert((sub.subquery.table.clone(), key), row);
        }
    }
    Ok(())
}

// every subquery of `ast` below its root, at any depth: EXISTS filters and
// related output alike
fn all_subqueries<'a>(ast: &'a Ast, out: &mut Vec<&'a CorrelatedSubquery>) {
    fn walk<'a>(cond: &'a Condition, out: &mut Vec<&'a CorrelatedSubquery>) {
        match cond {
            Condition::Exists { related, .. } => {
                out.push(related);
                all_subqueries(&related.subquery, out);
            }
            Condition::And(conds) | Condition::Or(conds) => {
                conds.iter().for_each(|c| walk(c, out));
            }
            Condition::Simple { .. } => {}
        }
    }
    if let Some(cond) = &ast.where_ {
        walk(cond, out);
    }
    for rel in &ast.related {
        out.push(rel);
        all_subqueries(&rel.subquery, out);
    }
}

// where a touched row of `table` sits in a query below its root: the root's
// direct related outputs keyed by the root's whole primary key, or None when the
// table also sits anywhere else (an EXISTS filter, a deeper level), where a
// touched row's effect on membership is not cheaply localized
fn keyed_children<'a>(
    ast: &'a Ast,
    root_pk: &[String],
    table: &str,
) -> Option<Vec<&'a CorrelatedSubquery>> {
    let mut subs = Vec::new();
    all_subqueries(ast, &mut subs);
    let occurrences = subs.iter().filter(|s| s.subquery.table == table).count();
    let keyed: Vec<_> = ast
        .related
        .iter()
        .filter(|rel| {
            rel.subquery.table == table
                && rel.parent_field.len() == root_pk.len()
                && root_pk.iter().all(|col| rel.parent_field.contains(col))
        })
        .collect();
    (keyed.len() == occurrences).then_some(keyed)
}

// the hashes among `hashes` holding any of `keys` (canonical pks of `table`)
fn member_hashes(
    db: &mut dyn SyncDb,
    group: &str,
    table: &str,
    hashes: &[&str],
    keys: &[String],
) -> Result<BTreeSet<String>, EngineError> {
    let mut out = BTreeSet::new();
    let budget = SQL_BIND_LIMIT - 2;
    for hash_chunk in hashes.chunks(budget / 2) {
        for key_chunk in keys.chunks(budget - hash_chunk.len()) {
            let mut params = vec![text(group), text(table)];
            params.extend(hash_chunk.iter().map(|h| text(*h)));
            params.extend(key_chunk.iter().map(|k| text(k.as_str())));
            for row in db.query(
                &format!(
                    "SELECT DISTINCT hash FROM _zsync_query_rows
                     WHERE clientGroupID = ? AND rowTable = ?
                       AND hash IN ({}) AND rowPk IN ({})",
                    vec!["?"; hash_chunk.len()].join(", "),
                    vec!["?"; key_chunk.len()].join(", "),
                ),
                &params,
            )? {
                out.insert(str_col(row.get("hash"))?);
            }
        }
    }
    Ok(out)
}

// touched rows of a related-output child table, narrowed per query: a touched
// child row can change a query's membership only if it is already a member
// (it may leave, or its data changed) or it now correlates to a member parent
// (it may enter that parent's window). a part streamed into one message
// otherwise recomputed every thread query holding any message, each reading
// all its messages' parts. the correlation is read once per (table, keys) and
// mapped to the parent's member key, so the check is a few index probes.
fn related_child_relevance(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    checks: &[(&ActiveQuery, &str, &CorrelatedSubquery)],
    changed: &BTreeMap<&str, Vec<&str>>,
) -> Result<BTreeSet<String>, EngineError> {
    let mut relevant = BTreeSet::new();
    let mut by_table: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (q, table, _) in checks {
        by_table.entry(table).or_default().push(q.hash.as_str());
    }
    for (table, hashes) in by_table {
        let keys: Vec<String> = changed[table].iter().map(|k| k.to_string()).collect();
        relevant.extend(member_hashes(db, group, table, &hashes, &keys)?);
    }
    // the remaining queries, grouped by (root, child table, correlation): the
    // touched child rows' correlation values are read once per group and probed
    // as the root's member keys
    type Correlation<'a> = (&'a str, &'a str, &'a [String], &'a [String]);
    let mut groups: BTreeMap<Correlation<'_>, Vec<&str>> = BTreeMap::new();
    for (q, table, rel) in checks {
        if !relevant.contains(&q.hash) {
            groups
                .entry((&q.root_table, table, &rel.child_field, &rel.parent_field))
                .or_default()
                .push(q.hash.as_str());
        }
    }
    for ((root, table, child_field, parent_field), hashes) in groups {
        let root_spec = tables
            .get(root)
            .ok_or_else(|| EngineError::internal("narrowed query root table missing"))?;
        let child_spec = tables
            .get(table)
            .ok_or_else(|| EngineError::internal("narrowed child table missing"))?;
        let physical = |col: &str| {
            tables
                .physical_column(table, col)
                .map(quote_ident)
                .ok_or_else(|| EngineError::internal(format!("column '{table}.{col}' missing")))
        };
        let projection = child_field
            .iter()
            .zip(parent_field)
            .map(|(cf, pf)| Ok(format!("{} AS {}", physical(cf)?, quote_ident(pf))))
            .collect::<Result<Vec<_>, EngineError>>()?
            .join(", ");
        let pk_cols = child_spec
            .primary_key
            .iter()
            .map(|col| physical(col))
            .collect::<Result<Vec<_>, EngineError>>()?;
        let (lhs, hole) = if pk_cols.len() == 1 {
            (pk_cols[0].clone(), "?".to_string())
        } else {
            (
                format!("({})", pk_cols.join(", ")),
                format!("({})", vec!["?"; pk_cols.len()].join(", ")),
            )
        };
        let physical_table = quote_ident(
            tables
                .physical_name(table)
                .ok_or_else(|| EngineError::internal("narrowed child table missing"))?,
        );
        let mut parents = BTreeSet::new();
        for key_chunk in changed[table].chunks(SQL_BIND_LIMIT / pk_cols.len()) {
            let mut params = Vec::new();
            for key in key_chunk {
                let pk: Value = serde_json::from_str(key).unwrap_or(Value::Null);
                params.extend(
                    child_spec
                        .primary_key
                        .iter()
                        .map(|col| json_pk_to_sql(pk.get(col))),
                );
            }
            for row in db.query(
                &format!(
                    "SELECT {projection} FROM {physical_table} WHERE {lhs} IN ({})",
                    vec![hole.as_str(); key_chunk.len()].join(", ")
                ),
                &params,
            )? {
                if parent_field
                    .iter()
                    .all(|pf| !matches!(row.get(pf), Some(SqlValue::Null) | None))
                {
                    parents.insert(canonical_pk(root_spec, &raw_pk(root_spec, &row)));
                }
            }
        }
        let parents: Vec<String> = parents.into_iter().collect();
        relevant.extend(member_hashes(db, group, root, &hashes, &parents)?);
    }
    Ok(relevant)
}

// a recomputed query's root rows from its current root members and its
// touched root rows alone, when that provably equals evaluating it over the
// whole table; None when it does not. a project-wide feed (`projectId = ?
// ORDER BY createdAt LIMIT 200`) otherwise re-read and sorted every row of the
// table on each new event, since every row of a project namespace matches the
// projectId index the planner picks.
//
// every row outside the pool is unchanged since the membership was exact, and
// so is every filter table (an untouched EXISTS subtree). without a limit, a
// row is a member exactly when it matches, so the matching pool is the answer.
// with a limit n, a window that held fewer than n rows had no matching row
// outside it. a full window's outside rows all rank below its unchanged
// members; the pool's top n is exact when it pushed the lowest unchanged
// member out or ends on it, and otherwise (a touched row ranks last, or rows
// left) an outside row might belong.
fn pooled_root_rows(
    db: &mut dyn SyncDb,
    tables: &Tables,
    spec: &TableSpec,
    ast: &Ast,
    durable: &BTreeSet<(String, String)>,
    touched: &BTreeMap<&str, Vec<&str>>,
    isolate_errors: bool,
) -> Result<Option<Vec<Row>>, EngineError> {
    if ast.start.is_some() {
        return Ok(None);
    }
    let mut subs = Vec::new();
    all_subqueries(ast, &mut subs);
    if subs.iter().any(|s| s.subquery.table == ast.table) {
        return Ok(None);
    }
    let mut filters = Vec::new();
    if let Some(cond) = &ast.where_ {
        collect_exists(cond, &mut filters);
    }
    for sub in filters {
        let mut tree = vec![sub];
        all_subqueries(&sub.subquery, &mut tree);
        if tree
            .iter()
            .any(|s| touched.contains_key(s.subquery.table.as_str()))
        {
            return Ok(None);
        }
    }
    let members: BTreeSet<&str> = durable
        .iter()
        .filter(|(table, _)| table == &ast.table)
        .map(|(_, pk)| pk.as_str())
        .collect();
    let changed: BTreeSet<&str> = touched
        .get(ast.table.as_str())
        .map(|keys| keys.iter().copied().collect())
        .unwrap_or_default();
    let pool: Vec<Value> = members
        .union(&changed)
        .map(|key| {
            let pk: Value = serde_json::from_str(key).unwrap_or(Value::Null);
            Value::Array(
                spec.primary_key
                    .iter()
                    .map(|col| pk.get(col).cloned().unwrap_or(Value::Null))
                    .collect(),
            )
        })
        .collect();
    let compiled = super::compile::compile_over(ast, tables, Some(Value::Array(pool).to_string()))?;
    let rows = query_member_rows(db, spec, &compiled.sql, &compiled.params, isolate_errors)?;
    let Some(limit) = ast.limit else {
        return Ok(Some(rows));
    };
    if (members.len() as i64) < limit {
        return Ok(Some(rows));
    }
    let unchanged: BTreeSet<&str> = members.difference(&changed).copied().collect();
    let ranked: Vec<String> = rows
        .iter()
        .map(|row| canonical_pk(spec, &raw_pk(spec, row)))
        .collect();
    let kept = ranked
        .iter()
        .filter(|key| unchanged.contains(key.as_str()))
        .count();
    let exact = !unchanged.is_empty()
        && ranked.len() as i64 == limit
        && (kept < unchanged.len()
            || ranked
                .last()
                .is_some_and(|key| unchanged.contains(key.as_str())));
    Ok(exact.then_some(rows))
}

fn collect_exists<'a>(cond: &'a Condition, out: &mut Vec<&'a CorrelatedSubquery>) {
    match cond {
        Condition::Exists { related, .. } => out.push(related),
        Condition::And(conds) | Condition::Or(conds) => {
            conds.iter().for_each(|c| collect_exists(c, out));
        }
        Condition::Simple { .. } => {}
    }
}

// touched-pk narrowing, batched over every narrowable query at once: a pull
// that missed another client's writes since its cookie must test each touched
// row against each query on its table. per query that was two statements (a
// membership check plus a predicate probe), so a 100-query group paid ~200
// crossings to skip 99 queries. this resolves the same relevance for all of
// them in a few statements: one DISTINCT-hash membership probe per root table
// (grouped, since members are keyed by table), then one UNION ALL of tagged
// EXISTS predicate probes for the queries no membership hit.
//
// relevance per query is unchanged: a touched row in a non-root dependency
// table (an EXISTS/related child) is conservatively relevant (its effect on
// parents is not cheaply localized). a touched ROOT row is relevant only if it
// is a current member (it may leave or its data changed) or it matches the
// query predicate (it may enter, possibly shifting a limited window). so a new
// message in channel Y still probes as a non-member non-match for channel X's
// query and is skipped. returns the hashes that must recompute.
fn batched_relevance(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    candidates: &[&ActiveQuery],
    changed: &BTreeMap<&str, Vec<&str>>,
) -> Result<BTreeSet<String>, EngineError> {
    let mut relevant = BTreeSet::new();
    let mut by_table: BTreeMap<&str, Vec<&ActiveQuery>> = BTreeMap::new();
    let mut child_checks: Vec<(&ActiveQuery, &str, &CorrelatedSubquery)> = Vec::new();
    'query: for &q in candidates {
        let root_pk = &tables
            .get(&q.root_table)
            .ok_or_else(|| EngineError::internal("narrowed query root table missing"))?
            .primary_key;
        let mut checks = Vec::new();
        for table in q.deps.iter().filter(|t| changed.contains_key(t.as_str())) {
            match keyed_children(&q.ast, root_pk, table) {
                Some(children) if table == &q.root_table || !children.is_empty() => {
                    checks.extend(children.into_iter().map(|rel| (q, table.as_str(), rel)));
                }
                _ => {
                    relevant.insert(q.hash.clone());
                    continue 'query;
                }
            }
        }
        child_checks.extend(checks);
        if changed.contains_key(q.root_table.as_str()) {
            by_table.entry(&q.root_table).or_default().push(q);
        }
    }
    relevant.extend(related_child_relevance(
        db,
        tables,
        group,
        &child_checks,
        changed,
    )?);
    by_table.retain(|_, queries| {
        queries.retain(|q| !relevant.contains(&q.hash));
        !queries.is_empty()
    });
    let mut union_sql = String::new();
    let mut union_params = Vec::new();
    let mut union_terms = 0;
    let flush = |db: &mut dyn SyncDb,
                 sql: &mut String,
                 params: &mut Vec<SqlValue>,
                 relevant: &mut BTreeSet<String>|
     -> Result<(), EngineError> {
        if !sql.is_empty() {
            for row in db.query(sql, params)? {
                relevant.insert(str_col(row.get("h"))?);
            }
            sql.clear();
            params.clear();
        }
        Ok(())
    };
    for (table, mut queries) in by_table {
        let keys = &changed[table];
        // keep each hash/key tile under the DO bind cap. only unresolved
        // queries need to be checked against the next tile of changed keys.
        let budget = SQL_BIND_LIMIT - 2;
        let hash_count = queries.len();
        let key_width = if keys.len() <= budget / 2 {
            keys.len()
        } else if hash_count <= budget / 2 {
            budget - hash_count
        } else {
            let total = hash_count + keys.len();
            budget - ((budget * hash_count + total / 2) / total).clamp(1, budget - 1)
        };
        for key_chunk in keys.chunks(key_width) {
            let mut key_params: Vec<_> = key_chunk.iter().map(|&pk| text(pk)).collect();
            if queries.len() > budget - key_params.len() {
                // probe the group index once when several hash tiles would
                // otherwise have to seek the same absent keys.
                let mut params = vec![text(group), text(table)];
                params.append(&mut key_params);
                for row in db.query(
                    &format!(
                        "SELECT rowPk FROM _zsync_row_refs
                         WHERE clientGroupID = ? AND rowTable = ? AND refcount > 0
                           AND rowPk IN ({})",
                        vec!["?"; key_chunk.len()].join(", "),
                    ),
                    &params,
                )? {
                    key_params.push(text(str_col(row.get("rowPk"))?));
                }
                if key_params.is_empty() {
                    continue;
                }
            }
            let resolved_before = relevant.len();
            for hash_chunk in queries.chunks(budget - key_params.len()) {
                let mut params = vec![text(group), text(table)];
                params.extend(hash_chunk.iter().map(|q| text(q.hash.as_str())));
                params.extend(key_params.iter().cloned());
                for row in db.query(
                    &format!(
                        "SELECT DISTINCT hash FROM _zsync_query_rows
                         WHERE clientGroupID = ? AND rowTable = ?
                           AND hash IN ({}) AND rowPk IN ({})",
                        vec!["?"; hash_chunk.len()].join(", "),
                        vec!["?"; key_params.len()].join(", "),
                    ),
                    &params,
                )? {
                    relevant.insert(str_col(row.get("hash"))?);
                }
            }
            if relevant.len() != resolved_before {
                queries.retain(|q| !relevant.contains(&q.hash));
                if queries.is_empty() {
                    break;
                }
            }
        }
        if queries.is_empty() {
            continue;
        }

        // each unresolved query probes the same root keys. share decoded
        // keys and pack tagged EXISTS branches within both DO limits.
        let decoded: Vec<Value> = keys
            .iter()
            .map(|key| serde_json::from_str(key).unwrap_or(Value::Null))
            .collect();
        for q in queries {
            let probe = compile_predicate_probe(&q.ast, tables)?;
            let fixed_binds = 1 + probe.params.len();
            let per_key = probe.primary_key.len().max(1);
            let key_limit = (SQL_BIND_LIMIT.saturating_sub(fixed_binds) / per_key).max(1);
            for key_chunk in decoded.chunks(key_limit) {
                if union_terms > 0
                    && (union_params.len() + fixed_binds + key_chunk.len() * per_key
                        > SQL_BIND_LIMIT
                        || union_terms == SQL_COMPOUND_TERM_LIMIT)
                {
                    flush(db, &mut union_sql, &mut union_params, &mut relevant)?;
                    union_terms = 0;
                    if relevant.contains(&q.hash) {
                        break;
                    }
                }
                if union_terms > 0 {
                    union_sql.push_str(" UNION ALL ");
                }
                union_sql.push_str("SELECT ? AS h WHERE EXISTS (");
                union_sql.push_str(&probe.sql(key_chunk.len()));
                union_sql.push(')');
                union_params.push(text(q.hash.as_str()));
                for pk in key_chunk {
                    union_params.extend(
                        probe
                            .primary_key
                            .iter()
                            .map(|col| json_pk_to_sql(pk.get(col))),
                    );
                }
                union_params.extend(probe.params.iter().cloned());
                union_terms += 1;
            }
        }
    }
    flush(db, &mut union_sql, &mut union_params, &mut relevant)?;
    Ok(relevant)
}

// recompute every active query for the group, diff each against durable
// membership, net the per-row reference changes, and emit row puts (a row's
// first reference in the group) and dels (its last reference gone). `changed`
// carries the (table, pk) touched since the client's cookie so a row whose DATA
// changed but whose membership did not is re-emitted with its current value.
// direct-recompute entry for tests and tooling; handle_query_pull is the
// production path. transitions stamped 0 replay to nobody, which is fine for a
// caller that only reads the returned patch.
pub fn recompute_group(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    changed: &BTreeSet<(String, String)>,
) -> Result<Vec<Value>, EngineError> {
    Ok(recompute_group_with_rehydrate(
        db,
        tables,
        group,
        changed,
        RecomputeOptions {
            rehydrate: &BTreeSet::new(),
            rehydrate_all: false,
            version: 0,
            floor: i64::MAX,
            isolate_errors: false,
            desired: &BTreeSet::new(),
            cookie: None,
            boundary_cache: None,
        },
    )?
    .0)
}

// the rows patch plus the (table, pk) keys it already covers, so the pull's
// transition replay never double-emits a row this recompute handled
pub(crate) type MembershipDiff = (
    Vec<Value>,
    BTreeSet<(String, String)>,
    BTreeMap<String, String>,
    BTreeMap<String, bool>,
);

// a query's member rows, refusing any row holding a stored value the client
// cannot represent when errors are isolated per query. the check runs inside
// sqlite: an adapter that reads every value intact gets it as a column of the
// same statement, and any other adapter probes first, since reading the row
// itself could fail before rust sees the value.
fn query_member_rows(
    db: &mut dyn SyncDb,
    spec: &TableSpec,
    sql: &str,
    params: &[SqlValue],
    isolate_errors: bool,
) -> Result<Vec<Row>, EngineError> {
    let predicates = spec
        .columns
        .iter()
        .map(|(column, kind)| {
            format!(
                "({})",
                storage_predicate(&format!("_orez_guard_row.{}", quote_ident(column)), *kind)
            )
        })
        .collect::<Vec<_>>();
    if !isolate_errors || predicates.is_empty() {
        return Ok(db.query(sql, params)?);
    }
    let valid = predicates.join(" AND ");
    let corrupt =
        || EngineError::corrupt("query contains a stored value that cannot be represented");
    if !db.reads_stored_values_intact() {
        let probe = format!(
            "SELECT 1 AS invalid FROM ({sql}) AS _orez_guard_row WHERE NOT ({valid}) LIMIT 1"
        );
        if !db.query(&probe, params)?.is_empty() {
            return Err(corrupt());
        }
        return Ok(db.query(sql, params)?);
    }
    let mut rows = db.query(
        &format!(
            "SELECT _orez_guard_row.*, CASE WHEN NOT ({valid}) THEN 1 ELSE 0 END AS _orez_guard_invalid FROM ({sql}) AS _orez_guard_row"
        ),
        params,
    )?;
    let Some(first) = rows.first() else {
        return Ok(rows);
    };
    let columns: std::sync::Arc<[String]> = first.columns[..first.columns.len() - 1].into();
    for row in &mut rows {
        if row.values.pop() == Some(SqlValue::Integer(1)) {
            return Err(corrupt());
        }
        row.columns = columns.clone();
    }
    Ok(rows)
}

pub(crate) fn has_uncomputed_queries(
    db: &mut dyn SyncDb,
    group: &str,
) -> Result<bool, EngineError> {
    Ok(!db.query(
        "SELECT 1 FROM _zsync_desires AS d WHERE d.clientGroupID = ? AND NOT EXISTS (SELECT 1 FROM _zsync_query_state AS s WHERE s.clientGroupID = d.clientGroupID AND s.hash = d.hash) LIMIT 1",
        &[text(group)],
    )?.is_empty())
}

// the zero value of a live member row (a row `values` collected above).
fn live_zero_row(tables: &Tables, table: &str, row: &Row) -> Result<Value, EngineError> {
    let spec = tables
        .get(table)
        .ok_or_else(|| EngineError::internal(format!("member table '{table}' missing")))?;
    zero_row(tables, table, spec, row)
}

pub(crate) struct RecomputeOptions<'a> {
    pub desired: &'a BTreeSet<String>,
    pub rehydrate: &'a BTreeSet<String>,
    pub rehydrate_all: bool,
    pub version: i64,
    // the retained ledger floor: an undesired query found undesired below it
    // is dropped (see retire_inactive_queries)
    pub floor: i64,
    pub isolate_errors: bool,
    pub cookie: Option<i64>,
    pub boundary_cache: Option<&'a mut BoundaryCache>,
}

// how many undesired queries a group keeps before dropping the oldest
const RETAINED_INACTIVE_QUERIES: usize = 64;

// a query no client desires keeps its membership, and is recomputed like any
// other, until the retained ledger floor passes the watermark that first found
// it undesired, or until the group retains more than
// RETAINED_INACTIVE_QUERIES of them. this is Zero's inactive-query ttl in
// ledger terms, and a query put with ttl 0 is dropped at once, as in Zero. a
// client replaced by its next session, or a query evicted from a client's
// recent-query cache, is re-desired moments later, and dropping it on the del
// made that re-put rewrite every member row and reference. returns the queries
// to drop now and removes them from `queries`. a query is dropped at once
// when it has no membership to keep (never computed, or broken by a schema or
// encryption change), since nothing consumes an undesired query.
fn retire_inactive_queries(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    queries: &mut Vec<ActiveQuery>,
    computed: &BTreeMap<String, Option<i64>>,
    version: i64,
    floor: i64,
) -> Result<BTreeSet<String>, EngineError> {
    let mut undesired: Vec<(i64, bool, String)> = Vec::new();
    for q in queries.iter() {
        match (q.desired, q.inactive_since) {
            (true, Some(_)) => db.exec(
                "DELETE FROM _zsync_query_inactive WHERE clientGroupID = ? AND hash = ?",
                &[text(group), text(&q.hash)],
            )?,
            (true, None) => {}
            // ttl 0 drops as soon as no client desires it
            (false, since)
                if !q.retain_inactive
                    || !computed.contains_key(&q.hash)
                    || super::opacity::validate_encrypted_column_usage(tables, &q.ast).is_err() =>
            {
                undesired.push((i64::MIN, since.is_some(), q.hash.clone()))
            }
            (false, since) => {
                undesired.push((since.unwrap_or(version), since.is_some(), q.hash.clone()))
            }
        }
    }
    undesired.sort_by(|a, b| b.cmp(a));
    let mut expired = BTreeSet::new();
    for (i, (since, stamped, hash)) in undesired.into_iter().enumerate() {
        if since < floor || i >= RETAINED_INACTIVE_QUERIES {
            expired.insert(hash);
        } else if !stamped {
            db.exec(
                "INSERT INTO _zsync_query_inactive (clientGroupID, hash, since) VALUES (?, ?, ?)",
                &[text(group), text(&hash), SqlValue::Integer(since)],
            )?;
        }
    }
    queries.retain(|q| !expired.contains(&q.hash));
    Ok(expired)
}

pub(crate) fn recompute_group_with_rehydrate(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    changed: &BTreeSet<(String, String)>,
    options: RecomputeOptions<'_>,
) -> Result<MembershipDiff, EngineError> {
    let RecomputeOptions {
        desired,
        rehydrate,
        rehydrate_all,
        version,
        floor,
        isolate_errors,
        cookie,
        boundary_cache,
    } = options;
    // staged cache mutations: applied only right before returning Ok so an
    // erroring recompute never publishes partial boundary state.
    let mut boundary_updates: Vec<(String, Option<CachedBoundary>)> = Vec::new();
    let (mut queries, broken) = active_queries(db, group)?;
    let mut computed: BTreeMap<String, Option<i64>> = read_query_state(db, group)?;
    let mut expired =
        retire_inactive_queries(db, tables, group, &mut queries, &computed, version, floor)?;
    expired.extend(broken);
    validate_queries(tables, &queries)?;

    // recomputation narrowing (plan algorithm step 2): a query is recomputed only
    // when the touched tables intersect its dependency set, or it has never been
    // computed for this group (newly desired, or its AST changed and its marker
    // was cleared). an untouched query's membership cannot have changed. the
    // computed-marker set is loaded once so a skip costs no SQL.
    let mut touched: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (table, key) in changed {
        touched.entry(table).or_default().push(key);
    }
    // touched-pk narrowing, resolved once for every narrowable query: which
    // computed, non-rehydrated, dependency-touched queries have a touched row
    // that is a member or a predicate match. batched_relevance answers for all
    // of them in a few statements instead of two per query.
    let narrow_candidates: Vec<_> = queries
        .iter()
        .filter(|q| {
            !q.ast.is_permission_result()
                && computed.contains_key(&q.hash)
                && !(rehydrate_all || rehydrate.contains(&q.hash))
                && q.deps
                    .iter()
                    .any(|table| touched.contains_key(table.as_str()))
        })
        .collect();
    let relevant = batched_relevance(db, tables, group, &narrow_candidates, &touched)?;

    // net reference delta per (table, pk), and the live rows for puts. rows stay
    // raw until one is emitted: a steady recompute re-reads every member but
    // emits few, and converting each member to its zero value up front was most
    // of a busy group's pull time.
    let mut ref_delta: BTreeMap<(String, String), i64> = BTreeMap::new();
    let mut values: BTreeMap<(String, String), Row> = BTreeMap::new();
    let mut rehydrate_rows: BTreeSet<(String, String)> = BTreeSet::new();
    // membership rows to write, applied batched below: one multi-row INSERT
    // per ~25 arrivals and one row-value-IN DELETE per ~32 departures instead
    // of one statement per row.
    let mut arrivals: Vec<(String, String, String)> = Vec::new();
    let mut departures: Vec<(String, String, String)> = Vec::new();
    let mut errors: BTreeMap<String, String> = BTreeMap::new();
    let mut failed_keys: BTreeSet<(String, String)> = BTreeSet::new();
    let mut permissions = BTreeMap::new();

    for q in &queries {
        let permission = q.ast.is_permission_result();
        let stored_count = computed.get(&q.hash).copied();
        let was_computed = stored_count.is_some();
        let root_count = stored_count.flatten();
        let rehydrate_query =
            rehydrate_all || rehydrate.contains(&q.hash) || (isolate_errors && !was_computed);
        let needs_recompute = !was_computed
            || rehydrate_query
            || relevant.contains(&q.hash)
            || (permission && desired.contains(&q.hash));
        if !needs_recompute {
            // an untouched (or provably irrelevant) query's boundary is still
            // valid at `version`, so advance its watermark to keep subsequent
            // pulls from missing after unrelated table writes.
            if let Some(c) = cookie
                && let Some(cached) = boundary_cache
                    .as_deref()
                    .and_then(|bc| bc.get(group, &q.hash))
                    .filter(|entry| {
                        c <= entry.watermark
                            && entry.watermark <= version
                            && entry.ast_text == q.ast_text
                            && entry.transform_version == q.transform_version
                            && !touched.get(q.root_table.as_str()).is_some_and(|keys| {
                                keys.iter().any(|k| entry.tail.iter().any(|t| t.pk == *k))
                            })
                    })
                    .cloned()
            {
                boundary_updates.push((
                    q.hash.clone(),
                    Some(CachedBoundary {
                        watermark: version,
                        ..cached
                    }),
                ));
            }
            continue;
        }
        let Some(spec) = tables.get(&q.root_table) else {
            if !q.desired {
                expired.insert(q.hash.clone());
                continue;
            }
            return Err(EngineError::internal(format!(
                "query root table '{}' missing",
                q.root_table
            )));
        };
        let ast = &q.ast;

        // O(|changed|) incremental delta path for computed simple queries whose
        // limit cannot bind even if every touched row matches: unchanged members
        // cannot enter or leave, so only the touched keys are probed in the base
        // table and _zsync_query_rows.
        let simple = !permission && ast.start.is_none() && !has_any_subqueries(ast);
        let delta_keys = if simple && was_computed && !rehydrate_query {
            touched.get(q.root_table.as_str()).filter(|keys| {
                !keys.is_empty()
                    && match ast.limit {
                        None => true,
                        Some(limit) => root_count.is_some_and(|n| {
                            n >= 0 && n.saturating_add(keys.len() as i64) <= limit
                        }),
                    }
            })
        } else {
            None
        };
        if let Some(changed_keys) = delta_keys {
            let compiled =
                super::compile::compile_over(ast, tables, Some(pk_pool_json(spec, changed_keys)))?;
            match query_member_rows(db, spec, &compiled.sql, &compiled.params, isolate_errors) {
                Ok(rows) => {
                    let durable_subset = read_query_row_keys_subset(
                        db,
                        group,
                        &q.hash,
                        &q.root_table,
                        changed_keys,
                    )?;
                    let mut matched: BTreeSet<String> = BTreeSet::new();
                    for row in rows {
                        let pk_obj = raw_pk(spec, &row);
                        let key = canonical_pk(spec, &pk_obj);
                        matched.insert(key.clone());
                        values.insert((q.root_table.clone(), key), row);
                    }
                    let mut delta_count: i64 = 0;
                    for pk in matched.difference(&durable_subset) {
                        arrivals.push((q.hash.clone(), q.root_table.clone(), pk.clone()));
                        *ref_delta
                            .entry((q.root_table.clone(), pk.clone()))
                            .or_insert(0) += 1;
                        delta_count += 1;
                    }
                    for pk in durable_subset.difference(&matched) {
                        departures.push((q.hash.clone(), q.root_table.clone(), pk.clone()));
                        *ref_delta
                            .entry((q.root_table.clone(), pk.clone()))
                            .or_insert(0) -= 1;
                        delta_count -= 1;
                    }
                    if ast.limit.is_some()
                        && let Some(old) = root_count
                        && delta_count != 0
                    {
                        let next = (old + delta_count).max(0);
                        computed.insert(q.hash.clone(), Some(next));
                        set_query_state(db, group, &q.hash, Some(next))?;
                        boundary_updates.push((q.hash.clone(), None));
                    }
                    continue;
                }
                Err(error) => {
                    if !q.desired {
                        expired.insert(q.hash.clone());
                        continue;
                    }
                    if !isolate_errors || !error.corrupt_storage {
                        return Err(error);
                    }
                    db.exec(
                        "DELETE FROM _zsync_query_state WHERE clientGroupID = ? AND hash = ?",
                        &[text(group), text(&q.hash)],
                    )?;
                    computed.remove(&q.hash);
                    boundary_updates.push((q.hash.clone(), None));
                    failed_keys.extend(read_query_row_keys(db, group, &q.hash)?);
                    errors.insert(q.hash.clone(), error.message);
                    continue;
                }
            }
        }

        // O(|changed|) boundary-check fast path for full simple LIMIT queries:
        // uses the in-memory BoundaryCache (zero extra SQLite writes). Only
        // applies when cookie <= entry.watermark <= version so `changed` covers
        // every mutation since the boundary was recorded.
        if simple
            && was_computed
            && !rehydrate_query
            && let Some(limit) = ast.limit
            && limit > 0
            && root_count == Some(limit)
            && let Some(c) = cookie
            && let Some(changed_keys) = touched.get(q.root_table.as_str()).filter(|k| !k.is_empty())
            && let Some(mut cached) = boundary_cache
                .as_deref()
                .and_then(|bc| bc.get(group, &q.hash))
                .filter(|entry| {
                    c <= entry.watermark
                        && entry.watermark <= version
                        && entry.ast_text == q.ast_text
                        && entry.transform_version == q.transform_version
                        && !entry.tail.is_empty()
                        && !changed_keys
                            .iter()
                            .any(|k| entry.tail.iter().any(|t| t.pk == *k))
                })
                .cloned()
        {
            let order_spec = query_order_spec(ast, spec);
            if cached.tail.iter().all(|t| t.vals.len() == order_spec.len()) {
                let mut probe_ast = ast.clone();
                probe_ast.limit = None;
                let compiled = super::compile::compile_over(
                    &probe_ast,
                    tables,
                    Some(pk_pool_json(spec, changed_keys)),
                )?;
                match query_member_rows(db, spec, &compiled.sql, &compiled.params, isolate_errors) {
                    Ok(rows) => {
                        let durable_subset = read_query_row_keys_subset(
                            db,
                            group,
                            &q.hash,
                            &q.root_table,
                            changed_keys,
                        )?;
                        let mut matched_by_pk: BTreeMap<String, Row> = BTreeMap::new();
                        for row in rows {
                            let pk = canonical_pk(spec, &raw_pk(spec, &row));
                            matched_by_pk.insert(pk, row);
                        }
                        let head_vals = &cached.tail[0].vals;
                        let bound_vals = &cached.tail[cached.tail.len() - 1].vals;
                        let mut can_fast_path = true;
                        let mut member_entered_tail_band = false;
                        let mut entering: Vec<String> = Vec::new();
                        for pk in changed_keys {
                            let was_member = durable_subset.contains(*pk);
                            match (was_member, matched_by_pk.get(*pk)) {
                                (true, Some(row)) => {
                                    if compare_row_to_boundary(row, bound_vals, &order_spec)
                                        != Some(Ordering::Less)
                                    {
                                        can_fast_path = false;
                                        break;
                                    }
                                    if compare_row_to_boundary(row, head_vals, &order_spec)
                                        != Some(Ordering::Less)
                                    {
                                        member_entered_tail_band = true;
                                    }
                                }
                                (true, None) => {
                                    can_fast_path = false;
                                    break;
                                }
                                (false, None) => {}
                                (false, Some(row)) => {
                                    if compare_row_to_boundary(row, bound_vals, &order_spec)
                                        == Some(Ordering::Greater)
                                    {
                                        // stays strictly outside LIMIT window
                                    } else if compare_row_to_boundary(row, head_vals, &order_spec)
                                        == Some(Ordering::Less)
                                    {
                                        entering.push((*pk).to_string());
                                    } else {
                                        can_fast_path = false;
                                        break;
                                    }
                                }
                            }
                        }
                        if can_fast_path && entering.is_empty() {
                            for (pk, row) in matched_by_pk {
                                if durable_subset.contains(&pk) {
                                    values.insert((q.root_table.clone(), pk), row);
                                }
                            }
                            if member_entered_tail_band && cached.tail.len() > 1 {
                                cached.tail.drain(..cached.tail.len() - 1);
                            }
                            cached.watermark = version;
                            boundary_updates.push((q.hash.clone(), Some(cached)));
                            continue;
                        }
                        if can_fast_path
                            && !member_entered_tail_band
                            && entering.len() < cached.tail.len()
                        {
                            let entering_set: BTreeSet<String> = entering.iter().cloned().collect();
                            for (pk, row) in matched_by_pk {
                                if durable_subset.contains(&pk) || entering_set.contains(&pk) {
                                    values.insert((q.root_table.clone(), pk), row);
                                }
                            }
                            for pk in entering {
                                arrivals.push((q.hash.clone(), q.root_table.clone(), pk.clone()));
                                *ref_delta.entry((q.root_table.clone(), pk)).or_insert(0) += 1;
                            }
                            let evicted = cached
                                .tail
                                .split_off(cached.tail.len() - entering_set.len());
                            for ev in evicted {
                                departures.push((
                                    q.hash.clone(),
                                    q.root_table.clone(),
                                    ev.pk.clone(),
                                ));
                                *ref_delta.entry((q.root_table.clone(), ev.pk)).or_insert(0) -= 1;
                            }
                            cached.watermark = version;
                            boundary_updates.push((q.hash.clone(), Some(cached)));
                            continue;
                        }
                    }
                    Err(error) => {
                        if !q.desired {
                            expired.insert(q.hash.clone());
                            continue;
                        }
                        if !isolate_errors || !error.corrupt_storage {
                            return Err(error);
                        }
                        db.exec(
                            "DELETE FROM _zsync_query_state WHERE clientGroupID = ? AND hash = ?",
                            &[text(group), text(&q.hash)],
                        )?;
                        computed.remove(&q.hash);
                        boundary_updates.push((q.hash.clone(), None));
                        failed_keys.extend(read_query_row_keys(db, group, &q.hash)?);
                        errors.insert(q.hash.clone(), error.message);
                        continue;
                    }
                }
            }
        }

        // the query's live members = root rows + related-output child rows, keyed
        // by (table, pk). collecting into one set lets the diff/refcount logic
        // treat every member uniformly regardless of which table it came from.
        let mut live: BTreeSet<(String, String)> = BTreeSet::new();
        let mut query_values: BTreeMap<(String, String), Row> = BTreeMap::new();
        let durable = if permission && was_computed {
            BTreeSet::new()
        } else {
            read_query_row_keys(db, group, &q.hash)?
        };
        let mut next_boundary: Option<CachedBoundary> = None;
        let result = (|| -> Result<(), EngineError> {
            if permission {
                if desired.contains(&q.hash) {
                    let mut existence = ast.clone();
                    existence.limit = Some(1);
                    let compiled = compile(&existence, tables)?;
                    let row = db.query(
                        &format!("SELECT EXISTS({}) AS allowed", compiled.sql),
                        &compiled.params,
                    )?;
                    let allowed = row.first().and_then(|row| row.get("allowed"))
                        == Some(&SqlValue::Integer(1));
                    permissions.insert(q.hash.clone(), allowed);
                }
                return Ok(());
            }

            let pooled = if was_computed && !rehydrate_query {
                pooled_root_rows(db, tables, spec, ast, &durable, &touched, isolate_errors)?
            } else {
                None
            };
            let rows = match pooled {
                Some(rows) => rows,
                None => {
                    let compiled = compile(ast, tables)?;
                    query_member_rows(db, spec, &compiled.sql, &compiled.params, isolate_errors)?
                }
            };
            if simple
                && let Some(limit) = ast.limit
                && limit > 0
                && rows.len() as i64 == limit
            {
                let mut tail_rev: Vec<TailEntry> = Vec::with_capacity(BOUNDARY_TAIL_CAP);
                for row in rows.iter().rev().take(BOUNDARY_TAIL_CAP) {
                    let Some(vals) = boundary_values_for_row(ast, spec, row) else {
                        break;
                    };
                    tail_rev.push(TailEntry {
                        pk: canonical_pk(spec, &raw_pk(spec, row)),
                        vals,
                    });
                }
                if !tail_rev.is_empty() {
                    tail_rev.reverse();
                    next_boundary = Some(CachedBoundary {
                        watermark: version,
                        ast_text: q.ast_text.clone(),
                        transform_version: q.transform_version,
                        tail: tail_rev,
                    });
                }
            }
            // dependent rows (related output + positive-EXISTS filter subqueries),
            // walked recursively. a parent membership change re-runs these joins, so
            // children follow their parents even when the child table was untouched.
            // syncing the EXISTS-filter rows is what lets the stock client re-run the
            // query locally and reproduce the server's membership.
            collect_dependent_rows(
                db,
                tables,
                &rows,
                &ast.table,
                ast,
                &mut live,
                &mut query_values,
                isolate_errors,
            )?;
            for row in rows {
                let pk_obj = raw_pk(spec, &row);
                let key = canonical_pk(spec, &pk_obj);
                live.insert((q.root_table.clone(), key.clone()));
                query_values.insert((q.root_table.clone(), key), row);
            }
            Ok(())
        })();
        if let Err(error) = result {
            if !q.desired {
                expired.insert(q.hash.clone());
                continue;
            }
            if !isolate_errors || !error.corrupt_storage {
                return Err(error);
            }
            db.exec(
                "DELETE FROM _zsync_query_state WHERE clientGroupID = ? AND hash = ?",
                &[text(group), text(&q.hash)],
            )?;
            computed.remove(&q.hash);
            boundary_updates.push((q.hash.clone(), None));
            failed_keys.extend(durable);
            errors.insert(q.hash.clone(), error.message);
            continue;
        }
        let next_count = (simple && ast.limit.is_some()).then_some(live.len() as i64);
        if !was_computed || stored_count != Some(next_count) {
            computed.insert(q.hash.clone(), next_count);
            set_query_state(db, group, &q.hash, next_count)?;
        }
        boundary_updates.push((q.hash.clone(), next_boundary));
        values.extend(query_values);

        if rehydrate_query {
            rehydrate_rows.extend(live.iter().cloned());
        }

        for key in live.difference(&durable) {
            arrivals.push((q.hash.clone(), key.0.clone(), key.1.clone()));
            *ref_delta.entry(key.clone()).or_insert(0) += 1;
        }
        for key in durable.difference(&live) {
            departures.push((q.hash.clone(), key.0.clone(), key.1.clone()));
            *ref_delta.entry(key.clone()).or_insert(0) -= 1;
        }
    }

    // expired queries: drop their durable membership and release their
    // references (invariant 15: a query no client desires loses its rows,
    // unless another query holds them, once its retention ends), then the
    // definition, its computed marker and its wake keys. a future put calls
    // register_query before restoring the desire, so it recreates the
    // definition through the same path as a new query.
    for hash in &expired {
        let rows = read_query_row_keys(db, group, hash)?;
        for (table, pk) in rows {
            departures.push((hash.clone(), table.clone(), pk.clone()));
            *ref_delta.entry((table, pk)).or_insert(0) -= 1;
        }
        for table in [
            "_zsync_queries",
            "_zsync_query_state",
            "_zsync_query_inactive",
        ] {
            db.exec(
                &format!("DELETE FROM {table} WHERE clientGroupID = ? AND hash = ?"),
                &[text(group), text(hash)],
            )?;
        }
        super::wake::forget_query(db, group, Some(hash))?;
        boundary_updates.push((hash.clone(), None));
    }

    // apply the collected membership writes batched: multi-row INSERT OR
    // IGNORE for arrivals, one row-value-IN DELETE per tile for departures.
    // set effects are identical to the old one-row-per-statement loop (same
    // rows, same IGNORE/conflict behavior); only the statement count changes.
    for chunk in arrivals.chunks(SQL_BIND_LIMIT / 4) {
        let mut params = Vec::with_capacity(chunk.len() * 4);
        for (hash, table, pk) in chunk {
            params.extend([text(group), text(hash), text(table), text(pk)]);
        }
        db.exec(
            &format!(
                "INSERT OR IGNORE INTO _zsync_query_rows (clientGroupID, hash, rowTable, rowPk)
                 VALUES {}",
                vec!["(?, ?, ?, ?)"; chunk.len()].join(", "),
            ),
            &params,
        )?;
    }
    for chunk in departures.chunks((SQL_BIND_LIMIT - 1) / 3) {
        let mut params = Vec::with_capacity(1 + chunk.len() * 3);
        params.push(text(group));
        for (hash, table, pk) in chunk {
            params.extend([text(hash), text(table), text(pk)]);
        }
        db.exec(
            &format!(
                "DELETE FROM _zsync_query_rows
                 WHERE clientGroupID = ? AND (hash, rowTable, rowPk) IN ({})",
                vec!["(?, ?, ?)"; chunk.len()].join(", "),
            ),
            &params,
        )?;
    }

    // apply net deltas; emit a put on 0 -> positive, a del on positive -> 0.
    // transitions are stamped with the caller's watermark so other clients of
    // the group replay them from their own cookies (see _zsync_row_refs).
    // current refcounts arrive in one row-value-IN read per tile (plus the
    // changed-but-live keys the re-emit below needs), and the writes go out as
    // one multi-row upsert per tile instead of a read plus a write per row.
    let mut ref_keys: BTreeSet<(String, String)> = BTreeSet::new();
    for (key, delta) in &ref_delta {
        if *delta != 0 {
            ref_keys.insert(key.clone());
        }
    }
    for (table, pk) in changed {
        let key = (table.clone(), pk.clone());
        if values.contains_key(&key) {
            ref_keys.insert(key);
        }
    }
    let olds = batch_read_refs(db, group, &ref_keys)?;
    // (table, pk, new refcount, removedVersion-or-null): rows whose write the
    // old code skipped (no row and no arrival, or a tombstone staying one)
    // never enter this list, exactly as before.
    let mut ref_writes: Vec<(String, String, i64, Option<i64>)> = Vec::new();
    let mut patch: Vec<Value> = Vec::new();
    let mut emitted: BTreeSet<(String, String)> = BTreeSet::new();
    for ((table, pk), delta) in &ref_delta {
        if *delta == 0 {
            continue;
        }
        let old = olds.get(&(table.clone(), pk.clone())).copied().unwrap_or(0);
        let new = old + delta;
        // a write here must never touch a row staying non-positive: the old
        // code skipped it (no row and no arrival, or a tombstone staying one),
        // and writing would corrupt tombstone replay (see batch_apply_refs).
        if old <= 0 && new <= 0 {
            continue;
        }
        ref_writes.push((
            table.clone(),
            pk.clone(),
            new,
            if new <= 0 { Some(version) } else { None },
        ));
        if old == 0 && new > 0 {
            let row = values
                .remove(&(table.clone(), pk.clone()))
                .ok_or_else(|| EngineError::internal("added row missing live value"))?;
            let value = live_zero_row(tables, table, &row)?;
            let physical_table = tables
                .physical_name(table)
                .expect("member table has physical mapping");
            patch.push(json!({ "op": "put", "tableName": physical_table, "value": value }));
            emitted.insert((table.clone(), pk.clone()));
        } else if old > 0 && new == 0 {
            // a table the schema dropped has no client copy left to delete from
            let Some(spec) = tables.get(table) else {
                continue;
            };
            let pk_obj: Value = serde_json::from_str(pk).unwrap_or(Value::Null);
            let physical_table = tables
                .physical_name(table)
                .expect("member table has physical mapping");
            patch.push(json!({
                "op": "del",
                "tableName": physical_table,
                "id": zero_pk_id(tables, table, spec, &pk_obj)?,
            }));
            emitted.insert((table.clone(), pk.clone()));
        }
    }
    // one multi-row upsert per tile for the refcount writes above. runs after
    // the emit decisions (which only need olds) and before everything below
    // that reads refs back (re-emit is decided from olds, transitions replay
    // from the durable rows this writes).
    batch_apply_refs(db, group, version, &ref_writes)?;

    // re-emit rows whose data changed but whose membership did not (still
    // referenced, without duplicating a put/del from a membership flip). only a
    // recomputed query holds a live value, so the refcount read is skipped for
    // every changed row no recompute reached, which on a narrowed pull is all.
    // decided from the pre-update olds: a key this pull emitted is skipped
    // above, and every other key's refcount is untouched by this pull, so the
    // pre-update value answers identically to a fresh read.
    for (table, pk) in changed {
        let key = (table.clone(), pk.clone());
        if emitted.contains(&key) || !values.contains_key(&key) {
            continue;
        }
        if olds.get(&key).copied().unwrap_or(0) > 0
            && let Some(row) = values.remove(&key)
        {
            let value = live_zero_row(tables, table, &row)?;
            let physical_table = tables
                .physical_name(table)
                .expect("member table has physical mapping");
            patch.push(json!({ "op": "put", "tableName": physical_table, "value": value }));
            emitted.insert(key);
        }
    }

    // a newly-desiring client in an existing group may have an empty local
    // cache even though the group's durable membership and cookie are current
    // (for example after a ttl=0 client restart). membership refcounts do not
    // change, but that client still needs the live rows for its query. duplicate
    // puts are idempotent in the shared client-group store.
    for key in rehydrate_rows {
        if emitted.contains(&key) {
            continue;
        }
        let row = values
            .remove(&key)
            .ok_or_else(|| EngineError::internal("rehydrated row missing live value"))?;
        let value = live_zero_row(tables, &key.0, &row)?;
        let physical_table = tables
            .physical_name(&key.0)
            .expect("member table has physical mapping");
        patch.push(json!({ "op": "put", "tableName": physical_table, "value": value }));
        emitted.insert(key);
    }

    if let Some(bc) = boundary_cache {
        for hash in &expired {
            bc.remove(group, hash);
        }
        for (hash, entry) in boundary_updates {
            if expired.contains(&hash) {
                continue;
            }
            match entry {
                Some(b) => bc.set(group, &hash, b),
                None => bc.remove(group, &hash),
            }
        }
    }

    emitted.extend(failed_keys);
    Ok((patch, emitted, errors, permissions))
}

// membership transitions the group recorded after `cookie`, for a client whose
// replica predates them. a recompute writes each transition durably ONCE (the
// pull that observed it), so a second client of the same group pulling from an
// older cookie finds an already-settled membership and an empty diff — without
// this replay its cookie would advance past a departure it never received and
// the row would ghost in its replica forever. `skip` carries the keys the
// current response already emits. cost: one primary-key-prefix scan of the
// group's refs per non-full pull; a put re-reads the live row by pk.
pub(crate) fn transitions_since(
    db: &mut dyn SyncDb,
    tables: &Tables,
    group: &str,
    cookie: i64,
    skip: &BTreeSet<(String, String)>,
) -> Result<Vec<Value>, EngineError> {
    // two disjoint branches, each seeking its own index. sqlite does not use
    // a multi-index OR on a WITHOUT ROWID table, so an OR here would walk the
    // group's whole membership on every pull.
    let rows = db.query(
        "SELECT rowTable, rowPk, CAST(refcount AS TEXT) AS c FROM _zsync_row_refs
         WHERE clientGroupID = ? AND addedVersion > ?
         UNION ALL
         SELECT rowTable, rowPk, CAST(refcount AS TEXT) AS c FROM _zsync_row_refs
         WHERE clientGroupID = ? AND refcount = 0 AND removedVersion > ?
           AND addedVersion <= ?",
        &[
            text(group),
            SqlValue::Integer(cookie),
            text(group),
            SqlValue::Integer(cookie),
            SqlValue::Integer(cookie),
        ],
    )?;
    // pass 1, in transition order: emit dels inline, stage live re-reads.
    // pass 2 replays the staged puts in that same order from one IN query
    // per (table, key-tile) instead of one point lookup per row.
    enum Staged {
        Del(Value),
        Live { table: String, pk: String },
    }
    let mut ops: Vec<Staged> = Vec::new();
    let mut live_by_table: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in &rows {
        let table = str_col(row.get("rowTable"))?;
        let pk = str_col(row.get("rowPk"))?;
        if skip.contains(&(table.clone(), pk.clone())) {
            continue;
        }
        let live = match row.get("c") {
            Some(SqlValue::Text(s)) => s.parse::<i64>().unwrap_or(0) > 0,
            _ => false,
        };
        // membership can outlive a table the schema dropped; its rows are not replayed
        let Some(spec) = tables.get(&table) else {
            continue;
        };
        let physical_table = tables
            .physical_name(&table)
            .expect("member table has physical mapping");
        let pk_obj: Value = serde_json::from_str(&pk).unwrap_or(Value::Null);
        if live {
            live_by_table
                .entry(table.clone())
                .or_default()
                .push(pk.clone());
            ops.push(Staged::Live { table, pk });
        } else {
            ops.push(Staged::Del(json!({
                "op": "del",
                "tableName": physical_table,
                "id": zero_pk_id(tables, &table, spec, &pk_obj)?,
            })));
        }
    }
    // live rows by (table, pk): the refs carry canonical keys, so the map is
    // keyed by the same text the staged ops hold.
    let mut live_rows: BTreeMap<(String, String), Row> = BTreeMap::new();
    for (table, pks) in &live_by_table {
        let spec = tables
            .get(table)
            .ok_or_else(|| EngineError::internal(format!("member table '{table}' missing")))?;
        let physical_table = tables
            .physical_name(table)
            .expect("member table has physical mapping");
        let pk_cols = &spec.primary_key;
        for pk_chunk in pks.chunks((SQL_BIND_LIMIT / pk_cols.len().max(1)).max(1)) {
            let mut params = Vec::with_capacity(pk_chunk.len() * pk_cols.len());
            let mut holes: Vec<String> = Vec::with_capacity(pk_chunk.len());
            for pk in pk_chunk {
                let pk_obj: Value = serde_json::from_str(pk).unwrap_or(Value::Null);
                let mut row_holes = Vec::with_capacity(pk_cols.len());
                for col in pk_cols {
                    params.push(json_pk_to_sql(pk_obj.get(col)));
                    row_holes.push("?");
                }
                holes.push(format!("({})", row_holes.join(", ")));
            }
            let predicate = if pk_cols.len() == 1 {
                format!("\"{}\" IN ({})", pk_cols[0], holes.join(", "))
            } else {
                format!(
                    "({}) IN ({})",
                    pk_cols
                        .iter()
                        .map(|col| format!("\"{col}\""))
                        .collect::<Vec<_>>()
                        .join(", "),
                    holes.join(", "),
                )
            };
            let sql = format!("SELECT * FROM \"{physical_table}\" WHERE {predicate}");
            for app_row in db.query(&sql, &params)? {
                let pk_obj = raw_pk(spec, &app_row);
                live_rows.insert((table.clone(), canonical_pk(spec, &pk_obj)), app_row);
            }
        }
    }
    let mut patch = Vec::new();
    for op in ops {
        match op {
            Staged::Del(value) => patch.push(value),
            Staged::Live { table, pk } => {
                let Some(app_row) = live_rows.remove(&(table.clone(), pk.clone())) else {
                    // membership says live but the row is gone: the departure
                    // will settle on the next recompute; skip rather than
                    // invent state.
                    continue;
                };
                let spec = tables.get(&table).ok_or_else(|| {
                    EngineError::internal(format!("member table '{table}' missing"))
                })?;
                let physical_table = tables
                    .physical_name(&table)
                    .expect("member table has physical mapping");
                patch.push(json!({
                    "op": "put",
                    "tableName": physical_table,
                    "value": zero_row(tables, &table, spec, &app_row)?,
                }));
            }
        }
    }
    Ok(patch)
}

// tombstones no client can need any more: a cookie at or below the retain
// floor gets a full response, so a departure stamped at or below it will never
// be asked for again.
pub(crate) fn prune_tombstones(db: &mut dyn SyncDb, floor: i64) -> Result<(), EngineError> {
    db.exec(
        "DELETE FROM _zsync_row_refs WHERE refcount = 0 AND removedVersion <= ?",
        &[SqlValue::Integer(floor)],
    )?;
    Ok(())
}
