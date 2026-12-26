// What a pull COSTS in SQL reads: statement count and rows returned per pull,
// metered with a counting SyncDb decorator. Cloudflare bills Durable Object
// SQLite per row read, and every engine-issued statement also crosses the
// wasm-to-JS boundary, so both numbers drive production cost and latency.
//
// Workload ("ten slices"): 2,000 rows in `item`, 10 range queries of ~200 rows
// each (the shape of per-channel / per-view queries over one shared table).
// The load-bearing scenario is the STEADY pull: one row changed since the
// cookie, nine of ten queries provably unaffected.
mod common;

use common::{TestDb, item_tables};
use serde_json::{Value, json};
use sync_core::query::{
    BoundaryCache, handle_query_pull, handle_query_pull_cached, init_query_schema,
};
use sync_core::{DbError, Row, SqlValue, SyncDb, Tables, Transactor, init_schema};

struct Meter {
    db: TestDb,
    pub stmts: u64,
    pub rows: u64,
    // SQLite VM steps across every query: rows visited, returned or not
    pub steps: u64,
    pub log: Vec<String>,
    // SQLite VM steps of each collector delete, recorded as the pull runs them
    pub collector_steps: Vec<(String, i32)>,
    pub query_steps: Vec<(u64, String)>,
}

impl Meter {
    fn new() -> Meter {
        let mut db = TestDb::memory();
        db.exec(
            "CREATE TABLE item_record (item_id TEXT PRIMARY KEY, item_label TEXT NOT NULL,
             sort_rank REAL NOT NULL, is_done INTEGER NOT NULL, metadata_json TEXT)",
            &[],
        )
        .unwrap();
        Meter {
            db,
            stmts: 0,
            rows: 0,
            steps: 0,
            log: Vec::new(),
            collector_steps: Vec::new(),
            query_steps: Vec::new(),
        }
    }

    fn reset(&mut self) {
        self.stmts = 0;
        self.rows = 0;
        self.steps = 0;
        self.log.clear();
        self.collector_steps.clear();
        self.query_steps.clear();
    }

    fn short(line: &str) -> String {
        line.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(120)
            .collect()
    }
}

impl SyncDb for Meter {
    fn exec(&mut self, sql: &str, params: &[SqlValue]) -> Result<(), DbError> {
        self.stmts += 1;
        self.log.push(format!("exec {sql}"));
        if sql.contains("_zsync_client_group_seen WHERE watermark >= ?") {
            let mut statement = self.db.conn.prepare(sql).expect("prepare collector");
            let binds: Vec<rusqlite::types::Value> = params
                .iter()
                .map(|p| match p {
                    SqlValue::Integer(n) => rusqlite::types::Value::Integer(*n),
                    SqlValue::Text(t) => rusqlite::types::Value::Text(t.clone()),
                    other => panic!("unexpected collector bind {other:?}"),
                })
                .collect();
            statement
                .execute(rusqlite::params_from_iter(binds.iter()))
                .expect("collector delete");
            let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
            self.collector_steps.push((Meter::short(sql), steps));
            return Ok(());
        }
        self.db.exec(sql, params)
    }

    fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, DbError> {
        self.stmts += 1;
        self.log.push(format!("query {sql}"));
        let (rows, steps) = self.db.query_steps(sql, params)?;
        self.rows += rows.len() as u64;
        self.steps += steps;
        self.query_steps.push((steps, sql.to_string()));
        Ok(rows)
    }
}

impl Transactor for Meter {
    fn transaction<T, E>(
        &mut self,
        body: impl FnOnce(&mut dyn SyncDb) -> Result<T, E>,
    ) -> Result<T, E> {
        // counting must observe the engine's statements, so run the body
        // against this decorator inside the inner transaction.
        self.db.conn.execute_batch("BEGIN").expect("BEGIN");
        let result = body(self);
        match &result {
            Ok(_) => self.db.conn.execute_batch("COMMIT").expect("COMMIT"),
            Err(_) => self.db.conn.execute_batch("ROLLBACK").expect("ROLLBACK"),
        }
        result
    }
}

fn slice_ast(lo: i64, hi: i64) -> Value {
    json!({
        "table": "item",
        "where": { "type": "and", "conditions": [
            { "type": "simple", "op": ">=", "left": { "type": "column", "name": "rank" },
              "right": { "type": "literal", "value": lo } },
            { "type": "simple", "op": "<", "left": { "type": "column", "name": "rank" },
              "right": { "type": "literal", "value": hi } },
        ]},
    })
}

// ten-slice host with all queries registered and one steady-state change
// pending: returns (meter, cookie before the change).
fn steady_host() -> (Meter, Value) {
    steady_host_with_retain(4096)
}

fn steady_host_with_retain(retain: i64) -> (Meter, Value) {
    let mut h = Meter::new();
    let tables = item_tables();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    for i in 0..2000 {
        h.db.exec(
            "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
            &[
                SqlValue::Text(format!("i{i}")),
                SqlValue::Text(format!("label{i}")),
                SqlValue::Real(i as f64),
            ],
        )
        .unwrap();
    }
    let patch: Vec<Value> = (0..10)
        .map(|k| {
            json!({ "op": "put", "hash": format!("q{k}"), "ast": slice_ast(k * 200, k * 200 + 200) })
        })
        .collect();
    let body = json!({
        "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
        "queries": { "version": 1, "patch": patch },
    });
    let first = h
        .transaction(|db| handle_query_pull(db, &tables, retain, &body, "u1"))
        .unwrap();
    let cookie = first["cookie"].clone();
    assert_eq!(
        first["rowsPatch"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|op| op["op"] == "put")
            .count(),
        2000,
        "setup must deliver all 2,000 rows"
    );
    // one steady-state change inside slice 3.
    h.db.exec(
        "UPDATE item_record SET item_label = 'changed' WHERE item_id = 'i612'",
        &[],
    )
    .unwrap();
    (h, cookie)
}

#[test]
fn steady_pull_read_cost() {
    let (mut h, cookie) = steady_host();
    let tables = item_tables();
    h.reset();
    let body = json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie });
    let resp = h
        .transaction(|db| handle_query_pull(db, &tables, 4096, &body, "u1"))
        .unwrap();
    assert_eq!(resp["rowsPatch"].as_array().unwrap().len(), 1);
    println!("steady pull: {} statements, {} rows read", h.stmts, h.rows);
    let mut counts = std::collections::BTreeMap::new();
    for line in &h.log {
        *counts.entry(line.clone()).or_insert(0u64) += 1;
    }
    let mut counts: Vec<_> = counts.into_iter().collect();
    counts.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    for (sql, n) in counts.iter().take(15) {
        println!("  {n:4} x {}", Meter::short(sql));
    }
    assert!(h.stmts < 24, "steady pull issued {} statements", h.stmts);
    assert!(h.rows < 100, "steady pull read {} rows", h.rows);
}

#[test]
fn non_binding_limit_window_updates_incrementally() {
    let mut h = Meter::new();
    let tables = item_tables();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    for i in 0..300 {
        h.db.exec(
            "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
            &[
                SqlValue::Text(format!("i{i}")),
                SqlValue::Text(format!("label{i}")),
                SqlValue::Real(i as f64),
            ],
        )
        .unwrap();
    }
    let ast = json!({
        "table": "item",
        "where": { "type": "simple", "op": "=", "left": { "type": "column", "name": "done" },
                   "right": { "type": "literal", "value": false } },
        "orderBy": [["rank", "desc"]],
        "limit": 4096,
    });
    let first = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({
                    "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
                    "queries": { "version": 1, "patch": [{ "op": "put", "hash": "live", "ast": ast }] },
                }),
                "u1",
            )
        })
        .unwrap();
    h.db.exec(
        "UPDATE item_record SET item_label = 'updated' WHERE item_id = 'i150'",
        &[],
    )
    .unwrap();
    h.reset();
    let steady = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": first["cookie"] }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(steady["rowsPatch"].as_array().unwrap().len(), 1);
    assert!(
        h.rows < 60,
        "non-binding limit window read {} rows instead of O(|changed|)",
        h.rows
    );
}

#[test]
fn caught_up_pull_read_cost() {
    let (mut h, cookie) = steady_host();
    let tables = item_tables();
    // drain the steady change first so the second pull is fully caught up.
    let body = json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie });
    let drained = h
        .transaction(|db| handle_query_pull(db, &tables, 4096, &body, "u1"))
        .unwrap();
    h.reset();
    let body2 =
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": drained["cookie"].clone() });
    let resp = h
        .transaction(|db| handle_query_pull(db, &tables, 4096, &body2, "u1"))
        .unwrap();
    assert_eq!(resp["unchanged"], json!(true));
    println!(
        "caught-up pull: {} statements, {} rows read",
        h.stmts, h.rows
    );
    assert!(h.stmts < 10, "caught-up pull issued {} statements", h.stmts);
    assert!(h.rows < 20, "caught-up pull read {} rows", h.rows);
}

// The pull path must reach engine bookkeeping by key, never by scan:
// `_zsync_log_segments` is WITHOUT ROWID with up to ~16 KiB payload rows, so
// a scan pages every retained payload on each pull; the group-seen probe and
// the desires filters scale with namespace size (groups, clients x queries)
// on every pull. Cloudflare bills every row scanned, so each of these is
// production money. Exercises the real engine, captures the statements it
// actually issues, and asserts none plans a scan of these tables.
#[test]
fn pull_path_never_scans_engine_tables() {
    let (mut h, cookie) = steady_host_with_retain(10);
    let tables = item_tables();
    // the log spans the setup's cookieless pull (which advances the floor and
    // drains stale segments) and the steady pull below (which scans for
    // changes). both phases' ledger statements are checked.
    let steady = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                10,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(steady["rowsPatch"].as_array().unwrap().len(), 1);
    let mut checked = 0;
    for line in &h.log {
        if !line.contains("_zsync_log_segments")
            && !line.contains("_zsync_client_group_seen")
            && !line.contains("_zsync_desires")
            && !line.contains("_zsync_row_refs")
        {
            continue;
        }
        let sql = line.split_once(' ').map(|(_, s)| s).unwrap_or(line);
        // EXPLAIN needs bound literals; 0 preserves each statement's index
        // choice (all binds here are version comparisons or key equalities).
        let plan =
            h.db.query(&format!("EXPLAIN QUERY PLAN {sql}").replace('?', "0"), &[])
                .unwrap();
        for row in &plan {
            if let Some(SqlValue::Text(detail)) = row.get("detail") {
                for table in [
                    "_zsync_log_segments",
                    "_zsync_client_group_seen",
                    "_zsync_desires",
                    "_zsync_row_refs",
                ] {
                    assert!(
                        !detail.contains(&format!("SCAN {table}")),
                        "engine statement plans a scan: {sql} -> {detail}"
                    );
                }
            }
        }
        checked += 1;
    }
    assert!(
        checked >= 4,
        "expected watermark, scan, and prune statements to be checked, saw {checked}"
    );
    // the setup's 2,000 writes must have rotated into several segments, so the
    // drain path above actually ran more than once; otherwise this check is
    // vacuous (e.g. after a rotation-threshold change).
    let drains = h
        .log
        .iter()
        .filter(|line| line.starts_with("exec DELETE FROM _zsync_log_segments"))
        .count();
    assert!(
        drains >= 2,
        "expected the prune drain to remove several stale segments, saw {drains}"
    );
    println!("checked {checked} ledger statements, none scans the segments table");
}

// upgrade a populated v5 database without resetting membership or its floor.
// pruning must seek even when every tombstone belongs to another group.
#[test]
fn global_tombstone_prune_preserves_retained_and_live_membership() {
    let (mut h, cookie) = steady_host();
    let tables = item_tables();
    h.db.conn
        .execute_batch(
            "DROP INDEX IF EXISTS _zsync_row_refs_removed_global;
         WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM rows WHERE n < 50000)
         INSERT INTO _zsync_row_refs
         SELECT 'other' || (n % 100), 'item', '{\"id\":\"old' || n || '\"}', 0, 0, 1 FROM rows;
         INSERT INTO _zsync_row_refs VALUES
           ('other0', 'item', '{\"id\":\"live\"}', 1, 0, 0),
           ('other0', 'item', '{\"id\":\"null\"}', 0, 0, NULL);",
        )
        .unwrap();
    let refs =
        h.db.query(
            "SELECT * FROM _zsync_row_refs ORDER BY clientGroupID, rowTable, rowPk",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.values)
        .collect::<Vec<_>>();
    let floor = sync_core::pull::floor(&mut h.db).unwrap();
    assert_eq!(floor, 0);
    let before = h.db.conn.total_changes();
    init_query_schema(&mut h).unwrap();
    init_query_schema(&mut h).unwrap();
    assert_eq!(
        h.db.conn.total_changes(),
        before,
        "upgrade and restart must write no data rows"
    );
    assert_eq!(sync_core::pull::floor(&mut h.db).unwrap(), floor);
    assert_eq!(
        h.db.query(
            "SELECT * FROM _zsync_row_refs ORDER BY clientGroupID, rowTable, rowPk",
            &[]
        )
        .unwrap()
        .into_iter()
        .map(|row| row.values)
        .collect::<Vec<_>>(),
        refs
    );

    h.reset();
    let response = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({"clientID": "c1", "clientGroupID": "g1", "cookie": cookie}),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(response["rowsPatch"].as_array().unwrap().len(), 1);
    let replay = h
        .log
        .iter()
        .find(|line| line.contains("addedVersion > ?"))
        .expect("real incremental pull must read group transitions");
    let plan =
        h.db.query(
            &format!(
                "EXPLAIN QUERY PLAN {}",
                replay.strip_prefix("query ").unwrap()
            )
            .replace('?', "0"),
            &[],
        )
        .unwrap();
    let mut searches = 0;
    for row in plan {
        if let Some(SqlValue::Text(detail)) = row.get("detail")
            && detail.starts_with("SEARCH _zsync_row_refs")
        {
            assert!(
                detail.contains("clientGroupID=?"),
                "replay must seek within its group: {detail}"
            );
            searches += 1;
        }
    }
    assert!(
        searches >= 2,
        "both replay branches must seek within the group"
    );
    let prune = h
        .log
        .iter()
        .find_map(|line| line.strip_prefix("exec DELETE FROM _zsync_row_refs WHERE refcount = 0"))
        .expect("real pull must prune tombstones");
    let sql = format!("DELETE FROM _zsync_row_refs WHERE refcount = 0{prune}");
    let mut statement = h.db.conn.prepare(&sql).unwrap();
    assert_eq!(statement.execute([floor]).unwrap(), 0);
    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
    assert!(
        steps < 100,
        "empty cutoff examined retained tombstones: {steps} VM steps"
    );
    println!("global prune with 50000 retained tombstones: {steps} VM steps, zero deletions");
    drop(statement);

    h.db.conn
        .execute_batch(
            "INSERT INTO _zsync_row_refs VALUES
           ('other0', 'item', '{\"id\":\"eligible\"}', 0, 0, 0),
           ('other99', 'item', '{\"id\":\"eligible\"}', 0, 0, 0);
         UPDATE item_record SET item_label = 'again' WHERE item_id = 'i612';",
        )
        .unwrap();
    h.transaction(|db| {
        handle_query_pull(
            db,
            &tables,
            4096,
            &json!({"clientID": "c1", "clientGroupID": "g1", "cookie": response["cookie"]}),
            "u1",
        )
    })
    .unwrap();
    assert_eq!(
        h.db.query(
            "SELECT * FROM _zsync_row_refs ORDER BY clientGroupID, rowTable, rowPk",
            &[]
        )
        .unwrap()
        .into_iter()
        .map(|row| row.values)
        .collect::<Vec<_>>(),
        refs,
        "prune must remove exactly the two eligible rows across groups, preserving retained, null-version and live refs"
    );
}

// A bulk membership flip must not cost a statement per row: 500 departures
// arrive as tiled multi-row writes, and the tombstones they stamp must replay
// to a lagging client of the same group (otherwise its rows ghost forever).
// The replay half is what would fail if the batched refcount upsert stamped
// addedVersion/removedVersion wrong.
#[test]
fn bulk_departure_write_cost_and_tombstone_replay() {
    let mut h = Meter::new();
    let tables = item_tables();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    for i in 0..2000 {
        h.db.exec(
            "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
            &[
                SqlValue::Text(format!("i{i}")),
                SqlValue::Text(format!("l{i}")),
                SqlValue::Real(i as f64),
            ],
        )
        .unwrap();
    }
    let full = json!({
        "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
        "queries": { "version": 1, "patch": [{ "op": "put", "hash": "q", "ast": { "table": "item" } }] },
    });
    let first = h
        .transaction(|db| handle_query_pull(db, &tables, 4096, &full, "u1"))
        .unwrap();
    let cookie0 = first["cookie"].clone();
    // a second client of the same group, fully synced, then left behind.
    let c2body = json!({
        "clientID": "c2", "clientGroupID": "g1", "cookie": cookie0,
        "queries": { "version": 1, "patch": [{ "op": "put", "hash": "q", "ast": { "table": "item" } }] },
    });
    let c2first = h
        .transaction(|db| handle_query_pull(db, &tables, 4096, &c2body, "u1"))
        .unwrap();
    assert_eq!(
        c2first["rowsPatch"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|op| op["op"] == "put")
            .count(),
        2000
    );
    for i in 0..500 {
        h.db.exec(
            &format!("DELETE FROM item_record WHERE item_id = 'i{i}'"),
            &[],
        )
        .unwrap();
    }
    h.reset();
    let before = h.db.conn.total_changes();
    let flip = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie0 }),
                "u1",
            )
        })
        .unwrap();
    let written = h.db.conn.total_changes() as i64 - before as i64;
    let dels = flip["rowsPatch"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|op| op["op"] == "del")
        .count();
    assert_eq!(dels, 500, "the flip must depart exactly the deleted rows");
    println!(
        "bulk 500-departure pull: {} statements, {} rows read, {written} rows written",
        h.stmts, h.rows
    );
    assert!(
        h.stmts < 120,
        "bulk departure issued {} statements (one per row would be ~1,500)",
        h.stmts
    );
    assert_eq!(
        written, 1000,
        "500 membership deletes plus 500 refcount tombstones, no more"
    );
    // the lagging client replays the same 500 departures from the tombstones.
    // upgrade/restart between the first departure and the lagging replay.
    h.db.exec("DROP INDEX IF EXISTS _zsync_row_refs_removed_global", &[])
        .unwrap();
    let before = h.db.conn.total_changes();
    init_query_schema(&mut h).unwrap();
    init_query_schema(&mut h).unwrap();
    assert_eq!(h.db.conn.total_changes(), before);
    let replay = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c2", "clientGroupID": "g1", "cookie": cookie0 }),
                "u1",
            )
        })
        .unwrap();
    let replay_dels = replay["rowsPatch"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|op| op["op"] == "del")
        .count();
    assert_eq!(
        replay_dels, 500,
        "a lagging client must replay every tombstoned departure or rows ghost"
    );
}

// The abandoned-group collector runs inside a real pull whenever pruning raises
// the floor and some group has fallen behind it. It must cost in proportion to
// the number of client groups, not to the membership rows of the groups that stay.
#[test]
fn abandoned_group_collector_does_not_scan_live_membership() {
    const RETAIN: i64 = 8;
    let (mut h, mut cookie) = steady_host_with_retain(RETAIN);
    let tables = item_tables();

    // a second live group holding far more membership than the collector may touch,
    // spread over a few hundred rows per query as a real store holds them.
    // the expired group has stale membership and a stale seen row; the orphan has
    // membership and no seen row at all (left by an older engine).
    h.db.conn
        .execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 29999)
             INSERT INTO _zsync_query_rows SELECT 'g-big', 'qb' || (i % 50), 'item',
               '{\"id\":\"big' || i || '\"}' FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 29999)
             INSERT INTO _zsync_row_refs SELECT 'g-big', 'item',
               '{\"id\":\"big' || i || '\"}', 1, 1, NULL FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 29999)
             INSERT INTO _zsync_query_state (clientGroupID, hash) SELECT 'g-big', 'qs' || i FROM n;
             INSERT INTO _zsync_client_group_seen VALUES ('g-big', 1000000);
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 99)
             INSERT INTO _zsync_query_rows SELECT 'g-expired', 'qe', 'item',
               '{\"id\":\"e' || i || '\"}' FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 99)
             INSERT INTO _zsync_row_refs SELECT 'g-expired', 'item',
               '{\"id\":\"e' || i || '\"}', 1, 1, NULL FROM n;
             INSERT INTO _zsync_query_state (clientGroupID, hash) VALUES ('g-expired', 'qe');
             INSERT INTO _zsync_client_group_seen VALUES ('g-expired', 0);
             INSERT INTO _zsync_query_rows VALUES ('g-orphan', 'qo', 'item', '{\"id\":\"o\"}');
             INSERT INTO _zsync_row_refs VALUES ('g-orphan', 'item', '{\"id\":\"o\"}', 1, 1, NULL);
             INSERT INTO _zsync_query_state (clientGroupID, hash) VALUES ('g-orphan', 'qo');",
        )
        .unwrap();
    let count = |h: &mut Meter, table: &str, group: &str| -> i64 {
        h.db.conn
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE clientGroupID = ?"),
                [group],
                |r| r.get(0),
            )
            .unwrap()
    };
    let live_before: Vec<i64> = ["_zsync_query_rows", "_zsync_row_refs", "_zsync_query_state"]
        .iter()
        .flat_map(|t| ["g1", "g-big"].map(|g| count(&mut h, t, g)))
        .collect();
    assert!(live_before.iter().all(|n| *n > 0));

    // history moves past the retained window while g1 keeps pulling; the first
    // pull that raises the floor past the stale seen row runs the collector.
    let mut collected = None;
    for i in 0..(RETAIN * 3) {
        h.db.exec(
            "UPDATE item_record SET item_label = ? WHERE item_id = 'i612'",
            &[SqlValue::Text(format!("v{i}"))],
        )
        .unwrap();
        h.reset();
        let body = json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie });
        let resp = h
            .transaction(|db| handle_query_pull(db, &tables, RETAIN, &body, "u1"))
            .unwrap();
        cookie = resp["cookie"].clone();
        if collected.is_none() && !h.collector_steps.is_empty() {
            collected = Some(h.collector_steps.clone());
        }
    }
    let steps = collected.expect("a real pull must run the collector");
    assert_eq!(steps.len(), 4, "one delete per membership table");

    for table in [
        "_zsync_query_rows",
        "_zsync_row_refs",
        "_zsync_query_state",
        "_zsync_query_inactive",
    ] {
        for group in ["g-expired", "g-orphan"] {
            assert_eq!(count(&mut h, table, group), 0, "{table} kept {group}");
        }
    }
    assert_eq!(
        h.db.conn
            .query_row(
                "SELECT count(*) FROM _zsync_client_group_seen WHERE clientGroupID = 'g-expired'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    let live_after: Vec<i64> = ["_zsync_query_rows", "_zsync_row_refs", "_zsync_query_state"]
        .iter()
        .flat_map(|t| ["g1", "g-big"].map(|g| count(&mut h, t, g)))
        .collect();
    assert_eq!(
        live_before, live_after,
        "live groups must keep all membership"
    );

    // 30,000 live rows per table sit beside a handful of groups. a full scan
    // costs over 350,000 VM steps per table; seeking by group costs a few
    // thousand, mostly deleting the 100 expired rows and their index entries.
    for (sql, vm) in &steps {
        println!("collector: {vm} VM steps: {sql}");
        assert!(
            *vm < 10_000,
            "collector scanned live membership: {vm} VM steps"
        );
    }
}

// A production-shaped client group: ~40 queries (half desired, half retained
// after the client stopped desiring them) over a project's agent feed, chat
// threads with their per-message part details, and part-detail windows, every
// one behind the project-membership permission EXISTS. Tables carry the replica
// indexes Contrast creates (projectId, threadId, createdAt, messageId) and no
// others. The pull carries no query change; an agent streamed one part detail
// and one event since the cookie, which is what a running factory does between
// every pull. It used to take about 1.15M VM steps: every thread query re-ran,
// each re-running its parent query once per dependent level and scanning the
// whole part-detail table, and the event feed sorted every event.
fn chat_tables() -> sync_core::Tables {
    sync_core::Tables::from_zero_schema(&json!({ "tables": {
        "project": { "columns": { "id": {"type":"string"}, "state": {"type":"string"} }, "primaryKey": ["id"] },
        "projectMember": { "columns": { "id": {"type":"string"}, "projectId": {"type":"string"},
            "userId": {"type":"string"}, "role": {"type":"string"} }, "primaryKey": ["id"] },
        "message": { "columns": { "id": {"type":"string"}, "projectId": {"type":"string"},
            "threadId": {"type":"string"}, "role": {"type":"string"}, "content": {"type":"string"},
            "createdAt": {"type":"number"} }, "primaryKey": ["id"] },
        "messagePartDetail": { "columns": { "id": {"type":"string"}, "messageId": {"type":"string"},
            "projectId": {"type":"string"}, "partIndex": {"type":"number"},
            "chunkIndex": {"type":"number"}, "content": {"type":"string"} }, "primaryKey": ["id"] },
        "agentEvent": { "columns": { "id": {"type":"string"}, "projectId": {"type":"string"},
            "agentId": {"type":"string"}, "type": {"type":"string"}, "content": {"type":"string"},
            "createdAt": {"type":"number"} }, "primaryKey": ["id"] },
        "sootTask": { "columns": { "id": {"type":"string"}, "projectId": {"type":"string"},
            "title": {"type":"string"}, "createdAt": {"type":"number"} }, "primaryKey": ["id"] },
    }}))
    .unwrap()
}

const CHAT_DDL: &str = "
    CREATE TABLE project (id TEXT, state TEXT, PRIMARY KEY (id));
    CREATE TABLE projectMember (id TEXT, projectId TEXT, userId TEXT, role TEXT, PRIMARY KEY (id));
    CREATE INDEX pm_project ON projectMember (projectId);
    CREATE INDEX pm_user ON projectMember (userId);
    CREATE TABLE message (id TEXT, projectId TEXT, threadId TEXT, role TEXT, content TEXT,
      createdAt REAL, PRIMARY KEY (id));
    CREATE INDEX message_project ON message (projectId);
    CREATE INDEX message_thread ON message (threadId);
    CREATE INDEX message_created ON message (createdAt);
    CREATE TABLE messagePartDetail (id TEXT, messageId TEXT, projectId TEXT, partIndex REAL,
      chunkIndex REAL, content TEXT, PRIMARY KEY (id));
    CREATE INDEX mpd_message ON messagePartDetail (messageId);
    CREATE TABLE agentEvent (id TEXT, projectId TEXT, agentId TEXT, type TEXT, content TEXT,
      createdAt REAL, PRIMARY KEY (id));
    CREATE INDEX ae_project ON agentEvent (projectId);
    CREATE INDEX ae_created ON agentEvent (createdAt);
    CREATE TABLE sootTask (id TEXT, projectId TEXT, title TEXT, createdAt REAL, PRIMARY KEY (id));
    CREATE INDEX task_project ON sootTask (projectId);
    INSERT INTO project VALUES ('p1', 'active');
    INSERT INTO projectMember VALUES ('pm1', 'p1', 'u1', 'owner'), ('pm2', 'p1', 'u2', 'viewer');
    WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 239)
      INSERT INTO message SELECT 'm' || i, 'p1', 't' || (i % 8), 'assistant', 'c', i FROM n;
    WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 2879)
      INSERT INTO messagePartDetail SELECT 'd' || i, 'm' || (i / 12), 'p1', (i % 12) / 4, i % 4, 'x' FROM n;
    WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 2999)
      INSERT INTO agentEvent SELECT 'e' || i, 'p1', 'a' || (i % 6), 'log', 'x', i FROM n;
    WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 59)
      INSERT INTO sootTask SELECT 'k' || i, 'p1', 'task', i FROM n;
";

fn simple(col: &str, op: &str, value: Value) -> Value {
    json!({ "type": "simple", "op": op, "left": { "type": "column", "name": col },
            "right": { "type": "literal", "value": value } })
}

// the permission every Contrast query carries: the row's project is live and
// the user is a member of it
fn project_permission() -> Value {
    json!({ "type": "correlatedSubquery", "op": "EXISTS", "related": {
    "correlation": { "parentField": ["projectId"], "childField": ["id"] },
    "subquery": { "table": "project", "alias": "zsubq_project", "where": { "type": "and", "conditions": [
        simple("state", "!=", json!("deleted")),
        { "type": "correlatedSubquery", "op": "EXISTS", "related": {
            "correlation": { "parentField": ["id"], "childField": ["projectId"] },
            "subquery": { "table": "projectMember", "alias": "zsubq_projectMember",
              "where": { "type": "and", "conditions": [
                simple("userId", "=", json!("u1")),
                { "type": "or", "conditions": [
                    simple("role", "=", json!("owner")), simple("role", "=", json!("viewer")) ] },
              ]}}}},
    ]}}}})
}

fn permitted(table: &str, mut conditions: Vec<Value>, rest: Value) -> Value {
    conditions.insert(0, project_permission());
    let mut ast = json!({ "table": table, "where": { "type": "and", "conditions": conditions } });
    for (key, value) in rest.as_object().unwrap() {
        ast[key] = value.clone();
    }
    ast
}

fn chat_queries() -> Vec<(String, Value)> {
    let mut queries = Vec::new();
    queries.push((
        "events".to_string(),
        permitted(
            "agentEvent",
            vec![simple("projectId", "=", json!("p1"))],
            json!({ "orderBy": [["createdAt", "desc"]], "limit": 200 }),
        ),
    ));
    for a in 0..6 {
        queries.push((
            format!("agent{a}"),
            permitted(
                "agentEvent",
                vec![simple("agentId", "=", json!(format!("a{a}")))],
                json!({ "orderBy": [["createdAt", "desc"]], "limit": 10 }),
            ),
        ));
    }
    for t in 0..8 {
        queries.push((
            format!("thread{t}"),
            permitted(
                "message",
                vec![simple("threadId", "=", json!(format!("t{t}")))],
                json!({ "orderBy": [["createdAt", "desc"], ["id", "desc"]], "limit": 50,
                  "related": [{ "correlation": { "parentField": ["id"], "childField": ["messageId"] },
                    "subquery": { "table": "messagePartDetail", "alias": "partDetails", "limit": 16,
                      "orderBy": [["partIndex", "asc"], ["chunkIndex", "asc"]],
                      "where": simple("partIndex", ">=", json!(-1)) }}] }),
            ),
        ));
    }
    for m in 0..12 {
        queries.push((
            format!("window{m}"),
            permitted(
                "messagePartDetail",
                vec![
                    simple("messageId", "=", json!(format!("m{}", 200 + m))),
                    simple("partIndex", ">=", json!(2)),
                ],
                json!({ "orderBy": [["partIndex", "asc"], ["chunkIndex", "asc"]], "limit": 64 }),
            ),
        ));
    }
    for k in 0..14 {
        queries.push((
            format!("task{k}"),
            permitted(
                "sootTask",
                vec![simple("createdAt", ">=", json!(k * 4))],
                json!({ "orderBy": [["createdAt", "asc"]], "limit": 3 }),
            ),
        ));
    }
    queries
}

#[test]
fn production_shaped_group_no_query_change_pull_read_cost() {
    let tables = chat_tables();
    let mut h = Meter::new();
    h.db.conn.execute_batch(CHAT_DDL).unwrap();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    let queries = chat_queries();
    let put: Vec<Value> = queries
        .iter()
        .map(|(hash, ast)| json!({ "op": "put", "hash": hash, "ast": ast }))
        .collect();
    let pull = |h: &mut Meter, body: Value| {
        h.transaction(|db| handle_query_pull(db, &tables, 4096, &body, "u1"))
            .unwrap()
    };
    let first = pull(
        &mut h,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
                "queries": { "version": 1, "patch": put } }),
    );
    // the client moved on from half its threads and windows; those stay
    // retained, as in production, where most of a group's queries are undesired
    let dels: Vec<Value> = queries
        .iter()
        .filter(|(hash, _)| {
            [
                "thread2", "thread3", "thread4", "thread5", "thread6", "thread7",
            ]
            .contains(&hash.as_str())
                || hash.starts_with("window") && hash.as_str() > "window1"
                || hash.starts_with("task") && hash.as_str() > "task3"
        })
        .map(|(hash, _)| json!({ "op": "del", "hash": hash }))
        .collect();
    let settled = pull(
        &mut h,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": first["cookie"],
                "queries": { "version": 2, "baseVersion": 1, "patch": dels } }),
    );
    // an agent streams the next chunk of its current message and logs an event
    h.db.conn
        .execute_batch(
            "INSERT INTO messagePartDetail VALUES ('d-new', 'm232', 'p1', 3, 0, 'x');
             INSERT INTO agentEvent VALUES ('e-new', 'p1', 'a1', 'log', 'x', 5000);",
        )
        .unwrap();
    h.reset();
    let resp = pull(
        &mut h,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": settled["cookie"] }),
    );
    let puts = resp["rowsPatch"].as_array().unwrap();
    assert!(
        puts.iter().any(|op| op["value"]["id"] == "d-new")
            && puts.iter().any(|op| op["value"]["id"] == "e-new"),
        "the streamed rows must reach the client: {puts:?}"
    );
    h.query_steps.sort_by(|a, b| b.0.cmp(&a.0));
    println!(
        "no-query-change pull: {} statements, {} rows returned, {} VM steps",
        h.stmts, h.rows, h.steps
    );
    for (steps, sql) in h.query_steps.iter().take(8) {
        println!("  {steps:7} {}", Meter::short(sql));
    }
    // what is left is the one thread whose message streamed (its messages'
    // part windows) and the two event windows the new event entered, each
    // re-read from its members rather than the table.
    assert!(h.stmts < 50, "pull issued {} statements", h.stmts);
    assert!(h.rows < 2_000, "pull returned {} rows", h.rows);
    assert!(h.steps < 80_000, "pull took {} VM steps", h.steps);
}

#[test]
fn binding_limit_window_updates_incrementally_with_boundary_cache() {
    let mut h = Meter::new();
    let tables = item_tables();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    for i in 0..500 {
        h.db.exec(
            "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
            &[
                SqlValue::Text(format!("i{i:03}")),
                SqlValue::Text(format!("label{i}")),
                SqlValue::Real(i as f64),
            ],
        )
        .unwrap();
    }
    let ast = json!({
        "table": "item",
        "where": { "type": "simple", "op": "=", "left": { "type": "column", "name": "done" },
                   "right": { "type": "literal", "value": false } },
        "orderBy": [["rank", "desc"]],
        "limit": 100,
    });
    let mut cache = BoundaryCache::new();
    let pull_cached = |h: &mut Meter, cache: &mut BoundaryCache, body: Value| {
        h.transaction(|db| handle_query_pull_cached(db, &tables, 4096, &body, "u1", cache))
            .unwrap()
    };

    // Initial pull warms the boundary cache (top 100 = i499..i400, boundary = i400).
    let first = pull_cached(
        &mut h,
        &mut cache,
        json!({
            "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
            "queries": { "version": 1, "patch": [{ "op": "put", "hash": "top100", "ast": ast }] },
        }),
    );
    assert_eq!(
        first["rowsPatch"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|op| op["op"] == "put")
            .count(),
        100
    );

    // Non-matching row write (done=1) advances watermark while !needs_recompute skips query.
    h.db.exec(
        "INSERT INTO item_record VALUES ('ignored', 'x', 9999.0, 1, NULL)",
        &[],
    )
    .unwrap();
    let after_skip = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": first["cookie"] }),
    );
    assert_eq!(after_skip["rowsPatch"].as_array().unwrap().len(), 0);

    // 1. In-window update: stays strictly above boundary -> O(|changed|) fast path!
    h.db.exec(
        "UPDATE item_record SET item_label = 'edited' WHERE item_id = 'i450'",
        &[],
    )
    .unwrap();
    h.reset();
    let in_win = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": after_skip["cookie"] }),
    );
    let in_patch = in_win["rowsPatch"].as_array().unwrap();
    assert_eq!(in_patch.len(), 1);
    assert_eq!(in_patch[0]["value"]["item_id"], "i450");
    assert_eq!(in_patch[0]["value"]["item_label"], "edited");
    assert!(
        h.rows < 60,
        "in-window binding LIMIT update read {} rows (expected < 60)",
        h.rows
    );

    // 2. Out-of-window update: stays strictly below boundary -> O(|changed|) fast path!
    h.db.exec(
        "UPDATE item_record SET sort_rank = 250.0 WHERE item_id = 'i100'",
        &[],
    )
    .unwrap();
    h.reset();
    let out_win = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": in_win["cookie"] }),
    );
    assert_eq!(out_win["rowsPatch"].as_array().unwrap().len(), 0);
    assert!(
        h.rows < 60,
        "out-of-window binding LIMIT update read {} rows (expected < 60)",
        h.rows
    );

    // 3. Drop below boundary: i450 falls to rank 50 -> evicts i450, promotes i399.
    h.db.exec(
        "UPDATE item_record SET sort_rank = 50.0 WHERE item_id = 'i450'",
        &[],
    )
    .unwrap();
    let dropped = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": out_win["cookie"] }),
    );
    let drop_patch = dropped["rowsPatch"].as_array().unwrap();
    assert!(
        drop_patch
            .iter()
            .any(|op| op["op"] == "del" && op["id"]["item_id"] == "i450")
            && drop_patch
                .iter()
                .any(|op| op["op"] == "put" && op["value"]["item_id"] == "i399"),
        "expected i450 evicted and i399 promoted: {drop_patch:?}"
    );

    // 4. After fallback, boundary updated to i399 -> next in-window update is fast again!
    h.db.exec(
        "UPDATE item_record SET item_label = 'fast-again' WHERE item_id = 'i460'",
        &[],
    )
    .unwrap();
    h.reset();
    let fast_again = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": dropped["cookie"] }),
    );
    assert_eq!(fast_again["rowsPatch"].as_array().unwrap().len(), 1);
    assert!(
        h.rows < 60,
        "post-fallback in-window update read {} rows (expected < 60)",
        h.rows
    );

    // 5. Rise above boundary: i100 jumps to rank 999 -> admits i100, evicts i399.
    h.db.exec(
        "UPDATE item_record SET sort_rank = 999.0 WHERE item_id = 'i100'",
        &[],
    )
    .unwrap();
    let rose = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": fast_again["cookie"] }),
    );
    let rise_patch = rose["rowsPatch"].as_array().unwrap();
    assert!(
        rise_patch
            .iter()
            .any(|op| op["op"] == "put" && op["value"]["item_id"] == "i100")
            && rise_patch
                .iter()
                .any(|op| op["op"] == "del" && op["id"]["item_id"] == "i399"),
        "expected i100 admitted and i399 evicted: {rise_patch:?}"
    );

    // 6. Boundary row touched directly (i400 deleted) -> evicts i400, promotes i399.
    h.db.exec("DELETE FROM item_record WHERE item_id = 'i400'", &[])
        .unwrap();
    let boundary_del = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": rose["cookie"] }),
    );
    let bdel_patch = boundary_del["rowsPatch"].as_array().unwrap();
    assert!(
        bdel_patch
            .iter()
            .any(|op| op["op"] == "del" && op["id"]["item_id"] == "i400")
            && bdel_patch
                .iter()
                .any(|op| op["op"] == "put" && op["value"]["item_id"] == "i399"),
        "expected i400 deleted and i399 promoted: {bdel_patch:?}"
    );

    // 7. After boundary deletion fallback, next in-window update is fast again!
    h.db.exec(
        "UPDATE item_record SET item_label = 'fast-3' WHERE item_id = 'i100'",
        &[],
    )
    .unwrap();
    h.reset();
    let fast3 = pull_cached(
        &mut h,
        &mut cache,
        json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": boundary_del["cookie"] }),
    );
    assert_eq!(fast3["rowsPatch"].as_array().unwrap().len(), 1);
    assert!(
        h.rows < 60,
        "post-boundary-delete in-window update read {} rows (expected < 60)",
        h.rows
    );
}

#[test]
fn boundary_cache_matches_uncached_with_null_order_by_values() {
    let tables = item_tables();
    let setup = || {
        let mut h = Meter::new();
        h.db.conn
            .execute_batch(
                "DROP TABLE item_record;
                 CREATE TABLE item_record (item_id TEXT PRIMARY KEY, item_label TEXT,
                 sort_rank REAL NOT NULL, is_done INTEGER NOT NULL, metadata_json TEXT)",
            )
            .unwrap();
        init_schema(&mut h, &tables).unwrap();
        init_query_schema(&mut h).unwrap();
        for i in 0..20 {
            let label = if i % 4 == 0 {
                SqlValue::Null
            } else {
                SqlValue::Text(format!("lbl_{i:02}"))
            };
            h.db.exec(
                "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
                &[
                    SqlValue::Text(format!("i{i:02}")),
                    label,
                    SqlValue::Real(i as f64),
                ],
            )
            .unwrap();
        }
        h
    };

    for dir in ["asc", "desc"] {
        let mut h_cached = setup();
        let mut h_plain = setup();
        let mut cache = BoundaryCache::new();
        let ast = json!({
            "table": "item",
            "orderBy": [["label", dir]],
            "limit": 8,
        });
        let init_body = json!({
            "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
            "queries": { "version": 1, "patch": [{ "op": "put", "hash": "q", "ast": ast }] },
        });
        let r1c = h_cached
            .transaction(|db| {
                handle_query_pull_cached(db, &tables, 4096, &init_body, "u1", &mut cache)
            })
            .unwrap();
        let r1p = h_plain
            .transaction(|db| handle_query_pull(db, &tables, 4096, &init_body, "u1"))
            .unwrap();
        assert_eq!(r1c, r1p, "initial pull mismatch for {dir}");

        let mutations = [
            "UPDATE item_record SET sort_rank = 100.0 WHERE item_id = 'i00'",
            "UPDATE item_record SET item_label = NULL WHERE item_id = 'i01'",
            "UPDATE item_record SET item_label = 'aaa' WHERE item_id = 'i16'",
            "UPDATE item_record SET item_label = 'zzz' WHERE item_id = 'i04'",
            "DELETE FROM item_record WHERE item_id = 'i08'",
            "INSERT INTO item_record VALUES ('i99', NULL, 99.0, 0, NULL)",
        ];
        let mut cookie_c = r1c["cookie"].clone();
        let mut cookie_p = r1p["cookie"].clone();
        for sql in mutations {
            h_cached.db.exec(sql, &[]).unwrap();
            h_plain.db.exec(sql, &[]).unwrap();
            let rc = h_cached
                .transaction(|db| {
                    handle_query_pull_cached(
                        db,
                        &tables,
                        4096,
                        &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                        "u1",
                        &mut cache,
                    )
                })
                .unwrap();
            let rp = h_plain
                .transaction(|db| {
                    handle_query_pull(
                        db,
                        &tables,
                        4096,
                        &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                        "u1",
                    )
                })
                .unwrap();
            assert_eq!(rc, rp, "pull mismatch for {dir} after `{sql}`");
            cookie_c = rc["cookie"].clone();
            cookie_p = rp["cookie"].clone();
        }
    }
}

#[test]
fn boundary_cache_tail_handles_streaming_top_inserts_and_multi_client() {
    let tables = item_tables();
    let setup = || {
        let mut h = Meter::new();
        init_schema(&mut h, &tables).unwrap();
        init_query_schema(&mut h).unwrap();
        for i in 0..500 {
            h.db.exec(
                "INSERT INTO item_record VALUES (?, ?, ?, 0, NULL)",
                &[
                    SqlValue::Text(format!("i{i:03}")),
                    SqlValue::Text(format!("label{i}")),
                    SqlValue::Real(i as f64),
                ],
            )
            .unwrap();
        }
        h
    };

    let mut hc = setup();
    let mut hp = setup();
    let mut cache = BoundaryCache::new();
    let ast = json!({
        "table": "item",
        "where": { "type": "simple", "op": "=", "left": { "type": "column", "name": "done" },
                   "right": { "type": "literal", "value": false } },
        "orderBy": [["rank", "desc"]],
        "limit": 100,
    });
    let init_body = json!({
        "clientID": "c1", "clientGroupID": "g1", "cookie": Value::Null,
        "queries": { "version": 1, "patch": [{ "op": "put", "hash": "top100", "ast": ast }] },
    });
    let r0c = hc
        .transaction(|db| handle_query_pull_cached(db, &tables, 4096, &init_body, "u1", &mut cache))
        .unwrap();
    let r0p = hp
        .transaction(|db| handle_query_pull(db, &tables, 4096, &init_body, "u1"))
        .unwrap();
    assert_eq!(r0c, r0p);

    let mut cookie_c = r0c["cookie"].clone();
    let mut cookie_p = r0p["cookie"].clone();
    let c2_old_cookie_c = cookie_c.clone();
    let c2_old_cookie_p = cookie_p.clone();

    // 1..=15 consecutive streaming inserts at the top stay O(|changed|) via tail eviction
    for step in 1..=15 {
        let sql = format!(
            "INSERT INTO item_record VALUES ('n{step:02}', 'new{step}', {}.0, 0, NULL)",
            500 + step
        );
        hc.db.exec(&sql, &[]).unwrap();
        hp.db.exec(&sql, &[]).unwrap();
        hc.reset();
        let rc = hc
            .transaction(|db| {
                handle_query_pull_cached(
                    db,
                    &tables,
                    4096,
                    &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                    "u1",
                    &mut cache,
                )
            })
            .unwrap();
        let rp = hp
            .transaction(|db| {
                handle_query_pull(
                    db,
                    &tables,
                    4096,
                    &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                    "u1",
                )
            })
            .unwrap();
        assert_eq!(rc, rp, "streaming insert step {step} mismatch");
        assert!(
            hc.rows < 60,
            "streaming insert step {step} read {} rows (expected < 60)",
            hc.rows
        );
        cookie_c = rc["cookie"].clone();
        cookie_p = rp["cookie"].clone();
    }

    // 16th insert exhausts the 16-entry tail -> falls back cleanly and refills tail
    let sql16 = "INSERT INTO item_record VALUES ('n16', 'new16', 516.0, 0, NULL)";
    hc.db.exec(sql16, &[]).unwrap();
    hp.db.exec(sql16, &[]).unwrap();
    let r16c = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let r16p = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(r16c, r16p, "16th insert fallback mismatch");
    cookie_c = r16c["cookie"].clone();
    cookie_p = r16p["cookie"].clone();

    // 17th: multi-row batch of 3 top inserts is fast again on the refilled tail
    for step in 17..=19 {
        let sql = format!(
            "INSERT INTO item_record VALUES ('n{step:02}', 'new{step}', {}.0, 0, NULL)",
            500 + step
        );
        hc.db.exec(&sql, &[]).unwrap();
        hp.db.exec(&sql, &[]).unwrap();
    }
    hc.reset();
    let r19c = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let r19p = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(r19c, r19p, "batch top insert mismatch");
    assert!(
        hc.rows < 70,
        "batch of 3 top inserts read {} rows (expected < 70)",
        hc.rows
    );
    cookie_c = r19c["cookie"].clone();
    cookie_p = r19p["cookie"].clone();

    // Existing member drops into the tail band [tail[0], tail.last()): trims tail safely,
    // and next top insert falls back cleanly instead of evicting the wrong row.
    let drop_into_band = "UPDATE item_record SET sort_rank = 420.5 WHERE item_id = 'i490'";
    hc.db.exec(drop_into_band, &[]).unwrap();
    hp.db.exec(drop_into_band, &[]).unwrap();
    hc.reset();
    let r_band_c = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let r_band_p = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(
        r_band_c, r_band_p,
        "member dropping into tail band mismatch"
    );
    assert!(
        hc.rows < 60,
        "member dropping into tail band read {} rows (expected < 60)",
        hc.rows
    );
    cookie_c = r_band_c["cookie"].clone();
    cookie_p = r_band_p["cookie"].clone();

    // Next insert after tail trim must fall back and still match uncached exactly
    let sql20 = "INSERT INTO item_record VALUES ('n20', 'new20', 520.0, 0, NULL)";
    hc.db.exec(sql20, &[]).unwrap();
    hp.db.exec(sql20, &[]).unwrap();
    let r20c = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let r20p = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(r20c, r20p, "insert after tail trim mismatch");
    cookie_c = r20c["cookie"].clone();
    cookie_p = r20p["cookie"].clone();

    // A second consecutive top insert after moving a member into the tail band
    // catches a missing tail trim (the first insert alone evicts the last row either way).
    let sql20b = "INSERT INTO item_record VALUES ('n20b', 'new20b', 520.5, 0, NULL)";
    hc.db.exec(sql20b, &[]).unwrap();
    hp.db.exec(sql20b, &[]).unwrap();
    let r20bc = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let r20bp = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(r20bc, r20bp, "second insert after tail trim mismatch");

    // Second client in same group catches up from old cookie after streaming evictions
    let sql21 = "INSERT INTO item_record VALUES ('n21', 'new21', 521.0, 0, NULL)";
    hc.db.exec(sql21, &[]).unwrap();
    hp.db.exec(sql21, &[]).unwrap();
    let rc2 = hc
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c2", "clientGroupID": "g1", "cookie": c2_old_cookie_c }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let rp2 = hp
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c2", "clientGroupID": "g1", "cookie": c2_old_cookie_p }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(rc2, rp2, "second client catch-up mismatch");
}

#[test]
fn claim_client_fast_path_skips_historical_group_clients() {
    let tables = item_tables();
    let mut h = Meter::new();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();
    let q = json!({
        "table": "item",
        "orderBy": [["rank", "desc"]],
        "limit": 5,
    });
    let r0 = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({
                    "clientID": "c-live",
                    "clientGroupID": "g1",
                    "cookie": Value::Null,
                    "queries": { "version": 1, "patch": [{ "op": "put", "hash": "h1", "ast": q }] },
                }),
                "u1",
            )
        })
        .unwrap();
    let cookie = r0["cookie"].clone();
    // Seed 200 retired clientIDs in the same group (typical long-lived daemon group).
    for i in 0..200 {
        h.db.exec(
            "INSERT INTO _zsync_clients (clientGroupID, clientID, lastMutationID, userID)
             VALUES ('g1', ?, ?, 'u1')",
            &[SqlValue::Text(format!("c-old-{i}")), SqlValue::Integer(i)],
        )
        .unwrap();
    }
    h.reset();
    let r1 = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c-live", "clientGroupID": "g1", "cookie": cookie }),
                "u1",
            )
        })
        .unwrap();
    assert_eq!(r1["unchanged"], json!(true));
    assert!(
        h.rows < 40,
        "unchanged pull with 200 retired clients in group read {} rows (expected < 40)",
        h.rows
    );
    // Cross-user rejection still fires immediately on the fast path.
    let err = h
        .transaction(|db| {
            handle_query_pull(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c-live", "clientGroupID": "g1", "cookie": cookie }),
                "u2",
            )
        })
        .unwrap_err();
    assert!(err.message.contains("different user"));
}

#[test]
fn unchanged_pull_caches_group_validation_and_invalidates_on_schema_change() {
    let tables = item_tables();
    let mut h = Meter::new();
    init_schema(&mut h, &tables).unwrap();
    init_query_schema(&mut h).unwrap();

    // Register 60 queries in one group (typical multi-screen / daemon client group).
    let patch: Vec<Value> = (0..60)
        .map(|i| {
            json!({
                "op": "put",
                "hash": format!("q{i:02}"),
                "ast": {
                    "table": "item",
                    "where": {
                        "type": "simple",
                        "op": "=",
                        "left": { "type": "column", "name": "label" },
                        "right": { "type": "literal", "value": format!("tag-{i}") },
                    },
                    "orderBy": [["rank", "desc"]],
                    "limit": 5,
                }
            })
        })
        .collect();
    let mut cache = BoundaryCache::new();
    let r0 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({
                    "clientID": "c1",
                    "clientGroupID": "g1",
                    "cookie": Value::Null,
                    "queries": { "version": 1, "patch": patch },
                }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let cookie = r0["cookie"].clone();

    // First unchanged pull runs has_uncomputed_queries + validate_active_queries and warms cache.
    h.reset();
    let r1 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    assert_eq!(r1["unchanged"], json!(true));
    let cold_rows = h.rows;
    let cold_steps = h.steps;
    assert!(
        cold_rows >= 60,
        "expected cold unchanged pull across 60 queries to return >= 60 rows, got {cold_rows}"
    );

    // Second unchanged pull hits validated_groups cache: O(1) rows read and VM steps.
    h.reset();
    let r2 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    assert_eq!(r2["unchanged"], json!(true));
    assert!(
        h.rows <= 6,
        "warm unchanged pull returned {} rows (expected <= 6, cold was {cold_rows})",
        h.rows
    );
    assert!(
        h.steps * 10 < cold_steps,
        "warm unchanged pull used {} VM steps (expected < 1/10th of cold {cold_steps})",
        h.steps
    );

    // Normal diff pull preserves validation cache for subsequent unchanged pulls.
    h.db.exec(
        "INSERT INTO item_record VALUES ('x1', 'tag-0', 10.0, 0, NULL)",
        &[],
    )
    .unwrap();
    let r3 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    let cookie3 = r3["cookie"].clone();
    h.reset();
    let r4 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie3 }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    assert_eq!(r4["unchanged"], json!(true));
    assert!(
        h.rows <= 12,
        "unchanged pull after normal diff read {} rows (expected <= 12)",
        h.rows
    );

    // Schema change (marking 'label' encrypted) invalidates the cache immediately
    // and rejects the stored query predicate on the next unchanged pull.
    let encrypted_tables = Tables::from_zero_schema(&json!({
        "schemaID": "test-enc",
        "tables": {
            "item": {
                "serverName": "item_record",
                "columns": {
                    "id": { "type": "string", "serverName": "item_id" },
                    "label": { "type": "string", "serverName": "item_label", "encrypted": true },
                    "rank": { "type": "number", "serverName": "sort_rank" },
                    "done": { "type": "boolean", "serverName": "is_done" },
                    "meta": { "type": "json", "serverName": "metadata_json" },
                },
                "primaryKey": ["id"],
            }
        }
    }))
    .unwrap();
    let err = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &encrypted_tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie3 }),
                "u1",
                &mut cache,
            )
        })
        .unwrap_err();
    assert!(
        err.message.contains("encrypted column"),
        "expected encrypted column error after schema change, got: {}",
        err.message
    );

    // Re-warm under original schema, then drop 'label' without changing schemaID:
    // structural fingerprint still invalidates and rejects the stored query.
    let r5 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie3 }),
                "u1",
                &mut cache,
            )
        })
        .unwrap();
    assert_eq!(r5["unchanged"], json!(true));
    let dropped_col_tables = Tables::from_zero_schema(&json!({
        "tables": {
            "item": {
                "serverName": "item_record",
                "columns": {
                    "id": { "type": "string", "serverName": "item_id" },
                    "rank": { "type": "number", "serverName": "sort_rank" },
                    "done": { "type": "boolean", "serverName": "is_done" },
                    "meta": { "type": "json", "serverName": "metadata_json" },
                },
                "primaryKey": ["id"],
            }
        }
    }))
    .unwrap();
    let err2 = h
        .transaction(|db| {
            handle_query_pull_cached(
                db,
                &dropped_col_tables,
                4096,
                &json!({ "clientID": "c1", "clientGroupID": "g1", "cookie": cookie3 }),
                "u1",
                &mut cache,
            )
        })
        .unwrap_err();
    assert!(
        err2.message.contains("unknown column"),
        "expected unknown column error after column drop, got: {}",
        err2.message
    );
}
