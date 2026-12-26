// shared access to the durable `_zsync_*` tables. every counter (watermark,
// floor, high-water, last-mutation-id) is read with CAST(x AS TEXT) and parsed
// to i64, and written as decimal text into INTEGER-affinity columns, so a value
// never passes through a float on any host (sol-m0's precision contract). all
// functions assume the host has a transaction open; none emits BEGIN/COMMIT.

use std::collections::BTreeMap;

use crate::db::{SqlValue, SyncDb};
use crate::error::EngineError;
use crate::ledger;

// bind an i64 counter as decimal text; INTEGER affinity coerces it losslessly
pub(crate) fn counter(value: i64) -> SqlValue {
    SqlValue::Text(value.to_string())
}

fn text(s: impl Into<String>) -> SqlValue {
    SqlValue::Text(s.into())
}

// parse the first column of the first row as an i64 counter (missing -> 0)
fn read_i64(db: &mut dyn SyncDb, sql: &str, params: &[SqlValue]) -> Result<i64, EngineError> {
    let rows = db.query(sql, params)?;
    match rows.first().and_then(|r| r.values.first()) {
        None | Some(SqlValue::Null) => Ok(0),
        Some(SqlValue::Text(s)) => s
            .parse::<i64>()
            .map_err(|_| EngineError::internal(format!("counter is not an integer: {s}"))),
        Some(SqlValue::Integer(i)) => Ok(*i),
        Some(other) => Err(EngineError::internal(format!(
            "counter has wrong type: {other:?}"
        ))),
    }
}

// the packed ledger's high watermark, bounded below by the durable high-water
// imported from retired journals during schema initialization.
pub(crate) fn watermark(db: &mut dyn SyncDb) -> Result<i64, EngineError> {
    let high = read_i64(
        db,
        "SELECT CAST(high AS TEXT) FROM _zsync_watermark WHERE lock = 1",
        &[],
    )?;
    let segment = ledger::watermark(db)?;
    Ok(high.max(segment))
}

pub(crate) fn floor(db: &mut dyn SyncDb) -> Result<i64, EngineError> {
    read_i64(
        db,
        "SELECT CAST(floor AS TEXT) FROM _zsync_meta WHERE lock = 1",
        &[],
    )
}

// size-bounded retention: prune packed segments at or below the retained
// cutoff, then raise the floor.
// Reports whether the floor actually advanced. Raising the floor is what
// strands an absent client group's membership, so it is also the only moment
// new groups become collectable; the query layer uses this to decide when to
// run `query::membership::collect_abandoned_client_groups`. Keeping that one
// signal means retention stays one decision, `retain_changes`, instead of a
// second knob that can disagree with it.
pub(crate) fn prune(db: &mut dyn SyncDb, retain_changes: i64) -> Result<bool, EngineError> {
    let watermark = watermark(db)?;
    let floor = floor(db)?;
    Ok(prune_known(db, watermark, floor, retain_changes)? != floor)
}

// the same prune with a watermark and floor the caller already read. the pull
// path reads both once up front and threads them through touch, prune, and the
// floor checks below, so one pull pays two bookkeeping reads instead of ten:
// the ledger is append-only inside the pull's transaction (nothing on the pull
// path writes it), so the watermark cannot move under us, and the floor only
// moves right here. returns the floor after (advanced or not).
pub(crate) fn prune_known(
    db: &mut dyn SyncDb,
    watermark: i64,
    floor: i64,
    retain_changes: i64,
) -> Result<i64, EngineError> {
    let cutoff = watermark.saturating_sub(retain_changes.max(0));
    if cutoff <= floor {
        return Ok(floor);
    }
    ledger::prune(db, cutoff)?;
    db.exec(
        "UPDATE _zsync_meta SET floor = ? WHERE lock = 1",
        &[counter(cutoff)],
    )?;
    Ok(cutoff)
}

// epoch bump: append a marker (advances the watermark past every cookie) and
// raise the floor past every prior watermark, so every client's next pull is a
// full snapshot.
pub(crate) fn invalidate(db: &mut dyn SyncDb) -> Result<(), EngineError> {
    let version = ledger::finalize(db, None, true)?;
    db.exec(
        "UPDATE _zsync_meta SET floor = ? WHERE lock = 1",
        &[counter(version)],
    )?;
    Ok(())
}

// guarded client-group claim (the reference core's claimClient / soot's
// claimStatement): bind the group to this user unless another user already owns
// it, adopting any userID-less rows. positional `?` only (DO has no ?N), so the
// repeated params are passed twice. 403 if a different user owns the group.
pub(crate) fn claim_client(
    db: &mut dyn SyncDb,
    client_group_id: &str,
    client_id: &str,
    user_id: &str,
) -> Result<(), EngineError> {
    // steady-state fast path: one primary-key lookup avoids scanning every
    // retired clientID row in the group twice when this client is already
    // claimed by user_id (no write path puts two owners in one group).
    let existing = db.query(
        "SELECT userID FROM _zsync_clients WHERE clientGroupID = ? AND clientID = ?",
        &[text(client_group_id), text(client_id)],
    )?;
    if let Some(row) = existing.first() {
        match row.values.first() {
            Some(SqlValue::Text(owner)) if owner == user_id => return Ok(()),
            Some(SqlValue::Text(_)) => {
                return Err(EngineError::forbidden(
                    "client group belongs to a different user",
                ));
            }
            _ => {}
        }
    }
    db.exec(
        "INSERT INTO _zsync_clients (clientGroupID, clientID, lastMutationID, userID)
         SELECT ?, ?, 0, ?
         WHERE NOT EXISTS (
           SELECT 1 FROM _zsync_clients
           WHERE clientGroupID = ? AND userID IS NOT NULL AND userID <> ?
         )
         ON CONFLICT (clientGroupID, clientID)
         DO UPDATE SET userID = excluded.userID WHERE userID IS NULL",
        &[
            text(client_group_id),
            text(client_id),
            text(user_id),
            text(client_group_id),
            text(user_id),
        ],
    )?;
    let owners = db.query(
        "SELECT DISTINCT userID FROM _zsync_clients
         WHERE clientGroupID = ? AND userID IS NOT NULL",
        &[text(client_group_id)],
    )?;
    for row in &owners {
        if let Some(SqlValue::Text(owner)) = row.values.first()
            && owner != user_id
        {
            return Err(EngineError::forbidden(
                "client group belongs to a different user",
            ));
        }
    }
    Ok(())
}

// Record that a group is still here, as a watermark rather than a clock. See
// `query::membership::collect_abandoned_client_groups` for why.
//
// Called from the query pull only. That is the whole population at risk: only a
// query pull builds membership, and only membership is collected. A group that
// pushes without ever pulling has nothing to protect, so touching it there
// would be a write with no reader — and `push::preflight` is public API that
// would have had to grow a retention parameter to do it.
//
// This must not write on a pull that is already caught up: a caught-up pull
// writes nothing, so a client retrying against a refusing server costs nothing
// per retry however long it keeps retrying (`pull_write_cost.rs`). A blind
// upsert here put one row on every pull and turned every retrying client into a
// billing timer.
//
// It does not need to. A group is safe from collection while its recorded
// watermark is at or above the floor, so the only refresh that changes anything
// is one for a group that has already fallen below. The `DO UPDATE … WHERE`
// makes that the database's decision in one statement: a group still above the
// floor modifies no row. A busy client therefore writes once per retention
// window instead of once per pull, and it refreshes before the same pull's
// prune, so it is never collected out from under itself.
//
// takes the watermark and floor the caller already read (see prune_known: one
// pull reads both once and reuses them everywhere).
pub(crate) fn touch_client_group(
    db: &mut dyn SyncDb,
    client_group_id: &str,
    watermark: i64,
    floor: i64,
    retain_changes: i64,
) -> Result<(), EngineError> {
    // The bound to clear is the floor this request is ABOUT to set, not the one
    // it found. A claim runs before the prune that raises the floor, so testing
    // against the current floor left a window exactly `retain_changes` wide in
    // which a group that had just pulled was still collected by that same
    // pull's prune.
    let floor_after = floor.max(watermark.saturating_sub(retain_changes.max(0)));
    db.exec(
        "INSERT INTO _zsync_client_group_seen (clientGroupID, watermark) VALUES (?, ?)
         ON CONFLICT (clientGroupID) DO UPDATE SET watermark = excluded.watermark
           WHERE _zsync_client_group_seen.watermark < ?",
        &[
            text(client_group_id),
            counter(watermark),
            counter(floor_after),
        ],
    )?;
    Ok(())
}

pub(crate) fn read_lmid(
    db: &mut dyn SyncDb,
    client_group_id: &str,
    client_id: &str,
) -> Result<i64, EngineError> {
    read_i64(
        db,
        "SELECT CAST(lastMutationID AS TEXT) FROM _zsync_clients
         WHERE clientGroupID = ? AND clientID = ?",
        &[text(client_group_id), text(client_id)],
    )
}

// the full current lmid map for a group (snapshot responses read it directly)
pub(crate) fn all_lmids(
    db: &mut dyn SyncDb,
    client_group_id: &str,
) -> Result<BTreeMap<String, i64>, EngineError> {
    let rows = db.query(
        "SELECT clientID, CAST(lastMutationID AS TEXT) AS lmid FROM _zsync_clients
         WHERE clientGroupID = ?",
        &[text(client_group_id)],
    )?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(SqlValue::Text(client)) = row.get("clientID") else {
            return Err(EngineError::internal("client identity is invalid"));
        };
        let lmid = match row.get("lmid") {
            Some(SqlValue::Text(value)) => value
                .parse::<i64>()
                .ok()
                .filter(|value| *value >= 0)
                .ok_or_else(|| EngineError::internal("client lmid is invalid"))?,
            Some(SqlValue::Integer(value)) if *value >= 0 => *value,
            _ => return Err(EngineError::internal("client lmid is invalid")),
        };
        out.insert(client.clone(), lmid);
    }
    Ok(out)
}

// advance a client's lmid beside an empty change envelope, so an lmid-only
// push still moves the cookie and settles on the next pull.
pub(crate) fn advance_lmid(
    db: &mut dyn SyncDb,
    client_group_id: &str,
    client_id: &str,
    mutation_id: i64,
) -> Result<(), EngineError> {
    ledger::finalize(db, Some((client_group_id, client_id, mutation_id)), false)?;
    Ok(())
}
