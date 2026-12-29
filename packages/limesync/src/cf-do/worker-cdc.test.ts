// @ts-expect-error - CJS module
import BedrockSqlite from 'bedrock-sqlite'
import { describe, expect, it, vi } from 'vitest'

import { isSqlMutation } from '../do-sql-tracking.js'
import { TransactionalCdc } from './cdc.js'
import { NumberStorageGuards } from './number-guards.js'
import {
  rollbackTxJournal,
  snapshotTxSchema,
  upgradeToTableSnapshot,
} from './tx-journal.js'
import { DurableWatermarkState } from './watermark.js'

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {
    constructor(ctx: unknown) {
      this.ctx = ctx
    }
  },
  RpcTarget: class {},
}))

const BetterSqlite3 = BedrockSqlite.Database

function createSqliteStorage() {
  const nativeDb = new BetterSqlite3(':memory:')
  const exec = (sql: string, ...params: unknown[]) => {
    const stmt = nativeDb.prepare(sql)
    let rows: Array<Record<string, unknown>> = []
    let rowsWritten = 0
    if (stmt.reader) {
      rows = stmt.all(...params)
    } else {
      rowsWritten = Number(stmt.run(...params).changes)
    }
    return {
      toArray: () => rows,
      [Symbol.iterator]: () => rows[Symbol.iterator](),
      one: () => rows[0],
      columnNames: stmt.reader ? stmt.columns().map((column: any) => column.name) : [],
      rowsWritten,
    }
  }
  return { nativeDb, sql: { exec } }
}

async function createWorkerCore() {
  const { ZeroDO } = await import('./worker.js')
  const storage = createSqliteStorage()
  const zero = Object.create(ZeroDO.prototype) as any
  zero.sql = storage.sql
  zero.cdc = new TransactionalCdc(storage.sql)
  zero.watermarks = new DurableWatermarkState(storage.sql)
  zero.writeBudget = { recordLogical() {} }
  zero.requestsSinceBoot = {
    fetch: 0,
    applicationSqlSessions: 0,
    applicationSqlReadSessions: 0,
    applicationSqlWriteSessions: 0,
    sqlStatements: 0,
  }
  zero.writeGrantWaitMs = { record() {} }
  zero.tableSchemas = new Map()
  zero.schemaTables = new Set<string>()
  zero.pendingChangesSchemaReady = false
  zero.applicationSqlWriter = null
  zero.applicationSqlReaders = new Set()
  zero.applicationSqlQueue = []
  zero.applicationSqlTurns = []
  zero.applicationSqlGrantStalls = []
  zero.applicationSqlGrantTimeouts = []
  zero.applicationSqlEvictions = []
  zero.applicationSqlDidCommit = () => {}
  // A real transaction boundary: an abort has to roll the SQLite side back, or
  // the cache-staleness regressions below cannot be observed at all.
  const runTransaction = <T>(work: () => T): T => {
    storage.nativeDb.exec('BEGIN')
    try {
      const result = work()
      storage.nativeDb.exec('COMMIT')
      return result
    } catch (error) {
      storage.nativeDb.exec('ROLLBACK')
      throw error
    }
  }
  zero.ctx = {
    id: {
      name: 'ns:proj-cost',
      toString: () => 'project-cost-object-id',
    },
    storage: {
      transaction: async <T>(work: () => T) => runTransaction(work),
      transactionSync: runTransaction,
    },
  }
  return { ...storage, zero }
}

function batchRequest(statements: unknown[]) {
  return new Request('http://do/batch', {
    method: 'POST',
    body: JSON.stringify({ statements }),
  })
}

const ITEM_TRACK = {
  physicalTableName: 'item',
  tableName: 'public.item',
  operation: 'INSERT' as const,
  rowColumns: ['id', 'body'],
}

describe('ZeroDO transactional CDC integration', () => {
  it('publishes a tracked write and its business-trigger side effect exactly once', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE channel (id TEXT PRIMARY KEY, message_count INTEGER NOT NULL)')
    sql.exec('CREATE TABLE message (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL)')
    zero.cdc.syncTables([
      { physicalTableName: 'channel', tableName: 'public.channel' },
      { physicalTableName: 'message', tableName: 'public.message' },
    ])
    sql.exec("INSERT INTO channel VALUES ('general', 0)")
    zero.cdc.drain()
    sql.exec(
      `CREATE TRIGGER message_count AFTER INSERT ON message BEGIN
         UPDATE channel SET message_count = message_count + 1 WHERE id = NEW.channel_id;
       END`
    )

    const result = zero.executeSQL(
      "INSERT INTO message VALUES ('m1', 'general') RETURNING *",
      [],
      {
        physicalTableName: 'message',
        tableName: 'public.message',
        operation: 'INSERT',
        rowColumns: ['id', 'channel_id'],
        returnRows: true,
      }
    )

    expect(result).toMatchObject({
      rows: [{ id: 'm1', channel_id: 'general' }],
      affectedRows: 1,
      capturedChanges: 2,
    })
    const changes = zero.readChangesSince(0)
    expect(changes).toHaveLength(2)
    expect(changes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          tableName: 'public.message',
          op: 'INSERT',
          rowData: { id: 'm1', channel_id: 'general' },
        }),
        expect.objectContaining({
          tableName: 'public.channel',
          op: 'UPDATE',
          rowData: { id: 'general', message_count: 1 },
          oldData: { id: 'general', message_count: 0 },
        }),
      ])
    )
  })

  it('keeps trigger-captured rows pending until the emulated transaction commits', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')

    zero.executeSQL(
      "INSERT INTO item VALUES ('a', 'pending') RETURNING *",
      [],
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        operation: 'INSERT',
        rowColumns: ['id', 'body'],
      },
      'tx-commit'
    )
    expect(zero.readChangesSince(0)).toEqual([])
    expect(zero.commitPendingTrackedChanges('tx-commit')).toBe(1)
    expect(zero.readChangesSince(0)).toMatchObject([
      { tableName: 'public.item', op: 'INSERT', rowData: { id: 'a', body: 'pending' } },
    ])

    zero.executeSQL(
      "UPDATE item SET body = 'rolled back' WHERE id = 'a' RETURNING *",
      [],
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        operation: 'UPDATE',
        rowColumns: ['id', 'body'],
      },
      'tx-rollback'
    )
    expect(sql.exec("SELECT body FROM item WHERE id = 'a'").one()).toEqual({
      body: 'rolled back',
    })
    expect(zero.rollbackPendingTrackedChanges('tx-rollback')).toBe(1)
    expect(sql.exec("SELECT body FROM item WHERE id = 'a'").one()).toEqual({
      body: 'pending',
    })
    expect(zero.deletePendingTrackedChanges('tx-rollback')).toBe(1)
    expect(zero.commitPendingTrackedChanges('tx-rollback')).toBe(0)
    expect(zero.readChangesSince(0)).toHaveLength(1)
  })

  it('uses private-table row images for rollback without publishing them', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE private_note (id TEXT PRIMARY KEY, body TEXT)')

    zero.executeSQL(
      "INSERT INTO private_note VALUES ('n1', 'private') RETURNING *",
      [],
      {
        physicalTableName: 'private_note',
        tableName: 'public.private_note',
        operation: 'INSERT',
        rowColumns: ['id', 'body'],
        publish: false,
      },
      'tx-private-commit'
    )
    expect(zero.commitPendingTrackedChanges('tx-private-commit')).toBe(0)
    expect(zero.readChangesSince(0)).toEqual([])
    expect(sql.exec('SELECT * FROM private_note').toArray()).toEqual([
      { id: 'n1', body: 'private' },
    ])

    zero.executeSQL(
      "UPDATE private_note SET body = 'discarded' WHERE id = 'n1' RETURNING *",
      [],
      {
        physicalTableName: 'private_note',
        tableName: 'public.private_note',
        operation: 'UPDATE',
        rowColumns: ['id', 'body'],
        publish: false,
      },
      'tx-private-rollback'
    )
    expect(zero.rollbackPendingTrackedChanges('tx-private-rollback')).toBe(1)
    zero.deletePendingTrackedChanges('tx-private-rollback')
    expect(sql.exec('SELECT * FROM private_note').toArray()).toEqual([
      { id: 'n1', body: 'private' },
    ])
    expect(zero.readChangesSince(0)).toEqual([])
  })

  it('rolls back an active application write when its capability is disposed', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE private_note (id TEXT PRIMARY KEY, body TEXT)')

    const registration = await zero.applicationSqlSession(
      'application-private-registration'
    )
    await registration.begin()
    await registration.registerTables([
      { table: 'private_note', publicTable: 'private.private_note', publish: false },
    ])
    await registration.commit()
    const session = await zero.applicationSqlSession('application-private-rollback')
    await session.begin()
    await session.exec("INSERT INTO private_note VALUES ('n1', 'discarded')")
    session[Symbol.dispose]()

    expect(sql.exec('SELECT * FROM private_note').toArray()).toEqual([])
    expect(zero.readChangesSince(0)).toEqual([])
  })

  it('reports a durable application commit only when it publishes CDC rows', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession('commit-registration')
    await registration.begin()
    await registration.registerTables([{ table: 'item', publicTable: 'public.item' }])
    await registration.commit()

    const committed = vi.fn()
    zero.applicationSqlDidCommit = committed
    const session = await zero.applicationSqlSession('published-commit')
    await session.begin()
    await session.exec("INSERT INTO item VALUES ('one', 'published')", [], {
      table: 'item',
      publicTable: 'public.item',
      kind: 'insert',
    })
    await session.commit()

    expect(sql.exec('SELECT * FROM item').toArray()).toEqual([
      { id: 'one', body: 'published' },
    ])
    expect(zero.readChangesSince(0)).toHaveLength(1)
    expect(committed).toHaveBeenCalledOnce()
    expect(committed).toHaveBeenCalledWith(true, true)
  })

  it('returns whether a commit published from commit and commitPreemptible', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
    sql.exec('CREATE TABLE private_note (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession('result-registration')
    await registration.begin()
    await registration.registerTables([
      { table: 'item', publicTable: 'public.item' },
      { table: 'private_note', publicTable: 'private.private_note', publish: false },
    ])
    await registration.commit()

    const tracked = await zero.applicationSqlSession('result-tracked')
    await tracked.begin()
    await tracked.exec("INSERT INTO item VALUES ('one', 'x')", [], {
      table: 'item',
      publicTable: 'public.item',
      kind: 'insert',
    })
    expect(await tracked.commit()).toEqual({ published: true })

    const untracked = await zero.applicationSqlSession('result-untracked')
    await untracked.begin()
    await untracked.exec("INSERT INTO private_note VALUES ('one', 'x')")
    expect(await untracked.commit()).toEqual({ published: false })

    const preemptible = await zero.applicationSqlSession('result-preemptible')
    await preemptible.begin()
    await preemptible.exec("INSERT INTO item VALUES ('two', 'x')", [], {
      table: 'item',
      publicTable: 'public.item',
      kind: 'insert',
    })
    expect(await preemptible.commitPreemptible()).toEqual({
      outcome: 'completed',
      value: { published: true },
    })
  })

  it('does not report private or no-op commits as published changes', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
    sql.exec('CREATE TABLE private_note (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession('non-published-registration')
    await registration.begin()
    await registration.registerTables([
      { table: 'item', publicTable: 'public.item' },
      { table: 'private_note', publicTable: 'private.private_note', publish: false },
    ])
    await registration.commit()

    const committed = vi.fn()
    zero.applicationSqlDidCommit = committed
    const privateSession = await zero.applicationSqlSession('private-commit')
    await privateSession.begin()
    await privateSession.exec("INSERT INTO private_note VALUES ('one', 'private')")
    await privateSession.commit()

    const noOpSession = await zero.applicationSqlSession('no-op-commit')
    await noOpSession.begin()
    await noOpSession.exec("UPDATE item SET body = 'missing' WHERE id = 'missing'", [], {
      table: 'item',
      publicTable: 'public.item',
      kind: 'update',
    })
    await noOpSession.commit()

    expect(sql.exec('SELECT * FROM private_note').toArray()).toEqual([
      { id: 'one', body: 'private' },
    ])
    expect(zero.readChangesSince(0)).toEqual([])
    // [published, changedData]. Neither commit publishes a change, for two
    // different reasons, and the second argument is what separates them: the
    // private insert really wrote a row and has to move the backup marker even
    // though nothing subscribes to it, while the no-op update matched nothing
    // and must not, or it tears a running export over a database that did not
    // move.
    expect(committed.mock.calls).toEqual([
      [false, true],
      [false, false],
    ])
  })

  it('serves historical change rows after an authoritative demote and publishes nothing new', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE usageLedger (id TEXT PRIMARY KEY, amount INTEGER)')

    const published = await zero.applicationSqlSession('demote-published-registration')
    await published.begin()
    await published.registerTables([
      { table: 'usageLedger', publicTable: 'public.usageLedger' },
    ])
    await published.exec("INSERT INTO usageLedger VALUES ('u1', 10)", [], {
      table: 'usageLedger',
      publicTable: 'public.usageLedger',
      kind: 'insert',
    })
    await published.commit()
    const history = zero.readChangesSince(0)
    expect(history).toMatchObject([
      {
        tableName: 'public.usageLedger',
        op: 'INSERT',
        rowData: { id: 'u1', amount: 10 },
      },
    ])

    const demote = await zero.applicationSqlSession('demote-registration')
    await demote.begin()
    await demote.registerTables([
      { table: 'usageLedger', publicTable: 'public.usageLedger', publish: false },
    ])
    await demote.commit()
    expect(
      sql
        .exec("SELECT publish FROM _orez_cdc_tables WHERE physical_table = 'usageLedger'")
        .one()
    ).toEqual({ publish: 0 })

    const write = await zero.applicationSqlSession('demoted-write')
    await write.begin()
    await write.exec("INSERT INTO usageLedger VALUES ('u2', 20)", [], {
      table: 'usageLedger',
      publicTable: 'public.usageLedger',
      kind: 'insert',
    })
    await write.commit()

    // the pre-demotion row still serves from its baked-in image; the new write
    // adds nothing to the changefeed
    expect(zero.readChangesSince(0)).toEqual(history)

    // rollback still restores from the private row images
    const rolledBack = await zero.applicationSqlSession('demoted-rollback')
    await rolledBack.begin()
    await rolledBack.exec("UPDATE usageLedger SET amount = 99 WHERE id = 'u2'")
    rolledBack[Symbol.dispose]()
    expect(sql.exec("SELECT amount FROM usageLedger WHERE id = 'u2'").one()).toEqual({
      amount: 20,
    })
  })

  it('does not report an application transaction that rolls back', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession('rollback-registration')
    await registration.begin()
    await registration.registerTables([{ table: 'item', publicTable: 'public.item' }])
    await registration.commit()

    const committed = vi.fn()
    zero.applicationSqlDidCommit = committed
    const session = await zero.applicationSqlSession('published-rollback')
    await session.begin()
    await session.exec("INSERT INTO item VALUES ('one', 'rolled back')", [], {
      table: 'item',
      publicTable: 'public.item',
      kind: 'insert',
    })
    await session.rollback()

    expect(sql.exec('SELECT * FROM item').toArray()).toEqual([])
    expect(zero.readChangesSince(0)).toEqual([])
    expect(committed).not.toHaveBeenCalled()
  })

  it.each(['"item"', 'main."item"', '"main"."item"'])(
    'defers the application schema snapshot and restores failed DDL on %s',
    async (target) => {
      const { sql, zero } = await createWorkerCore()
      sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
      sql.exec("INSERT INTO item VALUES ('kept', 'original')")

      const session = await zero.applicationSqlSession('application-schema-only')
      await session.begin()
      await session.query('SELECT * FROM item')
      await session.exec(
        'CREATE TABLE IF NOT EXISTS item (id TEXT PRIMARY KEY, body TEXT)'
      )
      await session.registerTables([{ table: 'item', publicTable: 'public.item' }])

      expect(
        sql
          .exec(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = '_orez_tx_schema'"
          )
          .toArray()
      ).toEqual([])

      await session.exec(`ALTER TABLE ${target} ADD COLUMN extra TEXT`)
      await session.exec("UPDATE item SET extra = 'scratch'")
      await expect(
        session.exec(`ALTER TABLE ${target} DROP COLUMN absent`)
      ).rejects.toThrow()
      expect(
        sql
          .exec(
            "SELECT name FROM _orez_tx_schema WHERE tx_id = 'application-schema-only'"
          )
          .toArray().length
      ).toBeGreaterThan(0)

      await session.rollback()
      expect(
        sql
          .exec('PRAGMA table_info(item)')
          .toArray()
          .map((column) => column.name)
      ).toEqual(['id', 'body'])
      expect(sql.exec('SELECT rowid, * FROM item').toArray()).toEqual([
        { rowid: 1, id: 'kept', body: 'original' },
      ])
    }
  )

  it('does not rewrite identical application table registrations after a cold start', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')

    const initial = await zero.applicationSqlSession('application-register-initial')
    await initial.begin()
    await initial.registerTables([{ table: 'item', publicTable: 'public.item' }])
    await initial.commit()

    // a new CDC instance has persisted registrations but no verified-table
    // cache, matching a durable object cold start.
    zero.cdc = new TransactionalCdc(sql)
    const before = Number(sql.exec('SELECT total_changes() AS value').one()?.value)

    const repeated = await zero.applicationSqlSession('application-register-repeated')
    await repeated.begin()
    await repeated.registerTables([{ table: 'item', publicTable: 'public.item' }])
    await repeated.commit()

    const after = Number(sql.exec('SELECT total_changes() AS value').one()?.value)
    expect(after - before).toBe(0)
  })

  it('commits a read-only application session while the write circuit is tripped', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY)')
    zero.writeBudget = {
      assertOpen() {
        throw new Error('row write budget exceeded')
      },
      recordLogical() {},
    }

    const session = await zero.applicationSqlSession('application-read-only')
    await session.begin()
    await expect(session.query('SELECT id FROM item')).resolves.toEqual([])
    await expect(session.commit()).resolves.toEqual({ published: false })
  })

  it('recovers an interrupted write whose foreign-key parent table is missing', async () => {
    const { sql, nativeDb, zero } = await createWorkerCore()
    // workerd always runs durable-object SQLite with foreign_keys on
    sql.exec('PRAGMA foreign_keys = ON')
    sql.exec('CREATE TABLE parent (id TEXT PRIMARY KEY)')
    sql.exec(
      'CREATE TABLE child (id TEXT PRIMARY KEY, ' +
        'parentId TEXT REFERENCES parent(id) ON DELETE CASCADE)'
    )
    sql.exec("INSERT INTO parent VALUES ('p1')")
    const registration = await zero.applicationSqlSession('application-fk-registration')
    await registration.begin()
    await registration.registerTables([{ table: 'child', publicTable: 'public.child' }])
    await registration.commit()
    const session = await zero.applicationSqlSession('application-fk-interrupted')
    await session.begin()
    await session.exec("INSERT INTO child VALUES ('c1', 'p1')")

    // the 2026-07-23 incident shape: by the time recovery runs, the parent
    // table is gone (dropped under a foreign_keys toggle mid-rebuild), so with
    // enforcement on EVERY statement on child fails at compile.
    sql.exec('PRAGMA foreign_keys = OFF')
    sql.exec('DROP TABLE parent')
    sql.exec('PRAGMA foreign_keys = ON')
    expect(() => sql.exec("DELETE FROM child WHERE id = 'c1'")).toThrow(/no such table/)

    const { ZeroDO } = await import('./worker.js')
    let recovery: Promise<void> | undefined
    const transaction = <T>(work: () => T): T => {
      nativeDb.exec('BEGIN')
      try {
        const value = work()
        nativeDb.exec('COMMIT')
        return value
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
    }
    new ZeroDO(
      {
        id: {
          name: 'ns:application-fk-interrupted',
          toString: () => 'application-fk-interrupted-object-id',
        },
        storage: {
          sql,
          get: async () => undefined,
          transaction: async <T>(work: () => T) => transaction(work),
          transactionSync: transaction,
        },
        blockConcurrencyWhile(work: () => Promise<void>) {
          recovery = work()
        },
      } as any,
      {} as any
    )
    await expect(recovery).resolves.toBeUndefined()

    expect(sql.exec('SELECT * FROM child').toArray()).toEqual([])
    expect(sql.exec('SELECT count(*) AS c FROM _zero_pending_changes').one()).toEqual({
      c: 0,
    })
    expect(sql.exec('PRAGMA foreign_keys').one()).toEqual({ foreign_keys: 1 })
  })

  it('wakes without writing and rebuilds older capture state, number guards and zero-http residue before the first write', async () => {
    const { sql, nativeDb, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession('stale-trigger-registration')
    await registration.begin()
    await registration.registerTables([{ table: 'item', publicTable: 'public.item' }])
    await registration.commit()
    // a version 3 namespace: its triggers staged every change in a buffer table
    sql.exec(
      'CREATE TABLE _orez_cdc_buffer (seq INTEGER PRIMARY KEY, table_name TEXT NOT NULL, ' +
        'op TEXT NOT NULL, row_json TEXT, old_json TEXT, new_rowid TEXT, old_rowid TEXT)'
    )
    const [trigger] = sql
      .exec(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%_insert'"
      )
      .toArray()
    sql.exec(`DROP TRIGGER "${String(trigger!.name)}"`)
    sql.exec(
      `CREATE TRIGGER "${String(trigger!.name)}" AFTER INSERT ON item BEGIN ` +
        "INSERT INTO _orez_cdc_buffer (table_name, op) VALUES ('public.item', 'INSERT'); END"
    )
    sql.exec('UPDATE _orez_cdc_tables SET schema_version = 3')
    const pendingSql = () =>
      String(
        sql
          .exec("SELECT sql FROM sqlite_master WHERE name = '_zero_pending_changes'")
          .toArray()[0]!.sql
      )
    const currentPending = pendingSql()
    sql.exec('DROP TABLE _zero_pending_changes')
    sql.exec(
      currentPending.replace(
        'id INTEGER PRIMARY KEY',
        'id INTEGER PRIMARY KEY AUTOINCREMENT'
      )
    )
    // and the retired zero-http engine's journal, still fed by a write trigger
    sql.exec(
      'CREATE TABLE _zsync_changes (watermark INTEGER PRIMARY KEY AUTOINCREMENT, "tableName" TEXT)'
    )
    sql.exec('INSERT INTO _zsync_changes (watermark, "tableName") VALUES (7, \'item\')')
    sql.exec(
      'CREATE TRIGGER _zsync_tr_item_i AFTER INSERT ON item BEGIN ' +
        'INSERT INTO _zsync_changes ("tableName") VALUES (\'item\'); END'
    )
    // and a number guard an earlier schema left, which the configured schema replaces
    sql.exec(
      'CREATE TRIGGER _orez_number_guard_retired_v4_insert AFTER INSERT ON item BEGIN SELECT 1; END'
    )
    const guards = () =>
      sql
        .exec(
          "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name GLOB '_orez_number_guard_*' ORDER BY name"
        )
        .toArray()
        .map((row) => String(row.name))

    const { ZeroDO } = await import('./worker.js')
    let boot: Promise<void> | undefined
    const transaction = <T>(work: () => T): T => {
      nativeDb.exec('BEGIN')
      try {
        const value = work()
        nativeDb.exec('COMMIT')
        return value
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
    }
    const schemaRows = () =>
      sql.exec('SELECT type, name, sql FROM sqlite_master ORDER BY name').toArray()
    const before = schemaRows()
    const changesBefore = Number(sql.exec('SELECT total_changes() AS c').one()!.c)
    const woken = new ZeroDO(
      {
        id: { name: 'ns:stale-trigger', toString: () => 'stale-trigger-object-id' },
        storage: {
          sql,
          get: async () => undefined,
          transaction: async <T>(work: () => T) => transaction(work),
          transactionSync: transaction,
        },
        blockConcurrencyWhile(work: () => Promise<void>) {
          boot = work()
        },
      } as any,
      {} as any,
      {
        tables: {
          item: {
            name: 'item',
            columns: { id: { type: 'string' }, body: { type: 'string' } },
            primaryKey: ['id'],
          },
        },
      } as any
    ) as any
    await expect(boot).resolves.toBeUndefined()
    expect(schemaRows()).toEqual(before)
    expect(Number(sql.exec('SELECT total_changes() AS c').one()!.c)).toBe(changesBefore)

    const rollbackFirstWrite = () => {
      woken.sql.exec("INSERT INTO item VALUES ('aborted', 'first write')").toArray()
      expect(guards()).toHaveLength(2)
      throw new Error('cancel first write')
    }
    expect(() => woken.atomicallySync(rollbackFirstWrite)).toThrow('cancel first write')
    expect(schemaRows()).toEqual(before)
    await expect(woken.atomically(rollbackFirstWrite)).rejects.toThrow(
      'cancel first write'
    )
    expect(schemaRows()).toEqual(before)

    const session = await woken.applicationSqlSession('stale-trigger-write')
    await session.begin()
    await session.exec("INSERT INTO item VALUES ('i1', 'first write')")
    await session.commit()
    // the emptied journal hands its ids out again; the next write still drains
    const next = await woken.applicationSqlSession('reused-pending-id')
    await next.begin()
    await next.exec("INSERT INTO item VALUES ('i2', 'second write')")
    await next.commit()

    expect(guards()).toHaveLength(2)
    expect(guards()).not.toContain('_orez_number_guard_retired_v4_insert')
    expect(
      sql.exec("SELECT name FROM sqlite_master WHERE name = '_orez_cdc_buffer'").toArray()
    ).toEqual([])
    expect(
      sql.exec("SELECT name FROM sqlite_master WHERE name GLOB '_zsync_*'").toArray()
    ).toEqual([{ name: '_zsync_watermark' }])
    expect(sql.exec('SELECT high FROM _zsync_watermark').toArray()).toEqual([{ high: 7 }])
    expect(
      sql.exec('SELECT DISTINCT schema_version FROM _orez_cdc_tables').toArray()
    ).toEqual([{ schema_version: 5 }])
    expect(pendingSql()).toBe(currentPending)
    expect(
      sql
        .exec("SELECT name FROM sqlite_sequence WHERE name = '_zero_pending_changes'")
        .toArray()
    ).toEqual([])
    expect(
      sql.exec('SELECT table_name, op, row_data FROM _zero_changes').toArray()
    ).toEqual([
      {
        table_name: 'public.item',
        op: 'INSERT',
        row_data: JSON.stringify({ id: 'i1', body: 'first write' }),
      },
      {
        table_name: 'public.item',
        op: 'INSERT',
        row_data: JSON.stringify({ id: 'i2', body: 'second write' }),
      },
    ])
  })

  it('recovers an interrupted application session before restoring a sticky write trip', async () => {
    const { sql, nativeDb, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE private_note (id TEXT PRIMARY KEY, body TEXT)')
    const registration = await zero.applicationSqlSession(
      'application-restart-registration'
    )
    await registration.begin()
    await registration.registerTables([
      { table: 'private_note', publicTable: 'private.private_note', publish: false },
    ])
    await registration.commit()
    const session = await zero.applicationSqlSession('application-restart')
    await session.begin()
    await session.exec("INSERT INTO private_note VALUES ('n1', 'interrupted')")

    const { ZeroDO } = await import('./worker.js')
    let recovery: Promise<void> | undefined
    let tripDeleted = false
    const transaction = <T>(work: () => T): T => {
      nativeDb.exec('BEGIN')
      try {
        const value = work()
        nativeDb.exec('COMMIT')
        return value
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
    }
    const recreated = new ZeroDO(
      {
        id: {
          name: 'ns:application-restart',
          toString: () => 'application-restart-object-id',
        },
        storage: {
          sql,
          get: async (key: string) =>
            key === '_orez_write_budget_tripped_at'
              ? {
                  at: 1_000,
                  windowRows: 900,
                  budget: 300,
                  windowMs: 300_000,
                  statement: {
                    sql: 'UPDATE private_note SET body = ? WHERE id = ?',
                    rowsWritten: 22,
                  },
                }
              : undefined,
          delete: async (key: string) => {
            if (key === '_orez_write_budget_tripped_at') tripDeleted = true
          },
          transaction: async <T>(work: () => T) => transaction(work),
          transactionSync: transaction,
        },
        blockConcurrencyWhile(work: () => Promise<void>) {
          recovery = work()
        },
      } as any,
      {
        OREZ_DO_WRITE_BUDGET_ROWS: '300',
        OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN: 'reopen-token',
      } as any
    )
    await expect(recovery).resolves.toBeUndefined()

    expect(sql.exec('SELECT * FROM private_note').toArray()).toEqual([])
    const status = await recreated.fetch(new Request('http://do/_orez/write-budget'))
    expect(await status.json()).toMatchObject({
      tripped: true,
      trippedWindowRows: 900,
      trippedStatement: {
        sql: 'UPDATE private_note SET body = ? WHERE id = ?',
        rowsWritten: 22,
      },
    })
    const reopened = await recreated.fetch(
      new Request('http://do/_orez/write-budget/reopen', {
        method: 'POST',
        headers: { 'x-orez-admin-token': 'reopen-token' },
      })
    )
    expect(reopened.status).toBe(200)
    expect(await reopened.json()).toMatchObject({ ok: true, tripped: false })
    expect(tripDeleted).toBe(true)
  })

  it('lets miniflare record the object name while the write circuit is tripped', async () => {
    const { sql, nativeDb } = await createWorkerCore()
    const { ZeroDO } = await import('./worker.js')
    let boot: Promise<void> | undefined
    const transaction = <T>(work: () => T): T => {
      nativeDb.exec('BEGIN')
      try {
        const value = work()
        nativeDb.exec('COMMIT')
        return value
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
    }
    const zero = new ZeroDO(
      {
        id: { name: 'ns:named', toString: () => 'named-object-id' },
        storage: {
          sql,
          get: async () => ({
            at: 1_000,
            windowRows: 900,
            budget: 300,
            windowMs: 300_000,
          }),
          transaction: async <T>(work: () => T) => transaction(work),
          transactionSync: transaction,
        },
        blockConcurrencyWhile(work: () => Promise<void>) {
          boot = work()
        },
      } as any,
      { OREZ_DO_WRITE_BUDGET_ROWS: '300' } as any
    )
    await expect(boot).resolves.toBeUndefined()

    // miniflare's class wrapper runs these on every boot of a named object
    sql.exec(
      'CREATE TABLE IF NOT EXISTS __miniflare_do_name (id INTEGER PRIMARY KEY, name TEXT)'
    )
    sql.exec('INSERT OR REPLACE INTO __miniflare_do_name (id, name) VALUES (1, ?)', 'ns')

    expect(zero.writeBudget.status().windowRows).toBe(0)
    expect(() => sql.exec('CREATE TABLE app (id TEXT)')).toThrow(/write budget exceeded/)
    expect(() => sql.exec('CREATE TABLE app2 (id TEXT) -- __miniflare_do_name')).toThrow(
      /write budget exceeded/
    )
  })

  it('reads the watermark without writing after an abort clears the table cache', async () => {
    const { sql } = createSqliteStorage()
    const watermarks = new DurableWatermarkState(sql)
    watermarks.ensureTables()
    // a tripped write budget refuses every mutation, even idempotent DDL
    let tripped = true
    const gated = {
      exec(statement: string, ...params: unknown[]) {
        if (tripped && isSqlMutation(statement)) throw new Error('write budget exceeded')
        return sql.exec(statement, ...params)
      },
    }
    const reader = new DurableWatermarkState(gated)
    expect(reader.current()).toBe(0)
    reader.invalidateCache()
    expect(reader.current()).toBe(0)
    tripped = false
    sql.exec('DROP TABLE _zero_changes')
    reader.invalidateCache()
    expect(reader.current()).toBe(0)
  })

  it('bills a schema migration without holding it to the write budget', async () => {
    const { sql, nativeDb } = await createWorkerCore()
    const { ZeroDO } = await import('./worker.js')
    let boot: Promise<void> | undefined
    const transaction = <T>(work: () => T): T => {
      nativeDb.exec('BEGIN')
      try {
        const value = work()
        nativeDb.exec('COMMIT')
        return value
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
    }
    const zero = new ZeroDO(
      {
        id: { name: 'ns:named', toString: () => 'named-object-id' },
        storage: {
          sql,
          get: async () => undefined,
          put: async () => {},
          transaction: async <T>(work: () => T) => transaction(work),
          transactionSync: transaction,
        },
        blockConcurrencyWhile(work: () => Promise<void>) {
          boot ??= work()
          return boot
        },
      } as any,
      { OREZ_DO_WRITE_BUDGET_ROWS: '50' } as any
    )
    await boot
    const rows = (table: string) =>
      `INSERT INTO ${table} (id) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) SELECT 'row-' || i FROM n`
    const migration = (zero as any).applicationSqlLocalClient('named', {
      maintenance: true,
    })
    await migration.exec('CREATE TABLE moved (id TEXT PRIMARY KEY)')
    await migration.exec(rows('moved'))

    expect(zero.writeBudget.status()).toMatchObject({ tripped: false, windowRows: 0 })
    expect(zero.writeBudget.status().billableRows).toBeGreaterThanOrEqual(100)
    const app = (zero as any).applicationSqlLocalClient('named')
    await app.exec("INSERT INTO moved (id) VALUES ('after')")
    await app.exec('CREATE TABLE copied (id TEXT PRIMARY KEY)')
    await expect(app.exec(rows('copied'))).rejects.toThrow(/write budget exceeded/)
    expect(zero.writeBudget.status().tripped).toBe(true)
  })

  it('captures a published side effect even when the initiating table is private', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE channel (id TEXT PRIMARY KEY, touched INTEGER NOT NULL)')
    sql.exec('CREATE TABLE private_event (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL)')
    zero.cdc.syncTables([{ physicalTableName: 'channel', tableName: 'public.channel' }])
    sql.exec("INSERT INTO channel VALUES ('general', 0)")
    zero.cdc.drain()
    sql.exec(
      `CREATE TRIGGER private_event_touch AFTER INSERT ON private_event BEGIN
         UPDATE channel SET touched = touched + 1 WHERE id = NEW.channel_id;
       END`
    )

    const result = zero.executeSQL(
      "INSERT INTO private_event VALUES ('e1', 'general')",
      [],
      undefined,
      'tx-private'
    )

    expect(result).toMatchObject({ capturedChanges: 1 })
    expect(zero.readChangesSince(0)).toEqual([])
    expect(zero.commitPendingTrackedChanges('tx-private')).toBe(1)
    expect(zero.readChangesSince(0)).toMatchObject([
      {
        tableName: 'public.channel',
        op: 'UPDATE',
        rowData: { id: 'general', touched: 1 },
        oldData: { id: 'general', touched: 0 },
      },
    ])
  })

  it('executes captured-table DDL and resumes CDC with the new row shape', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, removed TEXT, body TEXT)')
    zero.cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])

    expect(() =>
      zero.executeSQL('ALTER TABLE "item" DROP COLUMN "removed"')
    ).not.toThrow()
    const result = zero.executeSQL(
      "INSERT INTO item (id, body) VALUES ('a', 'new shape') RETURNING *",
      [],
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        operation: 'INSERT',
        rowColumns: ['id', 'body'],
      }
    )

    expect(result).toMatchObject({ capturedChanges: 1 })
    expect(zero.readChangesSince(0)).toMatchObject([
      {
        tableName: 'public.item',
        op: 'INSERT',
        rowData: { id: 'a', body: 'new shape' },
      },
    ])
  })
})

describe('ZeroDO cache state across an aborted storage transaction', () => {
  it('guards batch statements by declared column type or SQLite affinity', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE widget (createdAt timestamp)')

    const response = await zero.handleBatch(
      batchRequest([
        {
          sql: 'CREATE TABLE declared_match (id TEXT)',
          migrateIfColumnType: {
            table: 'widget',
            column: 'createdAt',
            declaredType: ' TIMESTAMP ',
          },
        },
        {
          sql: 'CREATE TABLE affinity_match (id TEXT)',
          migrateIfColumnType: {
            table: 'widget',
            column: 'createdAt',
            affinity: 'numeric',
          },
        },
        {
          sql: 'CREATE TABLE affinity_mismatch (id TEXT)',
          migrateIfColumnType: {
            table: 'widget',
            column: 'createdAt',
            affinity: 'integer',
          },
        },
      ])
    )

    expect(response.status).toBe(200)
    expect(
      sql
        .exec("SELECT name FROM sqlite_master WHERE name LIKE '%_match' ORDER BY name")
        .toArray()
    ).toEqual([{ name: 'affinity_match' }, { name: 'declared_match' }])
  })

  it('rejects a case-only column guard mismatch in /batch and rolls back the batch', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE user (id TEXT PRIMARY KEY, name TEXT)')
    sql.exec("INSERT INTO user VALUES ('u1', 'Ada'), ('u2', 'Grace')")
    sql.exec('CREATE TABLE user_copy (id TEXT PRIMARY KEY, name TEXT)')

    for (const guard of [
      { skipIfColumnMissing: { table: 'user', column: 'ID' } },
      { skipIfColumnExists: { table: 'user', column: 'ID' } },
      {
        migrateIfColumnType: {
          table: 'user',
          column: 'ID',
          declaredType: 'text',
        },
      },
    ]) {
      const response = await zero.handleBatch(
        batchRequest([
          {
            sql: 'INSERT INTO user_copy (id, name) SELECT id, name FROM user',
            ...guard,
          },
          { sql: 'DELETE FROM user' },
        ])
      )
      expect(response.status).toBe(500)
      expect(await response.json()).toEqual({
        error: 'migration guard for user.ID must use user.id',
      })
      expect(sql.exec('SELECT id, name FROM user ORDER BY id').toArray()).toEqual([
        { id: 'u1', name: 'Ada' },
        { id: 'u2', name: 'Grace' },
      ])
      expect(sql.exec('SELECT * FROM user_copy').toArray()).toEqual([])
    }
  })

  it('still captures a table whose registration a failed batch rolled back', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT UNIQUE)')

    // The batch registers `item`, installing its triggers and metadata, and
    // then trips the UNIQUE constraint. ctx.storage.transaction() rolls all of
    // it back, triggers included, while the CDC object still remembers
    // registering and verifying the table.
    const failed = await zero.handleBatch(
      batchRequest([
        { sql: "INSERT INTO item VALUES ('a', 'one')", track: ITEM_TRACK },
        { sql: "INSERT INTO item VALUES ('b', 'one')", track: ITEM_TRACK },
      ])
    )
    expect(failed.status).toBe(500)
    expect(sql.exec('SELECT count(*) AS c FROM item').one()).toEqual({ c: 0 })
    expect(
      sql.exec("SELECT count(*) AS c FROM sqlite_master WHERE type = 'trigger'").one()
    ).toEqual({ c: 0 })

    // A stale "registered and verified" cache would short-circuit ensureTable,
    // leave the table with no trigger, and drop this write from the changefeed.
    const ok = await zero.handleBatch(
      batchRequest([{ sql: "INSERT INTO item VALUES ('c', 'two')", track: ITEM_TRACK }])
    )
    expect(ok.status).toBe(200)
    expect(zero.readChangesSince(0)).toMatchObject([
      { tableName: 'public.item', op: 'INSERT', rowData: { id: 'c', body: 'two' } },
    ])
  })

  it('rebuilds the pending-changes and watermark tables a failed batch rolled back', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT UNIQUE)')

    // This batch creates _zero_pending_changes and _zero_changes as a side
    // effect of tracking, then aborts. Both CREATE TABLEs roll back while the
    // readiness flags still claim the tables exist.
    const failed = await zero.handleBatch(
      batchRequest([
        {
          sql: "INSERT INTO item VALUES ('a', 'one')",
          track: ITEM_TRACK,
          transactionID: 'tx-1',
        },
        { sql: "INSERT INTO item VALUES ('b', 'one')", track: ITEM_TRACK },
      ])
    )
    expect(failed.status).toBe(500)
    expect(zero.pendingChangesSchemaReady).toBe(false)

    // Stale flags would make these writes fail with "no such table".
    const ok = await zero.handleBatch(
      batchRequest([
        {
          sql: "INSERT INTO item VALUES ('c', 'two')",
          track: ITEM_TRACK,
          transactionID: 'tx-2',
        },
        { sql: "INSERT INTO item VALUES ('d', 'three')", track: ITEM_TRACK },
      ])
    )
    expect(ok.status).toBe(200)
    expect(zero.commitPendingTrackedChanges('tx-2')).toBe(1)
    expect(
      zero
        .readChangesSince(0)
        .map((change: any) => change.rowData.id)
        .sort()
    ).toEqual(['c', 'd'])
  })
})

describe('ZeroDO tracked writes on a table CDC cannot undo', () => {
  it('refuses a write whose hidden identity cannot be captured', async () => {
    const { sql, zero } = await createWorkerCore()
    const { TX_MANIFEST_DDL, TX_MANIFEST_TABLE, rollbackTxJournal } =
      await import('./tx-journal.js')
    // No primary key, and every rowid alias is shadowed by a real column, so
    // there is no stable identity to undo a row by.
    sql.exec('CREATE TABLE weird (rowid TEXT, _rowid_ TEXT, oid TEXT, body TEXT)')
    sql.exec("INSERT INTO weird VALUES ('r1', 'r2', 'r3', 'before')")

    // The transaction owner marked the table row-journaled before asking whether it
    // could capture it.
    sql.exec(TX_MANIFEST_DDL)
    sql.exec(
      `INSERT INTO "${TX_MANIFEST_TABLE}" (tx_id, owner, original, snapshot) VALUES (?, ?, ?, ?)`,
      'tx-weird',
      'orez-embed',
      'weird',
      ''
    )

    const before = sql.exec('SELECT * FROM weird').toArray()
    const objects = sql
      .exec('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name')
      .toArray()
    await expect(
      zero.atomically(() =>
        zero.executeSQL(
          "INSERT INTO weird VALUES ('r4', 'r5', 'r6', 'written')",
          [],
          {
            physicalTableName: 'weird',
            tableName: 'public.weird',
            operation: 'INSERT',
            rowColumns: ['body'],
          },
          'tx-weird'
        )
      )
    ).rejects.toThrow('cannot snapshot inaccessible row identity: weird')
    expect(sql.exec('SELECT * FROM weird').toArray()).toEqual(before)
    expect(
      sql.exec('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name').toArray()
    ).toEqual(objects)

    // no first-copy image can promise the inaccessible hidden identity.
    const manifest = sql
      .exec(`SELECT snapshot FROM "${TX_MANIFEST_TABLE}" WHERE tx_id = 'tx-weird'`)
      .toArray()
    expect(manifest).toHaveLength(1)
    expect(manifest[0].snapshot).toBe('')

    rollbackTxJournal(zero.sql, 'tx-weird')
    expect(sql.exec('SELECT body FROM weird').toArray()).toEqual([{ body: 'before' }])
  })
})

describe('versioned table snapshot identity and allocator restoration', () => {
  for (const consumer of ['schema', 'ordinary']) {
    it.each([
      [
        'text key',
        'id TEXT PRIMARY KEY, body TEXT',
        "INSERT INTO target (_rowid_,id,body) VALUES (7,'a','before'),(41,'b','before')",
      ],
      [
        'keyless',
        'body TEXT',
        "INSERT INTO target (_rowid_,body) VALUES (7,'before'),(41,'before')",
      ],
      [
        'integer key',
        'id INTEGER PRIMARY KEY, body TEXT',
        "INSERT INTO target VALUES (7,'before')",
      ],
      [
        'quoted allocator word',
        'id INTEGER PRIMARY KEY, body TEXT DEFAULT \'AUTOINCREMENT\', "AUTOINCREMENT" TEXT',
        "INSERT INTO target (id,body) VALUES (7,'before')",
      ],
      [
        'commented allocator word',
        'id INTEGER PRIMARY KEY /* AUTOINCREMENT */, body TEXT',
        "INSERT INTO target VALUES (7,'before')",
      ],
      [
        'descending integer key',
        'id INTEGER PRIMARY KEY DESC, body TEXT',
        "INSERT INTO target (_rowid_,id,body) VALUES (7,31,'before')",
      ],
      [
        'int key',
        'id INT PRIMARY KEY, body TEXT',
        "INSERT INTO target (_rowid_,id,body) VALUES (7,31,'before')",
      ],
      [
        'shadowed integer key',
        'id INTEGER PRIMARY KEY, body TEXT, _rowid_ TEXT, rowid TEXT, oid TEXT',
        "INSERT INTO target VALUES (7,'before','shadow1','shadow2','shadow3')",
      ],
      [
        'partial shadow',
        'id TEXT PRIMARY KEY, body TEXT, _ROWID_ TEXT, RowID TEXT',
        "INSERT INTO target (oid,id,body,_ROWID_,RowID) VALUES (7,'a','before','shadow1','shadow2')",
      ],
      [
        'generated',
        'id TEXT PRIMARY KEY, body TEXT, computed TEXT GENERATED ALWAYS AS (body || id) STORED',
        "INSERT INTO target (_rowid_,id,body) VALUES (7,'a','before')",
      ],
      [
        'int64',
        'id TEXT PRIMARY KEY, body TEXT',
        "INSERT INTO target (_rowid_,id,body) VALUES (-9223372036854775808,'min','before'),(9007199254740993,'wide','before'),(9223372036854775807,'max','before')",
      ],
      [
        'without rowid',
        'id TEXT PRIMARY KEY, body TEXT',
        "INSERT INTO target VALUES ('a','before')",
      ],
      [
        'deleted allocator',
        'id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT',
        "INSERT INTO target VALUES (7,'before'),(99,'deleted')",
      ],
    ])(`preserves %s through ${consumer} rollback`, async (name, columns, seed) => {
      const { sql, nativeDb } = await createWorkerCore()
      sql.exec(
        `CREATE TABLE target (${columns})${name === 'without rowid' ? ' WITHOUT ROWID' : ''}`
      )
      sql.exec(seed)
      if (name === 'deleted allocator') sql.exec('DELETE FROM target WHERE id=99')
      const { tableIdentity } = await import('./cdc.js')
      const identity = tableIdentity(sql, 'target')!
      const alias = identity.rowidAlias ?? identity.rowidColumn
      const projection = [
        ...(alias ? [`CAST("${alias}" AS TEXT) AS __identity`] : []),
        ...identity.columns.map((c) => `quote("${c}") AS "${c}"`),
      ].join(',')
      const dump = () => sql.exec(`SELECT ${projection} FROM target`).toArray()
      const before = dump()
      const sequence = () =>
        sql
          .exec(
            "SELECT CAST(seq AS TEXT) AS seq FROM sqlite_sequence WHERE name='target'"
          )
          .toArray()
      const beforeSequence = name === 'deleted allocator' ? sequence() : null
      const objects = sql
        .exec(
          "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE tbl_name='target' ORDER BY name"
        )
        .toArray()
      if (consumer === 'schema') {
        snapshotTxSchema(sql, 'identity', 'application', ['target'])
        sql.exec('ALTER TABLE target ADD COLUMN scratch INTEGER')
      } else upgradeToTableSnapshot(sql, 'identity', 'target', 'application')
      const metadata = sql
        .exec(
          "SELECT snapshot,snapshot_state FROM _orez_tx_manifest WHERE original='target'"
        )
        .one()
      expect(JSON.parse(String(metadata.snapshot_state))).toEqual({
        version: 2,
        table: 'target',
        rowid: identity.rowidColumn || identity.withoutRowid ? null : identity.rowidAlias,
        sequence: name === 'deleted allocator' ? 'i99' : false,
      })
      sql.exec("UPDATE target SET body='after'")
      nativeDb.exec('BEGIN')
      try {
        rollbackTxJournal(sql, 'identity')
        nativeDb.exec('COMMIT')
      } catch (error) {
        nativeDb.exec('ROLLBACK')
        throw error
      }
      expect(dump()).toEqual(before)
      expect(
        sql
          .exec(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE tbl_name='target' ORDER BY name"
          )
          .toArray()
      ).toEqual(objects)
      expect(sql.exec('SELECT * FROM _orez_tx_manifest').toArray()).toEqual([])
      if (beforeSequence) {
        expect(sequence()).toEqual(beforeSequence)
        sql.exec("INSERT INTO target (body) VALUES ('next')")
        expect(sql.exec("SELECT id FROM target WHERE body='next'").one()).toEqual({
          id: 100,
        })
      }
    })

    it.each([
      ['json', "snapshot_state = '{'", /JSON/],
      ['missing state', 'snapshot_state = NULL', /metadata does not match/],
      [
        'version',
        "snapshot_state = json_set(snapshot_state, '$.version', 3)",
        /identity metadata is corrupt/,
      ],
      [
        'table',
        "snapshot_state = json_set(snapshot_state, '$.table', 'wrong')",
        /identity metadata is corrupt/,
      ],
      [
        'rowid',
        "snapshot_state = json_set(snapshot_state, '$.rowid', NULL)",
        /identity metadata is corrupt/,
      ],
      [
        'allocator',
        "snapshot_state = json_set(snapshot_state, '$.sequence', 'i99')",
        /allocator does not match/,
      ],
      ['name', "snapshot = '_orez_tx_undo_v3_1'", /version\/name/],
    ])(
      `retains all persisted state when ${consumer} metadata has corrupt %s`,
      async (_name, corruption, expected) => {
        const { sql, zero } = await createWorkerCore()
        sql.exec('CREATE TABLE target (id TEXT PRIMARY KEY, body TEXT)')
        sql.exec("INSERT INTO target (rowid,id,body) VALUES (7,'kept','before')")
        sql.exec(
          'CREATE TABLE child (id INTEGER PRIMARY KEY, parent TEXT REFERENCES target(id) ON DELETE CASCADE)'
        )
        sql.exec("INSERT INTO child VALUES (11,'kept')")
        sql.exec('CREATE INDEX child_parent ON child(parent)')
        zero.cdc.syncTables([{ physicalTableName: 'target', tableName: 'public.target' }])
        await zero.atomically(() => {
          if (consumer === 'schema') {
            snapshotTxSchema(sql, 'corrupt', 'application', ['target'])
            const suspended = zero.cdc.beginSchemaChange(
              'ALTER TABLE target ADD COLUMN scratch INTEGER'
            )
            sql.exec('ALTER TABLE target ADD COLUMN scratch INTEGER')
            zero.cdc.finishSchemaChange(suspended)
          } else upgradeToTableSnapshot(sql, 'corrupt', 'target', 'application')
          sql.exec("UPDATE target SET body='pending'")
          sql.exec(`UPDATE _orez_tx_manifest SET ${corruption} WHERE original='target'`)
        })
        const dump = () => {
          const objects = sql
            .exec('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name')
            .toArray()
          const tables = objects.filter((o) => o.type === 'table')
          return {
            objects,
            rows: tables.map((table) => {
              const quoted = `"${String(table.name).replaceAll('"', '""')}"`
              const withoutRowid = /\bWITHOUT\s+ROWID\b/i.test(String(table.sql ?? ''))
              return {
                table: table.name,
                rows: sql
                  .exec(
                    withoutRowid
                      ? `SELECT * FROM ${quoted}`
                      : `SELECT rowid AS __saved_rowid,* FROM ${quoted} ORDER BY rowid`
                  )
                  .toArray(),
              }
            }),
          }
        }
        const before = dump()
        await expect(
          zero.atomically(() => rollbackTxJournal(sql, 'corrupt'))
        ).rejects.toThrow(expected)
        expect(dump()).toEqual(before)
      }
    )
  }

  it('upgrades a populated legacy manifest once without rewriting its existing image', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec(
      "CREATE TABLE _orez_tx_manifest (seq INTEGER PRIMARY KEY AUTOINCREMENT,tx_id TEXT NOT NULL,owner TEXT NOT NULL DEFAULT 'default',original TEXT NOT NULL,snapshot TEXT)"
    )
    sql.exec('CREATE TABLE older (id INTEGER PRIMARY KEY,body TEXT)')
    sql.exec("INSERT INTO older VALUES (7,'older')")
    sql.exec('CREATE TABLE _orez_tx_legacy AS SELECT * FROM older')
    sql.exec(
      "INSERT INTO _orez_tx_manifest (tx_id,owner,original,snapshot) VALUES ('older-tx','application','older','_orez_tx_legacy')"
    )
    sql.exec('CREATE TABLE target (id INTEGER PRIMARY KEY,body TEXT)')
    sql.exec("INSERT INTO target VALUES (11,'new')")
    const oldManifest = sql
      .exec("SELECT * FROM _orez_tx_manifest WHERE tx_id='older-tx'")
      .one()
    const oldImage = sql.exec('SELECT rowid,* FROM _orez_tx_legacy').toArray()
    const changesBeforeCopy = Number(sql.exec('SELECT total_changes() AS n').one().n)
    await zero.atomically(() =>
      upgradeToTableSnapshot(sql, 'new-tx', 'target', 'application')
    )
    const changesAfterCopy = Number(sql.exec('SELECT total_changes() AS n').one().n)
    expect(changesAfterCopy).toBeGreaterThan(changesBeforeCopy)
    expect(
      sql.exec("SELECT * FROM _orez_tx_manifest WHERE tx_id='older-tx'").one()
    ).toEqual({
      ...oldManifest,
      snapshot_state: null,
    })
    expect(sql.exec('SELECT rowid,* FROM _orez_tx_legacy').toArray()).toEqual(oldImage)
    upgradeToTableSnapshot(sql, 'new-tx', 'target', 'application')
    expect(Number(sql.exec('SELECT total_changes() AS n').one().n)).toBe(changesAfterCopy)
    await zero.atomically(() => rollbackTxJournal(sql, 'new-tx'))
    expect(sql.exec('SELECT * FROM target').toArray()).toEqual([{ id: 11, body: 'new' }])
    await zero.atomically(() => rollbackTxJournal(sql, 'older-tx'))
    expect(sql.exec('SELECT * FROM older').toArray()).toEqual([{ id: 7, body: 'older' }])
    expect(sql.exec('SELECT * FROM _orez_tx_manifest').toArray()).toEqual([])
  })
})

describe('ZeroDO triggered writes to private tables', () => {
  it.each(['rollback', 'recovery'] as const)(
    'restores unpublished side effects during %s',
    async (mode) => {
      const { sql, zero } = await createWorkerCore()
      const { TX_MANIFEST_DDL, TX_MANIFEST_TABLE, recoverTxJournal, rollbackTxJournal } =
        await import('./tx-journal.js')
      sql.exec('PRAGMA foreign_keys = ON')
      sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
      sql.exec(
        'CREATE TABLE xorezYaudit (' +
          'id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL, ' +
          'note TEXT)'
      )
      sql.exec(
        'CREATE TABLE azeroXprivate (' +
          'id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL, ' +
          'note TEXT)'
      )
      sql.exec("INSERT INTO item VALUES (1, 'kept')")
      sql.exec("INSERT INTO xorezYaudit VALUES (1, 1, 'kept')")
      sql.exec("INSERT INTO azeroXprivate VALUES (1, 1, 'kept')")
      zero.cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])
      // Creating the business trigger after CDC gives SQLite the adverse
      // trigger order: the private child write happens before the parent CDC
      // row is staged. private_audit is deliberately not registered.
      sql.exec(
        `CREATE TRIGGER xorezYcdcZhidden AFTER INSERT ON item BEGIN
           INSERT INTO xorezYaudit (item_id, note) VALUES (NEW.id, 'private');
           INSERT INTO azeroXprivate (item_id, note) VALUES (NEW.id, 'private');
         END`
      )

      const txID = `tx-trigger-${mode}`
      sql.exec(TX_MANIFEST_DDL)
      sql.exec(
        `INSERT INTO "${TX_MANIFEST_TABLE}" (tx_id, owner, original, snapshot) VALUES (?, ?, ?, ?)`,
        txID,
        'orez-embed',
        'item',
        ''
      )
      zero.executeSQL(
        "INSERT INTO item VALUES (2, 'rolled back') RETURNING *",
        [],
        {
          physicalTableName: 'item',
          tableName: 'public.item',
          operation: 'INSERT',
          rowColumns: ['id', 'body'],
        },
        txID
      )
      expect(sql.exec('SELECT count(*) AS c FROM item').one()).toEqual({ c: 2 })
      expect(sql.exec('SELECT count(*) AS c FROM xorezYaudit').one()).toEqual({ c: 2 })
      expect(sql.exec('SELECT count(*) AS c FROM azeroXprivate').one()).toEqual({ c: 2 })
      expect(
        sql
          .exec(
            `SELECT undoable FROM _zero_pending_changes WHERE transaction_id = ?`,
            txID
          )
          .toArray()
        // Was `undoable: 0`, when any snapshot in the statement marked every
        // captured row snapshot-owned. That was an implementation detail, not
        // the behaviour: `item` is captured, so row undo can restore it, and
        // only the two unregistered private targets ever needed a copy. The
        // behaviour is still asserted below, where all three tables come back.
      ).toEqual([{ undoable: 1 }])

      await zero.atomically(() => {
        const beforeRollback = (id: string) => zero.rollbackPendingTrackedChanges(id)
        if (mode === 'rollback') {
          beforeRollback(txID)
          rollbackTxJournal(zero.sql, txID)
        } else {
          expect(recoverTxJournal(zero.sql, 'orez-embed', beforeRollback)).toEqual([txID])
        }
        zero.deletePendingTrackedChanges(txID)
      })

      expect(sql.exec('SELECT * FROM item ORDER BY id').toArray()).toEqual([
        { id: 1, body: 'kept' },
      ])
      expect(sql.exec('SELECT * FROM xorezYaudit ORDER BY id').toArray()).toEqual([
        { id: 1, item_id: 1, note: 'kept' },
      ])
      expect(sql.exec('SELECT * FROM azeroXprivate ORDER BY id').toArray()).toEqual([
        { id: 1, item_id: 1, note: 'kept' },
      ])
    }
  )
})

describe('ZeroDO implicit foreign-key side effects', () => {
  it.each(['rollback', 'recovery'] as const)(
    'restores a cascading WITHOUT ROWID key update during %s',
    async (mode) => {
      const { sql, zero } = await createWorkerCore()
      const { TX_MANIFEST_DDL, TX_MANIFEST_TABLE, recoverTxJournal, rollbackTxJournal } =
        await import('./tx-journal.js')
      sql.exec('PRAGMA foreign_keys = ON')
      sql.exec('CREATE TABLE parent (id INTEGER PRIMARY KEY)')
      sql.exec(
        'CREATE TABLE child (' +
          'parent_id INTEGER PRIMARY KEY REFERENCES parent(id) ON UPDATE CASCADE' +
          ') WITHOUT ROWID'
      )
      sql.exec('INSERT INTO parent VALUES (1)')
      sql.exec('INSERT INTO child VALUES (1)')
      zero.cdc.syncTables([
        { physicalTableName: 'parent', tableName: 'public.parent' },
        { physicalTableName: 'child', tableName: 'public.child' },
      ])

      const txID = `tx-cascade-${mode}`
      sql.exec(TX_MANIFEST_DDL)
      sql.exec(
        `INSERT INTO "${TX_MANIFEST_TABLE}" (tx_id, owner, original, snapshot) VALUES (?, ?, ?, ?)`,
        txID,
        'orez-embed',
        'parent',
        ''
      )
      zero.executeSQL(
        'UPDATE parent SET id = 2 RETURNING *',
        [],
        {
          physicalTableName: 'parent',
          tableName: 'public.parent',
          operation: 'UPDATE',
          rowColumns: ['id'],
        },
        txID
      )
      expect(sql.exec('SELECT * FROM parent').toArray()).toEqual([{ id: 2 }])
      expect(sql.exec('SELECT * FROM child').toArray()).toEqual([{ parent_id: 2 }])
      expect(
        sql
          .exec(
            `SELECT undoable FROM _zero_pending_changes WHERE transaction_id = ? ORDER BY id`,
            txID
          )
          .toArray()
        // Was `[0, 0]`, when both tables were snapshot-owned. `parent`
        // flipping to 1 is the change: it is captured, so row undo restores it
        // and it no longer needs a copy. `child` stays 0 on purpose, and that
        // is the load-bearing half -- it is reached by ON UPDATE CASCADE, and
        // rollback suspends TRIGGERS but cannot suspend a foreign key, so
        // undoing `parent` re-fires the action against `child`, whose own undo
        // then matches nothing. The behaviour both values encode is asserted
        // below, where parent and child are each back at 1.
      ).toEqual([{ undoable: 0 }, { undoable: 1 }])

      await zero.atomically(() => {
        const beforeRollback = (id: string) => zero.rollbackPendingTrackedChanges(id)
        if (mode === 'rollback') {
          beforeRollback(txID)
          rollbackTxJournal(zero.sql, txID)
        } else {
          expect(recoverTxJournal(zero.sql, 'orez-embed', beforeRollback)).toEqual([txID])
        }
        zero.deletePendingTrackedChanges(txID)
      })
      expect(sql.exec('SELECT * FROM parent').toArray()).toEqual([{ id: 1 }])
      expect(sql.exec('SELECT * FROM child').toArray()).toEqual([{ parent_id: 1 }])
    }
  )

  // Side-effect discovery follows ON DELETE actions only for a delete, so this
  // is the control that the narrowing did not take the cascade snapshot away
  // from the operation that actually fires it. The cascaded child rows carry no
  // before-image of their own; only the table snapshot brings them back.
  it.each(['rollback', 'recovery'] as const)(
    'restores rows erased by ON DELETE CASCADE and ON DELETE SET NULL during %s',
    async (mode) => {
      const { sql, zero } = await createWorkerCore()
      const { TX_MANIFEST_DDL, TX_MANIFEST_TABLE, recoverTxJournal, rollbackTxJournal } =
        await import('./tx-journal.js')
      sql.exec('PRAGMA foreign_keys = ON')
      sql.exec('CREATE TABLE agent (id INTEGER PRIMARY KEY, claim INTEGER)')
      sql.exec(
        'CREATE TABLE agentEvent (' +
          'id INTEGER PRIMARY KEY, ' +
          'agent_id INTEGER REFERENCES agent(id) ON DELETE CASCADE, body TEXT)'
      )
      sql.exec(
        'CREATE TABLE agentPin (' +
          'id INTEGER PRIMARY KEY, ' +
          'agent_id INTEGER REFERENCES agent(id) ON DELETE SET NULL, body TEXT)'
      )
      sql.exec('INSERT INTO agent VALUES (1, 100), (2, 200)')
      sql.exec("INSERT INTO agentEvent VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'other')")
      sql.exec("INSERT INTO agentPin VALUES (1, 1, 'pinned'), (2, 2, 'other')")
      zero.cdc.syncTables([{ physicalTableName: 'agent', tableName: 'public.agent' }])

      const txID = `tx-delete-cascade-${mode}`
      sql.exec(TX_MANIFEST_DDL)
      sql.exec(
        `INSERT INTO "${TX_MANIFEST_TABLE}" (tx_id, owner, original, snapshot) VALUES (?, ?, ?, ?)`,
        txID,
        'orez-embed',
        'agent',
        ''
      )
      zero.executeSQL(
        'DELETE FROM agent WHERE id = 1 RETURNING *',
        [],
        {
          physicalTableName: 'agent',
          tableName: 'public.agent',
          operation: 'DELETE',
          rowColumns: ['id', 'claim'],
        },
        txID
      )
      expect(sql.exec('SELECT id FROM agent ORDER BY id').toArray()).toEqual([{ id: 2 }])
      expect(sql.exec('SELECT id FROM agentEvent ORDER BY id').toArray()).toEqual([
        { id: 3 },
      ])
      expect(sql.exec('SELECT id, agent_id FROM agentPin ORDER BY id').toArray()).toEqual(
        [
          { id: 1, agent_id: null },
          { id: 2, agent_id: 2 },
        ]
      )

      await zero.atomically(() => {
        const beforeRollback = (id: string) => zero.rollbackPendingTrackedChanges(id)
        if (mode === 'rollback') {
          beforeRollback(txID)
          rollbackTxJournal(zero.sql, txID)
        } else {
          expect(recoverTxJournal(zero.sql, 'orez-embed', beforeRollback)).toEqual([txID])
        }
        zero.deletePendingTrackedChanges(txID)
      })

      expect(sql.exec('SELECT * FROM agent ORDER BY id').toArray()).toEqual([
        { id: 1, claim: 100 },
        { id: 2, claim: 200 },
      ])
      expect(sql.exec('SELECT * FROM agentEvent ORDER BY id').toArray()).toEqual([
        { id: 1, agent_id: 1, body: 'a' },
        { id: 2, agent_id: 1, body: 'b' },
        { id: 3, agent_id: 2, body: 'other' },
      ])
      expect(sql.exec('SELECT * FROM agentPin ORDER BY id').toArray()).toEqual([
        { id: 1, agent_id: 1, body: 'pinned' },
        { id: 2, agent_id: 2, body: 'other' },
      ])
    }
  )

  // The heartbeat shape that tripped soot's write budget: renewing one column
  // on the parent must not copy the child table it can only cascade into on a
  // delete, and the parent's own row still has to roll back.
  it('renews a parent column without snapshotting its ON DELETE CASCADE child', async () => {
    const { sql, zero } = await createWorkerCore()
    const { TX_MANIFEST_DDL, TX_MANIFEST_TABLE, rollbackTxJournal } =
      await import('./tx-journal.js')
    sql.exec('PRAGMA foreign_keys = ON')
    sql.exec('CREATE TABLE agent (id INTEGER PRIMARY KEY, claim INTEGER)')
    sql.exec(
      'CREATE TABLE agentEvent (' +
        'id INTEGER PRIMARY KEY, ' +
        'agent_id INTEGER REFERENCES agent(id) ON DELETE CASCADE, body TEXT)'
    )
    sql.exec('INSERT INTO agent VALUES (1, 100)')
    for (let id = 1; id <= 50; id++) {
      sql.exec('INSERT INTO agentEvent VALUES (?, 1, ?)', id, `event-${id}`)
    }
    zero.cdc.syncTables([{ physicalTableName: 'agent', tableName: 'public.agent' }])

    const txID = 'tx-claim-renewal'
    sql.exec(TX_MANIFEST_DDL)
    sql.exec(
      `INSERT INTO "${TX_MANIFEST_TABLE}" (tx_id, owner, original, snapshot) VALUES (?, ?, ?, ?)`,
      txID,
      'orez-embed',
      'agent',
      ''
    )
    zero.executeSQL(
      'UPDATE agent SET claim = 999 WHERE id = 1 RETURNING *',
      [],
      {
        physicalTableName: 'agent',
        tableName: 'public.agent',
        operation: 'UPDATE',
        rowColumns: ['id', 'claim'],
      },
      txID
    )

    const snapshots = sql
      .exec(`SELECT original, snapshot FROM "${TX_MANIFEST_TABLE}" WHERE tx_id = ?`, txID)
      .toArray()
    expect(snapshots.map((row) => String(row.original))).toEqual(['agent'])
    expect(String(snapshots[0].snapshot)).toBe('')
    expect(
      sql
        .exec("SELECT name FROM sqlite_master WHERE name GLOB '_orez_tx_undo_*'")
        .toArray()
    ).toEqual([])

    // The parent row rolls back from its own before-image instead.
    expect(
      sql
        .exec('SELECT undoable FROM _zero_pending_changes WHERE transaction_id = ?', txID)
        .toArray()
    ).toEqual([{ undoable: 1 }])
    await zero.atomically(() => {
      zero.rollbackPendingTrackedChanges(txID)
      rollbackTxJournal(zero.sql, txID)
      zero.deletePendingTrackedChanges(txID)
    })
    expect(sql.exec('SELECT * FROM agent').toArray()).toEqual([{ id: 1, claim: 100 }])
    expect(sql.exec('SELECT count(*) AS c FROM agentEvent').one()).toEqual({ c: 50 })
  })
})

describe('ZeroDO write budget stickiness', () => {
  // The circuit is only sticky if the trip reaches durable storage. It fires
  // during cursor consumption inside ctx.storage.transaction(), so a put made
  // in that scope is rolled back with the write. The HTTP handlers persist it
  // from their 429 sites, but the application SQL RPC surface has no response
  // to hang that on and it never crossed one — so a namespace that tripped on
  // soot's real write path came back OPEN on the next eviction, and the
  // 300,000-row circuit silently stopped being a circuit.
  function trippableWorker(core: { zero: any }) {
    const puts: Array<{ key: string; value: unknown }> = []
    const deferred: Array<() => Promise<void>> = []
    core.zero.ctx.storage.put = async (key: string, value: unknown) => {
      puts.push({ key, value })
    }
    // Stand in for workerd's scheduling: hold the callback so the test can
    // prove the put is NOT issued inside the transaction that is aborting.
    core.zero.ctx.blockConcurrencyWhile = (work: () => Promise<void>) => {
      deferred.push(work)
      return Promise.resolve()
    }
    return { puts, deferred }
  }

  it('defers the sticky trip out of the aborting transaction and keeps its count', async () => {
    const core = await createWorkerCore()
    const { RollingRowWriteBudget, WriteBudgetExceededError } =
      await import('../do-sql-tracking.js')
    const { puts, deferred } = trippableWorker(core)
    const errors: string[] = []
    const errorSpy = vi.spyOn(console, 'error').mockImplementation((value) => {
      errors.push(String(value))
    })
    core.zero.writeBudget = new RollingRowWriteBudget({
      budgetRows: 3,
      windowMs: 300_000,
      now: () => 1_000,
    })

    try {
      expect(() =>
        core.zero.recordWriteBudgetRows(9, {
          sql: "UPDATE message SET text = 'private-value' WHERE id = 42",
          rowsWritten: 9,
        })
      ).toThrow(WriteBudgetExceededError)
    } finally {
      errorSpy.mockRestore()
    }
    expect(JSON.parse(errors[0]!)).toMatchObject({
      event: 'orez_do_write_budget_tripped',
      objectId: 'project-cost-object-id',
      objectName: 'ns:proj-cost',
    })
    // Nothing yet: a put issued here would be rolled back with the write.
    expect(puts).toEqual([])
    expect(deferred).toHaveLength(1)

    await deferred[0]!()
    expect(puts).toEqual([
      {
        key: '_orez_write_budget_tripped_at',
        value: {
          at: 1_000,
          windowRows: 9,
          budget: 3,
          windowMs: 300_000,
          statement: {
            sql: 'UPDATE message SET text = ? WHERE id = ?',
            rowsWritten: 9,
          },
        },
      },
    ])
  })

  it('persists nothing while the circuit is open', async () => {
    const core = await createWorkerCore()
    const { RollingRowWriteBudget } = await import('../do-sql-tracking.js')
    const { puts, deferred } = trippableWorker(core)
    core.zero.writeBudget = new RollingRowWriteBudget({
      budgetRows: 100,
      windowMs: 300_000,
      now: () => 1_000,
    })
    core.zero.recordWriteBudgetRows(9)
    expect(deferred).toEqual([])
    expect(puts).toEqual([])
  })
})

describe('ZeroDO authoritative number storage', () => {
  it('detects unsafe JSON in a column named value and permits repair', async () => {
    const { sql } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, value TEXT)')
    sql.exec('INSERT INTO item VALUES (?, ?)', 'legacy', '{"n":9007199254740992}')
    const guards = new NumberStorageGuards(sql, {
      tables: {
        item: {
          primaryKey: ['id'],
          columns: { id: { type: 'string' }, value: { type: 'json' } },
        },
      },
    })
    expect(guards.invalidCells().size).toBe(1)
    guards.reconcile()
    expect(() =>
      sql.exec('INSERT INTO item VALUES (?, ?)', 'bad', '{"n":9007199254740993}')
    ).toThrow('invalid number storage')
    sql.exec('UPDATE item SET value = ? WHERE id = ?', '{"n":42}', 'legacy')
    expect(guards.invalidCells().size).toBe(0)
  })

  it('guards raw writes and schema-created cells while retaining legacy values for rollback', async () => {
    const { sql, zero } = await createWorkerCore()
    const schema = {
      tables: {
        item: {
          name: 'item',
          primaryKey: ['id'],
          columns: {
            id: { type: 'string' },
            amount: { type: 'number' },
            extra: { type: 'number' },
          },
        },
      },
    }
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, amount NUMERIC)')
    sql.exec("INSERT INTO item VALUES ('legacy', 'garbage')")
    zero.numberGuards = new NumberStorageGuards(sql, schema)
    zero.numberGuards.reconcile()
    await expect(
      zero.atomically(() => zero.executeSQL("INSERT INTO item VALUES ('bad', 'garbage')"))
    ).rejects.toThrow('invalid number storage')
    await expect(
      zero.atomically(() =>
        zero.executeSQL("INSERT INTO item VALUES ('unsafe', 9007199254740992)")
      )
    ).rejects.toThrow('invalid number storage')
    await zero.atomically(() =>
      zero.executeSQL("INSERT INTO item VALUES ('safe', 9007199254740991)")
    )
    await expect(
      zero.atomically(() =>
        zero.executeSQL("ALTER TABLE item ADD COLUMN extra TEXT DEFAULT 'bad'")
      )
    ).rejects.toThrow('invalid number storage')
    expect(
      sql
        .exec('PRAGMA table_info(item)')
        .toArray()
        .map((row) => row.name)
    ).toEqual(['id', 'amount'])
    await zero.atomically(() =>
      zero.executeSQL('ALTER TABLE item ADD COLUMN extra TEXT DEFAULT NULL')
    )
    await zero.atomically(() =>
      zero.executeSQL(
        "UPDATE item SET amount = '2026-07-11 13:34:46+00' WHERE id = 'legacy'"
      )
    )
    zero.rollbackAtomicallyWithoutForeignKeys(() =>
      sql.exec("UPDATE item SET amount = 'garbage' WHERE id = 'legacy'")
    )
    expect(sql.exec("SELECT amount FROM item WHERE id = 'legacy'").one()?.amount).toBe(
      'garbage'
    )
    await expect(
      zero.atomically(() =>
        zero.executeSQL("INSERT INTO item (id, amount) VALUES ('bad', 'garbage')")
      )
    ).rejects.toThrow('invalid number storage')
  })
})

describe('ZeroDO snapshot feed timestamp fidelity', () => {
  // The sync-cf-host rust engine ingests /snapshot for initial sync of any
  // namespace whose change log has been pruned below the client cursor (every
  // prod project namespace with history). pg timestamp/timestamptz columns are
  // declared `number` in the zero schema but the DO stores them as postgres
  // timestamp TEXT, so the snapshot must forward that text verbatim for the
  // engine to decode it — never coerce it with Number() into NaN/null.
  async function snapshotFor(rows: Array<Record<string, unknown>>, affinity = 'REAL') {
    const { sql, zero } = await createWorkerCore()
    zero.tableSchemas = new Map()
    zero.schemaTables = new Set<string>()
    sql.exec(`CREATE TABLE message (id TEXT PRIMARY KEY, createdAt ${affinity})`)
    for (const row of rows) {
      sql.exec(
        'INSERT INTO "message" ("id", "createdAt") VALUES (?, ?)',
        row.id,
        row.createdAt
      )
    }
    zero.ensureSchemaTables({
      tables: {
        message: {
          primaryKey: ['id'],
          columns: {
            id: { type: 'string' },
            createdAt: { type: 'number' },
          },
        },
      },
    })
    expect(sql.exec('SELECT * FROM "message" ORDER BY "id"').toArray()).toEqual(rows)
    expect(
      sql
        .exec('SELECT * FROM "message" ORDER BY "id"')
        .toArray()
        .map((row) => zero.normalizeRow('message', row))
    ).toEqual(rows)
    const response = await zero.handleSnapshot()
    const body = (await response.json()) as {
      tables: Record<string, Array<Record<string, unknown>>>
    }
    return body.tables.message
  }

  it('forwards postgres timestamp text (client epoch-ms form) instead of nulling it', async () => {
    const rows = await snapshotFor([
      { id: 'm1', createdAt: '2026-07-11 13:34:46.000+00' },
    ])
    expect(rows).toEqual([{ id: 'm1', createdAt: '2026-07-11 13:34:46.000+00' }])
  })

  it('forwards CURRENT_TIMESTAMP text (server default form) instead of nulling it', async () => {
    const rows = await snapshotFor([{ id: 'm2', createdAt: '2026-07-11 13:34:46' }])
    expect(rows).toEqual([{ id: 'm2', createdAt: '2026-07-11 13:34:46' }])
  })

  it('still coerces a genuine numeric timestamp to a number', async () => {
    const rows = await snapshotFor([{ id: 'm3', createdAt: 1_783_776_886_000 }])
    expect(rows).toEqual([{ id: 'm3', createdAt: 1_783_776_886_000 }])
  })

  it('preserves unconvertible legacy number cells in snapshot output', async () => {
    const values = [
      { id: 'empty', createdAt: '' },
      { id: 'hex', createdAt: '0x10' },
      { id: 'space', createdAt: ' ' },
    ]
    expect(await snapshotFor(values)).toEqual(values)
  })

  it('preserves legacy numeric text beyond the safe integer range', async () => {
    const values = [
      { id: 'decimal', createdAt: '9007199254740992' },
      { id: 'exponent', createdAt: '1e16' },
    ]
    expect(await snapshotFor(values, 'TEXT')).toEqual(values)
  })
})

describe('ZeroDO change feed type fidelity', () => {
  it('decodes schema JSON columns from trigger-captured storage text', async () => {
    const { zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        item: {
          primaryKey: ['id'],
          columns: {
            id: { type: 'string' },
            meta: { type: 'json' },
          },
        },
      },
    })
    zero.cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])

    zero.executeSQL(
      'INSERT INTO item (id, meta) VALUES (?, ?) RETURNING *',
      ['one', JSON.stringify({ tags: ['alpha', 2, true] })],
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        operation: 'INSERT',
        rowColumns: ['id', 'meta'],
      }
    )

    const response = await zero.fetch(new Request('http://do/changes?watermark=0'))
    expect(response.status).toBe(200)
    await expect(response.json()).resolves.toMatchObject({
      changes: [
        {
          tableName: 'public.item',
          op: 'INSERT',
          rowData: { id: 'one', meta: { tags: ['alpha', 2, true] } },
          oldData: null,
        },
      ],
    })
  })
})

describe('ZeroDO legacy snapshot feed', () => {
  it('fails closed when a table read errors', async () => {
    const { sql, zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        item: {
          primaryKey: ['id'],
          columns: { id: { type: 'string' } },
        },
      },
    })
    const exec = sql.exec
    sql.exec = (statement: string, ...params: unknown[]) => {
      if (statement === 'SELECT * FROM "item"')
        throw new Error('injected legacy snapshot read failure')
      return exec(statement, ...params)
    }
    const response = await zero.fetch(new Request('http://do/snapshot'))

    expect(response.status).toBe(500)
    expect(await response.json()).toEqual({
      error: 'injected legacy snapshot read failure',
    })
  })
})

describe('ZeroDO changes feed', () => {
  it('pages full row images by wire bytes without writes or missing versions', async () => {
    const { sql, zero } = await createWorkerCore()
    const value = '雪\\"'.repeat(100_000)
    for (let i = 0; i < 6; i++) {
      zero.appendTrackedChange({
        tableName: 'item',
        op: 'UPDATE',
        rowData: { id: String(i), value },
        oldData: { id: String(i), value },
      })
    }
    const before = Number(sql.exec('SELECT total_changes() AS n').one().n)
    // an indivisible image must advance even when larger than the page target.
    expect(
      zero.readChangesSince(0, 1000, 64).map((change: any) => change.watermark)
    ).toEqual([1])
    const versions: number[] = []
    let cursor = 0
    while (cursor < 6) {
      const response = await zero.fetch(
        new Request(`http://do/changes?watermark=${cursor}&limit=1000`)
      )
      expect(response.status).toBe(200)
      const text = await response.text()
      expect(new TextEncoder().encode(text).byteLength).toBeLessThanOrEqual(
        4 * 1024 * 1024
      )
      const body = JSON.parse(text)
      expect(body.watermark).toBe(6)
      expect(body.changes.length).toBeGreaterThan(0)
      for (const change of body.changes) {
        versions.push(change.watermark)
        expect(change.rowData.value).toBe(value)
        expect(change.oldData.value).toBe(value)
      }
      cursor = body.changes.at(-1).watermark
    }
    expect(versions).toEqual([1, 2, 3, 4, 5, 6])
    expect(Number(sql.exec('SELECT total_changes() AS n').one().n)).toBe(before)
  })

  it('bounds the SQL read with the requested limit and preserves the response shape', async () => {
    const { sql, zero } = await createWorkerCore()
    for (const id of ['a', 'b', 'c']) {
      zero.appendTrackedChange({
        tableName: 'item',
        op: 'INSERT',
        rowData: { id },
        oldData: null,
      })
    }
    const changeReads: Array<{ statement: string; params: unknown[] }> = []
    const exec = sql.exec
    sql.exec = (statement: string, ...params: unknown[]) => {
      if (
        statement.startsWith(
          'SELECT watermark, table_name, op, row_data, old_data, created_at FROM _zero_changes'
        )
      ) {
        changeReads.push({ statement, params })
      }
      return exec(statement, ...params)
    }
    const changesBefore = Number(
      exec('SELECT total_changes() AS value').one()?.value ?? 0
    )

    const response = await zero.fetch(
      new Request('http://do/changes?watermark=0&limit=2')
    )

    expect(response.status).toBe(200)
    const body = (await response.json()) as any
    expect(body).toEqual({
      watermark: 3,
      oldestCommitTimeMs: expect.any(Number),
      sourceTimeMs: expect.any(Number),
      changes: [
        {
          watermark: 1,
          commitTimeMs: expect.any(Number),
          tableName: 'item',
          op: 'INSERT',
          rowData: { id: 'a' },
          oldData: null,
        },
        {
          watermark: 2,
          commitTimeMs: expect.any(Number),
          tableName: 'item',
          op: 'INSERT',
          rowData: { id: 'b' },
          oldData: null,
        },
      ],
    })
    expect(changeReads).toEqual([
      {
        statement:
          'SELECT watermark, table_name, op, row_data, old_data, created_at FROM _zero_changes WHERE watermark > ? ORDER BY watermark LIMIT ?',
        params: [0, 2],
      },
    ])
    expect(Number(exec('SELECT total_changes() AS value').one()?.value ?? 0)).toBe(
      changesBefore
    )
  })
})

describe('ZeroDO paged snapshot feed', () => {
  async function page(
    zero: any,
    table: string,
    limit: number,
    cursor?: string
  ): Promise<{
    status: number
    body: {
      watermark?: number
      rows?: Array<Record<string, unknown>>
      nextCursor?: string | null
      error?: string
    }
  }> {
    const url = new URL('http://do/snapshot')
    url.searchParams.set('table', table)
    url.searchParams.set('limit', String(limit))
    if (cursor !== undefined) url.searchParams.set('cursor', cursor)
    const response = await zero.fetch(new Request(url))
    return { status: response.status, body: await response.json() }
  }

  it('returns bounded single-key pages with an opaque resume cursor and current watermark', async () => {
    const { sql, zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        item: {
          primaryKey: ['id'],
          columns: { id: { type: 'string' }, label: { type: 'string' } },
        },
      },
    })
    for (const id of ['e', 'a', 'd', 'b', 'c']) {
      sql.exec('INSERT INTO item (id, label) VALUES (?, ?)', id, `label-${id}`)
    }
    zero.watermarks.ensureTables()
    zero.watermarks.mark(37)

    const legacyResponse = await zero.fetch(new Request('http://do/snapshot'))
    expect(legacyResponse.status).toBe(200)
    expect(await legacyResponse.json()).toMatchObject({
      watermark: 37,
      tables: { item: expect.arrayContaining([{ id: 'a', label: 'label-a' }]) },
    })

    const first = await page(zero, 'item', 2)
    expect(first).toEqual({
      status: 200,
      body: {
        watermark: 37,
        rows: [
          { id: 'a', label: 'label-a' },
          { id: 'b', label: 'label-b' },
        ],
        nextCursor: JSON.stringify(['b']),
      },
    })

    const second = await page(zero, 'item', 2, first.body.nextCursor!)
    expect(second.body.rows).toEqual([
      { id: 'c', label: 'label-c' },
      { id: 'd', label: 'label-d' },
    ])
    expect(second.body.nextCursor).toBe(JSON.stringify(['d']))

    const last = await page(zero, 'item', 2, second.body.nextCursor!)
    expect(last).toEqual({
      status: 200,
      body: {
        watermark: 37,
        rows: [{ id: 'e', label: 'label-e' }],
        nextCursor: null,
      },
    })
  })

  it('uses lexicographic keyset paging for composite primary keys', async () => {
    const { sql, zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        pair: {
          primaryKey: ['group', 'id'],
          columns: {
            group: { type: 'string' },
            id: { type: 'number' },
            value: { type: 'string' },
          },
        },
      },
    })
    for (const [group, id] of [
      ['b', 2],
      ['a', 2],
      ['b', 1],
      ['a', 1],
    ] as const) {
      sql.exec(
        'INSERT INTO pair ("group", id, value) VALUES (?, ?, ?)',
        group,
        id,
        `${group}${id}`
      )
    }

    const first = await page(zero, 'pair', 2)
    expect(first.body.rows).toEqual([
      { group: 'a', id: 1, value: 'a1' },
      { group: 'a', id: 2, value: 'a2' },
    ])
    expect(first.body.nextCursor).toBe(JSON.stringify(['a', 2]))
    const second = await page(zero, 'pair', 2, first.body.nextCursor!)
    expect(second.body.rows).toEqual([
      { group: 'b', id: 1, value: 'b1' },
      { group: 'b', id: 2, value: 'b2' },
    ])
    expect(second.body.nextCursor).toBeNull()
  })

  it('rejects malformed pages and unmodeled physical tables but finishes absent tables', async () => {
    const { sql, zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        item: {
          primaryKey: ['id'],
          columns: { id: { type: 'string' } },
        },
      },
    })
    sql.exec('CREATE TABLE unmodeled (id TEXT PRIMARY KEY)')
    zero.watermarks.ensureTables()
    zero.watermarks.mark(37)

    const cases = [
      new URL('http://do/snapshot?limit=2'),
      new URL('http://do/snapshot?table=item&limit=0'),
      new URL('http://do/snapshot?table=item&limit=1.5'),
      new URL('http://do/snapshot?table=item&limit=10001'),
      new URL('http://do/snapshot?table=item&limit=2&cursor=not-json'),
      new URL(
        `http://do/snapshot?table=item&limit=2&cursor=${encodeURIComponent(JSON.stringify(['a', 'extra']))}`
      ),
      new URL('http://do/snapshot?table=unmodeled&limit=2'),
    ]
    for (const url of cases) {
      const response = await zero.fetch(new Request(url))
      expect(response.status, url.toString()).toBe(400)
      expect((await response.json()).error, url.toString()).toBeTypeOf('string')
    }
    expect(await page(zero, 'missing', 2)).toEqual({
      status: 200,
      body: { watermark: 37, rows: [], nextCursor: null },
    })
  })

  it('fails closed when the bounded SELECT errors', async () => {
    const { sql, zero } = await createWorkerCore()
    zero.ensureSchemaTables({
      tables: {
        item: {
          primaryKey: ['id'],
          columns: { id: { type: 'string' } },
        },
      },
    })
    const exec = sql.exec
    sql.exec = (statement: string, ...params: unknown[]) => {
      if (statement.startsWith('SELECT * FROM "item"'))
        throw new Error('injected paged snapshot read failure')
      return exec(statement, ...params)
    }

    const response = await zero.fetch(
      new Request('http://do/snapshot?table=item&limit=2')
    )
    expect(response.status).toBe(500)
    expect(await response.json()).toEqual({
      error: 'injected paged snapshot read failure',
    })
  })
})

/**
 * A table snapshot is copied at FIRST TOUCH, so it is a faithful
 * pre-transaction image only if nothing in the transaction wrote that table
 * first. These cover the ways that used to break, all of which end with a
 * rolled-back write surviving in committed data.
 */
describe('table snapshots never capture earlier writes from the same transaction', () => {
  const noteTrack = (operation: 'INSERT' | 'DELETE') => ({
    physicalTableName: 'note',
    tableName: 'public.note',
    operation,
    rowColumns: ['id', 'body'],
  })

  async function withCascade() {
    const core = await createWorkerCore()
    core.sql.exec('CREATE TABLE note (id TEXT PRIMARY KEY, body TEXT)')
    // Never registered with the CDC, so its cascade deletes cannot be undone
    // row by row and it is the one table that genuinely needs a snapshot.
    core.sql.exec(
      'CREATE TABLE noteTag (id TEXT PRIMARY KEY, ' +
        'noteId TEXT REFERENCES note(id) ON DELETE CASCADE)'
    )
    core.sql.exec("INSERT INTO note VALUES ('pre', 'committed before the tx')")
    return core
  }

  const noteIds = (sql: { exec: (statement: string) => { toArray(): any[] } }) =>
    sql
      .exec('SELECT id FROM note ORDER BY id')
      .toArray()
      .map((row) => String(row.id))

  const undoTableCount = (sql: { exec: (statement: string) => { toArray(): any[] } }) =>
    sql
      .exec(
        "SELECT name FROM sqlite_master WHERE type = 'table' " +
          "AND name LIKE '\\_orez\\_tx\\_undo\\_%' ESCAPE '\\'"
      )
      .toArray().length

  it('rolls back a clean write followed by a cascade write in one transaction', async () => {
    const { sql, zero } = await withCascade()

    // Statement 1 reaches nothing, so it takes no snapshot and is undone row by
    // row. Statement 2 reaches the uncoverable cascade child and does snapshot.
    // The child's snapshot is fine; `note`'s would have carried statement 1.
    zero.executeSQL(
      "INSERT INTO note VALUES ('new', 'written in tx') RETURNING *",
      [],
      noteTrack('INSERT'),
      'tx-mixed'
    )
    expect(noteIds(sql)).toEqual(['new', 'pre'])
    zero.executeSQL(
      "DELETE FROM note WHERE id = 'pre' RETURNING *",
      [],
      noteTrack('DELETE'),
      'tx-mixed'
    )

    zero.rollbackPendingTrackedChanges('tx-mixed')
    zero.deletePendingTrackedChanges('tx-mixed')
    rollbackTxJournal(sql, 'tx-mixed')

    expect(noteIds(sql)).toEqual(['pre'])
  })

  it('rolls back when an unparseable trigger forces the all-tables snapshot', async () => {
    const { sql, zero } = await withCascade()
    // The classifier cannot read a target out of this body, so the statement
    // falls to `mustSnapshotAll`. That path copies every table it can see,
    // which is how it used to reach `note` after statement 1 had written it.
    sql.exec("CREATE TRIGGER note_opaque AFTER DELETE ON note BEGIN SELECT 'INSERT'; END")

    zero.executeSQL(
      "INSERT INTO note VALUES ('new', 'written in tx') RETURNING *",
      [],
      noteTrack('INSERT'),
      'tx-all'
    )
    zero.executeSQL(
      "DELETE FROM note WHERE id = 'pre' RETURNING *",
      [],
      noteTrack('DELETE'),
      'tx-all'
    )

    zero.rollbackPendingTrackedChanges('tx-all')
    zero.deletePendingTrackedChanges('tx-all')
    rollbackTxJournal(sql, 'tx-all')

    expect(noteIds(sql)).toEqual(['pre'])
  })

  it('still snapshots a side-effect target the CDC cannot undo', async () => {
    const { sql, zero } = await withCascade()
    sql.exec("INSERT INTO noteTag VALUES ('t1', 'pre')")

    zero.executeSQL(
      "DELETE FROM note WHERE id = 'pre' RETURNING *",
      [],
      noteTrack('DELETE'),
      'tx-child'
    )
    // The cascade emptied it, and only a snapshot can bring it back.
    expect(sql.exec('SELECT id FROM noteTag').toArray()).toEqual([])
    expect(undoTableCount(sql)).toBeGreaterThan(0)

    zero.rollbackPendingTrackedChanges('tx-child')
    zero.deletePendingTrackedChanges('tx-child')
    rollbackTxJournal(sql, 'tx-child')

    expect(sql.exec('SELECT id FROM noteTag').toArray()).toEqual([{ id: 't1' }])
    expect(noteIds(sql)).toEqual(['pre'])
  })
})

describe('ZeroDO _zero_changes prefix retention and gap detection', () => {
  it('prunes a contiguous prefix in batches without touching _zero_change_state or tripping the write budget', async () => {
    const cold = await createWorkerCore()
    expect((cold.zero as any).pruneChanges({ keepRows: 10 })).toEqual({
      deleted: 0,
      batches: 0,
      watermark: 0,
      oldestWatermark: null,
    })
    expect(
      cold.sql
        .exec("SELECT name FROM sqlite_master WHERE name = '_zero_changes'")
        .toArray()
    ).toEqual([])

    const { sql, zero } = await createWorkerCore({
      OREZ_DO_WRITE_BUDGET_ROWS: '50',
    })
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')

    for (let i = 1; i <= 6; i++) {
      const res = await zero.handleBatch(
        batchRequest([
          {
            sql: 'INSERT INTO item VALUES (?, ?)',
            params: [`id-${i}`, `body-${i}`],
            track: ITEM_TRACK,
          },
        ])
      )
      expect(res.status).toBe(200)
    }

    expect(zero.watermarks.current()).toBe(6)

    const pruned = (zero as any).pruneChanges({ keepRows: 2, batchSize: 2 })
    expect(pruned).toEqual({
      deleted: 4,
      batches: 2,
      watermark: 6,
      oldestWatermark: 5,
    })
    expect(
      sql.exec('SELECT watermark FROM _zero_changes ORDER BY watermark ASC').toArray()
    ).toEqual([{ watermark: 5 }, { watermark: 6 }])
    expect(
      sql.exec('SELECT last_value FROM _zero_change_state WHERE id = 1').one()
    ).toEqual({ last_value: 6 })

    // Below retained floor -> 410 watermarkTooOld
    const stale = await zero.fetch(new Request('http://do/changes?watermark=3'))
    expect(stale.status).toBe(410)
    expect(await stale.json()).toMatchObject({
      error: 'watermarkTooOld',
      watermark: 6,
      oldestWatermark: 5,
    })

    // At retained floor boundary (watermark = 4 -> needs >= 5) -> 200 OK
    const boundary = await zero.fetch(new Request('http://do/changes?watermark=4'))
    expect(boundary.status).toBe(200)
    const boundaryBody = (await boundary.json()) as any
    expect(boundaryBody.watermark).toBe(6)
    expect(boundaryBody.changes.map((c: any) => c.watermark)).toEqual([5, 6])

    // Prune everything with keepRows: 0 -> _zero_change_state stays at 6, next write gets 7
    const prunedAll = (zero as any).pruneChanges({ keepRows: 0 })
    expect(prunedAll).toEqual({
      deleted: 2,
      batches: 1,
      watermark: 6,
      oldestWatermark: null,
    })
    expect(zero.watermarks.current()).toBe(6)

    // Caught-up replica at head (watermark = 6) still gets 200 with empty changes
    const caughtUp = await zero.fetch(new Request('http://do/changes?watermark=6'))
    expect(caughtUp.status).toBe(200)
    expect(await caughtUp.json()).toMatchObject({
      watermark: 6,
      changes: [],
    })

    // Next write does not regress watermark and does not trip the write budget
    const nextRes = await zero.handleBatch(
      batchRequest([
        {
          sql: "INSERT INTO item VALUES ('id-7', 'body-7')",
          track: ITEM_TRACK,
        },
      ])
    )
    expect(nextRes.status).toBe(200)
    expect(zero.watermarks.current()).toBe(7)
    expect(sql.exec('SELECT MIN(watermark) AS w FROM _zero_changes').one()).toEqual({
      w: 7,
    })
  })

  it('prunes by olderThanMs and combines keepRows + olderThanMs as a strict prefix', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')

    for (let i = 1; i <= 5; i++) {
      await zero.handleBatch(
        batchRequest([
          {
            sql: 'INSERT INTO item VALUES (?, ?)',
            params: [`id-${i}`, `body-${i}`],
            track: ITEM_TRACK,
          },
        ])
      )
    }

    // Stamp deterministic timestamps: watermarks 1..2 at t=1000s, 3..5 at t=2000s
    sql.exec('UPDATE _zero_changes SET created_at = 1000 WHERE watermark <= 2')
    sql.exec('UPDATE _zero_changes SET created_at = 2000 WHERE watermark >= 3')

    const byAge = (zero as any).pruneChanges({
      olderThanMs: 500_000,
      now: 1_600_000,
    })
    expect(byAge).toEqual({
      deleted: 2,
      batches: 1,
      watermark: 5,
      oldestWatermark: 3,
    })

    // Combining olderThanMs (none expired at now=2_100_000 with 500_000ms) + keepRows: 1
    // still prunes down to 1 retained row.
    const combined = (zero as any).pruneChanges({
      olderThanMs: 500_000,
      keepRows: 1,
      now: 2_100_000,
    })
    expect(combined).toEqual({
      deleted: 2,
      batches: 1,
      watermark: 5,
      oldestWatermark: 5,
    })
  })

  it('fails loudly with 500 changeLogGap when a row is missing in the middle or tail of _zero_changes', async () => {
    const { sql, zero } = await createWorkerCore()
    sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, body TEXT)')

    for (let i = 1; i <= 5; i++) {
      await zero.handleBatch(
        batchRequest([
          {
            sql: 'INSERT INTO item VALUES (?, ?)',
            params: [`id-${i}`, `body-${i}`],
            track: ITEM_TRACK,
          },
        ])
      )
    }

    // Corrupt the log with a mid-log hole (delete watermark 3)
    sql.exec('DELETE FROM _zero_changes WHERE watermark = 3')

    const midHole = await zero.fetch(new Request('http://do/changes?watermark=1'))
    expect(midHole.status).toBe(500)
    expect(await midHole.json()).toMatchObject({
      error: 'changeLogGap',
    })

    // Restore 3 and corrupt the tail (delete watermark 5 while _zero_change_state is 5)
    sql.exec(
      'INSERT INTO _zero_changes (watermark, table_name, op, row_data, created_at) VALUES (3, \'public.item\', \'INSERT\', \'{"id":"id-3","body":"body-3"}\', 1000)'
    )
    sql.exec('DELETE FROM _zero_changes WHERE watermark = 5')

    const tailHole = await zero.fetch(new Request('http://do/changes?watermark=4'))
    expect(tailHole.status).toBe(500)
    expect(await tailHole.json()).toMatchObject({
      error: 'changeLogGap',
    })
  })
})
