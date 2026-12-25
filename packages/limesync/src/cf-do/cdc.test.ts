/**
 * Logical CDC tests run against real SQLite. The failed-statement,
 * transaction, and primary-key-update cases are adapted from Turso's CDC v2
 * integration suite; trigger side effects are Orez-specific because Turso's
 * bytecode CDC intentionally excludes trigger bodies.
 *
 * Upstream: https://github.com/tursodatabase/turso/blob/main/tests/integration/functions/test_cdc.rs
 */

// @ts-expect-error - CJS module
import BedrockSqlite from 'bedrock-sqlite'
import { describe, expect, it } from 'vitest'

import { TransactionalCdc } from './cdc.js'
import { snapshotSideEffectWriteTables } from './tx-journal.js'

import type { DurableSqlStorage } from './watermark.js'

const BetterSqlite3 = BedrockSqlite.Database

function createSqliteStorage() {
  const nativeDb = new BetterSqlite3(':memory:')
  const statements: string[] = []
  const exec = (sql: string, ...params: unknown[]) => {
    statements.push(sql)
    const stmt = nativeDb.prepare(sql)
    const rows: Array<Record<string, unknown>> = stmt.reader
      ? stmt.all(...params)
      : (stmt.run(...params), [])
    return {
      toArray: () => rows,
      one: () => rows[0],
      columnNames: stmt.reader ? stmt.columns().map((column: any) => column.name) : [],
    }
  }
  return { nativeDb, sql: { exec } as DurableSqlStorage, statements }
}

describe('TransactionalCdc', () => {
  it.each(['absent', 'current', 'legacy'])(
    'reloads %s metadata without attempting a storage mutation',
    (state) => {
      const { nativeDb, sql } = createSqliteStorage()
      sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
      if (state === 'current') {
        new TransactionalCdc(sql).syncTables([
          { physicalTableName: 'item', tableName: 'public.item' },
        ])
      } else if (state === 'legacy') {
        sql.exec(
          'CREATE TABLE _orez_cdc_tables (physical_table TEXT PRIMARY KEY, table_name TEXT NOT NULL, columns_json TEXT NOT NULL)'
        )
        sql.exec(
          `INSERT INTO _orez_cdc_tables VALUES ('item', 'public.item', '["id","body"]')`
        )
      }
      const cdc = new TransactionalCdc(sql)
      const before = nativeDb.prepare('SELECT total_changes() AS n').get().n
      const objects = sql.exec('SELECT * FROM sqlite_master ORDER BY name').toArray()
      const exec = sql.exec.bind(sql)
      sql.exec = (statement, ...params) => {
        if (!nativeDb.prepare(statement).reader) {
          throw new Error('reload attempted a mutation: ' + statement)
        }
        return exec(statement, ...params)
      }
      try {
        cdc.reload()
        expect(cdc.active).toBe(state !== 'absent')
        expect(sql.exec('SELECT * FROM sqlite_master ORDER BY name').toArray()).toEqual(
          objects
        )
        expect(nativeDb.prepare('SELECT total_changes() AS n').get().n).toBe(before)
      } finally {
        sql.exec = exec
      }
      cdc.ensureTable({ physicalTableName: 'item', tableName: 'public.item' })
      sql.exec("INSERT INTO item VALUES (7, 'captured after reload')")
      expect(cdc.drain()).toMatchObject([
        { op: 'INSERT', rowData: { id: 7, body: 'captured after reload' } },
      ])
    }
  )

  it('captures full CRUD images, including both identities of a primary-key update', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT, payload BLOB)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        columns: ['id', 'body', 'payload'],
      },
    ])

    sql.exec(
      "INSERT INTO item VALUES (1, 'one', x'00ff'), (2, 'two', NULL), (3, 'three', NULL)"
    )
    expect(cdc.drain()).toMatchObject([
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        op: 'INSERT',
        rowData: { id: 1, body: 'one', payload: '\\x00ff' },
        oldData: null,
      },
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        op: 'INSERT',
        rowData: { id: 2, body: 'two', payload: null },
        oldData: null,
      },
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        op: 'INSERT',
        rowData: { id: 3, body: 'three', payload: null },
        oldData: null,
      },
    ])

    sql.exec("UPDATE item SET id = 4, body = 'moved' WHERE id = 1")
    expect(cdc.drain()).toMatchObject([
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        op: 'UPDATE',
        rowData: { id: 4, body: 'moved', payload: '\\x00ff' },
        oldData: { id: 1, body: 'one', payload: '\\x00ff' },
      },
    ])

    sql.exec('DELETE FROM item WHERE id >= 3')
    expect(cdc.drain().map((change) => [change.op, change.oldData?.id])).toEqual([
      ['DELETE', 3],
      ['DELETE', 4],
    ])
  })

  it('leaves no row or CDC record from a failed multi-row statement', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT UNIQUE)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])
    sql.exec("INSERT INTO item VALUES (1, 'existing')")
    cdc.drain()

    expect(() => sql.exec("INSERT INTO item VALUES (2, 'ok'), (3, 'existing')")).toThrow()

    expect(sql.exec('SELECT id FROM item ORDER BY id').toArray()).toEqual([{ id: 1 }])
    expect(cdc.drain()).toEqual([])
  })

  it('uses SQLite transaction rollback as the CDC rollback boundary', () => {
    const { nativeDb, sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])

    nativeDb.exec('BEGIN')
    sql.exec("INSERT INTO item VALUES (1, 'rolled back')")
    sql.exec("UPDATE item SET body = 'still rolled back' WHERE id = 1")
    nativeDb.exec('ROLLBACK')
    expect(cdc.drain()).toEqual([])

    nativeDb.exec('BEGIN')
    sql.exec("INSERT INTO item VALUES (2, 'committed')")
    nativeDb.exec('COMMIT')
    expect(cdc.drain()).toMatchObject([
      { tableName: 'public.item', op: 'INSERT', rowData: { id: 2 } },
    ])
  })

  it('migrates legacy registrations and refreshes their capture triggers', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    sql.exec(
      'CREATE TABLE _orez_cdc_tables (' +
        'physical_table TEXT PRIMARY KEY, ' +
        'table_name TEXT NOT NULL, ' +
        'columns_json TEXT NOT NULL, ' +
        'publish INTEGER NOT NULL DEFAULT 1)'
    )
    sql.exec(
      `INSERT INTO _orez_cdc_tables VALUES ('item', 'public.item', '["id","body"]', 1)`
    )

    const cdc = new TransactionalCdc(sql)
    expect(cdc.active).toBe(true)
    expect(cdc.ensureTable({ physicalTableName: 'item', tableName: 'public.item' })).toBe(
      true
    )
    sql.exec("INSERT INTO item VALUES (1, 'captured')")

    expect(sql.exec('SELECT schema_version FROM _orez_cdc_tables').toArray()).toEqual([
      { schema_version: 5 },
    ])
    expect(cdc.drain()).toMatchObject([
      { tableName: 'public.item', op: 'INSERT', rowData: { id: 1, body: 'captured' } },
    ])
  })

  it('rebuilds staging triggers from an older version when the owner asks, not on load', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    sql.exec('CREATE TABLE other (id INTEGER PRIMARY KEY, body TEXT)')
    new TransactionalCdc(sql).syncTables([
      { physicalTableName: 'item', tableName: 'public.item' },
      { physicalTableName: 'other', tableName: 'public.other' },
    ])
    // a version 3 namespace: its triggers staged every change in a buffer table
    sql.exec(
      'CREATE TABLE _orez_cdc_buffer (seq INTEGER PRIMARY KEY, table_name TEXT NOT NULL, ' +
        'op TEXT NOT NULL, row_json TEXT, old_json TEXT, new_rowid TEXT, old_rowid TEXT)'
    )
    for (const { name, tbl_name: table } of sql
      .exec(
        "SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%_insert'"
      )
      .toArray()) {
      sql.exec(`DROP TRIGGER "${String(name)}"`)
      sql.exec(
        `CREATE TRIGGER "${String(name)}" AFTER INSERT ON ${String(table)} BEGIN ` +
          `INSERT INTO _orez_cdc_buffer (table_name, op) VALUES ('public.${String(table)}', 'INSERT'); END`
      )
    }
    sql.exec('UPDATE _orez_cdc_tables SET schema_version = 3')

    const cdc = new TransactionalCdc(sql)
    // loading capture state writes nothing; the owner rebuilds before a write
    expect(cdc.captureStale).toBe(true)
    expect(
      sql.exec("SELECT name FROM sqlite_master WHERE name = '_orez_cdc_buffer'").toArray()
    ).toEqual([{ name: '_orez_cdc_buffer' }])
    cdc.upgradeCapture()
    expect(cdc.captureStale).toBe(false)
    cdc.setTransaction('')
    // no ensure for `other`: a write that reaches it only as a side effect
    sql.exec("INSERT INTO other VALUES (1, 'side effect')")

    expect(
      sql.exec("SELECT name FROM sqlite_master WHERE name = '_orez_cdc_buffer'").toArray()
    ).toEqual([])
    expect(
      sql.exec('SELECT DISTINCT schema_version FROM _orez_cdc_tables').toArray()
    ).toEqual([{ schema_version: 5 }])
    expect(cdc.drain()).toMatchObject([
      {
        tableName: 'public.other',
        op: 'INSERT',
        rowData: { id: 1, body: 'side effect' },
      },
    ])
  })

  it('still drains a change no statement drained before capture state reloads', () => {
    const { sql, nativeDb } = createSqliteStorage()
    nativeDb.exec('PRAGMA foreign_keys = ON')
    sql.exec('CREATE TABLE parent (id INTEGER PRIMARY KEY)')
    sql.exec(
      'CREATE TABLE child (id INTEGER PRIMARY KEY, parentId INTEGER REFERENCES parent(id) ON DELETE CASCADE)'
    )
    sql.exec('INSERT INTO parent VALUES (1)')
    sql.exec('INSERT INTO child VALUES (1, 1)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'child', tableName: 'public.child' }])
    cdc.setTransaction('')
    // a statement the owner never drains, whose cascade deletes a captured child
    sql.exec('DELETE FROM parent')
    cdc.reload()
    sql.exec('INSERT INTO child VALUES (2, NULL)')

    expect(
      cdc.drain().map(({ op, rowData, oldData }) => ({ op, rowData, oldData }))
    ).toEqual([
      { op: 'DELETE', rowData: null, oldData: { id: 1, parentId: 1 } },
      { op: 'INSERT', rowData: { id: 2, parentId: null }, oldData: null },
    ])
  })

  it('fails closed without clearing live registrations when persisted metadata is corrupt', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])
    sql.exec(`UPDATE _orez_cdc_tables SET columns_json = 'not-json'`)

    expect(() => cdc.reload()).toThrow(/corrupt columns_json/)
    expect(cdc.active).toBe(true)
    expect(cdc.capturesTable('public.item')).toBe(true)
  })

  it('captures the next write when the first load of a woken object fails', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    new TransactionalCdc(sql).syncTables([
      { physicalTableName: 'item', tableName: 'public.item' },
    ])
    let failing = true
    const woken = new TransactionalCdc({
      exec(statement: string, ...params: unknown[]) {
        if (failing) throw new Error('storage unavailable')
        return sql.exec(statement, ...params)
      },
    } as DurableSqlStorage)
    expect(() => woken.reload()).toThrow('storage unavailable')
    failing = false

    expect(woken.active).toBe(true)
    woken.setTransaction('')
    sql.exec("INSERT INTO item VALUES (1, 'a')")
    expect(woken.drain().map(({ op }) => op)).toEqual(['INSERT'])
  })

  it('invalidates trigger verification even when corrupt metadata makes reload fail', () => {
    const { nativeDb, sql } = createSqliteStorage()
    sql.exec('CREATE TABLE kept (id INTEGER PRIMARY KEY)')
    sql.exec('CREATE TABLE added (id INTEGER PRIMARY KEY)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'kept', tableName: 'public.kept' }])
    sql.exec(`UPDATE _orez_cdc_tables SET columns_json = 'not-json'`)

    nativeDb.exec('BEGIN')
    expect(
      cdc.ensureTable({ physicalTableName: 'added', tableName: 'public.added' })
    ).toBe(true)
    nativeDb.exec('ROLLBACK')
    expect(() => cdc.reload()).toThrow(/corrupt columns_json/)

    sql.exec(`UPDATE _orez_cdc_tables SET columns_json = '["id"]'`)
    expect(
      cdc.ensureTable({ physicalTableName: 'added', tableName: 'public.added' })
    ).toBe(true)
    sql.exec('INSERT INTO added VALUES (1)')
    expect(cdc.drain()).toMatchObject([
      { tableName: 'public.added', op: 'INSERT', rowData: { id: 1 } },
    ])
  })

  it('keeps SQLite infinities JSON-safe for the change log', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE value (id INTEGER PRIMARY KEY, n REAL)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'value', tableName: 'public.value' }])
    sql.exec('INSERT INTO value VALUES (1, 9e999), (2, -9e999)')

    const changes = cdc.drain()
    expect(changes.map((change) => change.rowData?.n)).toEqual(['Infinity', '-Infinity'])
    expect(JSON.parse(JSON.stringify(changes[0].rowData))).toEqual({
      id: 1,
      n: 'Infinity',
    })
  })

  it('captures arbitrary business-trigger side effects on another published table', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE channel (id TEXT PRIMARY KEY, message_count INTEGER NOT NULL)')
    sql.exec('CREATE TABLE message (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([
      { physicalTableName: 'channel', tableName: 'public.channel' },
      { physicalTableName: 'message', tableName: 'public.message' },
    ])
    sql.exec("INSERT INTO channel VALUES ('general', 0)")
    cdc.drain()
    sql.exec(
      `CREATE TRIGGER message_count AFTER INSERT ON message BEGIN
         UPDATE channel SET message_count = message_count + 1 WHERE id = NEW.channel_id;
       END`
    )

    sql.exec("INSERT INTO message VALUES ('m1', 'general')")
    const changes = cdc.drain()

    expect(changes).toHaveLength(2)
    expect(
      changes.map((change) => ({
        physicalTableName: change.physicalTableName,
        tableName: change.tableName,
        op: change.op,
        rowData: change.rowData,
        oldData: change.oldData,
      }))
    ).toEqual(
      expect.arrayContaining([
        {
          physicalTableName: 'message',
          tableName: 'public.message',
          op: 'INSERT',
          rowData: { id: 'm1', channel_id: 'general' },
          oldData: null,
        },
        {
          physicalTableName: 'channel',
          tableName: 'public.channel',
          op: 'UPDATE',
          rowData: { id: 'general', message_count: 1 },
          oldData: { id: 'general', message_count: 0 },
        },
      ])
    )
  })

  it('skips no-op updates and removes stale triggers for unpublished tables', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE kept (id INTEGER PRIMARY KEY, value TEXT)')
    sql.exec('CREATE TABLE removed (id INTEGER PRIMARY KEY, value TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([
      { physicalTableName: 'kept', tableName: 'public.kept' },
      { physicalTableName: 'removed', tableName: 'public.removed' },
    ])
    sql.exec("INSERT INTO kept VALUES (1, 'same')")
    cdc.drain()

    sql.exec('UPDATE kept SET value = value WHERE id = 1')
    expect(cdc.drain()).toEqual([])

    cdc.syncTables([{ physicalTableName: 'kept', tableName: 'public.kept' }])
    sql.exec("INSERT INTO removed VALUES (1, 'private')")
    sql.exec("UPDATE kept SET value = 'changed' WHERE id = 1")
    expect(cdc.drain()).toMatchObject([
      { tableName: 'public.kept', op: 'UPDATE', rowData: { value: 'changed' } },
    ])
    expect(cdc.drain()).toEqual([])
  })

  it('demotes a published table to rollback-only capture on an authoritative sync', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'ledger', tableName: 'public.ledger' }])
    sql.exec('INSERT INTO ledger VALUES (1, 10)')
    expect(cdc.drain()).toMatchObject([{ op: 'INSERT', rowData: { id: 1, amount: 10 } }])

    cdc.syncTables([
      { physicalTableName: 'ledger', tableName: 'public.ledger', publish: false },
    ])
    expect(
      sql
        .exec("SELECT publish FROM _orez_cdc_tables WHERE physical_table = 'ledger'")
        .one()
    ).toEqual({ publish: 0 })

    // outside a transaction, rollback-only triggers write nothing to pending_changes
    cdc.setTransaction('')
    sql.exec('INSERT INTO ledger VALUES (20, 200)')
    expect(cdc.drain()).toEqual([])
    expect(sql.exec('SELECT COUNT(*) AS n FROM _zero_pending_changes').one()).toEqual({
      n: 1,
    })

    // inside an open transaction, rollback-only triggers still capture exact undo rows
    cdc.setTransaction('tx-demote')
    sql.exec('INSERT INTO ledger VALUES (2, 20)')
    sql.exec('UPDATE ledger SET amount = 21 WHERE id = 2')
    const [insert, update] = cdc.drain()
    expect(insert).toMatchObject({ op: 'INSERT', publish: false, rowData: null })
    // the private NEW image carries only the key needed to find the row during
    // undo; the OLD image stays complete because rollback restores it
    expect(Object.keys(insert?.rowJournal ?? {})).toEqual(['id'])
    expect(update).toMatchObject({ op: 'UPDATE', publish: false, oldData: null })
    expect(Object.keys(update?.rowJournal ?? {})).toEqual(['id'])
    expect(Object.keys(update?.oldJournal ?? {}).sort()).toEqual(['amount', 'id'])

    cdc.setTransaction('')
    cdc.syncTables([{ physicalTableName: 'ledger', tableName: 'public.ledger' }])
    sql.exec('INSERT INTO ledger VALUES (3, 30)')
    expect(cdc.drain()).toMatchObject([{ op: 'INSERT', rowData: { id: 3, amount: 30 } }])
  })

  it('keeps the declared publish state against flagless and rollback-only ensures', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)')
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([
      { physicalTableName: 'ledger', tableName: 'public.ledger', publish: false },
      { physicalTableName: 'item', tableName: 'public.item' },
    ])

    // a flagless tracked ensure must not re-promote the declared-private table
    expect(
      cdc.ensureTable({ physicalTableName: 'ledger', tableName: 'public.ledger' })
    ).toBe(true)
    cdc.setTransaction('tx-keep-publish')
    sql.exec('INSERT INTO ledger VALUES (1, 10)')
    expect(cdc.drain()).toMatchObject([{ publish: false, rowData: null }])

    // a rollback-only ensure must not demote the published table
    expect(
      cdc.ensureTable({
        physicalTableName: 'item',
        tableName: 'public.item',
        publish: false,
      })
    ).toBe(true)
    cdc.setTransaction('')
    sql.exec("INSERT INTO item VALUES (1, 'kept')")
    expect(cdc.drain()).toMatchObject([{ rowData: { id: 1, body: 'kept' } }])
  })

  it('preserves null columns when wide rows require multiple JSON calls', () => {
    const { sql } = createSqliteStorage()
    const columns = Array.from({ length: 51 }, (_, index) => `value_${index}`)
    sql.exec(
      `CREATE TABLE wide (id INTEGER PRIMARY KEY, ${columns
        .map((column) => `"${column}" TEXT`)
        .join(', ')})`
    )
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'wide', tableName: 'public.wide' }])

    sql.exec('INSERT INTO wide (id, value_50) VALUES (1, NULL)')
    const [change] = cdc.drain()

    expect(change?.rowData).toHaveProperty('value_50', null)
    expect(Object.keys(change?.rowData ?? {})).toHaveLength(52)
  })

  it('does not re-introspect a verified table on every tracked write', () => {
    const { sql, statements } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    const registration = {
      physicalTableName: 'item',
      tableName: 'public.item',
    }
    cdc.syncTables([registration])
    const before = statements.length

    expect(cdc.ensureTable(registration)).toBe(true)
    expect(cdc.ensureTable(registration)).toBe(true)

    expect(statements).toHaveLength(before)
  })

  it('rebuilds capture triggers after a table is dropped and recreated', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, old_value TEXT)')
    const cdc = new TransactionalCdc(sql)
    const registration = {
      physicalTableName: 'item',
      tableName: 'public.item',
    }
    cdc.syncTables([registration])

    sql.exec('DROP TABLE item')
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, new_value TEXT)')
    cdc.invalidateSchema()
    expect(cdc.ensureTable(registration)).toBe(true)
    sql.exec("INSERT INTO item VALUES (1, 'new')")

    expect(cdc.drain()).toMatchObject([
      {
        physicalTableName: 'item',
        tableName: 'public.item',
        rowData: { id: 1, new_value: 'new' },
      },
    ])
  })

  it.each([
    ['"item"', 'item'],
    ['main."item"', 'item'],
    ['"main"."item"', 'item'],
    ['[main] . [item]', 'item'],
    ['`main`.`item`', 'item'],
    ['/* qualifier */ main."item"', 'item'],
    ['"main.item"', 'main.item'],
    ['"main"."odd""item"', 'odd"item'],
  ])(
    'suspends row-shape triggers while a captured column is dropped from %s',
    (target, physicalTable) => {
      const { sql } = createSqliteStorage()
      const quotedTable = '"' + physicalTable.replaceAll('"', '""') + '"'
      sql.exec(
        `CREATE TABLE ${quotedTable} (id INTEGER PRIMARY KEY, removed TEXT, kept TEXT)`
      )
      const cdc = new TransactionalCdc(sql)
      const registration = {
        physicalTableName: physicalTable,
        tableName: 'public.item',
      }
      cdc.syncTables([registration])

      const ddl = `ALTER TABLE ${target} DROP COLUMN "removed"`
      expect(cdc.capturesSchemaChange(ddl)).toBe(true)
      const suspended = cdc.beginSchemaChange(ddl)
      expect(suspended.map((entry) => entry.physicalTableName)).toEqual([physicalTable])
      expect(
        sql
          .exec(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?",
            physicalTable
          )
          .toArray()
      ).toEqual([])
      sql.exec(ddl)
      cdc.finishSchemaChange(suspended)
      expect(
        sql
          .exec(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?",
            physicalTable
          )
          .toArray()
      ).toHaveLength(3)
      sql.exec(`INSERT INTO ${quotedTable} VALUES (1, 'still here')`)

      expect(cdc.drain()).toMatchObject([
        {
          physicalTableName: physicalTable,
          tableName: 'public.item',
          op: 'INSERT',
          rowData: { id: 1, kept: 'still here' },
          oldData: null,
        },
      ])
    }
  )

  it('keeps capture active when row values or comments contain qualified DDL text', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'item', tableName: 'public.item' }])
    const statement =
      "/* ALTER TABLE other.item DROP COLUMN body */ INSERT INTO item VALUES (1, '; ALTER TABLE other.item DROP COLUMN body')"
    expect(cdc.capturesSchemaChange(statement)).toBe(false)
    expect(cdc.beginSchemaChange(statement)).toEqual([])
    sql.exec(statement)
    expect(cdc.drain()).toMatchObject([
      {
        op: 'INSERT',
        rowData: { id: 1, body: '; ALTER TABLE other.item DROP COLUMN body' },
      },
    ])
  })

  it('unregisters the old physical identity after a captured table is renamed', () => {
    const { sql } = createSqliteStorage()
    sql.exec('CREATE TABLE task (id INTEGER PRIMARY KEY, body TEXT)')
    const cdc = new TransactionalCdc(sql)
    cdc.syncTables([{ physicalTableName: 'task', tableName: 'public.task' }])

    const ddl = 'ALTER TABLE task RENAME TO pipe'
    const suspended = cdc.beginSchemaChange(ddl)
    sql.exec(ddl)
    cdc.finishSchemaChange(suspended)
    expect(cdc.capturesTable('public.task')).toBe(false)

    cdc.syncTables([{ physicalTableName: 'pipe', tableName: 'public.pipe' }])
    sql.exec("INSERT INTO pipe VALUES (1, 'renamed')")
    expect(cdc.drain()).toMatchObject([
      { tableName: 'public.pipe', op: 'INSERT', rowData: { id: 1, body: 'renamed' } },
    ])
  })
})

describe('column-scoped trigger snapshots', () => {
  it('skips an unrelated bound update without losing transitive trigger protection', () => {
    const { nativeDb, sql } = createSqliteStorage()
    try {
      sql.exec('CREATE TABLE item (id TEXT PRIMARY KEY, key TEXT, value INTEGER)')
      sql.exec(
        'CREATE TABLE event (id INTEGER PRIMARY KEY, itemId TEXT REFERENCES item(id) ON DELETE CASCADE)'
      )
      sql.exec("INSERT INTO item VALUES ('item', 'key', 1)")
      sql.exec(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000) INSERT INTO event SELECT x, 'item' FROM n"
      )
      sql.exec(
        'CREATE TRIGGER derive AFTER UPDATE OF key ON item BEGIN UPDATE item SET key = NEW.key WHERE id = NEW.id; END'
      )
      const before = nativeDb.prepare('SELECT total_changes() AS n').get().n
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'unrelated',
          'item',
          'UPDATE',
          () => false,
          'UPDATE "item" SET "value" = ? WHERE "id" = ?'
        ),
      ]).toEqual([])
      expect(nativeDb.prepare('SELECT total_changes() AS n').get().n).toBe(before)
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'watched',
          'item',
          'UPDATE',
          () => false,
          'UPDATE "item" SET "key" = ? WHERE "id" = ?'
        ),
      ]).toContain('event')
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'replace',
          'item',
          'UPDATE',
          () => false,
          'UPDATE OR REPLACE item SET value = ? WHERE id = ?'
        ),
      ]).toContain('event')
      // unknown assignments retain conservative snapshots.
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'expression',
          'item',
          'UPDATE',
          () => false,
          'UPDATE item SET value = value + 1'
        ),
      ]).toContain('event')
      sql.exec(
        'CREATE TRIGGER indirect AFTER UPDATE OF value ON item BEGIN UPDATE item SET key = NEW.key WHERE id = NEW.id; END'
      )
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'transitive',
          'item',
          'UPDATE',
          () => false,
          'UPDATE item SET value = ? WHERE id = ?'
        ),
      ]).toContain('event')
    } finally {
      nativeDb.close()
    }
  })
  it('retains snapshots when schema conflict resolution may replace another row', () => {
    const { nativeDb, sql } = createSqliteStorage()
    try {
      sql.exec(
        'CREATE TABLE item (id TEXT PRIMARY KEY, key TEXT, value INTEGER UNIQUE ON CONFLICT REPLACE)'
      )
      sql.exec(
        'CREATE TABLE event (id INTEGER PRIMARY KEY, itemId TEXT REFERENCES item(id) ON DELETE CASCADE)'
      )
      sql.exec(
        'CREATE TRIGGER derive AFTER UPDATE OF key ON item BEGIN UPDATE item SET key = NEW.key WHERE id = NEW.id; END'
      )
      expect([
        ...snapshotSideEffectWriteTables(
          sql,
          'conflict',
          'item',
          'UPDATE',
          () => false,
          'UPDATE item SET value = ? WHERE id = ?'
        ),
      ]).toContain('event')
    } finally {
      nativeDb.close()
    }
  })
})
