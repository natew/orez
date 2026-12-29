// @ts-expect-error - CJS module
import BedrockSqlite from 'bedrock-sqlite'
import { describe, expect, it, vi } from 'vitest'

import { ensurePendingChangesTable } from './cdc.js'

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {},
  RpcTarget: class {},
}))

class FakeResult {
  constructor(
    private readonly rows: Array<Record<string, unknown>> = [],
    readonly columnNames: string[] = []
  ) {}

  one() {
    return this.rows[0]
  }

  [Symbol.iterator]() {
    return this.rows[Symbol.iterator]()
  }

  toArray() {
    return this.rows
  }
}

class FakeSql {
  private readonly db = new BedrockSqlite.Database(':memory:')
  alters: string[] = []

  exec(sql: string, ...params: unknown[]) {
    if (sql.startsWith('ALTER TABLE')) this.alters.push(sql)
    const statement = this.db.prepare(sql)
    if (statement.reader) return new FakeResult(statement.all(...params))
    statement.run(...params)
    return new FakeResult()
  }
}

describe('ZeroDO schema table maintenance', () => {
  it('preserves selected null columns omitted by SqlStorage rows', async () => {
    const { ZeroDO } = await import('./worker.js')
    const zero = Object.create(ZeroDO.prototype) as any
    const cursor = new FakeResult(
      [{ id: 'msg-1', body: 'hello' }],
      ['id', 'deletedAt', 'body', 'editedAt']
    )

    expect(zero.cursorRows(cursor, cursor.columnNames)).toEqual([
      {
        id: 'msg-1',
        deletedAt: null,
        body: 'hello',
        editedAt: null,
      },
    ])
  })

  it('adds newly declared columns to existing tables', async () => {
    const { ZeroDO } = await import('./worker.js')
    const sql = new FakeSql()
    const zero = Object.create(ZeroDO.prototype) as any
    zero.sql = sql
    zero.schemaTables = new Set()
    zero.tableSchemas = new Map()

    zero.ensureSchemaTables({
      tables: {
        post: {
          primaryKey: ['id'],
          columns: {
            id: { type: 'string' },
            caption: { type: 'string' },
          },
        },
      },
    })

    zero.ensureSchemaTables({
      tables: {
        post: {
          primaryKey: ['id'],
          columns: {
            id: { type: 'string' },
            caption: { type: 'string' },
            syncMarker: { type: 'number' },
          },
        },
      },
    })

    expect(
      sql
        .exec('PRAGMA table_info("post")')
        .toArray()
        .map((row) => row.name)
    ).toEqual(['id', 'caption', 'syncMarker'])
    expect(sql.alters).toEqual(['ALTER TABLE "post" ADD COLUMN "syncMarker" REAL'])
    expect(() =>
      sql.exec('INSERT INTO post (id, syncMarker) VALUES (?, ?)', 'bad', 'invalid')
    ).toThrow('invalid number storage in post.syncMarker')
  })

  it('keeps transaction-tracked changes hidden until commit', async () => {
    const { ZeroDO } = await import('./worker.js')
    const { DurableWatermarkState } = await import('./watermark.js')
    const sql = new FakeSql()
    const zero = Object.create(ZeroDO.prototype) as any
    zero.sql = sql
    zero.watermarks = new DurableWatermarkState(sql)
    zero.cdc = {
      ensurePendingTable: () => ensurePendingChangesTable(sql),
      pendingRowsDeleted() {},
    }

    zero.appendTrackedChange({
      tableName: 'zero_0.clients',
      op: 'UPDATE',
      rowData: { clientID: 'client-a', lastMutationID: 1 },
      oldData: null,
      transactionID: 'tx-a',
    })

    expect(zero.readChangesSince(0)).toEqual([])

    zero.appendTrackedChange({
      tableName: 'todo',
      op: 'INSERT',
      rowData: { id: 'todo-a' },
      oldData: null,
    })
    expect(zero.readChangesSince(0).map((change: any) => change.tableName)).toEqual([
      'todo',
    ])

    expect(zero.commitPendingTrackedChanges('tx-a')).toBe(1)
    expect(zero.readChangesSince(0).map((change: any) => change.tableName)).toEqual([
      'todo',
      'zero_0.clients',
    ])
    expect(zero.readChangesSince(1).map((change: any) => change.tableName)).toEqual([
      'zero_0.clients',
    ])
  })

  it('drops transaction-tracked changes on rollback', async () => {
    const { ZeroDO } = await import('./worker.js')
    const { DurableWatermarkState } = await import('./watermark.js')
    const sql = new FakeSql()
    const zero = Object.create(ZeroDO.prototype) as any
    zero.sql = sql
    zero.watermarks = new DurableWatermarkState(sql)
    zero.cdc = {
      ensurePendingTable: () => ensurePendingChangesTable(sql),
      pendingRowsDeleted() {},
    }

    zero.appendTrackedChange({
      tableName: 'zero_0.clients',
      op: 'UPDATE',
      rowData: { clientID: 'client-a' },
      oldData: null,
      transactionID: 'tx-a',
    })

    expect(zero.deletePendingTrackedChanges('tx-a')).toBe(1)
    expect(zero.commitPendingTrackedChanges('tx-a')).toBe(0)
    expect(sql.exec('SELECT * FROM _zero_pending_changes').toArray()).toEqual([])
    expect(sql.exec('SELECT last_value FROM _zero_change_state').one()?.last_value).toBe(
      0
    )
    expect(sql.exec('SELECT * FROM _zero_changes').toArray()).toEqual([])
    expect(zero.watermarks.current()).toBe(0)
    expect(zero.readChangesSince(0)).toEqual([])
  })

  it('promotes pending changes in insertion order with consecutive watermarks', async () => {
    const { ZeroDO } = await import('./worker.js')
    const { DurableWatermarkState } = await import('./watermark.js')
    const sql = new FakeSql()
    const zero = Object.create(ZeroDO.prototype) as any
    zero.sql = sql
    zero.watermarks = new DurableWatermarkState(sql)
    zero.cdc = {
      ensurePendingTable: () => ensurePendingChangesTable(sql),
      pendingRowsDeleted() {},
    }

    const ids = Array.from({ length: 45 }, (_, index) => 'item-' + index)
    for (const id of ids) {
      zero.appendTrackedChange({
        tableName: 'item',
        op: 'INSERT',
        rowData: { id },
        oldData: null,
        transactionID: 'tx-ordered',
      })
    }

    expect(zero.commitPendingTrackedChanges('tx-ordered')).toBe(ids.length)
    expect(
      zero.readChangesSince(0).map((change: any) => ({
        watermark: change.watermark,
        id: change.rowData.id,
      }))
    ).toEqual(ids.map((id, index) => ({ watermark: index + 1, id })))
    expect(sql.exec('SELECT last_value FROM _zero_change_state').one()?.last_value).toBe(
      ids.length
    )
    expect(sql.exec('SELECT * FROM _zero_pending_changes').toArray()).toEqual([])
  })
})
