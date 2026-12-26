// @ts-expect-error - CJS module
import BedrockSqlite from 'bedrock-sqlite'
import { describe, expect, it, vi } from 'vitest'

import { RollingRowWriteBudget } from '../do-sql-tracking.js'
import { TransactionalCdc } from './cdc.js'
import {
  createNamespaceBackupManager,
  type NamespaceBackupBucket,
} from './namespace-backup.js'
import { DurableWatermarkState } from './watermark.js'

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {
    ctx: unknown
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
    const columnNames = stmt.reader
      ? stmt.columns().map((column: any) => column.name)
      : []
    if (!stmt.reader) {
      const rowsWritten = Number(stmt.run(...params).changes)
      return {
        toArray: () => [],
        one: () => undefined,
        raw: function* () {},
        columnNames,
        rowsWritten,
      }
    }
    let materialized: Array<Record<string, unknown>> | null = null
    const readAll = () => {
      if (materialized === null) materialized = stmt.all(...params)
      return materialized
    }
    return {
      toArray: readAll,
      one: () => readAll()[0],
      raw: () => {
        stmt.raw(true)
        return stmt.iterate(...params)
      },
      columnNames,
      rowsWritten: 0,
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
  zero.writeBudget = new RollingRowWriteBudget({
    budgetRows: 300_000,
    windowMs: 300_000,
    now: () => 1,
  })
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
  const pending: Promise<unknown>[] = []
  zero.ctx = {
    waitUntil: (promise: Promise<unknown>) => {
      pending.push(promise)
    },
    storage: {
      transaction: async <T>(work: () => T) => runTransaction(work),
      transactionSync: runTransaction,
    },
  }
  // the marker only ever moves through this hook, so recording its second
  // argument records exactly what the fence would have been told.
  const changedData: boolean[] = []
  zero.applicationSqlDidCommit = (_published: boolean, changed: boolean) => {
    changedData.push(changed)
  }
  return { ...storage, zero, changedData, pending }
}

async function runSession(
  core: Awaited<ReturnType<typeof createWorkerCore>>,
  id: string,
  work: (session: any) => Promise<void>
) {
  const session = await core.zero.applicationSqlSession(id)
  await session.begin()
  await work(session)
  await session.commit()
}

describe('backup marker', () => {
  it('does not move for a row mutation that matched nothing', async () => {
    const core = await createWorkerCore()
    core.sql.exec('CREATE TABLE todo (id TEXT PRIMARY KEY, title TEXT)')
    core.sql.exec(`INSERT INTO todo VALUES ('t1', 'first')`)

    await runSession(core, 'no-op-update', async (session) => {
      const result = await session.exec(`UPDATE todo SET title = 'x' WHERE id = 'absent'`)
      // the premise: SQLite really did change nothing. without this the
      // assertion below could pass for the wrong reason.
      expect(result.changes).toBe(0)
    })

    expect(core.changedData).toEqual([false])
  })

  it('moves for a row mutation that changed a row', async () => {
    const core = await createWorkerCore()
    core.sql.exec('CREATE TABLE todo (id TEXT PRIMARY KEY, title TEXT)')
    core.sql.exec(`INSERT INTO todo VALUES ('t1', 'first')`)

    await runSession(core, 'real-update', async (session) => {
      const result = await session.exec(`UPDATE todo SET title = 'x' WHERE id = 't1'`)
      expect(result.changes).toBe(1)
    })

    expect(core.changedData).toEqual([true])
  })

  it('moves for a schema change even though no row moved', async () => {
    const core = await createWorkerCore()

    await runSession(core, 'ddl', async (session) => {
      await session.exec('CREATE TABLE note (id TEXT PRIMARY KEY)')
    })

    // the dump carries every CREATE statement, so a namespace that grew a table
    // is a different database and the sweep must not skip it.
    expect(core.changedData).toEqual([true])
  })

  it('moves when any one statement in the session changed something', async () => {
    const core = await createWorkerCore()
    core.sql.exec('CREATE TABLE todo (id TEXT PRIMARY KEY, title TEXT)')
    core.sql.exec(`INSERT INTO todo VALUES ('t1', 'first')`)

    await runSession(core, 'mixed', async (session) => {
      await session.exec(`UPDATE todo SET title = 'x' WHERE id = 'absent'`)
      await session.exec(`UPDATE todo SET title = 'y' WHERE id = 't1'`)
      await session.exec(`DELETE FROM todo WHERE id = 'absent'`)
    })

    expect(core.changedData).toEqual([true])
  })

  it('does not move for a session that only read', async () => {
    const core = await createWorkerCore()
    core.sql.exec('CREATE TABLE todo (id TEXT PRIMARY KEY, title TEXT)')

    await runSession(core, 'read-only-work', async (session) => {
      await session.query('SELECT * FROM todo')
    })

    expect(core.changedData).toEqual([false])
  })
})

describe('physical backup snapshots', () => {
  it('pages the committed copy during live writes and rejects stale or invalid lease reads', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 0
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item VALUES (1, 'a'), (2, 'b'), (3, 'c')"
    )
    const setup = await core.zero.applicationSqlSession('setup')
    await setup.begin()
    await setup.registerTables([{ table: 'item', publicTable: 'item' }])
    await setup.commit()
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    const writer = await core.zero.applicationSqlSession('live')
    await writer.begin()
    await writer.exec("UPDATE item SET value = 'dirty'")
    expect(core.nativeDb.prepare('SELECT value FROM item WHERE id = 1').get()).toEqual({
      value: 'dirty',
    })
    const sessionsBefore = core.zero.requestsSinceBoot.applicationSqlReadSessions
    const first = await snapshot.lease.readPage('item', 0, 2)
    const second = await snapshot.lease.readPage('item', first[1].__orez_backup_rowid, 2)
    expect([...first, ...second].map((row: Record<string, unknown>) => row.c1)).toEqual([
      'a',
      'b',
      'c',
    ])
    expect(core.zero.applicationSqlReaders.size).toBe(0)
    expect(core.zero.applicationSqlQueue).toHaveLength(0)
    expect(core.zero.applicationSqlWriter).toBe(writer)
    expect(core.zero.requestsSinceBoot.applicationSqlReadSessions).toBe(sessionsBefore)
    await writer.rollback()
    const committed = await core.zero.applicationSqlSession('committed')
    await committed.begin()
    await committed.exec("UPDATE item SET value = 'committed'")
    await committed.commit()
    expect(
      (await snapshot.lease.readPage('item', 0, 3)).map(
        (row: Record<string, unknown>) => row.c1
      )
    ).toEqual(['a', 'b', 'c'])
    const exec = vi.spyOn(core.zero.sql, 'exec')
    await expect(snapshot.lease.readPage('sqlite_master', 0, 1)).rejects.toThrow(
      'not in this backup snapshot'
    )
    await expect(snapshot.lease.readPage('item', -1, 1)).rejects.toThrow('cursor')
    await expect(snapshot.lease.readPage('item', 0, 1001)).rejects.toThrow('limit')
    expect(exec).not.toHaveBeenCalled()
    exec.mockRestore()
    snapshot.lease[Symbol.dispose]()
    await expect(snapshot.lease.readPage('item', 0, 1)).rejects.toThrow(
      'no longer active'
    )
    expect(core.pending).toHaveLength(1)
    await Promise.all(core.pending)
    expect(
      core.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])
    const next = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    await expect(snapshot.lease.readPage('item', 0, 1)).rejects.toThrow(
      'no longer active'
    )
    await core.zero.backupSnapshotDrop(snapshot.id)
    expect((await next.lease.readPage('item', 0, 1))[0].c1).toBe('committed')
    await core.zero.backupSnapshotDrop(next.id)
    core.nativeDb.close()
  })

  it('throws when a physical copy disappears while the lease generation remains active', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 0
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item VALUES (1, 'a')"
    )
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    core.nativeDb.exec(`DROP TABLE "_orez_bk_${snapshot.id}_item"`)
    await expect(snapshot.lease.readPage('item', 0, 1)).rejects.toThrow('no such table')
    await core.zero.backupSnapshotDrop(snapshot.id)
    core.nativeDb.close()
  })

  it('copies the rolled-back state and recovers after failed cleanup admission', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 0
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item VALUES (1, 'before')"
    )
    const setup = await core.zero.applicationSqlSession('register-item')
    await setup.begin()
    await setup.registerTables([{ table: 'item', publicTable: 'item' }])
    await setup.commit()
    const writer = await core.zero.applicationSqlSession('rollback-writer')
    await writer.begin()
    await writer.exec("UPDATE item SET value = 'dirty' WHERE id = 1")
    const pending = core.zero.backupSnapshot({
      markerTable: 'missing_marker',
      excludedTables: [],
    })
    // admission has to queue before rollback: early copying would retain dirty.
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(core.zero.applicationSqlQueue).toHaveLength(1)
    await writer.rollback()
    const first = await pending
    expect(
      core.nativeDb.prepare(`SELECT c1 AS value FROM "_orez_bk_${first.id}_item"`).get()
    ).toEqual({ value: 'before' })
    const admission = vi
      .spyOn(core.zero, 'withLocalApplicationSqlSession')
      .mockRejectedValueOnce(new Error('turn timeout'))
    await expect(core.zero.backupSnapshotDrop(first.id)).rejects.toThrow('turn timeout')
    admission.mockRestore()
    const second = await core.zero.backupSnapshot({
      markerTable: 'missing_marker',
      excludedTables: [],
    })
    expect(second.id).not.toBe(first.id)
    expect(() =>
      core.nativeDb.prepare(`SELECT * FROM "_orez_bk_${first.id}_item"`)
    ).toThrow('no such table')
    await core.zero.backupSnapshotDrop(first.id)
    expect(
      core.nativeDb.prepare(`SELECT c1 AS value FROM "_orez_bk_${second.id}_item"`).get()
    ).toEqual({ value: 'before' })
    await core.zero.backupSnapshotDrop(second.id)
    core.nativeDb.close()
  })

  it('waits for writer commit, preserves copied rows, and does not advance the marker', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 0
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO item VALUES (1, 'before'); CREATE TABLE marker (id INTEGER, write_seq INTEGER); INSERT INTO marker VALUES (1, 7)"
    )
    const writer = await core.zero.applicationSqlSession('open-writer')
    await writer.begin()
    await writer.exec("UPDATE item SET value = 'committed' WHERE id = 1")
    expect(core.nativeDb.prepare('SELECT value FROM item').get()).toEqual({
      value: 'committed',
    })
    let finished = false
    const pending = core.zero
      .backupSnapshot({
        markerTable: 'marker',
        excludedTables: ['marker'],
      })
      .then((snapshot: unknown) => {
        finished = true
        return snapshot
      })
    await Promise.resolve()
    expect(finished).toBe(false)
    await writer.commit()
    const commitsBefore = core.changedData.filter(Boolean).length
    const snapshot: any = await pending
    expect(snapshot).toMatchObject({
      marker: 7,
      tables: expect.arrayContaining(['item']),
    })
    expect(
      core.nativeDb
        .prepare(`SELECT c1 AS value FROM "_orez_bk_${snapshot.id}_item"`)
        .get()
    ).toEqual({
      value: 'committed',
    })
    expect(
      core.nativeDb
        .prepare(
          "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name GLOB '_orez_bk_*_item'"
        )
        .all()
    ).toEqual([])
    await expect(
      core.zero.backupSnapshot({
        markerTable: 'marker',
        excludedTables: [],
      })
    ).rejects.toThrow('already active')
    await core.zero.backupSnapshotDrop('wrong-export')
    expect(
      core.nativeDb
        .prepare(`SELECT c1 AS value FROM "_orez_bk_${snapshot.id}_item"`)
        .get()
    ).toEqual({
      value: 'committed',
    })
    await core.zero.backupSnapshotDrop(snapshot.id)
    expect(core.changedData.filter(Boolean)).toHaveLength(commitsBefore)
    expect(
      core.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])
    core.nativeDb.close()
  })

  it('snapshots small namespaces in memory with zero SQL writes and isolates live mutations', async () => {
    const core = await createWorkerCore()
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); CREATE TABLE empty_t (id INTEGER PRIMARY KEY, note TEXT); INSERT INTO item VALUES (1, 'a'), (2, 'b'), (3, 'c')"
    )
    const setup = await core.zero.applicationSqlSession('setup')
    await setup.begin()
    await setup.registerTables([{ table: 'item', publicTable: 'item' }])
    await setup.commit()

    const execSpy = vi.spyOn(core.zero.sql, 'exec')
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    const writeCalls = execSpy.mock.calls.filter(([sql]: [string]) =>
      /^\s*(?:CREATE|DROP|INSERT|UPDATE|DELETE)\b/i.test(sql)
    )
    expect(writeCalls).toEqual([])
    execSpy.mockRestore()

    expect(
      core.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])
    expect(snapshot.inlineRows?.item).toEqual([
      [1, 'a'],
      [2, 'b'],
      [3, 'c'],
    ])
    expect(snapshot.inlineRows?.empty_t).toBeUndefined()
    expect(snapshot.tables).toEqual(expect.arrayContaining(['empty_t', 'item']))

    const writer = await core.zero.applicationSqlSession('live')
    await writer.begin()
    await writer.exec("UPDATE item SET value = 'dirty'")
    await writer.commit()

    const first = await snapshot.lease.readPage('item', 0, 2)
    const second = await snapshot.lease.readPage('item', first[1].__orez_backup_rowid, 2)
    expect([...first, ...second].map((row: Record<string, unknown>) => row.c1)).toEqual([
      'a',
      'b',
      'c',
    ])
    expect(await snapshot.lease.readPage('empty_t', 0, 10)).toEqual([])
    await expect(
      core.zero.backupSnapshot({ markerTable: 'missing', excludedTables: [] })
    ).rejects.toThrow('already active')

    const dropExecSpy = vi.spyOn(core.zero.sql, 'exec')
    await core.zero.backupSnapshotDrop(snapshot.id)
    expect(dropExecSpy).not.toHaveBeenCalled()
    dropExecSpy.mockRestore()

    await expect(snapshot.lease.readPage('item', 0, 1)).rejects.toThrow(
      'no longer active'
    )
    core.nativeDb.close()
  })

  it('spills mid-snapshot when exceeding the memory budget and skips empty tables physically', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 200
    core.nativeDb.exec(
      "CREATE TABLE a_small (id INTEGER PRIMARY KEY, body TEXT); CREATE TABLE b_empty (id INTEGER PRIMARY KEY); CREATE TABLE c_big (id INTEGER PRIMARY KEY, body TEXT); CREATE TABLE d_empty (id INTEGER PRIMARY KEY); INSERT INTO a_small VALUES (1, 'ok'); INSERT INTO c_big VALUES (1, printf('%500s', 'x'))"
    )
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    expect(snapshot.inlineRows).toBeUndefined()
    expect(snapshot.emptyTables).toEqual(['b_empty', 'd_empty'])
    const physicalTables = core.nativeDb
      .prepare(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB '_orez_bk_*' ORDER BY name"
      )
      .all()
      .map((row: any) => row.name)
    expect(physicalTables).toEqual([
      `_orez_bk_${snapshot.id}_a_small`,
      `_orez_bk_${snapshot.id}_c_big`,
    ])
    expect(await snapshot.lease.readPage('a_small', 0, 10)).toEqual([
      { __orez_backup_rowid: 1, c0: 1, c1: 'ok' },
    ])
    expect(await snapshot.lease.readPage('b_empty', 0, 10)).toEqual([])
    expect(await snapshot.lease.readPage('d_empty', 0, 10)).toEqual([])
    await core.zero.backupSnapshotDrop(snapshot.id)
    expect(
      core.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])
    core.nativeDb.close()
  })

  it('streams medium namespaces from DO memory via readPage with zero SQL writes and emptyTables', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotInlineMaxRows = 2
    core.zero.backupSnapshotMemoryMaxRows = 10
    core.nativeDb.exec(
      "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT); CREATE TABLE empty_t (id INTEGER PRIMARY KEY, note TEXT); INSERT INTO item VALUES (1, 'a'), (2, 'b'), (3, 'c')"
    )
    const setup = await core.zero.applicationSqlSession('setup')
    await setup.begin()
    await setup.registerTables([{ table: 'item', publicTable: 'item' }])
    await setup.commit()

    const execSpy = vi.spyOn(core.zero.sql, 'exec')
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    const writeCalls = execSpy.mock.calls.filter(([sql]: [string]) =>
      /^\s*(?:CREATE|DROP|INSERT|UPDATE|DELETE)\b/i.test(sql)
    )
    expect(writeCalls).toEqual([])
    execSpy.mockRestore()

    expect(snapshot.inlineRows).toBeUndefined()
    expect(snapshot.emptyTables).toEqual(['empty_t'])
    expect(
      core.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])

    const writer = await core.zero.applicationSqlSession('live')
    await writer.begin()
    await writer.exec("UPDATE item SET value = 'dirty'")
    await writer.commit()

    const first = await snapshot.lease.readPage('item', 0, 2)
    const second = await snapshot.lease.readPage('item', first[1].__orez_backup_rowid, 2)
    expect([...first, ...second].map((row: Record<string, unknown>) => row.c1)).toEqual([
      'a',
      'b',
      'c',
    ])
    expect(await snapshot.lease.readPage('empty_t', 0, 10)).toEqual([])

    const dropExecSpy = vi.spyOn(core.zero.sql, 'exec')
    await core.zero.backupSnapshotDrop(snapshot.id)
    expect(dropExecSpy).not.toHaveBeenCalled()
    dropExecSpy.mockRestore()
    expect(core.zero.backupSnapshotMemory).toBeNull()
    expect(core.zero.backupSnapshotEmptyTables).toBeNull()
    await expect(snapshot.lease.readPage('item', 0, 1)).rejects.toThrow(
      'no longer active'
    )
    core.nativeDb.close()
  })

  it('streams via raw() in bounded pages without toArray() and stops at the byte cap before spilling', async () => {
    const core = await createWorkerCore()
    core.zero.backupSnapshotMemoryMaxBytes = 400
    core.nativeDb.exec(
      "CREATE TABLE wide (id INTEGER PRIMARY KEY, body TEXT); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600) INSERT INTO wide SELECT i, printf('%100s', 'x') FROM n"
    )
    const rawExec = core.zero.sql.exec
    let rawYields = 0
    let selectToArrayCalls = 0
    core.zero.sql.exec = (sql: string, ...params: unknown[]) => {
      const cursor = rawExec(sql, ...params)
      if (!sql.startsWith('SELECT ') || !sql.includes('FROM "wide"')) return cursor
      return {
        ...cursor,
        toArray: () => {
          selectToArrayCalls++
          return cursor.toArray()
        },
        raw: function* () {
          for (const row of cursor.raw()) {
            rawYields++
            yield row
          }
        },
      }
    }
    const snapshot = await core.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    expect(selectToArrayCalls).toBe(0)
    // stops after draining only the first bounded scan page (256 rows), never all 600.
    expect(rawYields).toBe(256)
    expect(snapshot.inlineRows).toBeUndefined()
    expect(
      core.nativeDb
        .prepare(`SELECT count(*) AS n FROM "_orez_bk_${snapshot.id}_wide"`)
        .get()
    ).toEqual({ n: 600 })
    await core.zero.backupSnapshotDrop(snapshot.id)
    core.nativeDb.close()
  })

  it('caps combined held snapshot memory across DOs in one isolate and releases once on drop', async () => {
    const first = await createWorkerCore()
    const second = await createWorkerCore()
    const third = await createWorkerCore()
    for (const core of [first, second, third]) {
      core.zero.backupSnapshotMemoryMaxBytes = 2000
      core.zero.backupSnapshotIsolateMaxBytes = 1500
      core.zero.backupSnapshotInlineMaxBytes = 100
      core.nativeDb.exec(
        "CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT); INSERT INTO item VALUES (1, printf('%400s', 'a'))"
      )
    }
    // each snapshot estimates ~864 bytes: fits per-object (2000) and isolate (1500),
    // but two concurrent snapshots (~1728 bytes) exceed the 1500-byte isolate cap.
    const snapA = await first.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    expect(first.zero.backupSnapshotMemory).not.toBeNull()
    expect(
      first.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])

    const snapB = await second.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    expect(second.zero.backupSnapshotMemory).toBeNull()
    expect(
      second.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([{ name: `_orez_bk_${snapB.id}_item` }])

    // dropping snapA twice must release its bytes once and reopen isolate headroom.
    await first.zero.backupSnapshotDrop(snapA.id)
    await first.zero.backupSnapshotDrop(snapA.id)

    const snapC = await third.zero.backupSnapshot({
      markerTable: 'missing',
      excludedTables: [],
    })
    expect(third.zero.backupSnapshotMemory).not.toBeNull()
    expect(
      third.nativeDb
        .prepare("SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'")
        .all()
    ).toEqual([])

    await second.zero.backupSnapshotDrop(snapB.id)
    await third.zero.backupSnapshotDrop(snapC.id)
    first.nativeDb.close()
    second.nativeDb.close()
    third.nativeDb.close()
  })

  it('round-trips 64-bit integers beyond 2^53 exactly across inline, paged-memory, and physical backup paths', async () => {
    const createMemoryBucket = (): NamespaceBackupBucket => {
      const store = new Map<string, Uint8Array>()
      return {
        createMultipartUpload: async (key) => {
          const parts = new Map<number, Uint8Array>()
          return {
            uploadPart: async (partNumber, value) => {
              parts.set(partNumber, new Uint8Array(value))
              return { partNumber }
            },
            complete: async () => {
              const ordered = [...parts.entries()]
                .sort((a, b) => a[0] - b[0])
                .map(([, bytes]) => bytes)
              const total = ordered.reduce((sum, bytes) => sum + bytes.byteLength, 0)
              const merged = new Uint8Array(total)
              let offset = 0
              for (const bytes of ordered) {
                merged.set(bytes, offset)
                offset += bytes.byteLength
              }
              store.set(key, merged)
            },
            abort: async () => {
              parts.clear()
            },
          }
        },
        get: async (key) => {
          const bytes = store.get(key)
          if (!bytes) return null
          return {
            etag: `etag-${bytes.byteLength}`,
            body: new ReadableStream({
              start(controller) {
                controller.enqueue(bytes)
                controller.close()
              },
            }),
            json: async () => JSON.parse(new TextDecoder().decode(bytes)),
          }
        },
        put: async (key, value) => {
          store.set(key, new TextEncoder().encode(value))
        },
        list: async ({ prefix }) => ({
          objects: [...store.keys()]
            .filter((key) => key.startsWith(prefix))
            .map((key) => ({ key })),
        }),
        delete: async (keys) => {
          for (const key of keys) store.delete(key)
        },
      }
    }

    for (const mode of ['inline', 'memory-paged', 'physical'] as const) {
      const core = await createWorkerCore()
      if (mode === 'memory-paged') {
        core.zero.backupSnapshotInlineMaxRows = 50
      } else if (mode === 'physical') {
        core.zero.backupSnapshotMemoryMaxBytes = 0
      }
      core.nativeDb.exec(
        'CREATE TABLE snowflake (id INTEGER PRIMARY KEY, seq INTEGER, any_val, txt TEXT, flt REAL, raw BLOB, lower_txt TEXT GENERATED ALWAYS AS (lower(txt)) VIRTUAL, upper_txt TEXT GENERATED ALWAYS AS (upper(txt)) STORED); ' +
          'WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) ' +
          "INSERT INTO snowflake (id, seq, any_val, txt, flt, raw) SELECT 5178153042999999832 + i, i, CASE WHEN i % 3 = 0 THEN NULL WHEN i % 3 = 1 THEN -9223372036854775808 + i ELSE 9007199254740991 END, 'Row-' || CAST(5178153042999999832 + i AS TEXT), 1.5, CASE WHEN i = 1 THEN X'0102FF00' WHEN i = 2 THEN X'' ELSE NULL END FROM n; " +
          "INSERT INTO snowflake (id, seq, any_val, txt, flt, raw) VALUES (-9223372036854775808, -1, -9007199254740992, '-9223372036854775808', NULL, X'DEADBEEF'); " +
          "INSERT INTO snowflake (id, seq, any_val, txt, flt, raw) VALUES (9223372036854775807, -2, 9007199254740992, '9223372036854775807', 0.0, NULL); " +
          'CREATE TABLE no_rowid (k INTEGER PRIMARY KEY, label TEXT, raw BLOB) WITHOUT ROWID; ' +
          "INSERT INTO no_rowid VALUES (5178153042999999999, 'a', X'0102FF00'), (5178153043000000000, 'b', X''), (-9223372036854775808, 'min', NULL); " +
          'CREATE TABLE "constructor" ("constructor" INTEGER PRIMARY KEY, "toString" TEXT); ' +
          "INSERT INTO \"constructor\" VALUES (5178153042999999833, 'proto-safe'), (2, 'two'); " +
          "CREATE TABLE typed_blob (id INTEGER PRIMARY KEY, int_in_blob BLOB CHECK(typeof(int_in_blob) = 'integer'), real_in_blob BLOB CHECK(typeof(real_in_blob) = 'real')); " +
          'INSERT INTO typed_blob VALUES (1, 42, 42.0), (2, -5, 0.0), (3, 9007199254740991, 9e999), (4, 5178153042999999833, -9e999);'
      )

      const bucket = createMemoryBucket()
      const target = new BetterSqlite3(':memory:')
      const manager = createNamespaceBackupManager({
        format: 'orez-backup-v2',
        markerTable: 'missing',
        files: () => bucket,
        query: async (_env, ns, sql, params) => {
          const db = ns === 'src' ? core.nativeDb : target
          return db.prepare(sql).all(...params)
        },
        snapshot: (_env, _ns, opts) => core.zero.backupSnapshot(opts),
        dropSnapshot: (_env, _ns, id) => core.zero.backupSnapshotDrop(id),
        batch: async (_env, _ns, statements) => {
          for (const stmt of statements) {
            target.prepare(stmt.sql).run(...(stmt.params ?? []))
          }
        },
        listNamespaces: async () => ['src'],
      })

      const exported = await manager.exportNamespace({}, 'src')
      expect(exported.summary.rows).toBe(411)
      expect(Object.hasOwn(exported.summary.tableRows, 'constructor')).toBe(true)
      expect(exported.summary.tableRows.constructor).toBe(2)
      const restored = await manager.importNamespace({}, 'dst', exported.summary.key)
      expect(restored.rows).toBe(411)
      expect(restored.counts.constructor).toBe(2)

      const queryExact = (db: any, sql: string) => db.prepare(sql).all()
      const snowflakeSql =
        'SELECT CAST(id AS TEXT) AS id_text, typeof(id) AS id_type, seq, CAST(any_val AS TEXT) AS any_text, typeof(any_val) AS any_type, txt, typeof(txt) AS txt_type, flt, typeof(raw) AS raw_type, hex(raw) AS raw_hex, lower_txt, upper_txt FROM snowflake ORDER BY id'
      expect(queryExact(target, snowflakeSql)).toEqual(
        queryExact(core.nativeDb, snowflakeSql)
      )
      const noRowidSql =
        'SELECT CAST(k AS TEXT) AS k_text, typeof(k) AS k_type, label, typeof(raw) AS raw_type, hex(raw) AS raw_hex FROM no_rowid ORDER BY k'
      expect(queryExact(target, noRowidSql)).toEqual(
        queryExact(core.nativeDb, noRowidSql)
      )
      const constructorSql =
        'SELECT CAST("constructor" AS TEXT) AS c_text, typeof("constructor") AS c_type, "toString" FROM "constructor" ORDER BY "constructor"'
      expect(queryExact(target, constructorSql)).toEqual(
        queryExact(core.nativeDb, constructorSql)
      )
      const typedBlobSql =
        'SELECT id, CAST(int_in_blob AS TEXT) AS ib_text, typeof(int_in_blob) AS ib_type, CAST(real_in_blob AS TEXT) AS rb_text, typeof(real_in_blob) AS rb_type FROM typed_blob ORDER BY id'
      expect(queryExact(target, typedBlobSql)).toEqual(
        queryExact(core.nativeDb, typedBlobSql)
      )

      target.close()
      core.nativeDb.close()
    }
  })

  it('handles 99-column multi-page, 100-column WITHOUT ROWID/rowid, long column names, and >1MB BLOBs across all backup paths', async () => {
    const { buildBackupSafeQuery } = await import('./namespace-backup.js')
    const longCols99 = [
      'primary_identifier_col00',
      ...Array.from(
        { length: 98 },
        (_, i) => `very_long_column_name_${String(i + 1).padStart(2, '0')}`
      ),
    ]
    const longCols100 = [...longCols99, 'very_long_column_name_99']
    for (const cols of [longCols99, longCols100]) {
      expect(
        buildBackupSafeQuery({
          mode: 'rowid-paged',
          table: 'wide',
          columns: cols,
          afterRowid: true,
        }).sql.length
      ).toBeLessThan(100_000)
      expect(
        buildBackupSafeQuery({ mode: 'full', table: 'wide', columns: cols }).sql.length
      ).toBeLessThan(100_000)
      expect(
        buildBackupSafeQuery({
          mode: 'physical',
          table: '_orez_bk_id_wide',
          columnCount: cols.length,
        }).sql.length
      ).toBeLessThan(100_000)
    }

    const createMemoryBucket = (): NamespaceBackupBucket => {
      const store = new Map<string, Uint8Array>()
      return {
        createMultipartUpload: async (key) => {
          const parts = new Map<number, Uint8Array>()
          return {
            uploadPart: async (partNumber, value) => {
              parts.set(partNumber, new Uint8Array(value))
              return { partNumber }
            },
            complete: async () => {
              const ordered = [...parts.entries()]
                .sort((a, b) => a[0] - b[0])
                .map(([, bytes]) => bytes)
              const merged = new Uint8Array(
                ordered.reduce((sum, bytes) => sum + bytes.byteLength, 0)
              )
              let offset = 0
              for (const bytes of ordered) {
                merged.set(bytes, offset)
                offset += bytes.byteLength
              }
              store.set(key, merged)
            },
            abort: async () => {
              parts.clear()
            },
          }
        },
        get: async (key) => {
          const bytes = store.get(key)
          if (!bytes) return null
          return {
            etag: `etag-${bytes.byteLength}`,
            body: new ReadableStream({
              start(controller) {
                controller.enqueue(bytes)
                controller.close()
              },
            }),
            json: async () => JSON.parse(new TextDecoder().decode(bytes)),
          }
        },
        put: async (key, value) => {
          store.set(key, new TextEncoder().encode(value))
        },
        list: async ({ prefix }) => ({
          objects: [...store.keys()]
            .filter((key) => key.startsWith(prefix))
            .map((key) => ({ key })),
        }),
        delete: async (keys) => {
          for (const key of keys) store.delete(key)
        },
      }
    }

    for (const mode of ['inline', 'memory-paged', 'physical'] as const) {
      const core = await createWorkerCore()
      if (mode === 'memory-paged') {
        core.zero.backupSnapshotInlineMaxRows = 50
      } else if (mode === 'physical') {
        core.zero.backupSnapshotMemoryMaxBytes = 0
      }
      const wide99ColsDdl = longCols99
        .map((col, i) => (i === 0 ? `"${col}" INTEGER PRIMARY KEY` : `"${col}"`))
        .join(', ')
      const wide100WrDdl = longCols100
        .map((col, i) => (i === 0 ? `"${col}" TEXT PRIMARY KEY` : `"${col}"`))
        .join(', ')
      const wide100RowidDdl = longCols100
        .map((col, i) =>
          i === 0
            ? `"${col}" BLOB`
            : i === 1
              ? `"${col}" INTEGER PRIMARY KEY`
              : `"${col}"`
        )
        .join(', ')
      core.nativeDb.exec(
        `CREATE TABLE wide99 (${wide99ColsDdl}); ` +
          `CREATE TABLE wide100_wr (${wide100WrDdl}) WITHOUT ROWID; ` +
          `CREATE TABLE wide100_rowid (${wide100RowidDdl}); ` +
          'CREATE TABLE big_blob (id INTEGER PRIMARY KEY, payload BLOB);'
      )
      const insert99 = core.nativeDb.prepare(
        `INSERT INTO wide99 VALUES (${longCols99.map(() => '?').join(', ')})`
      )
      for (let r = 0; r < 300; r++) {
        const vals: unknown[] = new Array(99).fill(null)
        vals[0] = 5178153042999999000n + BigInt(r)
        vals[1] = r % 2 === 0 ? 1766790000123456.0 : `k:v,i1:${r}`
        vals[98] = r === 0 ? Buffer.from([1, 2, 255, 0]) : r
        insert99.run(...vals)
      }
      const insert100Wr = core.nativeDb.prepare(
        `INSERT INTO wide100_wr VALUES (${longCols100.map(() => '?').join(', ')})`
      )
      for (const pk of ['alpha:beta,i1', '界a\0b🙂']) {
        const vals: unknown[] = new Array(100).fill(null)
        vals[0] = pk
        vals[1] = 5178153042999999833n
        vals[99] = Buffer.from([0xde, 0xad, 0xbe, 0xef])
        insert100Wr.run(...vals)
      }
      const insert100Rowid = core.nativeDb.prepare(
        `INSERT INTO wide100_rowid VALUES (${longCols100.map(() => '?').join(', ')})`
      )
      for (let r = 0; r < 270; r++) {
        const vals: unknown[] = new Array(100).fill(null)
        vals[0] =
          r === 0
            ? '界a\0b🙂'
            : r === 1
              ? Buffer.from([0x61, 0x00, 0x62])
              : 1766790000123456.0
        vals[1] = -9223372036854775808n + BigInt(r)
        vals[99] = r
        insert100Rowid.run(...vals)
      }
      const big = Buffer.alloc(1_150_000, 0xab)
      big[0] = 0x01
      big[big.length - 1] = 0xff
      core.nativeDb.prepare('INSERT INTO big_blob VALUES (1, ?)').run(big)

      const bucket = createMemoryBucket()
      const target = new BetterSqlite3(':memory:')
      const manager = createNamespaceBackupManager({
        format: 'orez-backup-v2',
        markerTable: 'missing',
        files: () => bucket,
        query: async (_env, ns, sql, params) => {
          const db = ns === 'src' ? core.nativeDb : target
          return db.prepare(sql).all(...params)
        },
        snapshot: (_env, _ns, opts) => core.zero.backupSnapshot(opts),
        dropSnapshot: (_env, _ns, id) => core.zero.backupSnapshotDrop(id),
        batch: async (_env, _ns, statements) => {
          for (const stmt of statements) {
            target.prepare(stmt.sql).run(...(stmt.params ?? []))
          }
        },
        listNamespaces: async () => ['src'],
      })

      const exported = await manager.exportNamespace({}, 'src')
      expect(exported.summary.rows).toBe(573)
      const restored = await manager.importNamespace({}, 'dst', exported.summary.key)
      expect(restored.rows).toBe(573)

      const q99 = `SELECT CAST("${longCols99[0]}" AS TEXT) AS k, "${longCols99[1]}" AS v1, typeof("${longCols99[1]}") AS t1, typeof("${longCols99[98]}") AS t98, hex("${longCols99[98]}") AS h98 FROM wide99 ORDER BY "${longCols99[0]}"`
      expect(target.prepare(q99).all()).toEqual(core.nativeDb.prepare(q99).all())
      const q100Wr = `SELECT hex(CAST("${longCols100[0]}" AS BLOB)) AS k_hex, CAST("${longCols100[1]}" AS TEXT) AS v1, typeof("${longCols100[1]}") AS t1, typeof("${longCols100[99]}") AS t99, hex("${longCols100[99]}") AS h99 FROM wide100_wr ORDER BY "${longCols100[0]}"`
      expect(target.prepare(q100Wr).all()).toEqual(core.nativeDb.prepare(q100Wr).all())
      const q100R = `SELECT hex(CAST("${longCols100[0]}" AS BLOB)) AS v0_hex, typeof("${longCols100[0]}") AS t0, CAST("${longCols100[1]}" AS TEXT) AS k, "${longCols100[99]}" AS v99 FROM wide100_rowid ORDER BY "${longCols100[1]}"`
      expect(target.prepare(q100R).all()).toEqual(core.nativeDb.prepare(q100R).all())
      const qBlob =
        'SELECT id, typeof(payload) AS t, length(payload) AS len, hex(substr(payload, 1, 4)) AS head, hex(substr(payload, length(payload) - 3, 4)) AS tail FROM big_blob'
      expect(target.prepare(qBlob).all()).toEqual(core.nativeDb.prepare(qBlob).all())

      target.close()
      core.nativeDb.close()
    }
  })
})
