/**
 * orez correctness tests.
 *
 * Property-based tests that verify orez maintains data integrity under
 * various conditions. Uses the same WS protocol as the existing integration tests.
 *
 * Tests are split into two suites:
 *   - "all modes": data integrity via direct PG queries (works in WASM + native)
 *   - "native only": full replication sync via WebSocket pokes (needs native SQLite)
 *
 * Run:
 *   bun run perf:correctness
 *   bun run perf:correctness --mode single-db
 *   FORCE_NATIVE=1 bun run perf:correctness
 */

import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import postgres from 'postgres'
import { afterAll, beforeAll, describe, expect, test } from 'vitest'
import WebSocket from 'ws'

import { getConnectionString } from '../../src/config.js'
import { startZeroLite } from '../../src/index.js'
import { installAllowAllPermissions } from '../../src/integration/test-permissions.js'

import type { PGlite } from '@electric-sql/pglite'

const SYNC_PROTOCOL_VERSION = 51
const useSingleDb = import.meta.env.MODE === 'single-db'
const forceNative = process.env.FORCE_NATIVE === '1'

// ---- helpers ----

function encodeSecProtocols(
  initConnectionMessage: unknown,
  authToken: string | undefined
): string {
  const payload = JSON.stringify({ initConnectionMessage, authToken })
  return encodeURIComponent(Buffer.from(payload, 'utf-8').toString('base64'))
}

class Queue<T> {
  private items: T[] = []
  private waiters: Array<{
    resolve: (v: T) => void
    timer?: ReturnType<typeof setTimeout>
  }> = []

  enqueue(item: T) {
    const waiter = this.waiters.shift()
    if (waiter) {
      if (waiter.timer) clearTimeout(waiter.timer)
      waiter.resolve(item)
    } else {
      this.items.push(item)
    }
  }

  dequeue(fallback?: T, timeoutMs = 15000): Promise<T> {
    if (this.items.length > 0) {
      return Promise.resolve(this.items.shift()!)
    }
    return new Promise<T>((resolve) => {
      const waiter: { resolve: (v: T) => void; timer?: ReturnType<typeof setTimeout> } = {
        resolve,
      }
      if (fallback !== undefined) {
        waiter.timer = setTimeout(() => {
          const idx = this.waiters.indexOf(waiter)
          if (idx >= 0) this.waiters.splice(idx, 1)
          resolve(fallback)
        }, timeoutMs)
      }
      this.waiters.push(waiter)
    })
  }
}

function connectAndSubscribe(
  zeroPort: number,
  id: string,
  downstream: Queue<unknown>
): WebSocket {
  const cg = `corr-cg-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`
  const cid = `corr-client-${Date.now()}`
  const query = {
    table: 'correctness_items',
    where: {
      type: 'simple',
      op: '=',
      left: { type: 'column', name: 'id' },
      right: { type: 'literal', value: id },
    },
    orderBy: [['id', 'asc']],
  }
  const secProtocol = encodeSecProtocols(
    [
      'initConnection',
      {
        desiredQueriesPatch: [{ op: 'put', hash: 'q1', ast: query }],
        clientSchema: {
          tables: {
            correctness_items: {
              columns: {
                id: { type: 'string' },
                value: { type: 'string' },
                counter: { type: 'number' },
              },
              primaryKey: ['id'],
            },
          },
        },
      },
    ],
    undefined
  )
  const ws = new WebSocket(
    `ws://127.0.0.1:${zeroPort}/sync/v${SYNC_PROTOCOL_VERSION}/connect` +
      `?clientGroupID=${cg}&clientID=${cid}&wsid=ws1&schemaVersion=1&baseCookie=&ts=${Date.now()}&lmid=0`,
    secProtocol
  )

  ws.on('message', (data: Buffer) => {
    downstream.enqueue(JSON.parse(data.toString()))
  })
  ws.on('error', (error) => downstream.enqueue(['error', error.message]))
  ws.on('close', (code, reason) =>
    downstream.enqueue(['error', { code, reason: reason.toString() }])
  )

  return ws
}

async function waitForPoke(
  downstream: Queue<unknown>,
  type: 'pokePart' | 'pokeEnd',
  matches: (poke: Record<string, unknown>) => boolean
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + 30000
  while (Date.now() < deadline) {
    const msg = await downstream.dequeue('timeout', deadline - Date.now())
    if (msg === 'timeout') break
    if (!Array.isArray(msg)) continue
    if (msg[0] === 'error') {
      throw new Error(`zero-cache rejected the subscription: ${JSON.stringify(msg[1])}`)
    }
    if (msg[0] === type && matches(msg[1])) return msg[1]
  }
  throw new Error(`timed out waiting for ${type}`)
}

let dataDir: string | undefined
let pgPort: number
let zeroPort: number
let db: PGlite
let sql: ReturnType<typeof postgres>
let stop: (() => Promise<void>) | undefined

beforeAll(async () => {
  dataDir = mkdtempSync(join(tmpdir(), 'orez-correctness-'))

  const orez = await startZeroLite({
    dataDir,
    singleDb: useSingleDb,
    disableWasmSqlite: forceNative,
    logLevel: 'error',
    pgPort: 0,
    zeroPort: 0,
    adminPort: 0,
    onDbReady: async ({ upstreamConnectionString }) => {
      const sql = postgres(upstreamConnectionString)
      try {
        await sql`
          CREATE TABLE correctness_items (
            id TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            counter INTEGER NOT NULL DEFAULT 0
          )
        `
        await installAllowAllPermissions(
          {
            query: async <T>(statement: string, parameters: string[] = []) => ({
              rows: await sql.unsafe<T[]>(statement, parameters),
            }),
            exec: (statement) => sql.unsafe(statement).simple(),
          },
          ['correctness_items']
        )
      } finally {
        await sql.end()
      }
    },
  })

  pgPort = orez.pgPort
  zeroPort = orez.zeroPort
  db = orez.db
  stop = orez.stop
  sql = postgres(getConnectionString(orez.config), { max: 1, no_subscribe: true })
}, 60_000)

afterAll(async () => {
  try {
    await sql?.end()
  } finally {
    try {
      await stop?.()
    } finally {
      if (dataDir) rmSync(dataDir, { recursive: true, force: true })
    }
  }
})

describe('orez correctness (all modes)', () => {
  // ---- WS & Health (run early while zero-cache is fresh) ----

  test('zero-cache accepts websocket connections', async () => {
    const cg = `ws-cg-${Date.now()}`
    const cid = `ws-cid-${Date.now()}`
    const secProtocol = encodeSecProtocols(
      ['initConnection', { desiredQueriesPatch: [] }],
      undefined
    )
    const ws = new WebSocket(
      `ws://127.0.0.1:${zeroPort}/sync/v${SYNC_PROTOCOL_VERSION}/connect` +
        `?clientGroupID=${cg}&clientID=${cid}&wsid=ws1&schemaVersion=1&baseCookie=&ts=${Date.now()}&lmid=0`,
      secProtocol
    )

    const firstMessage = await new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('ws connect timeout')), 10000)
      ws.on('message', (data: Buffer) => {
        clearTimeout(timer)
        resolve(JSON.parse(data.toString()))
      })
      ws.on('error', (err) => {
        clearTimeout(timer)
        reject(err)
      })
    })

    expect(firstMessage).toEqual(['connected', expect.anything()])
    ws.close()
  }, 20_000)

  test('zero-cache health check returns ok', async () => {
    const resp = await fetch(`http://127.0.0.1:${zeroPort}/`, {
      signal: AbortSignal.timeout(5000),
    })
    expect(resp.ok || resp.status === 404).toBe(true)
  }, 10_000)

  // ---- PG Data Integrity (works in all modes) ----

  test('basic insert and select via pg proxy', async () => {
    const id = `basic-${Date.now()}`
    await sql`INSERT INTO correctness_items (id, value, counter) VALUES (${id}, 'hello', 42)`
    const rows = await sql`SELECT * FROM correctness_items WHERE id = ${id}`
    expect(rows).toEqual([{ id, value: 'hello', counter: 42 }])
  }, 10_000)

  test('watermarks are strictly increasing, no duplicates', async () => {
    await db.exec(`
      DO $$
      DECLARE marks bigint[];
      BEGIN
        INSERT INTO correctness_items (id, value, counter) VALUES ('watermarks', 'a', 1);
        UPDATE correctness_items SET value = 'b', counter = 2 WHERE id = 'watermarks';
        UPDATE correctness_items SET value = 'c', counter = 3 WHERE id = 'watermarks';
        SELECT array_agg(watermark ORDER BY (row_data->>'counter')::int) INTO marks
          FROM _orez._zero_changes WHERE row_data->>'id' = 'watermarks';
        IF cardinality(marks) IS DISTINCT FROM 3 OR marks[1] >= marks[2] OR marks[2] >= marks[3] THEN
          RAISE EXCEPTION 'expected three increasing watermarks, got %', marks;
        END IF;
      END $$;
    `)
  }, 20_000)

  test('concurrent insertions do not lose rows', async () => {
    const CONCURRENCY = 10
    const ROWS_PER_WORKER = 100
    const BATCH = `concurrent-${Date.now()}`

    // Use direct db.query (avoid proxy extended-protocol race with concurrent connections)
    const inserts: Promise<any>[] = []
    for (let w = 0; w < CONCURRENCY; w++) {
      for (let i = 0; i < ROWS_PER_WORKER; i++) {
        inserts.push(
          db.query(
            `INSERT INTO correctness_items (id, value, counter) VALUES ($1, $2, $3)
             ON CONFLICT (id) DO NOTHING`,
            [`${BATCH}-w${w}-r${i}`, `w${w}-v${i}`, i]
          )
        )
      }
    }
    await Promise.all(inserts)

    const result = await db.query<{ cnt: string }>(
      `SELECT count(*)::text as cnt FROM correctness_items WHERE id LIKE $1`,
      [`${BATCH}-%`]
    )
    expect(Number(result.rows[0]?.cnt || 0)).toBe(CONCURRENCY * ROWS_PER_WORKER)
  }, 60_000)

  test('rapid connection open/close does not corrupt database', async () => {
    for (let i = 0; i < 50; i++) {
      const sql = postgres({
        host: '127.0.0.1',
        port: pgPort,
        database: 'postgres',
        username: 'user',
        password: 'password',
        max: 1,
        idle_timeout: 1,
        connect_timeout: 5,
        no_subscribe: true,
      })

      try {
        await sql.unsafe('SELECT 1')
        if (i % 5 === 0) {
          await sql.unsafe(
            `INSERT INTO correctness_items (id, value, counter) VALUES ($1, $2, $3)
             ON CONFLICT (id) DO UPDATE SET counter = correctness_items.counter + 1`,
            [`churn-${i}`, `churn-${i}`, i]
          )
        }
      } finally {
        await sql.end().catch(() => {})
      }
    }

    const verify = postgres({
      host: '127.0.0.1',
      port: pgPort,
      database: 'postgres',
      username: 'user',
      password: 'password',
      max: 1,
      no_subscribe: true,
    })

    try {
      const r = (await verify.unsafe('SELECT 1 as ok')) as any[]
      expect(r[0]?.ok).toBe(1)
    } finally {
      await verify.end()
    }
  }, 30_000)

  test('large batch inserts are fully committed', async () => {
    // Build INSERT with literal values to avoid postgres driver type inference issues
    const BATCH_SIZE = 500
    const batchId = `large-${Date.now()}`
    const valueTuples: string[] = []

    for (let i = 0; i < BATCH_SIZE; i++) {
      const id = `${batchId}-${i}`
      valueTuples.push(`('${id.replace(/'/g, "''")}', 'val-${i}', ${i})`)
    }

    await sql.unsafe(
      `INSERT INTO correctness_items (id, value, counter) VALUES ${valueTuples.join(', ')} ON CONFLICT (id) DO NOTHING`
    )
    const [row] = await sql<{ count: number }[]>`
      SELECT count(*)::int AS count FROM correctness_items WHERE id LIKE ${`${batchId}-%`}
    `
    expect(row.count).toBe(BATCH_SIZE)
  }, 30_000)

  test('update to same value produces no change (no-op suppression)', async () => {
    // the replica can acknowledge and prune committed changes between two reads.
    await db.exec(`
      DO $$
      DECLARE before_count bigint; after_count bigint;
      BEGIN
        INSERT INTO correctness_items (id, value, counter) VALUES ('noop', 'sameval', 1);
        SELECT count(*) INTO before_count FROM _orez._zero_changes WHERE row_data->>'id' = 'noop';
        UPDATE correctness_items SET value = 'sameval' WHERE id = 'noop';
        SELECT count(*) INTO after_count FROM _orez._zero_changes WHERE row_data->>'id' = 'noop';
        IF before_count <> 1 OR after_count <> before_count THEN
          RAISE EXCEPTION 'expected one change before and after no-op update, got % and %', before_count, after_count;
        END IF;
      END $$;
    `)
  }, 15_000)
})

// ---- Native-only replication tests ----
// These test the full sync pipeline: mutation → replication → WS poke.
// Only works with native SQLite (WASM has known cross-process SHM issues).

if (forceNative) {
  describe('orez correctness (native replication)', () => {
    test('initial sync delivers existing rows via poke', async () => {
      // insert data before connecting
      const id = `init-${Date.now()}`
      await db.query(
        `INSERT INTO correctness_items (id, value, counter) VALUES ($1, $2, $3)`,
        [id, 'hello-init', 42]
      )

      const downstream = new Queue<unknown>()
      const ws = connectAndSubscribe(zeroPort, id, downstream)
      try {
        const poke = await waitForPoke(downstream, 'pokePart', (part) =>
          Array.isArray(part.rowsPatch)
        )
        expect(poke.rowsPatch).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              tableName: 'correctness_items',
              value: expect.objectContaining({ id, value: 'hello-init' }),
            }),
          ])
        )
      } finally {
        ws.close()
      }
    }, 45_000)

    test('live insert triggers poke', async () => {
      const id = `live-${Date.now()}`
      const downstream = new Queue<unknown>()
      const ws = connectAndSubscribe(zeroPort, id, downstream)
      try {
        const { pokeID } = await waitForPoke(downstream, 'pokePart', (part) =>
          Array.isArray(part.gotQueriesPatch)
        )
        await waitForPoke(downstream, 'pokeEnd', (end) => end.pokeID === pokeID)

        await db.query(
          `INSERT INTO correctness_items (id, value, counter) VALUES ($1, $2, $3)`,
          [id, 'live-val', 99]
        )

        const poke = await waitForPoke(downstream, 'pokePart', (part) =>
          Array.isArray(part.rowsPatch)
        )
        expect(poke.rowsPatch).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              tableName: 'correctness_items',
              value: expect.objectContaining({ id, value: 'live-val' }),
            }),
          ])
        )
      } finally {
        ws.close()
      }
    }, 45_000)
  })
}
