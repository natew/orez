import { beforeAll, describe, expect, it, vi } from 'vitest'

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {
    protected ctx: unknown
    protected env: unknown
    constructor(ctx: unknown, env: unknown) {
      this.ctx = ctx
      this.env = env
    }
  },
  RpcTarget: class {},
}))

let canonicalOrezNamespace: typeof import('./lite-data-worker.js').canonicalOrezNamespace
let createOrezDataWorker: typeof import('./lite-data-worker.js').createOrezDataWorker
let projectOrezFeedBody: typeof import('./lite-data-worker.js').projectOrezFeedBody
let resolveOrezDataRequest: typeof import('./lite-data-worker.js').resolveOrezDataRequest

beforeAll(async () => {
  const factory = await import('./lite-data-worker.js')
  canonicalOrezNamespace = factory.canonicalOrezNamespace
  createOrezDataWorker = factory.createOrezDataWorker
  projectOrezFeedBody = factory.projectOrezFeedBody
  resolveOrezDataRequest = factory.resolveOrezDataRequest
})

const descriptor = {
  version: 'schema-v7',
  schema: {
    tables: {
      widget: {
        name: 'widget',
        serverName: 'widget_record',
        columns: {
          id: { type: 'string' as const, serverName: 'widget_id' },
          title: { type: 'string' as const, serverName: 'display_title' },
        },
        primaryKey: ['id'] as const,
      },
    },
    relationships: { widget: {} },
  },
  publicTables: [{ table: 'widget_record', publicTable: 'public.widget' }],
  migrate: vi.fn(async () => undefined),
}

describe('Orez Lite namespace routing', () => {
  it('canonicalizes aliases, raw tenants, and canonical instance names', () => {
    const options = { controlPlaneNamespaces: ['control'] }
    expect(canonicalOrezNamespace('', options)).toBe('singleton')
    expect(canonicalOrezNamespace('control', options)).toBe('singleton')
    expect(canonicalOrezNamespace('proj-a', options)).toBe('ns:proj-a')
    expect(canonicalOrezNamespace('ns:proj-a', options)).toBe('ns:proj-a')
    expect(canonicalOrezNamespace('proj-a/b', options)).toBeNull()
  })

  it('resolves Rust path mounts and root header mounts identically', () => {
    const mounted = resolveOrezDataRequest(
      new Request('https://data.test/proj-a/changes?watermark=4')
    )
    expect(mounted).toMatchObject({
      instance: 'ns:proj-a',
      pathname: '/changes',
    })
    expect(mounted?.url.pathname).toBe('/changes')
    expect(mounted?.url.searchParams.get('watermark')).toBe('4')

    const rooted = resolveOrezDataRequest(
      new Request('https://data.test/changes', {
        headers: { 'x-orez-ns': 'proj-a' },
      })
    )
    expect(rooted).toMatchObject({
      instance: 'ns:proj-a',
      pathname: '/changes',
    })
  })
})

describe('Orez Lite feed projection', () => {
  it('uses physical schema names as input and emits only public Zero names', () => {
    expect(
      projectOrezFeedBody(descriptor, {
        watermark: 9,
        tables: {
          'public.widget': [
            {
              widget_id: 'w1',
              display_title: 'Public',
              private_token: 'secret',
            },
          ],
          private_table: [{ secret: true }],
        },
        changes: [
          {
            watermark: 8,
            tableName: 'public.widget',
            op: 'INSERT',
            rowData: {
              widget_id: 'w2',
              display_title: 'Visible',
              private_token: 'secret',
            },
            oldData: null,
          },
          {
            watermark: 9,
            tableName: 'private_table',
            op: 'INSERT',
            rowData: { secret: true },
            oldData: null,
          },
        ],
      })
    ).toEqual({
      watermark: 9,
      tables: {
        widget: [{ id: 'w1', title: 'Public' }],
        syncCursor: [{ id: 'zero-http', watermark: 9 }],
      },
      changes: [
        {
          watermark: 8,
          tableName: 'widget',
          op: 'INSERT',
          rowData: { id: 'w2', title: 'Visible' },
          oldData: null,
        },
        {
          watermark: 9,
          tableName: 'syncCursor',
          op: 'INSERT',
          rowData: { id: 'zero-http', watermark: 9 },
          oldData: null,
        },
      ],
      unpublishedTables: ['private_table'],
    })
  })

  it('skips rollback-only registrations and still rejects published tables missing from the schema', () => {
    const rollbackOnly = {
      ...descriptor,
      publicTables: [
        ...descriptor.publicTables,
        { table: 'user', publicTable: 'public.user', publish: false },
      ],
    }
    expect(
      projectOrezFeedBody(rollbackOnly, {
        watermark: 3,
        tables: { 'public.widget': [{ widget_id: 'w1', display_title: 'Kept' }] },
        changes: [],
      })
    ).toEqual({
      watermark: 3,
      tables: {
        widget: [{ id: 'w1', title: 'Kept' }],
        syncCursor: [{ id: 'zero-http', watermark: 3 }],
      },
      changes: [],
    })

    const publishedButAbsent = {
      ...descriptor,
      publicTables: [
        ...descriptor.publicTables,
        { table: 'user', publicTable: 'public.user' },
      ],
    }
    expect(() =>
      projectOrezFeedBody(publishedButAbsent, { watermark: 3, changes: [] })
    ).toThrow('absent from the Zero schema')
  })

  it('projects known internal cursor sources without schema enumeration', () => {
    const result = projectOrezFeedBody(descriptor, {
      watermark: 12,
      changes: [
        {
          watermark: 11,
          tableName: '_zsync_clients',
          op: 'UPDATE',
          rowData: { private: 'ignored' },
        },
        {
          watermark: 12,
          tableName: 'app_0.mutations',
          op: 'DELETE',
          oldData: { private: 'ignored' },
        },
      ],
    })
    expect(result).toEqual({
      watermark: 12,
      changes: [
        {
          watermark: 11,
          tableName: 'syncCursor',
          op: 'INSERT',
          rowData: { id: 'zero-http', watermark: 11 },
          oldData: null,
        },
        {
          watermark: 12,
          tableName: 'syncCursor',
          op: 'INSERT',
          rowData: { id: 'zero-http', watermark: 12 },
          oldData: null,
        },
      ],
    })
  })

  it('projects paged snapshot rows using the requested Zero table', () => {
    expect(
      projectOrezFeedBody(
        descriptor,
        {
          watermark: 4,
          rows: [
            {
              widget_id: 'w1',
              display_title: 'Page',
              private_token: 'secret',
            },
          ],
          nextCursor: null,
        },
        'widget'
      )
    ).toEqual({
      watermark: 4,
      rows: [{ id: 'w1', title: 'Page' }],
      nextCursor: null,
    })
  })

  it.each(['widget_location', 'toString'])(
    'fills an optional column with physical name %s when omitted by historical rows',
    (serverName) => {
      const evolvingDescriptor = {
        ...descriptor,
        schema: {
          ...descriptor.schema,
          tables: {
            widget: {
              ...descriptor.schema.tables.widget,
              columns: {
                ...descriptor.schema.tables.widget.columns,
                location: {
                  type: 'string' as const,
                  optional: true,
                  serverName,
                },
              },
            },
          },
        },
      }

      expect(
        projectOrezFeedBody(evolvingDescriptor, {
          watermark: 10,
          changes: [
            {
              watermark: 10,
              tableName: 'public.widget',
              op: 'UPDATE',
              rowData: {
                widget_id: 'w1',
                display_title: 'Historical',
              },
              oldData: null,
            },
          ],
        })
      ).toEqual({
        watermark: 10,
        changes: [
          {
            watermark: 10,
            tableName: 'widget',
            op: 'UPDATE',
            rowData: {
              id: 'w1',
              title: 'Historical',
              location: null,
            },
            oldData: null,
          },
        ],
        optionalColumns: { widget: ['location'] },
      })
    }
  )
})

describe('createOrezDataWorker', () => {
  it('validates durable control-table prefixes', () => {
    expect(() =>
      createOrezDataWorker({
        name: 'testapp',
        schema: descriptor,
        tablePrefix: '_soot',
      })
    ).not.toThrow()
    expect(() =>
      createOrezDataWorker({
        name: 'testapp',
        schema: descriptor,
        tablePrefix: '_Bad-Name' as `_${string}`,
      })
    ).toThrow(/tablePrefix/)
  })

  it('routes one application push call to the owning durable object', async () => {
    const responseHeaders: [string, string][] = [['content-type', 'application/json']]
    const orezApplicationPush = vi.fn(async (input: unknown) => ({
      body: new TextEncoder().encode(JSON.stringify({ input })).buffer,
      headers: responseHeaders,
      status: 202,
      statusText: 'Accepted',
    }))
    const idFromName = vi.fn((name: string) => name)
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      routes: async (context) => {
        if (context.url.pathname !== '/proj-a/api/push') return null
        return context.executeApplicationPush({ mutation: 'widget.insert' }, 'proj-a')
      },
    })

    const response = await runtime.fetch(
      new Request('https://data.test/proj-a/api/push', {
        method: 'POST',
      }),
      {
        ZERO_SQL_DO: {
          idFromName,
          get: () => ({ orezApplicationPush }),
        },
      },
      { waitUntil: vi.fn() }
    )

    expect(idFromName).toHaveBeenCalledWith('ns:proj-a')
    expect(orezApplicationPush).toHaveBeenCalledOnce()
    expect(orezApplicationPush).toHaveBeenCalledWith({
      mutation: 'widget.insert',
    })
    expect(response.status).toBe(202)
    expect(response.statusText).toBe('Accepted')
    expect(response.headers.get('content-type')).toBe('application/json')
    expect(await response.json()).toEqual({
      input: { mutation: 'widget.insert' },
    })
  })

  it('runs application push SQL locally for the owning namespace at zero wrapper row cost', async () => {
    const localClient = { namespace: 'ns:proj-a' }
    const remoteStub = {
      applicationSqlSession: vi.fn(),
      applicationSqlQuery: vi.fn(),
    }
    const idFromName = vi.fn((name: string) => name)
    const get = vi.fn(() => remoteStub)
    const applicationPush = vi.fn(async (context) => {
      expect(context.instance).toBe('ns:proj-a')
      expect(context.input).toEqual({ mutation: 'widget.insert' })
      expect(context.applicationSql()).toBe(localClient)
      expect(context.applicationSql('proj-a', { priority: 'latency-sensitive' })).toBe(
        localClient
      )
      expect(
        context.applicationSql('proj-b', { priority: 'latency-sensitive' }).namespace
      ).toBe('ns:proj-b')
      return new Response('committed', {
        status: 201,
        headers: { 'x-push-result': 'local' },
      })
    })
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      applicationPush,
    })
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    const durableSql = vi.fn(() => {
      throw new Error('push wrapper must not add durable SQL reads or writes')
    })
    zero.orezEnv = {
      ZERO_SQL_DO: { idFromName, get },
    }
    zero.orezExecutionContext = { waitUntil: vi.fn() }
    zero.orezName = 'ns:proj-a'
    zero.orezStorage = { sql: { exec: durableSql } }
    zero.applicationSqlLocalClient = vi.fn(() => localClient)

    const result = await zero.orezApplicationPush({ mutation: 'widget.insert' })

    expect(applicationPush).toHaveBeenCalledOnce()
    expect(zero.applicationSqlLocalClient).toHaveBeenNthCalledWith(1, 'ns:proj-a', {})
    expect(zero.applicationSqlLocalClient).toHaveBeenNthCalledWith(2, 'ns:proj-a', {
      priority: 'latency-sensitive',
    })
    expect(idFromName).toHaveBeenCalledOnce()
    expect(idFromName).toHaveBeenCalledWith('ns:proj-b')
    expect(get).toHaveBeenCalledWith('ns:proj-b')
    expect(durableSql).not.toHaveBeenCalled()
    expect(result.status).toBe(201)
    expect(result.headers).toContainEqual(['x-push-result', 'local'])
    expect(new TextDecoder().decode(result.body)).toBe('committed')
  })

  it('pages and releases the snapshot lease during export', async () => {
    const readPage = vi.fn(async () => [])
    const dispose = vi.fn()
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      backup: {
        bucket: () => ({
          async createMultipartUpload() {
            return {
              async uploadPart(partNumber: number) {
                return { partNumber }
              },
              async complete() {},
              async abort() {},
            }
          },
          async get() {
            return null
          },
          async put() {},
          async list() {
            return { objects: [] }
          },
          async delete() {},
        }),
        async inventory() {
          return []
        },
        async authorize() {
          return true
        },
      },
    })
    const backupSnapshot = vi.fn(async () => ({
      id: 'snapshot',
      lease: { readPage, [Symbol.dispose]: dispose },
      marker: 7,
      tables: ['item'],
      columns: { item: ['id'] },
      schema: [
        {
          name: 'item',
          tbl_name: 'item',
          type: 'table',
          sql: 'CREATE TABLE item (id INTEGER)',
        },
      ],
    }))
    const backupSnapshotDrop = vi.fn(async () => {})
    const env = {
      ZERO_SQL_DO: {
        idFromName: (name: string) => name,
        get: () => ({
          backupSnapshot,
          backupSnapshotDrop,
        }),
      },
    }

    await runtime.backupManager!.exportNamespace(env as any, 'singleton')

    expect(backupSnapshot).toHaveBeenCalledOnce()
    expect(backupSnapshotDrop).toHaveBeenCalledWith(expect.any(String))
    expect(readPage).toHaveBeenCalledWith('item', 0, 200)
    expect(dispose).toHaveBeenCalledOnce()
  })

  it('schedules an application consumer only after a published commit', async () => {
    const notified = vi.fn(() => undefined)
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      applicationSqlDidCommit: notified,
    })
    const pending: Promise<unknown>[] = []
    const executionContext = {
      waitUntil(promise: Promise<unknown>) {
        pending.push(promise)
      },
    }
    const env = { ZERO_SQL_DO: {} }
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezEnv = env
    zero.orezExecutionContext = executionContext
    zero.orezName = 'ns:proj-a'
    zero.orezBumpBackupMarker = vi.fn()

    zero.applicationSqlDidCommit(false, true)
    expect(zero.orezBumpBackupMarker).toHaveBeenCalledOnce()
    expect(notified).not.toHaveBeenCalled()

    zero.applicationSqlDidCommit(true, true)
    expect(notified).not.toHaveBeenCalled()
    await Promise.all(pending)
    expect(zero.orezBumpBackupMarker).toHaveBeenCalledTimes(2)
    expect(notified).toHaveBeenCalledWith({
      env,
      executionContext,
      instance: 'ns:proj-a',
    })
  })

  it.each([
    [
      'synchronous',
      () => {
        throw new Error('synchronous notifier failure')
      },
    ],
    [
      'asynchronous',
      async () => {
        throw new Error('asynchronous notifier failure')
      },
    ],
  ])('contains a %s post-commit notifier failure', async (_kind, notify) => {
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      applicationSqlDidCommit: notify,
    })
    const pending: Promise<unknown>[] = []
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezEnv = { ZERO_SQL_DO: {} }
    zero.orezExecutionContext = {
      waitUntil(promise: Promise<unknown>) {
        pending.push(promise)
      },
    }
    zero.orezName = 'ns:proj-failure'
    zero.orezBumpBackupMarker = vi.fn()
    const reported = vi.spyOn(console, 'error').mockImplementation(() => {})

    expect(() => zero.applicationSqlDidCommit(true, true)).not.toThrow()
    await expect(Promise.all(pending)).resolves.toEqual([undefined])
    expect(reported).toHaveBeenCalledWith(
      expect.stringContaining('application_sql_commit_notification_failed')
    )
    reported.mockRestore()
  })

  it('retries a feed on a fresh stub after its object resets onto current code', async () => {
    const reset = Object.assign(new Error('schema version mismatch'), {
      durableObjectReset: true,
    })
    const staleStatus = vi.fn(async () => {
      throw reset
    })
    const currentStatus = vi.fn(async () => ({
      schemaVersion: 'schema-v7',
      ready: true,
      running: false,
      attemptCount: 1,
      lastError: null,
    }))
    const fetch = vi.fn(async () => Response.json({ watermark: 1, changes: [] }))
    const stale = { orezApplicationSchemaStatus: staleStatus, fetch }
    const current = { orezApplicationSchemaStatus: currentStatus, fetch }
    const get = vi.fn().mockReturnValueOnce(stale).mockReturnValue(current)
    const env = {
      CF_VERSION: { id: 'v-new', timestamp: '2026-12-15T02:07:00.000Z' },
      ZERO_SQL_DO: { idFromName: (name: string) => ({ toString: () => name }), get },
    }
    const runtime = createOrezDataWorker({ name: 'testapp', schema: descriptor })

    const response = await runtime.fetch(
      new Request('https://data.test/proj-a/changes?watermark=0'),
      env,
      { waitUntil: vi.fn() }
    )

    expect(response.status).toBe(200)
    expect(staleStatus).toHaveBeenCalledWith('schema-v7', '2026-12-15T02:07:00.000Z')
    expect(currentStatus).toHaveBeenCalledWith('schema-v7', '2026-12-15T02:07:00.000Z')
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('returns the concrete Cloudflare class and forwards standard feed routes', async () => {
    const status = vi.fn(async () => ({
      schemaVersion: 'schema-v7',
      ready: true,
      running: false,
      attemptCount: 1,
      lastError: null,
    }))
    const fetch = vi.fn(async () =>
      Response.json({
        watermark: 1,
        changes: [
          {
            watermark: 1,
            tableName: 'widget',
            op: 'INSERT',
            rowData: { widget_id: 'w1', display_title: 'hello', secret: 'no' },
            oldData: null,
          },
        ],
      })
    )
    const stub = {
      fetch,
      orezApplicationSchemaStatus: status,
      orezRunApplicationSchema: vi.fn(),
      orezStartApplicationSchema: vi.fn(),
      orezImportBatch: vi.fn(),
    }
    const env = {
      OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN: 'operator-token',
      ZERO_SQL_DO: {
        idFromName: vi.fn((name: string) => ({ toString: () => `id:${name}` })),
        get: vi.fn(() => stub),
      },
    }
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
    })
    expect(runtime.ZeroSqlDO).toBe(runtime.ZeroDO)

    const response = await runtime.fetch(
      new Request('https://data.test/proj-a/changes?watermark=0'),
      env,
      { waitUntil: vi.fn() }
    )
    expect(response.status).toBe(200)
    expect(await response.json()).toEqual({
      watermark: 1,
      changes: [
        {
          watermark: 1,
          tableName: 'widget',
          op: 'INSERT',
          rowData: { id: 'w1', title: 'hello' },
          oldData: null,
        },
      ],
    })
    expect(env.ZERO_SQL_DO.idFromName).toHaveBeenCalledWith('ns:proj-a')
    expect(status).toHaveBeenCalledWith('schema-v7', undefined)
    expect(fetch.mock.calls[0]?.[0].headers.get('x-orez-do-instance')).toBe('ns:proj-a')

    fetch.mockResolvedValueOnce(Response.json({ bootID: 'boot-1' }))
    const statusResponse = await runtime.fetch(
      new Request('https://data.test/proj-a/_orez/status', {
        headers: { 'x-orez-admin-token': 'operator-token' },
      }),
      env,
      { waitUntil: vi.fn() }
    )
    expect(await statusResponse.json()).toEqual({ bootID: 'boot-1' })
    expect(status).toHaveBeenCalledTimes(1)
    const statusRequest = fetch.mock.calls[1]?.[0]
    expect(new URL(statusRequest.url).pathname).toBe('/_orez/status')
    expect(statusRequest.headers.get('x-orez-admin-token')).toBe('operator-token')
    expect(statusRequest.headers.get('x-orez-do-instance')).toBe('ns:proj-a')
  })

  it('rejects protected status before resolving or instantiating the durable object', async () => {
    const idFromName = vi.fn()
    const get = vi.fn()
    const setup = vi.fn()
    const routes = vi.fn()
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
      setup,
      routes,
    })

    const response = await runtime.fetch(
      new Request('https://data.test/proj-cold/_orez/status'),
      {
        OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN: 'operator-token',
        ZERO_SQL_DO: { idFromName, get },
      },
      { waitUntil: vi.fn() }
    )

    expect(response.status).toBe(403)
    expect(await response.json()).toEqual({
      error: 'forbidden',
      sqlBillingSinceBoot: { rowsWritten: 0 },
    })
    expect(setup).not.toHaveBeenCalled()
    expect(routes).not.toHaveBeenCalled()
    expect(idFromName).not.toHaveBeenCalled()
    expect(get).not.toHaveBeenCalled()
  })

  it('serves the synthetic syncCursor snapshot page from the change-log head', async () => {
    const fetch = vi.fn(async () => Response.json({ watermark: 17, changes: [] }))
    const stub = {
      fetch,
      orezApplicationSchemaStatus: vi.fn(async () => ({
        schemaVersion: 'schema-v7',
        ready: true,
        running: false,
        attemptCount: 1,
        lastError: null,
      })),
      orezRunApplicationSchema: vi.fn(),
      orezStartApplicationSchema: vi.fn(),
      orezImportBatch: vi.fn(),
    }
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: descriptor,
    })
    const response = await runtime.fetch(
      new Request('https://data.test/proj-a/snapshot?table=syncCursor&limit=2000'),
      {
        ZERO_SQL_DO: {
          idFromName: (name: string) => ({ toString: () => name }),
          get: () => stub,
        },
      },
      { waitUntil: vi.fn() }
    )

    expect(await response.json()).toEqual({
      watermark: 17,
      rows: [{ id: 'zero-http', watermark: 17 }],
      nextCursor: null,
    })
    expect(new URL(fetch.mock.calls[0]?.[0].url).pathname).toBe('/changes')
  })

  it('reloads persisted table metadata after a live schema migration', async () => {
    const oldTable = {
      columns: { id: { type: 'string' as const } },
      primaryKey: ['id'] as const,
    }
    const newTable = {
      columns: {
        id: { type: 'string' as const },
        location: { type: 'string' as const },
      },
      primaryKey: ['id'] as const,
    }
    let persistedTable = oldTable
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: {
        ...descriptor,
        version: 'schema-v8',
        migrate: async () => {
          persistedTable = newTable
        },
      },
    })
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.sql = {
      exec(sql: string) {
        if (sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')) {
          return { one: () => undefined, toArray: () => [] }
        }
        if (sql.startsWith('SELECT schema_json FROM _zero_schema_tables')) {
          return {
            one: () => ({ schema_json: JSON.stringify(persistedTable) }),
            toArray: () => [{ schema_json: JSON.stringify(persistedTable) }],
          }
        }
        throw new Error(`unexpected application SQL: ${sql}`)
      },
    }
    zero.tableSchemas = new Map([['widget', oldTable]])
    zero.watermarks = { invalidateCache: () => {} }
    zero.cdc = { reload: () => {} }
    zero.orezStorage = {
      sql: {
        exec: () => ({ toArray: () => [] }),
      },
    }
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezApplicationSchemaReady = () => false
    zero.orezBeginApplicationSchemaReconcile = () => {}
    zero.orezMarkApplicationSchemaReady = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null

    expect(zero.schemaForTable('widget')).toEqual(oldTable)
    await zero.orezRunApplicationSchema('schema-v8', 'singleton', { force: true })
    expect(zero.schemaForTable('widget')).toEqual(newTable)
  })

  it('runs a forced reconcile again after the prior schema run completed', async () => {
    let migrationRuns = 0
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: {
        ...descriptor,
        version: 'schema-v8',
        migrate: async () => {
          migrationRuns++
        },
      },
    })
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezStorage = {
      sql: {
        exec: () => ({ toArray: () => [] }),
      },
    }
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezApplicationSchemaReady = () => false
    zero.orezBeginApplicationSchemaReconcile = () => {}
    zero.orezMarkApplicationSchemaReady = () => {}
    zero.invalidateSchemaCaches = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null

    await zero.orezRunApplicationSchema('schema-v8', 'singleton', { force: true })
    await zero.orezRunApplicationSchema('schema-v8', 'singleton', { force: true })

    expect(migrationRuns).toBe(2)
  })

  it('reloads persisted table metadata after a migration that fails partway', async () => {
    const oldTable = {
      columns: { id: { type: 'string' as const } },
      primaryKey: ['id'] as const,
    }
    const newTable = {
      columns: {
        id: { type: 'string' as const },
        location: { type: 'string' as const },
      },
      primaryKey: ['id'] as const,
    }
    let persistedTable = oldTable
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: {
        ...descriptor,
        version: 'schema-v9',
        migrate: async () => {
          // earlier statements committed through their own sessions before the
          // failing one, exactly like a partial native SQL migration
          persistedTable = newTable
          throw new Error('statement 8 violates a constraint')
        },
      },
    })
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.sql = {
      exec(sql: string) {
        if (sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')) {
          return { one: () => undefined, toArray: () => [] }
        }
        if (sql.startsWith('SELECT schema_json FROM _zero_schema_tables')) {
          return {
            one: () => ({ schema_json: JSON.stringify(persistedTable) }),
            toArray: () => [{ schema_json: JSON.stringify(persistedTable) }],
          }
        }
        throw new Error(`unexpected application SQL: ${sql}`)
      },
    }
    zero.tableSchemas = new Map([['widget', oldTable]])
    zero.watermarks = { invalidateCache: () => {} }
    zero.cdc = { reload: () => {} }
    zero.orezStorage = {
      sql: {
        exec: () => ({ toArray: () => [] }),
      },
    }
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezApplicationSchemaReady = () => false
    zero.orezBeginApplicationSchemaReconcile = () => {}
    zero.orezMarkApplicationSchemaReady = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null

    await expect(
      zero.orezRunApplicationSchema('schema-v9', 'singleton', { force: true })
    ).rejects.toThrow('statement 8')
    expect(zero.schemaForTable('widget')).toEqual(newTable)
  })

  it('keeps the durable object schema version authoritative across rolling deploys', async () => {
    const migrate = vi.fn(async () => undefined)
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: {
        ...descriptor,
        version: 'schema-owned-by-do',
        migrate,
      },
    })
    let readyVersion: string | null = null
    let attempt:
      | { version: string; attempt_count: number; last_error: string | null }
      | undefined
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezStorage = {
      sql: {
        exec(sql: string, ...params: unknown[]) {
          if (sql.startsWith('SELECT version FROM _orez_application_schema ')) {
            return {
              toArray: () => (readyVersion ? [{ version: readyVersion }] : []),
            }
          }
          if (sql.startsWith('SELECT attempt_count, last_error ')) {
            return {
              toArray: () => (attempt && attempt.version === params[0] ? [attempt] : []),
            }
          }
          if (sql.startsWith('INSERT INTO _orez_application_schema_attempt ')) {
            const version = String(params[0])
            attempt = {
              version,
              attempt_count: attempt?.version === version ? attempt.attempt_count + 1 : 1,
              last_error: attempt?.version === version ? attempt.last_error : null,
            }
            return { toArray: () => [] }
          }
          if (sql.startsWith('UPDATE _orez_application_schema_attempt ')) {
            if (attempt?.version === params.at(-1)) {
              attempt.last_error = sql.includes('SET last_error = NULL')
                ? null
                : String(params[0])
            }
            return { toArray: () => [] }
          }
          if (sql.startsWith('DELETE FROM _orez_application_schema ')) {
            readyVersion = null
            return { toArray: () => [] }
          }
          if (sql.startsWith('INSERT INTO _orez_application_schema ')) {
            readyVersion = String(params[0])
            return { toArray: () => [] }
          }
          throw new Error(`unexpected durable SQL: ${sql}`)
        },
      },
    }
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezStateTablesExist = () => true
    zero.invalidateSchemaCaches = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null
    zero.orezReadyVersion = null
    zero.orezWorkerVersion = 'worker-f54'

    expect(zero.orezApplicationSchemaStatus('schema-from-new-caller')).toMatchObject({
      schemaVersion: 'schema-owned-by-do',
      ready: false,
      running: false,
      lastError: expect.stringMatching(/schema version mismatch/),
    })
    expect(
      zero.orezStartApplicationSchema('schema-from-new-caller', 'singleton')
    ).toMatchObject({
      schemaVersion: 'schema-owned-by-do',
      ready: false,
      running: false,
    })
    await expect(
      zero.orezRunApplicationSchema('schema-from-new-caller', 'singleton', {
        force: true,
      })
    ).rejects.toThrow(/schema version mismatch/)
    expect(migrate).not.toHaveBeenCalled()
    expect(readyVersion).toBeNull()

    await zero.orezRunApplicationSchema('schema-owned-by-do', 'singleton', {
      force: true,
    })
    expect(migrate).toHaveBeenCalledOnce()
    expect(migrate).toHaveBeenCalledWith(
      expect.objectContaining({
        internalTables: [
          '_orez_application_schema',
          '_orez_application_schema_previous',
          '_orez_application_schema_attempt',
          '_orez_backup_meta',
          '_orez_restore',
        ],
      })
    )
    expect(zero.orezApplicationSchemaStatus('schema-owned-by-do')).toMatchObject({
      schemaVersion: 'schema-owned-by-do',
      ready: true,
      running: false,
    })
    expect(readyVersion).toBe('schema-owned-by-do')
  })
  it('keeps serving the previous schema version through a rollout when configured', async () => {
    const migrate = vi.fn(async () => undefined)
    const runtime = createOrezDataWorker({
      name: 'testapp',
      migrations: { acceptPreviousVersion: true },
      schema: { ...descriptor, version: 'v2', migrate },
    })
    let readyVersion: string | null = 'v1'
    let previous: string | null = null
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezStorage = {
      sql: {
        exec(sql: string, ...params: unknown[]) {
          const rows = (value: string | null) => ({
            toArray: () => (value ? [{ version: value, name: value }] : []),
          })
          if (sql.startsWith('SELECT version FROM _orez_application_schema ')) {
            return rows(readyVersion)
          }
          if (sql.startsWith('SELECT name FROM sqlite_master')) {
            return rows(previous ? 'table' : null)
          }
          if (sql.startsWith('SELECT version FROM _orez_application_schema_previous')) {
            return rows(previous)
          }
          if (sql.startsWith('CREATE TABLE IF NOT EXISTS')) return { toArray: () => [] }
          if (sql.startsWith('INSERT INTO _orez_application_schema_previous')) {
            if (readyVersion && readyVersion !== params[0]) previous = readyVersion
            return { toArray: () => [] }
          }
          if (sql.startsWith('SELECT attempt_count, last_error ')) {
            return { toArray: () => [] }
          }
          if (sql.startsWith('INSERT INTO _orez_application_schema_attempt ')) {
            return { toArray: () => [] }
          }
          if (sql.startsWith('UPDATE _orez_application_schema_attempt ')) {
            return { toArray: () => [] }
          }
          if (sql.startsWith('DELETE FROM _orez_application_schema ')) {
            readyVersion = null
            return { toArray: () => [] }
          }
          if (sql.startsWith('INSERT INTO _orez_application_schema ')) {
            readyVersion = String(params[0])
            return { toArray: () => [] }
          }
          throw new Error(`unexpected durable SQL: ${sql}`)
        },
      },
    }
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezStateTablesExist = () => true
    zero.invalidateSchemaCaches = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null
    zero.orezReadyVersion = null

    expect(String(zero.orezApplicationSchemaStatus('v1').lastError)).not.toMatch(
      /mismatch/
    )
    expect(zero.orezApplicationSchemaStatus('v0').lastError).toMatch(/mismatch/)

    await zero.orezRunApplicationSchema('v2', 'singleton', { force: true })
    expect(readyVersion).toBe('v2')
    expect(zero.orezApplicationSchemaStatus('v1')).toMatchObject({
      schemaVersion: 'v2',
      ready: true,
    })
    expect(zero.orezApplicationSchemaStatus('v0').lastError).toMatch(/mismatch/)

    // an object on older code than its caller resets so the caller's next stub
    // starts it on that code; an older or unversioned caller is only refused
    zero.orezDeployedAt = Date.parse('2026-12-15T02:00:00.000Z')
    zero.orezReset = vi.fn((reason: string) => {
      throw Object.assign(new Error(reason), { durableObjectReset: true })
    })
    expect(
      zero.orezApplicationSchemaStatus('v3', '2026-12-15T01:00:00.000Z').lastError
    ).toMatch(/mismatch/)
    expect(zero.orezApplicationSchemaStatus('v3').lastError).toMatch(/mismatch/)
    expect(zero.orezApplicationSchemaStatus('v1', '2026-12-15T03:00:00.000Z').ready).toBe(
      true
    )
    expect(zero.orezReset).not.toHaveBeenCalled()
    expect(() =>
      zero.orezApplicationSchemaStatus('v3', '2026-12-15T03:00:00.000Z')
    ).toThrow(/mismatch/)
    await expect(
      zero.orezRunApplicationSchema('v3', 'singleton', {
        callerDeployedAt: '2026-12-15T03:00:00.000Z',
      })
    ).rejects.toMatchObject({ durableObjectReset: true })
    expect(zero.orezReset).toHaveBeenCalledTimes(2)
  })

  it('converges the schema before serving application sql that arrives over rpc', async () => {
    const order: string[] = []
    const runtime = createOrezDataWorker({
      name: 'testapp',
      schema: {
        ...descriptor,
        version: 'schema-v8',
        migrate: async () => {
          order.push('migrate')
        },
      },
    })
    let readyVersion: string | null = null
    const zero = Object.create(runtime.ZeroDO.prototype) as any
    zero.orezStorage = {
      sql: {
        exec(sql: string, ...params: unknown[]) {
          if (sql.startsWith('SELECT version FROM _orez_application_schema ')) {
            return {
              toArray: () => (readyVersion ? [{ version: readyVersion }] : []),
            }
          }
          if (sql.startsWith('DELETE FROM _orez_application_schema ')) {
            readyVersion = null
            return { toArray: () => [] }
          }
          if (sql.startsWith('INSERT INTO _orez_application_schema ')) {
            readyVersion = String(params[0])
            return { toArray: () => [] }
          }
          if (sql.includes('_orez_application_schema_attempt')) {
            return { toArray: () => [] }
          }
          throw new Error(`unexpected durable SQL: ${sql}`)
        },
      },
    }
    zero.orezName = 'ns:proj-unsynced'
    zero.applicationSqlLocalClient = () => ({})
    zero.orezRestoreInProgress = () => false
    zero.orezStateTablesExist = () => true
    zero.invalidateSchemaCaches = () => {}
    zero.orezSchemaRunVersion = null
    zero.orezSchemaRun = null
    zero.orezReadyVersion = null
    zero.orezWorkerVersion = 'worker-1'
    zero.withLocalApplicationSqlSession = async (
      _readOnly: boolean,
      work: (session: { query: () => Promise<unknown[]> }) => unknown
    ) =>
      work({
        query: async () => {
          order.push('query')
          return [{ ok: 1 }]
        },
      })
    zero.openApplicationSqlSession = () => {
      order.push('session')
      return { state: 'open' }
    }

    // a namespace that was never reconciled: the first statement over rpc
    // runs the migration before anything else touches the tables
    await expect(zero.applicationSqlQuery('SELECT 1')).resolves.toEqual([{ ok: 1 }])
    await zero.applicationSqlSession('session-1', {})
    expect(order).toEqual(['migrate', 'query', 'session'])
    expect(readyVersion).toBe('schema-v8')

    // once the marker is read, later statements pay nothing
    zero.orezStorage.sql.exec = () => {
      throw new Error('a converged namespace must not re-read its schema marker')
    }
    await zero.applicationSqlQuery('SELECT 1')
    expect(order.filter((step) => step === 'migrate')).toHaveLength(1)
  })

  it('keeps untouched boot sets ready across deploys that only change another boot set', async () => {
    const versionForInstance =
      (projVersion: string): ((instance: string) => string) =>
      (instance) => {
        if (instance.startsWith('ns:usr-')) return 'boot:usr:u1'
        if (instance.startsWith('ns:proj-')) return projVersion
        return 'global'
      }

    const createMockDo = (
      runtime: ReturnType<typeof createOrezDataWorker>,
      instance: string,
      state: { readyVersion: string | null; previousVersion: string | null }
    ) => {
      const zero = Object.create(runtime.ZeroDO.prototype) as any
      zero.orezName = instance
      zero.orezStorage = {
        sql: {
          exec(sql: string, ...params: unknown[]) {
            if (sql.includes('_orez_application_schema_attempt')) {
              return { toArray: () => [] }
            }
            if (sql.startsWith('CREATE TABLE IF NOT EXISTS')) {
              return { toArray: () => [] }
            }
            if (sql.startsWith('SELECT name FROM sqlite_master')) {
              return {
                toArray: () =>
                  state.previousVersion
                    ? [{ name: '_orez_application_schema_previous' }]
                    : [],
              }
            }
            if (
              sql.startsWith('SELECT version FROM _orez_application_schema_previous ')
            ) {
              return {
                toArray: () =>
                  state.previousVersion ? [{ version: state.previousVersion }] : [],
              }
            }
            if (sql.startsWith('INSERT INTO _orez_application_schema_previous ')) {
              if (sql.includes('VALUES (1, ?)')) {
                state.previousVersion = String(params[0])
              } else if (state.readyVersion && state.readyVersion !== String(params[0])) {
                state.previousVersion = state.readyVersion
              }
              return { toArray: () => [] }
            }
            if (sql.startsWith('SELECT version FROM _orez_application_schema ')) {
              return {
                toArray: () =>
                  state.readyVersion ? [{ version: state.readyVersion }] : [],
              }
            }
            if (sql.startsWith('DELETE FROM _orez_application_schema ')) {
              state.readyVersion = null
              return { toArray: () => [] }
            }
            if (sql.startsWith('INSERT INTO _orez_application_schema ')) {
              state.readyVersion = String(params[0])
              return { toArray: () => [] }
            }
            throw new Error(`unexpected durable SQL: ${sql}`)
          },
        },
      }
      zero.applicationSqlLocalClient = () => ({})
      zero.orezRestoreInProgress = () => false
      zero.orezStateTablesExist = () => true
      zero.invalidateSchemaCaches = () => {}
      zero.orezSchemaRunVersion = null
      zero.orezSchemaRun = null
      zero.orezReadyVersion = null
      zero.orezWorkerVersion = 'worker-1'
      zero.withLocalApplicationSqlSession = async (
        _readOnly: boolean,
        work: (session: { query: () => Promise<unknown[]> }) => unknown
      ) => work({ query: async () => [{ ok: 1 }] })
      return zero
    }

    const usrState = {
      readyVersion: 'global-v0' as string | null,
      previousVersion: null as string | null,
    }
    const usrAlreadyGlobalState = {
      readyVersion: 'global-v1' as string | null,
      previousVersion: null as string | null,
    }
    const projState = {
      readyVersion: 'boot:proj:p1' as string | null,
      previousVersion: null as string | null,
    }
    const migrated: string[] = []

    const runtimeV1 = createOrezDataWorker({
      name: 'testapp',
      migrations: { acceptPreviousVersion: true },
      schema: {
        ...descriptor,
        version: 'global-v1',
        versionForInstance: versionForInstance('boot:proj:p1'),
        migrate: async (opts) => {
          migrated.push(`v1:${opts?.instance}`)
        },
      },
    })

    // First deploy adopting boot-set markers: a DO already at the identical
    // global-v1 promotes its marker in place without re-running migrate().
    const usrAlreadyV1 = createMockDo(runtimeV1, 'ns:usr-99', usrAlreadyGlobalState)
    await expect(usrAlreadyV1.applicationSqlQuery('SELECT 1')).resolves.toEqual([
      { ok: 1 },
    ])
    expect(migrated).toEqual([])
    expect(usrAlreadyGlobalState).toEqual({
      readyVersion: 'boot:usr:u1',
      previousVersion: 'global-v1',
    })

    // A DO still on an older global-v0 reconciles to boot:usr:u1, keeping global-v0 in previous.
    const usrV1 = createMockDo(runtimeV1, 'ns:usr-42', usrState)
    await expect(usrV1.applicationSqlQuery('SELECT 1')).resolves.toEqual([{ ok: 1 }])
    expect(migrated).toEqual(['v1:ns:usr-42'])
    expect(usrState).toEqual({
      readyVersion: 'boot:usr:u1',
      previousVersion: 'global-v0',
    })
    // Rolling-deploy compatibility: pre-boot-set caller (global-v0), boot caller (boot:usr:u1), and global-v1 all accepted.
    expect(usrV1.orezApplicationSchemaStatus('global-v0')).toMatchObject({
      schemaVersion: 'global-v1',
      ready: true,
    })
    expect(usrV1.orezApplicationSchemaStatus('boot:usr:u1')).toMatchObject({
      schemaVersion: 'global-v1',
      ready: true,
    })
    expect(usrV1.orezApplicationSchemaStatus('global-v1')).toMatchObject({
      schemaVersion: 'global-v1',
      ready: true,
    })

    // Second deploy changes only project (boot:proj:p2) and global (global-v2); usr stays boot:usr:u1.
    const runtimeV2 = createOrezDataWorker({
      name: 'testapp',
      migrations: { acceptPreviousVersion: true },
      schema: {
        ...descriptor,
        version: 'global-v2',
        versionForInstance: versionForInstance('boot:proj:p2'),
        migrate: async (opts) => {
          migrated.push(`v2:${opts?.instance}`)
        },
      },
    })

    const usrV2 = createMockDo(runtimeV2, 'ns:usr-42', usrState)
    await expect(usrV2.applicationSqlQuery('SELECT 1')).resolves.toEqual([{ ok: 1 }])
    expect(migrated).toEqual(['v1:ns:usr-42'])
    expect(usrV2.orezApplicationSchemaStatus('boot:usr:u1')).toMatchObject({
      schemaVersion: 'global-v2',
      ready: true,
    })

    // Project DO sees boot:proj:p2 !== boot:proj:p1, migrates once, and keeps boot:proj:p1 accepted.
    const projV2 = createMockDo(runtimeV2, 'ns:proj-7', projState)
    await expect(projV2.applicationSqlQuery('SELECT 1')).resolves.toEqual([{ ok: 1 }])
    expect(migrated).toEqual(['v1:ns:usr-42', 'v2:ns:proj-7'])
    expect(projState).toEqual({
      readyVersion: 'boot:proj:p2',
      previousVersion: 'boot:proj:p1',
    })
    expect(projV2.orezApplicationSchemaStatus('boot:proj:p1')).toMatchObject({
      schemaVersion: 'global-v2',
      ready: true,
    })
  })
})
