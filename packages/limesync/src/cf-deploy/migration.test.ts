import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

import { describe, expect, it, vi } from 'vitest'

import { defineCloudflareConfig } from './config.js'
import { buildMigrationModuleSource } from './migration.js'

function javascriptModuleUrl(source: string): string {
  return `data:text/javascript;base64,${Buffer.from(source).toString('base64')}`
}

async function importJavascriptModule(source: string): Promise<Record<string, any>> {
  const directory = mkdtempSync(join(tmpdir(), 'orez-migration-module-'))
  const file = join(directory, 'migration.mjs')
  writeFileSync(file, source)
  try {
    return await import(/* @vite-ignore */ pathToFileURL(file).href)
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
}

function migrationLedgerRows(
  sql: string,
  params: readonly unknown[],
  ledger: ReadonlySet<string>
): Array<{ baseId: string }> | null {
  if (!sql.startsWith('WITH expected(baseId, lowerId, upperId)')) return null
  const rows: Array<{ baseId: string }> = []
  for (let index = 0; index < params.length; index += 3) {
    const baseId = String(params[index])
    if ([...ledger].some((id) => id === baseId || id.startsWith(`${baseId}:`))) {
      rows.push({ baseId })
    }
  }
  return rows
}

// these statement-focused clients start with an uninitialized namespace.
async function readFreshSchema(
  _compile: unknown,
  run: (tx: { query: () => Promise<unknown[]> }) => Promise<unknown>
) {
  return run({ query: async () => [] })
}

describe('buildMigrationModuleSource', () => {
  it('exports a native descriptor backed by the imported Zero schema', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = {
        tables: {
          widget: {
            name: 'widget',
            columns: {
              id: { type: 'string' },
              generatedAtRuntime: { type: 'number', optional: true },
            },
            primaryKey: ['id'],
          },
        },
        relationships: { widget: {} },
        enableLegacyMutators: true,
      }
    `)
    const schemaModule = await import(/* @vite-ignore */ schemaModuleUrl)
    const configuredPublicTables = [{ table: 'widget', publicTable: 'tenant.widget' }]
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-v7',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [],
        publicTables: configuredPublicTables,
      })
    )

    expect(migrationModule.orezAppSchema).toEqual({
      version: 'schema-v7',
      schema: schemaModule.schema,
      publicTables: configuredPublicTables,
      migrate: migrationModule.runCloudflareMigrations,
    })
    expect(migrationModule.orezAppSchema.schema).toBe(schemaModule.schema)
    expect(migrationModule.orezAppSchema.migrate).toBe(
      migrationModule.runContrastCloudflareMigrations
    )

    const registerTables = vi.fn()
    await expect(
      migrationModule.orezAppSchema.migrate({
        registrationOnly: true,
        client: { registerTables },
      })
    ).resolves.toEqual({ tables: ['tenant.widget'] })
    expect(registerTables).toHaveBeenCalledWith(configuredPublicTables)
  })

  it('passes a rollback-only capture exemption through to table registration', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const configuredPublicTables = [
      { table: 'widget', publicTable: 'public.widget' },
      { table: 'usageLedger', publicTable: 'public.usageLedger', publish: false },
    ]
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-v8',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [],
        publicTables: configuredPublicTables,
      })
    )

    const registerTables = vi.fn()
    await expect(
      migrationModule.orezAppSchema.migrate({
        registrationOnly: true,
        client: { registerTables },
      })
    ).resolves.toEqual({ tables: ['public.widget', 'public.usageLedger'] })
    expect(registerTables).toHaveBeenCalledWith(configuredPublicTables)
  })

  it('boots a selected namespace from its own boot set', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = {
        tables: {
          widget: { name: 'widget', columns: { id: { type: 'string' } }, primaryKey: ['id'] },
          gadget: { name: 'gadget', columns: { id: { type: 'string' } }, primaryKey: ['id'] },
        },
        relationships: {},
      }
    `)
    const selectorModuleUrl = javascriptModuleUrl(`
      export function bootSetForInstance(instance) {
        return instance.startsWith('ns:gadget-') ? 'gadget' : null
      }
    `)
    const fullPublicTables = [
      { table: 'widget', publicTable: 'public.widget' },
      { table: 'gadget', publicTable: 'public.gadget' },
    ]
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-sets',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          {
            id: '0001/migration.sql:0',
            sql: 'CREATE TABLE widget (id text PRIMARY KEY)',
          },
          {
            id: '0001/migration.sql:1',
            sql: 'CREATE TABLE gadget (id text PRIMARY KEY)',
          },
        ],
        publicTables: fullPublicTables,
        bootSets: {
          selectorImportSpecifier: selectorModuleUrl,
          sets: {
            gadget: {
              tables: ['gadget'],
              nativeSqlStatements: [
                {
                  id: '0001/migration.sql:1',
                  sql: 'CREATE TABLE gadget (id text PRIMARY KEY)',
                },
              ],
              publicTables: [{ table: 'gadget', publicTable: 'public.gadget' }],
            },
          },
        },
      })
    )

    function recordingClient() {
      const executed: string[] = []
      const metadata: string[] = []
      const registered: unknown[] = []
      const ledger = new Set<string>()
      const tx = {
        async query(sql: string, params: readonly unknown[] = []) {
          const applied = migrationLedgerRows(sql, params, ledger)
          if (applied) return applied
          if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) return []
          if (sql.startsWith('SELECT name, type, sql FROM sqlite_master')) return []
          if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables'))
            return []
          throw new Error(`unexpected query: ${sql}`)
        },
        async exec(sql: string, params: unknown[] = []) {
          if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
            ledger.add(String(params[0]))
          } else if (sql.startsWith('INSERT OR REPLACE INTO _zero_schema_tables')) {
            metadata.push(String(params[0]))
          } else if (!sql.startsWith('CREATE TABLE IF NOT EXISTS')) {
            executed.push(sql)
          }
        },
        async execMany(
          statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
        ) {
          for (const statement of statements)
            await this.exec(statement.sql, [...(statement.params ?? [])])
          return statements.map(() => ({ changes: 0 }))
        },
        async registerTables(tables: unknown) {
          registered.push(tables)
        },
      }
      const client = {
        readTransaction: readFreshSchema,
        async transaction(_compile: unknown, run: (inner: typeof tx) => Promise<void>) {
          await run(tx)
        },
      }
      return { client, executed, metadata, registered }
    }

    const scoped = recordingClient()
    await expect(
      migrationModule.orezAppSchema.migrate({
        client: scoped.client,
        instance: 'ns:gadget-1',
      })
    ).resolves.toEqual({ tables: ['public.gadget'] })
    expect(scoped.executed).toEqual(['CREATE TABLE gadget (id text PRIMARY KEY)'])
    expect(scoped.metadata).toEqual(['gadget'])
    expect(scoped.registered.at(-1)).toEqual([
      { table: 'gadget', publicTable: 'public.gadget' },
    ])

    const whole = recordingClient()
    await expect(
      migrationModule.orezAppSchema.migrate({
        client: whole.client,
        instance: 'singleton',
      })
    ).resolves.toEqual({ tables: ['public.widget', 'public.gadget'] })
    expect(whole.executed).toEqual([
      'CREATE TABLE widget (id text PRIMARY KEY)',
      'CREATE TABLE gadget (id text PRIMARY KEY)',
    ])
    expect(whole.metadata).toEqual(['widget', 'gadget'])
    // the data worker's feed projection reads the top-level registrations
    expect(migrationModule.orezAppSchema.publicTables).toEqual(fullPublicTables)
  })

  it('exports a coherent no-op descriptor', async () => {
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'noop',
        schemaVersion: 'schema-empty',
      })
    )

    expect(migrationModule.orezAppSchema).toEqual({
      version: 'schema-empty',
      schema: { tables: {}, relationships: {} },
      publicTables: [],
      migrate: migrationModule.runCloudflareMigrations,
    })
    expect(migrationModule.orezAppSchema.migrate).toBe(
      migrationModule.runContrastCloudflareMigrations
    )
    await expect(migrationModule.orezAppSchema.migrate()).resolves.toBeUndefined()
  })

  it('batches fresh schema-only files and commits after a row write so later DDL can snapshot a table', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-backlog',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          { id: '0000_a/migration.sql:0', sql: 'CREATE TABLE a (id text)' },
          { id: '0000_b/migration.sql:0', sql: 'CREATE TABLE b (id text)' },
          {
            id: '0001_rows/migration.sql:0',
            sql: 'UPDATE project SET name = name',
          },
          {
            id: '0002_schema/migration.sql:0',
            sql: 'ALTER TABLE project ADD iconSha text',
          },
        ],
      })
    )
    const ledger = new Set<string>()
    const statementTransactions: number[] = []
    let transaction = 0
    let rowWriteTransaction = -1
    const tx = {
      async query(sql: string, params: readonly unknown[] = []) {
        const applied = migrationLedgerRows(sql, params, ledger)
        if (applied) return applied
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) return []
        if (sql.includes("SELECT name FROM sqlite_master WHERE type = 'table'")) return []
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string, params: unknown[] = []) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        if (sql.startsWith('CREATE TABLE a') || sql.startsWith('CREATE TABLE b')) return
        if (sql === 'UPDATE project SET name = name') {
          rowWriteTransaction = transaction
          statementTransactions.push(transaction)
          return
        }
        if (sql === 'ALTER TABLE project ADD iconSha text') {
          if (rowWriteTransaction === transaction) {
            throw new Error(
              'cannot snapshot project after row undo in the same transaction'
            )
          }
          statementTransactions.push(transaction)
          return
        }
        if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
          ledger.add(String(params[0]))
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements)
          await this.exec(statement.sql, [...(statement.params ?? [])])
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        transaction++
        await run(tx)
      },
    }

    await expect(migrationModule.orezAppSchema.migrate({ client })).resolves.toEqual({
      tables: [],
    })
    expect(statementTransactions).toHaveLength(2)
    expect(statementTransactions[0]).not.toBe(statementTransactions[1])
    expect(transaction).toBe(2)
    expect(ledger.size).toBe(4)
  })

  it('bounds ledger reads and application sessions to the pending migration files', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-cost',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          ...Array.from({ length: 585 }, (_, index) => ({
            id: `0000_history/migration.sql:${index}`,
            sql: '-- historical supersession anchor\n  -- no executable sql',
          })),
          {
            id: '0001_retired/migration.sql:0',
            sql: 'DROP TABLE IF EXISTS retired',
          },
          {
            id: '0002_alpha/migration.sql:0',
            sql: 'CREATE TABLE alpha (id TEXT PRIMARY KEY)',
          },
          {
            id: '0003_beta/migration.sql:0',
            sql: 'CREATE TABLE beta (id TEXT PRIMARY KEY)',
          },
        ],
      })
    )
    const ledger = new Set<string>([
      '0001_retired/migration.sql:0:previous-hash',
      ...Array.from(
        { length: 1_000 },
        (_, index) => `historical-${String(index).padStart(4, '0')}:hash`
      ),
    ])
    const tables = new Set<string>()
    let ledgerQueries = 0
    let ledgerRowsRead = 0
    let sessions = 0
    let postCommitCallbacks = 0
    const tx = {
      async query(sql: string, params: readonly unknown[] = []) {
        const applied = migrationLedgerRows(sql, params, ledger)
        if (applied) {
          ledgerQueries++
          ledgerRowsRead += applied.length
          return applied
        }
        if (sql.includes("FROM sqlite_master WHERE type IN ('table', 'index')")) {
          return [...tables].map((name) => ({ name, type: 'table' }))
        }
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) return []
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string, params: readonly unknown[] = []) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables') ||
          sql === 'DROP TABLE IF EXISTS retired'
        ) {
          return
        }
        const created = /^CREATE TABLE (alpha|beta)/.exec(sql)?.[1]
        if (created) {
          tables.add(created)
          return
        }
        if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
          ledger.add(String(params[0]))
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements)
          await this.exec(statement.sql, [...(statement.params ?? [])])
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        sessions++
        await run(tx)
        postCommitCallbacks++
      },
    }

    await migrationModule.orezAppSchema.migrate({ client })

    // prepare applies the first pending file and each later file re-reads.
    // historical ledger ids and comment-only anchors stay out of both probes.
    expect(ledgerQueries).toBe(2)
    expect(ledgerRowsRead).toBe(3)
    expect(sessions).toBe(2)
    expect(postCommitCallbacks).toBe(2)
    expect(tables).toEqual(new Set(['alpha', 'beta']))
    expect(ledger.size).toBe(1_003)
  })

  it('re-reads the ledger so a concurrent migrate does not insert an applied id', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-concurrent',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          {
            id: '0002_alpha/migration.sql:0',
            sql: 'CREATE TABLE alpha (id TEXT PRIMARY KEY)',
          },
          {
            id: '0003_beta/migration.sql:0',
            sql: 'CREATE TABLE beta (id TEXT PRIMARY KEY)',
          },
        ],
      })
    )
    const ledger = new Set<string>()
    const tables = new Set<string>()
    const executed: string[] = []
    let tail = Promise.resolve()
    const tx = {
      async query(sql: string, params: readonly unknown[] = []) {
        const applied = migrationLedgerRows(sql, params, ledger)
        if (applied) return applied
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) return []
        if (
          sql.includes("FROM sqlite_master WHERE type IN ('table', 'index')") ||
          sql.includes("SELECT name FROM sqlite_master WHERE type = 'table'")
        ) {
          return [...tables].map((name) => ({ name, type: 'table', sql: '' }))
        }
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string, params: unknown[] = []) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        if (
          sql === 'CREATE TABLE alpha (id TEXT PRIMARY KEY)' ||
          sql === 'CREATE TABLE beta (id TEXT PRIMARY KEY)'
        ) {
          executed.push(sql)
          tables.add(sql.includes('alpha') ? 'alpha' : 'beta')
          return
        }
        if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
          const id = String(params[0])
          if (ledger.has(id)) {
            throw new Error(`UNIQUE constraint failed: __contrast_cf_migrations.id ${id}`)
          }
          ledger.add(id)
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements)
          await this.exec(statement.sql, [...(statement.params ?? [])])
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (inner: typeof tx) => Promise<void>) {
        const runTransaction = tail.then(() => run(tx))
        tail = runTransaction.then(
          () => undefined,
          () => undefined
        )
        await runTransaction
      },
    }

    await Promise.all([
      migrationModule.orezAppSchema.migrate({ client }),
      migrationModule.orezAppSchema.migrate({ client }),
    ])

    expect(executed).toEqual([
      'CREATE TABLE alpha (id TEXT PRIMARY KEY)',
      'CREATE TABLE beta (id TEXT PRIMARY KEY)',
    ])
    expect(ledger.size).toBe(2)
  })

  it('accepts equivalent SQLite type affinities and still rejects incompatible types', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-affinity',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [],
        expectedTables: [
          {
            name: 'account',
            columns: [
              {
                name: 'id',
                notNull: true,
                primaryKeyOrder: 1,
                sqlType: 'text',
              },
            ],
          },
        ],
      })
    )
    const columnType = { current: 'varchar(255)' }
    const tx = {
      async query(sql: string) {
        if (sql.startsWith('WITH expected(baseId, lowerId, upperId)')) return []
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) {
          return [
            {
              tableName: 'account',
              columnName: 'id',
              columnType: columnType.current,
              columnNotNull: 1,
              columnPk: 1,
            },
          ]
        }
        if (sql.includes("SELECT name FROM sqlite_master WHERE type = 'table'")) {
          return [{ name: 'account' }]
        }
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements) await this.exec(statement.sql)
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        await run(tx)
      },
    }

    await expect(migrationModule.orezAppSchema.migrate({ client })).resolves.toEqual({
      tables: [],
    })

    columnType.current = 'blob'
    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      'expected text, found blob'
    )
  })

  it('validates a unique index from its live DDL and pragma shape', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-index-predicate',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [],
        expectedTables: [
          {
            name: 'widget',
            columns: [
              {
                name: 'slug',
                notNull: true,
                primaryKeyOrder: 1,
                sqlType: 'text',
              },
              {
                name: 'status',
                notNull: true,
                primaryKeyOrder: 0,
                sqlType: 'text',
              },
            ],
          },
        ],
        expectedIndexes: [
          {
            columns: ['slug'],
            name: 'widget_active_slug_idx',
            predicate: "widget.status <> 'canceled'",
            table: 'widget',
            unique: true,
          },
        ],
      })
    )
    const liveIndexRows = {
      current: [
        {
          columnName: 'slug',
          columnOrder: 0,
          indexName: 'widget_active_slug_idx',
          indexSql: 'CREATE UNIQUE INDEX widget_active_slug_idx ON widget (slug)',
          indexUnique: 1,
          tableName: 'widget',
        },
      ],
    }
    const tx = {
      async query(sql: string) {
        if (sql.startsWith('WITH expected(baseId, lowerId, upperId)')) return []
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) {
          return [
            {
              tableName: 'widget',
              columnName: 'slug',
              columnType: 'text',
              columnNotNull: 1,
              columnPk: 1,
            },
            {
              tableName: 'widget',
              columnName: 'status',
              columnType: 'text',
              columnNotNull: 1,
              columnPk: 0,
            },
          ]
        }
        if (sql.includes('FROM sqlite_master m JOIN pragma_index_list')) {
          return liveIndexRows.current
        }
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements) await this.exec(statement.sql)
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        await run(tx)
      },
    }

    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      `index widget_active_slug_idx expected predicate widget.status <> 'canceled', found (none)`
    )

    liveIndexRows.current = []
    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      'missing unique index widget_active_slug_idx'
    )

    liveIndexRows.current = [
      {
        columnName: 'slug',
        columnOrder: 0,
        indexName: 'widget_active_slug_idx',
        indexSql: `CREATE INDEX widget_active_slug_idx ON widget (slug) WHERE status <> 'canceled'`,
        indexUnique: 0,
        tableName: 'widget',
      },
    ]
    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      'index widget_active_slug_idx expected unique, found non-unique'
    )

    liveIndexRows.current[0]!.indexUnique = 1
    liveIndexRows.current[0]!.tableName = 'otherWidget'
    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      'index widget_active_slug_idx expected table widget, found otherWidget'
    )

    liveIndexRows.current[0]!.tableName = 'widget'
    liveIndexRows.current[0]!.columnName = 'status'
    await expect(migrationModule.orezAppSchema.migrate({ client })).rejects.toThrow(
      'index widget_active_slug_idx expected columns (slug), found (status)'
    )

    liveIndexRows.current[0]!.columnName = 'slug'
    liveIndexRows.current[0]!.indexSql = `CREATE UNIQUE INDEX widget_active_slug_idx ON widget (slug) WHERE "widget"."status" <> 'canceled'`
    await expect(migrationModule.orezAppSchema.migrate({ client })).resolves.toEqual({
      tables: [],
    })
  })

  it('leaves ledgered conditional statements unchanged when their predicate skips', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-conditional',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          {
            id: '0001_conditional/migration.sql:0',
            sql: 'CREATE INDEX IF NOT EXISTS customer_legacy_idx ON customer (legacy)',
            skipIfColumnMissing: { table: 'customer', column: 'legacy' },
          },
        ],
      })
    )
    const ledger = new Set<string>()
    const ledgerWrites: string[] = []
    const tx = {
      async query(sql: string, params: readonly unknown[] = []) {
        const applied = migrationLedgerRows(sql, params, ledger)
        if (applied) return applied
        if (sql.includes("FROM sqlite_master WHERE type IN ('table', 'index')")) {
          return [{ name: 'customer', type: 'table' }]
        }
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) {
          return [
            {
              tableName: 'customer',
              columnName: 'id',
              columnType: 'text',
              columnNotNull: 1,
              columnPk: 1,
            },
          ]
        }
        if (sql.startsWith('PRAGMA table_info("customer")')) {
          return [{ name: 'id' }]
        }
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string, params: unknown[] = []) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
          const id = String(params[0])
          ledger.add(id)
          ledgerWrites.push(`insert:${id}`)
          return
        }
        if (sql.startsWith('DELETE FROM "__contrast_cf_migrations"')) {
          const id = String(params[0])
          ledger.delete(id)
          ledgerWrites.push(`delete:${id}`)
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements)
          await this.exec(statement.sql, [...(statement.params ?? [])])
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        await run(tx)
      },
    }

    await migrationModule.orezAppSchema.migrate({ client })
    expect(ledger.size).toBe(1)
    ledgerWrites.length = 0

    await migrationModule.orezAppSchema.migrate({ client })
    expect(ledgerWrites).toEqual([])
    expect(ledger.size).toBe(1)
  })

  it('runs a guarded migration statement only for the matching column type', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const runWithGuard = async (
      columnType: string,
      migrateIfColumnType: Record<string, unknown>
    ) => {
      const migrationModule = await importJavascriptModule(
        buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
          mode: 'native',
          schemaVersion: 'schema-column-type-guard',
          schemaImportSpecifier: schemaModuleUrl,
          nativeSqlStatements: [
            {
              id: '0001_guard/migration.sql:0',
              sql: 'CREATE TABLE repaired (id TEXT PRIMARY KEY)',
              migrateIfColumnType,
            },
          ],
        })
      )
      const ledger = new Set<string>()
      const executed: string[] = []
      const tx = {
        async query(sql: string, params: readonly unknown[] = []) {
          const applied = migrationLedgerRows(sql, params, ledger)
          if (applied) return applied
          if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) return []
          if (sql.startsWith('SELECT name, type FROM pragma_table_info')) {
            return [{ name: String(migrateIfColumnType.column), type: columnType }]
          }
          if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables'))
            return []
          throw new Error(`unexpected query: ${sql}`)
        },
        async exec(sql: string, params: readonly unknown[] = []) {
          if (
            sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
            sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
          ) {
            return
          }
          if (sql === 'CREATE TABLE repaired (id TEXT PRIMARY KEY)') {
            executed.push(sql)
            return
          }
          if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
            ledger.add(String(params[0]))
            return
          }
          throw new Error(`unexpected exec: ${sql}`)
        },
        async execMany(
          statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
        ) {
          for (const statement of statements)
            await this.exec(statement.sql, [...(statement.params ?? [])])
          return statements.map(() => ({ changes: 0 }))
        },
        async registerTables() {},
      }
      const client = {
        readTransaction: readFreshSchema,
        async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
          await run(tx)
        },
      }

      await migrationModule.orezAppSchema.migrate({ client })
      return { executed, ledger }
    }

    await expect(
      runWithGuard('timestamp', {
        table: 'widget',
        column: 'createdAt',
        declaredType: ' TIMESTAMP ',
      })
    ).resolves.toMatchObject({
      executed: ['CREATE TABLE repaired (id TEXT PRIMARY KEY)'],
    })
    await expect(
      runWithGuard('timestamp', {
        table: 'widget',
        column: 'createdAt',
        affinity: 'integer',
      })
    ).resolves.toMatchObject({ executed: [] })
    await expect(
      runWithGuard('decimal(10, 2)', {
        table: 'widget',
        column: 'createdAt',
        affinity: 'numeric',
      })
    ).resolves.toMatchObject({
      executed: ['CREATE TABLE repaired (id TEXT PRIMARY KEY)'],
    })
  })

  it('does not partially replay a completed staging-table lifecycle', async () => {
    const schemaModuleUrl = javascriptModuleUrl(`
      export const schema = { tables: {}, relationships: {} }
    `)
    const migrationModule = await importJavascriptModule(
      buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
        mode: 'native',
        schemaVersion: 'schema-staging',
        schemaImportSpecifier: schemaModuleUrl,
        nativeSqlStatements: [
          {
            id: '0001_staging/migration.sql:0',
            sql: 'CREATE TABLE IF NOT EXISTS "__accountCandidates" ("accountId" text)',
          },
          {
            id: '0001_staging/migration.sql:1',
            sql: 'INSERT OR IGNORE INTO "__accountCandidates" VALUES ("account-1")',
          },
          {
            id: '0001_staging/migration.sql:2',
            sql: 'CREATE TABLE IF NOT EXISTS "__accountGuard" ("ok" integer)',
          },
          {
            id: '0001_staging/migration.sql:3',
            sql: 'INSERT INTO "__accountGuard" SELECT 1 FROM "__accountCandidates"',
          },
          {
            id: '0001_staging/migration.sql:4',
            sql: 'DROP TABLE "__accountGuard"',
          },
          {
            id: '0001_staging/migration.sql:5',
            sql: 'DROP TABLE "__accountCandidates"',
          },
        ],
      })
    )
    const tables = new Set<string>()
    const tableRows = new Map<string, number>()
    const ledger = new Set<string>()
    const writes: string[] = []
    const tx = {
      async query(sql: string, params: readonly unknown[] = []) {
        const applied = migrationLedgerRows(sql, params, ledger)
        if (applied) return applied
        if (sql.includes("FROM sqlite_master WHERE type IN ('table', 'index')")) {
          return [...tables].map((name) => ({ name, type: 'table' }))
        }
        if (sql.includes('FROM sqlite_master m JOIN pragma_table_info')) {
          return [...tables].map((tableName) => ({
            tableName,
            columnName: 'id',
            columnType: 'text',
            columnNotNull: 0,
            columnPk: 0,
          }))
        }
        if (sql.startsWith('SELECT name, schema_json FROM _zero_schema_tables')) return []
        throw new Error(`unexpected query: ${sql}`)
      },
      async exec(sql: string, params: unknown[] = []) {
        if (
          sql.startsWith('CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations"') ||
          sql.startsWith('CREATE TABLE IF NOT EXISTS _zero_schema_tables')
        ) {
          return
        }
        if (sql.startsWith('INSERT INTO "__contrast_cf_migrations"')) {
          const id = String(params[0])
          ledger.add(id)
          writes.push(`ledger-insert:${id}`)
          return
        }
        if (sql.startsWith('DELETE FROM "__contrast_cf_migrations"')) {
          const id = String(params[0])
          ledger.delete(id)
          writes.push(`ledger-delete:${id}`)
          return
        }
        if (sql.startsWith('CREATE TABLE IF NOT EXISTS "__accountCandidates"')) {
          tables.add('__accountCandidates')
          tableRows.set('__accountCandidates', 0)
          writes.push('create:candidates')
          return
        }
        if (sql.startsWith('INSERT OR IGNORE INTO "__accountCandidates"')) {
          tableRows.set('__accountCandidates', 1)
          writes.push('insert:candidates')
          return
        }
        if (sql.startsWith('CREATE TABLE IF NOT EXISTS "__accountGuard"')) {
          tables.add('__accountGuard')
          writes.push('create:guard')
          return
        }
        if (sql.startsWith('INSERT INTO "__accountGuard"')) {
          if (tableRows.get('__accountCandidates') !== 1) {
            throw new Error('ownership guard failed: candidates were not populated')
          }
          writes.push('insert:guard')
          return
        }
        const dropped = /^DROP TABLE "([^"]+)"/.exec(sql)?.[1]
        if (dropped) {
          tables.delete(dropped)
          tableRows.delete(dropped)
          writes.push(`drop:${dropped}`)
          return
        }
        throw new Error(`unexpected exec: ${sql}`)
      },
      async execMany(
        statements: ReadonlyArray<{ sql: string; params?: readonly unknown[] }>
      ) {
        for (const statement of statements)
          await this.exec(statement.sql, [...(statement.params ?? [])])
        return statements.map(() => ({ changes: 0 }))
      },
      async registerTables() {},
    }
    const client = {
      readTransaction: readFreshSchema,
      async transaction(_compile: unknown, run: (tx: typeof tx) => Promise<void>) {
        await run(tx)
      },
    }

    await migrationModule.orezAppSchema.migrate({ client })
    expect(tables.size).toBe(0)
    expect(ledger.size).toBe(6)
    writes.length = 0

    await expect(migrationModule.orezAppSchema.migrate({ client })).resolves.toEqual({
      tables: [],
    })
    expect(writes).toEqual([])
    expect(tables.size).toBe(0)
    expect(ledger.size).toBe(6)
  })

  it('scopes versionForInstance to each boot set so unrelated migrations do not invalidate other classes', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'orez-boot-version-'))
    try {
      const schemaV1Path = join(dir, 'schema-v1.mjs')
      const schemaV2Path = join(dir, 'schema-v2.mjs')
      const selectorPath = join(dir, 'selector.mjs')
      writeFileSync(
        schemaV1Path,
        `export const schema = {
        tables: {
          widget: { name: 'widget', primaryKey: ['id'], columns: { id: { type: 'string' } } },
          gadget: { name: 'gadget', primaryKey: ['id'], columns: { id: { type: 'string' } } },
        },
        relationships: {},
      }\n`
      )
      writeFileSync(
        schemaV2Path,
        `export const schema = {
        tables: {
          widget: { name: 'widget', primaryKey: ['id'], columns: { id: { type: 'string' } } },
          gadget: { name: 'gadget', primaryKey: ['id'], columns: { id: { type: 'string' }, tag: { type: 'string', optional: true } } },
        },
        relationships: {
          gadget: { owner: [{ sourceField: ['id'], destField: ['id'], destSchema: 'widget' }] },
        },
      }\n`
      )
      writeFileSync(
        selectorPath,
        `export function bootSetForInstance(instance) {
        if (instance.startsWith('ns:widget-')) return 'widget'
        if (instance.startsWith('ns:gadget-')) return 'gadget'
        return null
      }\n`
      )

      const buildMod = (
        schemaSpec: string,
        schemaVersion: string,
        gadgetSql: string[],
        runtimeRevision?: number
      ) =>
        importJavascriptModule(
          buildMigrationModuleSource(defineCloudflareConfig('contrast'), {
            mode: 'native',
            schemaVersion,
            schemaImportSpecifier: schemaSpec,
            nativeSqlStatements: [
              { id: '0001:0', sql: 'CREATE TABLE widget (id text PRIMARY KEY)' },
              ...gadgetSql.map((sql, i) => ({ id: `0002:${i}`, sql })),
            ],
            publicTables: [
              { table: 'widget', publicTable: 'public.widget' },
              { table: 'gadget', publicTable: 'public.gadget' },
            ],
            bootSets: {
              selectorImportSpecifier: selectorPath,
              runtimeRevision,
              sets: {
                widget: {
                  tables: ['widget'],
                  nativeSqlStatements: [
                    { id: '0001:0', sql: 'CREATE TABLE widget (id text PRIMARY KEY)' },
                  ],
                  publicTables: [{ table: 'widget', publicTable: 'public.widget' }],
                },
                gadget: {
                  tables: ['gadget'],
                  nativeSqlStatements: gadgetSql.map((sql, i) => ({
                    id: `0002:${i}`,
                    sql,
                  })),
                  publicTables: [{ table: 'gadget', publicTable: 'public.gadget' }],
                },
              },
            },
          })
        )

      const modV1 = await buildMod(
        schemaV1Path,
        'global-v1',
        ['CREATE TABLE gadget (id text PRIMARY KEY)'],
        1
      )
      const modV2 = await buildMod(
        schemaV1Path,
        'global-v2',
        [
          'CREATE TABLE gadget (id text PRIMARY KEY)',
          'CREATE INDEX gadget_id_idx ON gadget (id)',
        ],
        1
      )
      const modV3 = await buildMod(
        schemaV2Path,
        'global-v3',
        [
          'CREATE TABLE gadget (id text PRIMARY KEY)',
          'CREATE INDEX gadget_id_idx ON gadget (id)',
        ],
        1
      )
      const modRev2 = await buildMod(
        schemaV2Path,
        'global-v4',
        [
          'CREATE TABLE gadget (id text PRIMARY KEY)',
          'CREATE INDEX gadget_id_idx ON gadget (id)',
        ],
        2
      )

      const w1 = modV1.orezAppSchema.versionForInstance('ns:widget-1')
      const w2 = modV2.orezAppSchema.versionForInstance('ns:widget-1')
      const w3 = modV3.orezAppSchema.versionForInstance('ns:widget-1')
      const wRev2 = modRev2.orezAppSchema.versionForInstance('ns:widget-1')
      const g1 = modV1.orezAppSchema.versionForInstance('ns:gadget-1')
      const g2 = modV2.orezAppSchema.versionForInstance('ns:gadget-1')
      const g3 = modV3.orezAppSchema.versionForInstance('ns:gadget-1')
      const gRev2 = modRev2.orezAppSchema.versionForInstance('ns:gadget-1')

      expect(w1).toMatch(/^boot:widget:[0-9a-f]{16}:[0-9a-f]{16}$/)
      expect(w2).toBe(w1)
      // relationship and gadget table changes do not invalidate widget
      expect(w3).toBe(w1)
      expect(g1).toMatch(/^boot:gadget:[0-9a-f]{16}:[0-9a-f]{16}$/)
      expect(g2).not.toBe(g1)
      expect(g3).not.toBe(g2)
      // bumping runtimeRevision invalidates every boot set
      expect(wRev2).not.toBe(w3)
      expect(gRev2).not.toBe(g3)
      expect(modV1.orezAppSchema.versionForInstance('singleton')).toBe('global-v1')
      expect(modV2.orezAppSchema.versionForInstance('singleton')).toBe('global-v2')
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
