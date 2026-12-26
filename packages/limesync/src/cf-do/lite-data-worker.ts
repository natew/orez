import { AsyncLocalStorage } from 'node:async_hooks'

import { stripPublicPrefix } from '../do-sql-tracking.js'
import { OrezRoomDO, routeRoom, type RoomNamespace } from '../room/cloudflare.js'
import { createApplicationSqlClient } from './application-sql.js'
import {
  createNamespaceBackupManager,
  type NamespaceBackupBucket,
  type NamespaceBackupManager,
  type NamespaceBackupOptions,
  type NamespaceBackupStatement,
  type NamespaceBackupSnapshot,
  type NamespaceBackupSnapshotOptions,
} from './namespace-backup.js'
import {
  ZeroDO as OrezZeroDO,
  type ChangeLogRetentionOptions,
  type PruneChangesResult,
} from './worker.js'

import type { NamespaceRoutingOptions } from '../worker/cf-do-shim.js'
import type { Schema } from '../zero/zero.js'
import type {
  ApplicationSqlClient,
  ApplicationSqlClientOptions,
  ApplicationSqlDurableObjectNamespace,
  ApplicationSqlRpc,
} from './application-sql.js'

type MaybePromise<Value> = Value | Promise<Value>
type JsonRecord = Record<string, unknown>

export interface OrezSchemaMigrationOptions {
  client?: ApplicationSqlClient
  force?: boolean
  internalTables?: readonly string[]
  instance?: string
  registrationOnly?: boolean
  schemaOnly?: boolean
}

/**
 * The deploy-generated module is the sole schema authority for the Lite
 * worker. In particular, feed projections come from `schema`; applications do
 * not maintain a second list of Rust-visible columns.
 */
export interface OrezAppSchemaDescriptor<S extends Schema = Schema> {
  version: string
  /** optional narrower schema version scoped to one namespace boot set. */
  versionForInstance?: (instance: string) => string
  schema: S
  publicTables: readonly {
    /** Physical SQLite table registered with the Orez DO. */
    table: string
    /** Published name recorded in the Orez change feed. */
    publicTable: string
    /** false registers rollback-only capture; the table emits no feed rows. */
    publish?: boolean
  }[]
  migrate(options?: OrezSchemaMigrationOptions): Promise<unknown>
}

export interface OrezDurableObjectId {
  toString(): string
}

export interface OrezDataWorkerStub extends ApplicationSqlRpc {
  backupSnapshot(
    options: NamespaceBackupSnapshotOptions
  ): Promise<NamespaceBackupSnapshot>
  backupSnapshotDrop(id: string): Promise<void>
  fetch(request: Request): Promise<Response>
  orezApplicationPush(input: unknown): Promise<OrezApplicationPushResponse>
  orezApplicationSchemaStatus(
    version: string,
    callerDeployedAt?: string
  ): Promise<OrezSchemaStatus>
  orezRunApplicationSchema(
    version: string,
    instance: string,
    options?: OrezSchemaRunOptions
  ): Promise<unknown>
  orezStartApplicationSchema(version: string, instance: string): Promise<OrezSchemaStatus>
  orezImportBatch(statements: readonly NamespaceBackupStatement[]): Promise<void>
  orezBeginRestore(): Promise<void>
  pruneChanges(options?: ChangeLogRetentionOptions): Promise<PruneChangesResult>
}

export interface OrezDataWorkerNamespace extends ApplicationSqlDurableObjectNamespace {
  idFromName(name: string): OrezDurableObjectId
  get(id: unknown): OrezDataWorkerStub
}

export interface OrezSchemaRunOptions {
  force?: boolean
  /** The calling worker's `CF_VERSION.timestamp`. */
  callerDeployedAt?: string
}

export interface OrezDataWorkerEnv {
  CF_VERSION?: { id?: string; timestamp?: string }
  ZERO_SQL_DO: OrezDataWorkerNamespace
  // bound to `OrezRoomDO` to serve game rooms at /__orez/room/<name>.
  OREZ_ROOM_DO?: RoomNamespace
  // what the app signs room tickets with (limesync/room/ticket).
  OREZ_ROOM_SECRET?: string
  OREZ_DO_WRITE_BUDGET_ROWS?: string
  OREZ_DO_WRITE_BUDGET_WINDOW_MS?: string
  OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN?: string
  OREZ_DO_WRITE_BUDGET_DISABLED?: string
  OREZ_SQL_TELEMETRY_SAMPLE_RATE?: string
  OREZ_CHANGE_LOG_KEEP_ROWS?: string
  OREZ_CHANGE_LOG_OLDER_THAN_MS?: string
  [binding: string]: unknown
}

export interface OrezExecutionContext {
  waitUntil(promise: Promise<unknown>): void
}

export interface OrezScheduledEvent {
  cron?: string
  scheduledTime?: number
}

export interface OrezErrorContext<Env extends OrezDataWorkerEnv> {
  env: Env
  executionContext: OrezExecutionContext
  route: string
  request?: Request
  event?: OrezScheduledEvent
}

export interface OrezRequestContext<Env extends OrezDataWorkerEnv> {
  env: Env
  executionContext: OrezExecutionContext
  instance: string
  request: Request
  url: URL
  applicationSql(): ApplicationSqlClient
  executeApplicationPush(input: unknown, namespace?: string): Promise<Response>
  ensureSchema(options?: { force?: boolean }): Promise<unknown>
}

export interface OrezApplicationPushContext<Env extends OrezDataWorkerEnv> {
  env: Env
  executionContext: OrezExecutionContext
  instance: string
  input: unknown
  applicationSql(
    namespace?: string,
    options?: Pick<ApplicationSqlClientOptions, 'priority'>
  ): ApplicationSqlClient
}

export interface OrezApplicationPushResponse {
  body: ArrayBuffer
  headers: [string, string][]
  status: number
  statusText: string
}

export interface OrezApplicationSqlCommitContext<Env extends OrezDataWorkerEnv> {
  env: Env
  executionContext: OrezExecutionContext
  instance: string
}

export interface OrezBackupConfig<Env extends OrezDataWorkerEnv> extends Partial<
  Pick<
    NamespaceBackupOptions<Env>,
    | 'acceptedFormats'
    | 'chunkTargetBytes'
    | 'controlPlaneNamespace'
    | 'excludedTables'
    | 'keep'
    | 'keepControlPlane'
    | 'maxInflightParts'
    | 'partBytes'
    | 'prefix'
    | 'runBudgetMs'
    | 'scanChunkBytes'
  >
> {
  bucket(env: Env): NamespaceBackupBucket
  /**
   * Return application namespace names from the control-plane database.
   * Orez supplies the SQL client and canonicalizes/deduplicates the result.
   */
  inventory(sql: ApplicationSqlClient, env: Env): MaybePromise<readonly string[]>
  authorize(
    request: Request,
    env: Env,
    action: 'export' | 'restore'
  ): MaybePromise<boolean>
  format?: string
}

export interface OrezDataWorkerOptions<
  Env extends OrezDataWorkerEnv,
  S extends Schema = Schema,
> {
  /** Lowercase app identifier used only for generated runtime globals/logs. */
  name: string
  /** Deploy-generated application schema descriptor. */
  schema: OrezAppSchemaDescriptor<S>
  /**
   * Prefix for durable control tables. Existing deployments can retain their
   * live names (for example `_soot`); new deployments default to `_orez`.
   */
  tablePrefix?: `_${string}`
  namespace?: NamespaceRoutingOptions
  backup?: OrezBackupConfig<Env>
  migrations?: {
    /** Consecutive failures for a schema version before automatic retries stop. */
    suspendAfterFailures?: number
    /**
     * Keep serving callers built for the version this object held before the
     * current one. Only valid while every migration is additive, so a worker
     * still on the previous version keeps syncing until its rollout converges.
     */
    acceptPreviousVersion?: boolean
  }
  /** Per-object rolling row-write policy. Environment variables remain supported. */
  writeBudget?: {
    rows?: number
    windowMs?: number
  }
  /** Optional prefix retention policy for `_zero_changes` (off by default). */
  changeLogRetention?: ChangeLogRetentionOptions
  /**
   * Notify an application-owned consumer after a transaction durably commits
   * published CDC rows. Invocation and failure handling run through the
   * Durable Object execution context, outside the application write result.
   */
  applicationSqlDidCommit?(
    context: OrezApplicationSqlCommitContext<Env>
  ): MaybePromise<void>
  /**
   * Run an application push inside the namespace's SQLite Durable Object.
   * The supplied SQL client is local for that object and uses ordinary RPC for
   * any explicitly selected cross-namespace database.
   */
  applicationPush?(context: OrezApplicationPushContext<Env>): MaybePromise<Response>
  setup?(context: OrezRequestContext<Env>): MaybePromise<void>
  routes?(context: OrezRequestContext<Env>): MaybePromise<Response | null | undefined>
  onError?(error: unknown, context: OrezErrorContext<Env>): MaybePromise<void>
  /**
   * Exact cron handlers owned by the application. An unclaimed cron runs the
   * Orez backup sweep when backups are configured.
   */
  scheduled?: Readonly<
    Record<
      string,
      (
        event: OrezScheduledEvent,
        env: Env,
        ctx: OrezExecutionContext
      ) => MaybePromise<void>
    >
  >
}

export interface OrezSchemaStatus {
  schemaVersion: string
  ready: boolean
  running: boolean
  restoring: boolean
  attemptCount: number
  lastError: string | null
}

export interface OrezResolvedDataRequest {
  instance: string
  pathname: string
  url: URL
}

export type OrezDataWorkerDurableObject = OrezZeroDO & {
  orezApplicationPush(input: unknown): Promise<OrezApplicationPushResponse>
  orezApplicationSchemaStatus(
    version: string,
    callerDeployedAt?: string
  ): OrezSchemaStatus
  orezRunApplicationSchema(
    version: string,
    instance: string,
    options?: OrezSchemaRunOptions
  ): Promise<unknown>
  orezStartApplicationSchema(version: string, instance: string): OrezSchemaStatus
  orezImportBatch(statements: readonly NamespaceBackupStatement[]): Promise<void>
  orezBeginRestore(): Promise<void>
}

export interface OrezDataWorkerResult<Env extends OrezDataWorkerEnv> {
  ZeroSqlDO: new (ctx: any, env: Env) => OrezDataWorkerDurableObject
  OrezRoomDO: typeof OrezRoomDO
  ZeroDO: new (ctx: any, env: Env) => OrezDataWorkerDurableObject
  fetch(request: Request, env: Env, ctx: OrezExecutionContext): Promise<Response>
  scheduled(event: OrezScheduledEvent, env: Env, ctx: OrezExecutionContext): Promise<void>
  applicationSqlClient(
    env: Env,
    namespace?: string,
    signal?: AbortSignal
  ): ApplicationSqlClient
  ensureNamespaceSchema(
    env: Env,
    namespace?: string,
    options?: { force?: boolean }
  ): Promise<unknown>
  backupManager: NamespaceBackupManager<Env> | null
}

const STANDARD_DATA_PATHS = [
  '/_orez/backup/restore',
  '/_orez/backup/export',
  '/_orez/status',
  '/_orez/write-budget/trip',
  '/_orez/write-budget/reopen',
  '/_orez/write-budget',
  '/_orez/changes/prune',
  '/_orez/schema-status',
  '/_orez/schema/migrate',
  '/snapshot',
  '/changes',
] as const

function isRecord(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function validScopedNamespace(value: string, options: NamespaceRoutingOptions): boolean {
  const scopes = options.scopes ?? ['proj', 'test']
  return scopes.some((scope) => {
    if (!scope || value.slice(0, scope.length + 1) !== `${scope}-`) return false
    const id = value.slice(scope.length + 1)
    return id.length >= 1 && id.length <= 64 && /^[A-Za-z0-9_-]+$/.test(id)
  })
}

/**
 * Accept a user-facing namespace or an already-canonical DO instance name.
 * Every factory surface uses this function, so headers, path mounts, backups,
 * SQL clients, and migration RPCs cannot disagree about object identity.
 */
export function canonicalOrezNamespace(
  namespace: string | null | undefined,
  options: NamespaceRoutingOptions = {}
): string | null {
  const value = String(namespace ?? '')
  if (
    value === '' ||
    value === 'singleton' ||
    (options.controlPlaneNamespaces ?? []).includes(value)
  ) {
    return 'singleton'
  }
  const raw = value.startsWith('ns:') ? value.slice(3) : value
  return validScopedNamespace(raw, options) ? `ns:${raw}` : null
}

function pathMountedRoute(
  pathname: string,
  options: NamespaceRoutingOptions
): { instance: string; pathname: string } | null {
  for (const route of STANDARD_DATA_PATHS) {
    if (!pathname.endsWith(route) || pathname === route) continue
    const prefix = pathname.slice(0, -route.length)
    if (!prefix.startsWith('/') || prefix.indexOf('/', 1) !== -1) continue
    let namespace: string
    try {
      namespace = decodeURIComponent(prefix.slice(1))
    } catch {
      return null
    }
    const instance = canonicalOrezNamespace(namespace, options)
    if (instance) return { instance, pathname: route }
  }
  return null
}

/**
 * Resolve both standard root mounts (`/changes?ns=proj-a`) and Rust binding
 * mounts (`/proj-a/changes`) to one canonical namespace and one route.
 */
export function resolveOrezDataRequest(
  request: Request,
  options: NamespaceRoutingOptions = {}
): OrezResolvedDataRequest | null {
  const url = new URL(request.url)
  const mounted = pathMountedRoute(url.pathname, options)
  if (mounted) {
    url.pathname = mounted.pathname
    return { ...mounted, url }
  }
  const namespace =
    request.headers.get(options.nsHeader ?? 'x-orez-ns') ||
    url.searchParams.get('ns') ||
    ''
  const instance = canonicalOrezNamespace(namespace, options)
  return instance ? { instance, pathname: url.pathname, url } : null
}

type ProjectedTable = {
  name: string
  columns: ReadonlyMap<string, string>
  optionalColumns: ReadonlySet<string>
}

function schemaFeedTables(
  descriptor: OrezAppSchemaDescriptor
): ReadonlyMap<string, ProjectedTable> {
  const result = new Map<string, ProjectedTable>()
  const schemaTables = Object.entries(descriptor.schema.tables)
  for (const published of descriptor.publicTables) {
    // a rollback-only registration never emits changefeed rows, so it needs no
    // projection and may name a table outside the zero schema
    if (published.publish === false) continue
    const publicName = stripPublicPrefix(published.publicTable)
    const matched = schemaTables.find(([logicalName, table]) => {
      const physicalName = table.serverName ?? table.name
      return (
        physicalName === published.table ||
        table.name === publicName ||
        logicalName === publicName
      )
    })
    if (!matched) {
      throw new TypeError(
        `public table ${JSON.stringify(published.publicTable)} (${JSON.stringify(
          published.table
        )}) is absent from the Zero schema`
      )
    }
    const [logicalName, table] = matched
    const columns = new Map<string, string>()
    const optionalColumns = new Set<string>()
    for (const [columnName, column] of Object.entries(table.columns)) {
      columns.set(column.serverName ?? columnName, columnName)
      columns.set(columnName, columnName)
      if (column.optional === true) optionalColumns.add(columnName)
    }
    const projection = { name: logicalName, columns, optionalColumns }
    for (const alias of [
      published.table,
      published.publicTable,
      publicName,
      table.name,
      table.serverName,
      logicalName,
    ]) {
      if (alias) result.set(stripPublicPrefix(alias), projection)
    }
  }
  return result
}

function projectedRow(table: ProjectedTable, row: unknown): unknown {
  if (!isRecord(row)) return row
  const projected: JsonRecord = Object.create(null)
  for (const [source, target] of table.columns) {
    if (Object.hasOwn(row, source) && !(target in projected))
      projected[target] = row[source]
  }
  for (const column of table.optionalColumns) {
    if (!(column in projected)) projected[column] = null
  }
  return projected
}

/**
 * Declare which of each table's columns are optional in this worker's schema.
 * A sync host one schema version behind stores the rest of the row and leaves
 * these out, so an additive column can deploy here before the host models it.
 * Only tables that have optional columns are named.
 */
function declareOptionalColumns(
  projected: JsonRecord,
  tables: Iterable<ProjectedTable>
): void {
  const declared: Record<string, string[]> = Object.create(null)
  for (const table of tables) {
    if (table.optionalColumns.size > 0) declared[table.name] = [...table.optionalColumns]
  }
  if (Object.keys(declared).length > 0) projected.optionalColumns = declared
}

function isInternalCursorTable(tableName: string): boolean {
  const name = stripPublicPrefix(tableName)
  return (
    name === '_zsync_clients' || /^[A-Za-z0-9_]+_0\.(?:clients|mutations)$/.test(name)
  )
}

/**
 * Convert the authoritative SQLite response into the actual public Zero
 * schema. Unknown/unpublished tables and columns are removed. Internal
 * mutation-cursor sources are projected to `syncCursor` before table lookup,
 * so applications never add them to their schema or a column allow-list.
 */
export function projectOrezFeedBody(
  descriptor: OrezAppSchemaDescriptor,
  value: unknown,
  snapshotTable?: string | null
): unknown {
  return projectFeedBody(schemaFeedTables(descriptor), value, snapshotTable)
}

function projectFeedBody(
  feedTables: ReadonlyMap<string, ProjectedTable>,
  value: unknown,
  snapshotTable?: string | null
): unknown {
  if (!isRecord(value)) return value
  if (feedTables.size === 0) {
    throw new Error('Orez data feeds require at least one published Zero table')
  }
  const projected: JsonRecord = { ...value }

  if (snapshotTable && Array.isArray(value.rows)) {
    if (snapshotTable === 'syncCursor') {
      projected.rows = [{ id: 'zero-http', watermark: Number(value.watermark ?? 0) }]
    } else {
      const table = feedTables.get(stripPublicPrefix(snapshotTable))
      if (!table) {
        // a table the app keeps out of its publication contributes exactly zero
        // rows to a snapshot, so answer with a finished empty page. failing the
        // request instead strands the generation mid-paging, and a generation
        // stuck in `paging` blocks live ingest for the whole namespace: one
        // excluded table would freeze every table beside it.
        projected.rows = []
        projected.nextCursor = null
        projected.unpublishedTables = [stripPublicPrefix(snapshotTable)]
      } else {
        projected.rows = value.rows.map((row) => projectedRow(table, row))
        declareOptionalColumns(projected, [table])
      }
    }
  }

  if (isRecord(value.tables)) {
    const tables: Record<string, unknown> = Object.create(null)
    const included = new Set<ProjectedTable>()
    for (const [rawName, rows] of Object.entries(value.tables)) {
      const table = feedTables.get(stripPublicPrefix(rawName))
      if (!table) continue
      included.add(table)
      tables[table.name] = Array.isArray(rows)
        ? rows.map((row) => projectedRow(table, row))
        : rows
    }
    tables.syncCursor = [{ id: 'zero-http', watermark: Number(value.watermark ?? 0) }]
    projected.tables = tables
    declareOptionalColumns(projected, included)
  }

  if (Array.isArray(value.changes)) {
    const changes: unknown[] = []
    // a replica cannot tell "this table is deliberately not in my subset" from
    // "publication for a table I do sync was misconfigured": both look like a
    // page that applied nothing while the cursor still advanced on the trailing
    // syncCursor marker. name the dropped tables so the replica can compare
    // them against its own schema and refuse to diverge in silence.
    const unpublishedTables = new Set<string>()
    const included = new Set<ProjectedTable>()
    let trailingUnpublishedChange: JsonRecord | undefined
    for (const rawChange of value.changes) {
      if (!isRecord(rawChange)) continue
      const rawName = stripPublicPrefix(String(rawChange.tableName ?? ''))
      if (isInternalCursorTable(rawName)) {
        changes.push({
          ...rawChange,
          watermark: rawChange.watermark,
          tableName: 'syncCursor',
          op: 'INSERT',
          rowData: { id: 'zero-http', watermark: rawChange.watermark },
          oldData: null,
        })
        trailingUnpublishedChange = undefined
        continue
      }
      const table = feedTables.get(rawName)
      if (!table) {
        if (rawName) unpublishedTables.add(rawName)
        trailingUnpublishedChange = rawChange
        continue
      }
      included.add(table)
      changes.push({
        ...rawChange,
        tableName: table.name,
        rowData: projectedRow(table, rawChange.rowData),
        oldData: projectedRow(table, rawChange.oldData),
      })
      trailingUnpublishedChange = undefined
    }
    declareOptionalColumns(projected, included)
    // The upstream watermark is the feed head, not the last row in this page.
    // If the page ends with private rows, filtering them all would leave the
    // replica at its old cursor and make it replay the same page forever.
    if (trailingUnpublishedChange !== undefined) {
      changes.push({
        ...trailingUnpublishedChange,
        watermark: trailingUnpublishedChange.watermark,
        tableName: 'syncCursor',
        op: 'INSERT',
        rowData: { id: 'zero-http', watermark: trailingUnpublishedChange.watermark },
        oldData: null,
      })
    }
    projected.changes = changes
    // only carried when something was actually dropped: a replica reads an
    // empty list and an absent one identically, and every page pays for the key.
    if (unpublishedTables.size > 0) {
      projected.unpublishedTables = [...unpublishedTables].sort()
    }
  }

  return projected
}

function requireAppName(name: string): void {
  if (!/^[a-z][a-z0-9]*$/.test(name)) {
    throw new TypeError(
      `Orez data worker name must be a lowercase identifier, got ${JSON.stringify(name)}`
    )
  }
}

/**
 * Build the complete application-data Worker and the concrete SQLite Durable
 * Object class Cloudflare requires. Consumers export the returned class; they
 * never subclass Orez internals.
 */
export function createOrezDataWorker<
  Env extends OrezDataWorkerEnv,
  S extends Schema = Schema,
>(options: OrezDataWorkerOptions<Env, S>): OrezDataWorkerResult<Env> {
  requireAppName(options.name)
  const tablePrefix = options.tablePrefix ?? '_orez'
  if (!/^_[a-z][a-z0-9_]*$/.test(tablePrefix)) {
    throw new TypeError(
      `Orez tablePrefix must be an underscore-prefixed lowercase identifier, got ${JSON.stringify(
        tablePrefix
      )}`
    )
  }
  // Validate once and retain the immutable projection for the worker lifetime.
  const feedTables = schemaFeedTables(options.schema)
  const physicalTables = new Map(
    options.schema.publicTables
      .filter((table) => table.publish !== false)
      .map((table) => [feedTables.get(stripPublicPrefix(table.table))?.name, table.table])
  )
  const guardSchema = {
    ...options.schema.schema,
    tables: Object.fromEntries(
      Object.entries(options.schema.schema.tables).map(([name, table]) => [
        name,
        { ...table, serverName: physicalTables.get(name) ?? table.serverName },
      ])
    ),
  }
  const namespaceOptions: NamespaceRoutingOptions = {
    ...options.namespace,
    nsHeader: options.namespace?.nsHeader ?? 'x-orez-ns',
  }
  const suspendAfterFailures = options.migrations?.suspendAfterFailures ?? 20
  if (!Number.isSafeInteger(suspendAfterFailures) || suspendAfterFailures < 1) {
    throw new TypeError('migrations.suspendAfterFailures must be a positive safe integer')
  }
  for (const [name, value] of Object.entries(options.writeBudget ?? {})) {
    if (!Number.isSafeInteger(value) || Number(value) < 1) {
      throw new TypeError(`writeBudget.${name} must be a positive safe integer`)
    }
  }
  if (options.changeLogRetention) {
    const { keepRows, olderThanMs, batchSize } = options.changeLogRetention
    if (keepRows !== undefined && (!Number.isSafeInteger(keepRows) || keepRows < 0)) {
      throw new TypeError(
        'changeLogRetention.keepRows must be a nonnegative safe integer'
      )
    }
    if (
      olderThanMs !== undefined &&
      (typeof olderThanMs !== 'number' ||
        !Number.isFinite(olderThanMs) ||
        olderThanMs < 0)
    ) {
      throw new TypeError(
        'changeLogRetention.olderThanMs must be a nonnegative finite number'
      )
    }
    if (batchSize !== undefined && (!Number.isSafeInteger(batchSize) || batchSize < 1)) {
      throw new TypeError('changeLogRetention.batchSize must be a positive safe integer')
    }
  }

  const requestSignals = new AsyncLocalStorage<AbortSignal>()
  const schemaVersion = options.schema.version
  const schemaVersionFor = (instance?: string): string =>
    instance && options.schema.versionForInstance
      ? options.schema.versionForInstance(instance)
      : schemaVersion
  const readyTable = `${tablePrefix}_application_schema`
  const previousTable = `${tablePrefix}_application_schema_previous`
  const acceptPreviousVersion = options.migrations?.acceptPreviousVersion === true
  const attemptTable = `${tablePrefix}_application_schema_attempt`
  const backupMarkerTable = `${tablePrefix}_backup_meta`
  const restoreTable = `${tablePrefix}_restore`
  const applicationClientGlobal = `__${options.name}_cf_application_sql_client`
  const bucketGlobal = `__${options.name}_cf_r2_bucket`

  const canonical = (namespace?: string): string => {
    const instance = canonicalOrezNamespace(namespace, namespaceOptions)
    if (!instance) throw new TypeError('invalid application SQLite namespace')
    return instance
  }

  const applicationSqlClient = (
    env: Env,
    namespace = 'singleton',
    signal = requestSignals.getStore()
  ): ApplicationSqlClient =>
    createApplicationSqlClient(env.ZERO_SQL_DO, canonical(namespace), { signal })

  const installRuntimeGlobals = (env: Env): void => {
    const globals = globalThis as typeof globalThis & Record<string, unknown>
    globals[applicationClientGlobal] = (namespace = 'singleton') =>
      applicationSqlClient(env, String(namespace))
    if (options.backup) globals[bucketGlobal] = options.backup.bucket(env)
  }

  class ZeroSqlDO extends OrezZeroDO {
    private readonly orezStorage: any
    private readonly orezWorkerVersion: string
    private readonly orezDeployedAt: number
    private readonly orezReset: (reason: string) => void
    private readonly orezEnv: Env
    private readonly orezExecutionContext: OrezExecutionContext
    private readonly orezName: unknown
    private orezSchemaRunVersion: string | null = null
    private orezSchemaRun: Promise<unknown> | null = null
    private orezReadyVersion: string | null = null

    constructor(ctx: any, env: Env) {
      // The base DO's private Env includes its historical binding spelling;
      // its constructor only consumes the write-budget environment fields.
      super(
        ctx,
        (options.writeBudget
          ? {
              ...env,
              ...(options.writeBudget.rows
                ? { OREZ_DO_WRITE_BUDGET_ROWS: String(options.writeBudget.rows) }
                : null),
              ...(options.writeBudget.windowMs
                ? {
                    OREZ_DO_WRITE_BUDGET_WINDOW_MS: String(options.writeBudget.windowMs),
                  }
                : null),
            }
          : env) as never,
        guardSchema
      )
      this.orezStorage = ctx.storage
      if (options.changeLogRetention) {
        this.changeLogRetention = {
          ...this.changeLogRetention,
          ...options.changeLogRetention,
        }
      }
      this.orezWorkerVersion = env.CF_VERSION?.id ?? ''
      this.orezDeployedAt = Date.parse(env.CF_VERSION?.timestamp ?? '')
      this.orezReset = (reason) => ctx.abort(reason)
      this.orezEnv = env
      this.orezExecutionContext = ctx
      this.orezName = ctx.id.name
    }

    // an object woken by id has no name. it still opens, so storage admin
    // routes can read or drop it, but nothing that names its namespace runs.
    private get orezInstance(): string {
      if (typeof this.orezName === 'string') return this.orezName
      if (options.applicationPush || options.applicationSqlDidCommit) {
        throw new Error(
          'application push execution and commit notifications require a named Durable Object'
        )
      }
      return ''
    }

    protected applicationSqlDidCommit(published: boolean, changedData: boolean): void {
      // only a commit that actually changed data moves the marker. the marker is
      // the backup fence: an export reads it once and requires every chunk to
      // observe the same value, so a bump for a statement that matched no rows
      // tears a scan that was reading an identical database. it is also what the
      // sweep skips on, so a no-op bump costs a needless export as well.
      if (changedData) this.orezBumpBackupMarker()
      if (published && options.applicationSqlDidCommit) {
        const instance = this.orezInstance
        const notification = Promise.resolve()
          .then(() =>
            options.applicationSqlDidCommit!({
              env: this.orezEnv,
              executionContext: this.orezExecutionContext,
              instance,
            })
          )
          .catch((error) => {
            try {
              console.error(
                JSON.stringify({
                  event: 'application_sql_commit_notification_failed',
                  instance: this.orezInstance,
                  error: errorMessage(error),
                })
              )
            } catch {
              // Reporting is post-commit too and cannot change the write result.
            }
          })
        try {
          this.orezExecutionContext.waitUntil(notification)
        } catch (error) {
          try {
            console.error(
              JSON.stringify({
                event: 'application_sql_commit_notification_schedule_failed',
                instance: this.orezInstance,
                error: errorMessage(error),
              })
            )
          } catch {
            // The durable application write is already committed.
          }
        }
      }
    }

    async orezApplicationPush(input: unknown): Promise<OrezApplicationPushResponse> {
      if (!options.applicationPush) {
        throw new Error('application push execution is not configured')
      }
      const response = await options.applicationPush({
        env: this.orezEnv,
        executionContext: this.orezExecutionContext,
        instance: this.orezInstance,
        input,
        applicationSql: (namespace = this.orezInstance, clientOptions = {}) => {
          const instance = canonical(namespace)
          return instance === this.orezInstance
            ? this.applicationSqlLocalClient(instance, {
                priority: clientOptions.priority,
              })
            : createApplicationSqlClient(
                this.orezEnv.ZERO_SQL_DO,
                instance,
                clientOptions
              )
        },
      })
      return {
        body: await response.arrayBuffer(),
        headers: [...response.headers],
        status: response.status,
        statusText: response.statusText,
      }
    }

    async orezImportBatch(
      statements: readonly NamespaceBackupStatement[]
    ): Promise<void> {
      await this.importBackupBatch(statements)
    }

    private orezInstanceSchemaVersion(instance?: string): string {
      const name = instance || (typeof this.orezName === 'string' ? this.orezName : '')
      return schemaVersionFor(name)
    }

    // application sql used to reach a namespace whose schema had never been
    // reconciled: only the sync feeds asked for the schema first, so a
    // namespace nobody synced stayed on its creation-time tables after a deploy
    // added new ones and answered `no such table`. every rpc statement now
    // converges the schema first. the ready check is one in-memory compare once
    // the marker has been read, and the run itself is shared with any feed
    // that asked at the same time.
    protected override async admitApplicationSql(): Promise<void> {
      const targetVersion = this.orezInstanceSchemaVersion()
      if (this.orezApplicationSchemaReady(targetVersion) || this.orezRestoreInProgress())
        return
      await this.orezRunApplicationSchema(targetVersion, this.orezInstance)
    }

    // the schema state tables are created on the first write so a read-only open
    // of an empty namespace persists nothing
    private orezStateTables = false

    private orezQueryOptionalTable<Row = Record<string, unknown>>(
      statement: string,
      ...params: unknown[]
    ): Row[] | null {
      try {
        return this.orezStorage.sql.exec(statement, ...params).toArray() as Row[]
      } catch (error) {
        if (/no such table/i.test(errorMessage(error))) return null
        throw error
      }
    }

    private orezStateTablesExist(): boolean {
      if (this.orezStateTables) return true
      const rows = this.orezQueryOptionalTable(
        `SELECT 1 AS found FROM ${readyTable} LIMIT 1`
      )
      this.orezStateTables = rows !== null
      return this.orezStateTables
    }

    private orezAcceptsVersion(
      requested: string,
      targetVersion = this.orezInstanceSchemaVersion()
    ): boolean {
      if (requested === targetVersion || requested === schemaVersion) return true
      if (!acceptPreviousVersion) return false
      if (!this.orezStateTablesExist()) return false
      const sql = this.orezStorage.sql
      const stored = sql
        .exec(`SELECT version FROM ${readyTable} WHERE id = 1`)
        .toArray()[0]
      if (stored?.version === requested) return true
      const previous = sql
        .exec(
          `SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`,
          previousTable
        )
        .toArray()[0]
        ? sql.exec(`SELECT version FROM ${previousTable} WHERE id = 1`).toArray()[0]
        : undefined
      return previous?.version === requested
    }

    private orezEnsureStateTables(): void {
      if (this.orezStateTablesExist()) return
      const sql = this.orezStorage.sql
      sql.exec(
        `CREATE TABLE IF NOT EXISTS ${readyTable} (id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL)`
      )
      sql.exec(
        `CREATE TABLE IF NOT EXISTS ${attemptTable} (id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL, attempt_count INTEGER NOT NULL, last_error TEXT)`
      )
      sql.exec(
        `CREATE TABLE IF NOT EXISTS ${restoreTable} (id INTEGER PRIMARY KEY CHECK (id = 1), started_at INTEGER NOT NULL)`
      )
      this.orezStateTables = true
    }

    protected override applicationNamespaceProvisioned(): boolean {
      if (this.orezApplicationSchemaReady() || this.orezRestoreInProgress()) return true
      if (!this.orezStateTablesExist()) return false
      // a reconcile that has started (or failed) recorded an attempt, and a
      // ready marker from an older schema version also proves the namespace
      // holds data, so only a namespace with neither is unprovisioned
      return Boolean(
        this.orezStorage.sql
          .exec(
            `SELECT 1 AS found FROM ${attemptTable} UNION ALL SELECT 1 FROM ${readyTable} LIMIT 1`
          )
          .toArray()[0]
      )
    }

    async orezRunApplicationSchema(
      requestedSchemaVersion: string,
      instance: string,
      runOptions: OrezSchemaRunOptions = {}
    ): Promise<unknown> {
      const targetVersion = this.orezInstanceSchemaVersion(instance)
      this.orezAssertApplicationSchemaVersion(
        requestedSchemaVersion,
        runOptions.callerDeployedAt,
        targetVersion
      )
      // a migration is trusted one-shot work sized by the data it moves
      const client = this.applicationSqlLocalClient(instance, { maintenance: true })
      const finishingRestore = this.orezRestoreInProgress()
      if (finishingRestore) {
        if (!runOptions.force) {
          throw new Error(
            'namespace restore is in progress; retry the restore or force schema reconciliation'
          )
        }
      }
      if (this.orezSchemaRunVersion === targetVersion && this.orezSchemaRun) {
        return this.orezSchemaRun
      }
      if (!runOptions.force && this.orezApplicationSchemaReady(targetVersion)) {
        return
      }
      this.orezEnsureStateTables()
      if (!runOptions.force) {
        const attemptKey = this.orezSchemaAttemptKey(targetVersion)
        const attempt = this.orezStorage.sql
          .exec(
            `SELECT attempt_count, last_error FROM ${attemptTable} WHERE id = 1 AND version = ?`,
            attemptKey
          )
          .toArray()[0]
        if (
          attempt?.last_error &&
          Number(attempt.attempt_count) >= suspendAfterFailures
        ) {
          throw new Error(
            `schema reconcile suspended after ${attempt.attempt_count} failed attempts for schema ${targetVersion}; last error: ${attempt.last_error} — deploy a new worker or force a retry`
          )
        }
      }
      const attemptKey = this.orezSchemaAttemptKey(targetVersion)
      // an earlier attempt with no recorded outcome was killed mid-run (cpu,
      // memory, eviction); it counts as failed so repeated kills still suspend
      this.orezStorage.sql.exec(
        `INSERT INTO ${attemptTable} (id, version, attempt_count, last_error) VALUES (1, ?, 1, NULL) ON CONFLICT (id) DO UPDATE SET version = excluded.version, attempt_count = CASE WHEN version = excluded.version THEN attempt_count + 1 ELSE 1 END, last_error = CASE WHEN version = excluded.version THEN COALESCE(last_error, 'the previous schema run stopped before it finished') ELSE NULL END`,
        attemptKey
      )
      this.orezSchemaRunVersion = targetVersion
      this.orezSchemaRun = (async () => {
        try {
          this.orezBeginApplicationSchemaReconcile(targetVersion)
          let result: Awaited<ReturnType<typeof options.schema.migrate>>
          try {
            result = await options.schema.migrate({
              client,
              instance,
              internalTables: [
                readyTable,
                previousTable,
                attemptTable,
                backupMarkerTable,
                restoreTable,
              ],
            })
          } finally {
            // each migration file commits through its own session, so a
            // migrate() that throws partway has already moved the persisted
            // schema; the cached table shapes are stale on every exit
            this.invalidateSchemaCaches()
          }
          if (finishingRestore) {
            this.orezStorage.sql.exec(`DELETE FROM ${restoreTable} WHERE id = 1`)
          }
          this.orezMarkApplicationSchemaReady(targetVersion)
          this.orezStorage.sql.exec(
            `UPDATE ${attemptTable} SET last_error = NULL WHERE id = 1 AND version = ?`,
            attemptKey
          )
          return result
        } catch (error) {
          this.orezStorage.sql.exec(
            `UPDATE ${attemptTable} SET last_error = ? WHERE id = 1 AND version = ?`,
            errorMessage(error).slice(0, 4_000),
            attemptKey
          )
          throw error
        }
      })()
      const schemaRun = this.orezSchemaRun
      const clearSettledRun = () => {
        if (this.orezSchemaRun !== schemaRun) return
        this.orezSchemaRun = null
        this.orezSchemaRunVersion = null
      }
      void schemaRun.then(clearSettledRun, clearSettledRun)
      return schemaRun
    }

    orezStartApplicationSchema(
      requestedSchemaVersion: string,
      instance: string
    ): OrezSchemaStatus {
      const targetVersion = this.orezInstanceSchemaVersion(instance)
      const status = this.orezApplicationSchemaStatus(
        requestedSchemaVersion,
        undefined,
        targetVersion
      )
      if (status.ready || status.running) return status
      if (!this.orezAcceptsVersion(requestedSchemaVersion, targetVersion)) return status
      this.orezRunApplicationSchema(requestedSchemaVersion, instance).catch(() => {})
      return this.orezApplicationSchemaStatus(
        requestedSchemaVersion,
        undefined,
        targetVersion
      )
    }

    orezApplicationSchemaStatus(
      requestedSchemaVersion: string,
      callerDeployedAt?: string,
      targetVersion = this.orezInstanceSchemaVersion()
    ): OrezSchemaStatus {
      if (!this.orezAcceptsVersion(requestedSchemaVersion, targetVersion)) {
        return {
          schemaVersion,
          ready: false,
          running: false,
          restoring: this.orezRestoreInProgress(),
          attemptCount: 0,
          lastError: this.orezRefuseVersion(
            requestedSchemaVersion,
            callerDeployedAt,
            targetVersion
          ),
        }
      }
      const ready = this.orezApplicationSchemaReady(targetVersion)
      const attemptKey = this.orezSchemaAttemptKey(targetVersion)
      const attempt = this.orezStateTablesExist()
        ? this.orezStorage.sql
            .exec(
              `SELECT attempt_count, last_error FROM ${attemptTable} WHERE id = 1 AND version = ?`,
              attemptKey
            )
            .toArray()[0]
        : undefined
      return {
        schemaVersion,
        ready,
        running:
          !ready &&
          this.orezSchemaRunVersion === targetVersion &&
          this.orezSchemaRun !== null,
        restoring: this.orezRestoreInProgress(),
        attemptCount: Number(attempt?.attempt_count ?? 0),
        lastError: attempt?.last_error ? String(attempt.last_error) : null,
      }
    }

    private orezApplicationSchemaReady(
      targetVersion = this.orezInstanceSchemaVersion()
    ): boolean {
      if (this.orezReadyVersion === targetVersion) return true
      const rows = this.orezQueryOptionalTable<{ version?: unknown }>(
        `SELECT version FROM ${readyTable} WHERE id = 1`
      )
      if (rows === null) return false
      this.orezStateTables = true
      const stored = rows[0]?.version
      if (stored === targetVersion) {
        this.orezReadyVersion = targetVersion
        return true
      }
      // first deploy adopting boot-set markers: a DO already converged to the
      // identical global schemaVersion needs no reconcile, just a marker upgrade.
      if (targetVersion !== schemaVersion && stored === schemaVersion) {
        if (acceptPreviousVersion) {
          this.orezStorage.sql.exec(
            `CREATE TABLE IF NOT EXISTS ${previousTable} (id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL)`
          )
          this.orezStorage.sql.exec(
            `INSERT INTO ${previousTable} (id, version) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET version = excluded.version`,
            schemaVersion
          )
        }
        this.orezMarkApplicationSchemaReady(targetVersion)
        return true
      }
      return false
    }

    orezBeginApplicationSchemaReconcile(
      targetVersion = this.orezInstanceSchemaVersion()
    ): void {
      this.orezReadyVersion = null
      this.orezEnsureStateTables()
      const sql = this.orezStorage.sql
      if (acceptPreviousVersion) {
        sql.exec(
          `CREATE TABLE IF NOT EXISTS ${previousTable} (id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL)`
        )
        sql.exec(
          `INSERT INTO ${previousTable} (id, version) SELECT 1, version FROM ${readyTable} WHERE id = 1 AND version != ? ON CONFLICT (id) DO UPDATE SET version = excluded.version`,
          targetVersion
        )
      }
      sql.exec(`DELETE FROM ${readyTable} WHERE id = 1`)
    }

    private orezMarkApplicationSchemaReady(
      targetVersion = this.orezInstanceSchemaVersion()
    ): void {
      this.orezStorage.sql.exec(
        `INSERT INTO ${readyTable} (id, version) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET version = excluded.version`,
        targetVersion
      )
      this.orezReadyVersion = targetVersion
    }

    private orezBackupMarkerReady = false

    private orezBumpBackupMarker(): void {
      if (!this.orezBackupMarkerReady) {
        this.orezStorage.sql.exec(
          `CREATE TABLE IF NOT EXISTS ${backupMarkerTable} (id INTEGER PRIMARY KEY CHECK (id = 1), write_seq INTEGER NOT NULL DEFAULT 0)`
        )
        this.orezBackupMarkerReady = true
      }
      try {
        this.orezStorage.sql.exec(
          `INSERT INTO ${backupMarkerTable} (id, write_seq) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET write_seq = write_seq + 1`
        )
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        if (!/no such table/i.test(message)) throw error
        this.orezStorage.sql.exec(
          `CREATE TABLE IF NOT EXISTS ${backupMarkerTable} (id INTEGER PRIMARY KEY CHECK (id = 1), write_seq INTEGER NOT NULL DEFAULT 0)`
        )
        this.orezBackupMarkerReady = true
        this.orezStorage.sql.exec(
          `INSERT INTO ${backupMarkerTable} (id, write_seq) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET write_seq = write_seq + 1`
        )
      }
    }

    async orezBeginRestore(): Promise<void> {
      this.orezBackupMarkerReady = false
      this.orezBeginApplicationSchemaReconcile()
      this.orezStorage.sql.exec(
        `INSERT INTO ${restoreTable} (id, started_at) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET started_at = excluded.started_at`,
        Date.now()
      )
    }

    private orezRestoreInProgress(): boolean {
      const rows = this.orezQueryOptionalTable(
        `SELECT id FROM ${restoreTable} WHERE id = 1`
      )
      if (rows === null) return false
      this.orezStateTables = true
      return Boolean(rows[0])
    }

    private orezSchemaAttemptKey(
      targetVersion = this.orezInstanceSchemaVersion()
    ): string {
      return this.orezWorkerVersion
        ? `${targetVersion}@${this.orezWorkerVersion}`
        : targetVersion
    }

    private orezSchemaVersionMismatch(
      requestedSchemaVersion: string,
      targetVersion = this.orezInstanceSchemaVersion()
    ): string {
      return `schema version mismatch: caller requested ${requestedSchemaVersion}, but durable object owns ${targetVersion}; retry after the worker rollout converges`
    }

    // cloudflare keeps a busy object on the code it started with for minutes
    // after a deploy, so a newer worker asks it for a schema its code has never
    // seen. the object resets instead of refusing that worker until the
    // platform restarts it; the caller's next stub starts it on the new code.
    private orezRefuseVersion(
      requested: string,
      callerDeployedAt?: string,
      targetVersion = this.orezInstanceSchemaVersion()
    ): string {
      const mismatch = this.orezSchemaVersionMismatch(requested, targetVersion)
      if (Date.parse(callerDeployedAt ?? '') > this.orezDeployedAt) {
        this.orezReset(mismatch)
      }
      return mismatch
    }

    private orezAssertApplicationSchemaVersion(
      requestedSchemaVersion: string,
      callerDeployedAt?: string,
      targetVersion = this.orezInstanceSchemaVersion()
    ): void {
      if (!this.orezAcceptsVersion(requestedSchemaVersion, targetVersion)) {
        throw new Error(
          this.orezRefuseVersion(requestedSchemaVersion, callerDeployedAt, targetVersion)
        )
      }
    }
  }

  // a schema call that finds its object on older code resets that object
  // (orezRefuseVersion), and a reset breaks the stub that saw it, so the call
  // runs once more on a fresh stub, which starts the object on current code.
  const callSchemaObject = async <T>(
    env: Env,
    instance: string,
    call: (stub: OrezDataWorkerStub, callerDeployedAt?: string) => Promise<T>
  ): Promise<T> => {
    const stub = () => env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
    const deployedAt = env.CF_VERSION?.timestamp
    try {
      return await call(stub(), deployedAt)
    } catch (error) {
      if (!isRecord(error) || error.durableObjectReset !== true) throw error
      return call(stub(), deployedAt)
    }
  }

  const ensureNamespaceSchema = (
    env: Env,
    namespace = 'singleton',
    runOptions: { force?: boolean } = {}
  ): Promise<unknown> => {
    installRuntimeGlobals(env)
    const instance = canonical(namespace)
    return callSchemaObject(env, instance, (stub, callerDeployedAt) =>
      stub.orezRunApplicationSchema(schemaVersionFor(instance), instance, {
        ...runOptions,
        callerDeployedAt,
      })
    )
  }

  const queryNamespace = async (
    env: Env,
    namespace: string,
    sql: string,
    params: readonly unknown[] = []
  ): Promise<Record<string, any>[]> => {
    const client = applicationSqlClient(env, namespace)
    if (/^\s*(?:SELECT|PRAGMA)\b/i.test(sql)) return client.query(sql, params)
    await client.exec(sql, params)
    return []
  }

  const backupManager = options.backup
    ? createNamespaceBackupManager<Env>({
        format: options.backup.format ?? 'orez-backup-v2',
        acceptedFormats:
          options.backup.acceptedFormats ??
          (options.backup.format === undefined ? ['orez-backup-v1'] : undefined),
        markerTable: backupMarkerTable,
        files: options.backup.bucket,
        query: queryNamespace,
        snapshot: async (env, namespace, snapshotOptions) => {
          const owner = env.ZERO_SQL_DO.get(
            env.ZERO_SQL_DO.idFromName(canonical(namespace))
          )
          const snapshot = await owner.backupSnapshot(snapshotOptions)
          // retain the parent RPC stub for the entire snapshot lease lifetime.
          return { ...snapshot, owner }
        },
        dropSnapshot: (env, namespace, id) =>
          env.ZERO_SQL_DO.get(
            env.ZERO_SQL_DO.idFromName(canonical(namespace))
          ).backupSnapshotDrop(id),
        batch: async (env, namespace, statements) => {
          const instance = canonical(namespace)
          const id = env.ZERO_SQL_DO.idFromName(instance)
          await env.ZERO_SQL_DO.get(id).orezImportBatch(statements)
        },
        beforeImport: async (env, namespace) => {
          const instance = canonical(namespace)
          const id = env.ZERO_SQL_DO.idFromName(instance)
          await env.ZERO_SQL_DO.get(id).orezBeginRestore()
        },
        listNamespaces: async (env) => {
          const listed = await options.backup!.inventory(
            applicationSqlClient(env, 'singleton'),
            env
          )
          const namespaces = new Set<string>(['singleton'])
          for (const namespace of listed) namespaces.add(canonical(namespace))
          return [...namespaces]
        },
        logPrefix: `[${options.name}]`,
        excludedTables: [
          readyTable,
          attemptTable,
          backupMarkerTable,
          restoreTable,
          ...(options.backup.excludedTables ?? []),
        ],
        ...Object.fromEntries(
          Object.entries(options.backup).filter(([key]) =>
            [
              'acceptedFormats',
              'chunkTargetBytes',
              'controlPlaneNamespace',
              'keep',
              'keepControlPlane',
              'maxInflightParts',
              'partBytes',
              'prefix',
              'runBudgetMs',
              'scanChunkBytes',
            ].includes(key)
          )
        ),
      })
    : null

  const feedResponse = async (
    request: Request,
    env: Env,
    resolved: OrezResolvedDataRequest
  ): Promise<Response> => {
    const isApplicationFeed =
      resolved.pathname === '/changes' || resolved.pathname === '/snapshot'
    if (
      isApplicationFeed &&
      options.schema.publicTables.every((t) => t.publish === false)
    ) {
      return new Response('Orez data feeds require a published application schema', {
        status: 503,
      })
    }
    if (isApplicationFeed) {
      const pending = await callSchemaObject(
        env,
        resolved.instance,
        async (schemaStub, callerDeployedAt) => {
          const requestedVersion = schemaVersionFor(resolved.instance)
          const status = await schemaStub.orezApplicationSchemaStatus(
            requestedVersion,
            callerDeployedAt
          )
          return status.ready
            ? status
            : schemaStub.orezStartApplicationSchema(requestedVersion, resolved.instance)
        }
      )
      if (!pending.ready) {
        return new Response(
          pending.lastError
            ? `${pending.lastError} (schema retry attempt ${pending.attemptCount} is in progress)`
            : 'namespace schema migration in progress',
          // a migration that just started usually lands within a second; a
          // retry after a failed attempt is the slow path
          { status: 503, headers: { 'retry-after': pending.lastError ? '10' : '1' } }
        )
      }
    }
    const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(resolved.instance))
    const headers = new Headers(request.headers)
    headers.set('x-orez-do-instance', resolved.instance)
    const snapshotTable =
      resolved.pathname === '/snapshot' ? resolved.url.searchParams.get('table') : null
    if (snapshotTable === 'syncCursor') {
      const headUrl = new URL(resolved.url)
      headUrl.pathname = '/changes'
      headUrl.search = ''
      headUrl.searchParams.set('watermark', String(Number.MAX_SAFE_INTEGER))
      const headResponse = await stub.fetch(
        new Request(headUrl.toString(), {
          headers,
          signal: request.signal,
        })
      )
      if (!headResponse.ok) return headResponse
      const head = await headResponse.json()
      const watermark = isRecord(head) ? Number(head.watermark ?? 0) : 0
      return Response.json({
        watermark,
        rows: [{ id: 'zero-http', watermark }],
        nextCursor: null,
      })
    }
    const forward = new Request(resolved.url.toString(), request)
    for (const [key, value] of headers) forward.headers.set(key, value)
    const response = await stub.fetch(forward)
    if (
      !response.ok ||
      (resolved.pathname !== '/changes' && resolved.pathname !== '/snapshot')
    ) {
      return response
    }
    const body = projectFeedBody(feedTables, await response.json(), snapshotTable)
    const responseHeaders = new Headers(response.headers)
    responseHeaders.delete('content-length')
    responseHeaders.set('content-type', 'application/json')
    return new Response(JSON.stringify(body), {
      status: response.status,
      statusText: response.statusText,
      headers: responseHeaders,
    })
  }

  const reportError = (error: unknown, context: OrezErrorContext<Env>): void => {
    if (!options.onError) return
    try {
      context.executionContext.waitUntil(
        Promise.resolve(options.onError(error, context)).catch(() => {})
      )
    } catch {
      // Observability must never replace the request's actual outcome.
    }
  }

  const hasAdminToken = (request: Request, env: Env): boolean => {
    const supplied =
      request.headers.get('x-orez-admin-token') ??
      request.headers.get('authorization')?.replace(/^Bearer\s+/i, '')
    return Boolean(
      env.OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN &&
      supplied === env.OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN
    )
  }

  const worker = {
    async fetch(
      request: Request,
      env: Env,
      executionContext: OrezExecutionContext
    ): Promise<Response> {
      const route = new URL(request.url).pathname
      // game rooms live in their own objects, outside any namespace.
      if (env.OREZ_ROOM_DO) {
        const room = await routeRoom(
          request,
          env.OREZ_ROOM_DO,
          env.OREZ_ROOM_SECRET ?? ''
        )
        if (room) return room
      }
      try {
        const response = await requestSignals.run(request.signal, async () => {
          installRuntimeGlobals(env)
          const resolved = resolveOrezDataRequest(request, namespaceOptions)
          if (!resolved) return new Response('invalid namespace', { status: 400 })
          // The DO constructor creates durable control tables. Reject the
          // protected status probe at the worker boundary so an unauthenticated
          // request cannot name or instantiate a cold object just to receive a
          // 403 from inside it.
          if (resolved.pathname === '/_orez/status' && !hasAdminToken(request, env)) {
            return Response.json(
              { error: 'forbidden', sqlBillingSinceBoot: { rowsWritten: 0 } },
              { status: 403 }
            )
          }
          const routedHeaders = new Headers(request.headers)
          routedHeaders.set(
            namespaceOptions.nsHeader!,
            resolved.instance === 'singleton'
              ? 'singleton'
              : resolved.instance.slice('ns:'.length)
          )
          const routedRequest = new Request(resolved.url.toString(), {
            method: request.method,
            headers: routedHeaders,
            body:
              request.method === 'GET' || request.method === 'HEAD'
                ? undefined
                : request.body,
            redirect: request.redirect,
            signal: request.signal,
          })
          const context: OrezRequestContext<Env> = {
            env,
            executionContext,
            instance: resolved.instance,
            request: routedRequest,
            url: resolved.url,
            applicationSql: () =>
              applicationSqlClient(env, resolved.instance, request.signal),
            executeApplicationPush: async (input, namespace = resolved.instance) => {
              const instance = canonical(namespace)
              const id = env.ZERO_SQL_DO.idFromName(instance)
              const result = await env.ZERO_SQL_DO.get(id).orezApplicationPush(input)
              return new Response(result.body, {
                headers: result.headers,
                status: result.status,
                statusText: result.statusText,
              })
            },
            ensureSchema: (runOptions) =>
              ensureNamespaceSchema(env, resolved.instance, runOptions),
          }
          await options.setup?.(context)
          const custom = await options.routes?.(context)
          if (custom) return custom

          if (resolved.pathname === '/_orez/schema-status') {
            const id = env.ZERO_SQL_DO.idFromName(resolved.instance)
            const status = await callSchemaObject(
              env,
              resolved.instance,
              (stub, callerDeployedAt) =>
                stub.orezApplicationSchemaStatus(
                  schemaVersionFor(resolved.instance),
                  callerDeployedAt
                )
            )
            return Response.json({
              ns: resolved.instance,
              objectId: id.toString(),
              ...status,
            })
          }
          if (
            resolved.pathname === '/_orez/schema/migrate' &&
            request.method === 'POST'
          ) {
            await context.ensureSchema({
              force: resolved.url.searchParams.get('force') === '1',
            })
            return Response.json({
              ok: true,
              ns: resolved.instance,
              schemaVersion: options.schema.version,
            })
          }
          if (
            resolved.pathname === '/changes' ||
            resolved.pathname === '/snapshot' ||
            resolved.pathname === '/_orez/status' ||
            resolved.pathname === '/_orez/write-budget' ||
            resolved.pathname === '/_orez/write-budget/trip' ||
            resolved.pathname === '/_orez/write-budget/reopen'
          ) {
            return feedResponse(request, env, resolved)
          }
          if (
            backupManager &&
            (resolved.pathname === '/_orez/backup/export' ||
              resolved.pathname === '/_orez/backup/restore')
          ) {
            const action =
              resolved.pathname === '/_orez/backup/export' ? 'export' : 'restore'
            if (!(await options.backup!.authorize(request, env, action))) {
              return new Response('forbidden', { status: 403 })
            }
            try {
              if (action === 'export') {
                const result = await backupManager.exportNamespace(env, resolved.instance)
                await backupManager.pruneBackups(env, resolved.instance)
                return Response.json({
                  ok: true,
                  outcome: 'exported',
                  ...result.summary,
                })
              }
              if (request.method !== 'POST') {
                return new Response('restore requires POST', { status: 405 })
              }
              const confirmation = resolved.url.searchParams.get('confirm')
              if (!confirmation || canonical(confirmation) !== resolved.instance) {
                return new Response(`restore requires ?confirm=${resolved.instance}`, {
                  status: 400,
                })
              }
              const body = await request.json().catch(() => null)
              const key = isRecord(body) ? String(body.key ?? '') : ''
              if (!key)
                return new Response('restore requires a backup key', { status: 400 })
              const id = env.ZERO_SQL_DO.idFromName(resolved.instance)
              const stub = env.ZERO_SQL_DO.get(id)
              const summary = await backupManager.importNamespace(
                env,
                resolved.instance,
                key,
                { allowNonEmpty: isRecord(body) && body.replace === true }
              )
              const restoredVersion = schemaVersionFor(resolved.instance)
              await stub.orezRunApplicationSchema(restoredVersion, resolved.instance, {
                force: true,
              })
              // return the schema and write-budget verdict with the restore so
              // callers observe the state produced by this operation.
              const schemaStatus =
                await stub.orezApplicationSchemaStatus(restoredVersion)
              const writeBudgetResponse = await stub.fetch(
                new Request(new URL('/_orez/write-budget', request.url))
              )
              if (!writeBudgetResponse.ok) {
                throw new Error(`write budget returned ${writeBudgetResponse.status}`)
              }
              return Response.json({
                ...summary,
                schemaStatus,
                writeBudget: await writeBudgetResponse.json(),
              })
            } catch (error) {
              return new Response(`${action} failed: ${errorMessage(error)}`, {
                status: 500,
              })
            }
          }

          return new Response('orez data worker: not found', { status: 404 })
        })
        const isStandardRoute = STANDARD_DATA_PATHS.some(
          (standardPath) =>
            route === standardPath || route.endsWith(`/${standardPath.slice(1)}`)
        )
        let finalResponse = response
        if (isStandardRoute) {
          const headers = new Headers(response.headers)
          headers.set('x-orez-schema-version', options.schema.version)
          finalResponse = new Response(response.body, {
            status: response.status,
            statusText: response.statusText,
            headers,
          })
        }
        if (finalResponse.status >= 500 && options.onError) {
          const error = new Error(`HTTP ${response.status} response from ${route}`)
          error.name = 'HttpServerError'
          reportError(error, { env, executionContext, route, request })
        }
        return finalResponse
      } catch (error) {
        reportError(error, { env, executionContext, route, request })
        throw error
      }
    },

    async scheduled(
      event: OrezScheduledEvent,
      env: Env,
      ctx: OrezExecutionContext
    ): Promise<void> {
      installRuntimeGlobals(env)
      const applicationHandler = options.scheduled?.[event.cron ?? '']
      if (applicationHandler) {
        ctx.waitUntil(
          Promise.resolve(applicationHandler(event, env, ctx)).catch((error) => {
            reportError(error, {
              env,
              executionContext: ctx,
              route: `cron:${event.cron ?? ''}`,
              event,
            })
            throw error
          })
        )
      } else if (backupManager) {
        ctx.waitUntil(backupManager.runScheduledBackups(env))
      }
    },
  }

  return {
    ZeroSqlDO,
    ZeroDO: ZeroSqlDO,
    OrezRoomDO,
    fetch: worker.fetch,
    scheduled: worker.scheduled,
    applicationSqlClient,
    ensureNamespaceSchema,
    backupManager,
  }
}
