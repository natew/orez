import { sha256 } from '@noble/hashes/sha2.js'

export interface NamespaceBackupStatement {
  sql: string
  params?: readonly unknown[]
}

export interface NamespaceBackupObject {
  body?: ReadableStream<Uint8Array>
  /** Immutable object identity supplied by R2. */
  etag?: string
  json(): Promise<unknown>
}

export interface NamespaceBackupBucket {
  createMultipartUpload(key: string): Promise<{
    uploadPart(partNumber: number, value: Uint8Array): Promise<unknown>
    complete(parts: readonly unknown[]): Promise<unknown>
    abort(): Promise<unknown>
  }>
  get(key: string): Promise<NamespaceBackupObject | null>
  put(key: string, value: string): Promise<unknown>
  list(options: { prefix: string }): Promise<{
    objects?: readonly { key: string }[]
  }>
  delete(keys: readonly string[]): Promise<unknown>
}

export interface NamespaceBackupSummary {
  ns: string
  key: string
  marker: number
  exportedAt: string
  tables: number
  rows: number
  tableRows: Record<string, number>
  bytes: number
  parts: number
}

export type NamespaceBackupExportResult = {
  outcome: 'exported'
  summary: NamespaceBackupSummary
}

export interface NamespaceBackupExportOptions {
  /** output buffered per serialization chunk. */
  scanChunkBytes?: number
}

export interface NamespaceRestoreSummary {
  ok: true
  ns: string
  key: string
  sourceNs: string
  tables: number
  rows: number
  counts: Record<string, number>
}

export interface NamespaceBackupSnapshotOptions {
  markerTable: string
  excludedTables: readonly string[]
}

export interface NamespaceBackupSchemaRow {
  name: string
  sql: string
  type: string
  tbl_name: string
}

export interface NamespaceBackupSnapshot {
  id: string
  lease: {
    readPage(
      table: string,
      afterRowid: number,
      limit: number
    ): Promise<Record<string, any>[]>
    [Symbol.dispose](): void
  }
  marker: number
  tables: string[]
  columns: Record<string, string[]>
  schema: NamespaceBackupSchemaRow[]
  /** non-empty tables' column-ordered row tuples when the whole snapshot fit in memory. */
  inlineRows?: Record<string, unknown[][]>
  /** tables confirmed empty in a physical snapshot, so export skips empty readPage RPCs. */
  emptyTables?: string[]
}

export function isNamespaceBackupTableExcluded(
  name: string,
  excludedTables: ReadonlySet<string>
): boolean {
  return (
    name.startsWith('sqlite_') ||
    name.startsWith('_cf_') ||
    name.startsWith('_orez_tx_') ||
    name.startsWith('_orez_bk_') ||
    /^[A-Za-z0-9_]+_0\.(?:clients|mutations)$/.test(name) ||
    excludedTables.has(name) ||
    REPLICATION_BOOKKEEPING_TABLES.has(name) ||
    CDC_CAPTURE_STATE_TABLES.has(name)
  )
}

export function isNamespaceBackupTriggerExcluded(
  name: string,
  tableName: string,
  excludedTables: ReadonlySet<string>
): boolean {
  return (
    name.startsWith('_zsync_') ||
    name.startsWith('_orez_cdc_') ||
    name.startsWith('_orez_number_guard_') ||
    isNamespaceBackupTableExcluded(tableName, excludedTables)
  )
}

export interface NamespaceBackupOptions<Env> {
  format: string
  /** Older on-disk formats accepted for restore but never emitted. */
  acceptedFormats?: readonly string[]
  markerTable: string
  files(env: Env): NamespaceBackupBucket
  query(
    env: Env,
    namespace: string,
    sql: string,
    params: readonly unknown[]
  ): Promise<Record<string, any>[]>
  snapshot(
    env: Env,
    namespace: string,
    options: NamespaceBackupSnapshotOptions
  ): Promise<NamespaceBackupSnapshot>
  dropSnapshot(env: Env, namespace: string, id: string): Promise<void>
  batch(
    env: Env,
    namespace: string,
    statements: readonly NamespaceBackupStatement[]
  ): Promise<void>
  listNamespaces(env: Env): Promise<readonly string[]>
  /** Runs only after validation and the fresh-namespace guard pass. */
  beforeImport?(env: Env, namespace: string): Promise<void>
  afterImport?(env: Env, namespace: string): Promise<void>
  excludedTables?: readonly string[]
  prefix?(namespace: string): string
  logPrefix?: string
  keep?: number
  keepControlPlane?: number
  controlPlaneNamespace?: string
  runBudgetMs?: number
  partBytes?: number
  chunkTargetBytes?: number
  /**
   * output produced per serialization chunk; page reads own no application turn.
   */
  scanChunkBytes?: number
  /**
   * multipart uploads allowed to remain outstanding; bounded by worker memory.
   */
  maxInflightParts?: number
}

export interface NamespaceBackupManager<Env> {
  backupPrefix(namespace: string): string
  readMarker(env: Env, namespace: string): Promise<number>
  exportNamespace(
    env: Env,
    namespace: string,
    options?: NamespaceBackupExportOptions
  ): Promise<NamespaceBackupExportResult>
  importNamespace(
    env: Env,
    namespace: string,
    key: string,
    options?: { allowNonEmpty?: boolean }
  ): Promise<NamespaceRestoreSummary>
  pruneBackups(env: Env, namespace: string): Promise<void>
  runScheduledBackups(env: Env): Promise<{
    exported: number
    skipped: number
    failed: number
  }>
}

// live capture state, never restored: the context names the running
// transaction, and version 3 staged changes in the buffer.
const CDC_CAPTURE_STATE_TABLES = new Set(['_orez_cdc_context', '_orez_cdc_buffer'])

const REPLICATION_BOOKKEEPING_TABLES = new Set([
  '_zero_changes',
  '_zero_pending_changes',
  '_zero_change_state',
  '_orez___zero_watermark',
  '_orez___zero_streamed_batches',
  '_orez__zero_replication_slots',
])

const BACKUP_INT64_MIN = -9223372036854775808n
const BACKUP_INT64_MAX = 9223372036854775807n
const BACKUP_SAFE_INT_MIN = -9007199254740991
const BACKUP_SAFE_INT_MAX = 9007199254740991
const BACKUP_SAFE_INT_MIN_BIG = -9007199254740991n
const BACKUP_SAFE_INT_MAX_BIG = 9007199254740991n

export type NamespaceBackupInt64Value = {
  readonly $orezInt64: string
}

export type NamespaceBackupBlobValue = {
  readonly $orezBlob: string
}

export type NamespaceBackupRealValue = {
  readonly $orezReal: string
}

export function isNamespaceBackupInt64Value(
  value: unknown
): value is NamespaceBackupInt64Value {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const keys = Object.keys(value)
  if (keys.length !== 1 || keys[0] !== '$orezInt64') return false
  const raw = (value as { $orezInt64: unknown }).$orezInt64
  if (typeof raw !== 'string' || !/^-?\d+$/.test(raw)) return false
  const parsed = BigInt(raw)
  return (
    parsed >= BACKUP_INT64_MIN && parsed <= BACKUP_INT64_MAX && parsed.toString() === raw
  )
}

export function isNamespaceBackupBlobValue(
  value: unknown
): value is NamespaceBackupBlobValue {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const keys = Object.keys(value)
  if (keys.length !== 1 || keys[0] !== '$orezBlob') return false
  const raw = (value as { $orezBlob: unknown }).$orezBlob
  return typeof raw === 'string' && /^(?:[0-9a-fA-F]{2})*$/.test(raw)
}

export function isNamespaceBackupRealValue(
  value: unknown
): value is NamespaceBackupRealValue {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const keys = Object.keys(value)
  if (keys.length !== 1 || keys[0] !== '$orezReal') return false
  const raw = (value as { $orezReal: unknown }).$orezReal
  if (typeof raw !== 'string') return false
  if (raw === 'Inf' || raw === '-Inf') return true
  if (!/^-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/.test(raw)) return false
  return Number.isFinite(Number(raw))
}

function joinSqlConcat(terms: readonly string[]): string {
  if (terms.length === 0) return "''"
  let level = terms.slice()
  while (level.length > 1) {
    const next: string[] = []
    for (let i = 0; i < level.length; i += 2) {
      next.push(i + 1 < level.length ? `(${level[i]} || ${level[i + 1]})` : level[i]!)
    }
    level = next
  }
  return level[0]!
}

const BACKUP_PACK_FIRST_COL_THRESHOLD = 100

function backupMaskTerm(ref: string, index: number): string {
  const unsafeInt = `typeof(${ref})='integer' AND (${ref}>${BACKUP_SAFE_INT_MAX} OR ${ref}<${BACKUP_SAFE_INT_MIN})`
  // preserve integer-valued or infinite REALs so restore's integer CAST never
  // turns a REAL 42.0 in an untyped/BLOB column into INTEGER or Inf into NULL.
  const specialReal = `typeof(${ref})='real' AND (${ref}=CAST(${ref} AS INTEGER) OR ${ref}=9e999 OR ${ref}=-9e999)`
  return `CASE WHEN ${unsafeInt} THEN ',i${index}' WHEN ${specialReal} THEN ',r${index}' ELSE '' END`
}

function backupProjTerm(ref: string): string {
  const unsafeInt = `typeof(${ref})='integer' AND (${ref}>${BACKUP_SAFE_INT_MAX} OR ${ref}<${BACKUP_SAFE_INT_MIN})`
  const infiniteReal = `typeof(${ref})='real' AND (${ref}=9e999 OR ${ref}=-9e999)`
  return `CASE WHEN (${unsafeInt}) OR (${infiniteReal}) THEN CAST(${ref} AS TEXT) ELSE ${ref} END`
}

function backupPackCellExpr(ref: string): string {
  return (
    `CASE WHEN ${ref} IS NULL THEN 'n' ` +
    `WHEN typeof(${ref})='blob' THEN 'b' || hex(${ref}) ` +
    `WHEN typeof(${ref})='integer' THEN 'i' || CAST(${ref} AS TEXT) ` +
    `WHEN typeof(${ref})='real' THEN 'r' || CASE WHEN ${ref}=9e999 THEN 'Inf' WHEN ${ref}=-9e999 THEN '-Inf' ELSE CAST(${ref} AS TEXT) END ` +
    `ELSE 't' || ${ref} END`
  )
}

function decodePackedBackupCell(encoded: string): unknown {
  const tag = encoded[0]
  const payload = encoded.slice(1)
  if (tag === 'n') return null
  if (tag === 't') return payload
  if (tag === 'b') return { $orezBlob: payload }
  if (tag === 'i') {
    const parsed = BigInt(payload)
    return parsed >= BACKUP_SAFE_INT_MIN_BIG && parsed <= BACKUP_SAFE_INT_MAX_BIG
      ? Number(parsed)
      : { $orezInt64: payload }
  }
  if (tag === 'r') {
    if (payload === 'Inf' || payload === '-Inf') return { $orezReal: payload }
    const num = Number(payload)
    return Number.isSafeInteger(num) ? { $orezReal: payload } : num
  }
  throw new Error(`invalid packed backup cell tag: ${tag ?? ''}`)
}

export type BackupSafeQueryPlan = {
  sql: string
  hasRowid: boolean
  packedFirstCol: boolean
}

// alias source columns to short c0..cN names in an inner subquery and fold the
// rowid + balanced-depth type mask into column 0 so wide tables with long names
// stay within workerd's 100-column result cap and 100 KB SQL statement limit.
// BLOBs pass through as native ArrayBuffers without SQL hex() doubling.
export function buildBackupSafeQuery(
  options:
    | {
        mode: 'rowid-paged'
        table: string
        columns: readonly string[]
        afterRowid: boolean
      }
    | {
        mode: 'full'
        table: string
        columns: readonly string[]
      }
    | {
        mode: 'physical'
        table: string
        columnCount: number
      }
): BackupSafeQueryPlan {
  const tableSql = `"${quoteIdentifier(options.table)}"`
  if (options.mode === 'physical') {
    const count = options.columnCount
    const packedFirstCol = count >= BACKUP_PACK_FIRST_COL_THRESHOLD
    const startIdx = packedFirstCol ? 1 : 0
    const maskTerms: string[] = []
    const projs: string[] = []
    for (let i = startIdx; i < count; i++) {
      maskTerms.push(backupMaskTerm(`c${i}`, i))
      projs.push(backupProjTerm(`c${i}`))
    }
    const maskExpr = joinSqlConcat(maskTerms)
    const headExpr = packedFirstCol
      ? `(CAST(rowid AS TEXT) || ${maskExpr} || ':' || ${backupPackCellExpr('c0')})`
      : `(CAST(rowid AS TEXT) || ${maskExpr})`
    const selectList = projs.length > 0 ? `${headExpr}, ${projs.join(', ')}` : headExpr
    return {
      sql: `SELECT ${selectList} FROM ${tableSql} WHERE rowid > ? ORDER BY rowid LIMIT ?`,
      hasRowid: true,
      packedFirstCol,
    }
  }

  const count = options.columns.length
  const packedFirstCol = count >= BACKUP_PACK_FIRST_COL_THRESHOLD

  if (options.mode === 'rowid-paged') {
    const whereSql = options.afterRowid ? ' WHERE _rowid_ > CAST(? AS INTEGER)' : ''
    if (!packedFirstCol) {
      const innerCols = options.columns.map(
        (col, i) => `"${quoteIdentifier(col)}" AS c${i}`
      )
      const inner = `SELECT CAST(_rowid_ AS TEXT) AS r${innerCols.length > 0 ? `, ${innerCols.join(', ')}` : ''} FROM ${tableSql}${whereSql} ORDER BY _rowid_ LIMIT ?`
      const maskTerms = options.columns.map((_, i) => backupMaskTerm(`c${i}`, i))
      const projs = options.columns.map((_, i) => backupProjTerm(`c${i}`))
      const headExpr = `(r || ${joinSqlConcat(maskTerms)})`
      const selectList = projs.length > 0 ? `${headExpr}, ${projs.join(', ')}` : headExpr
      return {
        sql: `SELECT ${selectList} FROM (${inner}) ORDER BY CAST(r AS INTEGER)`,
        hasRowid: true,
        packedFirstCol: false,
      }
    }
    const q0 = `"${quoteIdentifier(options.columns[0]!)}"`
    const restInner = options.columns
      .slice(1)
      .map((col, offset) => `"${quoteIdentifier(col)}" AS c${offset + 1}`)
    const inner = `SELECT (CAST(_rowid_ AS TEXT) || ':' || ${backupPackCellExpr(q0)}) AS c0, ${restInner.join(', ')} FROM ${tableSql}${whereSql} ORDER BY _rowid_ LIMIT ?`
    const maskTerms = options.columns
      .slice(1)
      .map((_, offset) => backupMaskTerm(`c${offset + 1}`, offset + 1))
    const projs = options.columns
      .slice(1)
      .map((_, offset) => backupProjTerm(`c${offset + 1}`))
    const rowidExpr = `substr(c0, 1, instr(c0, ':') - 1)`
    // slice the packed c0 tail as BLOB bytes because SQLite TEXT substr stops at
    // embedded NUL bytes; the prefix up to ':' is ASCII _rowid_ so byte offset matches.
    const packedTailExpr = `CAST(substr(CAST(c0 AS BLOB), instr(c0, ':')) AS TEXT)`
    const headExpr = `(${rowidExpr} || ${joinSqlConcat(maskTerms)} || ${packedTailExpr})`
    return {
      sql: `SELECT ${headExpr}, ${projs.join(', ')} FROM (${inner}) ORDER BY CAST(${rowidExpr} AS INTEGER)`,
      hasRowid: true,
      packedFirstCol: true,
    }
  }

  const innerCols = options.columns.map((col, i) => `"${quoteIdentifier(col)}" AS c${i}`)
  const inner = `SELECT ${innerCols.join(', ')} FROM ${tableSql} LIMIT ?`
  if (!packedFirstCol) {
    const maskTerms = options.columns.map((_, i) => backupMaskTerm(`c${i}`, i))
    const projs = options.columns.map((_, i) => backupProjTerm(`c${i}`))
    const headExpr = joinSqlConcat(maskTerms)
    const selectList = projs.length > 0 ? `${headExpr}, ${projs.join(', ')}` : headExpr
    return {
      sql: `SELECT ${selectList} FROM (${inner})`,
      hasRowid: false,
      packedFirstCol: false,
    }
  }
  const maskTerms = options.columns
    .slice(1)
    .map((_, offset) => backupMaskTerm(`c${offset + 1}`, offset + 1))
  const projs = options.columns
    .slice(1)
    .map((_, offset) => backupProjTerm(`c${offset + 1}`))
  const headExpr = `(${joinSqlConcat(maskTerms)} || ':' || ${backupPackCellExpr('c0')})`
  return {
    sql: `SELECT ${headExpr}, ${projs.join(', ')} FROM (${inner})`,
    hasRowid: false,
    packedFirstCol: true,
  }
}

function bytesToHex(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.byteLength; i++) {
    out += bytes[i]!.toString(16).padStart(2, '0')
  }
  return out
}

function hexToBytes(hexValue: string): Uint8Array {
  const out = new Uint8Array(hexValue.length / 2)
  for (let i = 0; i < out.byteLength; i++) {
    out[i] = Number.parseInt(hexValue.slice(i * 2, i * 2 + 2), 16)
  }
  return out
}

export function normalizeBackupCellValue(value: unknown): unknown {
  if (value === Infinity) return { $orezReal: 'Inf' }
  if (value === -Infinity) return { $orezReal: '-Inf' }
  if (
    value === null ||
    value === undefined ||
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean'
  ) {
    return value
  }
  if (typeof value === 'bigint') {
    return value >= BACKUP_SAFE_INT_MIN_BIG && value <= BACKUP_SAFE_INT_MAX_BIG
      ? Number(value)
      : { $orezInt64: value.toString() }
  }
  if (value instanceof ArrayBuffer) {
    return { $orezBlob: bytesToHex(new Uint8Array(value)) }
  }
  if (ArrayBuffer.isView(value)) {
    return {
      $orezBlob: bytesToHex(
        new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
      ),
    }
  }
  if (
    isNamespaceBackupInt64Value(value) ||
    isNamespaceBackupBlobValue(value) ||
    isNamespaceBackupRealValue(value)
  ) {
    return value
  }
  throw new TypeError(`unsupported backup cell value type: ${typeof value}`)
}

export function decodeBackupSafeQueryRow(
  rawRow: Iterable<unknown>,
  plan: Pick<BackupSafeQueryPlan, 'hasRowid' | 'packedFirstCol'>
): { rowid: string | null; values: unknown[] } {
  const raw = Array.isArray(rawRow) ? rawRow : Array.from(rawRow)
  const head = String(raw[0] ?? '')
  let rowid: string | null = null
  let typeMask: string
  let values: unknown[]
  let normalizeFrom: number

  if (plan.packedFirstCol) {
    const colon = head.indexOf(':')
    if (colon === -1) {
      throw new Error('malformed packed backup row header')
    }
    const meta = head.slice(0, colon)
    if (plan.hasRowid) {
      const comma = meta.indexOf(',')
      rowid = comma === -1 ? meta : meta.slice(0, comma)
      typeMask = comma === -1 ? '' : meta.slice(comma)
    } else {
      typeMask = meta
    }
    values = [decodePackedBackupCell(head.slice(colon + 1)), ...raw.slice(1)]
    normalizeFrom = 1
  } else {
    if (plan.hasRowid) {
      const comma = head.indexOf(',')
      rowid = comma === -1 ? head : head.slice(0, comma)
      typeMask = comma === -1 ? '' : head.slice(comma)
    } else {
      typeMask = head
    }
    values = raw.slice(1)
    normalizeFrom = 0
  }

  if (typeMask.length > 0) {
    for (const part of typeMask.slice(1).split(',')) {
      const tag = part[0]
      const index = Number(part.slice(1))
      if (!Number.isInteger(index) || index < normalizeFrom || index >= values.length) {
        continue
      }
      if (tag === 'i') {
        values[index] = { $orezInt64: String(values[index]) }
      } else if (tag === 'b') {
        values[index] = { $orezBlob: String(values[index]) }
      } else if (tag === 'r') {
        const cell = values[index]
        if (cell === Infinity) {
          values[index] = { $orezReal: 'Inf' }
        } else if (cell === -Infinity) {
          values[index] = { $orezReal: '-Inf' }
        } else {
          values[index] = { $orezReal: String(cell) }
        }
      }
    }
  }
  for (let i = normalizeFrom; i < values.length; i++) {
    values[i] = normalizeBackupCellValue(values[i])
  }
  return { rowid, values }
}

function quoteIdentifier(value: string) {
  return value.replaceAll('"', '""')
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error)
}

function referencedTables(createSql: unknown): string[] {
  const sql = String(createSql ?? '')
  const references: string[] = []
  let awaitingTable = false
  let index = 0
  while (index < sql.length) {
    const character = sql[index]!
    if (/\s/.test(character) || ',();'.includes(character)) {
      index++
      continue
    }
    if (character === '-' && sql[index + 1] === '-') {
      index += 2
      while (index < sql.length && sql[index] !== '\n') index++
      continue
    }
    if (character === '/' && sql[index + 1] === '*') {
      const end = sql.indexOf('*/', index + 2)
      index = end === -1 ? sql.length : end + 2
      continue
    }
    if (character === "'") {
      index++
      while (index < sql.length) {
        if (sql[index] !== "'") {
          index++
          continue
        }
        if (sql[index + 1] === "'") {
          index += 2
          continue
        }
        index++
        break
      }
      continue
    }
    if (character === '"' || character === '`' || character === '[') {
      const close = character === '[' ? ']' : character
      let value = ''
      index++
      while (index < sql.length) {
        if (sql[index] !== close) {
          value += sql[index]
          index++
          continue
        }
        if (sql[index + 1] === close) {
          value += close
          index += 2
          continue
        }
        index++
        break
      }
      if (awaitingTable && value) {
        references.push(value)
        awaitingTable = false
      }
      continue
    }
    let end = index + 1
    while (end < sql.length && !/[\s,();]/.test(sql[end]!)) end++
    const token = sql.slice(index, end)
    index = end
    if (awaitingTable) {
      references.push(token)
      awaitingTable = false
    } else if (token.toUpperCase() === 'REFERENCES') {
      awaitingTable = true
    }
  }
  return references
}

function tableDependencies(
  createSql: unknown,
  tableName: string,
  namesBySqlIdentity: ReadonlyMap<string, string>
): string[] {
  const self = tableName.toLowerCase()
  return [
    ...new Set(
      referencedTables(createSql)
        .map((reference) => namesBySqlIdentity.get(reference.toLowerCase()))
        .filter(
          (dependency): dependency is string =>
            dependency !== undefined && dependency.toLowerCase() !== self
        )
    ),
  ]
}

function tableIdentities(names: readonly string[]): Map<string, string> {
  return new Map(names.map((name) => [name.toLowerCase(), name]))
}

function dependencyOrder(
  names: readonly string[],
  dependencies: ReadonlyMap<string, readonly string[]>
): string[] {
  const ordered: string[] = []
  const done = new Set<string>()
  const visiting = new Set<string>()
  const visit = (name: string) => {
    if (done.has(name) || visiting.has(name)) return
    visiting.add(name)
    for (const dependency of dependencies.get(name) ?? []) visit(dependency)
    visiting.delete(name)
    done.add(name)
    ordered.push(name)
  }
  for (const name of names) visit(name)
  return ordered
}

async function* ndjsonLines(stream: ReadableStream<Uint8Array>) {
  const decoder = new TextDecoder()
  const reader = stream.getReader()
  let carry = ''
  while (true) {
    const { done, value } = await reader.read()
    if (done) break
    carry += decoder.decode(value, { stream: true })
    let index = carry.indexOf('\n')
    while (index !== -1) {
      const line = carry.slice(0, index)
      carry = carry.slice(index + 1)
      if (line) yield line
      index = carry.indexOf('\n')
    }
  }
  carry += decoder.decode()
  if (carry.trim()) yield carry
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('')
}

/**
 * Streaming, bounded-memory SQLite namespace backups for Orez Lite.
 *
 * Storage transport and namespace policy are injected. Orez owns the backup
 * format mechanics; an application owns how it reaches its Durable Object,
 * which namespaces exist, and what must happen after a restore.
 */
export function createNamespaceBackupManager<Env>(
  options: NamespaceBackupOptions<Env>
): NamespaceBackupManager<Env> {
  const partBytes = options.partBytes ?? 8 * 1024 * 1024
  const chunkTargetBytes = options.chunkTargetBytes ?? 2 * 1024 * 1024
  const keep = options.keep ?? 10
  const keepControlPlane = options.keepControlPlane ?? 30
  const controlPlaneNamespace = options.controlPlaneNamespace ?? 'singleton'
  const runBudgetMs = options.runBudgetMs ?? 10 * 60 * 1000
  const configuredScanChunkBytes = options.scanChunkBytes ?? partBytes
  const maxInflightParts = Math.max(1, options.maxInflightParts ?? 4)
  const excludedTables = new Set(options.excludedTables ?? [])
  const acceptedFormats = new Set([options.format, ...(options.acceptedFormats ?? [])])
  const backupPrefix =
    options.prefix ?? ((namespace: string) => `backups/${namespace.replace(':', '/')}/`)

  const isExcluded = (name: unknown) =>
    isNamespaceBackupTableExcluded(String(name), excludedTables)

  const log = (fields: Record<string, unknown>) => {
    console.log(
      JSON.stringify({ event: 'orez_backup', format: options.format, ...fields })
    )
  }

  type SessionQuery = (
    sql: string,
    params?: readonly unknown[]
  ) => Promise<Record<string, any>[]>

  const readMarkerWith = async (query: SessionQuery) => {
    try {
      const rows = await query(
        `SELECT write_seq FROM "${quoteIdentifier(options.markerTable)}" WHERE id = 1`,
        []
      )
      return Number(rows[0]?.write_seq) || 0
    } catch (error) {
      if (/no such table/i.test(errorMessage(error))) return 0
      throw error
    }
  }

  const readMarker = (env: Env, namespace: string) =>
    readMarkerWith((sql, params = []) => options.query(env, namespace, sql, params))

  type ExportTable = {
    name: string
    sql: string
    indexes: string[]
    triggers: string[]
    columns: string[]
  }

  /** cursor carried between serialization chunks. */
  type ScanCursor = {
    tableIndex: number
    tableOpened: boolean
    rowidCursor: number
    limit: number
  }

  type ScanLine = { bytes: Uint8Array; digested: boolean }

  const encoder = new TextEncoder()

  const encodeLine = (value: unknown, digested = true): ScanLine => ({
    bytes: encoder.encode(`${JSON.stringify(value)}\n`),
    digested,
  })

  const readScanSchema = ({
    marker,
    schema: master,
    columns,
    tables: snapshotTables,
  }: NamespaceBackupSnapshot) => {
    const included = new Set(snapshotTables)
    const unorderedTables = master.filter(
      (row) => row.type === 'table' && included.has(row.name)
    )
    const tableNames = unorderedTables.map((row) => String(row.name))
    const tableNamesBySqlIdentity = tableIdentities(tableNames)
    // sqlite_master already carries every CREATE statement in this bounded
    // schema read. Derive FK edges from those statements instead of asking
    // pragma_foreign_key_list to re-walk the complete schema once per table.
    const dependencies = new Map(
      unorderedTables.map((table) => [
        String(table.name),
        tableDependencies(table.sql, String(table.name), tableNamesBySqlIdentity),
      ])
    )
    const orderedNames = dependencyOrder(tableNames, dependencies)
    const tableByName = new Map(
      unorderedTables.map((table) => [String(table.name), table])
    )
    const indexes = master.filter(
      (row) => row.type === 'index' && !isExcluded(row.name) && !isExcluded(row.tbl_name)
    )
    const triggers = master.filter(
      (row) =>
        row.type === 'trigger' &&
        row.sql != null &&
        !isNamespaceBackupTriggerExcluded(
          String(row.name),
          String(row.tbl_name),
          excludedTables
        )
    )
    const tables: ExportTable[] = []
    for (const name of orderedNames) {
      const row = tableByName.get(name)!
      const sql = String(row.sql)
      tables.push({
        name,
        sql,
        columns: Object.hasOwn(columns, name) ? columns[name]! : [],
        indexes: indexes
          .filter((index) => index.tbl_name === name)
          .map((index) => String(index.sql)),
        triggers: triggers
          .filter((trigger) => trigger.tbl_name === name)
          .map((trigger) => String(trigger.sql)),
      })
    }
    return { marker, tables }
  }

  /** page immutable snapshot rows through their generation-bound lease. */
  const readScanChunk =
    (
      tables: readonly ExportTable[],
      cursor: ScanCursor,
      scanChunkBytes: number,
      emptyTables: ReadonlySet<string>
    ) =>
    async (lease: NamespaceBackupSnapshot['lease']) => {
      const lines: ScanLine[] = []
      const tableRows = new Map<string, number>()
      const next: ScanCursor = { ...cursor }
      let produced = 0
      const openNextTable = () => {
        next.tableIndex++
        next.tableOpened = false
        next.rowidCursor = 0
        next.limit = 200
      }
      while (next.tableIndex < tables.length && produced < scanChunkBytes) {
        const table = tables[next.tableIndex]!
        if (!next.tableOpened) {
          const line = encodeLine({
            kind: 'table',
            name: table.name,
            sql: table.sql,
            indexes: table.indexes,
            ...(table.triggers.length > 0 ? { triggers: table.triggers } : {}),
          })
          lines.push(line)
          produced += line.bytes.byteLength
          next.tableOpened = true
          if (!tableRows.has(table.name)) tableRows.set(table.name, 0)
          if (emptyTables.has(table.name)) {
            openNextTable()
            continue
          }
        }
        const usedLimit = next.limit
        const rows = await lease.readPage(table.name, next.rowidCursor, usedLimit)
        if (rows.length === 0) {
          openNextTable()
          continue
        }
        const lastRowid = rows.at(-1)?.__orez_backup_rowid
        if (
          typeof lastRowid !== 'number' ||
          !Number.isSafeInteger(lastRowid) ||
          lastRowid <= next.rowidCursor
        ) {
          throw new Error('backup page did not advance its rowid cursor')
        }
        next.rowidCursor = lastRowid
        const sourceRows = rows.map((row) =>
          Object.fromEntries(
            table.columns.map((column, index) => [
              column,
              normalizeBackupCellValue(row[`c${index}`]),
            ])
          )
        )
        const line = encodeLine({ kind: 'rows', table: table.name, rows: sourceRows })
        lines.push(line)
        produced += line.bytes.byteLength
        tableRows.set(table.name, (tableRows.get(table.name) ?? 0) + rows.length)
        const perRow = Math.max(1, Math.ceil(line.bytes.byteLength / rows.length))
        next.limit = Math.max(20, Math.min(1000, Math.floor(chunkTargetBytes / perRow)))
        if (rows.length < usedLimit) openNextTable()
      }
      return { lines, tableRows, next } as const
    }

  /** copy once under writer admission, then stream without fencing live writes. */
  const runScanAttempt = async (
    env: Env,
    namespace: string,
    key: string,
    exportedAt: string,
    scanChunkBytes: number
  ): Promise<{
    outcome: 'scanned'
    marker: number
    tables: number
    rows: number
    tableRows: Record<string, number>
    bytes: number
    parts: number
  }> => {
    const files = options.files(env)
    const snapshotStarted = performance.now()
    const snapshot = await options.snapshot(env, namespace, {
      markerTable: options.markerTable,
      excludedTables: [...excludedTables],
    })
    log({
      phase: 'snapshot',
      outcome: 'success',
      namespace,
      rpcDurationMs: performance.now() - snapshotStarted,
    })
    try {
      const { marker, tables } = readScanSchema(snapshot)

      const upload = await files.createMultipartUpload(key)
      const partUploads: Promise<unknown>[] = []
      let chunks: Uint8Array[] = []
      let bufferedBytes = 0
      let totalBytes = 0
      let rowTotal = 0
      const tableRows = new Map<string, number>()
      const digest = sha256.create()

      // an abort that races an in-flight uploadPart can leave the part behind, and
      // this bucket already carries thousands of orphans. settle first, always.
      const abortUpload = async () => {
        await Promise.allSettled(partUploads)
        await upload.abort().catch(() => {})
      }

      const sendPart = async (value: Uint8Array) => {
        const pending = upload.uploadPart(partUploads.length + 1, value)
        // Nothing awaits this until the scan is done, so keep workerd from
        // reporting a rejection that the final Promise.all will surface anyway.
        void pending.catch(() => {})
        partUploads.push(pending)
        const bound = partUploads.length - maxInflightParts
        if (bound >= 0) await partUploads[bound]
      }

      const flushParts = async (final: boolean) => {
        if (!final && bufferedBytes < partBytes) return
        let merged = new Uint8Array(bufferedBytes)
        let offset = 0
        for (const chunk of chunks) {
          merged.set(chunk, offset)
          offset += chunk.byteLength
        }
        while (merged.byteLength >= partBytes) {
          await sendPart(merged.slice(0, partBytes))
          merged = merged.slice(partBytes)
        }
        if (final && (merged.byteLength > 0 || partUploads.length === 0)) {
          await sendPart(merged)
          merged = new Uint8Array(0)
        }
        chunks = merged.byteLength ? [merged] : []
        bufferedBytes = merged.byteLength
      }

      const appendLine = (line: ScanLine) => {
        if (line.digested) digest.update(line.bytes)
        chunks.push(line.bytes)
        bufferedBytes += line.bytes.byteLength
        totalBytes += line.bytes.byteLength
      }

      try {
        appendLine(
          encodeLine({
            kind: 'header',
            format: options.format,
            integrity: 'sha256',
            ns: namespace,
            exportedAt,
            marker,
            orderedTables: true,
          })
        )
        if (snapshot.inlineRows !== undefined) {
          for (const table of tables) {
            appendLine(
              encodeLine({
                kind: 'table',
                name: table.name,
                sql: table.sql,
                indexes: table.indexes,
                ...(table.triggers.length > 0 ? { triggers: table.triggers } : {}),
              })
            )
            tableRows.set(table.name, 0)
            const tuples = Object.hasOwn(snapshot.inlineRows, table.name)
              ? snapshot.inlineRows[table.name]
              : undefined
            if (!tuples || tuples.length === 0) continue
            let offset = 0
            let limit = 200
            while (offset < tuples.length) {
              const slice = tuples.slice(offset, offset + limit)
              const sourceRows = slice.map((tuple) =>
                Object.fromEntries(
                  table.columns.map((column, index) => [
                    column,
                    normalizeBackupCellValue(tuple[index]),
                  ])
                )
              )
              const line = encodeLine({
                kind: 'rows',
                table: table.name,
                rows: sourceRows,
              })
              appendLine(line)
              tableRows.set(table.name, (tableRows.get(table.name) ?? 0) + slice.length)
              rowTotal += slice.length
              offset += slice.length
              const perRow = Math.max(1, Math.ceil(line.bytes.byteLength / slice.length))
              limit = Math.max(20, Math.min(1000, Math.floor(chunkTargetBytes / perRow)))
              await flushParts(false)
            }
          }
        } else {
          const emptyTables = new Set(snapshot.emptyTables ?? [])
          let cursor: ScanCursor = {
            tableIndex: 0,
            tableOpened: false,
            rowidCursor: 0,
            limit: 200,
          }
          while (cursor.tableIndex < tables.length) {
            const chunk = await readScanChunk(
              tables,
              cursor,
              scanChunkBytes,
              emptyTables
            )(snapshot.lease)
            for (const line of chunk.lines) appendLine(line)
            for (const [table, count] of chunk.tableRows) {
              tableRows.set(table, (tableRows.get(table) ?? 0) + count)
              rowTotal += count
            }
            cursor = chunk.next
            await flushParts(false)
          }
        }
        appendLine(
          encodeLine(
            {
              kind: 'footer',
              tables: tables.length,
              rows: rowTotal,
              sha256: hex(digest.digest()),
            },
            false
          )
        )
        await flushParts(true)
        await upload.complete(await Promise.all(partUploads))
      } catch (error) {
        await abortUpload()
        throw error
      }

      return {
        outcome: 'scanned',
        marker,
        tables: tables.length,
        rows: rowTotal,
        tableRows: Object.fromEntries(tableRows),
        bytes: totalBytes,
        parts: partUploads.length,
      }
    } finally {
      try {
        await options.dropSnapshot(env, namespace, snapshot.id)
      } catch (error) {
        log({
          phase: 'snapshot_drop',
          outcome: 'error',
          namespace,
          error: errorMessage(error),
        })
      } finally {
        snapshot.lease[Symbol.dispose]()
      }
    }
  }

  const exportNamespace = async (
    env: Env,
    namespace: string,
    exportOptions: NamespaceBackupExportOptions = {}
  ): Promise<NamespaceBackupExportResult> => {
    const startedAt = Date.now()
    const requestedScanChunkBytes =
      exportOptions.scanChunkBytes ?? configuredScanChunkBytes
    if (!Number.isSafeInteger(requestedScanChunkBytes) || requestedScanChunkBytes < 1) {
      throw new TypeError('backup scanChunkBytes must be a positive safe integer')
    }
    const files = options.files(env)
    const exportedAt = new Date().toISOString()
    const key = `${backupPrefix(namespace)}${Date.now()}.ndjson`
    let scan: Awaited<ReturnType<typeof runScanAttempt>>
    try {
      scan = await runScanAttempt(
        env,
        namespace,
        key,
        exportedAt,
        requestedScanChunkBytes
      )
    } catch (error) {
      log({
        phase: 'export_upload',
        outcome: 'error',
        namespace,
        scanChunkBytes: requestedScanChunkBytes,
        durationMs: Date.now() - startedAt,
        error: errorMessage(error),
      })
      throw error
    }
    const summary = {
      ns: namespace,
      key,
      exportedAt,
      marker: scan.marker,
      tables: scan.tables,
      rows: scan.rows,
      tableRows: scan.tableRows,
      bytes: scan.bytes,
      parts: scan.parts,
    }
    let keepPreviousLatest = false
    if (scan.rows === 0) {
      try {
        const previous = await files.get(`${backupPrefix(namespace)}latest.json`)
        if (previous) {
          const previousSummary = (await previous.json()) as { rows?: unknown }
          keepPreviousLatest = Number(previousSummary.rows) > 0
        }
      } catch {
        // A missing/corrupt pointer must not prevent a new valid backup.
      }
    }
    if (!keepPreviousLatest) {
      await files.put(`${backupPrefix(namespace)}latest.json`, JSON.stringify(summary))
    }
    log({
      phase: 'export',
      outcome: 'success',
      namespace,
      scanChunkBytes: requestedScanChunkBytes,
      durationMs: Date.now() - startedAt,
      rows: summary.rows,
      bytes: summary.bytes,
      parts: summary.parts,
    })
    return { outcome: 'exported', summary }
  }

  const importNamespace = async (
    env: Env,
    namespace: string,
    key: string,
    importOptions: { allowNonEmpty?: boolean } = {}
  ): Promise<NamespaceRestoreSummary> => {
    const startedAt = Date.now()
    const files = options.files(env)
    const validationObject = await files.get(key)
    if (!validationObject?.body) throw new Error(`backup object not found: ${key}`)

    type TableEntry = {
      name: string
      sql: string
      indexes: string[]
      triggers: string[]
    }
    let validatedHeader:
      | {
          ns?: unknown
          format?: unknown
          integrity?: unknown
          orderedTables?: unknown
        }
      | undefined
    let validatedFooter: { rows?: unknown; sha256?: unknown } | undefined
    let validatedRows = 0
    const validationDigest = sha256.create()
    const tableEntries: TableEntry[] = []
    const seenTables = new Set<string>()
    for await (const line of ndjsonLines(validationObject.body)) {
      const entry = JSON.parse(line) as Record<string, any>
      if (entry.kind === 'header') {
        if (validatedHeader) throw new Error('backup contains multiple headers')
        if (!acceptedFormats.has(String(entry.format))) {
          throw new Error(`unsupported backup format: ${entry.format}`)
        }
        validatedHeader = entry
      } else if (entry.kind === 'table') {
        const name = String(entry.name ?? '')
        if (!name || seenTables.has(name)) {
          throw new Error(`invalid or duplicate backup table: ${name}`)
        }
        seenTables.add(name)
        tableEntries.push({
          name,
          sql: String(entry.sql ?? ''),
          indexes: Array.isArray(entry.indexes)
            ? entry.indexes.map((sql: unknown) => String(sql))
            : [],
          triggers: Array.isArray(entry.triggers)
            ? entry.triggers.map((sql: unknown) => String(sql))
            : [],
        })
      } else if (entry.kind === 'rows') {
        if (!Array.isArray(entry.rows) || !seenTables.has(String(entry.table))) {
          throw new Error('invalid backup rows entry')
        }
        validatedRows += entry.rows.length
      } else if (entry.kind === 'footer') {
        if (validatedFooter) throw new Error('backup contains multiple footers')
        validatedFooter = entry
      } else {
        throw new Error(`unsupported backup entry kind: ${String(entry.kind)}`)
      }
      if (entry.kind !== 'footer') validationDigest.update(encoder.encode(`${line}\n`))
    }
    if (!validatedHeader || !validatedFooter) {
      throw new Error(`backup is truncated or not a supported dump`)
    }
    if (Number(validatedFooter.rows) !== validatedRows) {
      throw new Error(
        `backup row count mismatch: footer says ${validatedFooter.rows}, read ${validatedRows}`
      )
    }

    if (
      validatedHeader.integrity !== undefined &&
      validatedHeader.integrity !== 'sha256'
    ) {
      throw new Error(
        `unsupported backup integrity: ${String(validatedHeader.integrity)}`
      )
    }

    const statedDigest =
      typeof validatedFooter.sha256 === 'string' ? validatedFooter.sha256 : null
    const actualDigest = hex(validationDigest.digest())
    const requiresDigest =
      validatedHeader.integrity === 'sha256' ||
      String(validatedHeader.format) === 'orez-backup-v2'
    if (requiresDigest && statedDigest === null) {
      throw new Error('backup footer is missing its sha256 digest')
    }
    if (statedDigest !== null && statedDigest !== actualDigest) {
      throw new Error('backup sha256 digest mismatch')
    }
    log({
      phase: 'restore_validation',
      outcome: 'success',
      namespace,
      durationMs: Date.now() - startedAt,
      rows: validatedRows,
      digest: statedDigest === null ? 'legacy_absent' : 'verified',
    })

    // This is the same schema query restore already needed for dependency-safe
    // drops, moved before the first mutation. Default restores are fresh-only;
    // destructive replacement requires an explicit operator override.
    const liveTableRows = await options.query(
      env,
      namespace,
      "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND sql IS NOT NULL ORDER BY name",
      []
    )
    const liveTableNames = liveTableRows
      .map((row) => String(row.name ?? ''))
      .filter((name) => name && !isExcluded(name))
    if (liveTableNames.length > 0 && importOptions.allowNonEmpty !== true) {
      throw new Error(
        `restore target is not empty (${liveTableNames.length} application tables); pass the explicit replacement override`
      )
    }

    const object = await files.get(key)
    if (!object?.body) throw new Error(`backup object disappeared during restore: ${key}`)
    if (validationObject.etag && object.etag && validationObject.etag !== object.etag) {
      throw new Error('backup object changed between validation and restore')
    }

    await options.beforeImport?.(env, namespace)

    const liveTables = tableIdentities(liveTableRows.map((row) => String(row.name)))
    for (const name of REPLICATION_BOOKKEEPING_TABLES) {
      if (!liveTables.has(name)) continue
      try {
        await options.query(env, namespace, `DELETE FROM "${quoteIdentifier(name)}"`, [])
      } catch {
        // Fresh namespaces do not have every bookkeeping table.
      }
    }

    const header = validatedHeader
    const footer = validatedFooter
    let rowTotal = 0
    let skippedRows = 0
    const tableNames = tableEntries
      .map((entry) => entry.name)
      .filter((name) => !isExcluded(name))
    const bufferedRows = new Map<string, Record<string, unknown>[]>()
    const insertSql = new Map<string, string>()

    const statementsForRows = (
      name: string,
      rows: readonly Record<string, unknown>[]
    ): NamespaceBackupStatement[] =>
      rows.map((row) => {
        const columns = Object.keys(row)
        const specialCols: Array<readonly [number, 'i' | 'r' | 'inf' | 'ninf']> = []
        const params: unknown[] = []
        for (let index = 0; index < columns.length; index++) {
          const column = columns[index]!
          const value = row[column]
          if (isNamespaceBackupInt64Value(value)) {
            specialCols.push([index, 'i'])
            params.push(value.$orezInt64)
          } else if (isNamespaceBackupBlobValue(value)) {
            // bind raw bytes directly so >1 MiB BLOBs stay under SQLite/workerd's
            // 2 MiB value limit instead of doubling as hex text through unhex(?).
            params.push(hexToBytes(value.$orezBlob))
          } else if (isNamespaceBackupRealValue(value)) {
            if (value.$orezReal === 'Inf') {
              specialCols.push([index, 'inf'])
            } else if (value.$orezReal === '-Inf') {
              specialCols.push([index, 'ninf'])
            } else {
              specialCols.push([index, 'r'])
              params.push(value.$orezReal)
            }
          } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
            // workerd binds JS numbers as SQLite REAL unless cast in SQL;
            // integer-valued REALs are tagged $orezReal above so safe JSON
            // integers restore with exact INTEGER storage class everywhere.
            specialCols.push([index, 'i'])
            params.push(String(value))
          } else if (value !== null && typeof value === 'object') {
            throw new Error(`unsupported backup cell object in ${name}.${column}`)
          } else {
            params.push(value)
          }
        }
        const signature =
          specialCols.length === 0
            ? `${name}\0${columns.join('\0')}`
            : `${name}\0${columns.join('\0')}\0s:${specialCols.map(([i, t]) => `${t}${i}`).join(',')}`
        let sql = insertSql.get(signature)
        if (!sql) {
          const specialMap = specialCols.length > 0 ? new Map(specialCols) : null
          sql =
            `INSERT INTO "${quoteIdentifier(name)}" (` +
            columns.map((column) => `"${quoteIdentifier(column)}"`).join(', ') +
            `) VALUES (${columns
              .map((_, index) => {
                const kind = specialMap?.get(index)
                if (kind === 'i') return 'CAST(? AS INTEGER)'
                if (kind === 'r') return 'CAST(? AS REAL)'
                if (kind === 'inf') return '9e999'
                if (kind === 'ninf') return '-9e999'
                return '?'
              })
              .join(', ')})`
          insertSql.set(signature, sql)
        }
        return {
          sql,
          params,
        }
      })

    const insertRows = async (name: string, rows: readonly Record<string, unknown>[]) => {
      for (let offset = 0; offset < rows.length; offset += 400) {
        await options.batch(
          env,
          namespace,
          statementsForRows(name, rows.slice(offset, offset + 400))
        )
      }
      rowTotal += rows.length
    }

    const dropNames = [...new Set([...tableNames, ...liveTableNames])]
    const dropNamesBySqlIdentity = tableIdentities(dropNames)
    const dropDependencies = new Map(
      liveTableRows
        .map((row) => ({ name: String(row.name ?? ''), sql: row.sql }))
        .filter((row) => row.name && !isExcluded(row.name))
        .map((row) => [
          row.name,
          tableDependencies(row.sql, row.name, dropNamesBySqlIdentity),
        ])
    )
    // a captured-table drop rewrites `_orez_cdc_tables` in that same statement,
    // so the registry has to outlive every other drop. an older backup can then
    // replace a live object instead of dying on the missing registry.
    const cdcBookkeeping = ['_orez_cdc_tables']
    for (const name of dropNames) {
      if (cdcBookkeeping.includes(name)) continue
      const dependencies = new Set(dropDependencies.get(name) ?? [])
      let changed = false
      for (const book of cdcBookkeeping) {
        const canonical = dropNamesBySqlIdentity.get(book)
        if (!canonical || canonical === name) continue
        if (dependencies.has(canonical)) continue
        dependencies.add(canonical)
        changed = true
      }
      if (changed) dropDependencies.set(name, [...dependencies])
    }
    const dropStatements = dependencyOrder(dropNames, dropDependencies)
      .reverse()
      .map((name) => ({
        sql: `DROP TABLE IF EXISTS "${quoteIdentifier(name)}"`,
      }))
    // workerd's DROP TABLE schema work grows with the number of live tables.
    // Keep each destructive storage transaction small even though ordinary
    // row inserts can safely use the larger 400-statement import batches.
    const destructiveBatchSize = 40
    for (let offset = 0; offset < dropStatements.length; offset += destructiveBatchSize) {
      await options.batch(
        env,
        namespace,
        dropStatements.slice(offset, offset + destructiveBatchSize)
      )
    }
    const includedEntries = tableEntries.filter((entry) => !isExcluded(entry.name))
    for (let offset = 0; offset < includedEntries.length; offset += 400) {
      await options.batch(
        env,
        namespace,
        includedEntries.slice(offset, offset + 400).map((entry) => ({
          sql: entry.sql,
        }))
      )
    }

    for await (const line of ndjsonLines(object.body)) {
      const entry = JSON.parse(line) as Record<string, any>
      if (entry.kind === 'header') {
      } else if (entry.kind === 'table') {
      } else if (entry.kind === 'rows') {
        if (isExcluded(entry.table)) {
          skippedRows += entry.rows.length
          continue
        }
        const name = String(entry.table)
        if (validatedHeader.orderedTables === true) {
          await insertRows(name, entry.rows)
        } else {
          const rows = bufferedRows.get(name) ?? []
          for (const row of entry.rows) rows.push(row)
          bufferedRows.set(name, rows)
        }
      } else if (entry.kind === 'footer') {
      }
    }

    if (validatedHeader.orderedTables !== true) {
      const tableNamesBySqlIdentity = tableIdentities(tableNames)
      const dependencies = new Map(
        includedEntries.map((entry) => [
          entry.name,
          tableDependencies(entry.sql, entry.name, tableNamesBySqlIdentity),
        ])
      )
      const ordered = dependencyOrder(tableNames, dependencies)
      for (const name of ordered) await insertRows(name, bufferedRows.get(name) ?? [])
    }

    const indexStatements = includedEntries.flatMap((entry) =>
      entry.indexes.map((sql) => ({ sql }))
    )
    for (let offset = 0; offset < indexStatements.length; offset += 400) {
      await options.batch(env, namespace, indexStatements.slice(offset, offset + 400))
    }

    // create application triggers after rows and indexes land so restored rows
    // do not fire triggers during import.
    const triggerStatements = includedEntries.flatMap((entry) =>
      entry.triggers.map((sql) => ({ sql }))
    )
    for (let offset = 0; offset < triggerStatements.length; offset += 400) {
      await options.batch(env, namespace, triggerStatements.slice(offset, offset + 400))
    }

    if (Number(footer.rows) !== rowTotal + skippedRows) {
      throw new Error(
        `row count mismatch: footer says ${footer.rows}, imported ${rowTotal} + skipped bookkeeping ${skippedRows}`
      )
    }
    const counts = new Map<string, number>()
    for (const name of tableNames) {
      const rows = await options.query(
        env,
        namespace,
        `SELECT COUNT(*) AS n FROM "${quoteIdentifier(name)}"`,
        []
      )
      counts.set(name, Number(rows[0]?.n) || 0)
    }
    await options.afterImport?.(env, namespace)
    const summary = {
      ok: true,
      ns: namespace,
      key,
      sourceNs: String(header.ns ?? ''),
      tables: tableNames.length,
      rows: rowTotal,
      counts: Object.fromEntries(counts),
    } as const
    log({
      phase: 'restore',
      outcome: 'success',
      namespace,
      durationMs: Date.now() - startedAt,
      rows: rowTotal,
      tables: tableNames.length,
      replacement: importOptions.allowNonEmpty === true,
    })
    return summary
  }

  const pruneBackups = async (env: Env, namespace: string) => {
    const files = options.files(env)
    const prefix = backupPrefix(namespace)
    const listed = await files.list({ prefix })
    const dumps = (listed.objects ?? [])
      .filter((object) => /\/\d+\.(ndjson|json)$/.test(object.key))
      .sort((left, right) => (left.key < right.key ? -1 : 1))
    const retained = namespace === controlPlaneNamespace ? keepControlPlane : keep
    const excess = dumps.slice(0, Math.max(0, dumps.length - retained))
    if (excess.length > 0) {
      await files.delete(excess.map((object) => object.key))
    }
  }

  const runScheduledBackups = async (env: Env) => {
    const started = Date.now()
    const namespaces = [...(await options.listNamespaces(env))]
    for (let index = namespaces.length - 1; index > 0; index--) {
      const other = Math.floor(Math.random() * (index + 1))
      ;[namespaces[index], namespaces[other]] = [namespaces[other], namespaces[index]]
    }
    let exported = 0
    let skipped = 0
    let failed = 0
    for (const namespace of namespaces) {
      if (Date.now() - started > runBudgetMs) {
        log({
          phase: 'scheduled',
          outcome: 'budget_exhausted',
          durationMs: Date.now() - started,
        })
        break
      }
      try {
        const marker = await readMarker(env, namespace)
        const latest = await options
          .files(env)
          .get(`${backupPrefix(namespace)}latest.json`)
        if (latest) {
          const previous = (await latest.json()) as { marker?: unknown }
          if (Number(previous.marker) === marker) {
            skipped++
            continue
          }
        }
        const result = await exportNamespace(env, namespace)
        await pruneBackups(env, namespace)
        exported++
        log({
          phase: 'scheduled_namespace',
          outcome: 'success',
          namespace,
          rows: result.summary.rows,
          bytes: result.summary.bytes,
        })
      } catch (error) {
        failed++
        log({
          phase: 'scheduled_namespace',
          outcome: 'error',
          namespace,
          error: errorMessage(error),
        })
      }
    }
    log({
      phase: 'scheduled',
      outcome: failed > 0 ? 'partial' : 'success',
      exported,
      skipped,
      failed,
      durationMs: Date.now() - started,
    })
    return { exported, skipped, failed }
  }

  return {
    backupPrefix,
    readMarker,
    exportNamespace,
    importNamespace,
    pruneBackups,
    runScheduledBackups,
  }
}
