import { sqlStatementTokens, stripPublicPrefix } from '../do-sql-tracking.js'

import type { TrackedOperation } from './tx-journal.js'
import type { DurableSqlStorage } from './watermark.js'

/** Bump whenever the generated trigger bodies change. */
export const CDC_SCHEMA_VERSION = 5

export const PENDING_CHANGES_TABLE = '_zero_pending_changes'
const CDC_TABLES = '_orez_cdc_tables'
// the transaction the running statement belongs to, read by every capture
// trigger; '' outside a transaction.
const CDC_CONTEXT = '_orez_cdc_context'
// version 3 triggers staged each change here before it was copied into the
// pending journal; dropped once every trigger is rebuilt.
const RETIRED_CDC_BUFFER = '_orez_cdc_buffer'
const CDC_TRIGGER_PREFIX = '_orez_cdc_'
const JSON_OBJECT_COLUMNS_PER_CHUNK = 50

export interface CdcTableRegistration {
  /** Physical, flattened SQLite table name. */
  physicalTableName: string
  /** Schema-qualified identity exposed in `_zero_changes`. */
  tableName: string
  /** Optional known column list. The live SQLite schema remains authoritative. */
  columns?: string[]
  /** False captures before/after images for transaction rollback only. */
  publish?: boolean
  /** host-inferred rollback capture, superseded by an explicit registration. */
  automatic?: boolean
}

/**
 * A row image in storage-journal form: one tagged string per column, carrying
 * the value's SQLite storage class and an exact, lossless payload. This is the
 * undo encoding, deliberately separate from the Zero wire encoding that
 * `journalToWire` derives.
 */
export type JournalRecord = Record<string, string>

export interface CapturedRowChange {
  physicalTableName: string
  tableName: string
  op: 'INSERT' | 'UPDATE' | 'DELETE'
  /** Zero wire image (JSON-safe; blobs as postgres bytea text). */
  rowData: Record<string, unknown> | null
  oldData: Record<string, unknown> | null
  /** Lossless storage-journal image used only for undo. */
  rowJournal: JournalRecord | null
  oldJournal: JournalRecord | null
  /** Exact decimal rowid text, or null for WITHOUT ROWID tables. */
  newRowid: string | null
  oldRowid: string | null
  /** Omitted for normal published changes; false means rollback-only. */
  publish?: boolean
  /** The pending journal row the capture trigger wrote. */
  pendingID: number
  /** The transaction the statement ran in, or '' outside one. */
  transactionID: string
}

export interface SuspendedCdcTable {
  automatic?: boolean
  physicalTableName: string
  tableName: string
  publish?: boolean
}

/** Stable-identity and writability metadata read from the live SQLite schema. */
export interface TableIdentity {
  /** rowid alias usable in SQL, or null when absent or shadowed. */
  rowidAlias: string | null
  /** The INTEGER PRIMARY KEY column, which *is* the rowid, when one exists. */
  rowidColumn: string | null
  withoutRowid: boolean
  autoIncrement: boolean
  /** primary key or non-null unique-index columns in key order. */
  keyColumns: string[]
  /** Columns undo may write. Excludes generated columns. */
  writableColumns: string[]
  /** Every column captured in a row image, generated columns included. */
  columns: string[]
}

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`
}

function triggerStem(table: string): string {
  const bytes = new TextEncoder().encode(table)
  let encoded = ''
  for (const byte of bytes) encoded += byte.toString(16).padStart(2, '0')
  return `${CDC_TRIGGER_PREFIX}${encoded}`
}

function triggerNames(table: string): string[] {
  const stem = triggerStem(table)
  return [`${stem}_insert`, `${stem}_update`, `${stem}_delete`]
}

// ── storage-journal value codec ────────────────────────────────────────────
//
// Every column is captured as a tagged string so the undo path can rebuild the
// exact SQLite value, storage class included:
//
//   n            NULL
//   i<decimal>   INTEGER, full signed 64-bit range as text
//   r<%!.17g>    REAL, 17 significant digits round-trips a double exactly.
//                'Inf'/'-Inf' for the infinities.
//   s<text>      TEXT
//   b<hex>       BLOB, lowercase hex
//
// A JSON number cannot carry an int64 (JSON.parse silently rounds anything past
// 2^53), CAST(real AS TEXT) is lossy (SQLite's default 15 digits turns
// MAX_DOUBLE into Inf), and SQLite's JSON functions reject BLOB values outright.
// Text tags dodge all three, plus every driver's differing int64/BigInt support.

/**
 * Build the SQL expression that encodes one column for the journal.
 *
 * The `!` in `%!.17g` is SQLite's alternate-form-2 flag and it is load-bearing:
 * it forces all 17 requested digits. Plain `%.17g` still applies SQLite's
 * shortest-representation logic and silently drops digits, which turns
 * MAX_DOUBLE into a value that reads back as `Inf` and collapses
 * 0.30000000000000004 to 0.3. Do not "simplify" it away.
 */
function journalValueSql(alias: 'NEW' | 'OLD', column: string): string {
  const value = `${alias}.${quoteIdent(column)}`
  return (
    `CASE typeof(${value})` +
    ` WHEN 'integer' THEN 'i' || CAST(${value} AS TEXT)` +
    ` WHEN 'real' THEN 'r' || printf('%!.17g', ${value})` +
    ` WHEN 'text' THEN 's' || ${value}` +
    ` WHEN 'blob' THEN 'b' || lower(hex(${value}))` +
    ` ELSE 'n' END`
  )
}

// SQLite's CAST is forgiving in exactly the wrong way for a journal: it reads
// '12junk' as 12 and 'junk' as 0.0, so a corrupt payload would restore a
// plausible but wrong value instead of failing. Every numeric payload is
// therefore checked against the canonical form this codec emits.
const INTEGER_PAYLOAD = /^-?(?:0|[1-9]\d*)$/
const REAL_PAYLOAD = /^-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/
const INT64_MIN = -(2n ** 63n)
const INT64_MAX = 2n ** 63n - 1n

function integerPayload(body: string): string {
  if (!INTEGER_PAYLOAD.test(body)) {
    throw new Error(`cdc journal: corrupt integer payload ${JSON.stringify(body)}`)
  }
  // An out-of-range literal saturates rather than errors, which would restore a
  // clamped value under the same silent-corruption failure mode.
  const value = BigInt(body)
  if (value < INT64_MIN || value > INT64_MAX) {
    throw new Error(`cdc journal: integer payload out of int64 range ${body}`)
  }
  return body
}

function realPayload(body: string): string {
  if (body === 'Inf' || body === '-Inf') return body
  if (REAL_PAYLOAD.test(body)) {
    const value = Number(body)
    const mantissa = body.split(/[eE]/, 1)[0] ?? body
    if (Number.isFinite(value) && (value !== 0 || !/[1-9]/.test(mantissa))) {
      return body
    }
  }
  throw new Error(`cdc journal: corrupt real payload ${JSON.stringify(body)}`)
}

function realFromText(text: string): number {
  if (text === 'Inf') return Number.POSITIVE_INFINITY
  if (text === '-Inf') return Number.NEGATIVE_INFINITY
  return Number(text)
}

/**
 * Convert a journal image to the Zero wire image: plain JSON, with blobs in
 * postgres's bytea text format, which is what the pgoutput consumer downstream
 * of `_zero_changes` expects.
 */
function journalToWire(record: JournalRecord | null): Record<string, unknown> | null {
  if (!record) return null
  const wire: Record<string, unknown> = {}
  for (const [column, encoded] of Object.entries(record)) {
    const body = encoded.slice(1)
    switch (encoded[0]) {
      case 'i': {
        // A JSON number cannot hold an int64. Past 2^53 the nearest double is a
        // different integer, so a snowflake id would reach the changefeed as
        // the wrong value. Those keep their exact decimal text; everything in
        // range stays a plain number.
        const exact = integerPayload(body)
        const numeric = Number(exact)
        wire[column] = Number.isSafeInteger(numeric) ? numeric : exact
        break
      }
      case 'r': {
        const real = realPayload(body)
        // JSON.stringify turns JS infinities into null. PostgreSQL accepts
        // these spellings in float text format, and strings remain exact in
        // the JSON-backed change log.
        wire[column] =
          real === 'Inf' ? 'Infinity' : real === '-Inf' ? '-Infinity' : realFromText(real)
        break
      }
      case 's':
        wire[column] = body
        break
      case 'b':
        if (!/^(?:[0-9a-f]{2})*$/.test(body)) {
          throw new Error(`cdc journal: corrupt blob payload ${JSON.stringify(body)}`)
        }
        wire[column] = `\\x${body}`
        break
      case 'n':
        if (body !== '') {
          throw new Error(`cdc journal: corrupt null payload ${JSON.stringify(body)}`)
        }
        wire[column] = null
        break
      default:
        throw new Error(`cdc journal: unknown value tag for column ${column}`)
    }
  }
  return wire
}

/**
 * Rebuild the exact SQLite value for an undo statement. Integers and reals go
 * back through CAST so the full int64 range and every double survive without
 * depending on the driver's numeric binding.
 */
export function journalValueSqlBinding(encoded: string): {
  expr: string
  params: unknown[]
} {
  const body = encoded.slice(1)
  switch (encoded[0]) {
    case 'i':
      return { expr: 'CAST(? AS INTEGER)', params: [integerPayload(body)] }
    case 'r': {
      const real = realPayload(body)
      if (real === 'Inf') return { expr: '9e999', params: [] }
      if (real === '-Inf') return { expr: '-9e999', params: [] }
      return { expr: 'CAST(? AS REAL)', params: [real] }
    }
    case 's':
      return { expr: '?', params: [body] }
    case 'b':
      if (!/^(?:[0-9a-f]{2})*$/.test(body)) {
        throw new Error(`cdc journal: corrupt blob payload ${JSON.stringify(body)}`)
      }
      return { expr: `x'${body}'`, params: [] }
    case 'n':
      if (body !== '') {
        throw new Error(`cdc journal: corrupt null payload ${JSON.stringify(body)}`)
      }
      return { expr: 'NULL', params: [] }
    default:
      // Never fail open to NULL. An unrecognized tag means the journal is
      // corrupt, and quietly restoring the column as NULL would destroy the
      // value the rollback exists to bring back.
      throw new Error(`cdc journal: unknown value tag ${JSON.stringify(encoded)}`)
  }
}

export function parseJournalRecord(value: unknown): JournalRecord | null {
  if (value === null || value === undefined || value === '') return null
  const parsed = typeof value === 'object' ? value : JSON.parse(String(value))
  if (
    parsed === null ||
    Array.isArray(parsed) ||
    typeof parsed !== 'object' ||
    Object.values(parsed).some((encoded) => typeof encoded !== 'string')
  ) {
    throw new Error('cdc journal: corrupt row image')
  }
  return parsed as JournalRecord
}

// ── schema introspection ──────────────────────────────────────────────────

// sqlite's built-in identifier comparison folds ASCII case only.
export function sqliteNoCase(identifier: string): string {
  return identifier.replace(/[A-Z]/g, (character) => character.toLowerCase())
}

// table_list reads the schema cache without charging every index and trigger.
export function mainTableNames(sql: DurableSqlStorage): string[] {
  return sql
    .exec('PRAGMA table_list')
    .toArray()
    .filter((row) => row.schema === 'main' && row.type !== 'view')
    .map((row) => String(row.name))
}

// sqlite_master has no name index. table_list consults the live schema and
// matches case-insensitively, so retain the exact physical name check here.
export function tableExists(sql: DurableSqlStorage, name: string): boolean {
  return sql
    .exec(`PRAGMA table_list(${quoteIdent(name)})`)
    .toArray()
    .some((row) => row.schema === 'main' && row.name === name && row.type !== 'view')
}

/**
 * Read stable-identity metadata from the live schema. Returns null when the
 * table cannot be undone row-by-row (no rowid and no primary or non-null unique key), which keeps
 * capture off it entirely so the caller falls back to table snapshots.
 */
export function tableIdentity(
  sql: DurableSqlStorage,
  table: string
): TableIdentity | null {
  let info: Array<Record<string, unknown>>
  try {
    info = sql.exec(`PRAGMA table_xinfo(${quoteIdent(table)})`).toArray()
  } catch {
    return null
  }
  const columns = info.map((row) => String(row.name ?? '')).filter(Boolean)
  if (columns.length === 0) return null

  const writableColumns = writableColumnsOf(info)
  let keyColumns = info
    .filter((row) => Number(row.pk ?? 0) > 0)
    .sort((a, b) => Number(a.pk ?? 0) - Number(b.pk ?? 0))
    .map((row) => String(row.name ?? ''))
    .filter(Boolean)

  const rowidAlias = detectRowidAlias(sql, table, columns)
  let withoutRowid = false
  if (!rowidAlias) {
    const tables = sql.exec(`PRAGMA table_list(${quoteIdent(table)})`).toArray()
    const metadata = tables.filter((row) => row.schema === 'main' && row.name === table)
    if (
      metadata.length !== 1 ||
      metadata[0].type !== 'table' ||
      (metadata[0].wr !== 0 && metadata[0].wr !== 1)
    )
      return null
    withoutRowid = metadata[0].wr === 1
  }
  if (info.some((row) => Number(row.hidden ?? 0) === 1)) return null
  // A primary key that IS the rowid needs no restoring of its own: writing the
  // column back puts the row at its original rowid.
  //
  // Ask the schema, not the declared type. "INTEGER PRIMARY KEY" is a rowid
  // alias but "INTEGER PRIMARY KEY DESC" is not, and neither is "INT PRIMARY
  // KEY", so matching on the type string gets both wrong. SQLite builds a real
  // index for every primary key EXCEPT a rowid alias, so the absence of an
  // origin='pk' index is the exact test.
  const rowidColumn =
    !withoutRowid && keyColumns.length === 1 && !hasPrimaryKeyIndex(sql, table)
      ? keyColumns[0]
      : null

  if (!rowidAlias && keyColumns.length === 0) {
    for (const index of sql.exec(`PRAGMA index_list(${quoteIdent(table)})`).toArray()) {
      if (Number(index.unique) !== 1 || Number(index.partial) !== 0) continue
      const keys = sql
        .exec(`PRAGMA index_info(${quoteIdent(String(index.name))})`)
        .toArray()
      if (keys.length === 0 || keys.some((key) => Number(key.cid) < 0)) continue
      const names = keys.map((key) => String(key.name))
      if (
        !names.every((name) =>
          info.some((column) => column.name === name && Number(column.notnull) === 1)
        )
      )
        continue
      keyColumns = names
      break
    }
    if (keyColumns.length === 0) return null
  }
  let autoIncrement = false
  if (rowidColumn) {
    const definition = sql
      .exec("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", table)
      .toArray()
    if (definition.length !== 1 || typeof definition[0].sql !== 'string') return null
    autoIncrement = /\bAUTOINCREMENT\b/i.test(
      definition[0].sql.replace(SQL_QUOTED_OR_COMMENT_RE, ' ')
    )
  }
  return {
    rowidAlias,
    rowidColumn,
    withoutRowid,
    autoIncrement,
    keyColumns,
    writableColumns,
    columns,
  }
}

function hasPrimaryKeyIndex(sql: DurableSqlStorage, table: string): boolean {
  try {
    return sql
      .exec(`PRAGMA index_list(${quoteIdent(table)})`)
      .toArray()
      .some((row) => String(row.origin ?? '') === 'pk')
  } catch {
    return true
  }
}

/**
 * table_xinfo.hidden: 0 ordinary, 1 virtual-table hidden, 2 VIRTUAL generated,
 * 3 STORED generated. SQLite refuses to INSERT or UPDATE a generated column, so
 * no restore may ever name one.
 */
function writableColumnsOf(info: Array<Record<string, unknown>>): string[] {
  return info
    .filter((row) => Number(row.hidden ?? 0) === 0)
    .map((row) => String(row.name ?? ''))
    .filter(Boolean)
}

export interface TriggerDefinition {
  name: string
  sql: string
}

/**
 * Drop every trigger on these tables and return their definitions.
 *
 * A restore must not fire the table's own business triggers. Undoing an INSERT
 * with a DELETE would run its AFTER DELETE trigger and write side effects the
 * original transaction never made, and if that side effect lands on a captured
 * table, its CDC trigger stages a phantom change on top. Dropping only the
 * generated CDC triggers leaves both holes open, so every trigger goes.
 */
export function suspendTriggers(
  sql: DurableSqlStorage,
  tables: Iterable<string>
): TriggerDefinition[] {
  const unique = [...new Set(tables)].filter(Boolean)
  if (unique.length === 0) return []
  const placeholders = unique.map(() => '?').join(', ')
  const triggers = sql
    .exec(
      `SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name IN (${placeholders}) ORDER BY name`,
      ...unique
    )
    .toArray()
    .map((row) => ({ name: String(row.name ?? ''), sql: String(row.sql ?? '') }))
    .filter((trigger) => trigger.name && trigger.sql)
  for (const trigger of triggers) {
    sql.exec(`DROP TRIGGER IF EXISTS ${quoteIdent(trigger.name)}`)
  }
  return triggers
}

/** Recreate triggers suspended for a restore, verbatim. */
export function restoreTriggers(
  sql: DurableSqlStorage,
  triggers: TriggerDefinition[]
): void {
  for (const trigger of triggers) sql.exec(trigger.sql)
}

/** The columns a restore is allowed to write. Empty when the table is gone. */
export function writableColumns(sql: DurableSqlStorage, table: string): string[] {
  try {
    return writableColumnsOf(
      sql.exec(`PRAGMA table_xinfo(${quoteIdent(table)})`).toArray()
    )
  } catch {
    return []
  }
}

function detectRowidAlias(
  sql: DurableSqlStorage,
  table: string,
  columns: string[]
): string | null {
  const shadowed = new Set(columns.map((column) => column.toLowerCase()))
  for (const alias of ['_rowid_', 'rowid', 'oid']) {
    if (shadowed.has(alias)) continue
    try {
      sql.exec(`SELECT ${alias} FROM ${quoteIdent(table)} LIMIT 0`).toArray()
      return alias
    } catch {
      // WITHOUT ROWID: no alias resolves, so stop probing.
      return null
    }
  }
  return null
}

// ── trigger generation ────────────────────────────────────────────────────

function jsonPath(column: string): string {
  return quoteLiteral(`$.${JSON.stringify(column)}`)
}

function jsonObject(alias: 'NEW' | 'OLD', columns: string[]): string {
  if (columns.length === 0) return `json_object()`
  const first = columns.slice(0, JSON_OBJECT_COLUMNS_PER_CHUNK)
  let expression = `json_object(${first
    .flatMap((column) => [quoteLiteral(column), journalValueSql(alias, column)])
    .join(', ')})`
  for (
    let offset = JSON_OBJECT_COLUMNS_PER_CHUNK;
    offset < columns.length;
    offset += JSON_OBJECT_COLUMNS_PER_CHUNK
  ) {
    const args = columns
      .slice(offset, offset + JSON_OBJECT_COLUMNS_PER_CHUNK)
      .flatMap((column) => [jsonPath(column), journalValueSql(alias, column)])
    // json_patch implements RFC 7396 and would DELETE keys whose values are
    // SQL/JSON null. json_set preserves those keys while keeping each call
    // below older SQLite builds' function-argument limit.
    expression = `json_set(${expression}, ${args.join(', ')})`
  }
  return expression
}

function rowidSql(alias: 'NEW' | 'OLD', identity: TableIdentity): string {
  if (!identity.rowidAlias) return 'NULL'
  return `CAST(${alias}.${identity.rowidAlias} AS TEXT)`
}

function changedWhen(columns: string[]): string {
  if (columns.length === 0) return '0'
  return columns
    .map((column) => `OLD.${quoteIdent(column)} IS NOT NEW.${quoteIdent(column)}`)
    .join(' OR ')
}

export function unquoteSqlIdentifier(identifier: string): string {
  if (identifier.startsWith('"') && identifier.endsWith('"')) {
    return identifier.slice(1, -1).replace(/""/g, '"')
  }
  if (identifier.startsWith("'") && identifier.endsWith("'")) {
    return identifier.slice(1, -1).replace(/''/g, "'")
  }
  if (identifier.startsWith('`') && identifier.endsWith('`')) {
    return identifier.slice(1, -1).replace(/``/g, '`')
  }
  if (identifier.startsWith('[') && identifier.endsWith(']')) {
    return identifier.slice(1, -1)
  }
  return identifier
}

const SCHEMA_CHANGE_GATE_RE = /\b(?:ALTER|CREATE|DROP)\b/i
const SQL_QUOTED_OR_COMMENT_RE =
  /"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\]|'(?:[^']|'')*'|--[^\r\n]*|\/\*[\s\S]*?\*\/|;/g
const SQL_IDENTIFIER = '(?:"(?:[^"]|"")*"|`(?:[^`]|``)*`|\\[[^\\]]+\\]|[^\\s;(.]+)'
const SQL_TABLE_IDENTIFIER = `(?:'(?:[^']|'')*'|${SQL_IDENTIFIER})`
const SQL_TABLE_NAME = `(${SQL_TABLE_IDENTIFIER})(?:\\s*\\.\\s*(${SQL_TABLE_IDENTIFIER}))?`
const SCHEMA_CHANGE_PATTERNS = [
  {
    pattern: new RegExp(
      `^\\s*ALTER\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?${SQL_TABLE_NAME}`,
      'i'
    ),
    drops: false,
  },
  {
    pattern: new RegExp(
      `^\\s*CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?${SQL_TABLE_NAME}`,
      'i'
    ),
    drops: false,
  },
  {
    pattern: new RegExp(
      `^\\s*DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?${SQL_TABLE_NAME}`,
      'i'
    ),
    drops: true,
  },
] as const

/** read the top-level DML target of each statement, skipping CTE bodies. */
export function rowMutationTargets(
  sql: string
): Array<{ table: string; operation: TrackedOperation }> {
  const targets: Array<{ table: string; operation: TrackedOperation }> = []
  for (const tokens of sqlStatementTokens(sql)) {
    const command = tokens[0]?.toUpperCase()
    if (!command || !['INSERT', 'REPLACE', 'UPDATE', 'DELETE'].includes(command)) continue
    let cursor = 1
    if (tokens[cursor]?.toUpperCase() === 'OR') cursor += 2
    if (command === 'INSERT' || command === 'REPLACE') {
      if (tokens[cursor]?.toUpperCase() !== 'INTO') continue
      cursor++
    } else if (command === 'DELETE') {
      if (tokens[cursor]?.toUpperCase() !== 'FROM') continue
      cursor++
    }
    let table = tokens[cursor]
    if (!table) continue
    if (tokens[cursor + 1] === '.') {
      if (unquoteSqlIdentifier(table).toLowerCase() !== 'main') {
        throw new Error('unsupported SQLite schema in table mutation: ' + table)
      }
      table = tokens[cursor + 2]
      if (!table) continue
    }
    targets.push({
      table: unquoteSqlIdentifier(table),
      operation:
        command === 'INSERT' || command === 'REPLACE'
          ? 'UPSERT'
          : (command as TrackedOperation),
    })
  }
  return targets
}

/**
 * Return physical tables whose SQLite schema may be changed by this statement.
 * The DO compiler emits one SQLite DDL statement at a time and quotes physical
 * names, but accepting every SQLite identifier form also covers direct /exec
 * callers and keeps CDC independent of the compiler.
 */
export function schemaChangePlan(sql: string): {
  targets: string[]
  droppedTables: string[]
} {
  if (!SCHEMA_CHANGE_GATE_RE.test(sql)) return { targets: [], droppedTables: [] }
  // split only outside quoted values/identifiers and strip comments. a value
  // containing DDL is application data, never a schema target or schema error.
  const statements: string[] = []
  let statement = ''
  let offset = 0
  for (const match of sql.matchAll(SQL_QUOTED_OR_COMMENT_RE)) {
    statement += sql.slice(offset, match.index)
    const token = match[0]
    if (token === ';') {
      statements.push(statement)
      statement = ''
    } else {
      statement += token.startsWith('--') || token.startsWith('/*') ? ' ' : token
    }
    offset = match.index + token.length
  }
  statements.push(statement + sql.slice(offset))
  const targets = new Set<string>()
  const droppedTables = new Set<string>()
  for (const statement of statements) {
    for (const { pattern, drops } of SCHEMA_CHANGE_PATTERNS) {
      const match = pattern.exec(statement)
      if (!match) continue
      // DO SQLite has one application schema. never snapshot a main-schema
      // table on behalf of a statement addressing another database.
      if (match[2] && unquoteSqlIdentifier(match[1]).toLowerCase() !== 'main') {
        throw new Error('unsupported SQLite schema in table mutation: ' + match[1])
      }
      const name = match[2] ?? match[1]
      if (name) {
        const table = unquoteSqlIdentifier(name)
        targets.add(table)
        if (drops) droppedTables.add(table)
      }
    }
  }
  return { targets: [...targets], droppedTables: [...droppedTables] }
}

export function schemaChangeTargets(sql: string): string[] {
  return schemaChangePlan(sql).targets
}

export function ensurePendingChangesTable(sql: DurableSqlStorage): void {
  // ids only order the rows of transactions still open, and every commit
  // empties its own: AUTOINCREMENT would bill a sqlite_sequence row per change
  sql.exec(
    `CREATE TABLE IF NOT EXISTS ${PENDING_CHANGES_TABLE} (` +
      'id INTEGER PRIMARY KEY, ' +
      'transaction_id TEXT NOT NULL, ' +
      'physical_table_name TEXT, ' +
      'table_name TEXT NOT NULL, ' +
      'publish INTEGER NOT NULL DEFAULT 1, ' +
      "op TEXT NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')), " +
      'row_data TEXT, ' +
      'old_data TEXT, ' +
      'row_journal TEXT, ' +
      'old_journal TEXT, ' +
      'new_rowid TEXT, ' +
      'old_rowid TEXT, ' +
      'undoable INTEGER NOT NULL DEFAULT 0, ' +
      'created_at INTEGER NOT NULL DEFAULT (unixepoch()))'
  )
  const columns = sql
    .exec(`PRAGMA table_info(${PENDING_CHANGES_TABLE})`)
    .toArray()
    .map((column) => String(column.name ?? ''))
  if (!columns.includes('physical_table_name')) {
    sql.exec(`ALTER TABLE ${PENDING_CHANGES_TABLE} ADD COLUMN physical_table_name TEXT`)
  }
  if (!columns.includes('publish')) {
    sql.exec(
      `ALTER TABLE ${PENDING_CHANGES_TABLE} ADD COLUMN publish INTEGER NOT NULL DEFAULT 1`
    )
  }
  for (const column of ['row_journal', 'old_journal', 'new_rowid', 'old_rowid']) {
    if (columns.includes(column)) continue
    sql.exec(`ALTER TABLE ${PENDING_CHANGES_TABLE} ADD COLUMN ${column} TEXT`)
  }
  if (!columns.includes('undoable')) {
    sql.exec(
      `ALTER TABLE ${PENDING_CHANGES_TABLE} ADD COLUMN undoable INTEGER NOT NULL DEFAULT 0`
    )
    // Rows written before the typed journal claimed row-level undo but only
    // carry the lossy Zero wire image, where a blob is indistinguishable from
    // text and an int64 is already rounded. Restoring from that would corrupt
    // the table, so mark them undoable and let rollback fail loudly on them
    // rather than silently revive a wrong value.
    sql.exec(`UPDATE ${PENDING_CHANGES_TABLE} SET undoable = 1`)
  }
}

interface Registration {
  tableName: string
  columns: string[]
  publish: boolean
  automatic: boolean
  version: number
}

/**
 * Transactional logical-row capture for the authoritative SQLite database.
 *
 * Generated AFTER triggers write full before/after row images into the pending
 * journal in the same SQLite statement as the application write, under the
 * transaction the owner named in the context row. A change outside a
 * transaction is committed to `_zero_changes` before the storage transaction
 * returns; one inside waits in the journal for its commit or rollback.
 * Consequently a failed statement or storage transaction cannot leave an
 * orphaned change.
 *
 * Every mutator of the in-memory registration cache runs inside the owner's
 * storage transaction, so the cache can outlive an abort that rolled its SQLite
 * side back. `reload()` re-derives the whole cache from SQLite and MUST be
 * called on any aborted transaction; see `atomically` in worker.ts.
 */
export class TransactionalCdc {
  #active = false
  #hasPublished = false
  #registrations = new Map<string, Registration>()
  #verified = new Set<string>()
  // what the context row holds (unknown after an aborted transaction), and
  // the last pending row drained. a row present when capture state loads was
  // settled by its statement, except one written outside a transaction by a
  // statement that never drained (a foreign-key action of DDL): the first
  // drain still takes those, from the oldest.
  #context: string | undefined
  #sawOpenTransaction = false
  #drained = 0
  #undrained = 0
  #pendingReady = false
  // undefined until a write asks: telling costs a sqlite_master scan
  #captureStale: boolean | undefined = false
  #loaded = false

  constructor(private readonly sql: DurableSqlStorage) {}

  private ensureLoaded(): void {
    if (this.#loaded) return
    const registrations = this.loadRegistrations()
    this.loadDrainMark(registrations !== null)
    this.adopt(registrations)
  }

  // the last step of a load, so one that throws leaves the state unloaded and
  // the next access tries again instead of writing with capture off
  private adopt(registrations: Map<string, Registration> | null): void {
    this.#registrations = registrations ?? new Map()
    this.syncFlags()
    this.#captureStale = registrations === null ? false : undefined
    this.#loaded = true
  }

  private syncFlags(): void {
    this.#active = this.#registrations.size > 0
    this.#hasPublished = false
    for (const registration of this.#registrations.values()) {
      if (registration.publish) {
        this.#hasPublished = true
        break
      }
    }
  }

  private loadDrainMark(probePending = true): void {
    this.#drained = 0
    this.#undrained = 0
    if (!probePending) return
    let row: Record<string, unknown> | undefined
    try {
      row = this.sql
        .exec(
          'SELECT COALESCE(MAX(id), 0) AS last, ' +
            "COALESCE(MIN(CASE WHEN transaction_id = '' THEN id END), 0) AS undrained " +
            `FROM ${PENDING_CHANGES_TABLE}`
        )
        .one()
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (/no such table/i.test(message)) return
      throw error
    }
    this.#drained = Number(row?.last ?? 0)
    this.#undrained = Number(row?.undrained ?? 0)
  }

  /**
   * Whether a registration still carries an older version's triggers or the
   * pending journal still has an older version's AUTOINCREMENT. The owner
   * upgrades before the first write statement rather than on wake, so an
   * object that is only read never pays the rebuild.
   */
  get captureStale(): boolean {
    this.ensureLoaded()
    return (this.#captureStale ??= this.hasStaleCapture())
  }

  private hasStaleCapture(): boolean {
    for (const registration of this.#registrations.values()) {
      if (registration.version !== CDC_SCHEMA_VERSION) return true
    }
    return this.pendingAutoincrement()
  }

  private pendingAutoincrement(): boolean {
    const [table] = this.sql
      .exec(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        PENDING_CHANGES_TABLE
      )
      .toArray()
    return /\bAUTOINCREMENT\b/i.test(String(table?.sql ?? ''))
  }

  /**
   * Rebuild what an older version left: triggers that may reach the retired
   * staging table, which then drops, and an empty AUTOINCREMENT pending
   * journal. Clears the stale mark first because the rebuild's own statements
   * pass through the owner's write path.
   */
  upgradeCapture(): void {
    this.ensureLoaded()
    this.#captureStale = false
    try {
      if (this.#registrations.size > 0) this.ensureTables()
      this.rebuildStaleTriggers()
      // a journal still holding rows keeps its ids until a later upgrade
      if (
        this.pendingAutoincrement() &&
        this.sql.exec(`SELECT 1 FROM ${PENDING_CHANGES_TABLE} LIMIT 1`).toArray()
          .length === 0
      ) {
        this.sql.exec(`DROP TABLE ${PENDING_CHANGES_TABLE}`)
        this.#pendingReady = false
        this.ensurePendingTable()
        this.#drained = 0
      }
    } catch (error) {
      this.#captureStale = true
      throw error
    }
  }

  /**
   * Pending ids are reused once the rows above them go. Lower the drain mark
   * to the highest remaining row it covered, so the next captured row, whose
   * id exceeds every remaining one, is still drained.
   */
  pendingRowsDeleted(): void {
    this.ensureLoaded()
    if (this.#drained === 0) return
    this.#drained = Number(
      this.sql
        .exec(
          `SELECT COALESCE(MAX(id), 0) AS last FROM ${PENDING_CHANGES_TABLE} WHERE id <= ?`,
          this.#drained
        )
        .toArray()[0]?.last ?? 0
    )
  }

  private rebuildStaleTriggers(): void {
    let upgraded = false
    let snapshot: { tables: Set<string>; triggers: Map<string, string> } | undefined
    for (const [physicalTableName, registration] of [...this.#registrations]) {
      if (registration.version === CDC_SCHEMA_VERSION) continue
      snapshot ??= this.readSchemaSnapshot()
      upgraded = true
      this.ensureTable(
        {
          physicalTableName,
          tableName: registration.tableName,
          publish: registration.publish,
          ...(registration.automatic ? { automatic: true } : null),
        },
        true,
        true,
        snapshot
      )
    }
    // only an older version's triggers wrote the buffer
    if (upgraded && this.tableExists(RETIRED_CDC_BUFFER, snapshot))
      this.sql.exec(`DROP TABLE ${quoteIdent(RETIRED_CDC_BUFFER)}`)
  }

  get active(): boolean {
    this.ensureLoaded()
    return this.#active
  }

  get hasPublishedTables(): boolean {
    this.ensureLoaded()
    return this.#hasPublished
  }

  /** Force the next per-table ensure to re-read SQLite's live schema. */
  invalidateSchema(): void {
    this.#verified.clear()
  }

  /**
   * Re-derive every cached decision from SQLite. Called after an aborted
   * storage transaction, where SQLite rolled back the trigger and metadata
   * writes but this object still remembers making them. Without it a table can
   * stay "registered and verified" in memory with no trigger on disk, and every
   * later write to it is silently uncaptured.
   */
  reload(): void {
    // Build and validate the replacement before publishing it. A corrupt row
    // must fail the request without erasing a still-live capture decision.
    // Verification is different: an aborted transaction may have rolled its
    // triggers back, so no cached verification can survive even a failed load.
    this.#verified.clear()
    this.#context = undefined
    this.#sawOpenTransaction = false
    this.#pendingReady = false
    const registrations = this.loadRegistrations()
    this.loadDrainMark()
    this.adopt(registrations)
  }

  private loadRegistrations(): Map<string, Registration> | null {
    // reload runs before journal rollback; even no-op schema writes can prevent
    // workerd from disabling foreign keys around parent-table restoration.
    let rows: Array<Record<string, unknown>>
    try {
      rows = this.sql.exec(`SELECT * FROM ${quoteIdent(CDC_TABLES)}`).toArray()
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (/no such table/i.test(message)) return null
      throw error
    }
    const registrations = new Map<string, Registration>()
    for (const row of rows) {
      const physicalTable = String(row.physical_table ?? '')
      const tableName = String(row.table_name ?? '')
      if (!physicalTable || !tableName) {
        throw new Error('cdc registrations: corrupt table identity')
      }

      let columns: unknown
      try {
        columns = JSON.parse(String(row.columns_json))
      } catch (error) {
        throw new Error(
          `cdc registrations: corrupt columns_json for ${JSON.stringify(physicalTable)}`,
          { cause: error }
        )
      }
      if (
        !Array.isArray(columns) ||
        columns.length === 0 ||
        columns.some((column) => typeof column !== 'string') ||
        new Set(columns).size !== columns.length
      ) {
        throw new Error(
          `cdc registrations: invalid columns_json for ${JSON.stringify(physicalTable)}`
        )
      }

      const publish = row.publish === undefined ? 1 : Number(row.publish)
      const version = row.schema_version === undefined ? 0 : Number(row.schema_version)
      if (
        (publish !== 0 && publish !== 1) ||
        !Number.isSafeInteger(version) ||
        version < 0
      ) {
        throw new Error(
          `cdc registrations: invalid metadata for ${JSON.stringify(physicalTable)}`
        )
      }
      registrations.set(physicalTable, {
        tableName,
        columns,
        publish: publish === 1,
        automatic: row.automatic === 1,
        version,
      })
    }
    return registrations
  }

  private ensureTables(): void {
    this.sql.exec(
      `CREATE TABLE IF NOT EXISTS ${quoteIdent(CDC_TABLES)} (` +
        'physical_table TEXT PRIMARY KEY, ' +
        'table_name TEXT NOT NULL, ' +
        'columns_json TEXT NOT NULL, ' +
        'publish INTEGER NOT NULL DEFAULT 1, ' +
        `schema_version INTEGER NOT NULL DEFAULT ${CDC_SCHEMA_VERSION}, ` +
        'automatic INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID'
    )
    const tableColumns = this.sql
      .exec(`PRAGMA table_info(${quoteIdent(CDC_TABLES)})`)
      .toArray()
    if (!tableColumns.some((column) => String(column.name) === 'publish')) {
      this.sql.exec(
        `ALTER TABLE ${quoteIdent(CDC_TABLES)} ADD COLUMN publish INTEGER NOT NULL DEFAULT 1`
      )
    }
    if (!tableColumns.some((column) => String(column.name) === 'schema_version')) {
      this.sql.exec(
        `ALTER TABLE ${quoteIdent(CDC_TABLES)} ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 0`
      )
    }
    if (!tableColumns.some((column) => String(column.name) === 'automatic')) {
      this.sql.exec(
        `ALTER TABLE ${quoteIdent(CDC_TABLES)} ADD COLUMN automatic INTEGER NOT NULL DEFAULT 0`
      )
    }
    this.ensurePendingTable()
    // no row until a transaction is named; triggers read a missing row as ''
    this.sql.exec(
      `CREATE TABLE IF NOT EXISTS ${quoteIdent(CDC_CONTEXT)} (` +
        'id INTEGER PRIMARY KEY CHECK (id = 1), transaction_id TEXT NOT NULL)'
    )
  }

  /** The pending journal, created or upgraded once per loaded capture state. */
  ensurePendingTable(): void {
    if (this.#pendingReady) return
    ensurePendingChangesTable(this.sql)
    this.#pendingReady = true
  }

  private readSchemaSnapshot(): { tables: Set<string>; triggers: Map<string, string> } {
    const tables = new Set<string>()
    const triggers = new Map<string, string>()
    for (const row of this.sql
      .exec(
        "SELECT type, name, sql FROM sqlite_master WHERE type IN ('table', 'trigger')"
      )
      .toArray()) {
      const name = String(row.name ?? '')
      if (!name) continue
      if (row.type === 'table') tables.add(name)
      else if (row.type === 'trigger') triggers.set(name, String(row.sql ?? ''))
    }
    return { tables, triggers }
  }

  private tableExists(
    table: string,
    snapshot?: { tables: Set<string>; triggers: Map<string, string> }
  ): boolean {
    return snapshot ? snapshot.tables.has(table) : tableExists(this.sql, table)
  }

  private triggersMatch(
    table: string,
    definitions: string[],
    snapshot?: { tables: Set<string>; triggers: Map<string, string> }
  ): boolean {
    const names = triggerNames(table)
    if (snapshot) {
      return names.every((name) => {
        const sql = snapshot.triggers.get(name)
        return sql !== undefined && definitions.includes(sql)
      })
    }
    const placeholders = names.map(() => '?').join(', ')
    return (
      this.sql
        .exec(
          `SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name IN (${placeholders})`,
          ...names
        )
        .toArray()
        .filter((row) => definitions.includes(String(row.sql))).length === names.length
    )
  }

  private registered(table: string): Registration | null {
    return this.#registrations.get(table) ?? null
  }

  /** Private vs synced for an already-registered physical table. */
  tableVisibility(physicalTable: string): 'private' | 'synced' | null {
    this.ensureLoaded()
    const registration = this.registered(physicalTable)
    if (!registration) return null
    return registration.publish ? 'synced' : 'private'
  }

  /**
   * True when a verified registration can undo this PHYSICAL table row by row,
   * whether or not it publishes. Deliberately a pure query: the transaction
   * journal asks it about tables it did not write, and registering one of those
   * here would both churn the identity a tracked write registers under and, for
   * a cascade child nothing has registered yet, pin it to `publish: false` so
   * its deletes would never reach the changefeed.
   */
  coversRowUndo(physicalTable: string): boolean {
    this.ensureLoaded()
    return this.#registrations.has(physicalTable) && this.#verified.has(physicalTable)
  }

  capturesTable(tableName: string): boolean {
    this.ensureLoaded()
    return (
      this.#active &&
      [...this.#registrations.values()].some(
        (registration) => registration.publish && registration.tableName === tableName
      )
    )
  }

  /** True when a DDL statement must atomically suspend and rebuild CDC triggers. */
  capturesSchemaChange(sql: string): boolean {
    this.ensureLoaded()
    return schemaChangeTargets(sql).some((table) => this.#registrations.has(table))
  }

  private dropTriggers(
    table: string,
    snapshot?: { tables: Set<string>; triggers: Map<string, string> }
  ): void {
    for (const name of triggerNames(table)) {
      if (snapshot) {
        if (!snapshot.triggers.has(name)) continue
        snapshot.triggers.delete(name)
      }
      this.sql.exec(`DROP TRIGGER IF EXISTS ${quoteIdent(name)}`)
    }
  }

  /**
   * Drop generated triggers before SQLite rewrites a captured table. SQLite
   * refuses DROP/RENAME COLUMN while any trigger still references the old row
   * shape. The caller must run this, the DDL, and finishSchemaChange in one
   * storage transaction so capture is never observably disabled.
   */
  beginSchemaChange(sql: string): SuspendedCdcTable[] {
    this.ensureLoaded()
    const suspended: SuspendedCdcTable[] = []
    for (const physicalTableName of schemaChangeTargets(sql)) {
      const registration = this.registered(physicalTableName)
      if (!registration) continue
      this.dropTriggers(physicalTableName)
      this.#verified.delete(physicalTableName)
      suspended.push({
        physicalTableName,
        tableName: registration.tableName,
        ...(registration.publish ? null : { publish: false }),
        ...(registration.automatic ? { automatic: true } : null),
      })
    }
    return suspended
  }

  /** Re-introspect changed tables and rebuild their triggers from the live shape. */
  finishSchemaChange(suspended: SuspendedCdcTable[]): void {
    this.ensureLoaded()
    for (const registration of suspended) {
      if (this.ensureTable(registration, true)) continue
      this.sql.exec(
        `DELETE FROM ${quoteIdent(CDC_TABLES)} WHERE physical_table = ?`,
        registration.physicalTableName
      )
      this.#registrations.delete(registration.physicalTableName)
      this.#verified.delete(registration.physicalTableName)
    }
    this.syncFlags()
  }

  private triggerDefinitions(
    registration: {
      physicalTableName: string
      tableName: string
      publish: boolean
    },
    identity: TableIdentity
  ): string[] {
    const physicalTable = quoteIdent(registration.physicalTableName)
    const logicalTable = quoteLiteral(registration.tableName)
    const [insertName, updateName, deleteName] = triggerNames(
      registration.physicalTableName
    ).map(quoteIdent)
    const columns = identity.columns
    // rollback-only tables never enter the changefeed. Their new image is used
    // only to find the row during undo, so capture its primary key instead of
    // duplicating every value. The old image stays complete because UPDATE and
    // DELETE rollback restore it. This keeps wide internal rows such as the
    // packed ledger below Durable Object SQLite's 2 MB row limit.
    const newRow = jsonObject('NEW', registration.publish ? columns : identity.keyColumns)
    const oldRow = jsonObject('OLD', columns)
    const newRowid = rowidSql('NEW', identity)
    const oldRowid = rowidSql('OLD', identity)
    // each change lands in the pending journal directly, under the
    // transaction the owner named in the context row before the statement.
    const insertInto =
      `INSERT INTO ${PENDING_CHANGES_TABLE} ` +
      '(transaction_id, physical_table_name, table_name, publish, op, ' +
      'row_journal, old_journal, new_rowid, old_rowid, undoable)'

    if (!registration.publish) {
      // rollback-only tables only need capture inside an open multi-statement
      // transaction; outside one, sqlite's storage transaction handles rollback
      // natively with zero pending-journal writes.
      const selectHead = `SELECT transaction_id, ${quoteLiteral(registration.physicalTableName)}, ${logicalTable}, 0`
      const fromOpenTx = `FROM ${quoteIdent(CDC_CONTEXT)} WHERE id = 1 AND transaction_id != ''`
      return [
        `CREATE TRIGGER ${insertName} AFTER INSERT ON ${physicalTable} BEGIN ` +
          `${insertInto} ${selectHead}, 'INSERT', ${newRow}, NULL, ${newRowid}, NULL, 1 ${fromOpenTx}; END`,
        `CREATE TRIGGER ${updateName} AFTER UPDATE ON ${physicalTable} ` +
          `WHEN ${changedWhen(columns)} BEGIN ` +
          `${insertInto} ${selectHead}, 'UPDATE', ${newRow}, ${oldRow}, ${newRowid}, ${oldRowid}, 1 ${fromOpenTx}; END`,
        `CREATE TRIGGER ${deleteName} AFTER DELETE ON ${physicalTable} BEGIN ` +
          `${insertInto} ${selectHead}, 'DELETE', NULL, ${oldRow}, NULL, ${oldRowid}, 1 ${fromOpenTx}; END`,
      ]
    }

    const head =
      `COALESCE((SELECT transaction_id FROM ${quoteIdent(CDC_CONTEXT)} WHERE id = 1), ''), ` +
      `${quoteLiteral(registration.physicalTableName)}, ${logicalTable}, 1`

    return [
      `CREATE TRIGGER ${insertName} AFTER INSERT ON ${physicalTable} BEGIN ` +
        `${insertInto} VALUES (${head}, 'INSERT', ${newRow}, NULL, ${newRowid}, NULL, 1); END`,
      `CREATE TRIGGER ${updateName} AFTER UPDATE ON ${physicalTable} ` +
        `WHEN ${changedWhen(columns)} BEGIN ` +
        `${insertInto} VALUES (${head}, 'UPDATE', ${newRow}, ${oldRow}, ${newRowid}, ${oldRowid}, 1); END`,
      `CREATE TRIGGER ${deleteName} AFTER DELETE ON ${physicalTable} BEGIN ` +
        `${insertInto} VALUES (${head}, 'DELETE', NULL, ${oldRow}, NULL, ${oldRowid}, 1); END`,
    ]
  }

  /**
   * Ensure one table is captured. Returns false when the table does not exist
   * or cannot be undone row-by-row, which leaves the caller on its table
   * snapshot path rather than capturing changes it could never roll back.
   */
  ensureTable(
    registration: CdcTableRegistration,
    refresh = false,
    authoritative = refresh,
    snapshot?: { tables: Set<string>; triggers: Map<string, string> }
  ): boolean {
    this.ensureLoaded()
    const physicalTableName = String(registration.physicalTableName || '')
    const cached = this.registered(physicalTableName)
    const tableName =
      registration.automatic && cached
        ? cached.tableName
        : String(registration.tableName || '')
    // Only an authoritative caller (table registration, syncTables, the
    // schema-change restore) carries the schema's declared capture set, so only
    // it may change whether a table publishes: demoting one to rollback-only
    // capture or promoting it back. Every other ensure keeps the cached state
    // in both directions, except inferred capture yields to explicit metadata:
    // a rollback-only request must never demote an already
    // published table, and a flagless tracked write must never re-promote a
    // table the schema declared private.
    const publish =
      authoritative || !cached || (cached.automatic && !registration.automatic)
        ? registration.publish !== false
        : cached.publish
    const automatic = registration.automatic === true && (!cached || cached.automatic)
    if (
      !refresh &&
      cached?.tableName === tableName &&
      cached.publish === publish &&
      cached.automatic === automatic &&
      cached.version === CDC_SCHEMA_VERSION &&
      this.#verified.has(physicalTableName)
    ) {
      return true
    }
    if (
      !physicalTableName ||
      !tableName ||
      !this.tableExists(physicalTableName, snapshot)
    ) {
      return false
    }

    this.ensureTables()
    // The request's column list is a cache hint, not authority. A backend can
    // race an out-of-band migration with stale metadata; narrowing the trigger
    // to that stale list would silently omit the new column forever.
    const identity = tableIdentity(this.sql, physicalTableName)
    if (!identity) {
      if (cached) {
        this.dropTriggers(physicalTableName, snapshot)
        this.sql.exec(
          `DELETE FROM ${quoteIdent(CDC_TABLES)} WHERE physical_table = ?`,
          physicalTableName
        )
        this.#registrations.delete(physicalTableName)
        this.#verified.delete(physicalTableName)
        this.syncFlags()
      }
      return false
    }
    const capturedColumns = identity.columns
    const definitions = this.triggerDefinitions(
      { physicalTableName, tableName, publish },
      identity
    )
    const previous = this.registered(physicalTableName)
    const unchanged =
      previous?.tableName === tableName &&
      previous.publish === publish &&
      previous.automatic === automatic &&
      previous.version === CDC_SCHEMA_VERSION &&
      JSON.stringify(previous.columns) === JSON.stringify(capturedColumns) &&
      this.triggersMatch(physicalTableName, definitions, snapshot)
    if (!unchanged) {
      this.dropTriggers(physicalTableName, snapshot)
      const names = triggerNames(physicalTableName)
      for (let i = 0; i < definitions.length; i++) {
        this.sql.exec(definitions[i]!)
        if (snapshot) snapshot.triggers.set(names[i]!, definitions[i]!)
      }
      this.sql.exec(
        `INSERT OR REPLACE INTO ${quoteIdent(CDC_TABLES)} ` +
          '(physical_table, table_name, columns_json, publish, schema_version, automatic) VALUES (?, ?, ?, ?, ?, ?)',
        physicalTableName,
        tableName,
        JSON.stringify(capturedColumns),
        publish ? 1 : 0,
        CDC_SCHEMA_VERSION,
        automatic ? 1 : 0
      )
      this.#registrations.set(physicalTableName, {
        tableName,
        columns: capturedColumns,
        publish,
        automatic,
        version: CDC_SCHEMA_VERSION,
      })
    }
    this.#verified.add(physicalTableName)
    this.syncFlags()
    return true
  }

  /** Replace the captured-table set with the caller's authoritative list. */
  syncTables(registrations: CdcTableRegistration[]): void {
    this.ensureLoaded()
    const desired = new Map<string, CdcTableRegistration>()
    for (const registration of registrations ?? []) {
      const physicalTableName = String(registration?.physicalTableName || '')
      const tableName = String(registration?.tableName || '')
      if (!physicalTableName || !tableName) continue
      desired.set(physicalTableName, {
        physicalTableName,
        tableName,
        publish: registration.publish !== false,
        ...(registration.columns?.length
          ? { columns: registration.columns.map(String) }
          : null),
      })
    }

    if (!this.#active && desired.size === 0 && this.#registrations.size === 0) return
    this.ensureTables()
    // read sqlite_master once for the whole sync pass instead of scanning it per
    // table for tableExists, triggersMatch, and each DROP TRIGGER IF EXISTS.
    const snapshot = this.readSchemaSnapshot()
    const installed = [...this.#registrations.keys()]
    for (const table of installed) {
      const registration = this.#registrations.get(table)
      if (desired.has(table) || registration?.publish === false) continue
      this.dropTriggers(table, snapshot)
      this.sql.exec(
        `DELETE FROM ${quoteIdent(CDC_TABLES)} WHERE physical_table = ?`,
        table
      )
      this.#registrations.delete(table)
      this.#verified.delete(table)
    }
    for (const registration of desired.values()) {
      this.ensureTable(registration, true, true, snapshot)
    }
    this.syncFlags()
  }

  /** Name the transaction the next statement's captured changes belong to. */
  setTransaction(transactionID: string): void {
    this.ensureLoaded()
    if (!this.#active) return
    this.#context ??= String(
      this.sql
        .exec(`SELECT transaction_id FROM ${quoteIdent(CDC_CONTEXT)} WHERE id = 1`)
        .toArray()[0]?.transaction_id ?? ''
    )
    if (this.#context === transactionID) {
      if (transactionID !== '') this.#sawOpenTransaction = true
      return
    }
    this.sql.exec(
      `INSERT INTO ${quoteIdent(CDC_CONTEXT)} (id, transaction_id) VALUES (1, ?) ` +
        'ON CONFLICT (id) DO UPDATE SET transaction_id = excluded.transaction_id',
      transactionID
    )
    this.#context = transactionID
    if (transactionID !== '') this.#sawOpenTransaction = true
  }

  /** The changes captured since the last drain, oldest first. */
  drain(): CapturedRowChange[] {
    this.ensureLoaded()
    if (!this.#active) return []
    if (
      this.#context === '' &&
      !this.#hasPublished &&
      this.#undrained === 0 &&
      !this.#sawOpenTransaction
    ) {
      return []
    }
    const rows = this.sql
      .exec(
        'SELECT id, transaction_id, physical_table_name, table_name, publish, op, ' +
          'row_journal, old_journal, new_rowid, old_rowid ' +
          `FROM ${PENDING_CHANGES_TABLE} ` +
          "WHERE (id > ? OR (? > 0 AND id >= ? AND transaction_id = '')) " +
          'AND (row_journal IS NOT NULL OR old_journal IS NOT NULL) ORDER BY id',
        this.#drained,
        this.#undrained,
        this.#undrained
      )
      .toArray()
    this.#undrained = 0
    if (this.#context === '') this.#sawOpenTransaction = false
    if (rows.length === 0) return []
    this.#drained = Math.max(this.#drained, Number(rows[rows.length - 1]!.id))
    return rows.map((row) => {
      const rowJournal = parseJournalRecord(row.row_journal)
      const oldJournal = parseJournalRecord(row.old_journal)
      const publish = Number(row.publish) !== 0
      return {
        physicalTableName: String(row.physical_table_name),
        tableName: String(row.table_name),
        op: String(row.op) as CapturedRowChange['op'],
        rowData: publish ? journalToWire(rowJournal) : null,
        oldData: publish ? journalToWire(oldJournal) : null,
        rowJournal,
        oldJournal,
        newRowid: row.new_rowid === null ? null : String(row.new_rowid),
        oldRowid: row.old_rowid === null ? null : String(row.old_rowid),
        pendingID: Number(row.id),
        transactionID: String(row.transaction_id),
        ...(publish ? null : { publish: false }),
      }
    })
  }
}

/** A pending row's Zero wire image, kept as text or derived from its journal. */
export function pendingWireImage(data: unknown, journal: unknown): string | null {
  if (data !== null && data !== undefined) return String(data)
  const wire = journalToWire(parseJournalRecord(journal))
  return wire ? JSON.stringify(wire) : null
}
