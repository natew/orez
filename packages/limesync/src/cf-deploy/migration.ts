import { createHash } from 'node:crypto'

import { CDC_SCHEMA_VERSION, unquoteSqlIdentifier } from '../cf-do/cdc.js'
import { sqlStatementTokens } from '../do-sql-tracking.js'

import type { CloudflareConfig } from './config.js'

const SENTINEL_LOWER = 'nspfx'
const SENTINEL_PASCAL = 'Nspfx'

function applyPrefix(template: string, cfg: CloudflareConfig): string {
  const pascalName = cfg.name.charAt(0).toUpperCase() + cfg.name.slice(1)
  return template
    .split(SENTINEL_PASCAL)
    .join(pascalName)
    .split(SENTINEL_LOWER)
    .join(cfg.name)
}

export type CloudflareNativeTableShape = {
  columns: Array<{
    name: string
    notNull: boolean
    primaryKeyOrder: number
    sqlType: string
  }>
  name: string
}

export type CloudflareNativeIndexShape = {
  columns: string[]
  name: string
  predicate: string | null
  table: string
  unique: boolean
}

export type CloudflareNativePublicTable = {
  table: string
  publicTable: string
  publish?: boolean
}

/**
 * namespaces that boot a narrower schema than the top-level statements. the
 * selector module exports `bootSetForInstance(instance): string | null`; a
 * name picks that set and null picks the top-level statements. a set's Zero
 * schema metadata, registration, and shape assertion cover only its tables.
 */
export type CloudflareNativeBootSets = {
  selectorImportSpecifier: string
  /** bumped by consumers (e.g. migration runner revision) to force every boot set to reconcile once. */
  runtimeRevision?: string | number
  sets: Record<
    string,
    {
      tables: string[]
      nativeSqlStatements: unknown
      freshSchemaStatements?: string[]
      publicTables?: CloudflareNativePublicTable[]
      expectedTables?: CloudflareNativeTableShape[]
      expectedIndexes?: CloudflareNativeIndexShape[]
    }
  >
}

export type CloudflareMigrationModuleSourceParts =
  | {
      mode: 'noop'
      schemaVersion: string
    }
  | {
      /** SQLite-native schema path for the Rust-sync application worker. */
      mode: 'native'
      schemaVersion: string
      schemaImportSpecifier: string
      nativeSqlStatements: unknown
      freshSchemaStatements?: string[]
      /** publish: false keeps rollback-image capture without a changefeed. */
      publicTables?: CloudflareNativePublicTable[]
      expectedTables?: CloudflareNativeTableShape[]
      expectedIndexes?: CloudflareNativeIndexShape[]
      bootSets?: CloudflareNativeBootSets
    }

// tokenize when emitting the runner, including quoted names and comments.
function withSchemaChanges(statements: unknown) {
  if (!Array.isArray(statements)) return statements
  return statements.map((statement) => {
    const item = typeof statement === 'string' ? { sql: statement } : statement
    if (
      typeof item?.sql !== 'string' ||
      item.rebuildTarget ||
      !/\b(?:ALTER|DROP|INDEX)\b/i.test(item.sql)
    )
      return statement
    const [tokens] = sqlStatementTokens(item.sql)
    if (!tokens) return statement
    const verb = tokens[0]?.toUpperCase()
    const kind = tokens[1]?.toUpperCase()
    if (verb === 'CREATE' && (kind === 'INDEX' || kind === 'UNIQUE')) {
      const start = tokens.indexOf('(')
      if (start < 0) return statement
      const indexNames = tokens
        .slice(start + 1)
        .filter((token) => /^[\w"`[]/.test(token))
        .map(unquoteSqlIdentifier)
      return { ...item, indexNames }
    }
    if (kind !== 'TABLE' || (verb !== 'DROP' && verb !== 'ALTER')) return statement
    let cursor = verb === 'DROP' && tokens[2]?.toUpperCase() === 'IF' ? 4 : 2
    if (tokens[cursor + 1] === '.') cursor += 2
    if (!tokens[cursor]) return statement
    const table = unquoteSqlIdentifier(tokens[cursor++])
    if (verb === 'DROP') return { ...item, retiredTable: table }
    const action = tokens[cursor++]?.toUpperCase()
    if (action !== 'DROP' && action !== 'RENAME' && action !== 'ADD') return statement
    if (
      action === 'RENAME' &&
      tokens[cursor]?.toUpperCase() === 'TO' &&
      tokens[cursor + 1]
    )
      return {
        ...item,
        retiredTable: table,
        renamedTo: unquoteSqlIdentifier(tokens[cursor + 1]),
      }
    if (tokens[cursor]?.toUpperCase() === 'COLUMN') cursor++
    if (!tokens[cursor]) return statement
    const column = unquoteSqlIdentifier(tokens[cursor])
    return action === 'ADD'
      ? { ...item, columnTable: table, addedColumn: column }
      : { ...item, columnTable: table, retiredColumn: column }
  })
}

export function buildMigrationModuleSource(
  cfg: CloudflareConfig,
  parts: CloudflareMigrationModuleSourceParts
): string {
  const runCloudflareMigrations = applyPrefix('runNspfxCloudflareMigrations', cfg)
  const migrationTableName = applyPrefix('__nspfx_cf_migrations', cfg)

  if (parts.mode === 'noop') {
    return `export const SCHEMA_VERSION = ${JSON.stringify(parts.schemaVersion)}
export async function ${runCloudflareMigrations}() {}
export { ${runCloudflareMigrations} as runCloudflareMigrations }
export const orezAppSchema = {
  version: SCHEMA_VERSION,
  schema: { tables: {}, relationships: {} },
  publicTables: [],
  migrate: ${runCloudflareMigrations},
}
`
  }

  if (parts.mode === 'native') {
    const applicationSqlGlobal = applyPrefix('__nspfx_cf_application_sql_client', cfg)
    const bootSets = parts.bootSets
    const bootSetContentHashes = bootSets
      ? Object.fromEntries(
          Object.entries(bootSets.sets).map(([name, set]) => [
            name,
            createHash('sha256')
              .update(
                JSON.stringify([
                  name,
                  bootSets.runtimeRevision ?? null,
                  set.tables,
                  set.nativeSqlStatements,
                  set.freshSchemaStatements ?? null,
                  set.publicTables ?? [],
                  set.expectedTables ?? [],
                  set.expectedIndexes ?? [],
                ])
              )
              .digest('hex')
              .slice(0, 16),
          ])
        )
      : null
    return `import { schema } from ${JSON.stringify(parts.schemaImportSpecifier)}
${bootSets ? `import { bootSetForInstance } from ${JSON.stringify(bootSets.selectorImportSpecifier)}\n` : ''}
export const SCHEMA_VERSION = ${JSON.stringify(parts.schemaVersion)}

const migrationTable = ${JSON.stringify(migrationTableName)}

function quoteIdentifier(value) {
  return '"' + String(value).replaceAll('"', '""') + '"'
}

// one migration runner per boot set. every namespace shares the ledger table
// and the runner code; only the statements, registrations, and expected shape
// differ, so a narrower namespace never boots tables it does not own.
function createNativeMigrations({
  schema,
  nativeSqlStatements,
  freshSchemaStatements,
  configuredPublicTables,
  expectedTables,
  expectedIndexes,
}) {
const supersededStatementIds = new Set(nativeSqlStatements.flatMap((item) =>
  item && typeof item === 'object' && typeof item.sql === 'string' && item.sql.trim() && Array.isArray(item.supersedes)
    ? item.supersedes : [],
))

const schemaMetadataInsert = 'INSERT OR REPLACE INTO _zero_schema_tables (name, schema_json) VALUES '

function schemaMetadataStatements() {
  return Object.values(schema.tables || {})
    .filter((table) => table && typeof table.name === 'string')
    .map((table) => {
      const publicName = table.name.startsWith('public.')
        ? table.name
        : 'public.' + table.name
      const registration = resolvedPublicTables.find(
        (candidate) => candidate.publicTable === publicName,
      )
      return {
        sql: schemaMetadataInsert + '(?, ?)',
        params: [
          table.name.replace(/^public\\./, ''),
          JSON.stringify({
            columns: table.columns,
            primaryKey: table.primaryKey,
            physicalName:
              (registration && registration.table) ||
              table.serverName ||
              table.name.replace(/^public\\./, ''),
          }),
        ],
      }
    })
}

function publicTables() {
  if (configuredPublicTables.length) return configuredPublicTables
  return Object.values(schema.tables || {})
    .filter((table) => table && typeof table.name === 'string')
    .map((table) => {
      const publicTable = table.name.startsWith('public.') ? table.name : 'public.' + table.name
      return { table: publicTable.replace(/^public\\./, ''), publicTable }
    })
}

const resolvedPublicTables = publicTables()

function asciiLower(value) {
  return String(value).replace(/[A-Z]/g, (char) => char.toLowerCase())
}

// one live column by sqlite's own case folding. a statement already applied is past
// its guard, so a column renamed by case since is still the same column.
function liveColumn(liveColumns, table, column) {
  const target = asciiLower(column)
  return liveColumnsForTable(liveColumns, table).find(
    (candidate) => asciiLower(candidate.name) === target,
  )
}

function liveColumnsForTable(liveColumns, table) {
  const exact = liveColumns.get(table)
  if (exact) return exact
  const target = asciiLower(table)
  for (const [name, columns] of liveColumns) {
    if (asciiLower(name) === target) return columns
  }
  return []
}

// the column a statement about to run is guarded on. sqlite folds ascii case, while
// guards compare exact spellings, so a case-only mismatch is refused before a guarded
// copy can skip and let a later delete drop rows. table_info would leave out generated
// columns; hidden = 1 is a virtual table's internal column.
async function guardedColumn(tx, { table, column }) {
  const [row] = await tx.query(
    'SELECT name, type FROM pragma_table_xinfo(?) WHERE name = ? COLLATE NOCASE AND hidden <> 1 LIMIT 1',
    [table, column],
  )
  if (row && row.name !== column) {
    throw new Error(
      'migration guard for ' + table + '.' + column + ' must use ' + table + '.' + row.name,
    )
  }
  return row
}

async function shouldSkipStatement(tx, statement) {
  if (statement.skipIfTableMissing) {
    const tempRows = await tx.query(
      'PRAGMA table_info(' + quoteIdentifier(statement.skipIfTableMissing) + ')',
    )
    if (tempRows.length === 0) return true
  }
  if (statement.migrateIfColumnType) {
    const column = await guardedColumn(tx, statement.migrateIfColumnType)
    if (!column || !columnTypeMatches(column.type, statement.migrateIfColumnType)) return true
  }
  const condition = statement.skipIfColumnExists || statement.skipIfColumnMissing
  return condition
    ? shouldSkipForColumnCondition(statement, Boolean(await guardedColumn(tx, condition)))
    : false
}

function shouldSkipForColumnCondition(statement, hasColumn) {
  if (statement.skipIfColumnExists) return hasColumn
  if (statement.skipIfColumnMissing) return !hasColumn
  return false
}

function normalizeSqlType(value) {
  return String(value).trim().toLowerCase().replaceAll(/\\s+/g, ' ')
}

function sqliteTypeAffinity(value) {
  const type = normalizeSqlType(value)
  if (type.includes('int')) return 'integer'
  if (type.includes('char') || type.includes('clob') || type.includes('text')) {
    return 'text'
  }
  if (!type || type.includes('blob')) return 'blob'
  if (type.includes('real') || type.includes('floa') || type.includes('doub')) {
    return 'real'
  }
  return 'numeric'
}

function columnTypeMatches(actualType, condition) {
  if (typeof condition.declaredType === 'string') {
    return normalizeSqlType(actualType) === normalizeSqlType(condition.declaredType)
  }
  if (
    condition.affinity === 'blob' ||
    condition.affinity === 'integer' ||
    condition.affinity === 'numeric' ||
    condition.affinity === 'real' ||
    condition.affinity === 'text'
  ) {
    return sqliteTypeAffinity(actualType) === condition.affinity
  }
  throw new TypeError('migrateIfColumnType requires declaredType or a SQLite affinity')
}

function normalizePredicate(value) {
  if (value === null) return null
  // fold identifier quoting and whitespace, but never the contents of
  // single-quoted string literals
  return value
    .split(/('(?:[^']|'')*')/)
    .map((part, position) =>
      position % 2 === 1
        ? part
        : part
            .toLowerCase()
            .replaceAll('"', '')
            .replaceAll(String.fromCharCode(96), '')
            .replaceAll('[', '')
            .replaceAll(']', '')
            .replaceAll(/\\s+/g, ' '),
    )
    .join('')
    .trim()
}

function indexPredicate(indexSql) {
  if (!indexSql) return null
  // partial-index predicates cannot contain subqueries, so the first WHERE
  // after the column list closes is the predicate
  const match = /^[^)]*\\)\\s*WHERE\\s+([\\s\\S]+)$/i.exec(indexSql)
  return match ? match[1].trim() : null
}

function normalizeIndexDdl(value) {
  if (!value) return null
  return normalizePredicate(value)
    .replace(/^create (unique )?index if not exists /, 'create $1index ')
    .replace(/;$/, '')
}

// every table's columns in ONE round trip. this used to be a PRAGMA
// table_info per expected table in the shape assert plus another per ledgered
// ADD COLUMN in the reconcile — order 125 sequential DO calls, all of them
// holding the namespace's exclusive application-SQL session while concurrent
// readers spin in the 25ms acquire retry. healing paths force this run on
// EVERY request for an unseeded project, so its cost lands on exactly the
// population it exists to repair (the 2026-07-21 outage shape).
//
// one behaviour difference from the PRAGMAs this replaced: lookups here are
// case-EXACT, because the keys come from sqlite_master.name, while
// PRAGMA table_info resolves a table name case-insensitively. No statement in
// the current set mismatches, but a hand-written repair migration that spelled
// a table name in a different case would read as a missing column, resurrect,
// and then die on "duplicate column name". Match sqlite_master's spelling.
async function readLiveColumns(tx) {
  // exclude protected/internal tables from the scan. once a Durable Object has
  // used its KV API, _cf_KV is listed in sqlite_master but the platform
  // authorizer refuses pragma_table_info on it, and one denied row fails the
  // WHOLE statement with SQLITE_AUTH (verified 2026-07-24 against a real DO:
  // scan passes without _cf_KV, fails the moment storage.put creates it, and
  // passes again with this filter). every prod namespace DO has _cf_KV, so the
  // unfiltered scan broke every migration session. caret escape on purpose:
  // this whole function body is emitted through a template literal, where a
  // literal backslash would need quadruple escaping.
  const rows = await tx.query(
    'SELECT m.name AS tableName, p.name AS columnName, p.type AS columnType,' +
      ' p."notnull" AS columnNotNull, p.pk AS columnPk' +
      " FROM sqlite_master m JOIN pragma_table_xinfo(m.name) p WHERE m.type = 'table' AND p.hidden <> 1" +
      " AND m.name NOT GLOB '_orez_bk_*'" +
      " AND m.name NOT LIKE '^_cf^_%' ESCAPE '^'" +
      " AND m.name NOT LIKE 'sqlite^_%' ESCAPE '^'",
  )
  const tables = new Map()
  for (const row of rows) {
    let columns = tables.get(row.tableName)
    if (!columns) {
      columns = []
      tables.set(row.tableName, columns)
    }
    columns.push({
      name: row.columnName,
      notnull: row.columnNotNull,
      pk: row.columnPk,
      type: row.columnType,
    })
  }
  return tables
}

async function readLiveIndexes(tx) {
  const indexes = new Map()
  if (expectedIndexes.length === 0) return indexes
  // read only the expected names. sqlite_master supplies the predicate-bearing
  // DDL while the table-valued pragmas supply uniqueness and ordered columns
  // in the same application-SQL call. pack names below workerd's bind limit;
  // soot's current 37 indexes fit in one query.
  const indexesPerQuery = 64
  for (let offset = 0; offset < expectedIndexes.length; offset += indexesPerQuery) {
    const expected = expectedIndexes.slice(offset, offset + indexesPerQuery)
    const rows = await tx.query(
      'SELECT m.name AS indexName, m.tbl_name AS tableName, m.sql AS indexSql,' +
        ' l."unique" AS indexUnique, i.seqno AS columnOrder, i.name AS columnName' +
        ' FROM sqlite_master m JOIN pragma_index_list(m.tbl_name) l ON l.name = m.name' +
        ' LEFT JOIN pragma_index_info(m.name) i' +
        " WHERE m.type = 'index' AND m.name IN (" +
        expected.map(() => '?').join(', ') + ')',
      expected.map((index) => index.name),
    )
    for (const row of rows) {
      let index = indexes.get(row.indexName)
      if (!index) {
        index = {
          columns: [],
          sql: row.indexSql,
          table: row.tableName,
          unique: Number(row.indexUnique) !== 0,
        }
        indexes.set(row.indexName, index)
      }
      if (typeof row.columnName === 'string') {
        index.columns[Number(row.columnOrder)] = row.columnName
      }
    }
  }
  return indexes
}

async function assertExpectedSchema(tx, liveColumns = null) {
  liveColumns ??= await readLiveColumns(tx)
  // two passes on purpose. reporting only the FIRST missing table makes an
  // operator fix them one deploy at a time, and a per-column mismatch later in
  // the list would throw before the missing-table set was even known. collect
  // every absent table first and report them together.
  const present = []
  const missingTables = []
  for (const expectedTable of expectedTables) {
    const actualColumns = liveColumns.get(expectedTable.name) || []
    if (actualColumns.length === 0) missingTables.push(expectedTable.name)
    else present.push({ actualColumns, expectedTable })
  }
  if (missingTables.length > 0) {
    throw new Error(
      'application SQLite schema mismatch: missing table' +
        (missingTables.length > 1 ? 's' : '') +
        ' ' +
        missingTables.join(', '),
    )
  }

  for (const { actualColumns, expectedTable } of present) {
    const actualByName = new Map(actualColumns.map((column) => [column.name, column]))
    const missing = expectedTable.columns
      .filter((column) => !actualByName.has(column.name))
      .map((column) => column.name)
    if (missing.length > 0) {
      throw new Error(
        'application SQLite schema mismatch for ' + expectedTable.name +
          ': missing [' + missing.join(', ') + ']',
      )
    }

    const expectedPrimaryKey = expectedTable.columns
      .filter((column) => column.primaryKeyOrder > 0)
      .sort((left, right) => left.primaryKeyOrder - right.primaryKeyOrder)
      .map((column) => column.name)
    const actualPrimaryKey = actualColumns
      .filter((column) => Number(column.pk) > 0)
      .sort((left, right) => Number(left.pk) - Number(right.pk))
      .map((column) => column.name)
    let equivalentPrimaryKeyIndex = false
    if (
      expectedPrimaryKey.length > 0 &&
      (actualPrimaryKey.length !== expectedPrimaryKey.length ||
        actualPrimaryKey.some((column, index) => column !== expectedPrimaryKey[index]))
    ) {
      const indexes = await tx.query(
        'PRAGMA index_list(' + quoteIdentifier(expectedTable.name) + ')',
      )
      for (const index of indexes) {
        if (Number(index.unique) === 0 || Number(index.partial) !== 0) continue
        const columns = (await tx.query(
          'PRAGMA index_info(' + quoteIdentifier(index.name) + ')',
        ))
          .sort((left, right) => Number(left.seqno) - Number(right.seqno))
          .map((column) => column.name)
        if (
          columns.length === expectedPrimaryKey.length &&
          columns.every((column, index) => column === expectedPrimaryKey[index])
        ) {
          equivalentPrimaryKeyIndex = true
          break
        }
      }
    }

    for (const expected of expectedTable.columns) {
      const actual = actualByName.get(expected.name)
      if (!actual) continue
      const actualType = normalizeSqlType(actual.type)
      const compatibleLegacyTimestamp =
        expected.sqlType === 'timestamp' &&
        (actualType === 'text' || actualType === 'real')
      const compatibleLegacyNumber =
        expected.sqlType === 'integer' &&
        (actualType === 'real' || actualType === 'text')
      if (
        sqliteTypeAffinity(actualType) !== sqliteTypeAffinity(expected.sqlType) &&
        !compatibleLegacyTimestamp &&
        !compatibleLegacyNumber
      ) {
        throw new Error(
          'application SQLite schema mismatch for ' + expectedTable.name + '.' + expected.name +
            ': expected ' + expected.sqlType + ', found ' + (actualType || '(untyped)'),
        )
      }

      const actualNotNull = Number(actual.notnull) !== 0 || Number(actual.pk) !== 0
      if (actualNotNull !== expected.notNull) {
        if (expected.notNull && !actualNotNull) {
          const nullRows = await tx.query(
            'SELECT 1 FROM ' + quoteIdentifier(expectedTable.name) +
              ' WHERE ' + quoteIdentifier(expected.name) + ' IS NULL LIMIT 1',
          )
          if (nullRows.length === 0) continue
        }
        throw new Error(
          'application SQLite schema mismatch for ' + expectedTable.name + '.' + expected.name +
            ': expected ' + (expected.notNull ? 'NOT NULL' : 'nullable') +
            ', found ' + (actualNotNull ? 'NOT NULL' : 'nullable'),
        )
      }
      if (Number(actual.pk) !== expected.primaryKeyOrder && !equivalentPrimaryKeyIndex) {
        throw new Error(
          'application SQLite schema mismatch for ' + expectedTable.name + '.' + expected.name +
            ': expected primary-key position ' + expected.primaryKeyOrder +
            ', found ' + actual.pk,
        )
      }
    }
  }

  const liveIndexes = await readLiveIndexes(tx)
  for (const expected of expectedIndexes) {
    const actual = liveIndexes.get(expected.name)
    if (!actual) {
      throw new Error(
        'application SQLite schema mismatch for ' + expected.table +
          ': missing ' + (expected.unique ? 'unique ' : '') + 'index ' + expected.name,
      )
    }
    if (actual.table !== expected.table) {
      throw new Error(
        'application SQLite schema mismatch for ' + expected.table + ': index ' + expected.name +
          ' expected table ' + expected.table + ', found ' + actual.table,
      )
    }
    if (actual.unique !== expected.unique) {
      throw new Error(
        'application SQLite schema mismatch for ' + expected.table + ': index ' + expected.name +
          ' expected ' + (expected.unique ? 'unique' : 'non-unique') +
          ', found ' + (actual.unique ? 'unique' : 'non-unique'),
      )
    }
    if (
      actual.columns.length !== expected.columns.length ||
      actual.columns.some((column, position) => column !== expected.columns[position])
    ) {
      throw new Error(
        'application SQLite schema mismatch for ' + expected.table + ': index ' + expected.name +
          ' expected columns (' + expected.columns.join(', ') + '), found (' +
          actual.columns.join(', ') + ')',
      )
    }
    const actualPredicate = indexPredicate(actual.sql)
    if (normalizePredicate(actualPredicate) !== expected.predicate) {
      throw new Error(
        'application SQLite schema mismatch for ' + expected.table + ': index ' + expected.name +
          ' expected predicate ' + (expected.predicate ?? '(none)') +
          ', found ' + (actualPredicate ?? '(none)'),
      )
    }
  }
}

function hashMigrationSql(sql) {
  let h = 2166136261
  for (let i = 0; i < sql.length; i++) {
    h ^= sql.charCodeAt(i)
    h = Math.imul(h, 16777619)
  }
  return (h >>> 0).toString(36)
}

function migrationTableOperation(sql) {
  let match
  if ((match = /^CREATE\\s+(?:TEMP(?:ORARY)?\\s+)?TABLE\\s+(?:IF NOT EXISTS\\s+)?[\`"]?(\\w+)/i.exec(sql))) {
    return { action: 'create', table: match[1] }
  }
  if ((match = /^DROP\\s+TABLE\\s+(?:IF EXISTS\\s+)?[\`"]?(\\w+)/i.exec(sql))) {
    return { action: 'drop', table: match[1] }
  }
  return null
}

function migrationStatementTargetTable(sql) {
  const operation = migrationTableOperation(sql)
  if (operation) return operation.table
  const match =
    /^INSERT(?:\\s+OR\\s+\\w+)?\\s+INTO\\s+[\`"]?(\\w+)/i.exec(sql) ||
    /^(?:UPDATE|DELETE\\s+FROM)\\s+[\`"]?(\\w+)/i.exec(sql)
  return match ? match[1] : null
}

function hasExecutableMigrationSql(item) {
  return item && typeof item.sql === 'string' && item.sql.split('\\n').some((line) => {
    const trimmed = line.trim()
    return trimmed.length > 0 && !trimmed.startsWith('--')
  })
}

function knownMigrationStatementIds() {
  const ids = new Set()
  for (const [index, statement] of nativeSqlStatements.entries()) {
    const item = typeof statement === 'string'
      ? { id: 'statement-' + index, sql: statement }
      : statement
    if (!hasExecutableMigrationSql(item)) continue
    ids.add(typeof item.id === 'string' && item.id ? item.id : 'statement-' + index)
  }
  return [...ids]
}

const migrationStatementIds = knownMigrationStatementIds()
const snapshotPrefix = '_orez_snapshot_creates_v1'
const repeatableCreate = /^CREATE (?:TABLE|(?:UNIQUE )?INDEX) IF NOT EXISTS [^;]+$/i
const snapshotId = (entries) => snapshotPrefix + ':' + JSON.stringify(entries)
const baseIdOf = (id) => id.slice(0, id.lastIndexOf(':'))

// keep the original execution ids even when a later migration removes a table.
// a reader predating the receipt can only reissue a no-op IF NOT EXISTS on
// this snapshot. backfills, conditional DDL and repairs keep individual rows.
function snapshotLedgerIds() {
  const clean = (sql) => sql.trim().replace(/;$/, '')
  const snapshot = new Set(freshSchemaStatements.map(clean))
  const firstFile = migrationStatementIds[0]?.split(':')[0]
  const creates = []
  const individual = []
  for (const [index, statement] of nativeSqlStatements.entries()) {
    const item = typeof statement === 'string' ? { sql: statement } : statement
    if (!hasExecutableMigrationSql(item)) continue
    const baseId = typeof item.id === 'string' && item.id ? item.id : 'statement-' + index
    if (supersededStatementIds.has(baseId)) continue
    const id = baseId + ':' + hashMigrationSql(item.sql)
    const sql = clean(item.sql)
    if (
      baseId.split(':')[0] === firstFile && snapshot.has(sql) &&
      repeatableCreate.test(sql) &&
      !item.rebuildTarget && !item.skipIfTableMissing && !item.migrateIfColumnType &&
      !item.skipIfColumnExists && !item.skipIfColumnMissing
    ) creates.push(id)
    else individual.push(id)
  }
  const receipt = snapshotId(creates)
  // leave room for multibyte identifiers below the durable row limit.
  return individual.concat(creates.length > 1 && receipt.length <= 500000 ? receipt : creates)
}

function insertPairs(prefix, pairs) {
  const statements = []
  // workerd permits 100 bound values. share schema and trigger discovery per pack.
  for (let offset = 0; offset < pairs.length; offset += 50) {
    const pack = pairs.slice(offset, offset + 50)
    statements.push({ sql: prefix + pack.map(() => '(?, ?)').join(', '), params: pack.flat() })
  }
  return statements
}

// The ledger grows with deployment history, while this worker can only act on
// the statement ids compiled into THIS bundle. Probe those ids through the
// ledger primary key in bounded packs instead of scanning every historical row
// once for prepare, once per migration file, and once again for finalize.
async function readAppliedMigrationStatements(tx) {
  const applied = new Set()
  let receipt
  const statementIdsPerQuery = 32
  for (let offset = 0; offset < migrationStatementIds.length; offset += statementIdsPerQuery) {
    const ids = migrationStatementIds.slice(offset, offset + statementIdsPerQuery)
    const params = []
    for (const id of ids) params.push(id, id + ':', id + ';')
    const rows = await tx.query(
      'WITH expected(baseId, lowerId, upperId) AS (VALUES ' +
        ids.map(() => '(?, ?, ?)').join(', ') +
        ') SELECT expected.baseId, NULL AS receipt FROM expected WHERE EXISTS (' +
        'SELECT 1 FROM ' + quoteIdentifier(migrationTable) +
        ' WHERE id = expected.baseId OR (id >= expected.lowerId AND id < expected.upperId)' +
        ' LIMIT 1)' +
        (offset === 0 ? ' UNION ALL SELECT NULL, id FROM ' + quoteIdentifier(migrationTable) +
          " WHERE id >= '" + snapshotPrefix + ":[' AND id < '" + snapshotPrefix + ":]'" : ''),
      params,
    )
    for (const row of rows) {
      if (!row.receipt) applied.add(row.baseId)
      else {
        receipt = JSON.parse(row.receipt.slice(snapshotPrefix.length + 1))
        for (const id of receipt) applied.add(baseIdOf(id))
      }
    }
  }
  return { applied, receipt }
}

const rowWriteSql = /^\\s*(?:--[^\\n]*\\n\\s*)*(?:insert|update|delete|replace)\\b/i
const rowWritingFiles = new Set(
  nativeSqlStatements.flatMap((statement) => {
    if (typeof statement === 'string' || !hasExecutableMigrationSql(statement)) return []
    return rowWriteSql.test(statement.sql) ? [String(statement.id).split(':')[0]] : []
  }),
)

// the leading files of a pending list through the first one that writes rows.
function schemaOnlyMigrationBatch(files) {
  const end = files.findIndex((file) => rowWritingFiles.has(file))
  return end === -1 ? files : files.slice(0, end + 1)
}

function pendingMigrationFilesFor(applied) {
  const pendingMigrationFiles = []
  for (const [index, statement] of nativeSqlStatements.entries()) {
    const item = typeof statement === 'string'
      ? { id: 'statement-' + index, sql: statement }
      : statement
    if (!hasExecutableMigrationSql(item)) continue
    const baseId = typeof item.id === 'string' && item.id ? item.id : 'statement-' + index
    if (supersededStatementIds.has(baseId) || applied.has(baseId)) continue
    const file = baseId.split(':')[0]
    if (!pendingMigrationFiles.includes(file)) pendingMigrationFiles.push(file)
  }
  return pendingMigrationFiles
}

async function deleteAppliedMigrationStatement(tx, baseId) {
  await tx.exec(
    'DELETE FROM ' + quoteIdentifier(migrationTable) +
      ' WHERE id = ? OR (id >= ? AND id < ?)',
    [baseId, baseId + ':', baseId + ';'],
  )
}

// A migration can create scratch/candidate/guard tables, use them, and drop
// them before the file completes. Their correct final effect is absence, so
// that absence cannot prove the CREATE (or a dependent write) rolled back.
// Track this by statement file and final lifecycle operation rather than by a
// naming convention: a later CREATE in the same file makes the table durable
// again and therefore removes it from this set.
function intentionallyDroppedTablesByMigration() {
  const lifecycle = new Map()
  for (const [index, statement] of nativeSqlStatements.entries()) {
    const item = typeof statement === 'string'
      ? { id: 'statement-' + index, sql: statement }
      : statement
    if (!item || typeof item.sql !== 'string') continue
    const operation = migrationTableOperation(item.sql.trim())
    if (!operation) continue
    const baseId = typeof item.id === 'string' && item.id ? item.id : 'statement-' + index
    const file = baseId.split(':')[0]
    const key = file + '::' + operation.table
    const current = lifecycle.get(key)
    if (operation.action === 'create') {
      lifecycle.set(key, {
        created: true,
        file,
        table: operation.table,
        final: 'create',
        finalStatementId: baseId,
      })
    } else if (current && current.created) {
      lifecycle.set(key, {
        ...current,
        final: 'drop',
        finalStatementId: baseId,
      })
    }
  }
  const byFile = new Map()
  for (const entry of lifecycle.values()) {
    if (entry.final !== 'drop') continue
    let tableDrops = byFile.get(entry.file)
    if (!tableDrops) {
      tableDrops = new Map()
      byFile.set(entry.file, tableDrops)
    }
    tableDrops.set(entry.table, entry.finalStatementId)
  }
  return byFile
}

const intentionallyDroppedTableStatements = intentionallyDroppedTablesByMigration()

// a run killed mid-transaction (client abort, isolate eviction) rolls its DDL
// back but keeps its ledger rows: the ledger is not a CDC-registered table, so
// the DO's row undo never captures it. those phantom rows made every later run
// skip statements whose effects no longer exist, permanently wedging the
// namespace (2026-07-23 provisioning incident). before trusting the ledger,
// delete entries whose effect is verifiably absent so their statements re-run
// in order. a standalone DROP TABLE never re-runs: its effect IS absence.
//
// what this does NOT detect, stated plainly rather than as a reassurance:
//   - DML. a backfill re-runs only when its target table is gone entirely (the
//     same pass recreates it first). undone on a surviving table it is
//     invisible in schema and stays skipped, unlogged. audit the assembled
//     application's DML separately; schema reconciliation cannot prove its data.
//   - an EXTRA column. assertExpectedSchema catches a missing table, a missing
//     column, a type change and a NOT NULL change, but not a surplus one, so a
//     ledgered ALTER TABLE ... DROP COLUMN whose effect rolled back is neither
//     resurrected nor flagged.
//   - a standalone DROP INDEX. its intended effect is absence, so an index
//     still present after rollback is not evidence this pass can distinguish
//     from a deliberately retained surplus index. required CREATE INDEX DDL is
//     checked and repaired; removal of an index that is no longer expected is
//     not.
//   - a rebuild block that changes only nullability, defaults or foreign keys
//     or declared types without changing the column SET. its rollback leaves a
//     table this pass reads as landed. migrateIfColumnType controls whether the
//     block runs initially, but it does not make that rollback observable here.
//     it does not silently pass: assertExpectedSchema fails the run on the
//     shape difference, so the namespace reports loudly instead of
//     self-repairing.
function skippedByLiveSchema(item, tables, liveColumns) {
  if (item.skipIfTableMissing && !tables.has(item.skipIfTableMissing)) return true
  if (item.migrateIfColumnType) {
    const condition = item.migrateIfColumnType
    const column = liveColumn(liveColumns, condition.table, condition.column)
    if (!column || column.name !== condition.column || !columnTypeMatches(column.type, condition)) return true
  }
  const condition = item.skipIfColumnExists || item.skipIfColumnMissing
  if (!condition) return false
  const column = liveColumn(liveColumns, condition.table, condition.column)
  if (column && column.name !== condition.column) return true
  return shouldSkipForColumnCondition(item, Boolean(column))
}

const activeStatements = nativeSqlStatements.flatMap((statement, index) => {
  const item = typeof statement === 'string' ? { sql: statement } : statement
  if (!item || typeof item.sql !== 'string') return []
  const id = typeof item.id === 'string' && item.id ? item.id : 'statement-' + index
  return supersededStatementIds.has(id) ? [] : [{ ...item, id, index }]
})

// return the declarations still in force for convergence, or null when
// inspection found a ledger repair that needs a writer.
async function reconcilePhantomLedger(tx, applied, { inspectOnly = false, schemaRows = null, liveColumns = null, receipt } = {}) {
  if (applied.size === 0) return () => true
  schemaRows ??= await tx.query(
    "SELECT name, type, sql FROM sqlite_master WHERE type IN ('table', 'index') AND name NOT GLOB '_orez_bk_*'",
  )
  const tables = new Set()
  const indexes = new Map()
  for (const row of schemaRows) {
    if (row.type === 'table') tables.add(row.name)
    else if (row.type === 'index') indexes.set(row.name, row.sql)
  }
  liveColumns ??= await readLiveColumns(tx)
  // walk backwards so a rename chain has its destination settled before
  // its source. only an applied successor can retire an earlier effect.
  const latestIndexStatements = new Map()
  const retiredAt = new Map()
  const rebuilds = new Map()
  const retiredColumns = new Map()
  const key = (table, column) => asciiLower(table) + '\\0' + asciiLower(column)
  for (let index = activeStatements.length - 1; index >= 0; index--) {
    const item = activeStatements[index]
    if (!applied.has(item.id)) continue
    if (item.rebuildColumns) {
      const table = asciiLower(item.rebuildTarget)
      if (!rebuilds.has(table)) rebuilds.set(table, item.index)
    }
    if (item.retiredColumn !== undefined) {
      const column = key(item.columnTable, item.retiredColumn)
      if (!retiredColumns.has(column)) retiredColumns.set(column, item.index)
    }
    if (skippedByLiveSchema(item, tables, liveColumns)) continue
    const match = /^(?:CREATE (?:UNIQUE )?INDEX|DROP INDEX)\\s+(?:IF (?:NOT )?EXISTS\\s+)?["\\x60]?(\\w+)/i.exec(item.sql.trim())
    if (match && !latestIndexStatements.has(match[1])) latestIndexStatements.set(match[1], item.id)
    if (item.rebuildTarget) continue
    if (item.retiredTable) {
      const table = asciiLower(item.retiredTable)
      if (!retiredAt.has(table) && (!item.renamedTo ||
        tables.has(item.renamedTo) || retiredAt.has(asciiLower(item.renamedTo)))) {
        retiredAt.set(table, item.index)
      }
    }
  }
  // a replacement table owns its own columns even if its name is reused.
  const current = (index, table, column, declaration = true) =>
    !(retiredAt.get(asciiLower(table)) > index) &&
    !(declaration && rebuilds.get(asciiLower(table)) > index) &&
    !(retiredColumns.get(key(table, column)) > index)
  // a drizzle rebuild block (CREATE __new_<t> / INSERT..SELECT / DROP <t> /
  // RENAME) is ONE unit. its statements are individually meaningless, so they
  // resurrect together or not at all — including the DROP, which is the only
  // way the RENAME can land on a re-run. the honest evidence that the block
  // landed is <t> carrying the rebuilt COLUMN SET: a rolled-back block leaves
  // the ORIGINAL <t> in place, so judging it by table name reads every wedged
  // namespace as healthy and silently repairs nothing.
  const blockKey = (item) => item.id.split(':')[0] + '::' + item.rebuildTarget
  const blockLanded = new Map()
  for (const statement of activeStatements) {
    if (!statement.rebuildTarget || !statement.rebuildColumns) continue
    const key = blockKey(statement)
    if (blockLanded.has(key)) continue
    const table = statement.rebuildTarget
    blockLanded.set(
      key,
      retiredAt.get(asciiLower(table)) > statement.index ||
        (liveColumnsForTable(liveColumns, table).length > 0 &&
          statement.rebuildColumns.every((column) =>
            !current(statement.index, table, column) || liveColumn(liveColumns, table, column))),
    )
  }
  // the tables a resurrecting block will DROP and recreate this pass.
  const rebuiltTables = new Set()
  for (const statement of activeStatements) {
    if (!statement.rebuildTarget) continue
    if (blockLanded.get(blockKey(statement)) === false) {
      rebuiltTables.add(statement.rebuildTarget)
    }
  }
  const resurrect = new Set()
  const replayWholeFiles = new Set()
  for (const item of activeStatements) {
    const { id: baseId, index } = item
    if (!applied.has(baseId)) continue
    // block members bypass the per-statement rules entirely: their effect is
    // the block's effect, judged once above.
    if (item.rebuildTarget) {
      if (blockLanded.get(blockKey(item)) === false) resurrect.add(baseId)
      continue
    }
    const sql = item.sql.trim()
    const file = baseId.split(':')[0]
    const targetTable = item.retiredTable ?? item.columnTable ?? migrationStatementTargetTable(sql)
    // a later committed DROP or RENAME owns the absence of the original table and its indexes.
    if (targetTable && retiredAt.get(asciiLower(targetTable)) > index) continue
    const finalDropId =
      targetTable &&
      intentionallyDroppedTableStatements.get(file)?.get(targetTable)
    if (finalDropId && applied.has(finalDropId)) {
      continue
    }
    // A skipped conditional statement is intentionally ledgered even though
    // its SQL effect is absent. Treating that absence as rollback evidence
    // deletes and immediately rewrites the same ledger row on every run (for
    // example, an index guarded by a column that the live schema does not
    // have). Apply the exact execution predicate before effect inference.
    if (skippedByLiveSchema(item, tables, liveColumns)) continue
    let match
    let missing = false
    if ((match = /^CREATE TABLE\\s+(?:IF NOT EXISTS\\s+)?[\`"]?(\\w+)/i.exec(sql))) {
      missing = !tables.has(match[1])
    } else if ((match = /^CREATE (?:UNIQUE )?INDEX\\s+(?:IF NOT EXISTS\\s+)?[\`"]?(\\w+)[\`"]?\\s+ON\\s+[\`"]?(\\w+)/i.exec(sql))) {
      // the index set was sampled BEFORE this pass drops and rebuilds <t>, so
      // "the index exists" is stale evidence for any table a resurrecting
      // block is about to DROP: the drop takes its indexes with it and the
      // trailing CREATE INDEXes stay ledgered, leaving the rebuilt table
      // bare. that silently removed the UNIQUE index invite redemption's
      // ON CONFLICT target needs.
      if (latestIndexStatements.get(match[1]) !== baseId || retiredAt.get(asciiLower(match[2])) > index) continue
      // sqlite rewrites existing indexes when their column is renamed.
      if (item.indexNames?.some((name) => !current(index, match[2], name, false))) continue
      const actualDdl = indexes.get(match[1])
      const ddlMismatch =
        actualDdl !== undefined &&
        normalizeIndexDdl(actualDdl) !== normalizeIndexDdl(sql)
      missing = actualDdl === undefined || rebuiltTables.has(match[2]) || ddlMismatch
      if (ddlMismatch) replayWholeFiles.add(file)
    } else if (item.renamedTo) {
      if (retiredAt.get(asciiLower(item.renamedTo)) > index) continue
      missing = !tables.has(item.renamedTo)
    } else if (item.addedColumn !== undefined) {
      missing = current(index, targetTable, item.addedColumn) && !liveColumn(liveColumns, targetTable, item.addedColumn)
    } else if (item.retiredColumn !== undefined) {
      missing = liveColumnsForTable(liveColumns, targetTable).length === 0
    } else if ((match = /^(?:INSERT INTO|UPDATE|DELETE FROM)\\s+[\`"]?(\\w+)/i.exec(sql))) {
      missing = !tables.has(match[1])
    }
    if (missing) {
      resurrect.add(baseId)
      // A source-type guard commonly gates the first ADD scratch column of a
      // repair file. Its later siblings then guard on that scratch column. A
      // rolled-back transaction leaves the ADD detectably absent while those
      // sibling predicates read false against this pass's initial schema
      // snapshot. Replay the whole file so they re-evaluate after the ADD.
      if (item.migrateIfColumnType) replayWholeFiles.add(file)
    }
  }
  // Some repair effects are meaningful only as a whole migration file. An
  // index repair needs its DROP before CREATE ... IF NOT EXISTS, and a guarded
  // scratch-column repair needs its later statements to observe the ADD. Once
  // one of those effects is verifiably absent, the file transaction rolled
  // back, so clear every applied sibling and replay it in order.
  if (replayWholeFiles.size > 0) {
    for (const item of activeStatements) {
      if (item.rebuildTarget) continue
      if (replayWholeFiles.has(item.id.split(':')[0]) && applied.has(item.id))
        resurrect.add(item.id)
    }
  }
  if (resurrect.size === 0) return current
  if (inspectOnly) return null
  // a resurrected rebuild block must re-run with its sibling PRAGMA
  // foreign_keys toggles, or the block re-executes under FK enforcement.
  const resurrectedFiles = new Set(
    [...resurrect].map((baseId) => baseId.split(':')[0]),
  )
  for (const item of activeStatements) {
    if (/^\\s*PRAGMA\\b/i.test(item.sql) && resurrectedFiles.has(item.id.split(':')[0]))
      resurrect.add(item.id)
  }
  console.warn(
    '[orez-migrations] resurrecting ' + resurrect.size +
      ' phantom ledger entries: ' + [...resurrect].join(', '),
  )
  // clear a leftover __new_<t> before the block replays, but ONLY when <t> is
  // also present. both present means the previous run died before its DROP, so
  // __new_<t> is a stale partial copy and the resurrected INSERT..SELECT would
  // fail on rows already in it ("UNIQUE constraint failed: __new_<t>.id").
  // <t> ABSENT is the opposite case and must not be touched: there the DROP did
  // land, __new_<t> holds the only copy of the rows, and the replay recreates an
  // empty <t>, copies nothing out of it, drops it and renames __new_<t> over it.
  for (const table of rebuiltTables) {
    if (!tables.has(table) || !tables.has('__new_' + table)) continue
    await tx.exec('DROP TABLE IF EXISTS ' + quoteIdentifier('__new_' + table))
  }
  if (receipt) {
    const keep = receipt.filter((id) => !resurrect.has(baseIdOf(id)))
    if (keep.length !== receipt.length) {
      await tx.exec(
        'UPDATE ' + quoteIdentifier(migrationTable) + ' SET id = ? WHERE id = ?',
        [snapshotId(keep), snapshotId(receipt)],
      )
    }
  }
  for (const baseId of resurrect) {
    await deleteAppliedMigrationStatement(tx, baseId)
    applied.delete(baseId)
  }
  return current
}

// current namespaces use a shared read session. repair keeps the existing
// writer path and re-reads its ledger after acquiring the exclusive turn.
async function nativeSchemaIsCurrent(tx) {
  const schemaRows = await tx.query(
    "SELECT name, type, CASE WHEN type = 'trigger' THEN NULL ELSE sql END AS sql FROM sqlite_master WHERE type IN ('table', 'index', 'trigger') AND name NOT GLOB '_orez_bk_*'",
  )
  const tables = new Set(schemaRows.filter((row) => row.type === 'table').map((row) => row.name))
  const triggers = new Set(schemaRows.filter((row) => row.type === 'trigger').map((row) => row.name))
  if (!tables.has(migrationTable) || !tables.has('_zero_schema_tables')) return false
  const { applied } = await readAppliedMigrationStatements(tx)
  if (pendingMigrationFilesFor(applied).length > 0) return false
  const liveColumns = await readLiveColumns(tx)
  const current = await reconcilePhantomLedger(tx, applied, { inspectOnly: true, schemaRows, liveColumns })
  if (!current) return false
  for (const statement of activeStatements) {
    if (!Array.isArray(statement.declaredColumns)) continue
    const created = /^CREATE TABLE\\s+(?:IF NOT EXISTS\\s+)?[\`"]?(\\w+)/i.exec(statement.sql.trim())
    if (!created) continue
    // absent tables belong to phantom reconciliation, including scratch
    // tables intentionally dropped by their migration. convergence only
    // adds declared columns to tables that still exist.
    const columns = new Set(liveColumnsForTable(liveColumns, created[1]).map((column) => asciiLower(column.name)))
    if (columns.size === 0) continue
    if (statement.declaredColumns.some((column) => column && typeof column.name === 'string' &&
      !columns.has(asciiLower(column.name)) && current(statement.index, created[1], column.name))) return false
  }
  // a shape mismatch may be repaired by declared-column convergence, so it
  // takes the writer path where the existing assertion still reports errors.
  try {
    await assertExpectedSchema(tx, liveColumns)
  } catch {
    return false
  }
  const registrations = publicTables()
  if (registrations.length) {
    const cdcColumns = new Set((liveColumns.get('_orez_cdc_tables') || []).map((column) => column.name))
    if (!['physical_table', 'table_name', 'columns_json', 'publish', 'schema_version'].every((name) => cdcColumns.has(name))) return false
    // verify the three CDC triggers against the sqlite_master snapshot already
    // read above instead of re-scanning sqlite_master once per table in SQL.
    const encoder = new TextEncoder()
    for (const table of registrations) {
      let hex = ''
      for (const byte of encoder.encode(table.table)) hex += byte.toString(16).padStart(2, '0')
      const stem = '_orez_cdc_' + hex
      if (
        !triggers.has(stem + '_insert') ||
        !triggers.has(stem + '_update') ||
        !triggers.has(stem + '_delete')
      ) return false
    }
    // probe only this schema's registrations in bounded packs. table_xinfo
    // includes generated capture columns.
    for (let offset = 0; offset < registrations.length; offset += 24) {
      const pack = registrations.slice(offset, offset + 24)
      const rows = await tx.query(
        'WITH expected(physical_table, table_name, publish) AS (VALUES ' + pack.map(() => '(?, ?, ?)').join(', ') +
        ') SELECT e.physical_table FROM expected e LEFT JOIN _orez_cdc_tables c ON c.physical_table = e.physical_table' +
        ' WHERE c.table_name = e.table_name AND c.publish = e.publish AND c.schema_version = ${CDC_SCHEMA_VERSION}' +
        ' AND c.columns_json = (SELECT json_group_array(name) FROM (SELECT name FROM pragma_table_xinfo(e.physical_table) ORDER BY cid))',
        pack.flatMap((table) => [table.table, table.publicTable, table.publish === false ? 0 : 1]),
      )
      if (rows.length !== pack.length) return false
    }
  }
  const metadata = schemaMetadataStatements()
  for (let offset = 0; offset < metadata.length; offset += 32) {
    const pack = metadata.slice(offset, offset + 32)
    const rows = await tx.query(
      'WITH expected(name, schema_json) AS (VALUES ' + pack.map(() => '(?, ?)').join(', ') +
      ') SELECT e.name FROM expected e JOIN _zero_schema_tables s ON s.name = e.name AND s.schema_json = e.schema_json',
      pack.flatMap((statement) => statement.params),
    )
    if (rows.length !== pack.length) return false
  }
  return true
}

async function applyNativeSchema(tx, instance, {
  prepare = true,
  migrationFile = null,
  finalize = true,
  internalTables = [],
} = {}) {
  if (prepare) {
    await tx.exec(
      'CREATE TABLE IF NOT EXISTS ' + quoteIdentifier(migrationTable) +
        ' (id TEXT PRIMARY KEY, applied_at INTEGER NOT NULL) WITHOUT ROWID',
    )
  }
  // re-read inside every file transaction. the applied set from the previous
  // transaction is stale once a concurrent runMigrations commits between
  // files, and inserting those ids again fails the caller.
  const { applied, receipt } = await readAppliedMigrationStatements(tx)
  if (prepare && freshSchemaStatements && applied.size === 0) {
    const existing = await tx.query(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*'" +
        " AND name NOT GLOB '_orez_*' AND name NOT GLOB '_zero_*'" +
        " AND name NOT GLOB '_zsync_*' AND name NOT GLOB '_cf_*' AND name NOT GLOB '__miniflare_*'" +
        ' AND name NOT IN (' + [migrationTable, ...internalTables].map(() => '?').join(', ') + ')',
      [migrationTable, ...internalTables],
    )
    const ledger = await tx.query('SELECT 1 FROM ' + quoteIdentifier(migrationTable) + ' LIMIT 1')
    if (existing.length === 0 && ledger.length === 0) {
      await tx.execMany(freshSchemaStatements.map((sql) => ({ sql, params: [] })))
      const ids = snapshotLedgerIds()
      const appliedAt = Date.now()
      await tx.execMany(insertPairs(
        'INSERT INTO ' + quoteIdentifier(migrationTable) + ' (id, applied_at) VALUES ',
        ids.map((id) => [id, appliedAt]),
      ))
      await assertExpectedSchema(tx)
      await tx.exec('CREATE TABLE IF NOT EXISTS _zero_schema_tables (name TEXT PRIMARY KEY, schema_json TEXT NOT NULL) WITHOUT ROWID')
      await tx.execMany(insertPairs(
        schemaMetadataInsert,
        schemaMetadataStatements().map((statement) => statement.params),
      ))
      await tx.registerTables(publicTables())
      return { applied: new Set(ids), pendingMigrationFiles: [], path: 'snapshot' }
    }
  }
  const current = prepare && await reconcilePhantomLedger(tx, applied, { receipt })
  // register BEFORE the statements, not only after them. a cdc trigger whose
  // _orez_cdc_tables row is missing is invisible to beginSchemaChange, which
  // skips unregistered tables, so it never suspends capture and the next
  // DROP/RENAME COLUMN on that table dies on the surviving trigger. ensureTable
  // reads that orphan as changed (its registration lookup returns nothing),
  // drops the stale triggers and rewrites the row, so registering first is what
  // lets the DDL below suspend capture at all. the pass after the statements
  // still runs and still owns publication; this one only heals. on a fresh
  // namespace every table is absent, ensureTable returns false for each, and
  // this is a no-op beyond creating the cdc bookkeeping tables early.
  if (prepare) await tx.registerTables(publicTables())
  const appliedStatementIds = new Set(applied)
  const pendingMigrationFiles = pendingMigrationFilesFor(appliedStatementIds)
  // a namespace with an empty ledger holds no rows, so its schema-only files can
  // share this one transaction instead of paying a session, a ledger re-read and
  // a commit each. the batch ends after the first file that writes rows, because
  // a table with a row write cannot be snapshotted by later DDL in the same
  // transaction. a namespace that already has applied statements keeps one file
  // per transaction, which bounds the work of any single commit on live data.
  const selectedMigrationFiles = new Set(
    migrationFile !== null
      ? [migrationFile]
      : prepare
        ? appliedStatementIds.size === 0
          ? schemaOnlyMigrationBatch(pendingMigrationFiles)
          : pendingMigrationFiles.slice(0, 1)
        : [],
  )
  const remainingMigrationFiles = pendingMigrationFiles.filter(
    (file) => !selectedMigrationFiles.has(file),
  )
  // CREATE TABLE IF NOT EXISTS is a SILENT NO-OP against a table that already
  // exists in an older shape, so every column that only ever appears inside a
  // CREATE definition is unreachable on a namespace whose table predates it,
  // and the first index over such a column fails the whole run forever (prod
  // 2026-07-26: 217 namespaces, ~2k billed rows per retry, for two days).
  //
  // this belongs here and not in the phantom-ledger pass, which is where it was
  // tried first and did nothing: that pass only considers LEDGERED statements,
  // and the ledger entry for a failing run's CREATE is deleted again by the
  // failure compensation below, so at the start of every retry the CREATE is
  // unledgered and the pass skipped it. converging here is independent of
  // ledger state, which is the only thing that made it reachable at all.
  for (const item of prepare ? activeStatements : []) {
    if (!Array.isArray(item.declaredColumns)) continue
    const created = /^CREATE TABLE\\s+(?:IF NOT EXISTS\\s+)?[\`"]?(\\w+)/i.exec(item.sql.trim())
    if (!created) continue
    const baseId = item.id
    // PRAGMA, not the bulk sqlite_master scan: it resolves the table the same
    // way the statements do, and no rows means the table is genuinely absent,
    // so the CREATE below builds it correctly and there is nothing to converge.
    const liveRows = await tx.query(
      'PRAGMA table_xinfo(' + quoteIdentifier(created[1]) + ')',
    )
    if (liveRows.length === 0) continue
    const live = new Set(liveRows.map((column) => asciiLower(column.name)))
    for (const column of item.declaredColumns) {
      if (!column || typeof column.name !== 'string') continue
      if (live.has(asciiLower(column.name)) || !current(item.index, created[1], column.name)) continue
      let definition = String(column.definition || '').trim()
      if (!definition) continue
      // sqlite refuses ADD COLUMN for these shapes; leave them to
      // assertExpectedSchema, which reports the namespace loudly.
      if (/\\bPRIMARY KEY\\b|\\bUNIQUE\\b/i.test(definition)) continue
      if (/\\bNOT NULL\\b/i.test(definition) && /\\bREFERENCES\\b/i.test(definition)) continue
      // a NOT NULL column with no default is skipped rather than given a
      // synthesised one. sqlite would accept ADD COLUMN ... NOT NULL DEFAULT '',
      // and every existing row would silently take that placeholder — inventing
      // data the migration author never wrote, on a table that already holds
      // real rows. the honest outcome is the loud one: assertExpectedSchema
      // names the column and the namespace reports instead of self-repairing.
      // no column that wedged production is of this shape.
      if (/\\bNOT NULL\\b/i.test(definition) && !/\\bDEFAULT\\b/i.test(definition)) continue
      console.warn(
        '[orez-migrations] converging ' + created[1] + '.' + column.name +
          ' declared by ' + baseId,
      )
      await tx.exec(
        'ALTER TABLE ' + quoteIdentifier(created[1]) + ' ADD COLUMN ' + definition,
      )
    }
  }
  // the ledger table is treated as replication bookkeeping by the DO backend,
  // so its writes are NOT covered by the transaction rollback: an aborted run
  // used to leave every already-recorded statement marked applied while its
  // data and DDL effects were undone, and later runs then skipped work that
  // never happened. compensate explicitly: on failure, delete the rows this
  // run inserted before rethrowing.
  const insertedThisRun = []
  // a fresh namespace replays hundreds of statements, and one durable object
  // round trip each was the slowest part of provisioning. statements queue
  // here with their ledger rows and flush as a single execMany call, breaking
  // only where a skip condition has to read schema the queue would change.
  const queued = []
  const flushQueued = async () => {
    if (queued.length === 0) return
    const entries = queued.splice(0)
    const owners = []
    const statements = []
    for (const entry of entries) {
      for (const statement of entry.statements) {
        owners.push(entry)
        statements.push(statement)
      }
    }
    try {
      await tx.execMany(statements)
    } catch (error) {
      const failed =
        (error && typeof error.statementIndex === 'number' && owners[error.statementIndex]) ||
        entries[entries.length - 1]
      const { item, baseId } = failed
      // a bare sqlite message ("no such table: x") names neither the failing
      // statement nor which of its siblings the ledger already recorded, and
      // that ledger state is the only thing that explains a half-applied
      // table-recreate block. the live column list of the target table is
      // the other half of that story for DDL chains.
      const file = baseId.split(':')[0]
      const siblings = [...applied].filter((appliedId) => appliedId.startsWith(file))
      let tableInfo = ''
      // CREATE INDEX belongs here as much as the DML shapes: "no such
      // column" on an index names a column the target table is missing,
      // and the table's real column list is the whole diagnosis. it also
      // has to come BEFORE the ledger list, which runs to hundreds of ids
      // and truncated every trailing byte of this off the stored error.
      const target =
        /(?:UPDATE|ALTER TABLE|DELETE FROM|INSERT INTO)\\s+[\`"]?(\\w+)/i.exec(item.sql) ||
        /^CREATE\\s+(?:UNIQUE\\s+)?INDEX\\s+(?:IF NOT EXISTS\\s+)?[\`"]?\\w+[\`"]?\\s+ON\\s+[\`"]?(\\w+)/i.exec(item.sql)
      if (target) {
        try {
          const columns = await tx.query('PRAGMA table_info(' + quoteIdentifier(target[1]) + ')')
          tableInfo = ' | table_info(' + target[1] + '): ' +
            (columns.map((column) => column.name + ':' + column.type).join(', ') ||
              '(no columns)')
        } catch (infoError) {
          tableInfo = ' | table_info(' + target[1] + ') failed: ' +
            ((infoError && infoError.message) || String(infoError))
        }
      }
      throw new Error(
        'migration statement ' + baseId + ' failed on instance ' + instance + ': ' +
          (error && error.message ? error.message : String(error)) +
          ' | sql: ' + item.sql.replace(/\\s+/g, ' ').slice(0, 160) +
          tableInfo +
          ' | ledger for ' + file + ': ' + (siblings.join(', ') || '(none)'),
        { cause: error },
      )
    }
    for (const { baseId, id } of entries) {
      applied.add(baseId)
      appliedStatementIds.add(baseId)
      insertedThisRun.push({ baseId, id })
    }
  }
  try {
    for (const [index, statement] of nativeSqlStatements.entries()) {
      const item = typeof statement === 'string'
        ? { id: 'statement-' + index, sql: statement }
        : statement
      // a statement that is only sql comments (a supersession-anchor
      // migration) has nothing to execute.
      if (!hasExecutableMigrationSql(item)) continue
      const baseId = typeof item.id === 'string' && item.id ? item.id : 'statement-' + index
      if (supersededStatementIds.has(baseId)) continue
      if (!selectedMigrationFiles.has(baseId.split(':')[0])) {
        continue
      }
      const id = baseId + ':' + hashMigrationSql(item.sql)
      // migration statement ids are immutable execution identities. the SQL hash
      // records which source version ran, but editing an old migration must never
      // make destructive SQL run again under the same id.
      if (appliedStatementIds.has(baseId)) continue
      // a skip condition reads the live schema, which queued statements change.
      if (
        item.skipIfTableMissing ||
        item.migrateIfColumnType ||
        item.skipIfColumnExists ||
        item.skipIfColumnMissing
      ) {
        await flushQueued()
      }
      const statements = []
      if (!(await shouldSkipStatement(tx, item))) {
        statements.push({ sql: item.sql, params: Array.isArray(item.params) ? item.params : [] })
      }
      statements.push({
        sql: 'INSERT INTO ' + quoteIdentifier(migrationTable) + ' (id, applied_at) VALUES (?, ?)',
        params: [id, Date.now()],
      })
      queued.push({ item, baseId, id, statements })
    }
    await flushQueued()
    if (finalize && remainingMigrationFiles.length === 0) {
      await assertExpectedSchema(tx)
      await tx.exec(
        'CREATE TABLE IF NOT EXISTS _zero_schema_tables (name TEXT PRIMARY KEY, schema_json TEXT NOT NULL) WITHOUT ROWID',
      )
      try {
        // every row here is rewritten on every schema-version change across the
        // whole fleet, so only write the rows whose json actually changed.
        const publishedRows = await tx.query(
          'SELECT name, schema_json FROM _zero_schema_tables',
        )
        const published = new Map(
          publishedRows.map((row) => [String(row.name), String(row.schema_json)]),
        )
        await tx.execMany(
          schemaMetadataStatements().filter(
            (statement) => published.get(statement.params[0]) !== statement.params[1],
          ),
        )
        await tx.registerTables(publicTables())
      } catch (error) {
        // publication runs against every registered table, so a table this schema
        // no longer has still gets queried here. without the label the error is
        // indistinguishable from a migration statement failing.
        throw new Error(
          'schema publication failed on instance ' + instance + ': ' +
            (error && error.message ? error.message : String(error)),
          { cause: error },
        )
      }
    }
  } catch (error) {
    try {
      await tx.execMany(
        insertedThisRun.map((inserted) => ({
          sql: 'DELETE FROM ' + quoteIdentifier(migrationTable) + ' WHERE id = ?',
          params: [inserted.id],
        })),
      )
    } catch {}
    for (const inserted of insertedThisRun) {
      applied.delete(inserted.baseId)
      appliedStatementIds.delete(inserted.baseId)
    }
    throw error
  }
  return { applied, pendingMigrationFiles: remainingMigrationFiles }
}

// what the namespace actually looks like, for a failure message. the single
// most expensive missing fact when a namespace is wedged is whether the table
// the error names is genuinely absent or merely unreachable — a whole day went
// into guessing that on 2026-07-23 because nothing ever said.
//
// runs on the error path only, in its own session, and must never throw: a
// namespace too broken to answer is exactly the case it exists to describe.
async function liveSchemaSummary(client) {
  try {
    let summary = ''
    await client.transaction(() => {
      throw new Error('native schema migration does not use queryAst')
    }, async (tx) => {
      const rows = await tx.query(
        "SELECT name FROM sqlite_master WHERE type = 'table'" +
          " AND name NOT GLOB '_orez_bk_*'" +
          " AND name NOT LIKE '^_cf^_%' ESCAPE '^'" +
          " AND name NOT LIKE 'sqlite^_%' ESCAPE '^' ORDER BY name",
      )
      const present = new Set(rows.map((row) => row.name))
      const missing = expectedTables
        .map((table) => table.name)
        .filter((name) => !present.has(name))
      summary =
        ' | live tables: ' + present.size +
        (missing.length ? ', MISSING expected: ' + missing.join(', ') : ', none missing')
    })
    return summary
  } catch (error) {
    return ' | live schema unreadable: ' + (error && error.message ? error.message : String(error))
  }
}

// \`client\` lets a caller that is ALREADY inside the durable object hand in an
// in-process client (ZeroDO#applicationSqlLocalClient) instead of one that
// round-trips per statement. it is a parameter rather than another global
// because durable object instances share an isolate, so a global bound to one
// instance would be read by another.
async function migrate({
  schemaOnly = false,
  registrationOnly = false,
  instance = 'singleton',
  client: providedClient,
  internalTables = [],
} = {}) {
  if (schemaOnly && registrationOnly) {
    throw new Error('schemaOnly and registrationOnly are mutually exclusive')
  }
  let client = providedClient
  if (!client) {
    const createClient = globalThis.${applicationSqlGlobal}
    if (typeof createClient !== 'function') {
      throw new Error('Cloudflare application SQLite client is not initialized')
    }
    client = createClient(instance)
  }
  if (registrationOnly) {
    await client.registerTables(resolvedPublicTables)
    return { tables: resolvedPublicTables.map((table) => table.publicTable) }
  }
  // the migration-file loop labels its own failures; acquiring a session and
  // committing sit OUTSIDE every try/catch in applyNativeSchema, so a Durable
  // Object SQL error raised there arrives bare. the schema barrier hands that
  // string straight back as a 503 body, which is the entire diagnosis budget a
  // wedged namespace gets — prod has answered \`no such table: main.user:
  // SQLITE_ERROR\` since 2026-07-23 and it names neither the phase that raised
  // it nor whether that table is really gone. the phantom-ledger reconcile
  // heals a dropped table correctly (verified against a real durable object),
  // so what is left is only reachable through a message that says more.
  let phase = 'session-acquire'
  const startedAt = Date.now()
  let firstPath = 'current'
  try {
    phase = 'schema-check'
    const current = await client.readTransaction(() => {
      throw new Error('native schema migration does not use queryAst')
    }, nativeSchemaIsCurrent)
    if (current) {
      console.info(JSON.stringify({ orezMigration: { instance, path: firstPath, ms: Date.now() - startedAt } }))
      return {
      tables: resolvedPublicTables.map((table) => table.publicTable),
      ...(schemaOnly ? { schemaOnly: true } : null),
      }
    }
    phase = 'session-acquire'
    let migrationState
    await client.transaction(() => {
      throw new Error('native schema migration does not use queryAst')
    }, async (tx) => {
      phase = 'prepare'
      migrationState = await applyNativeSchema(tx, instance, {
        prepare: true,
        migrationFile: null,
        finalize: true,
        internalTables,
      })
      phase = migrationState.pendingMigrationFiles.length > 0
        ? 'first-migration-commit'
        : 'finalize-commit'
    })
    firstPath = migrationState.path ?? 'replay'
    const remainingMigrationFiles = migrationState.pendingMigrationFiles
    for (const [index, migrationFile] of remainingMigrationFiles.entries()) {
      await client.transaction(() => {
        throw new Error('native schema migration does not use queryAst')
      }, async (tx) => {
        phase = 'migration ' + migrationFile
        migrationState = await applyNativeSchema(tx, instance, {
          prepare: false,
          migrationFile,
          finalize: index === remainingMigrationFiles.length - 1,
        })
        phase = migrationState.pendingMigrationFiles.length === 0
          ? 'finalize-commit'
          : 'migration-commit ' + migrationFile
      })
    }
  } catch (error) {
    throw new Error(
      'schema migration failed on instance ' + instance + ' during ' + phase + ': ' +
        (error && error.message ? error.message : String(error)) +
        (await liveSchemaSummary(client)),
      { cause: error },
    )
  }
  console.info(JSON.stringify({ orezMigration: { instance, path: firstPath, ms: Date.now() - startedAt } }))
  return {
    tables: resolvedPublicTables.map((table) => table.publicTable),
    ...(schemaOnly ? { schemaOnly: true } : null),
  }
}

return { migrate, resolvedPublicTables }
}

const defaultMigrations = createNativeMigrations({
  schema,
  nativeSqlStatements: ${JSON.stringify(withSchemaChanges(parts.nativeSqlStatements))},
  freshSchemaStatements: ${JSON.stringify(parts.freshSchemaStatements)},
  configuredPublicTables: ${JSON.stringify(parts.publicTables ?? [])},
  expectedTables: ${JSON.stringify(parts.expectedTables ?? [])},
  expectedIndexes: ${JSON.stringify(parts.expectedIndexes ?? [])},
})
${
  bootSets
    ? `
const bootSets = ${JSON.stringify(bootSets.sets, (key, value) =>
        key === 'nativeSqlStatements' ? withSchemaChanges(value) : value
      )}
const bootSetContentHashes = ${JSON.stringify(bootSetContentHashes)}
const bootSetMigrations = new Map()
const bootSetVersions = new Map()

function hashBootSchema(text) {
  let a = 2166136261
  let b = 335903614
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i)
    a = Math.imul(a ^ code, 16777619)
    b = Math.imul(b ^ (code + i), 2246822519)
  }
  return (a >>> 0).toString(16).padStart(8, '0') + (b >>> 0).toString(16).padStart(8, '0')
}

function schemaForTables(tables) {
  const owned = new Set(tables)
  return {
    ...schema,
    tables: Object.fromEntries(
      Object.entries(schema.tables || {}).filter(([, table]) =>
        table && typeof table.name === 'string' &&
        owned.has(String(table.serverName || table.name).replace(/^public\\./, '')),
      ),
    ),
  }
}

function versionForInstance(instance) {
  const name = bootSetForInstance(instance)
  if (name === null) return SCHEMA_VERSION
  let version = bootSetVersions.get(name)
  if (!version) {
    const set = bootSets[name]
    const base = bootSetContentHashes[name]
    if (!set || !base) {
      throw new Error('instance ' + instance + ' selects unknown boot set ' + JSON.stringify(name))
    }
    version = 'boot:' + name + ':' + base + ':' + hashBootSchema(JSON.stringify(schemaForTables(set.tables).tables))
    bootSetVersions.set(name, version)
  }
  return version
}

function migrationsForInstance(instance) {
  const name = bootSetForInstance(instance)
  if (name === null) return defaultMigrations
  let migrations = bootSetMigrations.get(name)
  if (!migrations) {
    const set = bootSets[name]
    if (!set) {
      throw new Error('instance ' + instance + ' selects unknown boot set ' + JSON.stringify(name))
    }
    migrations = createNativeMigrations({
      schema: schemaForTables(set.tables),
      nativeSqlStatements: set.nativeSqlStatements,
      freshSchemaStatements: set.freshSchemaStatements,
      configuredPublicTables: set.publicTables || [],
      expectedTables: set.expectedTables || [],
      expectedIndexes: set.expectedIndexes || [],
    })
    bootSetMigrations.set(name, migrations)
  }
  return migrations
}
`
    : `
function migrationsForInstance() {
  return defaultMigrations
}
`
}
export async function ${runCloudflareMigrations}(options = {}) {
  return migrationsForInstance(options.instance ?? 'singleton').migrate(options)
}

export { ${runCloudflareMigrations} as runCloudflareMigrations }
export const orezAppSchema = {
  version: SCHEMA_VERSION,${bootSets ? '\n  versionForInstance,' : ''}
  schema,
  publicTables: defaultMigrations.resolvedPublicTables,
  migrate: ${runCloudflareMigrations},
}
`
  }

  const exhaustive: never = parts
  throw new TypeError(`unsupported Cloudflare migration mode: ${String(exhaustive)}`)
}
