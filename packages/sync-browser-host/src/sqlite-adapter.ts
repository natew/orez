import { executeTransactionQueryPlan } from 'orez-sync-cf-host/transaction-query'
import { encodeSqlValue } from 'orez-sync-executor/sqlite'

import type { SyncSql } from './types.js'
import type { BedrockSqliteModule, Database, Statement } from 'bedrock-sqlite/browser'
import type {
  CompiledTransactionQueryPlan,
  TransactionQueryBudget,
} from 'orez-sync-cf-host/transaction-query'
import type { TransactionQueryFormat } from 'orez-sync-executor'
import type {
  ApplicationTransaction,
  ExecResult as SQLiteExecResult,
  SqlStatementMetadata,
} from 'orez-sync-executor'
import type { SqlWireValue } from 'orez-sync-executor/sqlite'

export type WireValue = SqlWireValue

export type WireRow = { columns: string[]; values: WireValue[] }

export interface JsSyncDb {
  exec(sql: string, params: WireValue[]): void
  query(sql: string, params: WireValue[]): WireRow[]
}

export type MemfsFile = { data: Uint8Array; size: number }
export type BedrockBrowserModule = BedrockSqliteModule & {
  _memfs: {
    files: Record<string, MemfsFile>
    fds: Record<number, { path: string; pos: number }>
    nextFd: number
  }
}

const TX_SQL = /^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)(?=\s|;|$)/i
const NUMBERED_PARAMETER = /\?[0-9]+/
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER)
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER)

export function assertConsumerSql(sql: string): void {
  if (TX_SQL.test(sql)) {
    throw new TypeError('transaction SQL is host-owned and forbidden')
  }
  if (NUMBERED_PARAMETER.test(sql)) {
    throw new TypeError('numbered parameters are forbidden; use positional ? bindings')
  }
}

function decodeBinding(value: WireValue): unknown {
  switch (value.kind) {
    case 'null':
      return null
    case 'integer': {
      const exact = BigInt(value.value)
      return exact >= MIN_SAFE && exact <= MAX_SAFE ? Number(exact) : exact
    }
    case 'real':
    case 'text':
      return value.value
    case 'blob':
      return Uint8Array.from(value.value)
  }
}

function encodeResult(value: unknown): WireValue {
  return encodeSqlValue(value)
}

function enableSafeIntegers(statement: unknown): void {
  if (typeof (statement as { safeIntegers?: unknown })?.safeIntegers === 'function') {
    ;(statement as { safeIntegers(toggle?: boolean): unknown }).safeIntegers(true)
  }
}

class StatementCache {
  readonly #statements = new Map<string, Statement>()

  constructor(private readonly db: Database) {}

  get(sql: string): Statement {
    let statement = this.#statements.get(sql)
    if (!statement) {
      statement = this.db.prepare(sql)
      enableSafeIntegers(statement)
      this.#statements.set(sql, statement)
    }
    return statement
  }
}

/** The synchronous wire-value database boundary consumed by sync-wasm. */
export class BedrockSyncDb implements JsSyncDb {
  readonly #statements: StatementCache

  constructor(db: Database) {
    this.#statements = new StatementCache(db)
  }

  exec(sql: string, params: WireValue[]): void {
    assertConsumerSql(sql)
    this.#statements.get(sql).run(params.map(decodeBinding))
  }

  query(sql: string, params: WireValue[]): WireRow[] {
    assertConsumerSql(sql)
    const statement = this.#statements.get(sql)
    const bindings = params.map(decodeBinding)
    if (typeof (statement as unknown as { values?: unknown }).values === 'function') {
      const columns =
        (statement as unknown as { columnNames?: string[] }).columnNames ?? []
      const rawRows = (
        statement as unknown as { values(params: unknown[]): unknown[][] }
      ).values(bindings)
      return rawRows.map((values) => ({
        columns,
        values: values.map(encodeResult),
      }))
    }
    const rawStatement = typeof statement.raw === 'function' ? statement.raw() : statement
    const columns =
      typeof rawStatement.columns === 'function'
        ? rawStatement.columns().map((column) => column.name)
        : []
    const rawRows = rawStatement.all(bindings) as unknown[][]
    return rawRows.map((values) => ({
      columns,
      values: values.map(encodeResult),
    }))
  }
}

/** Synchronous application SQL used only while the host owns the operation. */
export class BedrockDirectSql implements SyncSql {
  #totalChangesStatement?: Statement
  #returning?: Statement
  private schemaGuard?: <T>(sql: string, run: () => T) => T

  constructor(private readonly db: Database) {}

  #totalChanges(): number | bigint {
    if (!this.#totalChangesStatement) {
      this.#totalChangesStatement = this.db.prepare('SELECT total_changes()').pluck()
      enableSafeIntegers(this.#totalChangesStatement)
    }
    return this.#totalChangesStatement.get()
  }

  setSchemaGuard(guard: <T>(sql: string, run: () => T) => T): void {
    this.schemaGuard = guard
  }

  finishWrites(): void {
    this.#returning?.finalize()
    this.#returning = undefined
  }

  exec(
    sql: string,
    params: readonly unknown[] = [],
    _metadata?: SqlStatementMetadata,
    onChange?: () => void
  ): SQLiteExecResult {
    assertConsumerSql(sql)
    this.finishWrites()
    const run = () => {
      const before = onChange && this.#totalChanges()
      const result = this.execRaw(sql, params)
      if (onChange && before !== this.#totalChanges()) onChange()
      return result
    }
    return this.schemaGuard ? this.schemaGuard(sql, run) : run()
  }

  private execRaw(sql: string, params: readonly unknown[]): SQLiteExecResult {
    if (params.length === 0) {
      this.db.exec(sql)
      const statement = this.db.prepare('SELECT changes() AS changes')
      try {
        enableSafeIntegers(statement)
        const result = statement.get() as { changes: number | bigint }
        return { changes: Number(result.changes) }
      } finally {
        statement.finalize()
      }
    }
    const statement = this.db.prepare(sql)
    try {
      enableSafeIntegers(statement)
      const res = statement.run([...params]) as { changes?: number | bigint }
      return { changes: Number(res.changes ?? 0) }
    } finally {
      statement.finalize()
    }
  }

  query<Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
    onWrite?: (rowsChanged: boolean) => void
  ): Row[] {
    assertConsumerSql(sql)
    const run = () => {
      // perf: bulk mutations alternate writes with permission reads. reuse the
      // last returning write so sqlite compiles its triggers once per batch.
      const statement =
        this.#returning?.source === sql ? this.#returning : this.db.prepare(sql)
      try {
        enableSafeIntegers(statement)
        // bedrock keeps the original column count even if sqlite recompiles after ddl.
        if (!statement.reader) this.finishWrites()
        const trackWrite = onWrite && !statement.readonly
        const before = trackWrite && this.#totalChanges()
        const rows = statement.all([...params]) as Row[]
        if (trackWrite) {
          onWrite(before !== this.#totalChanges())
          if (params.length && statement.reader && statement !== this.#returning) {
            this.#returning?.finalize()
            this.#returning = statement
          }
        }
        return rows
      } finally {
        if (statement !== this.#returning) statement.finalize()
      }
    }
    return this.schemaGuard ? this.schemaGuard(sql, run) : run()
  }
}

export class BedrockMutatorSql implements ApplicationTransaction {
  constructor(
    private readonly direct: BedrockDirectSql,
    private readonly compileQuery: (
      ast: unknown,
      format: TransactionQueryFormat
    ) => CompiledTransactionQueryPlan,
    private readonly queryBudget?: Partial<TransactionQueryBudget>
  ) {}

  async exec(
    sql: string,
    params: readonly unknown[] = [],
    metadata?: SqlStatementMetadata,
    onChange?: () => void
  ): Promise<SQLiteExecResult> {
    return this.direct.exec(sql, params, metadata, onChange)
  }

  async query<Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
    onWrite?: (rowsChanged: boolean) => void
  ): Promise<Row[]> {
    return this.direct.query<Row>(sql, params, onWrite)
  }

  async queryAst<Result = unknown>(
    ast: unknown,
    format: TransactionQueryFormat,
    queryName?: string
  ): Promise<Result> {
    const compiled = this.compileQuery(ast, format)
    return executeTransactionQueryPlan<Result>(
      compiled,
      (sql, params) => this.direct.query(sql, params),
      { queryName, budget: this.queryBudget }
    )
  }
}
