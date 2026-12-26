import { isJsonValue } from './crud.js'
import { reportPushDiagnostics, type PushDiagnosticsOptions } from './diagnostics.js'
import {
  createEffectAttempt,
  runCommittedEffects,
  type EffectAttempt,
} from './effects.js'
import { MutationApplicationError, SyncExecutorRequestError } from './errors.js'
import {
  commitPackedLedger,
  initializePackedLedger,
  readPackedLMID,
} from './packed-ledger.js'
import { createServerTransaction } from './transaction.js'
import { beginWriteSetCapture } from './write-set.js'

import type {
  ApplicationDatabase,
  ApplicationTransaction,
  AuthData,
  CreateSyncExecutorOptions,
  JsonValue,
  MutatorRegistry,
  NormalizedClaims,
  PushResult,
  ServerTransaction,
  SyncExecutor,
} from './types.js'
import type { Schema } from 'orez-sync-executor/zero'

const CLEANUP_RESULTS_MUTATION_NAME = '_zero_cleanupResults'

type PushMutation = {
  readonly type: 'custom'
  readonly id: number
  readonly clientID: string
  readonly name: string
  readonly args: readonly JsonValue[]
}

type PushBody = {
  readonly clientGroupID: string
  readonly mutations: readonly PushMutation[]
  readonly pushVersion: number
}

type Preflight =
  | { readonly kind: 'applied' }
  | { readonly kind: 'replay'; readonly expected: number }

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function isMutationID(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
}

function isMutationApplicationError(
  error: unknown
): error is Error & { readonly details: JsonValue | undefined } {
  return (
    isRecord(error) &&
    error.name === 'MutationApplicationError' &&
    typeof error.message === 'string' &&
    (error.details === undefined || isJsonValue(error.details))
  )
}

function isMutationWriteSetError(error: unknown): error is Error {
  return isRecord(error) && error.name === 'MutationWriteSetError'
}

// exported because the durable-object host answers the same rejection over
// HTTP and must not duck-type it a second time.
export function isMutationRetryError(error: unknown): error is Error & {
  readonly retryAfterMs: number
  readonly details: JsonValue | undefined
} {
  return (
    isRecord(error) &&
    error.name === 'MutationRetryError' &&
    typeof error.message === 'string' &&
    Number.isSafeInteger(error.retryAfterMs) &&
    Number(error.retryAfterMs) >= 0 &&
    (error.details === undefined || isJsonValue(error.details))
  )
}

function validatePushBody(value: unknown): PushBody {
  if (
    !isRecord(value) ||
    typeof value.clientGroupID !== 'string' ||
    value.clientGroupID.length === 0 ||
    !Array.isArray(value.mutations) ||
    typeof value.pushVersion !== 'number' ||
    !Number.isFinite(value.pushVersion)
  ) {
    throw new SyncExecutorRequestError(400, 'invalid push body')
  }

  const mutations: PushMutation[] = []
  for (const [index, mutation] of value.mutations.entries()) {
    if (
      !isRecord(mutation) ||
      mutation.type !== 'custom' ||
      (!isMutationID(mutation.id) &&
        !(mutation.name === CLEANUP_RESULTS_MUTATION_NAME && mutation.id === 0)) ||
      typeof mutation.clientID !== 'string' ||
      mutation.clientID.length === 0 ||
      typeof mutation.name !== 'string' ||
      mutation.name.length === 0 ||
      !Array.isArray(mutation.args) ||
      !mutation.args.every(isJsonValue)
    ) {
      throw new SyncExecutorRequestError(400, `invalid mutation at index ${index}`)
    }
    mutations.push(mutation as PushMutation)
  }
  return {
    clientGroupID: value.clientGroupID,
    mutations,
    pushVersion: value.pushVersion,
  }
}

// a mutator that throws is an application failure, not a transport failure:
// upstream zero's process-mutations wraps any handler error the same way, so
// the write rolls back, the client gets an app result, and the ledger still
// advances. rethrowing instead would make the client retry that id forever and
// block every later mutation in its group. ledger and database failures raised
// outside the mutator stay fatal.
//
// a MutationRetryError is the deliberate exception: the mutator is saying the
// mutation is fine but cannot run yet. wrapping that as permanent would both
// drop the caller's data and, since the acknowledgement is itself a write,
// charge for every refusal. it travels out of the push untouched instead.
function toApplicationError(error: unknown): unknown {
  if (isMutationRetryError(error)) return error
  if (isMutationWriteSetError(error)) return error
  if (isMutationApplicationError(error)) return error
  if (error instanceof SyncExecutorRequestError) return error
  const message = error instanceof Error ? error.message : String(error)
  return new MutationApplicationError(applicationErrorDetails(error), message)
}

// mirrors zero's getErrorDetails exactly: a json-safe details payload wins, so a
// thrown app error keeps what it carried (flagged words, field paths), then
// named-error metadata, then nothing. an unnamed Error contributes no details
// and the result omits the field, which is what upstream puts on the wire.
function applicationErrorDetails(error: unknown): JsonValue | undefined {
  if (isRecord(error) && isJsonValue(error.details)) return error.details
  if (error instanceof Error && error.name && error.name !== 'Error') {
    return { name: error.name }
  }
  return undefined
}

function validateClaims(claims: NormalizedClaims): void {
  if (!claims || typeof claims.userID !== 'string' || claims.userID.length === 0) {
    throw new SyncExecutorRequestError(403, 'authenticated claims require a userID')
  }
}

function quoteIdentifier(value: string): string {
  if (!value) throw new TypeError('SQL identifier must not be empty')
  return `"${value.replaceAll('"', '""')}"`
}

function placeholders(count: number): string[] {
  return Array.from({ length: count }, () => '?')
}

async function initializeLedger(database: ApplicationDatabase): Promise<void> {
  await database.transaction(async (tx) => {
    const clients = quoteIdentifier('_zsync_clients')
    await tx.exec(`CREATE TABLE IF NOT EXISTS ${clients} (
      "clientGroupID" TEXT NOT NULL,
      "clientID" TEXT NOT NULL,
      "lastMutationID" INTEGER NOT NULL,
      "userID" TEXT,
      PRIMARY KEY ("clientGroupID", "clientID")
    )`)
  })
  await initializePackedLedger(database)
}

async function preflight(
  tx: ApplicationTransaction,
  clientGroupID: string,
  clientID: string,
  mutationID: number,
  userID: string
): Promise<Preflight> {
  const clients = quoteIdentifier('_zsync_clients')
  const params = placeholders(5)
  await tx.exec(
    `INSERT INTO ${clients} ("clientGroupID", "clientID", "lastMutationID", "userID")
     SELECT ${params[0]}, ${params[1]}, 0, ${params[2]}
     WHERE NOT EXISTS (
       SELECT 1 FROM ${clients}
       WHERE "clientGroupID" = ${params[3]} AND "userID" IS NOT NULL AND "userID" <> ${params[4]}
     )
     ON CONFLICT ("clientGroupID", "clientID")
     DO UPDATE SET "userID" = excluded."userID" WHERE ${clients}."userID" IS NULL`,
    [clientGroupID, clientID, userID, clientGroupID, userID]
  )

  const [groupParam] = placeholders(1)
  const owners = await tx.query<{ userID: string }>(
    `SELECT DISTINCT "userID" AS "userID" FROM ${clients}
     WHERE "clientGroupID" = ${groupParam} AND "userID" IS NOT NULL`,
    [clientGroupID]
  )
  if (owners.some((row) => row.userID !== userID)) {
    throw new SyncExecutorRequestError(403, 'client group belongs to a different user')
  }

  const lmid = await readPackedLMID(tx, clientGroupID, clientID)
  if (mutationID <= lmid) return { kind: 'replay', expected: lmid + 1 }
  if (mutationID > lmid + 1) {
    throw new SyncExecutorRequestError(
      400,
      `mutation id ${mutationID} skips lmid ${lmid} (out of order)`
    )
  }
  return { kind: 'applied' }
}

export function registerMutators<
  S extends Schema,
  const Registry extends Record<string, MutatorRegistry<S>[string]>,
>(registry: Registry): Readonly<Registry> {
  return Object.freeze({ ...registry })
}

export function createSyncExecutor<S extends Schema>(
  options: CreateSyncExecutorOptions<S>
): SyncExecutor<S> {
  const { database, effects, mutators, schema } = options
  let ledgerInitialization: Promise<void> | undefined
  const ensureLedger = () =>
    (ledgerInitialization ??= initializeLedger(database).catch((error) => {
      ledgerInitialization = undefined
      throw error
    }))
  const beginApplicationWrite = (applicationTx: ApplicationTransaction) =>
    beginWriteSetCapture(schema, applicationTx)

  async function runMutation(
    mutator: MutatorRegistry<S>[string],
    args: JsonValue,
    claims: NormalizedClaims,
    identity: { clientGroupID: string; clientID: string; mutationID: number } | undefined
  ): Promise<readonly ReturnType<EffectAttempt['entries']>[number][]> {
    await ensureLedger()
    let committedEffects: ReturnType<EffectAttempt['entries']> = []
    await database.transaction(async (applicationTx) => {
      const writeSet = await beginApplicationWrite(applicationTx)
      const attempt = createEffectAttempt()
      const tx = createServerTransaction(
        schema,
        writeSet.transaction,
        identity?.clientID,
        identity?.mutationID
      )
      const ctx = identity
        ? {
            source: 'zero-push' as const,
            claims,
            ...identity,
            defer: attempt.defer,
          }
        : {
            source: 'direct' as const,
            claims,
            defer: attempt.defer,
          }
      try {
        await mutator({ tx, args, ctx })
        await writeSet.commit()
        attempt.close()
        committedEffects = attempt.entries()
      } catch (error) {
        attempt.close()
        throw error
      }
    })
    return committedEffects
  }

  return {
    schema,

    async push(body: unknown, claims: NormalizedClaims): Promise<PushResult> {
      validateClaims(claims)
      const push = validatePushBody(body)
      if (push.pushVersion !== 1) {
        return {
          pushResponse: {
            error: 'unsupportedPushVersion',
            mutationIDs: push.mutations.map(({ clientID, id }) => ({ clientID, id })),
          },
        }
      }
      await ensureLedger()

      const results: Array<{
        id: { clientID: string; id: number }
        result:
          | Record<string, never>
          | { error: 'alreadyProcessed'; details: string }
          | { error: 'app'; message: string; details?: JsonValue }
      }> = []

      for (const mutation of push.mutations) {
        if (mutation.name === CLEANUP_RESULTS_MUTATION_NAME) continue
        const id = { clientID: mutation.clientID, id: mutation.id }
        let committedEffects: ReturnType<EffectAttempt['entries']> = []
        try {
          const decision = await database.transaction(async (applicationTx) => {
            const current = await preflight(
              applicationTx,
              push.clientGroupID,
              mutation.clientID,
              mutation.id,
              claims.userID
            )
            if (current.kind === 'replay') return current

            const writeSet = await beginApplicationWrite(applicationTx)
            const attempt = createEffectAttempt()
            const tx = createServerTransaction(
              schema,
              writeSet.transaction,
              mutation.clientID,
              mutation.id
            )
            try {
              try {
                // resolved in here so an unknown name is an application error
                // too: a stale client naming a removed mutator would otherwise
                // retry it forever and block its later mutation ids
                if (!Object.hasOwn(mutators, mutation.name)) {
                  throw new Error(`unknown mutator: ${mutation.name}`)
                }
                await mutators[mutation.name]!({
                  tx,
                  args: mutation.args[0] ?? null,
                  ctx: {
                    source: 'zero-push',
                    claims,
                    clientGroupID: push.clientGroupID,
                    clientID: mutation.clientID,
                    mutationID: mutation.id,
                    defer: attempt.defer,
                  },
                })
              } catch (error) {
                throw toApplicationError(error)
              }
              await writeSet.commit({
                clientGroupID: push.clientGroupID,
                clientID: mutation.clientID,
                mutationID: mutation.id,
              })
              attempt.close()
              committedEffects = attempt.entries()
              return current
            } catch (error) {
              attempt.close()
              throw error
            }
          })

          if (decision.kind === 'replay') {
            results.push({
              id,
              result: {
                error: 'alreadyProcessed',
                details: `Ignoring mutation from ${mutation.clientID} with ID ${mutation.id} as it was already processed. Expected: ${decision.expected}`,
              },
            })
            continue
          }
          results.push({ id, result: {} })
          await runCommittedEffects(committedEffects, effects)
        } catch (error) {
          if (!isMutationApplicationError(error)) throw error
          await database.transaction(async (applicationTx) => {
            const decision = await preflight(
              applicationTx,
              push.clientGroupID,
              mutation.clientID,
              mutation.id,
              claims.userID
            )
            if (decision.kind === 'applied') {
              await commitPackedLedger(applicationTx, [], {
                clientGroupID: push.clientGroupID,
                clientID: mutation.clientID,
                mutationID: mutation.id,
              })
            }
          })
          results.push({
            id,
            result: {
              error: 'app',
              message: error.message,
              ...(error.details === undefined ? {} : { details: error.details }),
            },
          })
        }
      }
      return { pushResponse: { mutations: results } }
    },

    async execute(name, args, claims): Promise<void> {
      validateClaims(claims)
      if (!Object.hasOwn(mutators, name)) throw new Error(`unknown mutator: ${name}`)
      const committed = await runMutation(mutators[name]!, args, claims, undefined)
      await runCommittedEffects(committed, effects)
    },

    async transaction<Value>(
      claims: NormalizedClaims,
      work: (tx: ServerTransaction<S>) => Value | Promise<Value>
    ): Promise<Value> {
      validateClaims(claims)
      await ensureLedger()
      return database.transaction(async (applicationTx) => {
        const writeSet = await beginApplicationWrite(applicationTx)
        const value = await work(createServerTransaction(schema, writeSet.transaction))
        await writeSet.commit()
        return value
      })
    },

    async query<Result>(
      claims: NormalizedClaims,
      work: (tx: ServerTransaction<S>) => Result | Promise<Result>
    ): Promise<Result> {
      validateClaims(claims)
      await ensureLedger()
      return database.transaction(async (applicationTx) => {
        const writeSet = await beginApplicationWrite(applicationTx)
        const value = await work(createServerTransaction(schema, writeSet.transaction))
        await writeSet.commit()
        return value
      })
    },

    async forgetUser(userID: string): Promise<number> {
      if (!userID || typeof userID !== 'string') {
        throw new Error('userID must be a non-empty string')
      }
      return database.transaction(async (applicationTx) => {
        const tables = await applicationTx.query<{ name: string }>(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name = '_zsync_clients'"
        )
        if (tables.length === 0) return 0
        const groups = await applicationTx.query<{ clientGroupID: string }>(
          'SELECT DISTINCT clientGroupID FROM _zsync_clients WHERE userID = ? ORDER BY clientGroupID',
          [userID]
        )
        if (groups.length === 0) return 0
        const ids = groups.map(({ clientGroupID }) => clientGroupID)
        await applicationTx.exec(
          'DELETE FROM _zsync_clients WHERE clientGroupID IN (SELECT DISTINCT clientGroupID FROM _zsync_clients WHERE userID = ?)',
          [userID]
        )
        return ids.length
      })
    },
  }
}

export async function handleSyncExecutorPushRequest<S extends Schema>(options: {
  readonly executor: SyncExecutor<S>
  readonly request: Request
  readonly authData: AuthData | null
  readonly diagnostics?: PushDiagnosticsOptions
}): Promise<Response> {
  let bodyText = ''
  try {
    bodyText = await options.request.text()
    let body: unknown
    try {
      body = JSON.parse(bodyText)
    } catch {
      throw new SyncExecutorRequestError(400, 'invalid JSON request body')
    }
    const claims: Record<string, JsonValue> = {
      userID: options.authData?.id ?? 'anon',
    }
    if (options.authData) {
      claims.authData = options.authData as unknown as JsonValue
    }
    const result = await options.executor.push(body, claims as NormalizedClaims)
    await reportPushDiagnostics(options.diagnostics, {
      request: options.request,
      bodyText,
      response: result.pushResponse,
    })
    // the body IS zero's mutate response; wrapping it in another object fails
    // zero's mutateResponseSchema and the push comes back as PushFailed
    return Response.json(result.pushResponse)
  } catch (error) {
    const status = pushErrorStatus(error)
    await reportPushDiagnostics(options.diagnostics, {
      request: options.request,
      bodyText,
      error,
      status,
    })
    const body: Record<string, JsonValue> = {
      error:
        status >= 500
          ? 'internal error'
          : error instanceof Error
            ? error.message
            : String(error),
    }
    const headers: Record<string, string> = {}
    if (isMutationRetryError(error)) {
      if (error.details !== undefined) body.details = error.details
      body.retryAfterMs = error.retryAfterMs
      // Retry-After is whole seconds on the wire, and rounding down would tell
      // a caller to come back while the window it must wait out is still open.
      headers['retry-after'] = String(Math.ceil(error.retryAfterMs / 1000))
    }
    return Response.json(body, { status, headers })
  }
}

// every rejection class here carries the status it means, so reading the field
// covers all of them at once and keeps working for a class built by another
// copy of this package, the way the name checks above do.
function pushErrorStatus(error: unknown): number {
  if (isRecord(error)) {
    const status = Number(error.status)
    if (Number.isInteger(status) && status >= 400 && status <= 599) return status
  }
  return 500
}
