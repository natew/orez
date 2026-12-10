import { asQueryInternals } from '../zero/bindings.js'
import { createBuilder, getQuery, mustGetQuery } from '../zero/zero.js'
import { createPermissions } from './createPermissions.js'
import { createAsyncContext, setupAsyncLocalStorage } from './helpers/asyncContext.js'
import { createMutators } from './helpers/createMutators.js'
import { globalValue } from './helpers/globalValue.js'
import { getScopedAuthData, runWithAuthScope } from './helpers/mutatorContext.js'
import { runWithQueryContext, runWithSyncQueryContext } from './helpers/queryContext.js'
import { getMutationsPermissions } from './modelRegistry.js'
import { setCustomQueries } from './run.js'
import { getZQL, setEnvironment, setSchema } from './state.js'
import { setEvaluatingPermission } from './where.js'
import { setRunner } from './zeroRunner.js'

import type { handleQueryRequest as zeroHandleQueryRequest } from '../zero/server.js'
import type {
  AnyQueryRegistry,
  HumanReadable,
  Query,
  Schema as ZeroSchema,
  ServerTransaction as RocicorpServerTransaction,
} from '../zero/zero.js'
import type { OneDataSchema } from './one-schema.js'
import type {
  AdminRoleMode,
  AsyncActionEnvelope,
  AuthData,
  GenericModels,
  MutatorContext,
  QueryBuilder,
  Transaction,
} from './types.js'
import type { ArgSchema } from './validate.js'

// a host that runs these bindings off node supplies its own AsyncLocalStorage;
// without one, every server mutator's authData and ambient context are null.
export { setupAsyncLocalStorage }

export type DataServerApp<S extends ZeroSchema, M extends GenericModels> = {
  schema: S
  models: M
  queries: AnyQueryRegistry
  mutationValidators: Record<string, Record<string, ArgSchema>>
}

export type DataServerRegistration = {
  app: DataServerApp<ZeroSchema, GenericModels>
  sourceSchema: OneDataSchema
}

function dataServerRegistration() {
  return globalValue<{ current?: DataServerRegistration }>(
    'limesync.data:app-server',
    () => ({})
  )
}

/** Records the generated One data app for packages in this server runtime. */
export function registerDataServerApp(registration: DataServerRegistration): void {
  dataServerRegistration().current = registration
}

/** Reads the app registered by the generated server module. */
export function getDataServerApp(): DataServerRegistration {
  const { current } = dataServerRegistration()
  if (!current) {
    throw new Error('[limesync] the One data server app has not been registered')
  }
  return current
}

export type JsonPrimitive = string | number | boolean | null
export type JsonValue =
  | JsonPrimitive
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue }

export type NormalizedClaims = {
  readonly userID: string
  readonly [claim: string]: JsonValue
}

export type TransactionQueryFormat = {
  readonly relationships: Readonly<Record<string, TransactionQueryFormat>>
  readonly singular: boolean
}

export type SqlStatementMetadata = {
  readonly table: string
  readonly publicTable: string
  readonly kind: 'delete' | 'insert' | 'update' | 'upsert'
}

export interface ZeroServerApplicationTransaction {
  exec(
    sql: string,
    params?: readonly unknown[],
    metadata?: SqlStatementMetadata
  ): Promise<{ readonly changes: number }>
  query<Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[]
  ): Promise<readonly Row[]>
  queryAst<Result = unknown>(
    ast: JsonValue,
    format: TransactionQueryFormat,
    queryName?: string
  ): Promise<Result>
}

export type ZeroServerTransaction<Schema extends ZeroSchema> = RocicorpServerTransaction<
  Schema,
  ZeroServerApplicationTransaction
>

export type ZeroServerMutationContext = {
  readonly claims: NormalizedClaims
  defer(
    effect: () => void | Promise<void>,
    options?: { readonly barrier?: boolean }
  ): void
}

export type ZeroServerRegisteredMutator<Schema extends ZeroSchema = ZeroSchema> =
  (input: {
    readonly tx: ZeroServerTransaction<Schema>
    readonly args: JsonValue
    readonly ctx: ZeroServerMutationContext
  }) => void | Promise<void>

export type ZeroServerMutatorRegistry<Schema extends ZeroSchema = ZeroSchema> = Readonly<
  Record<string, ZeroServerRegisteredMutator<Schema>>
>

export interface ZeroServerExecutor<Schema extends ZeroSchema> {
  execute(name: string, args: JsonValue, claims: NormalizedClaims): Promise<void>
  transaction<Value>(
    claims: NormalizedClaims,
    work: (tx: ZeroServerTransaction<Schema>) => Value | Promise<Value>
  ): Promise<Value>
  query<Result>(
    claims: NormalizedClaims,
    work: (tx: ZeroServerTransaction<Schema>) => Result | Promise<Result>
  ): Promise<Result>
}

export type ValidateQueryArgs = {
  authData: AuthData | null
  queryName: string
  params: unknown
}

export type ValidateMutationArgs = {
  authData: AuthData | null
  mutatorName: string
  tableName: string
  args: unknown
}

export type ValidateQueryFn = (args: ValidateQueryArgs) => void
export type ValidateMutationFn = (args: ValidateMutationArgs) => void | Promise<void>

type MutateAuthData = Pick<AuthData, 'id'> & Partial<AuthData>

export type MutateOptions = {
  authData?: MutateAuthData
}

export type ServerMutate<Models extends GenericModels> = {
  [Key in keyof Models]: {
    [K in keyof Models[Key]['mutate']]: Models[Key]['mutate'][K] extends (
      ctx: MutatorContext,
      arg: infer Arg
    ) => any
      ? (arg: Arg, options?: MutateOptions) => Promise<void>
      : (options?: MutateOptions) => Promise<void>
  }
}

export type ZeroServerActionsConfig<Action extends AsyncActionEnvelope> = {
  // used by runtimes that can execute application effects locally.
  execute(action: Action): void | Promise<void>
  // when present, this is the selected route. failures do not fall back to
  // local execution, which prevents an action from running twice.
  dispatchRemote?(action: Action): void | Promise<void>
}

export type CreateZeroServerBindingsOptions<
  Schema extends ZeroSchema,
  Models extends GenericModels,
  ServerActions extends Record<string, unknown>,
  Action extends AsyncActionEnvelope = never,
> = {
  schema: Schema
  models: Models
  createServerActions: () => ServerActions
  actions?: ZeroServerActionsConfig<Action>
  queries?: AnyQueryRegistry
  mutations?: Record<string, Record<string, ArgSchema>>
  validateQuery?: ValidateQueryFn
  validateMutation?: ValidateMutationFn
  defaultAllowAdminRole?: AdminRoleMode
  mapClaims?: (claims: NormalizedClaims) => AuthData | null
}

export type ZeroServerBindings<
  Schema extends ZeroSchema,
  Models extends GenericModels,
> = {
  mutators: ZeroServerMutatorRegistry<Schema>
  /**
   * The app's queries in the standard Zero registry shape a sync host
   * resolves in-process: entries map the host's claims to authData, run the
   * limesync query context, serve `permission.<table>` queries, and apply
   * `validateQuery`. Pass this straight to the host config's `queries`.
   */
  queries: AnyQueryRegistry
  resolveQuery(
    name: string,
    args: readonly JsonValue[],
    authData: AuthData | null
  ): Promise<JsonValue>
  transformQueryRequest(options: {
    authData: AuthData | null
    request: Request
  }): ReturnType<typeof zeroHandleQueryRequest>
  server(executor: ZeroServerExecutor<Schema>): {
    mutate: ServerMutate<Models>
    transaction<Value>(
      authData: AuthData | null,
      work: (tx: Transaction) => Value | Promise<Value>
    ): Promise<Value>
    query<Result>(
      authData: AuthData | null,
      work: (q: QueryBuilder) => Query<any, Schema, Result>
    ): Promise<HumanReadable<Result>>
  }
}

export type CreateSyncQueriesOptions<Schema extends ZeroSchema> = {
  schema: Schema
  queries: AnyQueryRegistry
  validateQuery?: ValidateQueryFn
  defaultAllowAdminRole?: AdminRoleMode
  mapClaims?: (claims: NormalizedClaims) => AuthData | null
}

/**
 * The app's queries in the standard Zero registry shape a sync host resolves
 * in-process, without the rest of the server bindings. This is what a
 * split-worker deployment bundles into its sync worker: schema + query
 * definitions only, no models, server actions, or database. Entries map the
 * host's claims to authData, run the limesync query context, serve
 * `permission.<table>` queries, and apply `validateQuery`.
 */
export function createSyncQueries<Schema extends ZeroSchema>(
  options: CreateSyncQueriesOptions<Schema>
): AnyQueryRegistry {
  setSchema(options.schema, createBuilder(options.schema))
  setEnvironment('server')
  setCustomQueries(options.queries)
  const mapClaims = options.mapClaims ?? defaultMapClaims
  const permissions = createPermissions({
    environment: 'server',
    schema: options.schema,
    adminRoleMode: options.defaultAllowAdminRole ?? 'all',
  })
  // a `namespace.name` lookup yields a standard CustomQuery-shaped entry when
  // the name resolves, and `undefined` when it does not. answering every
  // lookup with an entry would make the registry claim it serves names it has
  // never heard of, and a host cannot then tell a query it does not have from
  // one that failed while building: the host's structural
  // `typeof entry.fn === 'function'` test is how it decides between refusing
  // the pull and dropping one stale query, and a lying proxy takes that
  // decision away. resolution is synchronous by contract: the host applies a
  // whole desired-query patch in one synchronous call.
  const entry = (name: string) => ({
    queryName: name,
    fn: ({ args, ctx }: { args: unknown; ctx: unknown }) => {
      const claims = (ctx ?? { userID: 'anon' }) as NormalizedClaims
      const authData = mapClaims(claims)
      return runWithSyncQueryContext({ authData }, () =>
        resolveServerQuery({
          authData,
          name,
          args,
          queries: options.queries,
          permissions,
          validateQuery: options.validateQuery,
        })
      )
    },
  })
  return new Proxy({ '~': 'QueryRegistry' } as Record<string, unknown>, {
    get(target, namespace) {
      if (typeof namespace !== 'string' || namespace === '~') {
        return target[namespace as string]
      }
      return new Proxy({} as Record<string, unknown>, {
        get(_inner, name) {
          if (typeof name !== 'string') return undefined
          const qualified = `${namespace}.${name}`
          // permission.<table> is served from the model registry rather than
          // the query registry, so it is resolvable exactly when the table has
          // a permission defined.
          if (namespace === 'permission') {
            return getMutationsPermissions(name) ? entry(qualified) : undefined
          }
          // `as any` for the same reason as the mustGetQuery call below: these
          // helpers are typed against a concrete QueryRegistry and this
          // registry is the erased AnyQueryRegistry the host hands us.
          return (getQuery as any)(options.queries, qualified) === undefined
            ? undefined
            : entry(qualified)
        },
      })
    },
  }) as AnyQueryRegistry
}

export function createZeroServerBindings<
  Schema extends ZeroSchema,
  Models extends GenericModels,
  ServerActions extends Record<string, unknown>,
  Action extends AsyncActionEnvelope = never,
>(
  options: CreateZeroServerBindingsOptions<Schema, Models, ServerActions, Action>
): ZeroServerBindings<Schema, Models> {
  setSchema(options.schema, createBuilder(options.schema))
  setEnvironment('server')
  // an app without syncedQueries still serves permission.<table> queries; an
  // unknown name fails per-query, naming it, when a client actually asks.
  const customQueries = options.queries ?? ({} as AnyQueryRegistry)
  setCustomQueries(customQueries)

  const mapClaims = options.mapClaims ?? defaultMapClaims
  const permissions = createPermissions({
    environment: 'server',
    schema: options.schema,
    adminRoleMode: options.defaultAllowAdminRole ?? 'all',
  })
  const registry: Record<string, ZeroServerMutatorRegistry<Schema>[string]> = {}
  const invocation = createAsyncContext<{
    authData: AuthData | null
    ctx: Parameters<ZeroServerMutatorRegistry<Schema>[string]>[0]['ctx']
  }>()
  const executeAction = options.actions
    ? (options.actions.dispatchRemote ?? options.actions.execute)
    : null
  const enqueueTask: NonNullable<MutatorContext['server']>['enqueueTask'] = (
    task,
    taskOptions
  ) => {
    const current = invocation.get()
    if (!current) throw new Error('limesync task scheduled outside a server mutation')
    current.ctx.defer(() => runWithAuthScope(current.authData, task), taskOptions)
  }
  const decoratedMutators = createMutators({
    authData: null,
    bindCan: permissions.bindCan,
    createServerActions: options.createServerActions,
    environment: 'server',
    models: options.models,
    mutationValidators: options.mutations,
    validateMutation: options.validateMutation
      ? async (input) => {
          try {
            await options.validateMutation!(input)
          } catch (error) {
            throw mutationApplicationError(error)
          }
        }
      : undefined,
    resolveAuthData: () => invocation.get()?.authData ?? null,
    enqueueTask,
    enqueueAction(action, actionOptions) {
      if (!executeAction) {
        throw new Error(`limesync async actions are not configured`)
      }
      enqueueTask(() => Promise.resolve(executeAction(action as Action)), actionOptions)
    },
  }) as Record<string, Record<string, (tx: Transaction, args: unknown) => Promise<void>>>

  for (const [modelName, model] of Object.entries(options.models)) {
    for (const mutatorName of Object.keys(model.mutate ?? {})) {
      registry[`${modelName}|${mutatorName}`] = async ({ tx, args, ctx }) => {
        const authData = mapClaims(ctx.claims)
        const mutation = decoratedMutators[modelName]?.[mutatorName]
        if (!mutation)
          throw new Error(`unknown limesync mutator: ${modelName}|${mutatorName}`)
        try {
          await invocation.run({ authData, ctx }, () =>
            mutation(tx as unknown as Transaction, args)
          )
        } catch (error) {
          const name = (error as { name?: unknown })?.name
          if (name === 'MutationApplicationError') throw error
          if (name !== 'PermissionError' && name !== 'ValiError') throw error
          throw mutationApplicationError(error)
        }
      }
    }
  }

  const hostQueries: AnyQueryRegistry = createSyncQueries({
    schema: options.schema,
    queries: customQueries,
    validateQuery: options.validateQuery,
    defaultAllowAdminRole: options.defaultAllowAdminRole,
    mapClaims: options.mapClaims,
  })

  const bindings: ZeroServerBindings<Schema, Models> = {
    // freezing the registry makes the server seam immutable without importing
    // any particular executor implementation.
    mutators: Object.freeze({ ...registry }),
    queries: hostQueries,
    async resolveQuery(name, args, authData) {
      const query = await runWithQueryContext({ authData }, () =>
        resolveServerQuery({
          authData,
          name,
          args: args[0],
          queries: customQueries,
          permissions,
          validateQuery: options.validateQuery,
        })
      )
      return asQueryInternals(query as never).ast as JsonValue
    },
    async transformQueryRequest({ authData, request }) {
      const handler = (name: string, args: unknown) =>
        resolveServerQuery({
          authData,
          name,
          args,
          queries: customQueries,
          permissions,
          validateQuery: options.validateQuery,
        })
      const userID = typeof authData?.id === 'string' ? authData.id : undefined
      const { handleQueryRequest } = await import('../zero/server.js')
      return runWithQueryContext({ authData: authData || ({} as AuthData) }, () =>
        userID === undefined
          ? handleQueryRequest(handler as never, options.schema, request)
          : handleQueryRequest({
              handler: handler as never,
              schema: options.schema,
              request,
              userID,
            })
      )
    },
    server(executor) {
      const transaction = <Value>(
        authData: AuthData | null,
        work: (tx: Transaction) => Value | Promise<Value>
      ) =>
        executor.transaction(authToClaims(authData), (tx) =>
          work(tx as unknown as Transaction)
        )

      setRunner((query) => transaction(null, (tx) => tx.run(query as never)))

      const mutate = new Proxy({} as ServerMutate<Models>, {
        get(_target, modelName: string) {
          return new Proxy(
            {},
            {
              get(_inner, mutatorName: string) {
                const handler = options.models[modelName]?.mutate?.[mutatorName]
                const acceptsArgument =
                  typeof handler === 'function' && handler.length > 1
                return (
                  argsOrOptions: JsonValue | MutateOptions,
                  optionsForArgument?: MutateOptions
                ) => {
                  const args = acceptsArgument ? (argsOrOptions as JsonValue) : null
                  const mutateOptions = acceptsArgument
                    ? optionsForArgument
                    : (argsOrOptions as MutateOptions | undefined)
                  const scoped = mutateOptions?.authData ?? getScopedAuthData()
                  const claims = authToClaims(scoped)
                  return executor.execute(`${modelName}|${mutatorName}`, args, claims)
                }
              },
            }
          )
        },
      })

      return {
        mutate,
        transaction,
        query<Result>(
          authData: AuthData | null,
          work: (q: QueryBuilder) => Query<any, Schema, Result>
        ) {
          return runWithQueryContext({ authData }, () =>
            executor.query(authToClaims(authData), (tx) =>
              tx.run(work(getZQL()) as never)
            )
          ) as Promise<HumanReadable<Result>>
        },
      }
    },
  }

  return bindings
}

function resolveServerQuery({
  authData,
  name,
  args,
  queries,
  permissions,
  validateQuery,
}: {
  authData: AuthData | null
  name: string
  args: unknown
  queries: AnyQueryRegistry
  permissions: ReturnType<typeof createPermissions>
  validateQuery?: ValidateQueryFn
}) {
  if (name.startsWith('permission.')) {
    const table = name.slice('permission.'.length)
    const objOrId = (args as { objOrId?: unknown } | null)?.objOrId
    const permission = getMutationsPermissions(table)
    if (!permission)
      throw new Error(`[permission] no permission defined for table: ${table}`)
    setEvaluatingPermission(true)
    try {
      const query = (getZQL() as any)[table]
        .where((eb: any) =>
          permissions.buildPermissionQuery(authData, eb, permission, objOrId, table)
        )
        .one()
      // an unmodified zero server interprets this as a zero-row query.
      Object.assign(asQueryInternals(query).ast, {
        alias: '__orez_permission_result',
        limit: 0,
      })
      return query
    } finally {
      setEvaluatingPermission(false)
    }
  }

  validateQuery?.({ authData, queryName: name, params: args })
  return (mustGetQuery as any)(queries, name).fn({ args, ctx: authData })
}

// claims.userID is the sync ledger identity and is always present — logged-out
// clients still sync, as 'anon'. app auth is a separate, nullable payload:
// deriving AuthData from userID would hand every anonymous push a truthy
// authData and walk straight through `ensure(authData)` guards.
const AUTH_CLAIM = 'authData'

function authDataToClaims(
  authData: AuthData | null | undefined,
  anonymousUserID = 'anon'
): NormalizedClaims {
  const userID = typeof authData?.id === 'string' ? authData.id : anonymousUserID
  const claims: Record<string, JsonValue> = { userID }
  if (authData) claims[AUTH_CLAIM] = authData as unknown as JsonValue
  return claims as NormalizedClaims
}

function defaultMapClaims(claims: NormalizedClaims): AuthData | null {
  const authData = (claims as unknown as Record<string, unknown>)[AUTH_CLAIM]
  if (!authData || typeof authData !== 'object') return null
  return authData as AuthData
}

function authToClaims(authData: AuthData | null | undefined): NormalizedClaims {
  return authDataToClaims(authData, 'server')
}

// compatible executors recognize an application error by shape, never by
// instanceof: name, message, and json-safe details cross package boundaries.
class MutationApplicationError extends Error {
  readonly details: JsonValue

  constructor(details: JsonValue, message?: string) {
    super(message ?? (typeof details === 'string' ? details : 'mutation rejected'))
    this.name = 'MutationApplicationError'
    this.details = details
  }
}

function mutationApplicationError(error: unknown): MutationApplicationError {
  const message = error instanceof Error ? error.message : String(error)
  return new MutationApplicationError(message, message)
}
