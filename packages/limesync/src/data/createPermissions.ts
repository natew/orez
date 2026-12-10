import { ensure } from './helpers/ensure.js'
import { prettyFormatZeroQuery } from './helpers/prettyFormatZeroQuery.js'
import { getZQL } from './state.js'
import { getWhereTableName } from './where.js'

import type {
  Condition,
  ExpressionBuilder,
  Query,
  Schema as ZeroSchema,
} from '../zero/zero.js'
import type {
  AdminRoleMode,
  AuthData,
  Can,
  TableName,
  Transaction,
  Where,
} from './types.js'

export class PermissionError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'PermissionError'
  }
}

export function createPermissions<Schema extends ZeroSchema>({
  environment,
  schema,
  adminRoleMode = 'all',
}: {
  environment: 'client' | 'server'
  schema: Schema
  adminRoleMode?: AdminRoleMode
}) {
  type PermissionsWhere<Table extends TableName = TableName> = Where<Table>

  function buildPermissionQuery(
    authData: AuthData | null,
    eb: ExpressionBuilder<any, any>,
    permissionWhere: PermissionsWhere,
    objOrId: unknown,
    tableName: TableName
  ) {
    const key = recordKeyCondition(eb, tableName, objOrId)
    if (
      authData?.role === 'admin' &&
      (adminRoleMode === 'all' || adminRoleMode === 'queries')
    ) {
      return key
    }

    const permission = evaluatePermission(eb, authData, permissionWhere, tableName)
    if (permission === true) return key
    if (permission === false) return eb.cmpLit(true, '=', false)
    return eb.and(key, permission)
  }

  function recordKeyCondition(
    eb: ExpressionBuilder<any, any>,
    tableName: TableName,
    objOrId: unknown
  ) {
    const primaryKeys = schema.tables[tableName].primaryKey
    const predicates: Condition[] = []
    for (const key of primaryKeys) {
      const value =
        typeof objOrId === 'string' && primaryKeys.length === 1
          ? objOrId
          : objOrId && typeof objOrId === 'object' && Object.hasOwn(objOrId, key)
            ? (objOrId as Record<string, unknown>)[key]
            : undefined
      if (
        typeof value !== 'string' &&
        typeof value !== 'boolean' &&
        !(typeof value === 'number' && Number.isFinite(value))
      ) {
        return eb.cmpLit(true, '=', false)
      }
      predicates.push(eb.cmp(key as any, value))
    }
    return eb.and(...predicates)
  }

  function evaluatePermission(
    eb: ExpressionBuilder<any, any>,
    authData: AuthData | null,
    permissionWhere: PermissionsWhere,
    tableName: TableName
  ) {
    let permissionReturn: Condition | boolean
    try {
      permissionReturn = permissionWhere(eb, authData)
    } catch (err) {
      // treat throws as deny — ensure() is the idiomatic "deny if falsy" pattern
      // use .name check instead of instanceof — resilient to duplicate module instances from bundlers
      if (
        process.env.NODE_ENV === 'development' &&
        (err as any)?.name !== 'EnsureError'
      ) {
        console.warn(`[permission] ${tableName} threw:`, err)
      }
      return false
    }

    if (permissionReturn == null) {
      throw new Error(`No permission defined for ${tableName}`)
    }

    return permissionReturn
  }

  // bound to the transaction that will call it, never read from ambient state.
  // an ambient lookup checks permissions against whichever mutator happens to be
  // in flight, and only a real AsyncLocalStorage makes that the calling one — a
  // browser-hosted server has none.
  const bindCan =
    (tx: Transaction, authData: AuthData | null): Can =>
    async (where, obj) => {
      // on client we always allow! we only check on server (like zero does)
      if (environment !== 'server') return
      const tableName = getWhereTableName(where)
      if (!tableName) {
        throw new Error(`Must use where('table') style where to pass to can()`)
      }
      await ensurePermission(tx, authData, tableName, where, obj)
    }

  async function ensurePermission(
    tx: Transaction,
    authData: AuthData | null,
    tableName: TableName,
    where: Where,
    obj: any // TODO until i can get a working PickPrimaryKeys<'message'>
  ): Promise<void> {
    // check admin bypass for mutations
    const adminBypassMutations = adminRoleMode === 'all' || adminRoleMode === 'mutations'
    if (adminBypassMutations && authData?.role === 'admin') {
      return
    }

    const zqlBuilder = getZQL() as any
    const queryBase = zqlBuilder[tableName] as Query<any, any>
    let query: Query<any, any, any> | null = null

    try {
      query = queryBase
        .where((eb) => {
          const permission = evaluatePermission(eb, authData, where, tableName)
          return typeof permission === 'boolean'
            ? eb.cmpLit(true, '=', permission)
            : eb.and(permission, recordKeyCondition(eb, tableName, obj))
        })
        .one()

      ensure(await tx.run(query))
    } catch (err) {
      const errorTitle = `${tableName} with auth id: ${authData?.id}`

      if ((err as any)?.name === 'EnsureError') {
        let msg = `[permission] 🚫 Not Allowed: ${errorTitle}`
        if (process.env.NODE_ENV === 'development' && query) {
          msg += `\n ${prettyFormatZeroQuery(query)}`
        }
        throw new PermissionError(msg)
      }

      throw new Error(`Error running permission ${errorTitle}\n${err}`)
    }
  }

  return {
    bindCan,
    buildPermissionQuery,
  }
}
