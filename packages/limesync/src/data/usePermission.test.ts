import { describe, expect, test } from 'vitest'

import { createSchema, string, table } from '../zero/zero.js'
import {
  getAllMutationsPermissions,
  getMutationsPermissions,
  setMutationsPermissions,
} from './modelRegistry.js'
import { registerQuery, getQueryName } from './queryRegistry.js'
import { createSyncQueries } from './server.js'

describe('usePermission _uid query identity', () => {
  // the core bug: zero-cache deduplicates custom queries by name+args.
  // without _uid in the args, permission queries for different users share
  // the same identity and zero-cache returns stale results from a previous
  // auth context (often anonymous/null).
  //
  // the fix adds _uid (auth user ID) to the query args in usePermission so
  // each user gets a unique query identity. the _uid is ignored by both the
  // client-side and server-side permission evaluation (they only read objOrId).

  test('server checks the requested key even when the rule allows unconditionally', () => {
    const record = table('record')
      .columns({ id: string(), secret: string() })
      .primaryKey('id')
    const schema = createSchema({ tables: [record], relationships: [] })
    setMutationsPermissions('record', () => true)
    const queries = createSyncQueries({ schema }) as any
    const resolve = (args: unknown, ctx?: unknown) =>
      queries.permission.record.fn({ args, ctx }).ast
    const requestedKey = {
      type: 'simple',
      op: '=',
      left: { type: 'column', name: 'id' },
      right: { type: 'literal', value: 'requested' },
    }

    expect(resolve({ objOrId: 'requested', _uid: 'ignored' })).toMatchObject({
      alias: '__orez_permission_result',
      limit: 0,
      where: requestedKey,
    })
    expect(
      resolve(
        { objOrId: { id: 'requested' } },
        {
          userID: 'admin',
          authData: { id: 'admin', role: 'admin' },
        }
      ).where
    ).toEqual(requestedKey)
    expect(resolve({ objOrId: {} }).where).toEqual({
      type: 'simple',
      op: '=',
      left: { type: 'literal', value: true },
      right: { type: 'literal', value: false },
    })
  })

  test('different _uid values produce different serialized args', () => {
    // zero-cache uses JSON-serialized args as part of the query identity
    // different _uid values must produce different serialized forms
    const args1 = JSON.stringify({ objOrId: 'server-1', _uid: 'user-A' })
    const args2 = JSON.stringify({ objOrId: 'server-1', _uid: 'user-B' })
    const args3 = JSON.stringify({ objOrId: 'server-1', _uid: 'anon' })

    expect(args1).not.toBe(args2)
    expect(args1).not.toBe(args3)
    expect(args2).not.toBe(args3)
  })

  test('same _uid produces stable query identity', () => {
    // ensure the same user gets the same query identity (no re-fetching)
    const args1 = JSON.stringify({ objOrId: 'server-1', _uid: 'user-A' })
    const args2 = JSON.stringify({ objOrId: 'server-1', _uid: 'user-A' })

    expect(args1).toBe(args2)
  })

  test('permission registration works for query lookup', () => {
    // verify that permission where functions register correctly
    const mockWhere = (eb: any, auth: any) => eb.cmp('ownerId', auth?.id || '')
    setMutationsPermissions('testEntity', mockWhere as any)

    const perm = getMutationsPermissions('testEntity')
    expect(perm).toBeDefined()
    expect(perm).toBe(mockWhere)
    expect(getAllMutationsPermissions().get('testEntity')).toBe(mockWhere)
  })

  test('query name registration preserves permission namespace', () => {
    const fn = () => {}
    registerQuery(fn, 'permission.testEntity')

    expect(getQueryName(fn)).toBe('permission.testEntity')
  })

  test('query lookup survives hot-reloaded function identity', () => {
    const original = function activeProjects() {}
    const hotReloaded = function activeProjects() {}

    registerQuery(original, 'project.activeProjects')

    expect(getQueryName(hotReloaded)).toBe('project.activeProjects')
  })

  test('query lookup does not guess when names are ambiguous', () => {
    const first = function byId() {}
    const second = function byId() {}
    const hotReloaded = function byId() {}

    registerQuery(first, 'project.byId')
    registerQuery(second, 'user.byId')

    expect(getQueryName(hotReloaded)).toBeUndefined()
  })
})
