import {
  httpConnectionFor,
  type SyncConnection,
} from 'orez-sync-executor/zero/http-transport'
import { afterEach, describe, expect, test, vi } from 'vitest'

import { asQueryInternals } from '../zero/bindings.js'
import { Zero, defineMutator, defineMutators } from '../zero/zero.js'
import { createEncryptedColumnCodec } from './encrypted-column-codec.js'
import { zeroHttpFixtureMutators, zeroHttpFixtureSchema } from './fixture-schema.js'
import {
  createZeroClientTransport,
  ensureHttpPullTransport,
  fetchWithHeaderDeadline,
  installHttpPullTransport,
  readResponseTextWithDeadline,
} from './transport.js'

import type {
  EncryptedColumnManifest,
  EncryptedRowBatch,
  HttpPullLifecycleEvent,
  PayloadCodec,
  PullResponse,
  PushRequest,
} from './transport.js'

const ORIGIN = 'https://orez-http.local'
const transportEncryptionKey = new Uint8Array(32).fill(17)
const transportEncryptionManifest = {
  version: 1,
  networkID: 'transport-network',
  schemaID: 'transport-schema',
  rowMutations: {
    'cloud.applyBatch': {
      argumentIndex: 0,
      format: 'orez-row-batch-v1',
    },
  },
  tables: {
    project: {
      serverName: 'project_record',
      primaryKey: ['id'],
      primaryKeyServerNames: { id: 'project_id' },
      columns: { name: { serverName: 'project_name' } },
    },
  },
} as const satisfies EncryptedColumnManifest
const encryptionFixtureMutators = defineMutators({
  cloud: {
    applyBatch: defineMutator<EncryptedRowBatch, typeof zeroHttpFixtureSchema>(
      async () => {}
    ),
  },
})

type RequestRecord = {
  url: string
  path: string
  headers: Record<string, string>
  body: any
}

// every orez server acks the desired queries a pull carried, in that same
// response; fake servers in these tests honor the same contract.
function ackQueries(body: any) {
  const queries = body?.queries
  if (!queries) return undefined
  return {
    version: queries.version,
    patch: queries.patch.map((op: any) =>
      op.op === 'put' ? { op: 'put', hash: op.hash } : op
    ),
  }
}

const zeros: Zero<any, any>[] = []
const transports: Array<{ uninstall(): void }> = []
const connections: SyncConnection[] = []
let storageID = 0
let restoreNativeWebSocket: (() => void) | undefined

afterEach(async () => {
  while (zeros.length) await zeros.pop()?.close()
  while (connections.length) connections.pop()?.close()
  while (transports.length) transports.pop()?.uninstall()
  restoreNativeWebSocket?.()
  restoreNativeWebSocket = undefined
  vi.useRealTimers()
})

describe('Orez HTTP transport', () => {
  test('materializes and rechecks permission results without receiving rows', async () => {
    let allowed = true
    let permissionHash: string
    let version: number
    const transport = install(
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const { body } = recordRequest(input, init)
        const put = body.queries?.patch.find((op: any) => op.name === 'permission.user')
        if (put) {
          permissionHash = put.hash
          version = body.queries.version
        }
        if (!permissionHash) return jsonResponse({ cookie: null, unchanged: true })
        return jsonResponse({
          cookie: allowed ? 1 : 2,
          rowsPatch: [],
          lastMutationIDChanges: {},
          gotQueries: { version, patch: [{ op: 'put', hash: permissionHash }] },
          permissionResults: { [permissionHash]: allowed },
        })
      })
    )
    const zero = createZero()
    const permission = asQueryInternals(zero.query.user.one()).nameAndArgs(
      'permission.user',
      [{ objOrId: 'u1', _result: 'boolean' }]
    )
    const view = zero.materialize(permission)
    expect(await waitForComplete(view)).toBe(true)
    allowed = false
    await transport.pull()
    await eventually(() => expect(view.data).toBe(false))
    view.destroy()
  })

  test('reports a query that becomes corrupt after it was complete', async () => {
    let corrupt = false
    let hash = ''
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      const puts = (request.body.queries?.patch ?? []).filter(
        (op: any) => op.op === 'put'
      )
      if (puts[0]) hash = puts[0].hash
      return jsonResponse({
        cookie: corrupt ? 2 : 1,
        lastMutationIDChanges: {},
        rowsPatch: corrupt
          ? []
          : [
              { op: 'clear' },
              {
                op: 'put',
                tableName: 'user_record',
                value: { user_id: 'u1', display_name: 'healthy' },
              },
            ],
        ...(request.body.queries
          ? {
              gotQueries: {
                version: request.body.queries.version,
                patch: puts.map((op: any) => ({ op: 'put', hash: op.hash })),
              },
            }
          : {}),
        queryErrors: corrupt ? [{ hash, message: 'invalid stored value' }] : [],
      })
    })
    const transport = install(fetch)
    const zero = createZero()
    const view = zero.query.user.materialize()
    expect(await waitForComplete<any[]>(view)).toEqual([{ id: 'u1', name: 'healthy' }])
    const error = new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('timed out waiting for query error')),
        5_000
      )
      const unsubscribe = transport.subscribeLifecycle((event) => {
        if (event.queryErrors?.length) {
          clearTimeout(timer)
          unsubscribe()
          resolve(event.queryErrors[0])
        }
      })
    })
    corrupt = true
    await transport.pull()
    expect(await error).toMatchObject({ message: 'invalid stored value' })
    view.destroy()
  })

  test('delivers an isolated query error to stock Zero while another query completes', async () => {
    let repaired = false
    let failedHash: string | undefined
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      expect(request.body.queryErrorMode).toBe('per-query-v1')
      const patch = request.body.queries?.patch ?? []
      const bad = patch.filter(
        (op: any) => op.op === 'put' && op.ast?.table === 'user_record'
      )
      const good = patch.filter(
        (op: any) => op.op === 'put' && op.ast?.table !== 'user_record'
      )
      if (bad[0]) failedHash = bad[0].hash
      if (repaired) {
        return jsonResponse({
          cookie: 2,
          lastMutationIDChanges: {},
          rowsPatch: [
            {
              op: 'put',
              tableName: 'user_record',
              value: { user_id: 'u1', display_name: 'repaired' },
            },
          ],
          gotQueries: {
            version: request.body.queries?.version ?? 1,
            patch: [{ op: 'put', hash: failedHash }],
          },
          queryErrors: [],
        })
      }
      return jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch:
          request.body.cookie === null
            ? [
                { op: 'clear' },
                {
                  op: 'put',
                  tableName: 'project_record',
                  value: { project_id: 'p1', owner_id: 'u1', project_name: 'healthy' },
                },
              ]
            : [],
        ...(request.body.queries
          ? {
              gotQueries: {
                version: request.body.queries.version,
                patch: good.map((op: any) => ({ op: 'put', hash: op.hash })),
              },
            }
          : {}),
        queryErrors: bad.map((op: any) => ({
          hash: op.hash,
          message: 'invalid stored value',
        })),
      })
    })
    const transport = install(fetch)
    const zero = createZero()
    const healthy = zero.query.project.materialize()
    const affected = zero.query.user.materialize()
    const error = new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('timed out waiting for query error')),
        5_000
      )
      affected.addListener((_data, type, details) => {
        if (type !== 'error') return
        clearTimeout(timer)
        resolve(details)
      })
    })
    const [rows, details] = await Promise.all([waitForComplete<any[]>(healthy), error])
    expect(rows).toEqual([{ id: 'p1', ownerId: 'u1', name: 'healthy' }])
    expect(details).toMatchObject({ message: 'invalid stored value' })
    expect(zero.connection.state.current.name).toBe('connected')
    repaired = true
    await transport.pull()
    const recovered = zero.query.user.materialize()
    expect(await waitForComplete<any[]>(recovered)).toEqual([
      { id: 'u1', name: 'repaired' },
    ])
    healthy.destroy()
    affected.destroy()
    recovered.destroy()
  })

  test('connect + complete maps physical rows into a stock Zero materialized query', async () => {
    const requests: RequestRecord[] = []
    let cookie = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      expect(request.path).toBe('/pull')
      expect(request.headers.authorization).toBe('Bearer token-u1')
      // sync engines emit physical downstream names; Zero maps them back to
      // the logical fixture schema while ingesting the poke.
      return jsonResponse({
        cookie: ++cookie,
        lastMutationIDChanges: {},
        gotQueries: ackQueries(request.body),
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'user_record',
            value: { user_id: 'u1', display_name: 'ada' },
          },
          {
            op: 'put',
            tableName: 'project_record',
            value: { project_id: 'p1', owner_id: 'u1', project_name: 'control' },
          },
          {
            op: 'put',
            tableName: 'project_member',
            value: { member_id: 'm1', project_id: 'p1', user_id: 'u1' },
          },
        ],
      })
    })
    const transport = install(fetch)
    const zero = createZero()

    const view = zero.query.project.related('members').materialize()
    const data = await waitForComplete(view)
    view.destroy()

    expect(transport.connections).toBe(1)
    expect(data).toEqual([
      {
        id: 'p1',
        ownerId: 'u1',
        name: 'control',
        members: [{ id: 'm1', projectId: 'p1', userId: 'u1' }],
      },
    ])
    expect(requests[0].body.cookie).toBeNull()
    expect(requests[0].body.clientID).toEqual(expect.any(String))
    expect(requests[0].body.clientGroupID).toEqual(expect.any(String))
  })

  test('forwards expired Zero clients through pull and confirms their deletion', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      return jsonResponse({
        cookie: request.body.cookie,
        unchanged: true,
        ...(request.body.deletedClientIDs
          ? { deletedClientIDs: request.body.deletedClientIDs }
          : {}),
      })
    })
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages({
      deletedClientIDs: ['retired-from-init'],
    })

    await eventually(() =>
      expect(requests[0]?.body.deletedClientIDs).toEqual(['retired-from-init'])
    )
    await eventually(() =>
      expect(messages).toContainEqual([
        'deleteClients',
        { clientIDs: ['retired-from-init'] },
      ])
    )

    socket.send(['deleteClients', { clientIDs: ['retired-from-live-frame'] }])
    await eventually(() =>
      expect(requests.at(-1)?.body.deletedClientIDs).toEqual(['retired-from-live-frame'])
    )
    await eventually(() =>
      expect(messages).toContainEqual([
        'deleteClients',
        { clientIDs: ['retired-from-live-frame'] },
      ])
    )
  })

  test('decrypts a stock Zero pull whose primary key has a physical name', async () => {
    const payloadCodec = createTransportEncryptionCodec()
    const encoded = await payloadCodec.encodePush({
      mutations: [
        {
          type: 'custom',
          name: 'cloud.applyBatch',
          clientID: 'transport-client',
          id: 1,
          args: [
            {
              sourceID: 'transport-source',
              fromSeq: 1,
              throughSeq: 1,
              rows: [
                {
                  seq: 1,
                  op: 'put',
                  table: 'project',
                  value: { id: 'p1', ownerId: 'u1', name: 'decrypted project' },
                },
              ],
            },
          ],
        },
      ],
    })
    const batch = encoded.mutations[0].args?.[0] as {
      rows: Array<{ value: { name: string } }>
    }
    const encryptedName = batch.rows[0].value.name
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      return jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        gotQueries: ackQueries(request.body),
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'user_record',
            value: { user_id: 'u1', display_name: 'ada' },
          },
          {
            op: 'put',
            tableName: 'project_record',
            value: {
              project_id: 'p1',
              owner_id: 'u1',
              project_name: encryptedName,
            },
          },
        ],
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec,
    })
    transports.push(transport)
    const zero = createZero()

    const view = zero.query.project.materialize()
    const data = await waitForComplete(view)
    view.destroy()

    expect(data).toEqual([{ id: 'p1', ownerId: 'u1', name: 'decrypted project' }])
  })

  test('stock Zero encrypts a plaintext row mutation and decrypts the applied row into a query', async () => {
    const plaintext = 'stock Zero plaintext round trip'
    let storedCiphertext: string | undefined
    let returnedStoredRow = false
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path.endsWith('/pull')) {
        if (storedCiphertext && !returnedStoredRow) {
          returnedStoredRow = true
          return jsonResponse({
            cookie: 1,
            lastMutationIDChanges: {},
            rowsPatch: [
              { op: 'clear' },
              {
                op: 'put',
                tableName: 'project_record',
                value: {
                  project_id: 'p-stock',
                  owner_id: 'u1',
                  project_name: storedCiphertext,
                },
              },
            ],
          })
        }
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }

      expect(request.path).toBe('/push')
      const mutation = request.body.mutations[0]
      expect(mutation.name).toBe('cloud.applyBatch')
      const appliedBatch = mutation.args[0]
      const appliedValue = appliedBatch.rows[0].value
      expect(appliedValue.id).toBe('p-stock')
      expect(appliedValue.ownerId).toBe('u1')
      expect(appliedValue.name).toMatch(/^orez-e1\.4\./)
      storedCiphertext = appliedValue.name
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec: createTransportEncryptionCodec(),
    })
    transports.push(transport)
    const zero = createEncryptedZero()
    const view = zero.query.project.materialize()
    await eventually(() =>
      expect(
        fetch.mock.calls.some((call) => recordRequest(call[0], call[1]).path === '/pull')
      ).toBe(true)
    )

    const mutation = zero.mutate(
      encryptionFixtureMutators.cloud.applyBatch({
        sourceID: 'stock-source',
        fromSeq: 1,
        throughSeq: 1,
        rows: [
          {
            seq: 1,
            op: 'put',
            table: 'project',
            value: { id: 'p-stock', ownerId: 'u1', name: plaintext },
          },
        ],
      })
    )
    await mutation.client
    await mutation.server
    await eventually(() =>
      expect(view.data).toEqual([
        expect.objectContaining({ id: 'p-stock', ownerId: 'u1', name: plaintext }),
      ])
    )

    expect(storedCiphertext).toMatch(/^orez-e1\.4\./)
    expect(returnedStoredRow).toBe(true)
    view.destroy()
  })

  test('rejects plaintext injected into an encrypted pull before any poke', async () => {
    const fetch = vi.fn(async () =>
      jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [
          {
            op: 'put',
            tableName: 'project_record',
            value: {
              project_id: 'p1',
              owner_id: 'u1',
              project_name: 'edge plaintext injection',
            },
          },
        ],
      })
    )
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec: createTransportEncryptionCodec(),
    })
    transports.push(transport)
    const { messages } = openRawSocketWithMessages()

    await eventually(() => expect(fetch).toHaveBeenCalledTimes(1))
    await eventually(() => expect(transport.connections).toBe(0))
    expect(messages.some((message) => message[0].startsWith('poke'))).toBe(false)
  })

  test('got queries survive a snapshot-reset poke after the ack', async () => {
    // hold the FIRST /pull response until the client has sent its desired
    // queries, so the got ack rides the first poke. every response is a full
    // snapshot reset (leading op:'clear'), so the immediate follow-up pull
    // emits a second clear-bearing poke AFTER the ack. a rows clear resets the
    // client's entire replicache space including got-query marks — without the
    // transport re-asserting its acked got set, the query regresses to
    // 'unknown' forever and this times out (the load-dependent flake this
    // pins deterministically).
    let cookie = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (cookie === 0) await sleep(150)
      return jsonResponse({
        cookie: ++cookie,
        lastMutationIDChanges: {},
        gotQueries: ackQueries(request.body),
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'user_record',
            value: { user_id: 'u1', display_name: 'ada' },
          },
          {
            op: 'put',
            tableName: 'project_record',
            value: { project_id: 'p1', owner_id: 'u1', project_name: 'control' },
          },
        ],
      })
    })
    install(fetch)
    const zero = createZero()

    const view = zero.query.project.materialize()
    const data = await waitForComplete(view)
    await eventually(() => expect(fetch.mock.calls.length).toBeGreaterThanOrEqual(2))
    view.destroy()

    expect(data).toEqual([{ id: 'p1', ownerId: 'u1', name: 'control' }])
  })

  test('push frames POST to /push, resolve server promises, and schedule a follow-up pull', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)

      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }

      expect(request.path).toBe('/push')
      const mutation = request.body.mutations[0]
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    install(fetch)
    const zero = createZero()

    await eventually(() =>
      expect(requests.filter((request) => request.path === '/pull').length).toBe(1)
    )
    const pullsBeforePush = requests.filter((request) => request.path === '/pull').length

    const mutation = zero.mutate.project.create({
      id: 'p1',
      ownerId: 'u1',
      name: 'created',
    })
    await mutation.client
    await mutation.server

    const push = requests.find((request) => request.path === '/push')
    expect(push?.headers.authorization).toBe('Bearer token-u1')
    expect(push?.body).toMatchObject({
      clientGroupID: expect.any(String),
      pushVersion: 1,
      requestID: expect.any(String),
      mutations: [
        {
          type: 'custom',
          name: 'project|create',
          id: 1,
          clientID: expect.any(String),
          args: [{ id: 'p1', ownerId: 'u1', name: 'created' }],
        },
      ],
    })
    await eventually(() =>
      expect(requests.filter((request) => request.path === '/pull').length).toBe(
        pullsBeforePush + 1
      )
    )
  })

  test('a wake storm coalesces into a leading pull plus one trailing pull', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const fetch = unchangedPullFetch()
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      wake: true,
    })
    transports.push(transport)
    openRawSocketWithMessages()

    await eventually(() => expect(fetch).toHaveBeenCalledTimes(1))
    await eventually(() => expect(wakeSockets).toHaveLength(1))

    // let the connect pull finish, then open the socket, which schedules a
    // spaced catch-up pull. a wake landing inside that window still pulls at
    // once: another client's rows never wait out this client's own spacing
    await sleep(20)
    wakeSockets[0].onopen?.()
    const woke = performance.now()
    for (let i = 0; i < 5; i++) wakeSockets[0].onmessage?.()
    await eventually(() => expect(fetch).toHaveBeenCalledTimes(2))
    expect(performance.now() - woke).toBeLessThan(150)

    // the four wakes that landed during that pull coalesce into ONE trailing
    // pull after the spacing window — never one per wake
    await eventually(() => expect(fetch).toHaveBeenCalledTimes(3))
    await sleep(400)
    expect(fetch).toHaveBeenCalledTimes(3)
  })

  test('a wake socket opening catches up after the initial pull', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const requests: RequestRecord[] = []
    let serverCookie = 1
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      return jsonResponse({
        cookie: serverCookie,
        lastMutationIDChanges: {},
        rowsPatch: [],
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      wake: true,
    })
    transports.push(transport)
    openRawSocketWithMessages()

    await eventually(() => expect(requests).toHaveLength(1))
    await eventually(() => expect(wakeSockets).toHaveLength(1))
    expect(requests[0].body.cookie).toBeNull()

    // the commit lands after the initial pull's snapshot but before the wake
    // subscription is accepted, so no historical wake frame can announce it.
    serverCookie = 2
    wakeSockets[0].onopen?.()

    await eventually(() => expect(requests).toHaveLength(2))
    expect(requests[1].body.cookie).toBe(1)
  })

  test('wake keepalives do not pull and stop when the socket closes', async () => {
    vi.useFakeTimers()
    const wakeSockets = useFakeNativeWebSocket()
    const fetch = unchangedPullFetch()
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch, wake: true })
    transports.push(transport)
    openRawSocketWithMessages()

    await vi.advanceTimersByTimeAsync(1)
    expect(wakeSockets).toHaveLength(1)
    wakeSockets[0].onopen?.()
    await vi.advanceTimersByTimeAsync(500)
    const pulls = fetch.mock.calls.length
    expect(pulls).toBe(2)
    wakeSockets[0].onmessage?.({ data: 'pong' })
    await vi.advanceTimersByTimeAsync(60_000)
    expect(wakeSockets[0].sent).toEqual(['ping'])
    expect(fetch).toHaveBeenCalledTimes(pulls)

    wakeSockets[0].onclose?.()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(wakeSockets[0].sent).toEqual(['ping'])
  })

  test('a data-changed pull that lands during an in-flight pull runs again after it', async () => {
    // hosts that know the server advanced call transport.pull() as their
    // data-changed nudge (pullHttpPullTransports, and sootsim's render worker
    // reaching the registry directly). the in-flight pull was issued before
    // that write committed, so joining it and stopping there loses the row
    // until the 5-minute safety interval.
    const releaseFirstPull = defer<void>()
    let pulls = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      expect(request.path).toBe('/pull')
      pulls++
      if (pulls === 1) await releaseFirstPull.promise
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch })
    transports.push(transport)
    openRawSocketWithMessages()

    await eventually(() => expect(pulls).toBe(1))
    const nudge = transport.pull()
    releaseFirstPull.resolve()
    await nudge

    await eventually(() => expect(pulls).toBe(2))
    await sleep(400)
    expect(pulls).toBe(2)
  })

  test('a push burst schedules one ack pull after the drain, not one per batch', async () => {
    const firstPushStarted = defer<void>()
    const releaseFirstPush = defer<void>()
    const pushRequests: number[][] = []
    let pulls = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        pulls++
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const mutationIDs = request.body.mutations.map((mutation: any) => mutation.id)
      pushRequests.push(mutationIDs)
      if (mutationIDs[0] === 1) {
        firstPushStarted.resolve()
        await releaseFirstPush.promise
      }
      return jsonResponse({
        pushResponse: {
          mutations: request.body.mutations.map((mutation: any) => ({
            id: { clientID: mutation.clientID, id: mutation.id },
            result: {},
          })),
        },
      })
    })
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )
    await eventually(() => expect(pulls).toBe(1))

    socket.send(['push', pushBody(1)])
    await firstPushStarted.promise
    socket.send(['push', pushBody(2)])
    socket.send(['push', pushBody(3)])
    releaseFirstPush.resolve()
    await eventually(() => expect(pushRequests).toEqual([[1], [2, 3]]))

    // both batches drained in one pass — their lastMutationIDChanges arrive
    // via a single ack pull, so the rebase replays an emptied queue once
    await eventually(() => expect(pulls).toBe(2))
    await sleep(400)
    expect(pulls).toBe(2)
  })

  test('pullOrigin and pushOrigin route sync through the authoritative application server', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      if (request.path.endsWith('/pull')) {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const mutation = request.body.mutations[0]
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      pullOrigin: 'https://app.local/api/zero',
      pushOrigin: 'https://app.local/api/zero',
      fetch,
    })
    transports.push(transport)
    const zero = createZero()

    await eventually(() =>
      expect(requests.some((request) => request.path.endsWith('/pull'))).toBe(true)
    )
    const mutation = zero.mutate.project.create({
      id: 'p1',
      ownerId: 'u1',
      name: 'created',
    })
    await mutation.client
    await mutation.server

    const push = requests.find((request) => request.path.endsWith('/push'))
    // push always carries the schema-shard routing params (native hosts route
    // by them; other servers ignore unknown query params)
    expect(push?.url).toBe('https://app.local/api/zero/push?schema=zero_0&appID=zero')
    expect(requests.find((request) => request.path.endsWith('/pull'))?.url).toBe(
      'https://app.local/api/zero/pull'
    )
  })

  test('updateAuth frame updates bearer headers for later requests', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      expect(request.path).toBe('/pull')
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = install(fetch)
    const { socket } = openRawSocketWithMessages({ authToken: 'token-old' })

    await eventually(() => expect(requests.length).toBe(1))
    expect(requests[0].headers.authorization).toBe('Bearer token-old')

    socket.send(['updateAuth', { auth: 'token-new' }])
    await transport.pull()

    expect(requests.at(-1)?.headers.authorization).toBe('Bearer token-new')
  })

  test('push frames are serialized and queued bursts are batched per socket', async () => {
    const firstPushStarted = defer<void>()
    const releaseFirstPush = defer<void>()
    const pushRequests: number[][] = []
    const lifecycle: HttpPullLifecycleEvent[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }

      expect(request.path).toBe('/push')
      const mutationIDs = request.body.mutations.map((mutation: any) => mutation.id)
      pushRequests.push(mutationIDs)
      if (mutationIDs[0] === 1) {
        firstPushStarted.resolve()
        await releaseFirstPush.promise
      }
      return jsonResponse({
        pushResponse: {
          mutations: request.body.mutations.map((mutation: any) => ({
            id: { clientID: mutation.clientID, id: mutation.id },
            result: {},
          })),
        },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )
    socket.send(['push', pushBody(1)])
    await firstPushStarted.promise
    socket.send(['push', pushBody(2)])
    socket.send(['push', pushBody(3)])
    socket.send(['push', pushBody(4)])
    await sleep(25)

    expect(pushRequests).toEqual([[1]])
    releaseFirstPush.resolve()
    await eventually(() => expect(pushRequests).toEqual([[1], [2, 3, 4]]))
    await eventually(() =>
      expect(messages.filter((message) => message[0] === 'pushResponse')).toHaveLength(2)
    )
    expect(
      messages
        .filter((message) => message[0] === 'pushResponse')
        .flatMap((message) => message[1].mutations.map((mutation: any) => mutation.id.id))
    ).toEqual([1, 2, 3, 4])
    expect(
      lifecycle
        .filter((event) => event.type === 'push')
        .map(({ pushFrameCount, mutationCount }) => ({
          pushFrameCount,
          mutationCount,
        }))
    ).toEqual([
      { pushFrameCount: 1, mutationCount: 1 },
      { pushFrameCount: 3, mutationCount: 3 },
    ])
  })

  test('mutations issued together leave in one push', async () => {
    const pushes: string[][] = []
    install(
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const request = recordRequest(input, init)
        if (request.path === '/pull') {
          return jsonResponse({ cookie: request.body.cookie, unchanged: true })
        }
        pushes.push(request.body.mutations.map((mutation: any) => mutation.args[0].id))
        return jsonResponse({
          pushResponse: {
            mutations: request.body.mutations.map((mutation: any) => ({
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            })),
          },
        })
      })
    )
    const zero = createZero()
    await eventually(() => expect(zero.connection.state.current.name).toBe('connected'))
    await Promise.all(
      ['first', 'second', 'third'].map(
        (id) => zero.mutate.project.create({ id, ownerId: 'u1', name: id }).server
      )
    )
    expect(pushes).toEqual([['first', 'second', 'third']])
  })

  test('a failure lifecycle event carries the HTTP status of a rejected pull', async () => {
    const lifecycle: HttpPullLifecycleEvent[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      recordRequest(input, init)
      return new Response(JSON.stringify({ error: 'forbidden' }), {
        status: 403,
        headers: { 'content-type': 'application/json' },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)
    openRawSocketWithMessages()

    // a consumer routing project access denial to its own surface needs the
    // status. the formatted reason string is not a contract it can branch on.
    await eventually(() => {
      const failure = lifecycle.find((event) => event.type === 'failure')
      expect(failure?.httpStatus).toBe(403)
    })
  })

  test('wide queued push frames are split by encoded byte size', async () => {
    const firstPushStarted = defer<void>()
    const releaseFirstPush = defer<void>()
    const pushRequests: number[][] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const ids = request.body.mutations.map((mutation: any) => mutation.id)
      pushRequests.push(ids)
      if (ids[0] === 1) {
        firstPushStarted.resolve()
        await releaseFirstPush.promise
      }
      return jsonResponse({
        pushResponse: {
          mutations: request.body.mutations.map((mutation: any) => ({
            id: { clientID: mutation.clientID, id: mutation.id },
            result: {},
          })),
        },
      })
    })
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )
    socket.send(['push', pushBody(1)])
    await firstPushStarted.promise
    const wide = 'x'.repeat(450 * 1024)
    socket.send(['push', pushBody(2, wide)])
    socket.send(['push', pushBody(3, wide)])
    releaseFirstPush.resolve()
    await eventually(() => expect(pushRequests).toEqual([[1], [2], [3]]), 5_000)
  })

  test('a batch the codec grows past the request ceiling is split in order', async () => {
    const firstPushStarted = defer<void>()
    const releaseFirstPush = defer<void>()
    const pushRequests: number[][] = []
    // stands in for encrypted columns, which grow each mutation after batching.
    const payloadCodec: PayloadCodec = {
      id: 'test-growing-codec',
      async encodePush(body) {
        return {
          ...body,
          mutations: body.mutations.map((mutation) => ({
            ...mutation,
            args: [...mutation.args, 'x'.repeat(300 * 1024)],
          })),
        } as PushRequest
      },
      async decodePull(response) {
        return response
      },
    }
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const ids = request.body.mutations.map((mutation: any) => mutation.id)
      pushRequests.push(ids)
      if (ids[0] === 1) {
        firstPushStarted.resolve()
        await releaseFirstPush.promise
      }
      return jsonResponse({
        pushResponse: {
          mutations: request.body.mutations.map((mutation: any) => ({
            id: { clientID: mutation.clientID, id: mutation.id },
            result: {},
          })),
        },
      })
    })
    const transport = installHttpPullTransport({ origin: ORIGIN, fetch, payloadCodec })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )
    socket.send(['push', pushBody(1)])
    await firstPushStarted.promise
    const wide = 'x'.repeat(300 * 1024)
    socket.send(['push', pushBody(2, wide)])
    socket.send(['push', pushBody(3, wide)])
    releaseFirstPush.resolve()
    await eventually(() => expect(pushRequests).toEqual([[1], [2], [3]]), 5_000)
    expect(transport.connections).toBe(1)
  })

  test('encodes each push attempt inside the existing FIFO push chain', async () => {
    const firstEncodeStarted = defer<void>()
    const releaseFirstEncode = defer<void>()
    const encodedIDs: number[] = []
    const postedIDs: number[] = []
    const payloadCodec: PayloadCodec = {
      id: 'test-push-codec',
      async encodePush(body) {
        const id = body.mutations[0].id
        encodedIDs.push(id)
        if (id === 1) {
          firstEncodeStarted.resolve()
          await releaseFirstEncode.promise
        }
        return {
          ...body,
          mutations: body.mutations.map((mutation) => ({
            ...mutation,
            args: [{ encodedByCodec: true, original: mutation.args?.[0] ?? null }],
          })),
        } as PushRequest
      },
      async decodePull(response) {
        return response
      },
    }
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const mutation = request.body.mutations[0]
      postedIDs.push(mutation.id)
      expect(mutation.args[0].encodedByCodec).toBe(true)
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec,
    })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )

    socket.send(['push', pushBody(1)])
    await firstEncodeStarted.promise
    socket.send(['push', pushBody(2)])
    await sleep(25)

    expect(encodedIDs).toEqual([1])
    expect(postedIDs).toEqual([])
    releaseFirstEncode.resolve()
    await eventually(() => expect(encodedIDs).toEqual([1, 2]))
    await eventually(() => expect(postedIDs).toEqual([1, 2]))
  })

  test('does not POST a push when its payload codec fails closed', async () => {
    const paths: string[] = []
    const payloadCodec: PayloadCodec = {
      id: 'test-fail-closed-codec',
      async encodePush() {
        throw new Error('no current encryption key is available')
      },
      async decodePull(response) {
        return response
      },
    }
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      paths.push(request.path)
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec,
    })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )

    socket.send(['push', pushBody(1)])

    await eventually(() => expect(transport.connections).toBe(0))
    expect(paths).toEqual(['/pull'])
  })

  test('does not POST a push when its payload codec exceeds the request byte ceiling', async () => {
    const paths: string[] = []
    const payloadCodec: PayloadCodec = {
      id: 'test-oversized-codec',
      async encodePush(body) {
        return { ...body, padding: 'x'.repeat(1_100_000) } as PushRequest
      },
      async decodePull(response) {
        return response
      },
    }
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      paths.push(request.path)
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec,
    })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )

    socket.send(['push', pushBody(1)])

    await eventually(() => expect(transport.connections).toBe(0))
    expect(paths).toEqual(['/pull'])
  })

  test('recovery pull waits for the preceding push to commit', async () => {
    let finishPush!: () => void
    const pushGate = new Promise<void>((resolve) => {
      finishPush = resolve
    })
    const paths: string[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/push') {
        paths.push('push started')
        await pushGate
        paths.push('push committed')
        return jsonResponse({ mutations: [] })
      }
      if (request.body.clientGroupID === 'old-group') paths.push('recovery pull')
      return jsonResponse({ cookie: 1, lastMutationIDChanges: {}, rowsPatch: [] })
    })
    install(fetch)
    const { messages, socket } = openRawSocketWithMessages()
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'connected')).toBe(true)
    )

    socket.send(['push', { ...pushBody(1), clientGroupID: 'old-group' }])
    await eventually(() => expect(paths).toEqual(['push started']))
    socket.send([
      'pull',
      { clientGroupID: 'old-group', cookie: null, requestID: 'recovery' },
    ])
    await Promise.resolve()
    finishPush()
    await eventually(() =>
      expect(paths).toEqual(['push started', 'push committed', 'recovery pull'])
    )
    await eventually(() =>
      expect(
        messages.some(
          (message) => message[0] === 'pull' && message[1].requestID === 'recovery'
        )
      ).toBe(true)
    )
  })

  test('decodes initial, direct, wake, and recovery pulls at the fetch boundary', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const decodePull = vi.fn(async (response: PullResponse) => {
      if (response.unchanged) return response
      return {
        ...response,
        rowsPatch: response.rowsPatch.map((patch) => {
          if (
            !patch ||
            typeof patch !== 'object' ||
            Array.isArray(patch) ||
            patch.op !== 'put' ||
            !patch.value ||
            typeof patch.value !== 'object' ||
            Array.isArray(patch.value)
          ) {
            return patch
          }
          return {
            ...patch,
            value: {
              ...patch.value,
              project_name: `plain-${patch.value.project_name}`,
            },
          }
        }),
      } as PullResponse
    })
    const payloadCodec: PayloadCodec = {
      id: 'test-pull-codec',
      async encodePush(body) {
        return body
      },
      decodePull,
    }
    let cookie = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      expect(request.path).toBe('/pull')
      cookie++
      return jsonResponse({
        cookie,
        lastMutationIDChanges: {},
        rowsPatch: [
          {
            op: 'put',
            tableName: 'project_record',
            value: {
              project_id: `p${cookie}`,
              owner_id: 'u1',
              project_name: `cipher-${cookie}`,
            },
          },
        ],
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      wake: true,
      payloadCodec,
    })
    transports.push(transport)
    const { messages, socket } = openRawSocketWithMessages()

    await eventually(() => expect(decodePull).toHaveBeenCalledTimes(1))
    await eventually(() => expect(wakeSockets).toHaveLength(1))
    await transport.pull()
    expect(decodePull).toHaveBeenCalledTimes(2)

    wakeSockets[0].onmessage?.()
    await eventually(() => expect(decodePull).toHaveBeenCalledTimes(3))

    socket.send([
      'pull',
      {
        clientGroupID: 'cg1',
        cookie: null,
        requestID: 'mutation-recovery',
      },
    ])
    await eventually(() => expect(decodePull).toHaveBeenCalledTimes(4))
    await eventually(() =>
      expect(
        messages.some(
          (message) =>
            message[0] === 'pull' && message[1].requestID === 'mutation-recovery'
        )
      ).toBe(true)
    )

    const emittedNames = messages
      .filter((message) => message[0] === 'pokePart')
      .flatMap((message) => message[1].rowsPatch ?? [])
      .filter((patch) => patch.op === 'put')
      .map((patch) => patch.value.project_name)
    expect(emittedNames).toEqual(['plain-cipher-1', 'plain-cipher-2', 'plain-cipher-3'])
  })

  test('a pull codec authentication failure emits no poke', async () => {
    const payloadCodec: PayloadCodec = {
      id: 'test-auth-failure-codec',
      async encodePush(body) {
        return body
      },
      async decodePull() {
        throw new Error('orez-e1 authentication failed')
      },
    }
    const fetch = vi.fn(async () =>
      jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [{ op: 'put', tableName: 'project_record', value: {} }],
      })
    )
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      payloadCodec,
    })
    transports.push(transport)
    const { messages } = openRawSocketWithMessages()

    await eventually(() => expect(fetch).toHaveBeenCalledTimes(1))
    await eventually(() => expect(transport.connections).toBe(0))
    expect(messages.some((message) => message[0].startsWith('poke'))).toBe(false)
  })

  test('cookie discipline skips unchanged pokes, chains changed pokes, and coalesces concurrent pulls', async () => {
    const requests: RequestRecord[] = []
    const responses: Array<any | Promise<any>> = [
      {
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [{ op: 'clear' }],
      },
      { cookie: 1, unchanged: true },
      {
        cookie: 2,
        lastMutationIDChanges: {},
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'project_record',
            value: { project_id: 'p2', owner_id: 'u1', project_name: 'second' },
          },
        ],
      },
      {
        cookie: 3,
        lastMutationIDChanges: {},
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'project_record',
            value: { project_id: 'p3', owner_id: 'u1', project_name: 'third' },
          },
        ],
      },
    ]
    const deferred = defer<any>()
    responses.push(deferred.promise)

    let inFlight = 0
    let maxInFlight = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      inFlight++
      maxInFlight = Math.max(maxInFlight, inFlight)
      try {
        const request = recordRequest(input, init)
        requests.push(request)
        const response = responses.shift()
        if (!response) throw new Error('missing canned response')
        return jsonResponse(await response)
      } finally {
        inFlight--
      }
    })
    const transport = install(fetch)
    const messages = openRawSocket()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    expect(requests[0].body.cookie).toBeNull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBeNull()
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000001')
    messages.length = 0

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])
    expect(requests[1].body.cookie).toBe(1)

    await transport.pull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000001')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000002')
    expect(requests[2].body.cookie).toBe(1)
    messages.length = 0

    await transport.pull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000002')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000003')
    expect(requests[3].body.cookie).toBe(2)
    messages.length = 0

    const concurrentA = transport.pull()
    const concurrentB = transport.pull()
    await eventually(() => expect(requests.length).toBe(5))
    deferred.resolve({
      cookie: 4,
      lastMutationIDChanges: {},
      rowsPatch: [{ op: 'clear' }],
    })
    await Promise.all([concurrentA, concurrentB])

    expect(requests.length).toBe(5)
    expect(maxInFlight).toBe(1)
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000003')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000004')
  })

  test('empty cursor advances after hydration emit no Zero poke but advance the pull cursor', async () => {
    const requests: RequestRecord[] = []
    const responses: Array<any> = [
      {
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [{ op: 'clear' }],
      },
      { cookie: 2, lastMutationIDChanges: {}, rowsPatch: [] },
      { cookie: 3, lastMutationIDChanges: {}, rowsPatch: [] },
      {
        cookie: 4,
        lastMutationIDChanges: {},
        rowsPatch: [
          {
            op: 'put',
            tableName: 'project_record',
            value: { project_id: 'p2', owner_id: 'u1', project_name: 'second' },
          },
        ],
      },
    ]
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      const response = responses.shift()
      if (!response) throw new Error('missing canned response')
      return jsonResponse(response)
    })
    const transport = install(fetch)
    const messages = openRawSocket()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000001')
    messages.length = 0

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])
    expect(requests[1].body.cookie).toBe(1)

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])
    expect(requests[2].body.cookie).toBe(2)

    await transport.pull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000001')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000004')
    expect(requests[3].body.cookie).toBe(3)
  })

  test('repeated mutation IDs and got marks without rows emit no poke', async () => {
    const requests: RequestRecord[] = []
    const responses: Array<any> = [
      {
        cookie: 1,
        lastMutationIDChanges: { c1: 1 },
        rowsPatch: [{ op: 'clear' }],
        gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
      },
      {
        cookie: 2,
        lastMutationIDChanges: { c1: 1 },
        rowsPatch: [],
        gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
      },
      { cookie: 3, lastMutationIDChanges: { c1: 2 }, rowsPatch: [] },
      {
        cookie: 4,
        lastMutationIDChanges: { c1: 2 },
        rowsPatch: [],
        gotQueries: { version: 2, patch: [{ op: 'put', hash: 'h2' }] },
      },
      {
        cookie: 5,
        lastMutationIDChanges: { c1: 2 },
        rowsPatch: [],
        gotQueries: { version: 2, patch: [{ op: 'put', hash: 'h2' }] },
      },
    ]
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      const response = responses.shift()
      if (!response) throw new Error('missing canned response')
      return jsonResponse(response)
    })
    const transport = install(fetch)
    const messages = openRawSocket()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000001')
    messages.length = 0

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])
    expect(requests[1].body.cookie).toBe(1)

    await transport.pull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000001')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000003')
    messages.length = 0

    await transport.pull()
    expect(findMessage(messages, 'pokeStart')[1].baseCookie).toBe('00000000000000000003')
    expect(findMessage(messages, 'pokeEnd')[1].cookie).toBe('00000000000000000004')
    messages.length = 0

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])
    expect(requests[4].body.cookie).toBe(4)
  })

  test('a got clear followed by puts still pokes even when the puts repeat', async () => {
    const requests: RequestRecord[] = []
    const responses: Array<any> = [
      {
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [{ op: 'clear' }],
        gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
      },
      {
        cookie: 2,
        lastMutationIDChanges: {},
        rowsPatch: [],
        gotQueries: { version: 2, patch: [{ op: 'clear' }, { op: 'put', hash: 'h1' }] },
      },
    ]
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      const response = responses.shift()
      if (!response) throw new Error('missing canned response')
      return jsonResponse(response)
    })
    const transport = install(fetch)
    const messages = openRawSocket()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    messages.length = 0

    await transport.pull()
    expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    const poke = messages.find(
      (message) => message[0] === 'pokePart' && Array.isArray(message[1].gotQueriesPatch)
    )
    expect(poke?.[1].gotQueriesPatch).toContainEqual({ op: 'clear' })
    expect(poke?.[1].gotQueriesPatch).toContainEqual({ op: 'put', hash: 'h1' })
  })

  test('unchanged pulls repeat got marks without a poke until a new mark arrives', async () => {
    const requests: RequestRecord[] = []
    let pulls = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      pulls++
      if (pulls === 1) {
        return jsonResponse({
          cookie: 1,
          lastMutationIDChanges: {},
          rowsPatch: [{ op: 'clear' }],
          gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
        })
      }
      if (pulls === 2) {
        return jsonResponse({
          cookie: 1,
          unchanged: true,
          gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
        })
      }
      return jsonResponse({
        cookie: 1,
        unchanged: true,
        gotQueries: { version: 2, patch: [{ op: 'put', hash: 'h2' }] },
      })
    })
    const transport = install(fetch)
    const messages = openRawSocket()

    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    messages.length = 0

    await transport.pull()
    expect(messages.filter((message) => message[0].startsWith('poke'))).toEqual([])

    await transport.pull()
    expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    const poke = messages.find(
      (message) => message[0] === 'pokePart' && Array.isArray(message[1].gotQueriesPatch)
    )
    expect(poke?.[1].gotQueriesPatch).toEqual([{ op: 'put', hash: 'h2' }])
  })

  test('unchanged pull flushes late query registration to complete', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      expect(request.path).toBe('/pull')

      if (request.body.cookie === null) {
        return jsonResponse({
          cookie: 1,
          lastMutationIDChanges: {},
          gotQueries: ackQueries(request.body),
          rowsPatch: [
            { op: 'clear' },
            {
              op: 'put',
              tableName: 'user_record',
              value: { user_id: 'u1', display_name: 'ada' },
            },
            {
              op: 'put',
              tableName: 'project_record',
              value: { project_id: 'p1', owner_id: 'u1', project_name: 'first' },
            },
          ],
        })
      }

      return jsonResponse({
        cookie: request.body.cookie,
        unchanged: true,
        gotQueries: ackQueries(request.body),
      })
    })
    install(fetch)
    const zero = createZero()

    const projectView = zero.query.project.materialize()
    await waitForComplete(projectView)

    const userView = zero.query.user.materialize()
    const users = await waitForComplete<any[]>(userView)

    expect(users).toEqual([{ id: 'u1', name: 'ada' }])
    expect(requests.at(-1)?.body.cookie).toBe(1)
    projectView.destroy()
    userView.destroy()
  })

  test('ping is answered locally and the stock Zero connection survives idle ping', async () => {
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      expect(request.path).toBe('/pull')
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = install(fetch)
    const zero = createZero({ pingTimeoutMs: 10 })

    await eventually(() => expect(zero.connection.state.current.name).toBe('connected'))
    await sleep(40)

    expect(zero.connection.state.current.name).toBe('connected')
    expect(transport.connections).toBe(1)
  })

  test('401 pull failure parks a stock Zero client in needs-auth without reconnecting', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      expect(request.path).toBe('/pull')
      return jsonResponse({ error: 'unauthorized' }, { status: 401 })
    })
    const transport = install(fetch)
    const zero = createZero()
    const view = zero.query.project.materialize()
    const emissions: Array<{ data: any[]; resultType: string }> = []
    const cleanup = view.addListener((data: any, resultType) => {
      emissions.push({ data: JSON.parse(JSON.stringify(data)), resultType })
    })

    await eventually(() => expect(zero.connection.state.current.name).toBe('needs-auth'))
    await sleep(100)

    expect(requests).toHaveLength(1)
    expect(transport.connections).toBe(0)
    expect(zero.connection.state.current.name).toBe('needs-auth')
    expect(emissions.flatMap((emission) => emission.data)).toEqual([])
    expect(view.data).toEqual([])
    cleanup()
    view.destroy()
  })

  test('400 pull failure is terminal and does not reconnect a stock Zero client', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      expect(request.path).toBe('/pull')
      return jsonResponse(
        { error: 'query not registered: expense.expensesInRange' },
        { status: 400 }
      )
    })
    const transport = install(fetch)
    const zero = createZero()

    await eventually(() => expect(zero.connection.state.current.name).toBe('error'))
    await sleep(100)

    expect(requests).toHaveLength(1)
    expect(transport.connections).toBe(0)
    expect(zero.connection.state.current).toMatchObject({
      name: 'error',
      reason: expect.stringContaining('query not registered: expense.expensesInRange'),
    })
  })

  test('pull and push 500 reconnects keep socket opens on their current Zero attempt', async () => {
    const lifecycle: HttpPullLifecycleEvent[] = []
    const zeroLogs: Array<{ context: Record<string, unknown>; args: unknown[] }> = []
    let failPull = false
    let failPush = false
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        if (failPull) {
          failPull = false
          return jsonResponse({ error: 'injected pull outage' }, { status: 500 })
        }
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      if (failPush) {
        failPush = false
        return jsonResponse({ error: 'injected push outage' }, { status: 500 })
      }
      const mutation = request.body.mutations[0]
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)
    const zero = createZero({
      logSink: {
        log: (_level, context, ...args) => {
          zeroLogs.push({ context: context ?? {}, args })
        },
      },
    })

    await eventually(() => expect(zero.connection.state.current.name).toBe('connected'))
    failPull = true
    await transport.pull().catch(() => {})
    // a 500 is transient, so the reconnect waits out Zero's run-loop backoff
    // (5s) rather than retrying immediately — see the storm tests below.
    await eventually(
      () => expect(lifecycle.filter((event) => event.type === 'open')).toHaveLength(2),
      8_000
    )

    failPush = true
    const mutation = zero.mutate.project.create({
      id: 'p1',
      ownerId: 'u1',
      name: 'after reconnect',
    })
    await mutation.client
    await mutation.server.catch(() => {})
    await eventually(
      () => expect(lifecycle.filter((event) => event.type === 'open')).toHaveLength(3),
      8_000
    )
    await eventually(
      () => expect(zero.connection.state.current.name).toBe('connected'),
      8_000
    )

    const opens = lifecycle.filter((event) => event.type === 'open')
    expect(
      opens.map(({ generation, activeGeneration }) => [generation, activeGeneration])
    ).toEqual([
      [1, 1],
      [2, 2],
      [3, 3],
    ])
    expect(
      zeroLogs.some(({ args }) =>
        args.some((arg) => String(arg).includes('connect start time is undefined'))
      )
    ).toBe(false)
  }, 30_000)

  test('a pull 500 cannot let a timed-out socket construction open on the abandoned attempt', async () => {
    vi.useFakeTimers()
    const lifecycle: HttpPullLifecycleEvent[] = []
    let pullCount = 0
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      pullCount++
      if (pullCount === 1) {
        return jsonResponse({ error: 'injected pull outage' }, { status: 500 })
      }
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)
    const first = openRawSocketWithMessages({ wsid: 'before-pull-500' })
    await vi.advanceTimersByTimeAsync(1)
    expect(first.closed).toBe(true)

    let delayedOpened = false
    let delayedClosed = 0
    openRawSocketWithMessages({
      wsid: 'delayed-reconnect',
      attemptStartedAt: performance.now() - 10_001,
      onOpen: () => {
        delayedOpened = true
      },
      onClose: () => {
        delayedClosed++
      },
    })
    await vi.advanceTimersByTimeAsync(1)

    expect(delayedOpened).toBe(false)
    expect(delayedClosed).toBe(1)
    expect(lifecycle.filter((event) => event.type === 'open')).toHaveLength(1)
    const aborted = lifecycle.find((event) => event.type === 'aborted')
    expect(aborted).toMatchObject({
      pageID: transport.pageID,
      transportID: transport.transportID,
      zeroInstanceID: `${transport.pageID}:zero:c1`,
      clientID: 'c1',
      clientGroupID: 'cg1',
      connectionAttemptID: `${transport.pageID}:zero:c1:attempt:delayed-reconnect`,
      socketID: `${transport.transportID}:socket:2`,
      wsid: 'delayed-reconnect',
      generation: 2,
      activeGeneration: 2,
      code: 1000,
    })
    expect(aborted?.attemptAgeMs).toBeGreaterThanOrEqual(10_000)
    expect(
      lifecycle.filter(
        (event) =>
          event.generation === 2 &&
          (event.type === 'aborted' ||
            event.type === 'close' ||
            event.type === 'superseded')
      )
    ).toHaveLength(1)
  })

  test('a socket built on time still opens when a blocked event loop delays open()', async () => {
    vi.useFakeTimers()
    const lifecycle: HttpPullLifecycleEvent[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      return jsonResponse({ cookie: request.body.cookie, unchanged: true })
    })
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)

    // the socket is constructed well inside Zero's connect deadline, then the
    // runtime stalls past it before the setTimeout(0) that opens the socket
    // gets to run — a mobile launch materializing its first queries blocks the
    // only thread for seconds. reading the clock inside open() cannot tell that
    // apart from a slow connection, and aborting there left Zero holding a
    // socket it never abandoned and never replaced.
    const baseNow = performance.now.bind(performance)
    let stallMs = 0
    const nowSpy = vi
      .spyOn(performance, 'now')
      .mockImplementation(() => baseNow() + stallMs)
    let opened = false
    let closed = 0
    try {
      openRawSocketWithMessages({
        wsid: 'stalled-open',
        attemptStartedAt: performance.now() - 200,
        onOpen: () => {
          opened = true
        },
        onClose: () => {
          closed++
        },
      })
      stallMs = 11_000
      await vi.advanceTimersByTimeAsync(1)
    } finally {
      nowSpy.mockRestore()
    }

    expect(opened).toBe(true)
    expect(closed).toBe(0)
    expect(lifecycle.some((event) => event.type === 'aborted')).toBe(false)
    expect(lifecycle.filter((event) => event.type === 'open')).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(lifecycle.some((event) => event.type === 'pull')).toBe(true)
  })

  test('a replacement socket supersedes stale open and connected events for the same client', async () => {
    vi.useFakeTimers()
    const lifecycle: HttpPullLifecycleEvent[] = []
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch: vi.fn(async () => jsonResponse({ cookie: null, unchanged: true })),
      lifecycle: (event) => lifecycle.push(event),
    })
    transports.push(transport)

    let connectStart: number | undefined = Date.now()
    const errors: string[] = []
    const callbacks = {
      onOpen: () => {
        if (connectStart === undefined) {
          errors.push('Got open event but connect start time is undefined.')
        }
      },
      onMessage: (message: [string, unknown]) => {
        if (message[0] === 'connected') connectStart = undefined
      },
    }

    openRawSocketWithMessages({ wsid: 'stale', ...callbacks })
    openRawSocketWithMessages({ wsid: 'current', ...callbacks })
    await vi.advanceTimersByTimeAsync(1)

    expect(
      lifecycle
        .filter((event) => event.type === 'open')
        .map(({ generation, activeGeneration, wsid }) => [
          generation,
          activeGeneration,
          wsid,
        ])
    ).toEqual([[2, 2, 'current']])
    expect(lifecycle).toContainEqual(
      expect.objectContaining({
        type: 'superseded',
        generation: 1,
        activeGeneration: 2,
        wsid: 'stale',
      })
    )
    expect(
      lifecycle.filter(
        (event) =>
          event.generation === 1 &&
          (event.type === 'aborted' ||
            event.type === 'close' ||
            event.type === 'superseded')
      )
    ).toHaveLength(1)
    expect(errors).toEqual([])
  })

  test('authenticated wake appends a freshly minted token when the socket opens', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const getToken = vi.fn(async () => 'signed token&scope=one')
    const fetch = unchangedPullFetch()
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      wake: { getToken },
    })
    transports.push(transport)

    openRawSocketWithMessages()

    await eventually(() => expect(wakeSockets).toHaveLength(1))
    expect(getToken).toHaveBeenCalledTimes(1)
    expect(wakeSockets[0].url).toBe(
      'wss://orez-http.local/wake?clientID=c1&clientGroupID=cg1&wakeToken=signed%20token%26scope%3Done'
    )
  })

  test('authenticated wake gets a fresh token for every reconnect attempt', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const getToken = vi
      .fn<() => Promise<string>>()
      .mockResolvedValueOnce('wake-token-1')
      .mockResolvedValueOnce('wake-token-2')
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch: unchangedPullFetch(),
      wake: { getToken },
    })
    transports.push(transport)

    openRawSocketWithMessages()
    await eventually(() => expect(wakeSockets).toHaveLength(1))
    wakeSockets[0].onerror?.()

    await eventually(() => expect(wakeSockets).toHaveLength(2), 1_000)
    expect(getToken).toHaveBeenCalledTimes(2)
    expect(wakeSockets.map((socket) => socket.url)).toEqual([
      'wss://orez-http.local/wake?clientID=c1&clientGroupID=cg1&wakeToken=wake-token-1',
      'wss://orez-http.local/wake?clientID=c1&clientGroupID=cg1&wakeToken=wake-token-2',
    ])
  })

  test('a wake channel the server never accepts backs off instead of retrying forever', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch: unchangedPullFetch(),
      wake: true,
    })
    transports.push(transport)

    openRawSocketWithMessages()
    // every handshake is refused, the shape a misrouted /wake produces
    const seenAt: number[] = []
    for (let attempt = 1; attempt <= 4; attempt++) {
      await eventually(() => expect(wakeSockets).toHaveLength(attempt), 5_000)
      seenAt.push(Date.now())
      wakeSockets[attempt - 1].onerror?.()
    }

    const gaps = seenAt.slice(1).map((at, index) => at - seenAt[index])
    expect(gaps[1]).toBeGreaterThan(480)
    expect(gaps[2]).toBeGreaterThan(980)
  })

  test('wake token rejection leaves pulls healthy and retries the advisory channel', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const getToken = vi.fn(async () => {
      throw new Error('mint route unavailable')
    })
    const fetch = unchangedPullFetch()
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
      wake: { getToken },
    })
    transports.push(transport)

    openRawSocketWithMessages()
    await eventually(() => expect(fetch).toHaveBeenCalled())
    const pullsBeforeManualPull = fetch.mock.calls.length

    await expect(transport.pull()).resolves.toBeUndefined()
    expect(fetch.mock.calls.length).toBeGreaterThan(pullsBeforeManualPull)
    await eventually(() => expect(getToken).toHaveBeenCalledTimes(2), 1_000)
    expect(wakeSockets).toHaveLength(0)
    expect(transport.connections).toBe(1)
  })

  test('wake true carries the intercepted Zero auth in the socket protocol', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch: unchangedPullFetch(),
      wake: true,
    })
    transports.push(transport)

    openRawSocketWithMessages()

    await eventually(() => expect(wakeSockets).toHaveLength(1))
    expect(wakeSockets[0].url).toBe(
      'wss://orez-http.local/wake?clientID=c1&clientGroupID=cg1'
    )
    expect(wakeSockets[0].protocols).toBe('orez-auth.dG9rZW4tdTE')
  })

  test('keeps the native WebSocket constructor while the HTTP transport is installed', () => {
    const previous = globalThis.WebSocket
    class NativeWebSocket {
      static CONNECTING = 0
      static OPEN = 1
      static CLOSING = 2
      static CLOSED = 3
      constructor(
        readonly url: string | URL,
        readonly protocols?: string | string[]
      ) {}
    }
    globalThis.WebSocket = NativeWebSocket as unknown as typeof WebSocket

    const transport = installHttpPullTransport({ origin: ORIGIN, fetch: vi.fn() })
    transports.push(transport)
    restoreNativeWebSocket = () => {
      globalThis.WebSocket = previous
    }
    expect(globalThis.WebSocket).toBe(NativeWebSocket)
    const socket = new WebSocket('wss://elsewhere.local/socket', 'native')

    expect(socket).toBeInstanceOf(NativeWebSocket)
    expect((socket as unknown as NativeWebSocket).url).toBe(
      'wss://elsewhere.local/socket'
    )

    transport.uninstall()
    expect(globalThis.WebSocket).toBe(NativeWebSocket)
    globalThis.WebSocket = previous
  })

  test('ensureHttpPullTransport installs once per origin across module reloads', async () => {
    // unique origin: the ensure registry is module-global and page-lifetime
    const origin = 'http://127.0.0.1:65501'
    const fetch = vi.fn()
    const first = ensureHttpPullTransport({ origin, fetch })
    vi.resetModules()
    const reloaded = await import('./transport.js')
    const second = reloaded.ensureHttpPullTransport({ origin, fetch })
    expect(second).toBe(first)
    expect(() =>
      reloaded.ensureHttpPullTransport({ origin, fetch, pullIntervalMs: 999 })
    ).toThrow('already installed with different pullIntervalMs')
    first.uninstall()
  })

  test('default fetch survives a global wrapper and module reload without changing transport ownership', async () => {
    const origin = 'http://127.0.0.1:65505'
    const originalFetch = globalThis.fetch
    const first = createZeroClientTransport().install(origin)
    transports.push(first)
    try {
      globalThis.fetch = (input, init) => originalFetch(input, init)
      expect(globalThis.fetch).not.toBe(originalFetch)
      vi.resetModules()
      const reloaded = await import('./transport.js')
      expect(reloaded.createZeroClientTransport().install(origin)).toBe(first)
      expect(() =>
        reloaded.createZeroClientTransport({ fetch: globalThis.fetch }).install(origin)
      ).toThrow('already installed with different fetch')
    } finally {
      globalThis.fetch = originalFetch
    }
  })

  test('module reload refreshes custom wake minting without replacing the transport', async () => {
    const wakeSockets = useFakeNativeWebSocket()
    const fetch = unchangedPullFetch()
    const oldToken = vi.fn(async () => 'wake-before-refresh')
    const first = createZeroClientTransport({
      fetch,
      wake: { getToken: oldToken },
    }).install(ORIGIN)
    transports.push(first)
    const shim = globalThis.WebSocket
    openRawSocketWithMessages()
    await eventually(() => expect(wakeSockets).toHaveLength(1))
    expect(wakeSockets[0].url).toContain('wakeToken=wake-before-refresh')
    wakeSockets[0].onopen?.()

    vi.resetModules()
    const reloaded = await import('./transport.js')
    const provider = {
      token: 'wake-after-refresh',
      async getToken() {
        return this.token
      },
    }
    const newToken = vi.spyOn(provider, 'getToken')
    expect(
      reloaded.createZeroClientTransport({ fetch, wake: provider }).install(ORIGIN)
    ).toBe(first)
    expect(globalThis.WebSocket).toBe(shim)
    wakeSockets[0].onerror?.()
    await eventually(() => expect(wakeSockets).toHaveLength(2), 1_000)
    expect(wakeSockets[1].url).toContain('wakeToken=wake-after-refresh')
    expect(oldToken).toHaveBeenCalledTimes(1)
    expect(newToken).toHaveBeenCalledTimes(1)
    wakeSockets[1].onopen?.()
    expect(() =>
      reloaded.createZeroClientTransport({ fetch, wake: true }).install(ORIGIN)
    ).toThrow('different wake')
    expect(() =>
      reloaded.createZeroClientTransport({ fetch, wake: false }).install(ORIGIN)
    ).toThrow('different wake')
    const rejectedToken = vi.fn(async () => 'rejected-config-token')
    expect(() =>
      reloaded
        .createZeroClientTransport({
          fetch,
          wake: { getToken: rejectedToken },
          pullIntervalMs: 1,
        })
        .install(ORIGIN)
    ).toThrow('different pullIntervalMs')
    expect(globalThis.WebSocket).toBe(shim)
    wakeSockets[1].onerror?.()
    await eventually(() => expect(wakeSockets).toHaveLength(3), 1_000)
    expect(wakeSockets[2].url).toContain('wakeToken=wake-after-refresh')
    expect(newToken).toHaveBeenCalledTimes(2)
    expect(rejectedToken).not.toHaveBeenCalled()
  })

  test('createZeroClientTransport installs the shared transport for a Zero server', () => {
    const origin = 'http://127.0.0.1:65503'
    const fetch = vi.fn()
    const plugin = createZeroClientTransport({ fetch, pullIntervalMs: 1_000 })

    expect(plugin.type).toBe('orez-client')
    const first = plugin.install(origin)
    expect(plugin.install(origin)).toBe(first)
    first.uninstall()
  })

  test('createZeroClientTransport defaults to pull-only with a five-minute safety pull', async () => {
    vi.useFakeTimers()
    const origin = 'https://127.0.0.1:65504'
    const wakeSockets = useFakeNativeWebSocket()
    const fetch = unchangedPullFetch()
    const transport = createZeroClientTransport({ fetch }).install(origin)
    transports.push(transport)

    const { socket } = openRawSocketWithMessages({ origin })

    await vi.advanceTimersByTimeAsync(1)
    expect(fetch).toHaveBeenCalledTimes(1)
    expect(wakeSockets).toEqual([])

    socket.send(['updateAuth', { auth: 'token-u2' }])
    await vi.advanceTimersByTimeAsync(1)
    expect(wakeSockets).toEqual([])

    await vi.advanceTimersByTimeAsync(299_997)
    expect(fetch).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(fetch).toHaveBeenCalledTimes(2)
  })

  test('ensureHttpPullTransport rejects a conflicting codec for one origin', () => {
    const origin = 'http://127.0.0.1:65502'
    const fetch = vi.fn()
    const codec = (id: string): PayloadCodec => ({
      id,
      async encodePush(body) {
        return body
      },
      async decodePull(response) {
        return response
      },
    })
    const first = ensureHttpPullTransport({
      origin,
      fetch,
      payloadCodec: codec('codec-a'),
    })

    expect(
      ensureHttpPullTransport({
        origin,
        fetch,
        payloadCodec: codec('codec-a'),
      })
    ).toBe(first)
    expect(() =>
      ensureHttpPullTransport({
        origin,
        fetch,
        payloadCodec: codec('codec-b'),
      })
    ).toThrow('already installed with different payloadCodecID')
    first.uninstall()
  })

  test('push responses are filtered to this client — foreign (recovery) results are dropped', async () => {
    // a mutation-RECOVERY push carries a previous client's pending mutations
    // and the server echoes that old clientID in the response. zero-cache only
    // delivers a client its own results; forwarding the raw response trips
    // zero's "received mutation for the wrong client" assert and kills the
    // connection (reproduced against soot's ultimate e2e, 2026-06-12).
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      const mutation = request.body.mutations[0]
      return jsonResponse({
        pushResponse: {
          mutations: [
            {
              id: { clientID: 'previous-session-client', id: 7 },
              result: {
                error: 'alreadyProcessed',
                details: 'recovered mutation already applied',
              },
            },
            {
              id: { clientID: mutation.clientID, id: mutation.id },
              result: {},
            },
          ],
        },
      })
    })
    install(fetch)
    const zero = createZero()

    const mutation = zero.mutate.project.create({
      id: 'p-recovery',
      ownerId: 'u1',
      name: 'recovered',
    })
    // the client's own result must resolve; the foreign result must be
    // dropped instead of asserting the connection dead.
    await mutation.client
    await mutation.server
  })

  test('pull 409 (client cookie ahead of server) resets client state instead of reconnect-looping', async () => {
    // a 409 means the server's change-tracking watermark is BEHIND the
    // client's cookie — the server lost/reset its state (replica reset). the
    // transport must surface zero-cache's InvalidConnectionRequestBaseCookie
    // error so the stock client drops local state and calls
    // onClientStateNotFound, instead of failing the socket and retrying the
    // same future cookie forever.
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      expect(request.path).toBe('/pull')
      return jsonResponse(
        { error: 'future cookie 299 is ahead of server cookie 66' },
        { status: 409 }
      )
    })
    install(fetch)
    const onClientStateNotFound = vi.fn()
    createZero({ onClientStateNotFound })
    await eventually(() => expect(onClientStateNotFound).toHaveBeenCalled(), 5_000)
  })

  test('a rate-limited push waits out the server Retry-After instead of storming', async () => {
    // without a backoff frame this loop measured 605 push attempts per second:
    // a 429 closed the fake socket 1011, stock Zero swallows AbruptClose without
    // sleeping, and every reconnect re-pushed the same pending mutation — which
    // is what kept the client permanently rate limited.
    const pushes: number[] = []
    const pulls: number[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      if (request.path === '/pull') {
        pulls.push(Date.now())
        return jsonResponse({ cookie: request.body.cookie, unchanged: true })
      }
      pushes.push(Date.now())
      return jsonResponse(
        {
          kind: 'MutationRateLimited',
          message: 'rate limit exceeded',
          retryAfterMs: 8_000,
          rule: 'zero.light.minute',
        },
        { status: 429, headers: { 'retry-after': '8' } }
      )
    })
    install(fetch)
    const zero = createZero()
    void zero.mutate.project
      .create({ id: 'p-429', ownerId: 'u1', name: 'rate limited' })
      .server.catch(() => {})
    await eventually(() => expect(pushes.length).toBeGreaterThan(0), 5_000)
    await sleep(6_500)

    // 8s Retry-After beats Zero's 5s floor, so the retry is still pending.
    expect(pushes).toHaveLength(1)
    // the connection's opening pull, and none while it backs off
    expect(pulls).toHaveLength(1)
    // and a rate limit is transient: the client must still be trying, not
    // parked in the terminal error/needs-auth states.
    expect(['connecting', 'disconnected', 'connected']).toContain(
      zero.connection.state.current.name
    )
  }, 20_000)

  test('a failing pull backs off instead of reconnecting flat out', async () => {
    // same storm shape as the 429, measured at 374 pulls per second before the
    // backoff frame. a deployment whose /pull 500s must not be DDoSed by its
    // own clients.
    const pulls: number[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      recordRequest(input, init)
      pulls.push(Date.now())
      return jsonResponse({ error: 'injected outage' }, { status: 500 })
    })
    install(fetch)
    const zero = createZero()
    await eventually(() => expect(pulls.length).toBeGreaterThan(0), 5_000)
    await sleep(6_000)

    expect(pulls.length).toBeLessThanOrEqual(2)
    expect(['connecting', 'disconnected', 'connected']).toContain(
      zero.connection.state.current.name
    )
  }, 20_000)
})

describe('fetchWithHeaderDeadline', () => {
  // the transport suites above run real timers and a real Zero client, so the
  // 60s production deadline is exercised here directly with a short one.
  test('a response whose headers never arrive rejects at the deadline, named', async () => {
    const neverRespond = vi.fn(
      (_url: RequestInfo | URL, init?: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => reject(init.signal?.reason))
        })
    )
    await expect(
      fetchWithHeaderDeadline(
        neverRespond as unknown as typeof fetch,
        '/push',
        new URL('https://orez-http.local/push'),
        { method: 'POST' },
        50
      )
    ).rejects.toThrow('Orez HTTP /push response headers missed 50ms deadline')
  })

  test('headers in time clear the deadline; a body slower than it still streams', async () => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        setTimeout(() => {
          controller.enqueue(new TextEncoder().encode('{"ok":true}'))
          controller.close()
        }, 150)
      },
    })
    const slowBody = vi.fn(async () => new Response(body, { status: 200 }))
    const response = await fetchWithHeaderDeadline(
      slowBody as unknown as typeof fetch,
      '/pull',
      new URL('https://orez-http.local/pull'),
      { method: 'POST' },
      50
    )
    await expect(response.json()).resolves.toEqual({ ok: true })
  })

  test('a successful response body cannot stall forever', async () => {
    const response = new Response(new ReadableStream({ start() {} }))
    await expect(
      readResponseTextWithDeadline(response, '/pull', 20, 1024)
    ).rejects.toThrow('response body missed 20ms deadline')
  })

  test('reads through the platform text implementation when the body reader loses bytes', async () => {
    const text = vi.fn(async () => '{"ok":true}')
    const response = {
      headers: new Headers(),
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.close()
        },
      }),
      text,
    } as unknown as Response

    await expect(
      readResponseTextWithDeadline(response, '/pull', 100, 1024)
    ).resolves.toBe('{"ok":true}')
    expect(text).toHaveBeenCalledTimes(1)
  })

  test('a chunked successful response is bounded by bytes', async () => {
    const response = new Response(
      new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('1234'))
          controller.enqueue(new TextEncoder().encode('5678'))
          controller.close()
        },
      })
    )
    await expect(readResponseTextWithDeadline(response, '/pull', 100, 7)).rejects.toThrow(
      'response exceeded 7 bytes'
    )
  })
})

function install(fetch: typeof globalThis.fetch) {
  const transport = installHttpPullTransport({ origin: ORIGIN, fetch })
  transports.push(transport)
  return transport
}

function createTransportEncryptionCodec() {
  return createEncryptedColumnCodec({
    manifest: transportEncryptionManifest,
    keyring: {
      current: async () => ({ epoch: 4, key: transportEncryptionKey }),
      get: async (epoch) => (epoch === 4 ? transportEncryptionKey : undefined),
    },
  })
}

function createZero(
  options: {
    pingTimeoutMs?: number
    onClientStateNotFound?: () => void
    logSink?: {
      log(
        level: string,
        context: Record<string, unknown> | undefined,
        ...args: unknown[]
      ): void
    }
  } = {}
) {
  const zero = new Zero({
    server: ORIGIN,
    userID: 'u1',
    auth: 'token-u1',
    schema: zeroHttpFixtureSchema,
    kvStore: 'mem',
    storageKey: `orez-http-test-${++storageID}`,
    mutators: zeroHttpFixtureMutators,
    pingTimeoutMs: options.pingTimeoutMs,
    onClientStateNotFound: options.onClientStateNotFound,
    logLevel: options.logSink ? 'debug' : undefined,
    logSink: options.logSink,
  })
  zeros.push(zero)
  return zero
}

function createEncryptedZero() {
  const zero = new Zero({
    server: ORIGIN,
    userID: 'u1',
    auth: 'token-u1',
    schema: zeroHttpFixtureSchema,
    kvStore: 'mem',
    storageKey: `orez-http-encryption-test-${++storageID}`,
    mutators: encryptionFixtureMutators,
  })
  zeros.push(zero)
  return zero
}

function recordRequest(input: RequestInfo | URL, init?: RequestInit): RequestRecord {
  const url = new URL(String(input))
  const headers = Object.fromEntries(
    Object.entries((init?.headers ?? {}) as Record<string, string>).map(
      ([key, value]) => [key.toLowerCase(), value]
    )
  )
  return {
    url: url.toString(),
    path: url.pathname,
    headers,
    body: init?.body ? JSON.parse(String(init.body)) : undefined,
  }
}

function jsonResponse(body: unknown, init?: ResponseInit) {
  return new Response(JSON.stringify(body), {
    status: init?.status ?? 200,
    statusText: init?.statusText,
    headers: {
      'content-type': 'application/json',
      ...(init?.headers as Record<string, string> | undefined),
    },
  })
}

function unchangedPullFetch() {
  return vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const request = recordRequest(input, init)
    expect(request.path).toBe('/pull')
    return jsonResponse({ cookie: request.body.cookie, unchanged: true })
  })
}

function useFakeNativeWebSocket() {
  const previous = globalThis.WebSocket
  const sockets: Array<{
    url: string
    protocols: string | string[] | undefined
    onopen: (() => void) | null
    onmessage: ((event?: { data?: unknown }) => void) | null
    onclose: (() => void) | null
    onerror: (() => void) | null
    sent: string[]
  }> = []

  class FakeNativeWebSocket {
    static CONNECTING = 0
    static OPEN = 1
    static CLOSING = 2
    static CLOSED = 3

    readonly url: string
    onopen: (() => void) | null = null
    onmessage: ((event?: { data?: unknown }) => void) | null = null
    onclose: (() => void) | null = null
    onerror: (() => void) | null = null
    sent: string[] = []

    constructor(
      url: string | URL,
      readonly protocols?: string | string[]
    ) {
      this.url = String(url)
      sockets.push(this)
    }

    close() {
      this.onclose?.()
    }

    send(data: string) {
      this.sent.push(data)
    }
  }

  globalThis.WebSocket = FakeNativeWebSocket as unknown as typeof WebSocket
  restoreNativeWebSocket = () => {
    globalThis.WebSocket = previous
  }
  return sockets
}

async function waitForComplete<T>(view: {
  addListener(listener: (data: any, resultType: string) => void): () => void
}): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timeout = setTimeout(
      () => reject(new Error('timed out waiting for complete query')),
      5_000
    )
    let cleanup = () => {}
    cleanup = view.addListener((data, resultType) => {
      if (resultType !== 'complete') return
      clearTimeout(timeout)
      cleanup()
      resolve(JSON.parse(JSON.stringify(data)) as T)
    })
  })
}

async function eventually(assertion: () => void | Promise<void>, timeout = 1_000) {
  const started = Date.now()
  let lastError: unknown
  while (Date.now() - started < timeout) {
    try {
      await assertion()
      return
    } catch (error) {
      lastError = error
      await sleep(10)
    }
  }
  throw lastError
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function openRawSocket() {
  return openRawSocketWithMessages().messages
}

function openRawSocketWithMessages(opts?: {
  origin?: string
  authToken?: string
  deletedClientIDs?: string[]
  desiredQueriesPatch?: unknown[]
  wsid?: string
  attemptStartedAt?: number
  onOpen?: () => void
  onMessage?: (message: [string, unknown]) => void
  onClose?: () => void
}) {
  const messages: Array<[string, any]> = []
  const connect = httpConnectionFor(opts?.origin ?? ORIGIN)
  if (!connect) throw new Error('HTTP transport is not installed')
  const socket = connect({
    clientID: 'c1',
    clientGroupID: 'cg1',
    connectionID: opts?.wsid ?? 'ws-test',
    baseCookie: null,
    attemptStartedAt: opts?.attemptStartedAt,
    authToken: opts?.authToken ?? 'token-u1',
    init: {
      desiredQueriesPatch: (opts?.desiredQueriesPatch ?? []) as NonNullable<
        Parameters<typeof connect>[0]['init']
      >['desiredQueriesPatch'],
      deleted: opts?.deletedClientIDs ? { clientIDs: opts.deletedClientIDs } : undefined,
    },
  })
  connections.push(socket)
  let closed = false
  socket.listen({
    open: () => opts?.onOpen?.(),
    close: () => {
      closed = true
      opts?.onClose?.()
    },
    message: (data) => {
      const message = data as [string, unknown]
      messages.push(message)
      opts?.onMessage?.(message)
    },
  })
  return {
    messages,
    socket,
    get closed() {
      return closed
    },
  }
}

function pushBody(id: number, wide = '') {
  return {
    clientGroupID: 'cg1',
    pushVersion: 1,
    requestID: `push-${id}`,
    timestamp: Date.now(),
    mutations: [
      {
        type: 'custom',
        name: 'project|create',
        id,
        clientID: 'c1',
        args: [{ id: `p${id}`, ownerId: 'u1', name: `project ${id}${wide}` }],
      },
    ],
  }
}

function findMessage(messages: Array<[string, any]>, type: string) {
  const message = messages.find((item) => item[0] === type)
  expect(message).toBeDefined()
  return message as [string, any]
}

function defer<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

// installs the transport with a client-side query resolver, pushing it for
// afterEach cleanup.
function installWithQueries(
  fetch: typeof globalThis.fetch,
  queryTransform: (name: string, args: readonly unknown[]) => unknown
) {
  const transport = installHttpPullTransport({ origin: ORIGIN, fetch, queryTransform })
  transports.push(transport)
  return transport
}

describe('Orez HTTP desired-query sync', () => {
  test('keeps a query a finished one-shot read used desired for its ttl', async () => {
    const ops: any[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      ops.push(...(request.body.queries?.patch ?? []))
      return jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [
          { op: 'clear' },
          {
            op: 'put',
            tableName: 'user_record',
            value: { user_id: 'u1', display_name: 'reader' },
          },
        ],
        gotQueries: ackQueries(request.body),
      })
    })
    install(fetch)
    const zero = createZero()
    const read = async () =>
      expect(await zero.run(zero.query.user, { type: 'complete' })).toMatchObject([
        { id: 'u1', name: 'reader' },
      ])
    // a reader polling the same query must not drop and re-add it on the server
    for (let reads = 0; reads < 3; reads++) await read()
    // a ttl of none still leaves at once
    await zero.run(zero.query.project, { type: 'complete', ttl: 'none' })
    await eventually(() => expect(ops.at(-1)?.op).toBe('del'))
    const userHash = ops.find((op) => op.ast?.table === 'user_record')?.hash
    expect(ops.filter((op) => op.op === 'del').map((op) => op.hash === userHash)).toEqual(
      [false]
    )
  })

  test('ships desired queries with pull state (transformed AST) and emits server got-query ack', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      return jsonResponse({
        cookie: 1,
        lastMutationIDChanges: {},
        rowsPatch: [{ op: 'clear' }],
        gotQueries: { version: 1, patch: [{ op: 'put', hash: 'h1' }] },
      })
    })
    installWithQueries(fetch, (name, args) => ({ resolved: name, args }))

    const { messages, socket } = openRawSocketWithMessages({
      desiredQueriesPatch: [
        { op: 'put', hash: 'h1', name: 'byOwner', args: [{ ownerId: 'u1' }] },
      ],
    })

    await eventually(() => expect(requests.length).toBeGreaterThan(0))
    // the pull body ships its last acknowledged version and resolves name+args
    // to the AST with the client transform.
    expect(requests[0].body.queries).toEqual({
      version: 1,
      baseVersion: 0,
      patch: [
        {
          op: 'put',
          hash: 'h1',
          ast: { resolved: 'byOwner', args: [{ ownerId: 'u1' }] },
        },
      ],
    })
    // the server's got-query ack is emitted to the client (not synthesized)
    await eventually(() => {
      const poke = messages.find(
        (m) => m[0] === 'pokePart' && Array.isArray(m[1].gotQueriesPatch)
      )
      expect(poke?.[1].gotQueriesPatch).toEqual([{ op: 'put', hash: 'h1' }])
    })

    socket.send([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          { op: 'put', hash: 'h1', name: 'byOwner', args: [{ ownerId: 'u1' }] },
        ],
      },
    ])
    await eventually(() => expect(requests.length).toBeGreaterThan(1))
    expect(requests[1].body.queries.baseVersion).toBe(1)
  })

  test('keeps the unacknowledged query prefix when another change is queued', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      return jsonResponse({
        cookie: requests.length,
        lastMutationIDChanges: {},
        rowsPatch: [],
      })
    })
    installWithQueries(fetch, (name) => ({ resolved: name }))
    const { socket, messages } = openRawSocketWithMessages({
      desiredQueriesPatch: [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }],
    })
    await eventually(() => expect(requests.length).toBeGreaterThan(0))
    await eventually(() =>
      expect(messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )

    socket.send([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [{ op: 'put', hash: 'h2', name: 'byOwner', args: [] }],
      },
    ])
    await eventually(() => expect(requests.length).toBeGreaterThan(1))
    expect(requests[1].body.queries).toEqual({
      version: 2,
      baseVersion: 0,
      patch: [
        { op: 'put', hash: 'h1', ast: { resolved: 'byOwner' } },
        { op: 'put', hash: 'h2', ast: { resolved: 'byOwner' } },
      ],
    })
  })

  test('dropping a query the in-flight pull is hydrating supersedes that pull', async () => {
    // a reader flicking through sessions: each selection puts its window and
    // deletes the previous one. the pull already carrying a dropped window must
    // not hold the newest selection behind its response.
    const requests: RequestRecord[] = []
    const signals: AbortSignal[] = []
    const failures: unknown[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      signals.push(init!.signal!)
      const puts = (request.body.queries?.patch ?? []).map(
        (op: { op: string; hash: string }) => (op.op === 'put' ? op.hash : '')
      )
      if (requests.length === 2) {
        // the pull hydrating h2 hangs until it is aborted
        await new Promise((_resolve, reject) => {
          init!.signal!.addEventListener('abort', () =>
            reject(new DOMException('aborted', 'AbortError'))
          )
        })
      }
      return jsonResponse({
        cookie: requests.length,
        lastMutationIDChanges: {},
        rowsPatch: [],
        gotQueries: {
          version: request.body.queries?.version ?? 0,
          patch: puts.filter(Boolean).map((hash: string) => ({ op: 'put', hash })),
        },
      })
    })
    const transport = installWithQueries(fetch, (name) => ({ resolved: name }))
    transport.subscribeLifecycle((event) => {
      if (event.type === 'failure') failures.push(event)
    })
    const { socket, messages } = openRawSocketWithMessages({
      desiredQueriesPatch: [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }],
    })
    await eventually(() => expect(messages.some((m) => m[0] === 'pokeEnd')).toBe(true))

    socket.send([
      'changeDesiredQueries',
      { desiredQueriesPatch: [{ op: 'put', hash: 'h2', name: 'byOwner', args: [] }] },
    ])
    await eventually(() => expect(requests.length).toBe(2))
    const supersededAt = Date.now()
    socket.send([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          { op: 'del', hash: 'h2' },
          { op: 'put', hash: 'h3', name: 'byOwner', args: [] },
        ],
      },
    ])

    await eventually(() => expect(requests.length).toBe(3))
    // the replacement leaves at once instead of after the hung response and
    // the pull spacing, re-shipping the whole unacknowledged delta
    expect(Date.now() - supersededAt).toBeLessThan(200)
    expect(signals[1].aborted).toBe(true)
    expect(requests[2].body.cookie).toEqual(requests[1].body.cookie)
    expect(requests[2].body.queries.patch).toEqual([
      { op: 'put', hash: 'h2', ast: { resolved: 'byOwner' } },
      { op: 'del', hash: 'h2' },
      { op: 'put', hash: 'h3', ast: { resolved: 'byOwner' } },
    ])
    await eventually(() =>
      expect(
        messages.some(
          (m) =>
            m[0] === 'pokePart' &&
            (m[1].gotQueriesPatch ?? []).some((op: { hash: string }) => op.hash === 'h3')
        )
      ).toBe(true)
    )
    expect(failures).toEqual([])
    expect(() => socket.send(['ping', {}])).not.toThrow()
  })

  test('a query change that drops nothing in flight waits for the current pull', async () => {
    const requests: RequestRecord[] = []
    const signals: AbortSignal[] = []
    const releaseSecond = defer<void>()
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      signals.push(init!.signal!)
      const request = requests.at(-1)!
      if (requests.length === 2) await releaseSecond.promise
      return jsonResponse({
        cookie: requests.length,
        lastMutationIDChanges: {},
        rowsPatch: [],
        gotQueries: { version: request.body.queries?.version ?? 0, patch: [] },
      })
    })
    installWithQueries(fetch, (name) => ({ resolved: name }))
    const { socket, messages } = openRawSocketWithMessages({
      desiredQueriesPatch: [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }],
    })
    await eventually(() => expect(messages.some((m) => m[0] === 'pokeEnd')).toBe(true))
    socket.send([
      'changeDesiredQueries',
      { desiredQueriesPatch: [{ op: 'put', hash: 'h2', name: 'byOwner', args: [] }] },
    ])
    await eventually(() => expect(requests.length).toBe(2))
    // h1 was shipped by an earlier pull, so dropping it does not touch the one in flight
    socket.send([
      'changeDesiredQueries',
      { desiredQueriesPatch: [{ op: 'del', hash: 'h1' }] },
    ])
    await sleep(100)
    expect(signals[1].aborted).toBe(false)
    expect(requests.length).toBe(2)
    releaseSecond.resolve()
    await eventually(() => expect(requests.length).toBe(3))
  })

  test('a new query pulls at once instead of waiting out the pull spacing', async () => {
    const requests: RequestRecord[] = []
    const releaseThird = defer<void>()
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      const request = requests.at(-1)!
      if (requests.length === 3) await releaseThird.promise
      return jsonResponse({
        cookie: requests.length,
        lastMutationIDChanges: {},
        rowsPatch: [],
        gotQueries: { version: request.body.queries?.version ?? 0, patch: [] },
      })
    })
    installWithQueries(fetch, (name) => ({ resolved: name }))
    const { socket, messages } = openRawSocketWithMessages({
      desiredQueriesPatch: [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }],
    })
    await eventually(() => expect(messages.some((m) => m[0] === 'pokeEnd')).toBe(true))
    const put = (hash: string) =>
      socket.send([
        'changeDesiredQueries',
        { desiredQueriesPatch: [{ op: 'put', hash, name: 'byOwner', args: [] }] },
      ])
    // right after a pull ended: the spacing would hold this one for 250ms
    const openedAt = Date.now()
    put('h2')
    await eventually(() => expect(requests.length).toBe(2))
    expect(Date.now() - openedAt).toBeLessThan(100)
    // a third screen opens while a pull is in flight: it leaves the moment
    // that pull returns, not a spacing interval later
    await sleep(20)
    put('h3')
    await eventually(() => expect(requests.length).toBe(3))
    put('h4')
    await sleep(20)
    const releasedAt = Date.now()
    releaseThird.resolve()
    await eventually(() => expect(requests.length).toBe(4))
    expect(Date.now() - releasedAt).toBeLessThan(100)
    expect(requests[3].body.queries.patch).toEqual([
      { op: 'put', hash: 'h4', ast: { resolved: 'byOwner' } },
    ])
  })

  test('an ad-hoc put with an inline ast ships that ast unchanged', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      return jsonResponse({ cookie: 1, unchanged: true })
    })
    // a transform that would throw if called — an inline ast must bypass it
    installWithQueries(fetch, () => {
      throw new Error('transform should not run for an inline ast')
    })

    openRawSocketWithMessages({
      desiredQueriesPatch: [{ op: 'put', hash: 'h2', ast: { inline: true } }],
    })

    await eventually(() => expect(requests.length).toBeGreaterThan(0))
    expect(requests[0].body.queries.patch).toEqual([
      { op: 'put', hash: 'h2', ast: { inline: true } },
    ])
  })

  test('reconnect re-ships the desired set', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      // never ack the query version, so the desire stays un-acked
      return jsonResponse({ cookie: 1, unchanged: true })
    })
    installWithQueries(fetch, (name) => ({ resolved: name }))

    const desired = [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }]
    const first = openRawSocketWithMessages({ desiredQueriesPatch: desired })
    await eventually(() => expect(requests.length).toBeGreaterThan(0))
    first.socket.close()

    const before = requests.length
    openRawSocketWithMessages({ desiredQueriesPatch: desired })
    await eventually(() => expect(requests.length).toBeGreaterThan(before))
    // the reconnected socket re-ships the (still un-acked) desired query
    const replay = requests[requests.length - 1].body.queries
    expect(replay.patch).toEqual([
      { op: 'put', hash: 'h1', ast: { resolved: 'byOwner' } },
    ])
  })

  test('a reconnected socket keeps its query version ahead of the server ack', async () => {
    // the server keeps one monotonic ack per client and refuses a patch whose
    // base is newer than its version, as the sync host does.
    let serverAck = 0
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = recordRequest(input, init)
      requests.push(request)
      const queries = request.body.queries
      if (!queries) return jsonResponse({ cookie: 1, unchanged: true })
      if (queries.baseVersion > queries.version) {
        return jsonResponse(
          { error: 'queries.baseVersion cannot exceed queries.version' },
          { status: 400 }
        )
      }
      serverAck = Math.max(serverAck, queries.version)
      return jsonResponse({
        cookie: requests.length,
        lastMutationIDChanges: {},
        rowsPatch: [],
        gotQueries: { version: serverAck, patch: [] },
      })
    })
    installWithQueries(fetch, (name) => ({ resolved: name }))
    const change = (socket: SyncConnection, hash: string) =>
      socket.send([
        'changeDesiredQueries',
        { desiredQueriesPatch: [{ op: 'put', hash, name: 'byOwner', args: [] }] },
      ])
    const queryRequests = () => requests.filter((request) => request.body.queries)

    const desired = [{ op: 'put', hash: 'h1', name: 'byOwner', args: [] }]
    const first = openRawSocketWithMessages({ desiredQueriesPatch: desired })
    await eventually(() => expect(queryRequests()).toHaveLength(1))
    change(first.socket, 'h2')
    await eventually(() => expect(queryRequests()).toHaveLength(2))
    change(first.socket, 'h3')
    await eventually(() => expect(queryRequests()).toHaveLength(3))
    expect(serverAck).toBe(3)
    first.socket.close()

    const second = openRawSocketWithMessages({ desiredQueriesPatch: desired })
    await eventually(() => expect(queryRequests()).toHaveLength(4))
    await eventually(() =>
      expect(second.messages.some((message) => message[0] === 'pokeEnd')).toBe(true)
    )
    change(second.socket, 'h4')
    await eventually(() => expect(queryRequests()).toHaveLength(5))
    expect(queryRequests()[4].body.queries).toEqual({
      version: 4,
      baseVersion: 3,
      patch: [{ op: 'put', hash: 'h4', ast: { resolved: 'byOwner' } }],
    })
    expect(serverAck).toBe(4)
  })

  test('named desired queries ship name+args for the server to resolve', async () => {
    const requests: RequestRecord[] = []
    const fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(recordRequest(input, init))
      return jsonResponse({ cookie: 1, unchanged: true })
    })
    // no transform: the permission transform stays server-side
    const transport = installHttpPullTransport({
      origin: ORIGIN,
      fetch,
    })
    transports.push(transport)

    openRawSocketWithMessages({
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: 'h3',
          name: 'byOwner',
          args: [{ ownerId: 'u1' }],
          // Zero may include a locally evaluable AST on a named query put.
          // a named put must discard it so the server remains authoritative.
          ast: { table: 'secret' },
        },
      ],
    })

    await eventually(() => expect(requests.length).toBeGreaterThan(0))
    expect(requests[0].body.queries.patch).toEqual([
      { op: 'put', hash: 'h3', name: 'byOwner', args: [{ ownerId: 'u1' }] },
    ])
  })
})
