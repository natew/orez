import assert from 'node:assert/strict'

import {
  Zero,
  boolean,
  createBuilder,
  createSchema,
  defineQueries,
  defineQuery,
  json,
  number,
  string,
  table,
} from 'orez-sync-executor/zero'

import { findPort } from '../../src/port.ts'
import { installHttpPullTransport } from '../limesync/src/client/transport.ts'
import { waitForWorker } from './wait-for-worker.mjs'

const port = await findPort(0)
const server = Bun.spawn(
  [
    'bunx',
    'wrangler',
    'dev',
    '--config',
    'wrangler.ingest.toml',
    '--local',
    '--port',
    String(port),
  ],
  { cwd: new URL('.', import.meta.url).pathname, stdout: 'inherit', stderr: 'inherit' }
)
const base = `http://127.0.0.1:${port}`

try {
  await waitForWorker(base, { server, timeoutMs: 20_000, label: 'ingest harness' })

  const namespace = `ingest-${crypto.randomUUID()}`
  const origin = `${base}/${namespace}`
  const upstream = `${base}/upstream/${namespace}`
  const post = async (path, body) => {
    const response = await fetch(`${origin}${path}`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    const text = await response.text()
    let parsed
    try {
      parsed = JSON.parse(text)
    } catch {
      throw new Error(`${path} returned ${response.status}: ${text}`)
    }
    return { status: response.status, body: parsed }
  }
  // a fresh client registers the fixture's allItems named query; its desire
  // persists on the client afterward, so incremental pulls omit the field.
  const allItemsQueries = {
    version: 1,
    patch: [{ op: 'put', hash: 'q-all-items', name: 'allItems', args: [] }],
  }

  // the worker rejects unauthorized status before idFromName/get. an authorized
  // empty object also writes nothing; fixture writes below prove the meter is live.
  const coldStatusNamespace = `proj-cold-status-${crypto.randomUUID()}`
  const rejectedColdStatus = await fetch(
    `${base}/data-worker/${coldStatusNamespace}/_orez/status`
  )
  assert.equal(rejectedColdStatus.status, 403)
  assert.deepEqual(await rejectedColdStatus.json(), {
    error: 'forbidden',
    sqlBillingSinceBoot: { rowsWritten: 0 },
  })
  const authorizedColdStatus = await fetch(
    `${base}/data-worker/${coldStatusNamespace}/_orez/status`,
    { headers: { 'x-orez-admin-token': 'ingest-harness-do-admin' } }
  )
  assert.equal(authorizedColdStatus.status, 200)
  assert.equal(
    (await authorizedColdStatus.json()).sqlBillingSinceBoot.rowsWritten,
    0,
    'authorized cold status does not create billable rows'
  )

  // Restore a dump over a live reverse-FK graph plus 41 current-only tables.
  // The real DO status meter captures the packed discovery/session cost, while
  // total_changes includes trigger-written rows and the notifier counter pins
  // post-commit behavior.
  const restoreNamespace = `proj-restore-cost-${crypto.randomUUID()}`
  const restoreFixtureResponse = await fetch(
    `${base}/restore-fixture/${restoreNamespace}`,
    { method: 'POST' }
  )
  assert.equal(restoreFixtureResponse.status, 200)
  const restoreFixture = await restoreFixtureResponse.json()
  const restoreTotalBefore = await fetch(
    `${base}/application-total-changes/${restoreNamespace}`
  ).then((response) => response.json())
  const restoreStatusBefore = await fetch(
    `${base}/data-worker/${restoreNamespace}/_orez/status`,
    { headers: { 'x-orez-admin-token': 'ingest-harness-do-admin' } }
  ).then((response) => response.json())
  assert.ok(
    restoreStatusBefore.sqlBillingSinceBoot.rowsWritten > 0,
    'fixture writes prove the physical write meter is live'
  )
  await fetch(`${base}/application-commit-status/ns:${restoreNamespace}`, {
    method: 'POST',
  })
  const restoreResponse = await fetch(
    `${base}/data-worker/${restoreNamespace}/_orez/backup/restore?confirm=${restoreNamespace}`,
    {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-admin-key': 'ingest-harness-admin',
      },
      body: JSON.stringify({ key: restoreFixture.key, replace: true }),
    }
  )
  const restoreText = await restoreResponse.text()
  assert.equal(restoreResponse.status, 200, restoreText)
  const { schemaStatus, writeBudget, ...restored } = JSON.parse(restoreText)
  assert.deepEqual(restored, {
    ok: true,
    ns: `ns:${restoreNamespace}`,
    key: restoreFixture.key,
    sourceNs: 'source',
    tables: 1,
    rows: 1,
    counts: { item: 1 },
  })
  assert.equal(
    schemaStatus.schemaVersion,
    restoreResponse.headers.get('x-orez-schema-version')
  )
  assert.equal(schemaStatus.ready, true)
  assert.equal(schemaStatus.restoring, false)
  assert.ok(schemaStatus.attemptCount > 0)
  assert.equal(writeBudget.enabled, true)
  assert.equal(writeBudget.tripped, false)
  assert.ok(writeBudget.budget > writeBudget.windowRows)
  const restoreTotalAfter = await fetch(
    `${base}/application-total-changes/${restoreNamespace}`
  ).then((response) => response.json())
  const restoreStatusAfter = await fetch(
    `${base}/data-worker/${restoreNamespace}/_orez/status`,
    { headers: { 'x-orez-admin-token': 'ingest-harness-do-admin' } }
  ).then((response) => response.json())
  const restoreNotificationStatus = await fetch(
    `${base}/application-commit-status/ns:${restoreNamespace}`
  ).then((response) => response.json())
  const restoreCost = {
    totalChanges: restoreTotalAfter.value - restoreTotalBefore.value,
    rowsRead:
      restoreStatusAfter.sqlBillingSinceBoot.rowsRead -
      restoreStatusBefore.sqlBillingSinceBoot.rowsRead,
    rowsWritten:
      restoreStatusAfter.sqlBillingSinceBoot.rowsWritten -
      restoreStatusBefore.sqlBillingSinceBoot.rowsWritten,
    sessions:
      restoreStatusAfter.requestsSinceBoot.applicationSqlSessions -
      restoreStatusBefore.requestsSinceBoot.applicationSqlSessions,
    statements:
      restoreStatusAfter.requestsSinceBoot.sqlStatements -
      restoreStatusBefore.requestsSinceBoot.sqlStatements,
    callbacks: restoreNotificationStatus.attempts,
  }
  // the restore's outcome and round trips are exact. its sql cost sits under
  // ceilings about a sixth above the measured 3,385 rows read, 138 statements
  // and 30 rows written, so a new scan or a write per row fails while one cheap
  // bookkeeping read does not.
  const { rowsRead, rowsWritten, statements, ...restoreOutcome } = restoreCost
  assert.deepEqual(restoreOutcome, { totalChanges: 21, sessions: 6, callbacks: 0 })
  assert.ok(rowsRead <= 3_900, `restore read ${rowsRead} rows, over 3,900`)
  assert.ok(statements <= 160, `restore ran ${statements} statements, over 160`)
  assert.ok(rowsWritten <= 36, `restore wrote ${rowsWritten} rows, over 36`)
  assert.deepEqual(
    await fetch(`${base}/restore-observation/${restoreNamespace}`).then((response) =>
      response.json()
    ),
    {
      tables: [{ name: 'item' }],
      rows: [{ id: 'restored', label: 'after restore' }],
    }
  )

  const waitForCommitNotification = async (notificationNamespace, attempts) => {
    for (let attempt = 0; attempt < 100; attempt++) {
      const response = await fetch(
        `${base}/application-commit-status/${notificationNamespace}`
      )
      const status = await response.json()
      if (status.attempts === attempts) return status
      await Bun.sleep(10)
    }
    throw new Error(
      `application commit notification count did not reach ${attempts} for ${notificationNamespace}`
    )
  }

  // A root-mounted data feed is encoded as an empty internal path. Empty is a
  // configured root, while null means the worker has not supplied a feed path.
  const rootNamespace = `root-mount-${crypto.randomUUID()}`
  const rootOrigin = `${base}/${rootNamespace}`
  const rootPull = await fetch(`${rootOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'root-reader',
      clientGroupID: 'root-group',
      cookie: null,
    }),
  })
  assert.equal(rootPull.status, 200)
  const rootStatusResponse = await fetch(`${rootOrigin}/admin/status`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(rootStatusResponse.status, 200)
  const rootStatus = await rootStatusResponse.json()
  assert.equal(rootStatus.engine.upstreamWatermark, '1')
  const rootBudgetResponse = await fetch(`${rootOrigin}/admin/upstream-write-budget`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(rootBudgetResponse.status, 200)
  assert.deepEqual(await rootBudgetResponse.json(), { enabled: true, rootMount: true })
  const rootIdleNotify = await fetch(`${base}/internal-notify/${rootNamespace}`, {
    method: 'POST',
  })
  assert.equal(rootIdleNotify.status, 200)
  assert.equal((await rootIdleNotify.json()).skipped, 'no-wake-subscribers')

  // The internal commit path must be a zero-write point lookup when no wake
  // subscriber exists. This starts with a cold namespace: the returned meter
  // includes every wrapped SQLite write since construction, so a constructor
  // schema/control write makes this assertion fail.
  const coldNotifyNamespace = `cold-notify-${crypto.randomUUID()}`
  const coldNotify = await fetch(`${base}/internal-notify/${coldNotifyNamespace}`, {
    method: 'POST',
  })
  assert.equal(coldNotify.status, 200)
  assert.deepEqual(await coldNotify.json(), {
    ok: true,
    applied: 0,
    skipped: 'no-wake-subscribers',
    rowsWritten: 0,
  })

  // A warm builds a cold namespace and ingests upstream before any pull, and
  // is refused without the identity a pull needs.
  const warmNamespace = `warm-${crypto.randomUUID()}`
  const unauthorizedWarm = await fetch(`${base}/${warmNamespace}/warm`, {
    method: 'POST',
  })
  assert.equal(unauthorizedWarm.status, 401)
  const warm = await fetch(`${base}/${warmNamespace}/warm`, {
    method: 'POST',
    headers: { authorization: 'Bearer token-user-a' },
  })
  assert.equal(warm.status, 200)
  assert.match(warm.headers.get('server-timing') ?? '', /do_cold;dur=1/)
  assert.equal(
    (
      await fetch(`${base}/upstream-change-requests/${warmNamespace}`).then((response) =>
        response.json()
      )
    ).requests > 0,
    true
  )

  // A public caller cannot select the private idle shortcut by smuggling its
  // header through the authenticated /notify route.
  const publicNotifyNamespace = `public-notify-${crypto.randomUUID()}`
  const publicNotify = await fetch(`${base}/${publicNotifyNamespace}/notify`, {
    method: 'POST',
    headers: {
      'x-admin-key': 'ingest-harness-admin',
      'x-orez-notify-if-subscribed': '1',
    },
  })
  assert.equal(publicNotify.status, 200)
  assert.equal(Object.hasOwn(await publicNotify.json(), 'skipped'), false)
  assert.equal(
    (
      await fetch(`${base}/upstream-change-requests/${publicNotifyNamespace}`).then(
        (response) => response.json()
      )
    ).requests > 0,
    true
  )

  // Producer channels share the Durable Object but are not wake consumers.
  // They must neither make an internal notification ingest nor receive a wake.
  const producerOnlyNamespace = `producer-only-${crypto.randomUUID()}`
  const producer = new WebSocket(
    `${base.replace('http://', 'ws://')}/${producerOnlyNamespace}/realtime/produce?adminKey=ingest-harness-admin&producerID=producer-only`
  )
  await new Promise((resolve, reject) => {
    producer.addEventListener('open', resolve, { once: true })
    producer.addEventListener('error', reject, { once: true })
  })
  await fetch(`${base}/upstream-change-requests/${producerOnlyNamespace}`, {
    method: 'POST',
  })
  const producerNotify = await fetch(`${base}/internal-notify/${producerOnlyNamespace}`, {
    method: 'POST',
  })
  assert.equal(producerNotify.status, 200)
  assert.equal((await producerNotify.json()).skipped, 'no-wake-subscribers')
  assert.deepEqual(
    await fetch(`${base}/upstream-change-requests/${producerOnlyNamespace}`).then(
      (response) => response.json()
    ),
    { requests: 0 }
  )
  producer.close()

  // Private, no-op, and rolled-back application transactions do not publish
  // CDC and therefore never select the internal sync notification.
  for (const action of ['private', 'no-op', 'rollback']) {
    const commitNamespace = `commit-${action}-${crypto.randomUUID()}`
    const response = await fetch(
      `${base}/application-commit/${commitNamespace}/${action}`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ id: `${action}-row` }),
      }
    )
    assert.equal(response.status, 200, `${action} application transaction response`)
    await Bun.sleep(50)
    assert.equal(
      (
        await fetch(`${base}/application-commit-status/${commitNamespace}`).then(
          (result) => result.json()
        )
      ).attempts,
      0,
      `${action} application transaction notification count`
    )
  }

  // A synchronous notifier throw happens after the SQLite commit. The app
  // response still succeeds and a fresh read proves the row is durable.
  const failureNamespace = `commit-failure-${crypto.randomUUID()}`
  const failedNotifierCommit = await fetch(
    `${base}/application-commit/${failureNamespace}/sync-failure`,
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ id: 'survives-notifier' }),
    }
  )
  assert.equal(failedNotifierCommit.status, 200)
  assert.deepEqual((await failedNotifierCommit.json()).rows, [
    { id: 'survives-notifier' },
  ])
  await waitForCommitNotification(failureNamespace, 1)

  // End-to-end commit -> internal notification -> one upstream ingest -> wake.
  const activeNamespace = `commit-active-${crypto.randomUUID()}`
  const activeOrigin = `${base}/${activeNamespace}`
  const activePull = await fetch(`${activeOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'commit-reader',
      clientGroupID: 'commit-group',
      cookie: null,
      queries: allItemsQueries,
    }),
  })
  assert.equal(activePull.status, 200)
  const activeCommitWake = new WebSocket(
    `${activeOrigin.replace('http://', 'ws://')}/wake?clientID=commit-reader&wakeToken=ingest-harness-wake`
  )
  await new Promise((resolve, reject) => {
    activeCommitWake.addEventListener('open', resolve, { once: true })
    activeCommitWake.addEventListener('error', reject, { once: true })
  })
  await fetch(`${base}/upstream-change-requests/${activeNamespace}`, {
    method: 'POST',
  })
  const activeWakeMessage = new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('application commit notification did not wake')),
      1_000
    )
    activeCommitWake.addEventListener(
      'message',
      (event) => {
        clearTimeout(timer)
        resolve(String(event.data))
      },
      { once: true }
    )
  })
  const committed = await fetch(`${base}/application-commit/${activeNamespace}/public`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ id: 'commit-notified' }),
  })
  assert.equal(committed.status, 200)
  assert.deepEqual((await committed.json()).rows, [{ id: 'commit-notified' }])
  assert.equal(await activeWakeMessage, 'wake')
  await waitForCommitNotification(activeNamespace, 1)
  assert.deepEqual(
    await fetch(`${base}/upstream-change-requests/${activeNamespace}`).then((response) =>
      response.json()
    ),
    { requests: 1 }
  )
  const activeRows = await fetch(`${activeOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'x-admin-key': 'ingest-harness-admin',
      'content-type': 'application/json',
    },
    body: JSON.stringify({ query: "SELECT id FROM item WHERE id = 'commit-notified'" }),
  }).then((response) => response.json())
  assert.deepEqual(activeRows.rows, [{ id: 'commit-notified' }])
  activeCommitWake.close()

  // An upstream namespace must not become a permanent polling timer after its
  // client leaves. Pulls ingest synchronously and therefore do not need an
  // alarm. A wake socket arms the safety poll; after that socket closes, the
  // next alarm observes zero consumers and expires without rescheduling.
  const idleNamespace = `idle-alarm-${crypto.randomUUID()}`
  const idleOrigin = `${base}/${idleNamespace}`
  const idlePull = await fetch(`${idleOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'idle-reader',
      clientGroupID: 'idle-group',
      cookie: null,
    }),
  })
  assert.equal(idlePull.status, 200)
  const idleStatus = async () => {
    const response = await fetch(`${idleOrigin}/admin/status`, {
      headers: { 'x-admin-key': 'ingest-harness-admin' },
    })
    assert.equal(response.status, 200)
    return response.json()
  }
  assert.equal((await idleStatus()).upstreamAlarmAt, null)

  const wakeSocket = new WebSocket(
    `${idleOrigin.replace('http://', 'ws://')}/wake?clientID=idle-reader&wakeToken=ingest-harness-wake`
  )
  await new Promise((resolve, reject) => {
    wakeSocket.addEventListener('open', resolve, { once: true })
    wakeSocket.addEventListener('error', reject, { once: true })
  })
  await Bun.sleep(50)
  const activeWake = await idleStatus()
  assert.equal(activeWake.connectedWakeSockets, 1)
  assert.equal(typeof activeWake.upstreamAlarmAt, 'number')
  wakeSocket.close()
  await new Promise((resolve) =>
    wakeSocket.addEventListener('close', resolve, { once: true })
  )
  await Bun.sleep(1_250)
  const stoppedWake = await idleStatus()
  assert.equal(stoppedWake.connectedWakeSockets, 0)
  assert.equal(stoppedWake.upstreamAlarmAt, null)

  // A push can be the first request for a brand-new namespace. The host must
  // force the DATA /changes provisioning barrier before delegating the
  // mutation to APP; otherwise APP observes a half-provisioned namespace and
  // returns the production's silent 500.
  const firstPushNamespace = `first-push-${crypto.randomUUID()}`
  const firstPushResponse = await fetch(`${base}/${firstPushNamespace}/push`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientGroupID: 'first-push-group',
      pushVersion: 1,
      mutations: [
        {
          type: 'custom',
          clientID: 'first-push-writer',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'first-push-row',
              label: 'first request is a push',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(firstPushResponse.status, 200)
  const firstPushStatusResponse = await fetch(
    `${base}/${firstPushNamespace}/admin/status`,
    {
      headers: { 'x-admin-key': 'ingest-harness-admin' },
    }
  )
  assert.equal(firstPushStatusResponse.status, 200)
  const firstPushStatus = await firstPushStatusResponse.json()
  assert.equal(Number(firstPushStatus.engine.upstreamWatermark) > 0, true)

  // First-push provisioning and delegated endpoint construction must remain
  // namespace-local under contention. Boot several namespaces concurrently,
  // push a unique row through APP into each DATA object, then prove no engine
  // observes a peer namespace's row. This is the host-side boundary for the
  // production failure class where an app permission read reached singleton.
  const isolatedNamespaces = Array.from(
    { length: 8 },
    (_, index) => `isolated-${index}-${crypto.randomUUID()}`
  )
  const isolatedPushes = await Promise.all(
    isolatedNamespaces.map((isolatedNamespace, index) =>
      fetch(`${base}/${isolatedNamespace}/push`, {
        method: 'POST',
        headers: {
          authorization: 'Bearer token-user-a',
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          clientGroupID: `isolated-group-${index}`,
          pushVersion: 1,
          mutations: [
            {
              type: 'custom',
              clientID: `isolated-writer-${index}`,
              id: 1,
              name: 'item.insert',
              args: [
                {
                  id: `isolated-row-${index}`,
                  label: `namespace ${index}`,
                  rank: index,
                  done: false,
                  meta: { isolatedNamespace },
                },
              ],
            },
          ],
        }),
      })
    )
  )
  assert.deepEqual(
    isolatedPushes.map((response) => response.status),
    isolatedNamespaces.map(() => 200)
  )
  const isolatedPulls = await Promise.all(
    isolatedNamespaces.map((isolatedNamespace, index) =>
      fetch(`${base}/${isolatedNamespace}/pull`, {
        method: 'POST',
        headers: {
          authorization: 'Bearer token-user-a',
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          clientID: `isolated-reader-${index}`,
          clientGroupID: `isolated-reader-group-${index}`,
          cookie: null,
          queries: allItemsQueries,
        }),
      }).then(async (response) => ({
        status: response.status,
        body: await response.json(),
      }))
    )
  )
  for (const [index, response] of isolatedPulls.entries()) {
    assert.equal(response.status, 200)
    const rowIDs = response.body.rowsPatch
      .filter((entry) => entry.op === 'put' && entry.tableName === 'item')
      .map((entry) => entry.value.id)
    assert.deepEqual(rowIDs, [`isolated-row-${index}`])
  }

  // The data DO itself must order a query that arrives just before the deploy
  // shim's migration instead of returning `no such table` immediately.
  const lateTableNamespace = `late-table-${crypto.randomUUID()}`
  const lateTableUpstream = `${base}/upstream/${lateTableNamespace}`
  const pendingRead = fetch(`${lateTableUpstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: 'SELECT 1 FROM late_file LIMIT 1' }),
  })
  await Bun.sleep(100)
  const migration = await fetch(`${lateTableUpstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: 'CREATE TABLE late_file (id TEXT PRIMARY KEY)' }),
  })
  assert.equal(migration.status, 200)
  assert.equal((await pendingRead).status, 200)

  // Force a retention gap before the engine has a cursor. The next pull must
  // recover via the ZeroDO /snapshot endpoint, not an unavailable change row.
  const upstreamPush = await fetch(`${upstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'seed',
          id: 1,
          name: 'item.insert',
          args: [
            { id: 'snapshot-1', label: 'snapshot', rank: 1, done: false, meta: null },
          ],
        },
        {
          type: 'custom',
          clientID: 'seed',
          id: 2,
          name: 'item.insert',
          args: [
            { id: 'snapshot-2', label: 'snapshot', rank: 2, done: true, meta: null },
          ],
        },
      ],
    }),
  })
  assert.equal(upstreamPush.status, 200)
  const prune = await fetch(`${upstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: 'DELETE FROM _zero_changes WHERE watermark = 1' }),
  })
  assert.equal(prune.status, 200)

  const initial = await post('/pull', {
    clientID: 'reader',
    clientGroupID: 'group',
    cookie: null,
    queries: allItemsQueries,
  })
  assert.equal(initial.status, 200)
  assert.equal(
    initial.body.rowsPatch.filter(
      (entry) => entry.op === 'put' && entry.tableName === 'item'
    ).length,
    2
  )
  const upstreamBudgetStatus = await fetch(`${origin}/admin/upstream-write-budget`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(upstreamBudgetStatus.status, 200)
  const upstreamBudget = await upstreamBudgetStatus.json()
  assert.equal(upstreamBudget.enabled, true)
  assert.equal(upstreamBudget.budget, 150_000)
  assert.equal(upstreamBudget.windowRows, upstreamBudget.billableRows)
  assert.ok(Number.isSafeInteger(upstreamBudget.billableRows))
  assert.ok(Number.isSafeInteger(upstreamBudget.logicalRows))
  assert.ok(upstreamBudget.billableRows > upstreamBudget.logicalRows)

  // a changes request that began before APP committed may still be in flight
  // when the delegated response arrives. the push must wait through that stale
  // round and run one new ingest before it journals the lmid, so the effect
  // row and the acknowledgement land together in the next pull.
  const concurrentNamespace = `concurrent-${crypto.randomUUID()}`
  const concurrentOrigin = `${base}/${concurrentNamespace}`
  const concurrentControl = `${base}/delegated-ingest-control/${concurrentNamespace}`
  const concurrentPost = async (path, body) => {
    const response = await fetch(`${concurrentOrigin}${path}`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    return { status: response.status, body: await response.json() }
  }
  const setConcurrentControl = async (body) => {
    const response = await fetch(concurrentControl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    })
    assert.equal(response.status, 200)
  }
  const waitForConcurrentControl = async (field) => {
    for (let attempt = 0; ; attempt++) {
      const state = await fetch(concurrentControl).then((response) => response.json())
      if (state[field] === true) return
      if (attempt >= 200) throw new Error(`${field} did not become true`)
      await Bun.sleep(10)
    }
  }
  const concurrentInitial = await concurrentPost('/pull', {
    clientID: 'concurrent-reader',
    clientGroupID: 'concurrent-group',
    cookie: null,
    queries: allItemsQueries,
  })
  assert.equal(concurrentInitial.status, 200)
  await setConcurrentControl({ appHeld: true })
  const concurrentPushPending = concurrentPost('/push', {
    clientGroupID: 'concurrent-group',
    pushVersion: 1,
    mutations: [
      {
        type: 'custom',
        clientID: 'concurrent-writer',
        id: 1,
        name: 'item.insert',
        args: [
          {
            id: 'concurrent-effect',
            label: 'fresh ingest after app response',
            rank: 2,
            done: false,
            meta: null,
          },
        ],
      },
    ],
  })
  await waitForConcurrentControl('appActive')
  await setConcurrentControl({ changesHeld: true })
  const staleNotifyPending = fetch(`${concurrentOrigin}/notify`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  await waitForConcurrentControl('changesActive')
  await setConcurrentControl({ appHeld: false })
  await waitForConcurrentControl('appCompleted')
  await Bun.sleep(100)
  await setConcurrentControl({ changesHeld: false })
  const [concurrentPush, staleNotify] = await Promise.all([
    concurrentPushPending,
    staleNotifyPending,
  ])
  assert.equal(concurrentPush.status, 200)
  assert.equal(staleNotify.status, 200)
  const concurrentEffect = await concurrentPost('/pull', {
    clientID: 'concurrent-reader',
    clientGroupID: 'concurrent-group',
    cookie: concurrentInitial.body.cookie,
  })
  assert.equal(concurrentEffect.body.lastMutationIDChanges['concurrent-writer'], 1)
  assert.equal(
    concurrentEffect.body.rowsPatch.some(
      (entry) =>
        entry.op === 'put' &&
        entry.tableName === 'item' &&
        entry.value.id === 'concurrent-effect'
    ),
    true
  )
  const concurrentStatus = await fetch(`${concurrentOrigin}/admin/status`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  }).then((response) => response.json())
  assert.equal(concurrentStatus.lastWake.tables.includes('item'), true)

  const pushBody = {
    clientGroupID: 'group',
    pushVersion: 1,
    mutations: [
      {
        type: 'custom',
        clientID: 'writer',
        id: 1,
        name: 'item.insert',
        args: [
          {
            id: 'up-1',
            label: 'delegated',
            rank: 7.5,
            done: false,
            meta: { lane: true },
          },
        ],
      },
    ],
  }
  await fetch(`${base}/delegation-control`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ failures: 2 }),
  })
  const pushed = await post('/push', pushBody)
  assert.equal(pushed.status, 200)
  assert.deepEqual(pushed.body.pushResponse.mutations, [
    { id: { clientID: 'writer', id: 1 }, result: {} },
  ])
  const retriedDelegation = await fetch(`${base}/delegation-control`).then((response) =>
    response.json()
  )
  assert.equal(retriedDelegation.delegatedAttempts, 3)
  const delegatedUrl = new URL(retriedDelegation.delegatedUrl)
  assert.equal(delegatedUrl.origin, 'https://app.internal')
  assert.equal(delegatedUrl.searchParams.get('schema'), 'feed_0')
  assert.equal(delegatedUrl.searchParams.get('appID'), 'feed')

  // Stock Zero processes cleanup mutations internally and omits them from the
  // mutation results. A mixed delegated push settles only the application
  // mutation while preserving the exact original push sent to APP.
  const mixedCleanup = await post('/push', {
    clientGroupID: 'cleanup-group',
    pushVersion: 1,
    mutations: [
      {
        type: 'custom',
        clientID: 'cleanup-writer',
        id: 1,
        name: 'item.insert',
        args: [
          {
            id: 'mixed-cleanup-row',
            label: 'ordinary mutation beside cleanup',
            rank: 1,
            done: false,
            meta: null,
          },
        ],
      },
      {
        type: 'custom',
        clientID: 'cleanup-writer',
        id: 0,
        name: '_zero_cleanupResults',
        args: [
          {
            type: 'single',
            clientGroupID: 'cleanup-group',
            clientID: 'cleanup-writer',
            upToMutationID: 1,
          },
        ],
      },
    ],
  })
  assert.equal(mixedCleanup.status, 200)
  assert.deepEqual(mixedCleanup.body.pushResponse.mutations, [
    { id: { clientID: 'cleanup-writer', id: 1 }, result: {} },
  ])
  const mixedCleanupPull = await post('/pull', {
    clientID: 'cleanup-reader',
    clientGroupID: 'cleanup-group',
    cookie: null,
    queries: allItemsQueries,
  })
  assert.equal(mixedCleanupPull.status, 200)
  assert.equal(mixedCleanupPull.body.lastMutationIDChanges['cleanup-writer'], 1)
  assert.equal(
    mixedCleanupPull.body.rowsPatch.some(
      (entry) => entry.op === 'put' && entry.value?.id === 'mixed-cleanup-row'
    ),
    true
  )

  // A cleanup-only push has an empty mutation-result list and must remain a
  // settlement no-op instead of manufacturing an LMID for the cleanup entry.
  const cleanupOnlyNamespace = `cleanup-only-${crypto.randomUUID()}`
  const cleanupOnlyOrigin = `${base}/${cleanupOnlyNamespace}`
  const cleanupOnlyResponse = await fetch(`${cleanupOnlyOrigin}/push`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientGroupID: 'cleanup-only-group',
      pushVersion: 1,
      mutations: [
        {
          type: 'custom',
          clientID: 'cleanup-only-writer',
          id: 0,
          name: '_zero_cleanupResults',
          args: [
            {
              type: 'single',
              clientGroupID: 'cleanup-only-group',
              clientID: 'cleanup-only-writer',
              upToMutationID: 1,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(cleanupOnlyResponse.status, 200)
  assert.deepEqual(await cleanupOnlyResponse.json(), {
    pushResponse: { mutations: [] },
  })
  const cleanupOnlyState = await fetch(`${cleanupOnlyOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: `SELECT (SELECT count(*) FROM _zsync_clients) AS clients,
                (SELECT count(*)
                 FROM _zsync_log_segments AS segment,
                      json_each(segment.payload, '$.transactions') AS tx
                 WHERE json_array_length(json_extract(tx.value, '$.changes')) = 0) AS lmidRows`,
    }),
  }).then((response) => response.json())
  assert.deepEqual(cleanupOnlyState.rows[0], { clients: 0, lmidRows: 0 })

  // A persistently failing endpoint receives exactly maxAttempts requests;
  // the host returns the terminal response instead of spinning a hot loop.
  await fetch(`${base}/delegation-control`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ failures: 10 }),
  })
  const exhaustedDelegation = await fetch(`${origin}/push`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      ...pushBody,
      mutations: [{ ...pushBody.mutations[0], id: 2 }],
    }),
  })
  assert.equal(exhaustedDelegation.status, 503)
  const boundedDelegation = await fetch(`${base}/delegation-control`).then((response) =>
    response.json()
  )
  assert.equal(boundedDelegation.delegatedAttempts, 3)
  await fetch(`${base}/delegation-control`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ failures: 0 }),
  })

  // A structured application-level PushFailed is a valid delegated response,
  // not a malformed success. It intentionally has no per-mutation results:
  // preserve it for the Zero client and leave the host LMID unchanged.
  await fetch(`${base}/delegation-control`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ pushFailed: 1 }),
  })
  const structuredFailure = await post('/push', {
    ...pushBody,
    mutations: [{ ...pushBody.mutations[0], id: 2 }],
  })
  assert.equal(structuredFailure.status, 200)
  assert.deepEqual(structuredFailure.body.pushResponse, {
    kind: 'PushFailed',
    origin: 'server',
    reason: 'database',
    mutationIDs: [{ clientID: 'writer', id: 2 }],
    message: 'synthetic mutation result persistence failure',
  })

  const pulled = await post('/pull', {
    clientID: 'reader',
    clientGroupID: 'group',
    cookie: initial.body.cookie,
  })
  assert.equal(pulled.status, 200)
  assert.equal(pulled.body.lastMutationIDChanges.writer, 1)
  const put = pulled.body.rowsPatch.find(
    (entry) =>
      entry.op === 'put' && entry.tableName === 'item' && entry.value.id === 'up-1'
  )
  assert.deepEqual(put.value, {
    id: 'up-1',
    label: 'delegated',
    rank: 7.5,
    done: false,
    meta: { lane: true },
  })

  // an operator re-snapshot repairs a corrupt derived application row from
  // the authoritative DATA snapshot even when the normal change cursor is
  // already caught up. internal client/LMID state must survive the rebuild.
  const corruptDerived = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: "UPDATE item SET label = 'corrupt-derived' WHERE id = 'up-1'",
    }),
  })
  assert.equal(corruptDerived.status, 200)

  // Preserve the production ledger shape that exposed a resnapshot cutover
  // failure: one retained segment is just over the rotation threshold and a
  // newer active segment already exists. Finalization must append its reset to
  // the newer segment instead of trying to rotate the retained one again.
  const retainedPayload = JSON.stringify({
    format: 2,
    transactions: [
      {
        version: '101651',
        changes: [['item', { id: 'x'.repeat(790_000) }]],
      },
    ],
  })
  const activePayload = JSON.stringify({
    format: 2,
    transactions: Array.from({ length: 421 }, (_, index) => ({
      version: String(101_652 + index + Math.min(index, 370)),
      changes: [['item', { id: `retained-shape-${index}` }]],
    })),
  })
  const clearLedger = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: 'DELETE FROM _zsync_log_segments',
    }),
  })
  assert.equal(clearLedger.status, 200)
  const seedRetainedSegment = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: `INSERT INTO _zsync_log_segments
                (startVersion, endVersion, payload, pending, captureMode)
              VALUES (90032, 101651, ?, '[]', 0)`,
      params: [{ kind: 'text', value: retainedPayload }],
    }),
  })
  assert.equal(seedRetainedSegment.status, 200)
  const seedActiveSegment = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: `INSERT INTO _zsync_log_segments
                (startVersion, endVersion, payload, pending, captureMode)
              VALUES (101652, 102442, ?, '[]', 0)`,
      params: [{ kind: 'text', value: activePayload }],
    }),
  })
  assert.equal(seedActiveSegment.status, 200)
  const rotatedLedger = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: `SELECT startVersion, endVersion, length(CAST(payload AS BLOB)) AS bytes
              FROM _zsync_log_segments ORDER BY startVersion DESC LIMIT 2`,
    }),
  }).then((response) => response.json())
  assert.equal(rotatedLedger.rows.length, 2)
  assert.ok(rotatedLedger.rows[0].bytes < 786_432)
  assert.ok(rotatedLedger.rows[1].bytes >= 786_432)

  const beforeResnapshot = await fetch(`${origin}/admin/status`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  }).then((response) => response.json())
  const holdSnapshot = await fetch(`${base}/snapshot-control/${namespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ hold: true }),
  })
  assert.equal(holdSnapshot.status, 200)
  const resnapshotStartedAt = performance.now()
  const resnapshotPending = fetch(`${origin}/admin/resnapshot`, {
    method: 'POST',
    headers: {
      'x-admin-key': 'ingest-harness-admin',
    },
    signal: AbortSignal.timeout(5_000),
  })
  for (let attempt = 0; ; attempt++) {
    const snapshotState = await fetch(`${base}/snapshot-control/${namespace}`).then(
      (response) => response.json()
    )
    if (snapshotState.active === true) break
    if (attempt >= 100) throw new Error('operator snapshot fetch did not start')
    await Bun.sleep(10)
  }
  const concurrentUpstreamPush = await fetch(`${upstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'seed',
          id: 3,
          name: 'item.insert',
          args: [
            {
              id: 'during-resnapshot',
              label: 'arrived while snapshot was held',
              rank: 3,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(concurrentUpstreamPush.status, 200)
  const concurrentPullPending = fetch(`${origin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'reader',
      clientGroupID: 'group',
      cookie: pulled.body.cookie,
    }),
    signal: AbortSignal.timeout(5_000),
  })
  const releaseSnapshot = await fetch(`${base}/snapshot-control/${namespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ hold: false }),
  })
  assert.equal(releaseSnapshot.status, 200)
  const [resnapshot, concurrentPull] = await Promise.all([
    resnapshotPending,
    concurrentPullPending,
  ])
  assert.ok(performance.now() - resnapshotStartedAt < 5_000)
  assert.equal(resnapshot.status, 200)
  const resnapshotBody = await resnapshot.json()
  assert.equal(resnapshotBody.ok, true)
  assert.equal(
    resnapshotBody.beforeUpstreamWatermark,
    beforeResnapshot.engine.upstreamWatermark
  )
  assert.equal(
    Number(resnapshotBody.afterUpstreamWatermark) >
      Number(beforeResnapshot.engine.upstreamWatermark),
    true
  )
  assert.ok(resnapshotBody.applied >= 3)
  assert.equal(concurrentPull.status, 200)
  const concurrentPullBody = await concurrentPull.json()
  assert.ok(
    concurrentPullBody.rowsPatch.some(
      (entry) => entry.op === 'put' && entry.value?.id === 'during-resnapshot'
    )
  )
  const repairedDerived = await fetch(`${origin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: `SELECT id, label,
                (SELECT lastMutationID FROM _zsync_clients
                 WHERE clientGroupID = 'group' AND clientID = 'writer') AS lastMutationID
         FROM item WHERE id IN ('up-1', 'during-resnapshot') ORDER BY id`,
    }),
  }).then((response) => response.json())
  assert.deepEqual(repairedDerived.rows, [
    {
      id: 'during-resnapshot',
      label: 'arrived while snapshot was held',
      lastMutationID: 1,
    },
    { id: 'up-1', label: 'delegated', lastMutationID: 1 },
  ])

  // rebuilding from an empty authoritative snapshot deletes local rows without
  // incrementing the applied-row count. clients still need an immediate wake.
  const emptyNamespace = `empty-resnapshot-${crypto.randomUUID()}`
  const emptyOrigin = `${base}/${emptyNamespace}`
  const emptyUpstream = `${base}/upstream/${emptyNamespace}`
  const emptySeed = await fetch(`${emptyUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'empty-upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'empty-seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'removed-by-empty-snapshot',
              label: 'remove me',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(emptySeed.status, 200)
  const emptyInitialPull = await fetch(`${emptyOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'empty-reader',
      clientGroupID: 'empty-group',
      cookie: null,
    }),
  })
  assert.equal(emptyInitialPull.status, 200)

  const emptyWake = new WebSocket(
    `${emptyOrigin.replace('http://', 'ws://')}/wake?clientID=empty-reader&wakeToken=ingest-harness-wake`
  )
  await new Promise((resolve, reject) => {
    emptyWake.addEventListener('open', resolve, { once: true })
    emptyWake.addEventListener('error', reject, { once: true })
  })
  const emptyWakeMessage = new Promise((resolve, reject) => {
    const timeout = setTimeout(
      () => reject(new Error('empty resnapshot did not wake')),
      500
    )
    emptyWake.addEventListener(
      'message',
      (event) => {
        clearTimeout(timeout)
        resolve(String(event.data))
      },
      { once: true }
    )
  })
  const clearAuthoritative = await fetch(`${emptyUpstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: 'DELETE FROM item' }),
  })
  assert.equal(clearAuthoritative.status, 200)
  const emptyResnapshot = await fetch(`${emptyOrigin}/admin/resnapshot`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(emptyResnapshot.status, 200)
  assert.equal((await emptyResnapshot.json()).applied, 0)
  assert.equal(await emptyWakeMessage, 'wake')
  const emptyRows = await fetch(`${emptyOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({ query: 'SELECT COUNT(*) AS count FROM item' }),
  }).then((response) => response.json())
  assert.deepEqual(emptyRows.rows, [{ count: 0 }])
  emptyWake.close()

  // a generation larger than the configured 600-row breaker must shrink its
  // page, persist a cursor, survive a real object abort, and resume without
  // rebuilding the committed prefix. the connected client then consumes the
  // cutover wake with its old cookie and receives the complete new snapshot.
  const pagedNamespace = `paged-restart-${crypto.randomUUID()}`
  const pagedOrigin = `${base}/${pagedNamespace}`
  const pagedUpstream = `${base}/upstream/${pagedNamespace}`
  const pagedBaselineSeed = await fetch(`${pagedUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'paged-upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'paged-seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'paged-baseline',
              label: 'visible before rebuild',
              rank: -1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(pagedBaselineSeed.status, 200)
  const pagedInitialPull = await fetch(`${pagedOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'paged-reader',
      clientGroupID: 'paged-group',
      cookie: null,
      queries: allItemsQueries,
    }),
  })
  assert.equal(pagedInitialPull.status, 200)
  const pagedInitialBody = await pagedInitialPull.json()
  assert.equal(Number.isSafeInteger(pagedInitialBody.cookie), true)

  const pagedBulkSeed = await fetch(`${pagedUpstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      sql: `WITH digits(n) AS (
        VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)
      ), seq(value) AS (
        SELECT a.n * 1000 + b.n * 100 + c.n * 10 + d.n
        FROM digits AS a, digits AS b, digits AS c, digits AS d
      )
      INSERT INTO item (id, label, rank, done, meta)
      SELECT 'paged-' || printf('%04d', value), 'paged snapshot ' || value,
             value, 0, NULL
      FROM seq WHERE value < 1250`,
    }),
  })
  assert.equal(pagedBulkSeed.status, 200)

  const pagedBeforeRestart = await fetch(`${pagedOrigin}/admin/status`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  }).then((response) => response.json())
  const holdPagedSnapshot = await fetch(`${base}/snapshot-control/${pagedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ hold: true, afterCursor: true, reset: true }),
  })
  assert.equal(holdPagedSnapshot.status, 200)
  const interruptedResnapshot = fetch(`${pagedOrigin}/admin/resnapshot`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
    signal: AbortSignal.timeout(15_000),
  }).catch((error) => error)
  let heldPagedState
  for (let attempt = 0; ; attempt++) {
    heldPagedState = await fetch(`${base}/snapshot-control/${pagedNamespace}`).then(
      (response) => response.json()
    )
    if (heldPagedState.active === true) break
    if (attempt >= 500) throw new Error('paged snapshot did not reach a durable cursor')
    await Bun.sleep(10)
  }
  assert.deepEqual(heldPagedState.limits.slice(0, 2), [2000, 1000])
  assert.ok(heldPagedState.limits.some((limit) => limit <= 500))
  const durableProgress = await fetch(`${pagedOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query:
        'SELECT tableName, cursor, state FROM _zsync_snapshot_progress WHERE active = 1',
    }),
  }).then((response) => response.json())
  assert.equal(durableProgress.rows.length, 1)
  assert.equal(durableProgress.rows[0].tableName, 'item')
  assert.equal(durableProgress.rows[0].state, 'paging')
  assert.equal(typeof durableProgress.rows[0].cursor, 'string')

  await fetch(`${pagedOrigin}/admin/restart`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
    signal: AbortSignal.timeout(5_000),
  }).catch(() => null)
  const releasePagedSnapshot = await fetch(`${base}/snapshot-control/${pagedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ hold: false }),
  })
  assert.equal(releasePagedSnapshot.status, 200)
  const interruptedResult = await interruptedResnapshot
  assert.equal(interruptedResult instanceof Response && interruptedResult.ok, false)

  let pagedAfterRestart
  for (let attempt = 0; ; attempt++) {
    try {
      const response = await fetch(`${pagedOrigin}/admin/status`, {
        headers: { 'x-admin-key': 'ingest-harness-admin' },
      })
      if (response.ok) {
        const status = await response.json()
        if (status.bootID !== pagedBeforeRestart.bootID) {
          pagedAfterRestart = status
          break
        }
      }
    } catch {}
    if (attempt >= 300) throw new Error('paged snapshot object did not restart')
    await Bun.sleep(10)
  }
  assert.notEqual(pagedAfterRestart.bootID, pagedBeforeRestart.bootID)

  const pagedWake = new WebSocket(
    `${pagedOrigin.replace('http://', 'ws://')}/wake?clientID=paged-reader&wakeToken=ingest-harness-wake`
  )
  await new Promise((resolve, reject) => {
    pagedWake.addEventListener('open', resolve, { once: true })
    pagedWake.addEventListener('error', reject, { once: true })
  })
  const pagedWakeMessage = new Promise((resolve, reject) => {
    const timeout = setTimeout(
      () => reject(new Error('resumed paged snapshot did not wake')),
      5_000
    )
    pagedWake.addEventListener(
      'message',
      (event) => {
        clearTimeout(timeout)
        resolve(String(event.data))
      },
      { once: true }
    )
  })
  const resumedPagedSnapshot = await fetch(`${pagedOrigin}/admin/resnapshot`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(resumedPagedSnapshot.status, 200)
  assert.equal((await resumedPagedSnapshot.json()).ok, true)
  assert.equal(await pagedWakeMessage, 'wake')

  const staleCookiePull = await fetch(`${pagedOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'paged-reader',
      clientGroupID: 'paged-group',
      cookie: pagedInitialBody.cookie,
    }),
  })
  assert.equal(staleCookiePull.status, 200)
  const staleCookieBody = await staleCookiePull.json()
  const rebuiltRows = staleCookieBody.rowsPatch.filter(
    (entry) => entry.op === 'put' && entry.tableName === 'item'
  )
  assert.equal(rebuiltRows.length, 1251)
  assert.ok(rebuiltRows.some((entry) => entry.value.id === 'paged-baseline'))
  assert.ok(rebuiltRows.some((entry) => entry.value.id === 'paged-1249'))

  const completedPagedState = await fetch(`${pagedOrigin}/admin/status`, {
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  }).then((response) => response.json())
  assert.equal(completedPagedState.counters.wakeFrames, 1)
  const completedProgress = await fetch(`${pagedOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: 'SELECT COUNT(*) AS count FROM _zsync_snapshot_progress WHERE active = 1',
    }),
  }).then((response) => response.json())
  assert.deepEqual(completedProgress.rows, [{ count: 0 }])
  pagedWake.close()

  // an unreadable engine cursor must fail before requesting cursor zero and
  // repairing itself through an unnecessary retention-gap snapshot.
  const strictNamespace = `strict-engine-state-${crypto.randomUUID()}`
  const strictOrigin = `${base}/${strictNamespace}`
  const strictUpstream = `${base}/upstream/${strictNamespace}`
  const strictSeed = await fetch(`${strictUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'strict-upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'strict-seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'strict-one',
              label: 'one',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
        {
          type: 'custom',
          clientID: 'strict-seed',
          id: 2,
          name: 'item.insert',
          args: [
            {
              id: 'strict-two',
              label: 'two',
              rank: 2,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(strictSeed.status, 200)
  const strictPrune = await fetch(`${strictUpstream}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: 'DELETE FROM _zero_changes WHERE watermark = 1' }),
  })
  assert.equal(strictPrune.status, 200)
  const strictInitial = await fetch(`${strictOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'strict-reader',
      clientGroupID: 'strict-group',
      cookie: null,
    }),
  })
  assert.equal(strictInitial.status, 200)
  const strictInitialBody = await strictInitial.json()
  const corruptEngineState = await fetch(`${strictOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query: "UPDATE _zsync_meta SET upstream_watermark = 'unreadable' WHERE lock = 1",
    }),
  })
  assert.equal(corruptEngineState.status, 200)
  const strictPull = await fetch(`${strictOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'strict-reader',
      clientGroupID: 'strict-group',
      cookie: strictInitialBody.cookie,
    }),
  })
  assert.equal(strictPull.status, 500)
  const persistedUnreadableState = await fetch(`${strictOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({
      query:
        'SELECT upstream_watermark AS upstreamWatermark FROM _zsync_meta WHERE lock = 1',
    }),
  }).then((response) => response.json())
  assert.deepEqual(persistedUnreadableState.rows, [{ upstreamWatermark: 'unreadable' }])

  // Production timestamp columns are Zero `number`s, but SQLite returns their
  // SQL timestamp representation as TEXT. Prove the real ingest -> incremental
  // pull path converts it to epoch milliseconds on the wire.
  const numericTextNamespace = `numeric-text-${crypto.randomUUID()}`
  const numericTextOrigin = `${base}/${numericTextNamespace}`
  const numericPost = async (body) => {
    const response = await fetch(`${numericTextOrigin}/pull`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    return { status: response.status, body: await response.json() }
  }
  const numericInitial = await numericPost({
    clientID: 'numeric-reader',
    clientGroupID: 'numeric-group',
    cookie: null,
    queries: allItemsQueries,
  })
  assert.equal(numericInitial.status, 200)
  await fetch(`${base}/numeric-text-control/${numericTextNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: true }),
  })
  const numericIncremental = await numericPost({
    clientID: 'numeric-reader',
    clientGroupID: 'numeric-group',
    cookie: numericInitial.body.cookie,
  })
  assert.equal(numericIncremental.status, 200)
  const numericPut = numericIncremental.body.rowsPatch.find(
    (entry) => entry.op === 'put' && entry.value?.id === 'numeric-text'
  )
  assert.equal(numericPut.value.rank, 1783776886000)
  assert.equal(typeof numericPut.value.rank, 'number')
  const numericNativePut = numericIncremental.body.rowsPatch.find(
    (entry) => entry.op === 'put' && entry.value?.id === 'numeric-native'
  )
  assert.equal(numericNativePut.value.rank, 1783776886000)
  assert.equal(typeof numericNativePut.value.rank, 'number')

  // a legacy invalid cell stays in the replica while its query fails alone.
  // repairing the upstream row makes the same query complete on the next pull.
  const poisonNamespace = `poison-${crypto.randomUUID()}`
  const poisonOrigin = `${base}/${poisonNamespace}`
  const poisonControl = (repaired) =>
    fetch(`${base}/poison-control/${poisonNamespace}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ repaired }),
    })
  assert.equal((await poisonControl(false)).status, 200)
  const poisonPull = async (body) => {
    const response = await fetch(`${poisonOrigin}/pull`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    return { status: response.status, body: await response.json() }
  }
  const poisonQueries = {
    version: 1,
    patch: ['good', 'bad'].map((id) => ({
      op: 'put',
      hash: id,
      name: 'itemById',
      args: [{ id }],
    })),
  }
  const firstPoisonPull = await poisonPull({
    clientID: 'poison-reader',
    clientGroupID: 'poison-group',
    cookie: null,
    queryErrorMode: 'per-query-v1',
    queries: poisonQueries,
  })
  assert.equal(firstPoisonPull.status, 200, JSON.stringify(firstPoisonPull.body))
  assert.deepEqual(
    firstPoisonPull.body.queryErrors.map((error) => error.hash),
    ['bad']
  )
  assert.deepEqual(
    firstPoisonPull.body.rowsPatch
      .filter((row) => row.op === 'put')
      .map((row) => row.value.id),
    ['good']
  )
  const legacyPoisonPull = await poisonPull({
    clientID: 'legacy-reader',
    clientGroupID: 'legacy-group',
    cookie: null,
    queries: poisonQueries,
  })
  assert.equal(legacyPoisonPull.status, 500)
  const poisonStored = await fetch(`${poisonOrigin}/admin/sql`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-admin-key': 'ingest-harness-admin',
    },
    body: JSON.stringify({ query: "SELECT rank FROM item WHERE id = 'bad'" }),
  }).then((response) => response.json())
  assert.deepEqual(poisonStored.rows, [{ rank: 'invalid' }])
  assert.equal((await poisonControl(true)).status, 200)
  const repairedPoisonPull = await poisonPull({
    clientID: 'poison-reader',
    clientGroupID: 'poison-group',
    cookie: firstPoisonPull.body.cookie,
    queryErrorMode: 'per-query-v1',
  })
  assert.equal(repairedPoisonPull.status, 200, JSON.stringify(repairedPoisonPull.body))
  assert.deepEqual(repairedPoisonPull.body.queryErrors, [])
  assert.ok(
    repairedPoisonPull.body.rowsPatch.some(
      (row) => row.op === 'put' && row.value.id === 'bad' && row.value.rank === 7
    )
  )

  // connect stock Zero and the actual HTTP transport to the workerd host.
  const transportNamespace = `poison-transport-${crypto.randomUUID()}`
  const transportOrigin = `${base}/${transportNamespace}`
  assert.equal(
    (
      await fetch(`${base}/poison-control/${transportNamespace}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ repaired: false }),
      })
    ).status,
    200
  )
  const item = table('item')
    .columns({
      id: string(),
      label: string(),
      rank: number(),
      done: boolean(),
      meta: json().optional(),
    })
    .primaryKey('id')
  const clientSchema = createSchema({ tables: [item] })
  const builder = createBuilder(clientSchema)
  const clientQueries = defineQueries({
    itemById: defineQuery(({ args }) => builder.item.where('id', args.id)),
  })
  const transport = installHttpPullTransport({ origin: transportOrigin })
  const zero = new Zero({
    server: transportOrigin,
    userID: 'user-a',
    auth: 'token-user-a',
    schema: clientSchema,
    kvStore: 'mem',
    storageKey: transportNamespace,
  })
  try {
    const goodView = zero.materialize(clientQueries.itemById({ id: 'good' }))
    const badView = zero.materialize(clientQueries.itemById({ id: 'bad' }))
    const complete = new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('healthy query did not complete')),
        5000
      )
      goodView.addListener((data, type) => {
        if (type === 'complete') {
          clearTimeout(timer)
          resolve(data)
        }
      })
    })
    const error = new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('corrupt query did not error')),
        5000
      )
      badView.addListener((_data, type, details) => {
        if (type === 'error') {
          clearTimeout(timer)
          resolve(details)
        }
      })
    })
    const [healthy, fault] = await Promise.all([complete, error])
    assert.deepEqual(
      healthy.map((row) => row.id),
      ['good']
    )
    assert.match(fault.message, /stored value/)
    assert.equal(
      (
        await fetch(`${base}/poison-control/${transportNamespace}`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ repaired: true }),
        })
      ).status,
      200
    )
    await transport.pull()
    const repairedView = zero.materialize(clientQueries.itemById({ id: 'bad' }))
    const repairedRows = await new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('repaired query did not complete')),
        5000
      )
      repairedView.addListener((data, type) => {
        if (type === 'complete') {
          clearTimeout(timer)
          resolve(data)
        }
      })
    })
    assert.equal(repairedRows[0].rank, 7)
    goodView.destroy()
    badView.destroy()
    repairedView.destroy()
  } finally {
    await zero.close()
    transport.uninstall()
  }

  // zero json columns carry JSON values rather than JSON-encoded strings on
  // the wire. prove every JSON kind, including strings that look like encoded
  // numbers/booleans/null/objects, survives Rust ingest, SQLite persistence,
  // and rowsPatch hydration without changing type.
  const jsonNamespace = `json-values-${crypto.randomUUID()}`
  const jsonOrigin = `${base}/${jsonNamespace}`
  const jsonPost = async (body) => {
    const response = await fetch(`${jsonOrigin}/pull`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    return { status: response.status, body: await response.json() }
  }
  const jsonInitial = await jsonPost({
    clientID: 'json-reader',
    clientGroupID: 'json-group',
    cookie: null,
    queries: allItemsQueries,
  })
  assert.equal(jsonInitial.status, 200)
  await fetch(`${base}/json-values-control/${jsonNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: true }),
  })
  const jsonIncremental = await jsonPost({
    clientID: 'json-reader',
    clientGroupID: 'json-group',
    cookie: jsonInitial.body.cookie,
  })
  assert.equal(jsonIncremental.status, 200)
  const expectedJson = [
    { nested: { tags: ['a', 2, true] } },
    [1, 'two', null],
    '42',
    'true',
    'null',
    '{"looks":"encoded"}',
    42.5,
    true,
  ]
  const actualJson = jsonIncremental.body.rowsPatch
    .filter((entry) => entry.op === 'put' && entry.tableName === 'item')
    .sort((a, b) => a.value.id.localeCompare(b.value.id))
    .map((entry) => entry.value.meta)
  assert.deepEqual(actualJson, expectedJson)

  // A feed that stops publishing a table this replica already syncs is a
  // publication misconfiguration, and it is otherwise invisible: the page
  // applies nothing, the trailing cursor marker still advances, and every query
  // keeps answering from the last row that got through. Trip instead of serving
  // a silently frozen replica.
  //
  // An app may also model tables it captures for rollback and never publishes.
  // Those look identical in any one page, so a replica that has never received
  // the table must keep serving.
  const neverPublishedNamespace = `unpublished-never-${crypto.randomUUID()}`
  const neverPublishedOrigin = `${base}/${neverPublishedNamespace}`
  const neverPublishedUpstream = `${base}/upstream/${neverPublishedNamespace}`
  // drop first, then write. the write is what drives ingest, so this replica
  // meets the dropped table without ever having received a row of it.
  await fetch(`${base}/unpublished-control/${neverPublishedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: true }),
  })
  const seededNeverPublished = await fetch(`${neverPublishedUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'never-published-row',
              label: 'captured upstream, never published',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(seededNeverPublished.status, 200)
  // the drop leaves nothing to serve, so the served cookie never moves. what
  // proves the page travelled the ingest path is the replica's upstream cursor
  // reaching the feed head, and a replica that tripped would stop short of it.
  let neverPublishedWatermark = null
  for (let attempt = 0; attempt < 200; attempt++) {
    const neverPublishedPull = await fetch(`${neverPublishedOrigin}/pull`, {
      method: 'POST',
      headers: {
        authorization: 'Bearer token-user-a',
        'content-type': 'application/json',
      },
      body: JSON.stringify({
        clientID: 'unpublished-never-reader',
        clientGroupID: 'unpublished-never-group',
        cookie: null,
      }),
    })
    assert.equal(neverPublishedPull.status, 200)
    const status = await fetch(`${neverPublishedOrigin}/admin/status`, {
      headers: { 'x-admin-key': 'ingest-harness-admin' },
    })
    assert.equal(status.status, 200)
    neverPublishedWatermark = (await status.json()).engine.upstreamWatermark
    if (neverPublishedWatermark === '100') break
    await Bun.sleep(10)
  }
  assert.equal(neverPublishedWatermark, '100')
  await fetch(`${base}/unpublished-control/${neverPublishedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: false }),
  })

  const demotedNamespace = `unpublished-${crypto.randomUUID()}`
  const demotedOrigin = `${base}/${demotedNamespace}`
  const demotedUpstream = `${base}/upstream/${demotedNamespace}`
  const seededDemoted = await fetch(`${demotedUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'demoted-row',
              label: 'published before the bad deploy',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(seededDemoted.status, 200)
  const demotedPull = await fetch(`${demotedOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'demoted-reader',
      clientGroupID: 'demoted-group',
      cookie: null,
    }),
  })
  assert.equal(demotedPull.status, 200)
  await fetch(`${base}/unpublished-control/${demotedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: true }),
  })
  const demotedAfterPull = await fetch(`${demotedOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'demoted-reader',
      clientGroupID: 'demoted-group',
      cookie: null,
    }),
  })
  assert.equal(demotedAfterPull.status, 429)
  assert.equal((await demotedAfterPull.json()).error, 'ingestTableUnpublished')
  await fetch(`${base}/unpublished-control/${demotedNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: false }),
  })

  // A feed that keeps returning changes while the engine cursor no longer
  // advances must trip the ingest breaker instead of hot-looping. Once the
  // bad feed is removed and an admin reopens the circuit, normal pulls recover.
  const runawayNamespace = `runaway-${crypto.randomUUID()}`
  const runawayOrigin = `${base}/${runawayNamespace}`
  const runawayUpstream = `${base}/upstream/${runawayNamespace}`
  const seededRunaway = await fetch(`${runawayUpstream}/api/zero/push`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      clientGroupID: 'upstream',
      mutations: [
        {
          type: 'custom',
          clientID: 'seed',
          id: 1,
          name: 'item.insert',
          args: [
            {
              id: 'runaway-replay',
              label: 'replayed without cursor progress',
              rank: 1,
              done: false,
              meta: null,
            },
          ],
        },
      ],
    }),
  })
  assert.equal(seededRunaway.status, 200)
  await fetch(`${base}/runaway-control/${runawayNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: true }),
  })
  const runawayPull = await fetch(`${runawayOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'runaway-reader',
      clientGroupID: 'runaway-group',
      cookie: null,
    }),
  })
  assert.equal(runawayPull.status, 429)
  assert.equal((await runawayPull.json()).error, 'ingestCursorStalled')

  await fetch(`${base}/runaway-control/${runawayNamespace}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ enabled: false }),
  })
  const reopened = await fetch(`${runawayOrigin}/admin/ingest-breaker`, {
    method: 'POST',
    headers: { 'x-admin-key': 'ingest-harness-admin' },
  })
  assert.equal(reopened.status, 200)
  assert.equal((await reopened.json()).tripped, false)
  const recoveredPull = await fetch(`${runawayOrigin}/pull`, {
    method: 'POST',
    headers: {
      authorization: 'Bearer token-user-a',
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      clientID: 'runaway-reader',
      clientGroupID: 'runaway-group',
      cookie: null,
    }),
  })
  assert.equal(recoveredPull.status, 200)
  console.log('upstream ingest delegated-push harness: PASS')
} finally {
  server.kill()
  await server.exited
}
