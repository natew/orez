import { createApplicationSqlClient } from '../src/cf-do/application-sql.js'
import { createOrezDataWorker } from '../src/cf-do/lite-data-worker.js'
import { orezAppSchema as failureSchema } from './failure-migration.js'
import { orezAppSchema } from './migration.js'

const notificationAttempts = new Map<string, number>()
const dataWorker = createOrezDataWorker({
  name: 'contrast',
  schema: orezAppSchema,
  backup: {
    bucket: (env) => env.BACKUP_FILES,
    inventory: async () => [],
  },
  applicationSqlDidCommit({ instance }) {
    notificationAttempts.set(instance, (notificationAttempts.get(instance) ?? 0) + 1)
  },
})

export class ZeroDO extends dataWorker.ZeroDO {
  resetForProof() {
    this.ctx.abort('snapshot restart proof')
  }
  storageTables() {
    return this.ctx.storage.sql
      .exec(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_cf_%' AND name NOT LIKE '__miniflare_%'"
      )
      .toArray()
      .map((row) => row.name)
  }
  async checkFailedMigration(instance) {
    let error
    const client = this.applicationSqlLocalClient(instance)
    const transaction = client.transaction.bind(client)
    // fail outside the generated migration's compensation, before session commit.
    client.transaction = (compile, work) =>
      transaction(compile, async (tx) => {
        await work(tx)
        throw new Error('intentional migration commit failure')
      })
    try {
      await failureSchema.migrate({ instance, client })
    } catch (caught) {
      error = String(caught)
    }
    return {
      error,
      ledger: this.ctx.storage.sql
        .exec(
          'SELECT id FROM __contrast_cf_migrations WHERE id LIKE ? ORDER BY id',
          '9000_failure/%'
        )
        .toArray(),
      tables: this.ctx.storage.sql
        .exec("SELECT name FROM sqlite_master WHERE name = 'failed_migration'")
        .toArray(),
    }
  }
  async checkCurrentSchema(instance) {
    return orezAppSchema.migrate({
      instance,
      client: this.applicationSqlLocalClient(instance),
    })
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url)
    const [action, namespace] = url.pathname.slice(1).split('/')
    if (!namespace) return new Response('missing namespace', { status: 400 })
    const instance = namespace.startsWith('ns:') ? namespace : 'ns:' + namespace
    if (action === 'backup-proof') {
      const client = dataWorker.applicationSqlClient(env, namespace)
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      await client.exec('CREATE TABLE payload (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec('CREATE TABLE empty_payload (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 8192) INSERT INTO payload SELECT i, printf('%4096s', 'x') FROM n"
      )
      const markerQuery = 'SELECT write_seq FROM _orez_backup_meta WHERE id = 1'
      const beforeMarker = await client.query(markerQuery)
      const budget = () =>
        stub
          .fetch(new Request('https://fixture.invalid/_orez/write-budget'))
          .then((r) => r.json())
      const before = await budget()
      const started = performance.now()
      const snapshot = await env.ZERO_SQL_DO.get(
        env.ZERO_SQL_DO.idFromName(instance)
      ).backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      const copyMs = performance.now() - started
      const after = await budget()
      const afterMarker = await client.query(markerQuery)
      await client.exec("UPDATE payload SET body = 'changed' WHERE id = 1")
      const copied = await client.query(
        'SELECT count(*) AS rows, sum(length(c1)) AS bytes FROM "_orez_bk_' +
          snapshot.id +
          '_payload"'
      )
      const emptyBk = await client.query(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = '_orez_bk_" +
          snapshot.id +
          "_empty_payload'"
      )
      if (emptyBk.length !== 0)
        throw new Error(
          'physical backup snapshot created a copy table for an empty table'
        )
      if (
        !Array.isArray(snapshot.emptyTables) ||
        !snapshot.emptyTables.includes('empty_payload')
      ) {
        throw new Error(
          'physical backup snapshot did not report empty_payload in emptyTables'
        )
      }
      const triggers = await client.query(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name GLOB '_orez_bk_*_payload'"
      )
      await stub.backupSnapshotDrop(snapshot.id)
      snapshot.lease[Symbol.dispose]()
      const dropped = await client.query(
        "SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'"
      )
      const abandoned = await stub.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      abandoned.lease[Symbol.dispose]()
      let residue = []
      const disposalDeadline = Date.now() + 5000
      do {
        residue = await client.query(
          "SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'"
        )
        if (!residue.length) break
        await new Promise((resolve) => setTimeout(resolve, 10))
      } while (Date.now() < disposalDeadline)
      if (residue.length)
        throw new Error('disposed backup lease left snapshot tables behind')
      const old = await stub.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      try {
        await stub.resetForProof()
      } catch {}
      const fresh = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      const freshClient = dataWorker.applicationSqlClient(env, namespace)
      const newer = await fresh.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      if (old.id === newer.id) throw new Error('restart reused a snapshot identity')
      let oldReadRejected = false
      try {
        await freshClient.query('SELECT * FROM "_orez_bk_' + old.id + '_payload" LIMIT 1')
      } catch (error) {
        if (!String(error).includes('no such table: _orez_bk_' + old.id + '_payload'))
          throw error
        oldReadRejected = true
      }
      if (!oldReadRejected) throw new Error('old snapshot read survived restart')
      await fresh.backupSnapshotDrop(old.id)
      const newerRows = await freshClient.query(
        'SELECT count(*) AS rows FROM "_orez_bk_' + newer.id + '_payload"'
      )
      if (newerRows[0].rows !== 8192)
        throw new Error('old cleanup removed the new snapshot')
      await fresh.backupSnapshotDrop(newer.id)
      try {
        old.lease[Symbol.dispose]()
      } catch {}
      newer.lease[Symbol.dispose]()

      // a restore import is namespace maintenance like the export copy: its
      // rows never meter, and a tripped circuit stops application writes but
      // not the restore that recovers the object.
      const freshBudget = () =>
        fresh
          .fetch(new Request('https://fixture.invalid/_orez/write-budget'))
          .then((r) => r.json())
      const admin = { 'x-orez-admin-token': env.OREZ_DO_WRITE_BUDGET_ADMIN_TOKEN }
      const importBefore = await freshBudget()
      await fresh.orezImportBatch([
        { sql: 'CREATE TABLE imported (id INTEGER PRIMARY KEY, body TEXT)' },
        {
          sql: "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2048) INSERT INTO imported SELECT i, 'restored' FROM n",
        },
      ])
      const importAfter = await freshBudget()
      const trip = await fresh.fetch(
        new Request('https://fixture.invalid/_orez/write-budget/trip', {
          method: 'POST',
          headers: admin,
        })
      )
      if (!trip.ok) throw new Error('force trip failed: ' + trip.status)
      await fresh.orezImportBatch([
        { sql: "INSERT INTO imported (id, body) VALUES (0, 'restored while tripped')" },
      ])
      let trippedApplicationWrite = null
      try {
        await freshClient.exec(
          "INSERT INTO imported (id, body) VALUES (-1, 'application')"
        )
      } catch (error) {
        trippedApplicationWrite = String(error)
      }
      const reopen = await fresh.fetch(
        new Request('https://fixture.invalid/_orez/write-budget/reopen', {
          method: 'POST',
          headers: admin,
        })
      )
      if (!reopen.ok) throw new Error('reopen failed: ' + reopen.status)
      const imported = await freshClient.query('SELECT count(*) AS rows FROM imported')

      return Response.json({
        copyMs,
        beforeMarker,
        afterMarker,
        before,
        after,
        copied,
        triggers,
        dropped,
        importBefore,
        importAfter,
        trippedApplicationWrite,
        imported,
      })
    }
    if (action === 'backup-spill-proof') {
      // db size stays ~14.5 MB (under 32 MiB) and row count stays 3500 (under 65,536),
      // so the snapshot begins streaming via source.raw() and spills mid-table once
      // estimated memory crosses 24 MiB (~3,049 rows x ~8.2 KiB).
      const client = dataWorker.applicationSqlClient(env, namespace)
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      await client.exec('CREATE TABLE a_small (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec('CREATE TABLE b_empty (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec('CREATE TABLE c_payload (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec("INSERT INTO a_small VALUES (1, 'ok')")
      await client.exec(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3500) INSERT INTO c_payload SELECT i, printf('%4096s', 'x') FROM n"
      )
      const snapshot = await stub.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      const copiedSmall = await client.query(
        'SELECT count(*) AS rows FROM "_orez_bk_' + snapshot.id + '_a_small"'
      )
      const copiedPayload = await client.query(
        'SELECT count(*) AS rows FROM "_orez_bk_' + snapshot.id + '_c_payload"'
      )
      const firstPage = await snapshot.lease.readPage('c_payload', 0, 2)
      await stub.backupSnapshotDrop(snapshot.id)
      snapshot.lease[Symbol.dispose]()
      const dropped = await client.query(
        "SELECT name FROM sqlite_master WHERE name GLOB '_orez_bk_*'"
      )
      return Response.json({
        inlineRows: snapshot.inlineRows ?? null,
        emptyTables: snapshot.emptyTables ?? [],
        copiedSmall,
        copiedPayload,
        firstPageLen: firstPage.length,
        dropped,
      })
    }
    if (action === 'backup-memory-paged-proof') {
      // ~2 MB DB, ~4.1 MiB estimated (> 1 MiB inline, <= 24 MiB memory): streams from DO
      // memory via lease.readPage with zero SQLite write rows.
      const client = dataWorker.applicationSqlClient(env, namespace)
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      await client.exec('CREATE TABLE payload (id INTEGER PRIMARY KEY, body TEXT)')
      await client.exec('CREATE TABLE empty_t (id INTEGER PRIMARY KEY)')
      await client.exec(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) INSERT INTO payload SELECT i, printf('%1000s', 'y') FROM n"
      )
      const status = () =>
        stub
          .fetch(
            new Request('https://fixture.invalid/_orez/status', {
              headers: { 'x-orez-admin-token': 'migration-cost-admin' },
            })
          )
          .then((r) => r.json())
      const before = await status()
      const snapshot = await stub.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      const afterSnapshot = await status()
      const page1 = await snapshot.lease.readPage('payload', 0, 500)
      const page2 = await snapshot.lease.readPage(
        'payload',
        page1[page1.length - 1].__orez_backup_rowid,
        500
      )
      await stub.backupSnapshotDrop(snapshot.id)
      snapshot.lease[Symbol.dispose]()
      const afterDrop = await status()
      return Response.json({
        inlineRows: snapshot.inlineRows ?? null,
        emptyTables: snapshot.emptyTables ?? [],
        page1Len: page1.length,
        page2Len: page2.length,
        snapshotRowsWritten:
          afterSnapshot.sqlBillingSinceBoot.rowsWritten -
          before.sqlBillingSinceBoot.rowsWritten,
        dropRowsWritten:
          afterDrop.sqlBillingSinceBoot.rowsWritten -
          afterSnapshot.sqlBillingSinceBoot.rowsWritten,
      })
    }
    if (action === 'backup-large-rowid-proof') {
      // 400 consecutive 64-bit integer primary keys above 2^53: spans two 256-row
      // scan pages where numeric _rowid_ cursors would round and drop rows.
      const client = dataWorker.applicationSqlClient(env, namespace)
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      await client.exec('CREATE TABLE snowflake (id INTEGER PRIMARY KEY, seq INTEGER)')
      await client.exec(
        'WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO snowflake SELECT 5178153042999999832 + i, i FROM n'
      )
      const snapshot = await stub.backupSnapshot({
        markerTable: '_orez_backup_meta',
        excludedTables: ['_orez_backup_meta'],
      })
      const rows = snapshot.inlineRows?.snowflake ?? []
      const distinctSeq = new Set(rows.map((tuple) => tuple[1])).size
      await stub.backupSnapshotDrop(snapshot.id)
      snapshot.lease[Symbol.dispose]()
      return Response.json({ count: rows.length, distinctSeq })
    }
    if (action === 'backup-trigger-restore-proof') {
      const sourceNs = namespace
      const targetNs = namespace + '-restored'
      const sourceClient = dataWorker.applicationSqlClient(env, sourceNs)
      await sourceClient.exec("INSERT INTO alpha (id) VALUES ('a1')")
      const beforeSeq = await sourceClient.query(
        "SELECT seq FROM rev WHERE key = 'alpha'"
      )
      const exported = await dataWorker.backupManager.exportNamespace(
        env,
        'ns:' + sourceNs
      )
      const targetInstance = 'ns:' + targetNs
      await dataWorker.backupManager.importNamespace(
        env,
        targetInstance,
        exported.summary.key
      )
      // mirror lite-data-worker's restore handler: re-run application schema after import.
      const targetStub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(targetInstance))
      await targetStub.orezRunApplicationSchema(orezAppSchema.version, targetInstance, {
        force: true,
      })
      const targetClient = dataWorker.applicationSqlClient(env, targetNs)
      const seqAfterRestore = await targetClient.query(
        "SELECT seq FROM rev WHERE key = 'alpha'"
      )
      const triggersAfterRestore = await targetClient.query(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name = 'rev_alpha_insert'"
      )
      await targetClient.exec("INSERT INTO alpha (id) VALUES ('a2')")
      const seqAfterInsert = await targetClient.query(
        "SELECT seq FROM rev WHERE key = 'alpha'"
      )
      return Response.json({
        beforeSeq: Number(beforeSeq[0]?.seq ?? 0),
        seqAfterRestore: Number(seqAfterRestore[0]?.seq ?? 0),
        triggersAfterRestore: triggersAfterRestore.map((r) => r.name),
        seqAfterInsert: Number(seqAfterInsert[0]?.seq ?? 0),
      })
    }
    if (action === 'seed') {
      // a namespace with ledger history but no reconciled schema. application
      // sql over rpc would converge the schema first, so the history lands the
      // way a restore does: straight into the object, past that check.
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      await stub.orezImportBatch([
        {
          sql: 'CREATE TABLE IF NOT EXISTS "__contrast_cf_migrations" (id TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)',
        },
        {
          sql: 'INSERT INTO "__contrast_cf_migrations" (id, applied_at) VALUES (?, ?)',
          params: ['0001_retired/migration.sql:0:previous-hash', 1],
        },
        ...Array.from(
          { length: Number(url.searchParams.get('history') ?? 1000) },
          (_, index) => ({
            sql: 'INSERT INTO "__contrast_cf_migrations" (id, applied_at) VALUES (?, ?)',
            params: ['historical-' + String(index).padStart(4, '0') + ':hash', 1],
          })
        ),
      ])
      notificationAttempts.set(instance, 0)
      return Response.json({ ok: true })
    }
    if (action === 'first-touch') {
      // a never-reconciled namespace reached only by raw application sql
      const client = dataWorker.applicationSqlClient(env, namespace)
      return Response.json(
        await client.query(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('alpha', 'beta') ORDER BY name"
        )
      )
    }
    if (action === 'unprovisioned-read') {
      // a read that declines to provision answers no rows and leaves the
      // namespace without a schema
      const client = createApplicationSqlClient(env.ZERO_SQL_DO, 'ns:' + namespace, {
        provision: false,
      })
      return Response.json(
        await client.query(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('alpha', 'beta') ORDER BY name"
        )
      )
    }
    if (action === 'storage-tables') {
      // raw storage of the named object, read without any admission
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName('ns:' + namespace))
      return Response.json(await stub.storageTables())
    }
    if (action === 'migrate') {
      const result = await dataWorker.ensureNamespaceSchema(env, namespace, {
        force: true,
      })
      return Response.json(result)
    }
    if (action === 'failed-migration') {
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      return Response.json(await stub.checkFailedMigration(instance))
    }
    if (action === 'current-check') {
      const stub = env.ZERO_SQL_DO.get(env.ZERO_SQL_DO.idFromName(instance))
      return Response.json(await stub.checkCurrentSchema(instance))
    }
    if (action === 'status') {
      return dataWorker.fetch(
        new Request('https://fixture.invalid/' + namespace + '/_orez/status', {
          headers: { 'x-orez-admin-token': 'migration-cost-admin' },
        }),
        env,
        ctx
      )
    }
    if (action === 'observe') {
      const client = dataWorker.applicationSqlClient(env, namespace)
      const [tables, ledger] = await Promise.all([
        client.query(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('alpha', 'beta') ORDER BY name"
        ),
        client.query('SELECT COUNT(*) AS count FROM "__contrast_cf_migrations"'),
      ])
      return Response.json({
        tables,
        ledger: Number(ledger[0]?.count ?? 0),
        callbacks: notificationAttempts.get(instance) ?? 0,
      })
    }
    return new Response('not found', { status: 404 })
  },
}
