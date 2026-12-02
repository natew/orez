# limesync data

makes [zero](https://zero.rocicorp.dev) really simple to use.

it's what we use for our [takeout stack](https://takeout.tamagui.dev).

## what it does

limesync tries to bring Rails-like structure and DRY code to Zero + React.

it runs on limesync's Zero client, which syncs with limesync's own engine over
HTTP pull and push.

it provides a few things:

- **generation** - cli with watch and generate commands
- **queries** - convert plain TS query functions into validated synced queries
- **mutations** - simply create CRUD mutations with permissions
- **drizzle-zero** - derive zero schema + relationships from your drizzle schema
- **permissions** - `serverWhere` for simple query-based permissions

plus various hooks and helpers for react integration.

each namespace is either one file exporting its queries and mutations, or a
folder with `queries.ts` and `mutations.ts`. queries use the `query` builder
(`zql` remains as an alias for existing apps).

## one apps

Export your `one/data` schema as `schema` from `data/schema.ts` and add
`limesync()` from `limesync/data/bun` to `bun.plugins` in `one.config.ts`.
The plugin discovers queries and mutations under `data/` and projects one schema
into three layers:

- **Server DDL (`private` + `public`):** server SQLite tables and migrations via `snapshot(schema)`.
- **Sync wire schema (`public` only):** synced tables, named queries, and permissioned mutations.
- **Local client tables (`local` only):** device-persisted (`table(...).local()`, default `persistence: 'device'`) or RAM-only (`table(...).local({ persistence: 'memory' })`) tables that never cross the network and survive sync cache resets.

Import `app` from `limesync:app` and render `<DataProvider app={app} local={{ storageKey: 'my-app' }}>`
from `limesync/data`. The provider and `app.client` share a client.
On the server import `app` from `limesync:app/server` and export the
handler returned by `createDataServer` from `limesync/data/server`.
Pass the app's `authData(request)` function, namespace executor and wake secret.
If an embedded host already serves the sync endpoints, use its origin on
the provider.

For a One app that delegates its API to a package, pass `{ serverRoutes: true }`
to `limesync()`. The plugin loads the generated server app with each `+api`
route. The package can call `getDataServerApp()` from `limesync/data/server`
during a request to read `{ app, sourceSchema }`. Hosts that evaluate the modules
themselves boot the registry by evaluating `limesync:app/server` first.

## local tables (device and memory)

Declare local-only tables right beside synced tables in `data/schema.ts` using
`one/data`:

```ts
import { createSchema, string, table } from 'one/data'

export const schema = createSchema({
  tables: [
    table('post').public().columns({ id: string(), title: string() }).primaryKey('id'),
    table('draft').local().columns({ id: string(), body: string() }).primaryKey('id'),
    table('uiFilter')
      .local({ persistence: 'memory' })
      .columns({ id: string(), query: string() })
      .primaryKey('id'),
  ],
})
```

Local tables boot independently of auth and network, work with no server at all,
and are untouched by `clearSyncClientData()`. Query them with the same `query`
builder and `useQuery`, and write through `app.client.mutate` or atomic
`app.client.transaction`:

```tsx
import { query } from 'limesync/data'
import { app } from 'limesync:app'

const [draft] = app.client.useQuery(query.draft.where('id', sessionId).one())

await app.client.mutate.draft.upsert({ id: sessionId, body: text })

await app.client.transaction(async (tx) => {
  const existing = await tx.run(query.draft.where('id', sessionId).one())
  await tx.mutate.draft.upsert({ id: sessionId, body: existing?.body ?? text })
})
```

### platform local persistence (zero boilerplate)

`limesync/data/local-persistence` selects the device persistence adapter by
package export condition with no runtime fallback chain:

- **One native (`one-native`):** shared `One.Database` WAL SQLite under
  `Documents/SQLite/` (`Database.openAsync` on iOS). Import native-only
  synchronous boot helpers (`readLocalTableRowsSync`, `deleteLocalTableRowsSync`)
  from `limesync/data/local-persistence/native` for zero-flash frame-1 shell restore.
- **Browser / WebKit (`browser` / `default`):** isolated IndexedDB
  (`limesync-local-<storageKey>`) with built-in cross-tab `navigator.locks`,
  `BroadcastChannel` peer invalidation, and bounded revision-conflict rebase
  retry (up to 6 retries). Keep `transaction(work)` callbacks idempotent so a
  rebased replay is safe.
- **Bun host (`bun`):** `bun:sqlite` WAL file inside `options.directory` or
  `process.env.LIMESYNC_LOCAL_DIR`. Headless Bun/Node runtimes with no
  configured directory fail loud instead of silently dropping to RAM.

`<DataProvider local={{ storageKey }}>` calls `createLocalPersistence(storageKey)`
automatically when no custom `local.persistence` adapter is passed.

One can build the virtual modules in memory. To use their types in an editor
or load them from scripts or a worker bundler, run `limesync prepare`
and add these mappings to `compilerOptions.paths` in `tsconfig.json`.

```json
{
  "limesync:app": ["./node_modules/.limesync-data/app/app.ts"],
  "limesync:app/server": ["./node_modules/.limesync-data/app/app-server.ts"]
}
```

Run prepare again after a data source change when using those standalone tools.
For generic module types without a cache, include `limesync/data/virtual`
in `compilerOptions.types` instead.

## queries

write plain functions. they become synced queries automatically.

```ts
// src/data/notification/queries.ts
import { zql, serverWhere } from 'limesync/data'

const permission = serverWhere('notification', (q, auth) => {
  return q.cmp('userId', auth?.id || '')
})

export const latestNotifications = (props: { userId: string; serverId: string }) => {
  return zql.notification
    .where(permission)
    .where('userId', props.userId)
    .where('serverId', props.serverId)
    .orderBy('createdAt', 'desc')
    .limit(20)
}
```

zql is just the normal Zero query builder based on your typed schema.

use them:

```tsx
const [data, state] = useQuery(latestNotifications, { userId, serverId })
```

the function name becomes the query name. `useQuery` detects plain functions,
creates a cached `SyncedQuery` per function, and calls it with your params.

query params and filter values must be JSON. limesync rejects a function or other
non-JSON value before subscribing, with the query name and argument path in the
error, for example `Query 'notification.latestNotifications' argument
'params.serverId' must be JSON: function`. optional object properties may be
`undefined` and are omitted, following Zero's JSON contract. other queries on the
connection keep syncing.

### query permissions

define permissions inline using `serverWhere()`:

```ts
const permission = serverWhere('channel', (q, auth) => {
  if (auth?.role === 'admin') return true

  return q.and(
    q.cmp('deleted', '!=', true),
    q.or(
      q.cmp('private', false),
      q.exists('role', (r) => r.whereExists('member', (m) => m.where('id', auth?.id)))
    )
  )
})
```

then use in queries:

```ts
export const channelById = (props: { channelId: string }) => {
  return zql.channel.where(permission).where('id', props.channelId).one()
}
```

permissions execute server-side only. on the client they automatically pass. the
`serverWhere()` helper automatically accesses auth data via `getAuth()` so you don't need to pass it manually.

## mutations

mutations co-locate permissions and mutation handlers in one file. schema is
derived from drizzle — no need to define it here.

```ts
// src/data/message/mutations.ts
import { ensureLoggedIn, mutations, serverWhere } from 'limesync/data'

const permissions = serverWhere('message', (q, auth) => {
  return q.cmp('authorId', auth?.id || '')
})

// pass table name as string — types are inferred from schema
export const mutate = mutations('message', permissions, {
  async send(
    ctx,
    props: { id: string; content: string; channelId: string; createdAt: number }
  ) {
    const auth = ensureLoggedIn()

    await ctx.tx.mutate.message.insert({
      id: props.id,
      content: props.content,
      channelId: props.channelId,
      authorId: auth.id,
      createdAt: props.createdAt,
    })
    await ctx.can(permissions, props.id)

    if (ctx.server) {
      ctx.server.enqueueTask(async () => {
        await ctx.server.actions.sendNotification(props)
      })
    }
  },
})
```

call mutations from react:

```tsx
await zero.mutate.message.send({
  id: randomId(),
  content: 'hello',
  channelId: 'ch-1',
  createdAt: Date.now(),
})
```

the second argument (`permissions`) enables auto-generated crud that checks
permissions:

```tsx
zero.mutate.message.insert(message)
zero.mutate.message.update(message)
zero.mutate.message.delete(message)
zero.mutate.message.upsert(message)
```

generated inserts check the resulting row; deletes check the existing row.
updates check both. upsert checks an existing row before writing and checks the
result afterward, so changing ownership cannot bypass the permission. rejected
writes roll back. these checks use the server binding even when it runs in a
browser; optimistic client writes leave authorization to the server.

if you define `insert`, `upsert`, `update`, or `delete` in the third argument,
that handler replaces the generated operation completely. limesync does not add
an automatic permission check or write. validate however the handler needs to;
`ctx.can()` is available for query-based permissions, but any thrown error
rejects and rolls back the transaction. when using `ctx.can()`, check before an
update or delete, and after an update if the resulting row must remain allowed.
for an insert, write first and then check so the permission query can see the new row. a custom handler can no-op with a normal `return`.

## permissions

limesync's permissions system is optional - you can implement your own
permission logic however you like. `serverWhere()` is a light helper for
RLS-style permissions that automatically integrate with queries and mutations.

permissions use the `serverWhere()` helper to create Zero `ExpressionBuilder`
conditions:

```ts
export const permissions = serverWhere('channel', (q, auth) => {
  if (auth?.role === 'admin') return true

  return q.or(
    q.cmp('public', true),
    q.exists('members', (m) => m.where('userId', auth?.id))
  )
})
```

the `serverWhere()` helper automatically gets auth data via `getAuth()`, so you don't manually pass it. permissions only execute
server-side - on the client they automatically pass.

**for queries:** define permissions inline as a constant in query files:

```ts
// src/data/channel/queries.ts
const permission = serverWhere('channel', (q, auth) => {
  return q.cmp('userId', auth?.id || '')
})

export const myChannels = () => {
  return zql.channel.where(permission)
}
```

**for mutations:** define permissions in mutation files for CRUD operations:

```ts
// src/data/message/mutations.ts
const permissions = serverWhere('message', (q, auth) => {
  return q.cmp('authorId', auth?.id || '')
})
```

built-in CRUD mutations automatically apply them. custom mutations, including
CRUD overrides, own their validation. they can use `can()` for query-based
permissions or throw from any other validation:

```ts
await ctx.can(permissions, messageId)
```

automatic CRUD is enabled by default. To expose only your declared handlers, pass
`{ crud: false }` as the fourth argument. Permissions stay registered for
`usePermission()` and custom handlers can still call `ctx.can()`:

```ts
export const mutate = mutations(
  'message',
  permissions,
  {
    markRead: async (ctx, input: { id: string }) => {
      await ctx.can(permissions, input)
      await ctx.tx.mutate.message.update({ id: input.id, isRead: true })
    },
  },
  { crud: false }
)
```

this registers only `markRead`. You can also explicitly declare an `insert`,
`update`, `delete`, or `upsert` handler with automatic CRUD disabled. Changing
this option during hot reload removes omitted CRUD handlers from the existing
mutation proxy.

check permissions in React with `usePermission()`:

```tsx
const canEdit = usePermission('message', messageId)
```

### composable query partials

for complex or reusable query logic, create partials in a `where/` directory.
use `serverWhere` without a table name to create partials that work across
multiple tables:

```ts
// src/data/where/server.ts
import { serverWhere } from 'limesync/data'

type RelatedToServer = 'role' | 'channel' | 'message'

export const hasServerAdminPermission = serverWhere<RelatedToServer>((_, auth) =>
  _.exists('server', (q) =>
    q.whereExists('role', (r) =>
      r
        .where('canAdmin', true)
        .whereExists('member', (m) => m.where('id', auth?.id || ''))
    )
  )
)

export const hasServerReadPermission = serverWhere<RelatedToServer>((_, auth) =>
  _.exists('server', (q) =>
    q.where((_) =>
      _.or(
        _.cmp('private', false),
        _.exists('member', (m) => m.where('id', auth?.id || ''))
      )
    )
  )
)
```

then compose them in other permissions:

```ts
// src/data/where/channel.ts
import { serverWhere } from 'limesync/data'
import { hasServerAdminPermission, hasServerReadPermission } from './server'

type RelatedToChannel = 'message' | 'pin' | 'channelTopic'

const hasChannelRole = serverWhere<RelatedToChannel>((_, auth) =>
  _.exists('channel', (q) =>
    q.whereExists('role', (r) =>
      r.whereExists('member', (m) => m.where('id', auth?.id || ''))
    )
  )
)

export const hasChannelReadPermission = serverWhere<RelatedToChannel>((_, auth) => {
  const isServerMember = hasServerReadPermission(_, auth)
  const isChannelMember = hasChannelRole(_, auth)
  const isAdmin = hasServerAdminPermission(_, auth)

  return _.or(isServerMember, isChannelMember, isAdmin)
})
```

use in queries:

```ts
import { hasChannelReadPermission } from '../where/channel'

export const channelMessages = (props: { channelId: string }) => {
  return zql.message.where(hasChannelReadPermission).where('channelId', props.channelId)
}
```

## generation

limesync auto-generates glue files that wire up your mutations, queries, and types.

### vite plugin (recommended)

the vite plugin handles generation and HMR automatically:

```ts
// vite.config.ts
import { onZeroPlugin } from 'limesync/data/vite'

export default {
  plugins: [
    onZeroPlugin(),
    // ... other plugins
  ],
}
```

**features:**

- generates on dev server start
- watches for mutation/query changes and regenerates
- enables HMR for mutations (no page reload when editing mutation files)
- generates before production builds

**options:**

```ts
onZeroPlugin({
  // path to data directory (default: 'src/data')
  dir: 'src/data',

  // optional generation-only project, relative to the vite root
  tsconfig: 'tsconfig.data.json',

  // additional paths to apply HMR fix to
  hmrInclude: ['/src/zero/'],

  // disable generation (HMR only)
  disableGenerate: false,
})
```

Generation needs TypeScript's type checker to resolve imported and ambient argument
types. In large applications, use a separate project extending the application's
tsconfig with `include` limited to the data directory, database directory, and the
ambient declaration files those sources need. Imported dependencies are still
resolved normally. This changes only generation; the application keeps its usual
typecheck project. The native compiler closes after generation, including in watch
mode. The CLI accepts the same project with `limesync generate --tsconfig
tsconfig.data.json`.

### cli (alternative)

if you prefer CLI over the vite plugin:

**`limesync generate [dir]`**

generates all files needed to connect your mutations and queries:

- `schema.ts` - zero schema derived from drizzle via drizzle-zero (tables +
  relationships)
- `models.ts` - aggregates all mutation files into a single import
- `aggregates.ts` - compiles every namespace's aggregate declarations into one set
- `types.ts` - typescript types derived from the schema
- `syncedQueries.ts` - generates synced query definitions with valibot
  validators
- `syncedMutations.ts` - generates valibot validators for mutation args
  (auto-validation on server)

**options:**

- `dir` - base directory containing namespace files/folders (default: `src/data`)
- `--watch` - watch for changes and regenerate automatically
- `--after` - command to run after generation completes; successful output changes are included in the cache
- `--force` - ignore cached inputs and regenerate all outputs

generation reuses completed output only after hashing current data inputs, freshly
resolved compiler dependencies, layout metadata, and the output files themselves.
a cache hit skips source AST decoding and parsing. changed imports, config, or
generated bytes still trigger generation; `--force` always does.

**examples:**

```bash
# generate once
bun limesync generate

# generate and watch
bun limesync generate --watch

# custom directory
bun limesync generate ./app/data

# run linter after generation
bun limesync generate --after "bun lint:fix"

# regenerate after upgrading schema or type dependencies
bun limesync generate --force
```

**types.ts:**

```ts
import type { Row } from 'limesync/zero'
import type { schema } from './schema'

type Tables = typeof schema.tables

export type Channel = Row<Tables['channel']>
export type ChannelUpdate = Partial<Channel> & Pick<Channel, 'id'>
```

**syncedQueries.ts:**

```ts
import * as v from 'valibot'
import { syncedQuery } from 'limesync/zero'
import * as messageQueries from '../message/queries'

export const latestMessages = syncedQuery(
  'latestMessages',
  v.parser(
    v.tuple([
      v.object({
        channelId: v.string(),
        limit: v.optional(v.number()),
      }),
    ])
  ),
  (arg) => {
    return messageQueries.latestMessages(arg)
  }
)
```

### how it works

the generator:

1. discovers namespace files and folders, plus explicit multi-instance config
2. derives each instance's related-table closure, mutation support tables, and scope
3. parses TypeScript AST to extract parameter types
4. converts types to valibot schemas
5. wraps query functions in `syncedQuery()` with validators
6. extracts mutation handler param types using the TS type checker (resolves
   imports, aliases, and cross-file references)
7. generates `syncedMutations.ts` with valibot validators for mutation args

when `database/schema.ts` sits next to the data directory, `limesync generate`
also writes `generated/drizzleSchema.ts` (membership-filtered drizzle tables
and relations) and `generated/schema.ts` (the drizzle-zero-sqlite Zero schema).
do not keep a project-local `generate-zero-schema.ts` wrapper.

exports named `permission` are automatically skipped during query generation.

### drizzle-zero integration

limesync derives the Zero schema from your drizzle sqlite tables. drizzle remains
the single source of truth. `limesync generate` writes both generated files;
`database/schema.ts` and `database/relations.ts` are the inputs.

`allTables` includes synced tables plus fileless tables reached through static
`tx.mutate.<table>` and `tx.query.<table>` accesses in mutation modules and their
local helpers. these support tables type server pushes but do not become client
query namespaces or part of `syncTables`. the generated drizzle input filters out
relations whose source or target is outside `allTables`.

the generated file uses zero's `table()` builder and `relationships()` function,
giving full type inference for zql queries including nested `.related()` calls.

mutations then reference tables by name:

```ts
export const mutate = mutations('post', permissions, { ... })
```

the `mutations()` string overload derives insert/update/delete types from the
global schema type — no need to import table builders.

## setup

```tsx
import { createZeroClient } from 'limesync/data'
import { schema } from '~/data/generated/schema'
import { models } from '~/data/generated/models'
import { aggregates } from '~/data/generated/aggregates'
import * as groupedQueries from '~/data/generated/groupedQueries'

export const { ProvideZero, useQuery, zero, usePermission } = createZeroClient({
  schema,
  models,
  groupedQueries,
  aggregates,
})
```

`ProvideZero` creates the client during its own render, so descendants get a
live instance in their FIRST render — `zero.query`, `zero.preload`, and a
`transport` all work without waiting for an effect. that matters in any host
where passive effects are delayed or never flush. the exception is a server
runtime, where `ProvideZero` creates nothing and descendants get the inert stub
with every `useQuery` returning its empty shape.

Pass `zero={readyInstance}` to supply a client opened by an asynchronous host.
The provider publishes that instance before descendants render and preserves
the caller's ownership: replacing it or unmounting does not close it. A new
instance object replaces the prior instance even when both have the same durable
client ID. Keep the provider disabled while opening the client, then pass the
ready instance and enable it. The caller configures its transport and recovery;
do not pass `transport` alongside `zero`.

the client remains cached across provider unmounts so route transitions do not
close a live connection. the cache also remembers the bearer token used by that
instance. when a provider remounts with a different token but the same client
identity, `ProvideZero` reconnects that cached instance with the new token. a
logout that disables the provider and removes auth retires the authenticated
instance instead of allowing a later sign-in to revive its closed connection.

`useDataProviderGeneration()` returns an opaque generation for the exact live
sync instance and `null` while the provider is disabled or rendering on the
server. It changes in the same render that replaces the instance, including an
in-place `remint()`. `generation.isCurrent()` stays tied to that instance after
a late callback resumes, and becomes false when the instance is replaced,
disabled, or its provider unmounts. Descendants can use the identity and current
check to fence provider-bound work before resolving the module-level mutation
facade.

### persistent local cache

`createSyncKvStore()` from `limesync/data/kv-store` returns the sync cache each
platform keeps: IndexedDB on web (memory during a server render), `One.Database`
SQLite on `one-native`, and op-sqlite on React Native. Pass it as the `kvStore`
prop; without it the sync client stays in memory.

```tsx
import { createSyncKvStore } from 'limesync/data/kv-store'

const kvStore = useMemo(() => createSyncKvStore(), [])
<DataProvider app={app} kvStore={kvStore} … />
```

### multiple client instances

one page can run several zero clients (e.g. a global control-plane instance
plus a per-project instance with its own storage key and sync url). add one
`data.config.ts` at the data root. every instance is explicit; its `dir`
defaults to the instance key and otherwise resolves relative to the config file.

```ts
// src/data/data.config.ts
import { defineConfig } from 'limesync/data'

export default defineConfig({
  instances: {
    default: { dir: '.', supportTables: ['accountRepo', 'usageLedger'] },
    project: { dir: './project-data', scope: 'projectId' },
  },
})
```

single-instance applications omit the config and keep namespaces directly in
the data root. multi-instance applications may keep those root namespaces by
declaring an instance with `dir: '.'`; nested instance directories remain
independently owned. `instance.ts` and `defineInstance` were removed.

an instance can include package namespaces alongside its local namespaces:

```ts
export default defineConfig({
  instances: {
    app: { dir: '.', include: ['@example/account/profile'] },
    usr: { dir: false, scope: 'userId', include: ['@example/account/preferences'] },
  },
})
```

each `include` entry is a literal package subpath exported as a single TypeScript
source file. its final segment names the namespace. queries and mutations use
the same exports as a local single-file namespace. a package can export One
table builders beside its queries and mutations, and the app passes those
builders to its `createSchema` table list. generation checks the package's table
columns and query reach against the receiving instance. virtual hosts supply
those same source files to `generateLite` through `namespaceSources`.

generation auto-discovers the config. the cli also accepts its explicit path:

```sh
limesync generate ./src/data/data.config.ts
```

generation derives each instance's queries, models, support tables, and
sync-table closure and rejects missing or multiply claimed directories,
duplicate namespaces, missing scope columns, and cross-instance reach.

```tsx
import { createDataClients } from 'limesync/data/multi'
import { instances, localSchema } from 'limesync:app'

const clients = createDataClients(instances, { inner: 'project', localSchema })
const control = clients.clients.control
const project = clients.clients.project
const ProvideControl = clients.providers.control
const ProvideProject = clients.providers.project

// useQuery/run/preload/getQuery dispatch by query fn namespace (or local table),
// mutate.<namespace> dispatches by model or local table, and the mutation
// lifecycle helpers dispatch to the instance that issued the mutation
export const {
  useQuery,
  mutate,
  transaction,
  localStore,
  events,
  run,
  preload,
  getQuery,
  awaitMutationClient,
  awaitMutationServer,
  drainBackgroundMutations,
  enqueueBackgroundMutation,
} = clients.combined
;<ProvideControl cacheURL={controlUrl} userID={user.id}>
  <ProvideProject
    cacheURL={projectUrl}
    userID={`${user.id}:${projectId}`}
    local={{ storageKey: 'my-app' }}
  >
    <App />
  </ProvideProject>
</ProvideControl>
```

constraints:

- each instance needs its own client-group identity (separate `userID` /
  storage key / cache url) — never swap the backing namespace under a live
  instance.
- single-instance apps can keep using plain `createZeroClient`.
- name the innermost provider with `inner`, independent of manifest key order.
  give the INNER slot to the instance owning the bulk of the subscriptions —
  inner queries use zero-react's native context path. outer instances use the
  direct adapter on their own mounted zero, so keep those instances on bounded,
  low-fanout queries (current user, settings, directories).
- a mutator may only read/write tables owned by its own instance. its
  transaction runs on that instance alone; cross-instance writes are not
  detectable at registration and will silently miss the other store.
- take `enqueueBackgroundMutation` from `clients.combined`. a per-instance queue
  gives the app a second serial queue with its own coalescing map, so same-key
  writes stop superseding each other across instances.
- omitting `instanceName` keeps the exact single-instance behavior.

### server validation hooks

add custom validation for all queries and mutations:

```ts
export const zeroBindings = createZeroServerBindings({
  schema,
  models,
  queries: syncedQueries,
  createServerActions: () => ({ ... }),

  // validate all queries before execution (must be sync, throw to reject)
  validateQuery({ authData, queryName, params }) {
    if (queryName === 'adminOnlyQuery' && authData?.role !== 'admin') {
      throw new Error('admin only')
    }
  },

  // validate all mutations before execution (can be async)
  async validateMutation({ authData, tableName, mutatorName, args }) {
    if (tableName === 'user' && mutatorName === 'delete') {
      await auditLog('user.delete', authData, args)
    }
  },

  // admin role bypass for permissions (default: 'all')
  // - 'all': admin bypasses both query and mutation permissions
  // - 'queries': admin bypasses only query permissions
  // - 'mutations': admin bypasses only mutation permissions
  // - 'off': no admin bypass, normal permission checks apply
  defaultAllowAdminRole: 'all',

})
```

### mutation arg validation

limesync can auto-generate valibot validators for all mutation arguments. the
generator uses the TypeScript type checker to deeply resolve param types -
including imported types, aliases, and cross-file references - then converts them
to valibot schemas.

pass the generated `mutationValidators` to `createZeroServerBindings`:

```ts
import { mutationValidators } from '~/data/generated/syncedMutations'

export const zeroBindings = createZeroServerBindings({
  // ...
  mutations: mutationValidators,
})
```

this auto-validates args before every mutation runs. for a model like:

```ts
export const mutate = mutations('message', permissions, {
  async send(ctx, props: { content: string; channelId: string }) {
    // ...
  },
})
```

the generator produces validators for both the CRUD operations (derived from the
schema columns) and custom mutations (derived from handler param types). if
validation fails, the mutation throws before executing.

the generated `syncedMutations.ts` looks like:

```ts
import * as v from 'valibot'

export const mutationValidators = {
  message: {
    insert: v.object({ id: v.string(), content: v.string(), ... }),
    update: v.object({ id: v.string(), content: v.optional(v.string()), ... }),
    delete: v.object({ id: v.string() }),
    send: v.object({ content: v.string(), channelId: v.string() }),
  },
}
```

validation runs before the `validateMutation` hook, so both layers stack:
valibot validates shape/types, then your custom hook can add business logic.

type augmentation:

```ts
// src/zero/types.ts
import type { schema } from '~/data/schema'
import type { AuthData } from './auth'

declare module 'limesync/data' {
  interface Config {
    schema: typeof schema
    authData: AuthData
  }
}
```

## mutation context

every mutation receives `MutatorContext` as first argument:

```ts
type MutatorContext = {
  tx: Transaction // database transaction
  authData: AuthData | null // current user
  environment: 'server' | 'client' // where executing
  can: (where, obj) => Promise<void> // permission checker
  server?: {
    actions: ServerActions // async server functions
    enqueueTask(task: AsyncTask, opts?: { barrier?: boolean }): void
    enqueueAction(action: AsyncAction, opts?: { barrier?: boolean }): void
  }
}
```

use it:

```ts
export const mutate = mutations('message', permissions, {
  async archive(ctx, { messageId }) {
    await ctx.can(permissions, messageId)
    await ctx.tx.mutate.message.update({ id: messageId, archived: true })

    ctx.server?.enqueueTask(async () => {
      await ctx.server.actions.indexForSearch(messageId)

      // zeroServer.mutate works here too - authData is auto-inherited
      await zeroServer.mutate.activity.insert({
        id: randomId(),
        type: 'archive',
        messageId,
      })
    })
  },
})
```

`enqueueTask()` runs after the transaction commits and does not block the push
response by default. Pass `{ barrier: true }` only when the client's next writes
depend on the effect, such as provisioning a namespace before the client writes
through a new Zero instance.

### typed async actions

for effects that may need to cross a worker or service-binding boundary, augment
`Config.asyncAction` with a discriminated union and configure one executor on the
server bindings:

```ts
type AppAction =
  | { type: 'project.provisionNamespace'; projectId: string; userId: string }
  | { type: 'project.invalidateAccess'; projectId: string }

declare module 'limesync/data' {
  interface Config {
    asyncAction: AppAction
  }
}

const zeroBindings = createZeroServerBindings({
  schema,
  models,
  createServerActions,
  actions: {
    execute: executeAppAction,
    // when this runtime cannot execute app effects locally, inject a remote
    // dispatcher. it becomes the only route; a failure never runs locally too.
    dispatchRemote,
  },
})
```

mutators call `ctx.server?.enqueueAction(action, { barrier })`. limesync schedules
it through the same post-commit task mechanism as `enqueueTask`, preserving the
barrier and auth scope without a global dispatcher.

### awaiting and queueing mutations

each `createZeroClient` result owns settlement helpers and one serial background
queue:

```ts
await client.awaitMutationClient(client.zero.mutate.note.update(note), 'save note')
await client.awaitMutationServer(client.zero.mutate.note.insert(note), 'create note')

void client.enqueueBackgroundMutation(
  'stream note',
  () => client.zero.mutate.note.update(note),
  { coalesceKey: `note:${note.id}` }
)
const drain = await client.drainBackgroundMutations({ timeoutMs: 30_000 })
```

the queue settles the client commit by default; use `settle: 'server'` only when
later work requires the authoritative server row. same-key work that has not
started is superseded by the newest write. recovery and instance replacement
fence queued and in-flight work internally. direct settlement rejects with
`StaleGenerationError`; the best-effort background queue drops that condition
quietly. `MutationTimeoutError`, `MutationResultError`, and
`mutationErrorMessage()` expose typed failure details.

`drainBackgroundMutations()` boundedly waits for the serial queue and the server
acknowledgements of client-settled writes that are still in flight. it returns
any server errors, timeout state, and pending counts instead of throwing, so a
failed write cannot cancel teardown. passive observation of a client-settled
write never enters the acknowledgement-timeout recovery counter or reconnects
the client. call it after stopping the producers and before releasing an
authorization claim or disposing the client that those writes need.

`combineZeroClients` exposes the same helpers across every instance: one
serial queue with one coalescing map, and each mutation fenced by the instance
that issued it. `awaitMutationClient` / `awaitMutationServer` settle a mutation
on the instance that issued it no matter which client you call them on; take
`enqueueBackgroundMutation` from `clients.combined` so the app keeps ONE queue
and one coalescing map instead of one per instance.

a queued write is pinned to the generation its instance was on when it was
queued, so an instance replaced in the meantime refuses that write instead of
replaying it onto its replacement. **the pin covers the synchronous window in
which `create()` calls `zero.mutate`.** a `create()` that awaits first — a
read-then-write — is outside it: that write goes to whichever instance is live
when it fires, exactly like a direct call, and is still acknowledged by the
instance that issued it. keep read-modify-write inside the mutator (`tx.run` in
the same transaction) and the queued write stays pinned.

## getAuth

`getAuth()` returns the current user's auth data. works inside both queries and
mutations:

```ts
import { getAuth } from 'limesync/data'

const auth = getAuth() // AuthData | null
```

it resolves auth from whichever context is active — mutation context, query
context, or client-side global. most of the time you won't need this directly
since `serverWhere()` passes auth to your callback automatically. use `getAuth()`
when you need auth data outside of those callbacks, like in a shared utility.

### ensureAuth

`ensureAuth()` is the same as `getAuth()` but throws if the user is not
authenticated instead of returning null:

```ts
import { ensureAuth } from 'limesync/data'

const auth = ensureAuth() // AuthData (throws if not authenticated)
```

## recovery

limesync self-heals a client whose local sync state is lost or rejected. this is
**on by default** — a consumer that passes nothing gets the full behavior. the
hooks below let you compose ONE extra behavior (gate the reload, reload
natively, drop a benign log, refresh auth) without re-implementing the stack.

### what's on by default

`ProvideZero` installs Zero's `onUpdateNeeded` / `onClientStateNotFound` and a
log sink that watches for the fatal store-loss / desync signatures. on a match it
drops the affected instance's local store and reloads the page ONCE. this covers:

- **update-needed** — `SchemaVersionNotSupported` (drops local state, the rows
  are now incompatible), `NewClientGroup` / `VersionNotSupported` (reload
  without dropping, so a sibling tab's shared IndexedDB survives).
- **client-state-not-found** — the store is unusable; drop it and reload.
- **log-only fatals** — `Expected IndexedDB not found`, native sqlite
  `This statement has been finalized`, and repeated `Store is closed`.
- **the mutation/connection desync class** — `sent mutation ID … but expected`,
  `oooMutation`, `already processed`, `InvalidConnectionRequestBaseCookie` /
  `…LastMutationID`, `ClientNotFound`, `connection userID mismatch`. these
  surface only through the error log, so the log sink recovers on them too.

two consecutive server acknowledgement timeouts reconstruct the client in place
without deleting local state or reloading the page. one timeout remains a normal
slow-server failure. configure the threshold with
`serverAckTimeoutRecoveryThreshold` on `createZeroClient`.

### the hooks (all optional props on `ProvideZero`)

- **`scheduleReload?: (ctx) => void`** — take over WHEN/HOW the recovery reload
  happens. `ctx = { reason, reasonKey, dropLocalState, performReload }`. the
  default is an immediate reload; inject this to gate it (only reload when the
  user is on a safe surface), show a countdown toast, or reload natively —
  then call `ctx.performReload()` to run the real deletes-then-reload work. the
  store delete is deferred until `performReload` runs, so a gated reload never
  leaves the app on an already-deleted store. `performReload` is idempotent.

  ```tsx
  // native (expo): reload the bundle instead of location.reload()
  <ProvideZero
    scheduleReload={(ctx) => {
      void ctx
        .performReload()
        .then(() => Updates.reloadAsync())
        .catch(() => DevSettings.reload())
    }}
    …
  />
  ```

- **`beforeReload?: () => Promise<void>`** — awaited right before the reload
  (e.g. wait for the dev origin to come back so the reload doesn't hit a
  restarting server). composes with `scheduleReload`.

- **`benignLogPatterns?: readonly (string | RegExp)[]`**: classified recovery
  logs matching one of these patterns remain benign. a client transport can
  provide its own patterns through `transport.logClassifications.benign`; app and
  transport patterns are combined. the log still reaches the sink.

- **`refreshAuth?: () => Promise<string | undefined>`** — called when the
  connection enters `needs-auth` (an expired token). return a fresh token and
  limesync reconnects in place — no reload. the token must differ from the active
  token; an unchanged or absent token leaves the client parked. after three
  consecutively rejected replacement tokens, limesync leaves the client parked.
  a successful HTTP pull resets the refresh budget.

- **`guardStorage?: { getItem, setItem }`** — the loop-guard's cross-reload
  backing store. defaults to `sessionStorage` on web; inject a native KV
  (MMKV/sqlite) on Hermes so native gets real cross-reload loop protection.

- **`connectionDataset?: boolean`** — mirror this instance's connection state
  onto `document.body.dataset.zero*` (`zeroState`, `zeroConnected`,
  `zeroReason`, `zeroCacheUrl`) for e2e/diagnostics. enable on ONE instance so
  multiple instances don't clobber the dataset.

`zeroEvents` always carries a typed `reasonKey`. recovery events use
`ZeroRecoveryReasonKey`; connection errors use `connection-error` or
`connection-needs-auth`, so consumers can switch on stable keys instead of
matching message strings.

recoverable connection interruptions emit `{ type: 'reconnect', status:
'trying' | 'waiting', reasonKey, reason }`, followed by `{ type: 'reconnect',
status: 'connected' }` after sync reconnects. `ServerOverloaded` stays in
Zero's built-in retry/backoff loop, transport errors such as `Failed to fetch`
resume the paused connection, and acknowledgement timeouts reconstruct the
client with its existing local state. none of these paths delete local state or
reload the page.

`createZeroClient` and a combined client also expose `reloadPage()`. it performs
a plain page reload and returns `false` where no page location exists. this is
the opt-in action for a host's reconnect toast; it never clears local state.

### guard + latch semantics

- a **per-reason guard** (60s window) means the SAME reason re-failing right
  after its reload is surfaced as `fatal` instead of reload-storming; distinct
  reasons never suppress each other. it's two-tier: an in-memory map (real loop
  protection within a page-load, works on Hermes) plus the cross-reload
  `guardStorage` (survives the reload to catch an immediate re-fire).
- a **one-reload latch** means every affected instance of a combined client
  drops its own store but only ONE reload fires. the latch **times out** (15s)
  so a reload that never lands (a gated/native reload, a failed `reload()`)
  can't kill recovery for the rest of the page's life.

### remint — in-place recovery without a reload

`createZeroClient` returns **`remint(opts?)`** — the supported, native-safe
recovery path (a reload may never land on prod native, wedging the latch).
it drops the current instance's local store (unless `dropLocalState: false`) and
reconstructs a fresh Zero client in place, no page reload. it is rate-guarded
in-memory (12s between mints, 5 attempts before backing off, reset after 60s
stable) and returns `false` when suppressed. route your own
`onClientStateNotFound` to it if you need in-place recovery:

```tsx
const { remint, ProvideZero } = createZeroClient({ … })
<ProvideZero onClientStateNotFound={() => { void remint() }} … />
```

### stale-poke resume (automatic)

a recoverable stale-cookie / stale-poke error (`Server returned unexpected base
cookie during sync`; `Received cookie … is < than last snapshot cookie … ignoring
client view`) is generic Zero behavior — limesync's connection monitor reconnects
instead of surfacing a fatal error, deduped per reason. no configuration.

## patterns

**server-only mutations:**

```ts
await zeroServer.mutate.user.insert(user)

// with explicit auth (optional - authData auto-resolves from context)
await zeroServer.mutate.user.insert(user, { authData: { id: userId, email } })
```

the second argument is an options object:

- `authData` — override auth for this call (optional, auto-resolves from context)

authData is automatically resolved in this order:

1. explicit `authData` in options (if passed)
2. current mutation context (inside a mutation)
3. auth scope (inside async tasks - automatically inherited)

**one-off queries with `run()`:**

run a query once without subscribing. works on both client and server:

```ts
import { run } from 'limesync/data'
import { userById } from '~/data/user/queries'

// with params - defaults to cache only on client
const user = await run(userById, { id: userId })

// fetch from server (waits for sync)
const user = await run(userById, { id: userId }, 'complete')

// without params
const allUsers = await run(allUsers)

// without params, fetch from server
const allUsers = await run(allUsers, 'complete')
```

limesync's run is smart:

- on client, uses client `zero.run()`
- on server, uses server `zero.run()`
- in a mutation, uses `tx.run()`

**getQuery — resolve a query object directly:**

use `getQuery` when you need the raw zero query object rather than subscribing via `useQuery`. useful for passing to third-party hooks that accept zero query objects directly (e.g. virtualized list hooks):

```ts
import { getQuery } from '~/zero/client'
import { postById } from '~/data/post/queries'

// returns the zero query object — same as what useQuery resolves internally
const query = getQuery(postById, { postId: '123' })

// pass to any hook that accepts a zero query directly
const [rows] = useRows(getQuery(feedPosts, { limit: 50 }))
```

same signature as `useQuery` — `getQuery(fn, params?)`.

**preloading data (client only):**

preload query results into cache without subscribing:

```ts
import { preload } from '~/zero/client'
import { userNotifications } from '~/data/notification/queries'

// preload after login
const { complete, cleanup } = preload(userNotifications, { userId, limit: 100 })
await complete

// cleanup if needed
cleanup()
```

useful for prefetching data before navigation to avoid loading states.

**server-only queries:**

for ad-hoc queries that don't use query functions:

```ts
const user = await zeroServer.query({ userID: userId }, (q) =>
  q.user.where('id', userId).one()
)
```

**controlling queries with `ControlQueries`:**

disable all `useQuery` and `usePermission` calls within a subtree. useful for
hiding screens, background tabs, or any UI where you want to pause syncing:

```tsx
import { ControlQueries } from '~/zero/client'

// disable queries, returns null for all useQuery/usePermission calls
<ControlQueries action="disable">
  <ExpensiveScreen />
</ControlQueries>

// disable but keep returning the last value (no flash to empty)
<ControlQueries action="disable" whenDisabled="last-value">
  <ExpensiveScreen />
</ControlQueries>

// re-enable inside a disabled subtree
<ControlQueries action="disable" whenDisabled="last-value">
  <ControlQueries action="enable">
    <AlwaysLiveWidget />
  </ControlQueries>
</ControlQueries>
```

props:

- `action` — `'enable' | 'disable'` (default `'disable'`)
- `whenDisabled` — `'empty' | 'last-value'` (default `'empty'`)
  - `'empty'` — queries return `[null, { type: 'unknown' }]`
  - `'last-value'` — queries return their most recent result

**batch processing:**

```ts
import { batchQuery } from 'limesync/data'

await batchQuery(
  zql.message.where('processed', false),
  async (messages) => {
    for (const msg of messages) {
      await processMessage(msg)
    }
  },
  { chunk: 100, pause: 50 }
)
```
