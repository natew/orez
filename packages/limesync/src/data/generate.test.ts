import {
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync as writeFile,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { runInNewContext } from 'node:vm'

import { transformSync } from 'esbuild'
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import * as zero from '../zero/zero.js'
import {
  deriveDataMembership,
  generate,
  generateDrizzleSchemaFile,
  generateDrizzleSchemaInputFile,
  generateModules,
} from './generate.js'
import { createNativeTypeScriptProject } from './native-typescript.js'
import * as v from './validate'

const testDir = join(tmpdir(), 'limesync-data-test-' + Date.now())

function writeFileSync(path: string, content: string) {
  mkdirSync(dirname(path), { recursive: true })
  writeFile(path, content)
}

function linkDrizzleDependencies() {
  const adapter = fileURLToPath(new URL('../../../drizzle-zero-sqlite', import.meta.url))
  const nodeModules = join(testDir, 'node_modules')
  mkdirSync(nodeModules)
  symlinkSync(adapter, join(nodeModules, 'drizzle-zero-sqlite'))
  symlinkSync(join(adapter, 'node_modules/drizzle-orm'), join(nodeModules, 'drizzle-orm'))
}

beforeEach(() => {
  mkdirSync(testDir, { recursive: true })
})

afterEach(() => {
  vi.restoreAllMocks()
  rmSync(testDir, { recursive: true, force: true })
})

describe('generate', () => {
  test('scopes generation to its project and keeps explicit ambient argument types', async () => {
    const dataDir = join(testDir, 'data')
    const sourcePath = join(dataDir, 'post/mutations.ts')
    const tsconfig = join(testDir, 'tsconfig.generate.json')
    const ambient = join(testDir, 'ambient.d.ts')
    const unrelated = join(testDir, 'application.ts')
    writeFileSync(
      join(testDir, 'tsconfig.json'),
      JSON.stringify({ include: ['**/*.ts'] })
    )
    writeFileSync(
      tsconfig,
      JSON.stringify({
        extends: './tsconfig.json',
        include: ['data/**/*.ts', 'ambient.d.ts'],
      })
    )
    writeFileSync(ambient, 'type ScopedArgs = { count: number }')
    writeFileSync(unrelated, 'export const application = 1')
    writeFileSync(
      sourcePath,
      `
export const schema = table('post').columns({ id: string() }).primaryKey('id')
export const mutate = mutations(schema, permission, {
  publish: async (ctx, args: ScopedArgs) => {},
})
`
    )
    const project = await createNativeTypeScriptProject(dataDir, [sourcePath], {
      tsconfig,
    })
    const dependencies = await project.sourceFilePaths()
    await project.close()
    expect(dependencies).toContain(ambient)
    expect(dependencies).not.toContain(unrelated)

    const virtual = await generateModules({ dir: dataDir, tsconfig })
    expect(virtual.watchFiles).toContain(ambient)
    expect(existsSync(join(dataDir, 'generated'))).toBe(false)

    await generate({ dir: dataDir, tsconfig, silent: true })
    const outputPath = join(dataDir, 'generated/syncedMutations.ts')
    expect(readFileSync(outputPath, 'utf8')).toContain('count: v.number()')
    expect(virtual.files['syncedMutations.ts']).toBe(readFileSync(outputPath, 'utf8'))

    writeFileSync(ambient, 'type ScopedArgs = { count: string }')
    await generate({ dir: dataDir, tsconfig, silent: true })
    expect(readFileSync(outputPath, 'utf8')).toContain('count: v.string()')
  })

  test('runs after command when files change', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `export const schema = table('post', { id: string() })`
    )

    // use a command that creates a marker file
    const markerFile = join(testDir, 'after-ran')
    const result = await generate({
      dir: testDir,
      silent: true,
      after: `touch ${markerFile}`,
    })

    expect(result.filesChanged).toBeGreaterThan(0)
    expect(existsSync(markerFile)).toBe(true)
  })

  test('does not regenerate when nothing changed', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `export const schema = table('post', { id: string() })`
    )

    const first = await generate({ dir: testDir, silent: true })
    expect(first.filesChanged).toBeGreaterThan(0)

    const second = await generate({ dir: testDir, silent: true })
    expect(second.filesChanged).toBe(0)
  })

  test('refreshes validators when a transitive imported union changes', async () => {
    const dataDir = join(testDir, 'data')
    const kindsPath = join(testDir, 'protocol/kinds.ts')
    writeFileSync(kindsPath, `export type Kind = 'send'`)
    writeFileSync(
      join(testDir, 'protocol/index.ts'),
      `export type { Kind } from './kinds'`
    )
    writeFileSync(
      join(dataDir, 'command/mutations.ts'),
      `import type { Kind } from '../../protocol'
export const schema = table('command').columns({ id: string() }).primaryKey('id')
export const mutate = mutations(schema, permission, {
  dispatch: async (ctx, args: { kind: Kind }) => {},
})`
    )
    const validator = () => {
      const context = { v, exports: {} as { mutationValidators?: any } }
      runInNewContext(
        readFileSync(join(dataDir, 'generated/syncedMutations.ts'), 'utf8')
          .replace(/^import .*$/m, '')
          .replace('export const', 'exports.mutationValidators ='),
        context
      )
      return context.exports.mutationValidators!.command.dispatch
    }

    await generate({ dir: dataDir, silent: true })
    expect(() => v.parse(validator(), { kind: 'send' })).not.toThrow()
    expect(() => v.parse(validator(), { kind: 'throttle' })).toThrow()
    expect((await generate({ dir: dataDir, silent: true })).filesChanged).toBe(0)

    writeFileSync(kindsPath, `export type Kind = 'send' | 'throttle'`)
    await generate({ dir: dataDir, silent: true })
    expect(() => v.parse(validator(), { kind: 'throttle' })).not.toThrow()
    expect(() => v.parse(validator(), { kind: 'unknown' })).toThrow()
    expect((await generate({ dir: dataDir, silent: true })).filesChanged).toBe(0)

    writeFileSync(kindsPath, `export type Kind = 'throttle'`)
    await generate({ dir: dataDir, silent: true })
    expect(() => v.parse(validator(), { kind: 'send' })).toThrow()
    expect(() => v.parse(validator(), { kind: 'throttle' })).not.toThrow()
  })

  test('validates a type reused by siblings and stops at a cycle', async () => {
    const dataDir = join(testDir, 'data')
    writeFileSync(
      join(dataDir, 'command/mutations.ts'),
      `type Tree = { name: string; children: Tree[] }
export const schema = table('command').columns({ id: string() }).primaryKey('id')
export const mutate = mutations(schema, permission, {
  dispatch: async (ctx, args: { a: string[]; b: string[]; nested: { c: string[] }; tree: Tree }) => {},
})`
    )
    await generate({ dir: dataDir, silent: true })
    const context = { v, exports: {} as { mutationValidators?: any } }
    runInNewContext(
      readFileSync(join(dataDir, 'generated/syncedMutations.ts'), 'utf8')
        .replace(/^import .*$/m, '')
        .replace('export const', 'exports.mutationValidators ='),
      context
    )
    const validator = context.exports.mutationValidators!.command.dispatch
    const tree = { name: 'root', children: [{ name: 'leaf', children: [] }] }
    const valid = { a: ['x'], b: ['y'], nested: { c: ['z'] }, tree }
    expect(() => v.parse(validator, valid)).not.toThrow()
    expect(() => v.parse(validator, { ...valid, b: [1] })).toThrow()
    expect(() => v.parse(validator, { ...valid, nested: { c: [1] } })).toThrow()
  })

  test('force regenerates without source changes', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `export const schema = table('post', { id: string() })`
    )
    writeFileSync(
      join(testDir, 'post/queries.ts'),
      `export const allPosts = () => zero.query.post`
    )
    await generate({ dir: testDir, silent: true })
    const syncedQueriesPath = join(testDir, 'generated/syncedQueries.ts')
    rmSync(syncedQueriesPath)

    await generate({ dir: testDir, silent: true, force: true })

    expect(existsSync(syncedQueriesPath)).toBe(true)
  })

  test('rewrites a generated file whose contents changed underneath it', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `export const schema = table('post', { id: string() })`
    )
    await generate({ dir: testDir, silent: true })

    // a checkout, merge or revert replaces generated output without telling the
    // cache, which still records the hash this generator last wrote there. the
    // file exists and the recomputed content is unchanged, so every signal
    // except the bytes themselves says there is nothing to do.
    const modelsPath = join(testDir, 'generated/models.ts')
    const generated = readFileSync(modelsPath, 'utf-8')
    writeFileSync(modelsPath, '// replaced by a checkout\n')

    await generate({ dir: testDir, silent: true })

    expect(readFileSync(modelsPath, 'utf-8')).toBe(generated)
  })

  test('generates a static Zero schema from membership-filtered Drizzle tables', async () => {
    linkDrizzleDependencies()
    const dataDir = join(testDir, 'src/data')
    const schemaPath = join(testDir, 'src/database/schema.ts')
    writeFileSync(
      join(dataDir, 'post.ts'),
      `export const posts = () => zql.post.related('comments')`
    )
    const drizzleSource = `
import { sqliteTable, text } from 'drizzle-orm/sqlite-core'
export const post = sqliteTable('posts', {
  id: text('id').primaryKey(),
  metadata: text('metadata', { mode: 'json' }).$type<{ title: string }>(),
})
export const comment = sqliteTable('comments', {
  id: text('id').primaryKey(),
  postId: text('post_id').notNull(),
})
export const privateTable = sqliteTable('private', { id: text('id').primaryKey() })
`
    writeFileSync(schemaPath, drizzleSource)
    writeFileSync(
      join(testDir, 'src/database/relations.ts'),
      `
export const relations = defineRelations(schema, (r) => ({
  post: { comments: r.many.comment({ from: r.post.id, to: r.comment.postId }) },
}))
`
    )

    const virtual = await generateModules({ dir: dataDir })
    expect(existsSync(join(dataDir, 'generated'))).toBe(false)

    await generate({ dir: dataDir, silent: true })

    expect(readFileSync(join(dataDir, 'generated/drizzleSchema.ts'), 'utf8')).toContain(
      'export { comment, post } from "../../database/schema"'
    )
    const schema = readFileSync(join(dataDir, 'generated/schema.ts'), 'utf8')
    expect(schema).toBe(virtual.files['schema.ts'])
    expect(schema).toContain('import type * as drizzleSchema from "./drizzleSchema"')
    expect(schema).toContain('ReturnType<typeof drizzleZeroConfig<typeof drizzleSchema>>')

    const module = { exports: { schema: null } }
    runInNewContext(transformSync(schema, { loader: 'ts', format: 'cjs' }).code, {
      module,
      require(specifier: string) {
        expect(specifier).toBe('limesync/zero')
        return zero
      },
    })
    expect(module.exports.schema).toEqual({
      tables: {
        comment: {
          name: 'comment',
          serverName: 'comments',
          primaryKey: ['id'],
          columns: {
            id: { type: 'string', optional: false, customType: null },
            postId: {
              type: 'string',
              optional: false,
              customType: null,
              serverName: 'post_id',
            },
          },
        },
        post: {
          name: 'post',
          serverName: 'posts',
          primaryKey: ['id'],
          columns: {
            id: { type: 'string', optional: false, customType: null },
            metadata: { type: 'json', optional: true, customType: null },
          },
        },
      },
      relationships: {
        post: {
          comments: [
            {
              sourceField: ['id'],
              destField: ['postId'],
              destSchema: 'comment',
              cardinality: 'many',
            },
          ],
        },
      },
      enableLegacyQueries: undefined,
      enableLegacyMutators: undefined,
    })

    writeFileSync(schemaPath, drizzleSource.replace("'posts'", "'blog_posts'"))
    await generate({ dir: dataDir, silent: true })
    expect(readFileSync(join(dataDir, 'generated/schema.ts'), 'utf8')).toContain(
      '"serverName": "blog_posts"'
    )
  })

  test('preserves schemas owned by drizzle-zero configuration', async () => {
    const dataDir = join(testDir, 'src/data')
    const schemaPath = join(dataDir, 'generated/schema.ts')
    const externalSchema = `import { createSchema, table, string } from 'limesync/zero'
export const schema = createSchema({
  tables: [table('post').columns({ id: string() }).primaryKey('id')],
})
`
    writeFileSync(join(dataDir, 'post.ts'), `export const posts = () => zql.post`)
    writeFileSync(
      join(testDir, 'src/database/schema.ts'),
      `export * from './schema-public'`
    )
    writeFileSync(
      join(testDir, 'src/database/schema-public.ts'),
      `
import { pgTable, text } from 'drizzle-orm/pg-core'
export const post = pgTable('post', { id: text('id').primaryKey() })
`
    )
    writeFileSync(
      join(testDir, 'src/database/drizzle-zero.config.ts'),
      `export default {}`
    )
    writeFileSync(schemaPath, externalSchema)

    await generate({ dir: dataDir, silent: true })

    expect(readFileSync(schemaPath, 'utf8')).toBe(externalSchema)
  })

  test('generates every crud slot for a default table registration', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `
export const schema = table('post').columns({ id: string(), title: string() }).primaryKey('id')
export const mutate = mutations(schema, permission, {
  publish: async (ctx, args: { id: string }) => {},
})
`
    )

    await generate({ dir: testDir, silent: true })
    const output = readFileSync(join(testDir, 'generated/syncedMutations.ts'), 'utf-8')

    for (const slot of ['insert', 'update', 'delete', 'upsert']) {
      expect(output).toContain(`    ${slot}: v.object({`)
    }
    expect(output).toContain('    publish: v.object({')

    // the emitted module has to evaluate and actually validate payloads
    const context = { v, exports: {} as { mutationValidators?: any } }
    runInNewContext(
      output
        .replace(/^import .*$/m, '')
        .replace('export const', 'exports.mutationValidators ='),
      context
    )
    const validators = context.exports.mutationValidators!.post

    expect(v.parse(validators.upsert, { id: 'a', title: 'hello' })).toEqual({
      id: 'a',
      title: 'hello',
    })
    // upsert takes the insert shape, so a missing non-optional column is rejected
    expect(() => v.parse(validators.upsert, { id: 'a' })).toThrow()
    // update keeps the primary key required and every other column optional
    expect(v.parse(validators.update, { id: 'a' })).toEqual({ id: 'a' })
    expect(() => v.parse(validators.update, { title: 'hello' })).toThrow()
    // delete is keyed by the primary key alone
    expect(v.parse(validators.delete, { id: 'a' })).toEqual({ id: 'a' })
  })

  test('emits only authored handlers when a registration opts out with crud false', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `
export const schema = table('post').columns({ id: string(), title: string() }).primaryKey('id')
export const mutate = mutations(
  schema,
  permission,
  {
    publish: async (ctx, args: { id: string }) => {},
  },
  { crud: false }
)
`
    )

    await generate({ dir: testDir, silent: true })
    const output = readFileSync(join(testDir, 'generated/syncedMutations.ts'), 'utf-8')

    expect(output).toContain('    publish: v.object({')
    for (const slot of ['insert', 'update', 'delete', 'upsert']) {
      expect(output).not.toContain(`    ${slot}:`)
    }
    // the options object must never be read as the handlers object
    expect(output).not.toContain('crud:')
  })

  test('reads handlers from the third argument, never the options or permissions argument', async () => {
    writeFileSync(
      join(testDir, 'post/mutations.ts'),
      `
export const schema = table('post').columns({ id: string() }).primaryKey('id')
export const mutate = mutations(schema, permission, { publish: async (ctx, args: { id: string }) => {} }, { crud: true })
`
    )
    writeFileSync(
      join(testDir, 'note/mutations.ts'),
      `export const mutate = mutations('note', { shouldNotBeAHandler: async (ctx, args: { id: string }) => {} })`
    )

    await generate({ dir: testDir, silent: true })
    const output = readFileSync(join(testDir, 'generated/syncedMutations.ts'), 'utf-8')

    expect(output).toContain('    publish: v.object({')
    expect(output).not.toContain('crud:')
    // arg 1 is permissions at runtime, so a two-arg named call authors no handlers
    expect(output).not.toContain('shouldNotBeAHandler')
  })
})

describe('instance layout', () => {
  const dataDir = () => join(testDir, 'src/data')

  test('derives query membership from the returned query root', async () => {
    writeFileSync(
      join(dataDir(), 'category/mutations.ts'),
      `export const schema = table('category').columns({ id: string() })`
    )
    writeFileSync(
      join(dataDir(), 'dashboard/queries.ts'),
      `export const monthSummary = () => zql.category.related('expenses')`
    )
    writeFileSync(
      join(testDir, 'src/database/relations.ts'),
      `export const relations = defineRelations(schema, (r) => ({
        category: { expenses: r.many.expense({}) },
      }))`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['category'],
          syncTables: ['category', 'expense'],
          supportTables: [],
          scope: null,
        },
      },
      allTables: ['category', 'expense'],
    })
  })

  test('derives single-file namespaces from data exports', async () => {
    writeFileSync(
      join(dataDir(), 'server.ts'),
      `export const serverRows = () => zql.server`
    )
    writeFileSync(
      join(dataDir(), 'types.ts'),
      `export const formatRow = (value: string) => value`
    )
    writeFileSync(
      join(dataDir(), 'auth.ts'),
      `export function authId(auth: { id: string }) { return auth.id }`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['server'],
          syncTables: ['server'],
          supportTables: [],
          scope: null,
        },
      },
      allTables: ['server'],
    })
  })

  test('warns once and ignores an unparseable non-data file', async () => {
    writeFileSync(join(dataDir(), 'post.ts'), `export const posts = () => zql.post`)
    writeFileSync(join(dataDir(), 'types.ts'), `export type Broken = {`)
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toMatchObject({
      allTables: ['post'],
    })
    expect(warn).toHaveBeenCalledOnce()
    expect(warn).toHaveBeenCalledWith(
      '[limesync] ignoring data/types.ts: no recognized data exports'
    )
    warn.mockRestore()
  })

  test('derives fileless support tables through mutation helpers', async () => {
    writeFileSync(
      join(dataDir(), 'post.ts'),
      `
import { writeAudit } from './helpers/writeAudit'
export const posts = () => zql.post
export const mutate = mutations('post', { save: async (ctx) => writeAudit(ctx.tx) })
`
    )
    writeFileSync(
      join(dataDir(), 'helpers/writeAudit.ts'),
      `
import { readSettings } from './readSettings'
export async function writeAudit(tx: Transaction) {
  await tx.mutate.audit.insert({ id: 'audit' })
  await tx.mutate.post.update({ id: 'post' })
  await tx.mutate[tableName].insert({ id: 'dynamic' })
  return readSettings(tx)
}
`
    )
    writeFileSync(
      join(dataDir(), 'helpers/readSettings.ts'),
      `export const readSettings = (tx: Transaction) => tx.query.settings`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['post'],
          syncTables: ['post'],
          supportTables: ['audit', 'settings'],
          scope: null,
        },
      },
      allTables: ['audit', 'post', 'settings'],
    })
  })

  test('derives mutation membership from the targeted table', async () => {
    writeFileSync(
      join(dataDir(), 'mint/mutations.ts'),
      `export const mutate = mutations('expense', permissions, { save: async () => {} })`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['expense'],
          syncTables: ['expense'],
          supportTables: [],
          scope: null,
        },
      },
      allTables: ['expense'],
    })
  })

  test('generates action namespaces without adding their names to the schema', async () => {
    linkDrizzleDependencies()
    const dir = dataDir()
    writeFileSync(
      join(dir, '../database/schema.ts'),
      `import { sqliteTable } from 'drizzle-orm/sqlite-core'
export const post = sqliteTable('post', (t) => ({ id: t.text().primaryKey() }))`
    )
    writeFileSync(join(dir, 'post/mutations.ts'), `export const mutate = mutations({})`)
    writeFileSync(
      join(dir, 'admin/mutations.ts'),
      `export const mutate = mutations({
  publish: async (ctx, args: { id: string }) => ctx.tx.mutate.post.update(args),
})`
    )

    await generate({ dir, silent: true })

    expect(readFileSync(join(dir, 'generated/drizzleSchema.ts'), 'utf8')).toContain(
      'export { post }'
    )
    expect(readFileSync(join(dir, 'generated/syncedMutations.ts'), 'utf8')).toMatch(
      /admin: \{\s+publish: v\.object\(\{\s+id: v\.string\(\)/
    )
    await expect(deriveDataMembership({ dir })).resolves.toMatchObject({
      instances: { default: { syncTables: ['post'], supportTables: [] } },
    })
  })

  test('derives aggregate source and target membership', async () => {
    writeFileSync(
      join(dataDir(), 'expense/mutations.ts'),
      `export const mutate = mutations('expense', permissions, { save: async () => {} })`
    )
    writeFileSync(
      join(dataDir(), 'expense/aggregates.ts'),
      `export const aggregates = {
        dashboardSummary: {
          source: 'expense',
          target: 'dashboardSummary',
          mode: 'materialized',
          groupBy: { userId: 'userId' },
          columns: { expenseCount: count() },
        },
      } satisfies AggregateDefinitions<typeof schema>`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['dashboardSummary', 'expense'],
          syncTables: ['dashboardSummary', 'expense'],
          supportTables: [],
          scope: null,
        },
      },
      allTables: ['dashboardSummary', 'expense'],
    })
  })

  test('includes a fileless support table in every instance that uses it', async () => {
    writeFileSync(
      join(dataDir(), 'control/account.ts'),
      `export const mutate = mutations('account', { save: async (ctx) => ctx.tx.mutate.audit.insert({}) })`
    )
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { control: {}, project: { scope: 'projectId' } } })`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `
export const schema = table('message').columns({ id: string(), projectId: string() })
export const mutate = mutations(schema, permission, {
  save: async (ctx) => ctx.tx.mutate.audit.insert({}),
})
`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toMatchObject({
      instances: {
        control: { supportTables: ['audit'] },
        project: { supportTables: ['audit'] },
      },
      allTables: ['account', 'audit', 'message'],
    })
  })

  test('keeps a configured default instance at the data root', async () => {
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { default: { dir: '.', supportTables: ['accountGithubOrgLink', 'accountRepo', 'usageLedger'] }, project: { scope: 'projectId' } } })`
    )
    writeFileSync(
      join(dataDir(), 'account.ts'),
      `export const accounts = () => zql.account`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `export const schema = table('message').columns({ id: string(), projectId: string() })`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).resolves.toEqual({
      instances: {
        default: {
          tables: ['account'],
          syncTables: ['account'],
          supportTables: ['accountGithubOrgLink', 'accountRepo', 'usageLedger'],
          scope: null,
        },
        project: {
          tables: ['message'],
          syncTables: ['message'],
          supportTables: [],
          scope: 'projectId',
        },
      },
      allTables: [
        'account',
        'accountGithubOrgLink',
        'accountRepo',
        'message',
        'usageLedger',
      ],
    })
  })

  test('emits only relations whose source and target are derived members', async () => {
    writeFileSync(join(dataDir(), 'post.ts'), `export const posts = () => zql.post`)
    writeFileSync(
      join(dataDir(), 'comment.ts'),
      `export const comments = () => zql.comment`
    )
    writeFileSync(
      join(testDir, 'src/database/relations.ts'),
      `
export const relations = defineRelations(schema, (r) => ({
  post: {
    comments: r.many.comment({}),
    privateNotes: r.many.privateNote({}),
  },
  comment: { post: r.one.post({}), author: r.one.privateUser({}) },
  privateNote: { post: r.one.post({}) },
}))
`
    )

    const generated = await generateDrizzleSchemaInputFile({
      dir: dataDir(),
      schemaImportPath: '../../database/schema',
    })
    const runnable = generated
      .replace(`import { defineRelations } from 'drizzle-orm'`, '')
      .replace(`import * as schema from "../../database/schema"`, '')
      .replace(/export \{[^\n]+\} from [^\n]+/, '')
      .replace('export const relations =', 'globalThis.relations =')
    const context = {
      schema: { comment: {}, post: {} },
      defineRelations: (_schema: unknown, factory: (relations: unknown) => unknown) =>
        factory({
          one: new Proxy({}, { get: (_target, table) => () => ({ table }) }),
          many: new Proxy({}, { get: (_target, table) => () => ({ table }) }),
        }),
    } as { relations?: unknown }

    runInNewContext(runnable, context)

    expect(context.relations).toEqual({
      comment: { post: { table: 'post' } },
      post: { comments: { table: 'comment' } },
    })
  })

  test('rejects a relation that crosses instance ownership', async () => {
    writeFileSync(
      join(dataDir(), 'control/userPublic.ts'),
      `export const users = () => zql.userPublic`
    )
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { control: {}, project: { scope: 'projectId' } } })`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `
export const schema = table('message').columns({ id: string(), projectId: string() })
export const messages = () => zql.message.related('author')
`
    )
    writeFileSync(
      join(testDir, 'src/database/relations.ts'),
      `export const relations = defineRelations(schema, (r) => ({ message: { author: r.one.userPublic({}) } }))`
    )

    await expect(generate({ dir: dataDir(), silent: true })).rejects.toThrow(
      /message\.messages.*instance 'project'.*userPublic.*instance 'control'/
    )
  })

  test('rejects a scoped sync table without the scope column', async () => {
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { project: { scope: 'projectId' } } })`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `export const schema = table('message').columns({ id: string() })`
    )

    await expect(generate({ dir: dataDir(), silent: true })).rejects.toThrow(
      /table 'message'.*instance 'project'.*scope column 'projectId'/
    )
  })

  test('rejects duplicate namespaces across instances', async () => {
    writeFileSync(
      join(dataDir(), 'control/message.ts'),
      `export const messages = () => zql.message`
    )
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { control: {}, project: { scope: 'projectId' } } })`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `export const schema = table('message').columns({ projectId: string() })`
    )

    await expect(generate({ dir: dataDir(), silent: true })).rejects.toThrow(
      /namespace 'message'.*instances 'control' and 'project'/
    )
  })

  test('generates a scoped instance from an exported package namespace', async () => {
    const dir = join(testDir, 'data')
    const pkg = join(testDir, 'node_modules', '@test', 'preferences')
    const modulePath = join(pkg, 'preference.ts')
    writeFileSync(
      join(pkg, 'package.json'),
      JSON.stringify({
        name: '@test/preferences',
        exports: { './preference': './preference.ts' },
      })
    )
    writeFileSync(
      join(dir, 'data.config.ts'),
      `
      export default defineConfig({ instances: {
        usr: { dir: false, scope: 'userId', include: ['@test/preferences/preference'] },
      } })
    `
    )
    const source = `
      const preferenceTable = table('preference')
        .public().columns({ userId: string(), enabled: boolean() }).primaryKey('userId')
      export const preferences = () => query.preference
      export const mutate = mutations('preference', permission, {
        save: async (ctx, args: { enabled: boolean }) => {},
      }, { crud: false })
    `
    writeFileSync(modulePath, `import { query } from 'limesync/data'; ${source}`)
    const { files } = await generateModules({ dir })
    expect(files['groupedQueries.ts']).toContain("from '@test/preferences/preference'")
    expect(files['models.ts']).toContain("from '@test/preferences/preference'")
    expect(files['instances.ts']).toContain('syncTables: ["preference"]')
    expect(files['syncedMutations.ts']).toContain('enabled: v.boolean()')
    writeFileSync(modulePath, source.replace('userId: string(), ', ''))
    await expect(generateModules({ dir })).rejects.toThrow(
      /missing scope column 'userId'/
    )
  })

  test('rejects missing configured instance directories', async () => {
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { project: { dir: './missing' } } })`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).rejects.toThrow(
      /instance 'project' directory does not exist.*missing/
    )
  })

  test('rejects two instances that resolve to the same directory', async () => {
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { control: { dir: './shared' }, project: { dir: './shared' } } })`
    )
    writeFileSync(
      join(dataDir(), 'shared/account.ts'),
      `export const accounts = () => zql.account`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).rejects.toThrow(
      /instances 'control' and 'project' resolve to the same directory/
    )
  })

  test('rejects root namespaces when instances are configured', async () => {
    writeFileSync(
      join(dataDir(), 'data.config.ts'),
      `export default defineConfig({ instances: { project: {} } })`
    )
    writeFileSync(
      join(dataDir(), 'project/message.ts'),
      `export const rows = () => zql.message`
    )
    writeFileSync(join(dataDir(), 'account.ts'), `export const rows = () => zql.account`)

    await expect(deriveDataMembership({ dir: dataDir() })).rejects.toThrow(
      /data namespace .*account\.ts.*outside every instance directory/
    )
  })

  test('rejects removed instance.ts configuration', async () => {
    writeFileSync(join(dataDir(), 'post.ts'), `export const posts = () => zql.post`)
    writeFileSync(
      join(dataDir(), 'project/instance.ts'),
      `export default defineInstance({ scope: 'projectId' })`
    )

    await expect(deriveDataMembership({ dir: dataDir() })).rejects.toThrow(
      /uses removed instance\.ts configuration/
    )
  })

  test('rejects the removed top-level layout', async () => {
    writeFileSync(
      join(dataDir(), 'queries/message.ts'),
      `export const messages = () => zql.message`
    )

    await expect(generate({ dir: dataDir(), silent: true })).rejects.toThrow(
      /removed top-level queries\/ layout/
    )
  })

  test('rejects dynamically named relations', async () => {
    writeFileSync(
      join(dataDir(), 'message.ts'),
      `export const messages = (relation: string) => zql.message.related(relation)`
    )

    await expect(generate({ dir: dataDir(), silent: true })).rejects.toThrow(
      /related\(\) without a string literal.*statically derivable/
    )
  })
})

describe('mutations', () => {
  test('populates mutationCount and caching works', async () => {
    writeFileSync(
      join(testDir, 'item/mutations.ts'),
      `
import { table, string } from 'limesync/data'
import { mutations, serverWhere } from 'limesync/data'

export const schema = table('item').columns({
  id: string(),
  name: string(),
}).primaryKey('id')

const perm = serverWhere('item', () => true)

export const mutate = mutations(schema, perm, {
  rename: async ({ tx }, { id, name }: { id: string; name: string }) => {
    await tx.mutate.item.update({ id, name })
  },
})
`
    )

    const first = await generate({ dir: testDir, silent: true })
    expect(first.mutationCount).toBeGreaterThan(0)

    const second = await generate({ dir: testDir, silent: true })
    expect(second.filesChanged).toBe(0)
    expect(second.mutationCount).toBe(first.mutationCount)
  })
})
