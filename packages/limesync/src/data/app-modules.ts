import { randomUUID } from 'node:crypto'
import { statSync } from 'node:fs'
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { isAbsolute, relative, resolve, sep } from 'node:path'

import { init, parse } from 'es-module-lexer'

import { addAppRegistryModules } from './app-registry-source.js'
import { generateModules } from './generate.js'

export type DataAppOptions = {
  dir?: string
  schema?: string
  tsconfig?: string
  /** Load the generated server app when a +api route is evaluated. */
  serverRoutes?: boolean
}

export async function generateAppModules(root: string, options: DataAppOptions) {
  const dir = resolve(root, options.dir ?? 'data')
  const tsconfig = options.tsconfig && resolve(root, options.tsconfig)
  const schema = resolve(root, options.schema ?? resolve(dir, 'schema.ts'))
  const hasSchema = statSync(schema, { throwIfNoEntry: false })?.isFile()
  const oneSchema =
    hasSchema && /\bfrom\s*['"]one\/data['"]/.test(await readFile(schema, 'utf8'))
      ? schema
      : undefined
  const generated = await generateModules({ dir, tsconfig, oneSchema })
  const { files, watchFiles, sourceRoots, explicitInputs } = generated
  if (hasSchema) {
    addAppRegistryModules(files, schema, !!oneSchema)
    watchFiles.push(schema)
  } else if (options.schema || !files['schema.ts']) {
    throw new Error(`missing limesync schema: ${schema}`)
  } else {
    addAppRegistryModules(files)
  }
  if (tsconfig) watchFiles.push(tsconfig)
  return { files, watchFiles: [...new Set(watchFiles)], sourceRoots, explicitInputs }
}

export async function renderAppModule(
  file: string,
  dir: string,
  files: Record<string, string>,
  siblingImport: (file: string) => string,
  sourceImport: (file: string) => string = (path) => path
) {
  const original = Object.hasOwn(files, file) ? files[file] : undefined
  if (original === undefined) throw new Error(`unknown limesync module ${file}`)
  await init
  const [imports] = parse(original)
  let contents = original
  for (const { n, ss, se, s, e, d } of [...imports].reverse()) {
    if (d !== -1 || !n) continue
    let specifier: string
    if (n === 'limesync/zero' || n === 'limesync/data/validate') {
      specifier = sourceImport(createRequire(resolve(dir, 'schema.ts')).resolve(n))
    } else if (n.startsWith('.')) {
      const sibling = `${n.slice(2)}.ts`
      specifier =
        n.startsWith('./') && Object.hasOwn(files, sibling)
          ? siblingImport(sibling)
          : sourceImport(resolve(dir, 'generated', n + '.ts'))
    } else if (isAbsolute(n)) {
      specifier = sourceImport(n)
    } else {
      continue
    }
    const quoteOffset = s - 1
    if (quoteOffset < ss || e >= se)
      throw new Error(`invalid generated import in ${file}`)
    contents =
      contents.slice(0, quoteOffset) + JSON.stringify(specifier) + contents.slice(e + 1)
  }
  return contents
}

export async function prepareDataApp(root: string, options: DataAppOptions) {
  const dir = resolve(root, options.dir ?? 'data')
  const cache = resolve(root, 'node_modules/.limesync-data/app')
  const { files } = await generateAppModules(root, options)
  const sourceImport = (path: string) => {
    const offset = relative(cache, path).split(sep).join('/')
    return offset.startsWith('../') ? offset : './' + offset
  }
  const modules = await Promise.all(
    Object.keys(files).map(async (file) => ({
      file,
      contents: await renderAppModule(
        file,
        dir,
        files,
        (sibling) => './' + sibling.slice(0, -3),
        sourceImport
      ),
    }))
  )
  await mkdir(cache, { recursive: true })
  const scratch = resolve(cache, randomUUID())
  await mkdir(scratch)
  try {
    for (const { file, contents } of modules) {
      const path = resolve(cache, file)
      if (
        statSync(path, { throwIfNoEntry: false })?.isFile() &&
        (await readFile(path, 'utf8')) === contents
      ) {
        continue
      }
      const staged = resolve(scratch, file)
      await writeFile(staged, contents)
      await rename(staged, path)
    }
  } finally {
    await rm(scratch, { recursive: true })
  }
}
