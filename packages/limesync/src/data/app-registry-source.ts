export function addAppRegistryModules(
  files: Record<string, string>,
  source?: string,
  registerOneApp = !!source
) {
  if (source) {
    files['schema.ts'] =
      `import { createClientSchema, createSchema, extractLocalSchema } from "limesync/zero"
import * as source from ${JSON.stringify(source)}
export const schema = createSchema(source.schema)
export const clientSchema = createClientSchema(source.schema)
export const localSchema = extractLocalSchema(source.schema)
`
  }
  const aggregates = files['aggregates.ts']
    ? 'import { aggregates } from "./aggregates"\n'
    : ''
  const localImport = source ? 'clientSchema, localSchema, ' : ''
  const localArg = source ? ', localSchema' : ''
  files['app.ts'] = `import { createDataApp } from 'limesync/data'
import { ${localImport}schema } from './schema'
import { models } from './models'
import * as groupedQueries from './groupedQueries'
${aggregates}export const app = createDataApp({ schema${localArg}, models, groupedQueries${aggregates ? ', aggregates' : ''} })
export { ${localImport}schema, models, groupedQueries }
export { instances } from './instances'
`
  const validators = files['syncedMutations.ts']
    ? 'import { mutationValidators } from "./syncedMutations"\n'
    : 'const mutationValidators = {}\n'
  const registrationImports =
    source && registerOneApp
      ? `import { registerDataServerApp } from 'limesync/data/server'\nimport { schema as sourceSchema } from ${JSON.stringify(source)}\n`
      : ''
  const registration = registrationImports
    ? 'registerDataServerApp({ app, sourceSchema })\n'
    : ''
  files['app-server.ts'] = `${registrationImports}import { schema } from './schema'
import { models } from './models'
import { queries } from './syncedQueries'
${validators}export const app = { schema, models, queries, mutationValidators }
${registration}export { queries, mutationValidators }
`
}
