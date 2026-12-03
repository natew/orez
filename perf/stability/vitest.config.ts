import { defineConfig } from 'vitest/config'

import rootConfig from '../../vitest.config.js'

export default defineConfig({
  test: { ...rootConfig.test, include: ['perf/stability/correctness.test.ts'] },
})
