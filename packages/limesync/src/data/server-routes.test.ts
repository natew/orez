import { expect, test, vi } from 'vitest'

import { createSyncRoutes } from './server-routes.js'

test('pull uses the same anonymous access setting as push', async () => {
  const transformQueries = vi.fn(() => [])
  const options = {
    authData: async () => null,
    executor: () => {
      throw new Error('unexpected executor')
    },
    transformQueries,
    wakeSecret: () => 'test-secret',
  }
  const request = new Request('https://example.test/api/zero/pull', { method: 'POST' })
  expect((await createSyncRoutes(options).pull(request)).status).toBe(401)
  expect(transformQueries).not.toHaveBeenCalled()

  const response = await createSyncRoutes({ ...options, anonymous: true }).pull(request)
  expect(response.status).toBe(200)
  expect(response.headers.get('cache-control')).toBe('no-store')
  expect(transformQueries).toHaveBeenCalledWith({ authData: null, request })
})
