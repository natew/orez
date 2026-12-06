import { expect, test, vi } from 'vitest'

import { getAuthDataFromRequest } from './server.js'

test('normalizes only sessions with a string user identity', async () => {
  const api = { getSession: vi.fn() }
  const request = new Request('https://example.test/sync')
  api.getSession.mockResolvedValueOnce({ user: { id: 123, role: 'admin' } })
  await expect(getAuthDataFromRequest({ api }, request)).resolves.toBeNull()

  api.getSession.mockResolvedValueOnce({ user: { id: 'member', role: 'admin' } })
  await expect(getAuthDataFromRequest({ api }, request)).resolves.toMatchObject({
    id: 'member',
    role: 'admin',
  })
})
