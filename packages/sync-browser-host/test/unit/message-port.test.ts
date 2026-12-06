import { expect, mock, test } from 'bun:test'

import {
  createBrowserSyncHostPortClient,
  serveBrowserSyncHostPort,
} from '../../src/message-port.js'

import type { BrowserSyncHost } from '../../src/types.js'

test('the browser host port preserves bodyless responses and refuses unknown commands', async () => {
  const { port1, port2 } = new MessageChannel()
  const exec = mock(() => Promise.resolve({ changes: 0 }))
  const disconnect = serveBrowserSyncHostPort(
    {
      fetch: () => Promise.resolve(new Response(null, { status: 204 })),
      exec,
      subscribe: () => () => {},
    } as unknown as BrowserSyncHost,
    port1
  )
  const client = createBrowserSyncHostPortClient(port2)
  try {
    const response = await client.fetch('https://example.test/pull')
    expect(response.status).toBe(204)
    expect(response.body).toBeNull()

    const message = new Promise<unknown>((resolve) =>
      port2.addEventListener('message', (event) => resolve(event.data), { once: true })
    )
    port2.postMessage({ id: 900, operation: 'unknown' })
    expect(await message).toMatchObject({ id: 900, ok: false })
    expect(exec).not.toHaveBeenCalled()
  } finally {
    client.close()
    disconnect()
  }
})
