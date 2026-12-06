import { beforeEach, describe, expect, test, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  createAuthClient: vi.fn(),
  request: vi.fn(),
  subscribe: vi.fn(),
}))

vi.mock('better-auth/client', () => ({
  createAuthClient: mocks.createAuthClient,
}))

vi.mock('@o/helpers', () => ({
  createEmitter: (_name: string, initialValue: unknown) => {
    const emitter = {
      value: initialValue,
      emit(value: unknown) {
        emitter.value = value
      },
    }
    return emitter
  },
  createStorageValue: () => ({
    get: () => undefined,
    set: vi.fn(),
    remove: vi.fn(),
  }),
  isEqualDeepLite: Object.is,
  useEmitterValue: (emitter: { value: unknown }) => emitter.value,
}))

import { createBetterAuthClient } from './createAuthClient'

describe('createBetterAuthClient', () => {
  beforeEach(() => {
    mocks.request.mockReset()
    mocks.createAuthClient.mockReset()
    mocks.subscribe.mockReset().mockReturnValue(vi.fn())
    mocks.createAuthClient.mockReturnValue({
      $fetch: mocks.request,
      useSession: {
        subscribe: mocks.subscribe,
      },
    })
  })

  test('sends JSON and clears local auth only after server revocation succeeds', async () => {
    const deferred = Promise.withResolvers<{
      data: { success: true }
      error: null
    }>()
    mocks.request.mockReturnValue(deferred.promise)
    const onAuthStateChange = vi.fn()
    const client = createBetterAuthClient({
      baseURL: 'https://auth.example.com',
      onAuthStateChange,
    })

    const pending = client.authClient.signOut()
    expect(mocks.request).toHaveBeenCalledWith('/sign-out', {
      method: 'POST',
      body: {},
    })
    expect(onAuthStateChange).not.toHaveBeenCalled()

    deferred.resolve({ data: { success: true }, error: null })
    await expect(pending).resolves.toEqual({ data: { success: true }, error: null })
    expect(onAuthStateChange).toHaveBeenCalledWith({
      state: 'logged-out',
      session: null,
      user: null,
      token: null,
    })
  })

  test('keeps local auth when server revocation fails', async () => {
    const error = { message: 'network unavailable' }
    mocks.request.mockResolvedValue({ data: null, error })
    const onAuthStateChange = vi.fn()
    const client = createBetterAuthClient({
      baseURL: 'https://auth.example.com',
      onAuthStateChange,
    })

    await expect(client.authClient.signOut()).rejects.toBe(error)
    expect(onAuthStateChange).not.toHaveBeenCalled()
  })

  test('publishes a JWT only for its current session and clears it on logout', async () => {
    const first = Promise.withResolvers<{ data: { token: string }; error: null }>()
    const second = Promise.withResolvers<{ data: { token: string }; error: null }>()
    mocks.request.mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise)
    const client = createBetterAuthClient({ useJWT: true })
    const update = mocks.subscribe.mock.calls[0]![0]

    update({ data: { session: { id: 'first-session', userId: 'first-user' } } })
    update({ data: { session: { id: 'second-session', userId: 'second-user' } } })
    second.resolve({ data: { token: 'second-token' }, error: null })
    await second.promise
    await Promise.resolve()
    expect(client.getAuth().token).toBe('second-token')

    first.resolve({ data: { token: 'first-token' }, error: null })
    await first.promise
    await Promise.resolve()
    expect(client.getAuth().token).toBe('second-token')

    update({ data: null })
    expect(client.getAuth()).toMatchObject({ state: 'logged-out', token: null })
  })
})
