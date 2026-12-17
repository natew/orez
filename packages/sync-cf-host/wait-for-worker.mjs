// let workerd bind the port itself. probing and closing a socket leaves a race
// with other listeners between choosing a port and starting wrangler.
export async function startWorker(
  config,
  { args = [], stdout = 'inherit', timeoutMs = 15_000, path = '', accept } = {}
) {
  let base
  const server = Bun.spawn(
    [
      './node_modules/.bin/wrangler',
      'dev',
      '--config',
      config,
      '--local',
      '--port',
      '0',
      ...args,
    ],
    {
      cwd: import.meta.dir,
      stdout,
      stderr: 'inherit',
      serialization: 'json',
      ipc(message) {
        const { event, port } = JSON.parse(message)
        if (event === 'DEV_SERVER_READY' && Number.isInteger(port) && port > 0)
          base = `http://127.0.0.1:${port}`
      },
    }
  )
  const deadline = Date.now() + timeoutMs
  while (server.exitCode === null && Date.now() < deadline) {
    if (base) {
      // the proxy can accept connections before the worker is ready.
      try {
        const response = await fetch(base + path, {
          signal: AbortSignal.timeout(Math.max(1, Math.min(2000, deadline - Date.now()))),
        })
        if (response.ok && (!accept || (await accept(response)))) return { server, base }
      } catch {}
    }
    await Bun.sleep(100)
  }
  const reason =
    server.exitCode === null ? 'did not become ready' : 'exited before it became ready'
  server.kill()
  await server.exited
  throw new Error(`${config} ${reason}`)
}
