// Connect to closed local ports with got and raw net; print error codes and timings.
import got from 'got'
import net from 'node:net'
import dns from 'node:dns'
console.log('node', process.version, process.execPath)
for (const h of ['localhost']) console.log('lookup', h, JSON.stringify(await dns.promises.lookup(h, { all: true })))
const raw = (host, port) => new Promise(res => {
  const t = Date.now(); const s = net.connect({ host, port })
  const to = setTimeout(() => { s.destroy(); res(`HANG >8000ms`) }, 8000)
  s.on('connect', () => { clearTimeout(to); s.destroy(); res(`CONNECTED ${Date.now() - t}ms`) })
  s.on('error', e => { clearTimeout(to); res(`${e.code} ${Date.now() - t}ms ${e.name}`) })
})
for (const port of [8080, 54001, 8089]) {
  for (const host of ['localhost', '127.0.0.1', '::1']) {
    console.log(`raw ${host}:${port} ->`, await raw(host, port))
  }
  for (let i = 0; i < 2; i++) {
    const t = Date.now()
    const r = await Promise.race([
      got.get(`http://localhost:${port}/x`, { responseType: 'json', timeout: { response: 5000 } }).then(() => 'OK', e => `${e.name} code=${e.code} msg=${JSON.stringify(e.message)}`),
      new Promise(r => setTimeout(() => r('HANG >20000ms'), 20000))
    ])
    console.log(`got localhost:${port} #${i} -> ${r} ${Date.now() - t}ms`)
  }
}
process.exit(0)
