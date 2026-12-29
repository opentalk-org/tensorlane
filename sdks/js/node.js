// What only Node can do: sockets of this machine, private trust roots, and
// asking `tl` where a folder or a saved login answers.
import { execFile } from 'node:child_process'
import http from 'node:http'
import https from 'node:https'
import { Readable } from 'node:stream'
import { promisify } from 'node:util'
import { TensorlaneError } from './errors.js'

export async function find(address, { token, project, ca, branch }) {
  if (address.startsWith('unix:')) return local(address.slice(5), project, token)
  if (/^https?:/.test(address)) {
    const url = new URL(address), parts = url.pathname.split('/').filter(Boolean)
    const name = project || decodeURIComponent(parts.pop() ?? '')
    if (!name) throw TypeError(`which project? expected ${url.origin}/<project>`)
    return remote(url.origin + parts.map(part => '/' + part).join(''), name, token, ca)
  }
  const login = /^[\w-]+:[^/]+$/.test(address), args = ['--json', ...login ? ['--store', address] : [], ...branch ? ['--branch', branch] : [], 'api']
  let found
  try {
    found = JSON.parse((await promisify(execFile)(process.env.TL_BIN ?? 'tl', args, { cwd: login ? undefined : address })).stdout)
  } catch (error) {
    let said
    try { said = JSON.parse(error.stdout).error } catch { said = error.code === 'ENOENT' ? 'install tl, or connect to an https address' : error.stderr || error.message }
    throw new TensorlaneError(`could not reach ${address}: ${said}`, { cause: error })
  }
  if (found.url.startsWith('unix:')) return { ...local(found.url.slice(5), found.project, token ?? found.token), branch: found.branch }
  return { ...remote(found.url, found.project, token ?? found.token, found.ca), branch: found.branch }
}

const local = (socketPath, project, token) => {
  if (!project) throw TypeError('a unix: address needs the project, as { project } or TL_PROJECT')
  return { url: 'http://localhost', local: true, project, token, fetch: through(http, new http.Agent({ keepAlive: true, socketPath })) }
}
/** `ca` is a certificate as PEM text or, as a login keeps it, the bytes of PEM or DER. */
const pem = ca => typeof ca === 'string' ? ca
  : String.fromCharCode(...ca.slice(0, 5)) === '-----' ? Buffer.from(ca).toString()
  : `-----BEGIN CERTIFICATE-----\n${Buffer.from(ca).toString('base64')}\n-----END CERTIFICATE-----\n`
export const remote = (url, project, token, ca) => ({ url, project, token,
  fetch: ca ? through(https, new https.Agent({ keepAlive: true, ca: pem(ca), ALPNProtocols: ['http/1.1'] })) : (...given) => fetch(...given) })

/** `fetch` over an agent, which the built-in one cannot take. */
const through = ({ request }, agent) => async (url, { method = 'GET', headers = {}, body, signal } = {}) => {
  const bytes = body instanceof Blob ? Buffer.from(await body.arrayBuffer()) : Buffer.from(body ?? '')
  return new Promise((resolve, reject) => {
    const sent = request(url, { agent, method, signal, headers: { ...headers, 'Content-Length': bytes.length } }, answer => {
      const empty = [204, 304].includes(answer.statusCode)
      resolve(new Response(empty ? null : Readable.toWeb(answer), { status: answer.statusCode, headers: answer.headers }))
    })
    sent.on('error', reject).end(bytes)
  })
}
