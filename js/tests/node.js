// node tests/node.js '{"address":…,"token":…,"ca":…,"branch":…}'
import * as sdk from '../index.js'
import { calls } from './calls.js'

const { address, window, ...options } = JSON.parse(process.argv[2])
const connect = token => sdk.connect(address, { ...options, token })
const started = performance.now()
const server = address.startsWith('http') ? sdk.server(new URL(address).origin, options) : null
const failed = await calls({ sdk, window, connect, server, db: sdk.connect(address, options) })
console.log(`${failed} failed in ${Math.round(performance.now() - started)} ms`)
process.exit(failed ? 1 : 0)
