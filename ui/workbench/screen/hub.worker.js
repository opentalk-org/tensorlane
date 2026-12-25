// The shared worker all tabs of this browser connect to (see client.js).
import { attach } from './client.js'

const worker = /** @type {any} */ (globalThis)
worker.onconnect = event => attach(event.ports[0])
