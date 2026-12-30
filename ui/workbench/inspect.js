// Pinned reads and SQL through the SDK, as the grid shows them: integers
// beyond 2^53 as digits, bytes as hex, and files as `{ media, mime, length }`
// whose content `media/load.js` reads.
import { FileRef, TensorlaneError, VersionGone } from './sdk/index.js'

/** Rows shown of one SQL statement, and bytes one answer may hold. */
const ROWS = 500, BYTES = 16 << 20

/** Rows of a metadata read, which is of use only whole, and the bytes of its answer. */
export const METADATA_ROWS = 100_000, METADATA_BYTES = 64 << 20

/** `fetch` for reads whose answer is kept in the page: too large a one ends early. */
export const bounded = (fetcher, limit = BYTES) => async (url, init) => {
  const answer = await fetcher(url, init)
  if (!answer.ok || !answer.body) return answer
  let size = 0
  const count = new TransformStream({ transform(chunk, out) {
    size += chunk.length
    if (size > limit) out.error(new TensorlaneError('The result is too large to show. Use a LIMIT or fewer columns'))
    else out.enqueue(chunk)
  } })
  return new Response(answer.body.pipeThrough(count), answer)
}

const starts = (data, text, at = 0) => [...text].every((letter, i) => data[at + i] === letter.charCodeAt(0))
/** The kind of file bytes are, by how they start. */
export function mimeOf(data) {
  if (starts(data, '\x89PNG\r\n\x1a\n')) return 'image/png'
  if (starts(data, '\xff\xd8\xff')) return 'image/jpeg'
  if (starts(data, 'GIF8')) return 'image/gif'
  if (starts(data, 'RIFF') && starts(data, 'WAVE', 8)) return 'audio/wav'
  if (starts(data, 'RIFF') && starts(data, 'WEBP', 8)) return 'image/webp'
  if (starts(data, 'ID3')) return 'audio/mpeg'
  if (starts(data, 'fLaC')) return 'audio/flac'
  if (starts(data, 'OggS')) return 'audio/ogg'
  return starts(data, 'ftyp', 4) ? 'video/mp4' : null
}

let serial = 0
const media = (key, mime, file) => Object.defineProperty({ media: key, mime, length: file.length }, 'file', { value: file })
/** A value as the grid shows it. */
export function shown(value) {
  if (typeof value === 'bigint') return String(value)
  if (value instanceof FileRef) return media(String(value), null, value)
  if (value instanceof Uint8Array) {
    const mime = mimeOf(value)
    return mime ? media('inline' + ++serial, mime, value) : [...value].map(byte => byte.toString(16).padStart(2, '0')).join('')
  }
  if (Array.isArray(value)) return value.map(shown)
  if (!value || typeof value !== 'object') return value
  return Object.fromEntries(Object.entries(value).map(([name, one]) => [name, shown(one)]))
}

/** A column type by its Arrow name. */
function named(type) {
  if (type === 'Bytes' || type === 'File') return 'Binary'
  if (type.List) return `List(${named(type.List)})`
  if (type.Struct) return type.Struct.map(field => field.name).join() === 'inline,descriptor' ? 'Binary' : 'Struct'
  return type
}

/** `{ snapshot, columns, rows, truncated }` of a read, with at most `limit` rows. */
async function page(found, limit) {
  const rows = []
  let truncated = false
  for await (const batch of found.batches()) {
    truncated = rows.length + batch.length > limit
    for (const row of batch.slice(0, limit - rows.length)) rows.push(shown(row))
    if (truncated) break
  }
  const names = found.columns.map(column => column.name)
  if (new Set(names).size < names.length) throw Error('Two result columns have the same name. Name them with AS')
  return { snapshot: found.snapshot, columns: found.columns.map(({ name, type }) => ({ name, type: named(type) })), rows, truncated }
}

/** A page that must hold every row. Marks drawn from a part would be wrong, so more rows than fit are an error. */
async function complete(reading) {
  const found = await reading
  if (found.truncated) throw new TensorlaneError(`This version lists more than ${METADATA_ROWS.toLocaleString('en-US')} rows of metadata, which the page cannot hold`)
  return found
}
export const queryWhole = (db, statement, signal) => complete(query(db, statement, signal, METADATA_ROWS))
export const inspectWhole = (db, statement, read, signal) => complete(inspect(db, statement, read, signal, METADATA_ROWS))

export const query = (db, statement, signal, limit = ROWS) => page(db.sql(statement, undefined, { signal }), limit)

/** Read one commit. An error about output that a clean-up withdrew carries the commit's `evicted` outputs. */
export async function inspect(db, statement, read, signal, limit = ROWS) {
  try {
    return await page(db.inspect(statement, { ...read, signal }), limit)
  } catch (error) {
    if (!(error instanceof VersionGone)) throw error
    // Who may not see the store's state still learns that the version is gone.
    const { evicted } = await db.storage.evicted({ at: read.commit }).catch(() => ({ evicted: null }))
    throw evicted?.length ? Object.assign(error, { evicted }) : error
  }
}
