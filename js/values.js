// Values as JSON carries them. Integers beyond 2^53, NaN and infinities are
// text on the wire and restored from the column's type. Bytes are hex in
// answers and base64 in edits.

const WHOLE = new Set(['Int64', 'UInt64']), FLOAT = new Set(['Float16', 'Float32', 'Float64'])

const fromHex = text => Uint8Array.from({ length: text.length / 2 }, (_, i) => parseInt(text.slice(2 * i, 2 * i + 2), 16))
export const toHex = bytes => [...bytes].map(byte => byte.toString(16).padStart(2, '0')).join('')

/** A file a project stores apart from the row. As text it is what `files.url` takes, so it fits an attribute. */
export class FileRef {
  constructor(descriptor, length = null, hash = null) {
    // The address of a file ends with its size.
    Object.assign(this, { descriptor, length: length ?? Number(new DataView(descriptor.buffer, descriptor.byteOffset).getBigUint64(44, true)), hash })
  }
  static from(file) { return file instanceof FileRef ? file : new FileRef(fromHex(String(file))) }
  toString() { return toHex(this.descriptor) }
}

/** How to restore one value of a type, null when JSON already has it. */
function reader(type) {
  if (WHOLE.has(type)) return value => typeof value === 'string' ? BigInt(value) : value
  if (FLOAT.has(type)) return value => typeof value === 'string' ? Number(value) : value
  if (type === 'Bytes') return fromHex
  if (type === 'File') return value => new FileRef(fromHex(value))
  if (type?.List) {
    const item = reader(type.List)
    return item && (values => values.map(value => value === null ? null : item(value)))
  }
  if (!type?.Struct) return null
  const read = restorer(type.Struct), names = type.Struct.map(field => field.name)
  // One column may hold small files in the row and large ones apart.
  if (names.join() === 'inline,descriptor') return value => { read([value]); return value.descriptor ?? value.inline }
  return value => read([value])[0]
}

/** A function that restores rows of these columns in place. */
export function restorer(columns) {
  const readers = columns.map(column => [column.name, reader(column.type)]).filter(([, read]) => read)
  return rows => {
    for (const row of rows) for (const [name, read] of readers) if (row[name] !== null) row[name] = read(row[name])
    return rows
  }
}

const PIECE = 0x8000
function base64(bytes) {
  let text = ''
  for (let i = 0; i < bytes.length; i += PIECE) text += String.fromCharCode(...bytes.subarray(i, i + PIECE))
  return btoa(text)
}

/** One row or argument as JSON text. */
export const encode = value => JSON.stringify(value, function (key, plain) {
  // Bytes are read before `toJSON`, which a Node Buffer has.
  const own = this[key]
  if (own instanceof Uint8Array) return base64(own)
  if (own instanceof FileRef) return { file: String(own) }
  if (JSON.isRawJSON?.(own)) return own
  if (typeof plain === 'bigint') return Number.isSafeInteger(Number(plain)) ? Number(plain) : String(plain)
  if (typeof plain === 'number' && !Number.isFinite(plain)) return String(plain)
  return plain
})

/** A bigint as a JSON number, and back. `JSON.parse` alone would round it. */
export function whole(value) {
  if (Number.isSafeInteger(Number(value))) return Number(value)
  if (!JSON.rawJSON) throw TypeError('this JavaScript engine cannot send an integer beyond 2^53')
  return JSON.rawJSON(String(value))
}
export const parseExact = text => JSON.parse(text, (_, value, context) => {
  if (!Number.isInteger(value) || Number.isSafeInteger(value)) return value
  if (!context) throw TypeError('this JavaScript engine cannot read an integer beyond 2^53')
  return /^-?\d+$/.test(context.source) ? BigInt(context.source) : value
})

function scalar(value) {
  if (value === null || value === undefined) return 'Null'
  if (typeof value === 'boolean') return { Bool: value }
  if (typeof value === 'string') return { Text: value }
  if (value instanceof Date) return { Text: value.toISOString() }
  if (typeof value === 'number') return Number.isSafeInteger(value) ? { Int: value } : { Float: value }
  if (typeof value === 'bigint') return { Int: whole(value) }
  throw TypeError('a query parameter is text, a boolean, a date, null or a number')
}

/** `?` takes a list of values and `:name` an object. */
export const parameters = given => ({
  positional: Array.isArray(given) ? given.map(scalar) : [],
  named: Array.isArray(given) || !given ? {} : Object.fromEntries(Object.entries(given).map(([name, value]) => [name, scalar(value)])),
})
