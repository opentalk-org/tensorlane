/** A short random id. `crypto.randomUUID` is missing on plain http, unlike this. */
export const randomId = length => [...crypto.getRandomValues(new Uint8Array(length))].map(n => 'abcdefghjkmnpqrstuvwxyz23456789'[n % 31]).join('')
