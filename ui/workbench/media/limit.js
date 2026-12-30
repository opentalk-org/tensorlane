/** At most `n` jobs at a time. The newest waiting job goes first: it is what the person looks at now. */
export function limiter(n) {
  const waiting = []
  let active = 0
  return async job => {
    if (active >= n) await new Promise(r => waiting.push(r))   // the job that ends hands its place over
    else active++
    try { return await job() } finally { waiting.length ? waiting.pop()() : active-- }
  }
}
