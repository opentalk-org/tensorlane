// @ts-nocheck: its names come from the modules it is joined with.
// The end of a view's `tl`, after the modules of js/ (see bundle.js), which it
// can name. A view has an opaque origin, so its requests go to the page around
// it, which decides what a view may ask (bridge.js) and holds the token.
const tl = (() => {
  const answers = new Map(), problems = []
  let serial = 0, describer = null
  const say = message => window.parent.postMessage({ __tl: true, ...message }, '*')

  function bridged(path, { method = 'GET', headers = {}, body, signal } = {}) {
    const id = ++serial
    return new Promise((resolve, reject) => {
      signal?.throwIfAborted()
      let rows
      const stop = () => { answers.delete(id); say({ type: 'stop', id }) }
      const stream = new ReadableStream({ start: controller => { rows = controller }, cancel: stop })
      const fail = error => { answers.delete(id); reject(error); try { rows.error(error) } catch { /* it was read to its end */ } }
      signal?.addEventListener('abort', () => { if (answers.has(id)) { stop(); fail(signal.reason) } }, { once: true })
      answers.set(id, ({ answer, chunk, error }) => {
        if (answer) resolve(new Response(stream, answer))
        else if (chunk) rows.enqueue(chunk)
        else if (error) fail(TypeError(error))
        else { answers.delete(id); rows.close() }
      })
      say({ type: 'fetch', id, path, method, headers, body })
    })
  }

  /** The project this view belongs to, at the version the page shows, or any `address`. */
  function connectHere(address, options) {
    if (address || !VIEW) return connect(address, options)
    const db = new Project(new Wire(() => ({ url: '', project: VIEW.project, fetch: bridged })), VIEW.branch, VIEW.commit ?? undefined)
    // A frame without an origin can open no link of the project.
    db.files.url = async file => URL.createObjectURL(await db.files.blob(file))
    return db
  }

  // What `tl ui state` reports: what the page says of itself and what went wrong in it.
  async function describe({ id, full }) {
    const most = full ? 20000 : 1000, cut = text => text.length > most ? text.slice(0, most) + '…' : text
    let own = {}
    try { own = await describer?.(Boolean(full)) ?? {} } catch (error) { own = { errors: [String(error?.message ?? error)] } }
    say({ type: 'described', id, value: JSON.parse(JSON.stringify({
      title: document.title, text: cut(document.body?.innerText.trim() ?? ''), highlighted: cut(String(getSelection() ?? '')) || null, ...own,
      errors: [...problems, ...own.errors || []], loading: document.readyState !== 'complete' || answers.size > 0 || Boolean(own.loading) })) })
  }
  const problem = text => { if (problems.length < 20 && !problems.includes(text)) problems.push(text) }
  addEventListener('error', event => problem(event.message || 'an element failed to load'))
  addEventListener('unhandledrejection', event => problem(String(event.reason?.message ?? event.reason)))
  addEventListener('securitypolicyviolation', event => problem(`blocked ${event.effectiveDirective}: ${event.blockedURI}; a page must be self-contained`))
  addEventListener('message', event => {
    if (event.source !== window.parent || event.data?.__tl !== true) return
    if (event.data.type === 'describe') describe(event.data)
    else answers.get(event.data.id)?.(event.data)
  })

  return { connect: connectHere, FileRef,
    /** `fn(full)` returns plain values that `tl ui state` adds to this page. */
    describe: fn => { describer = fn } }
})()
globalThis.tl = tl
