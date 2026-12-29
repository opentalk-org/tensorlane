// The SDK (sdks/js/) as one classic script. A view has an opaque origin and can
// import nothing, and its next script expects `tl` at once.
const MODULES = ['errors', 'values', 'wire', 'watch', 'actor', 'runs', 'data', 'index']
let sources = null

async function source(path) {
  const response = await fetch(path, { redirect: 'error' })
  if (!response.ok) throw Error(`Could not load the view client (HTTP ${response.status})`)
  return response.text()
}

/** `view` is `{ project, branch, commit }`. `commit` is only for a version that is not the newest. */
export async function viewClient(view) {
  sources ??= Promise.all([...MODULES.map(name => source(`/workbench/sdk/${name}.js`)), source('/workbench/views/custom/client.js')])
  const text = await sources.catch(error => { sources = null; throw error })
  // Every import is of another module in this script.
  const script = text.map(module => module.replace(/^(import|export \*|export \{).*$/gm, '').replace(/^export /gm, '')).join('\n')
  return `(() => {\n'use strict'\nconst VIEW = ${JSON.stringify(view).replaceAll('<', '\\u003c')}\n${script}\n})()`
}
