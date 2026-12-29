// The cases of sdks/js/tests/calls.js in a real page, which `crates/tl/tests/api/sdk.py`
// starts like the other SDKs. A local project opens in its `window`, a `tl ui`.
import { chromium } from 'playwright-core'
import { readFileSync } from 'node:fs'
import { pin } from './tls.js'
import { locateChromium } from './workbench.js'

const { address, window, project, token, ca, branch } = JSON.parse(process.argv[2])
const url = window ? `${window}/${project}` : address
const browser = await chromium.launch({ executablePath: locateChromium(), headless: true, args: ['--disable-dev-shm-usage', ...ca ? [pin(ca)] : []] })
let failed = 1
try {
  const page = await browser.newPage(), { origin } = new URL(url)
  page.on('console', message => console.log(message.text()))
  await page.route('**/workbench/sdk/tests/calls.js', route => route.fulfill({
    contentType: 'text/javascript', body: readFileSync(new URL('../../sdks/js/tests/calls.js', import.meta.url), 'utf8'),
  }))
  await page.goto(origin)
  failed = await page.evaluate(async ({ url, window, options }) => {
    const sdk = await import('/workbench/sdk/index.js'), { calls } = await import('/workbench/sdk/tests/calls.js')
    const connect = token => sdk.connect(url, { ...options, token })
    return calls({ sdk, window, connect, server: sdk.server(location.origin, options), db: connect(options.token) })
  }, { url, window, options: { branch, ...token && { token } } })
} finally {
  await browser.close()
}
process.exit(failed ? 1 : 0)
