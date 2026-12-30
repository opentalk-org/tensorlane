// Apps activity view: displays `[app.*]` entries from `tl.toml` and active
// external app tokens, their granted scopes (`read`/`write`/`actors`/`secrets`),
// quotas and a Mint token control. A scanning local window also opens and
// stops the checkout's apps (run.js); elsewhere `tl app run` runs them.
import { h as domH, icon } from '../../lib/h.js'
import { html, mountView, useStore, useState, useEffect, useCallback, Icon, Loading, Empty } from '../../lib/preact.js'
import { isAbort } from '../../lib/life.js'
import { CHECKOUT, db, sourceSnapshot } from '../../host.js'
import { dialog } from '../../shell/dialog.js'
import { toast } from '../../shell/toast.js'
import { bytes, count } from '../../lib/format.js'
import { APP_LIMITS, runsApps, appOf, checkApp, openApp, stopApp } from './run.js'

// Grants as label | chips rows; limits as cells.
const GRANTS = [['Read', 'read'], ['Write', 'write'], ['Actors', 'actors'], ['Secrets', 'secrets'], ['Origins', 'allowed_origins']]

function AppCard({ app, onMint }) {
  const run = app.here && app.entry && appOf(app.name)
  const stop = () => stopApp(app.name).catch(e => toast(e.message, 'error'))
  const quotas = [
    ['Requests/s', count(APP_LIMITS.requests_per_s)],
    ['Rows an answer', count(APP_LIMITS.rows)],
    ['Size an answer', bytes(APP_LIMITS.bytes)],
    ['Upload a minute', bytes(APP_LIMITS.upload_bytes_per_min)],
  ]
  return html`<article class="apps-card">
    <header class="apps-card-head">
      <strong>${app.name}</strong>
      ${app.entry ? html`<code class="apps-entry" title=${app.entry}>${app.entry}</code>` : null}
      <span class="grow" />
      ${run?.status === 'running' ? html`<button class="btn small" onClick=${stop}><${Icon} name="stop" />Stop</button>` : null}
      ${run ? html`<button class="btn primary small" onClick=${() => openApp(app.name)}><${Icon} name="play" />Open</button>` : null}
      <button class="btn ghost icon small" title="Mint token" onClick=${() => onMint(app)}><${Icon} name="key" /></button>
    </header>
    <dl class="apps-grants">
      ${app.entry && !run ? html`<dt>Run</dt><dd title="Run this in the project folder; it prints the app’s address"><code class="apps-chip apps-run">tl app run ${app.name}</code></dd>` : null}
      ${GRANTS.map(([label, key]) => html`<dt key=${label}>${label}</dt><dd>${app[key]?.length
        ? app[key].map(s => html`<code key=${s} class="apps-chip">${s}</code>`)
        : html`<span class="faint">None</span>`}</dd>`)}
    </dl>
    <div class="apps-quotas">${quotas.map(([label, value]) => html`<div key=${label}><span class="k">${label}</span><code>${value}</code></div>`)}</div>
  </article>`
}

function AppsPage() {
  const st = useStore(['view', 'tab', 'data', 'branch', 'commit', 'local', 'apps'])
  if (st.view !== 'run' || st.tab !== 'apps') return null
  const snapshot = sourceSnapshot()
  if (!snapshot) return html`<${Loading} />`
  return html`<${Apps} key=${snapshot.query} snapshot=${snapshot} />`
}

/** `read data.tlane:clips, run`: each permission with the items it is narrowed to. */
const allows = allow => Object.entries(allow)
  .map(([permission, items]) => [permission, ...(items ?? [])].join(' ')).join(', ')

function Apps({ snapshot }) {
  const [apps, setApps] = useState(null)
  const [tokens, setTokens] = useState([])
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState(null)
  const [tick, setTick] = useState(0)

  const refresh = useCallback(() => setTick(n => n + 1), [])

  useEffect(() => {
    const ctrl = new AbortController()
    let alive = true
    setBusy(true)
    setErr(null)
    ;(async () => {
      try {
        const listed = at => at ? db(snapshot.branch).apps.list({ at, signal: ctrl.signal }) : []
        const shown = await listed(snapshot.at)
        // Apps run from the checkout, which may declare others than the shown run.
        const here = !runsApps() ? [] : snapshot.local ? shown : await listed(CHECKOUT)
        if (!alive) return
        const known = new Set(here.map(app => app.name))
        for (const { name } of here) checkApp(name).catch(() => {})
        setApps([...here.map(app => ({ ...app, here: true })), ...shown.filter(app => !known.has(app.name))])
        // Only who may manage tokens sees them.
        const issued = await db().tokens.list().catch(() => [])
        if (alive) setTokens(issued ?? [])
      } catch (e) {
        if (!alive || isAbort(e)) return
        setErr(e)
        setApps([])
        setTokens([])
      } finally {
        if (alive) setBusy(false)
      }
    })()
    return () => { alive = false; ctrl.abort() }
  }, [snapshot.query, snapshot.fingerprint, tick])

  async function onMint(app) {
    const appName = app.name
    try {
      const allow = Object.fromEntries(Object.entries({ read: app.read, edit: app.write, call: app.actors, 'read-secret': app.secrets })
        .filter(([, items]) => items.length))
      const { secret: tokenVal } = await db().tokens.create(appName, { allow, origins: app.allowed_origins, limits: APP_LIMITS })
      dialog(`Token: ${appName}`,
        domH('p.muted', domH('code', 'TL_TOKEN')),
        domH('pre.raw.apps-token', { 'data-secret': '' }, tokenVal),
        domH('div.apps-actions',
          domH('button.btn.primary', {
            onClick: async () => { await navigator.clipboard?.writeText(tokenVal); toast('App token copied') },
          }, icon('copy'), 'Copy token')))
      refresh()
    } catch (e) {
      toast(`Could not mint token for ${appName}: ${e.message}`, 'error')
    }
  }

  const list = apps || []
  const meta = `${count(list.length)} ${list.length === 1 ? 'app' : 'apps'}`
    + (tokens.length ? `, ${count(tokens.length)} tokens` : '')

  return html`
    <div class="viewbar">
      <span class="faint">${meta}</span>
      <span class="grow" />
      <button class="btn ghost icon" title="Refresh" disabled=${busy} onClick=${refresh}>
        <${Icon} name="refresh" />
      </button>
    </div>
    <div class="apps-body">
      ${!apps ? html`<${Loading} />` : html`
        ${err ? html`<div class="err-box">${err.message}</div>` : null}
        ${list.length
          ? html`<div class="apps-grid">${list.map(app => html`<${AppCard} key=${app.name} app=${app} onMint=${onMint} />`)}</div>`
          : html`<${Empty} title="No apps here" text="An app is a program that reads or writes this project’s tables with its own limited token. Declare one as [app.<name>] in tl.toml to list it." />`}
        ${tokens.length > 0 ? html`<section class="apps-tokens">
          <h4>Tokens</h4>
          <table class="fleet-nodes">
            <thead><tr>${['Name', 'Token ID', 'Allows', 'Limits', 'Expires'].map(x => html`<th key=${x}>${x}</th>`)}</tr></thead>
            <tbody>
              ${tokens.map(t => html`<tr key=${t.id}>
                <td class="mono">${t.name}</td>
                <td class="mono" title=${t.id}>${t.id.slice(0, 12)}</td>
                <td class="mono">${allows(t.access.allow)}</td>
                <td class="mono">${Object.entries(t.access.limits).map(([name, most]) => `${name} ${count(most)}`).join(', ') || 'none'}</td>
                <td>${t.access.expires_at_s ? new Date(t.access.expires_at_s * 1000).toLocaleString() : 'never'}</td>
              </tr>`)}
            </tbody>
          </table>
        </section>` : null}
      `}
    </div>
  `
}

export function render(_tab, root) {
  return mountView(root, AppsPage)
}
