// Thin Preact + htm bridge for stateful Workbench views.
// Views using this module get real keyed Virtual DOM diffing, preserved form
// focus / input state, and automatic cleanup on unmount while keeping zero
// build steps and sharing the Workbench store, icons and CSS classes.
import {
  h, render as preactRender, Fragment, html,
  useState, useEffect, useMemo, useRef, useCallback,
} from '../../assets/preact.js'
import { state, on } from './store.js'
import { iconPath } from './h.js'

export { h, Fragment, html, useState, useEffect, useMemo, useRef, useCallback }

/**
 * Mount a Preact component into a `stage.js` page root and return its `dispose` callback.
 * @param {Element} root
 * @param {any} Component
 * @param {Record<string, any>} [props]
 * @returns {() => void}
 */
export function mountView(root, Component, props = {}) {
  preactRender(h(Component, props), root)
  return () => preactRender(null, root)
}

/**
 * Subscribe a Preact component to top-level keys of `lib/store.js` and return `state`.
 * @param {Array<keyof import('./types.js').WorkbenchState | string>} keys
 * @returns {import('./types.js').WorkbenchState}
 */
export function useStore(keys) {
  const [, bump] = useState(0)
  const key = keys.join('|')
  useEffect(() => on(keys, () => bump(n => n + 1)), [key])
  return state
}

/** SVG icon matching `lib/h.js` `icon()` markup and CSS classes. */
export function Icon({ name, cls = '' }) {
  return html`<svg class=${'i ' + cls} viewBox="0 0 24 24" aria-hidden="true"><path d=${iconPath(name)} /></svg>`
}

/** Standard loading / empty / error states matching `lib/h.js` helpers. */
export function Loading({ text = '' }) {
  return html`<div class="state"><div class="spinner" />${text ? html`<p>${text}</p>` : null}</div>`
}

export function Empty({ title, text = '', children = null }) {
  return html`<div class="state"><strong>${title}</strong>${text ? html`<p>${text}</p>` : null}${children}</div>`
}

export function Failure({ error, retry = null }) {
  return html`<div class="state error">
    <${Icon} name="alert" />
    <strong>Could not load</strong>
    <p>${error?.message ?? String(error)}</p>
    ${retry ? html`<button class="btn outline" onClick=${retry}><${Icon} name="refresh" />Retry</button>` : null}
  </div>`
}
