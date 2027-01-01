// Collapsed `fn` boxes (ui/workbench/graph/collapse.js): their model, for graph-model.js, and what the graph view
// (graph/view.js) draws of them and of cards too small for their columns, for graph-layout.js.
import { strict as assert } from 'node:assert'
import { readFileSync } from 'node:fs'
import { collapse, enclosingCollapsed, fnMatches, prune, seeded, topFnScopes, topsOf } from '../../../workbench/graph/collapse.js'
import { layoutInput, sockets, wireKey } from '../../../workbench/graph/layout.js'
import { expand } from '../../../workbench/graph/loops.js'
import { model } from '../../../workbench/graph/model.js'

const FILE = { key: 'file:a.tlane', kind: 'file', label: 'a.tlane' }, LOOP = { key: 'loop:l', kind: 'loop', label: 'loop l' }
const fn = (key, label) => ({ key, kind: 'fn', label, at: { file: 'a.tlane', range: { start: { line: 4, character: 0 } } } })
const OUTER = fn('call:1', 'outer(src)'), INNER = fn('call:1>call:2', 'inner(x)'), OTHER = fn('call:3', 'other(y)')
const card = (title, scopes, more) => ({ id: 't:' + title, type: 'table', kind: 'python', key: 'a.tlane:' + title, title, file: 'a.tlane', aliases: [], status: 'stored',
  columns: [{ name: 'v', type: 'int', producer: title }, { name: 'w', type: 'int', producer: title }], scopes: [FILE, ...scopes], wired: { in: new Set(['v']), out: new Set(['v']) }, ...more })
const wire = (from, to, kind = from[1] ? 'column' : 'row') => ({ id: [...from, ...to, kind].join('|'), from: { card: 't:' + from[0], column: from[1] }, to: { card: 't:' + to[0], column: to[1] }, kind })
const ends = g => g.wires.map(w => [w.from.card, w.from.column, w.to.card, w.to.column, w.kind].join(' ')).sort()

/** `src` feeds `head` in `outer`, which calls `inner` (`deep`, `made`) and returns `made` and `head`. */
function nested() {
  return { cards: [card('src', []), card('head', [OUTER], { rows: 1200 }), card('deep', [OUTER, INNER], { status: 'failed' }), card('made', [OUTER, INNER]), card('sink', []), card('tail', [])],
    wires: [wire(['src', 'v'], ['head', '§op']), wire(['src', 'v'], ['deep', '§op']), wire(['src', 'w'], ['deep', '§op']), wire(['src', null], ['head', '§op']), wire(['head', 'v'], ['deep', '§op']), wire(['deep', 'v'], ['made', '§op']),
      wire(['made', null], ['sink', '§op']), wire(['made', 'v'], ['sink', '§op']), wire(['made', 'w'], ['sink', '§op']), wire(['head', null], ['tail', null])] }
}

export function checkCollapse() {
  const full = nested(), before = structuredClone(full)
  assert.equal(collapse(full, new Set()), full)
  assert.equal(collapse(full, undefined), full)
  assert.equal(collapse(full, new Set(['gone'])), full)

  // The outer box takes the inner one with it, whether that is collapsed too or not.
  const shut = collapse(full, new Set([OUTER.key]))
  assert.deepEqual(collapse(full, new Set([OUTER.key, INNER.key])), shut)
  assert.deepEqual(shut.cards.map(c => c.id), ['t:src', 'f:call:1', 't:sink', 't:tail'])
  const { wired, members, ...one } = shut.cards[1]
  assert.deepEqual(one, { id: 'f:call:1', type: 'fn', kind: 'fn', key: 'call:1', title: 'outer(src)', scope: OUTER, file: 'a.tlane', aliases: [], scopes: [FILE], status: 'failed', opLine: false, op: null, row: null,
    columns: [{ name: 'head', type: '1.2K rows', producer: 'call:1', member: 't:head', index: 0 }, { name: 'made', type: '2 cols', producer: 'call:1', member: 't:made', index: 1 }] })
  assert.deepEqual(members, full.cards.slice(1, 4))
  // Into the header, out of the outputs, none inside, and one for each pair of ends: that of a column goes first.
  assert.deepEqual(ends(shut), ['f:call:1 head t:tail  row', 'f:call:1 made t:sink §op column', 't:src  f:call:1  row', 't:src v f:call:1  column', 't:src w f:call:1  column'])
  assert.deepEqual([[...wired.in], [...wired.out].sort()], [[''], ['head', 'made']])
  assert.deepEqual([...shut.cards[0].wired.out].sort(), ['', 'v', 'w'])
  assert.deepEqual(full, before, 'the whole model stays as it was')

  // What a call keeps to itself is never stored: that is its state only where nothing else is.
  const state = (...members) => collapse({ cards: members.map(([status, more], i) => card('m' + i, [OTHER], { status, ...more })), wires: [] }, new Set([OTHER.key])).cards[0].status
  const TEMP = { temp: true }, BOUND = { table: { loop: 'l' } }, OP = { type: 'op' }
  for (const inside of [TEMP, BOUND, OP]) assert.deepEqual([state(['unstored', inside], ['stored']), state(['unstored', inside]), state(['failed', inside], ['stored'])], ['stored', 'unstored', 'failed'])
  assert.deepEqual([state(['unstored'], ['stored']), state(['unstored', { table: { loop: 'l', exports: ['x'] } }], ['stored']), state([null], [undefined])], ['unstored', 'unstored', null])

  // The inner one alone leaves the outer box and the cards beside it.
  const inner = collapse(full, new Set([INNER.key]))
  assert.deepEqual(inner.cards.map(c => [c.id, c.scopes.map(s => s.key)]), [['t:src', ['file:a.tlane']], ['t:head', ['file:a.tlane', 'call:1']], ['f:call:1>call:2', ['file:a.tlane', 'call:1']], ['t:sink', ['file:a.tlane']], ['t:tail', ['file:a.tlane']]])
  assert.deepEqual(inner.cards[2].columns.map(c => c.name), ['made'])
  assert(ends(inner).includes('t:head v f:call:1>call:2  column'))

  // Without readers its last tables are the outputs. Two of one name keep a line each, and all that others read has one.
  const ends3 = { cards: [card('a', [OTHER]), card('b', [OTHER]), { ...card('c', [OTHER]), title: 'b' }], wires: [wire(['a', 'v'], ['b', '§op'])] }
  assert.deepEqual(collapse(ends3, new Set([OTHER.key])).cards[0].columns.map(c => c.name), ['b', 'b (2)'])
  const many = { cards: [card('sink', []), ...Array.from({ length: 12 }, (_, i) => card('t' + i, [OTHER]))], wires: Array.from({ length: 12 }, (_, i) => wire(['t' + i, null], ['sink', '§op'])) }
  const wide = collapse(many, new Set([OTHER.key])), at = sockets(wide.cards[1], false)
  assert.equal(wide.wires.length, 12)
  assert(wide.wires.every(w => at.has(w.from.column)))

  // Two calls in one loop: the wire of the previous iteration has the ends of another and stays its own, also in the layout.
  const round = collapse({ cards: [card('p', [LOOP, OUTER]), card('q', [LOOP])], wires: [wire(['q', null], ['p', '§op']), wire(['q', null], ['p', '§op'], 'prev'), wire(['p', null], ['p', '§op'], 'prev')] }, new Set([OUTER.key]))
  assert.deepEqual(round.wires.map(w => w.kind), ['row', 'prev'])
  assert.equal(new Set(round.wires.map(wireKey)).size, 2)
  assert.deepEqual(round.cards[0].scopes, [FILE, LOOP])

  assert.deepEqual([...topFnScopes(full)], [OUTER.key])
  const both = new Set([OUTER.key, INNER.key, 'gone'])
  assert.deepEqual([enclosingCollapsed(full, both, 't:made'), enclosingCollapsed(full, both, 't:head'), enclosingCollapsed(full, both, 't:src'), enclosingCollapsed(full, both, 'none')], [[OUTER.key, INNER.key], [OUTER.key], [], []])
  prune(full, both)
  assert.deepEqual([...both], [OUTER.key, INNER.key])
  const named = text => c => [c.title, ...c.columns.map(x => x.name)].some(x => x.includes(text))
  assert.deepEqual(['outer', 'deep', 'w', 'tail'].map(text => fnMatches(shut.cards[1], named(text))), [true, true, true, false])

  // A collapsed box starts where its cards were, and they keep their order for when it opens.
  const tops = seeded(new Map([['t:src', 0], ['t:head', 50], ['t:made', 90]]), shut.cards)
  assert.equal(tops.get('f:call:1'), 50)
  assert.deepEqual([...topsOf(shut.cards, new Map(shut.cards.map((c, i) => [c.id, { x: 0, y: i * 200 }])), tops)], [['t:src', 0], ['f:call:1', 200], ['t:head', 200], ['t:made', 240], ['t:sink', 400], ['t:tail', 600]])

  // A real pipeline: every wire has its cards and lines, and the layout has a socket for each.
  const real = model(expand(boxed())), closed = collapse(real, topFnScopes(real)), byId = new Map(closed.cards.map(c => [c.id, c]))
  assert.equal(closed.cards.length, real.cards.length - 2)
  for (const { from, to } of closed.wires) for (const { card: id, column } of [from, to]) assert(column == null || sockets(byId.get(id), false).has(column), `${id} ${column}`)
  assert.equal(layoutInput(closed.cards, closed.wires).cards.length, closed.cards.length)
}

/** demo_rl with a second call, `score(…)`, that makes two of its tables. */
function boxed() {
  const data = JSON.parse(readFileSync(new URL('demo_rl.json', import.meta.url), 'utf8'))
  for (const name of ['gold_eval', 'eval_delta']) {
    const range = { start: { line: 200, character: 0 }, end: { line: 201, character: 0 } }
    data.tables.find(t => t.name === 'data.tlane:' + name).expansion = [{ function: 'score', call: { file: 'data.tlane', range }, body: { file: 'data.tlane', range } }]
  }
  return data
}

/** Zoomed out, the state's dot is in its card and clear of the name, also on a call with one output. */
async function checkDots(page, box) {
  await page.locator('.gtools .zoom').click()
  for (const [steps, zoom] of [[4, '48%'], [8, '12%']]) {
    for (let i = 0; i < steps; i++) await page.locator('.gtools [title^="Zoom out"]').click()
    assert.equal(await page.locator('.gtools .zoom').innerText(), zoom)
    assert.deepEqual([await box.count(), await box.locator('.far-meta + .st .dot').count()], [1, 1])
    assert.deepEqual(await page.evaluate(() => [...document.querySelectorAll('.card:has(.dot)')].filter(el => {
      const [card, name, dot] = [el, el.querySelector('.name'), el.querySelector('.dot')].map(e => e.getBoundingClientRect())
      const inside = dot.width > 0 && dot.left >= card.left && dot.right <= card.right && dot.top >= card.top && dot.bottom <= card.bottom
      return !inside || dot.left < name.right && dot.top < name.bottom
    }).map(el => el.dataset.card)), [], zoom)
  }
}

/** What comes out of a box while the whole graph is still to be fitted is centered after that. */
async function checkArrival(page) {
  const off = await page.evaluate(async () => {
    const ask = window.requestAnimationFrame, cancel = window.cancelAnimationFrame, held = new Map(), until = async ok => { while (!ok()) await new Promise(done => setTimeout(done, 10)) }
    let last = 0
    window.requestAnimationFrame = fn => { held.set(--last, fn); return last }
    window.cancelAnimationFrame = id => { held.delete(id) || cancel(id) }
    document.querySelector('.gtools [title="Re-run layout"]').click()
    await until(() => held.size)
    const first = last
    window.set({ sel: { table: 'data.tlane:qc_summary' } })
    await until(() => last < first && held.size)
    Object.assign(window, { requestAnimationFrame: ask, cancelAnimationFrame: cancel })
    for (const fn of held.values()) fn(performance.now())
    const card = document.querySelector('.card.selected[data-card$=":qc_summary"]').getBoundingClientRect(), view = document.querySelector('.viewport').getBoundingClientRect()
    window.set({ sel: {} })
    return [card.left - view.left - view.width / 2, card.top - view.top - view.height / 2]
  })
  assert(off.every(d => Math.abs(d) < 2), JSON.stringify(off))
}

export async function checkCollapseView(page, card) {
  await page.evaluate(data => window.set({ data: { ...data, can_run: false }, sel: {} }), boxed())
  await page.waitForFunction(() => document.querySelector('.gtools .fold-all:not([hidden])'))
  const all = page.locator('.gtools .fold-all'), count = selector => page.locator('.graph ' + selector).count(), world = () => page.locator('.world').evaluate(el => el.style.transform)
  /** The cards of the graph; the page has only those near the view. */
  const total = () => page.evaluate(async () => Number((await import('/workbench/lib/screen.js')).partOf('lineage').describe(false).in_view.split(' ')[2]))
  const boxes = n => page.waitForFunction(n => document.querySelectorAll('.card.fn').length === n, n)
  await page.locator('.viewport').press('f')

  // Too small for its columns, a card says what makes it and how much it is.
  while (!await page.locator('.viewport.far').count()) await page.locator('.gtools [title^="Zoom out"]').click()
  const facts = name => card(name).locator('.far-meta').innerText()
  assert.deepEqual([await facts('qc_summary'), await facts('gold_eval')], ['summarize_qc, 1 row, 3 cols', 'input, 3 rows, 5 cols'])
  assert.deepEqual([await count('.col'), await count('.sock')], [0, 0])
  const texts = await page.locator('.far-meta').allInnerTexts()
  assert(texts.length > 5 && texts.every(text => text && !/[—–·;]/.test(text)), JSON.stringify(texts))
  // It ends above the state's dot or is not shown at all.
  assert.deepEqual(await page.evaluate(() => [...document.querySelectorAll('.card')].filter(el => {
    const meta = el.querySelector('.far-meta')?.getBoundingClientRect(), name = el.querySelector('.name').getBoundingClientRect(), box = el.getBoundingClientRect(), dot = el.querySelector('.dot')?.getBoundingClientRect()
    return meta && meta.left < box.right && (meta.bottom > (dot?.top ?? box.bottom) + 1 || meta.top < name.bottom - 1)
  }).map(el => el.dataset.card)), [])

  // One box, by the button in its corner: zoom and pan stay.
  await page.locator('.gtools .zoom').click()
  await page.evaluate(() => window.set({ sel: { table: 'data.tlane:qc_summary' } }))
  await page.waitForFunction(() => document.querySelector('.card.selected[data-card$=":qc_summary"]'))
  assert.equal(await count('.far-meta'), 0)
  await page.evaluate(() => window.set({ sel: {} }))
  const toggle = page.locator('.frame.fn').filter({ hasText: 'audio_qc_stage' }).locator('.frame-toggle'), corner = await toggle.boundingBox(), size = page.viewportSize()
  await page.mouse.move(700, 450)
  await page.mouse.wheel(corner.x - size.width / 2, 0)
  await page.mouse.wheel(0, Math.max(-39, Math.min(39, corner.y - size.height / 2)))
  await page.waitForTimeout(50)
  const still = await world(), cards = await total()
  await toggle.click()
  await boxes(1)
  assert.equal(await world(), still)
  assert.equal(await total(), cards - 1)
  assert.equal(await count('.viewport.dragging'), 0)
  const shut = page.locator('.card.fn')
  assert.match(await shut.locator('.hd').innerText(), /audio_qc_stage[\s\S]*2 cards/)
  assert.deepEqual([await card('qc_summary').count(), await shut.locator('.cname').allInnerTexts()], [0, ['audio_clips']])
  assert.equal(await all.getAttribute('title'), 'Expand all fn boxes')

  // It expands by a double click, its button, its menu and Enter; a click selects it.
  const again = async () => { await boxes(0); await toggle.click(); await boxes(1) }
  await shut.locator('.name').dblclick()
  await again()
  await shut.locator('.card-expand').click()
  await again()
  await shut.locator('.name').click({ button: 'right' })
  assert.deepEqual(await page.locator('.menu .grow').allInnerTexts(), ['Expand fn', 'Open call in .tlane'])
  await page.locator('.menu').getByText('Expand fn').click()
  await again()
  await shut.locator('.name').click()
  await page.locator('.card.fn.selected').waitFor()
  assert.deepEqual(await page.evaluate(() => window.state.sel), {})
  await page.waitForTimeout(450)   // no double click with the next one
  await page.locator('.gtools .zoom').focus()
  await page.keyboard.press('Enter')
  await page.waitForTimeout(200)
  assert.equal(await count('.card.fn.selected'), 1, 'Enter on a button is only that button\'s')
  await page.locator('.viewport').focus()
  await page.keyboard.press('Enter')
  await again()
  assert.equal(await count('.card.fn.selected'), 0, 'collapsed again, it is not selected')
  await checkDots(page, shut)
  await checkArrival(page)
  await toggle.click()
  await boxes(1)

  // What is selected in it comes out: from elsewhere and from the search. Collapsed after that, the box has the selection.
  await page.evaluate(() => window.set({ sel: { table: 'data.tlane:qc_summary' } }))
  await page.locator('.card.selected[data-card$=":qc_summary"]').waitFor()
  await again()
  await page.locator('.card.fn.selected').waitFor()
  await page.evaluate(() => window.set({ data: { ...window.state.data } }))
  await page.waitForTimeout(300)
  assert.equal(await count('.card.fn.selected'), 1, 'other data leaves it collapsed')
  await page.locator('.gtools .search').fill('qc_summ')
  await page.locator('.card.fn.hit').waitFor()
  await page.locator('.gtools .search').press('Enter')
  await page.locator('.card.selected[data-card$=":qc_summary"]').waitFor()
  // So does a table that the box lists; its own name finds the box.
  const find = async text => { await page.locator('.gtools .search').fill(text); await page.locator('.gtools .search').press('Enter') }
  await again()
  await find('audio_clips')
  await page.locator('.card.selected[data-card$=":audio_clips"]').waitFor()
  await again()
  await find('audio_qc_stage(')
  await page.locator('.card.fn.selected').waitFor()
  await page.locator('.gtools .search').fill('')
  await all.click()
  await boxes(0)
  await page.locator('.viewport').press('f')   // both in view
  await all.click()
  await boxes(2)
  assert.equal(await count('.card.fn.selected'), 0)
  await all.click()
  await boxes(0)

  // All of them at once.
  await page.evaluate(() => window.set({ sel: {} }))
  await page.locator('.viewport').press('f')
  const whole = await total()
  assert.deepEqual([await all.getAttribute('title'), await all.getAttribute('aria-pressed')], ['Collapse all fn boxes', 'false'])
  await all.click()
  await boxes(2)
  assert.deepEqual([await total(), await all.getAttribute('title'), await all.getAttribute('aria-pressed'), await count('.frame.fn')], [whole - 2, 'Expand all fn boxes', 'true', 0])
  await all.click()
  await boxes(0)
  assert.deepEqual([await total(), await count('.frame.fn')], [whole, 2])

  // In Changes the box has the first mark in rank of its cards.
  assert.deepEqual(await page.evaluate(async () => {
    const { marks } = await import('/workbench/views/changes/map.js'), { collapse, topFnScopes } = await import('/workbench/graph/collapse.js')
    const { model } = await import('/workbench/graph/model.js'), { expand } = await import('/workbench/graph/loops.js'), whole = model(expand(window.state.data))
    const op = (name, status) => { const n = window.state.data.nodes.find(n => n.name === name); return { id: n.id, name, node: n, reasons: [], status } }
    const mark = marks({ after: window.state.data, tables: [], ops: [op('summarize_qc', 'recomputed'), op('compute_snr', 'failed')] })
    return collapse(whole, topFnScopes(whole)).cards.filter(c => c.type === 'fn').map(c => mark(c)?.word ?? null)
  }), ['failed', null])

  // There a box stays selected while a run goes on, and not once something else is picked or closed.
  assert.deepEqual(await page.evaluate(async () => {
    const { render } = await import('/workbench/graph/view.js'), root = document.body.appendChild(document.createElement('div')), until = async ok => { while (!ok()) await new Promise(done => setTimeout(done, 10)) }
    root.style.cssText = 'position: fixed; inset: 0; z-index: 9'
    const source = { data: () => window.state.data, selected: () => ({}), pick() {}, mark: () => null }, close = render(null, root, source), $ = selector => root.querySelector(selector)
    await until(() => $('.fold-all:not([hidden])'))
    $('.fold-all').click()
    await until(() => $('.card.fn'))
    const { x, y } = $('.card.fn .name').getBoundingClientRect(), at = { bubbles: true, button: 0, pointerId: 1, clientX: x + 4, clientY: y + 4 }
    $('.viewport').setPointerCapture = () => {}
    $('.card.fn .name').dispatchEvent(new PointerEvent('pointerdown', at))
    $('.viewport').dispatchEvent(new PointerEvent('pointerup', at))
    const seen = [Boolean($('.card.fn.selected'))]
    for (const show of [false, true]) { source.redraw(show); seen.push(Boolean($('.card.fn.selected'))) }
    close()
    root.remove()
    return seen
  }), [true, true, false])

  // Without calls there is nothing to collapse.
  await page.evaluate(() => window.set({ data: { ...window.state.data, tables: window.state.data.tables.filter(t => t.name === 'data.tlane:raw_sources'), nodes: window.state.data.nodes.filter(n => !n.expansion) } }))
  await page.waitForFunction(() => document.querySelector('.gtools .fold-all[hidden]'))
  await page.evaluate(() => window.set({ data: window.data, sel: {} }))
  await card('eval_delta').waitFor()
}
