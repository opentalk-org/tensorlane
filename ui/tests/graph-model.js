// Regression test for the lineage graph model (ui/workbench/graph/model.js), and for how every
// surface of the Workbench opens what the model holds (ui/workbench/lib/entity.js).
// Run: node ui/tests/graph-model.js
//
// The model's fixture is demo_rl's editor graph (`state.data` tables and nodes). The surfaces show a
// project with Python operations, of which one is called in three places and one fills two tables.
import { execFileSync, spawn } from 'node:child_process'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { strict as assert } from 'node:assert'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { chromium } from 'playwright-core'
import { fnSocket, model } from '../workbench/graph/model.js'
import { anchorsOf } from '../workbench/views/code/text.js'
import { checkCollapse } from './fixtures/model/collapse.js'
import { checkModel } from './fixtures/model/spread.js'
import { locateChromium, until } from './workbench.js'

const data = JSON.parse(readFileSync(new URL('fixtures/model/demo_rl.json', import.meta.url)))
const g = model(data)
const card = title => g.cards.find(c => c.title === title)?.id
const into = (from, to) => g.wires.filter(w => w.from.card === card(from) && w.to.card === card(to))

// A call that groups a table and reads it as a record draws column wires
// only: the grouping domain adds no second, table-level wire from the header.
for (const [from, to, key] of [['audio_clips', 'curated_clips', 'speaker_id'], ['ckpts', 'final_ckpt', null]]) {
  const wires = into(from, to)
  assert.ok(wires.length > 0, `${from} feeds ${to}`)
  assert.deepEqual(wires.filter(w => w.from.column == null), [], `${from} -> ${to} has no header wire`)
  if (key) assert.ok(wires.some(w => w.from.column === key), `${from}.${key} (the group key) is wired into ${to}`)
}

// A table that extends another is marked where it is declared, not on the
// line of the table whose rows it keeps.
const lineOf = name => data.tables.find(t => t.name === name).range.start.line
const marks = anchorsOf(data, 'data.tlane', g)
const on = name => marks.get(lineOf(name)).map(a => a.card.title)
assert.deepEqual(on('data.tlane:recordings'), ['recordings'])
assert.deepEqual(on('data.tlane:gold_eval'), ['gold_eval'])

// What an operation that fills several tables reads ends at its own line, as in a card with its table.
const several = g.cards.filter(c => c.type === 'op' && c.op.kind !== 'Input'), read = g.wires.filter(w => several.some(c => c.id === w.to.card))
assert.ok(read.length > 0)
for (const c of several) assert.deepEqual([...c.wired.in], read.some(w => w.to.card === c.id) ? [fnSocket(c.op.id)] : [], c.title)
for (const check of [checkModel, checkCollapse]) check()
console.log('ok graph model')

const OPS = `from collections.abc import Iterator
from ops._types import Run, Metric

def plus(x: int) -> int:
    return x + 1

def train(xs: Iterator[int]) -> Iterator[Run | Metric]:
    n = sum(xs)
    print('training')
    yield Run(id="r", total=n)
    yield Metric(id="m", loss=0.5)

def step(x: int) -> int:
    return x + 1
`
const CODE = `from "ops/work.py" import plus, train, step

type Run { id: str, total: int }
type Metric { id: str, loss: float }

fn twice(xs) {
  let once = plus(xs.value)
  return once
}

let nums = [1, 2]
let sums = nums extend {
  more = plus(nums.value)
}
let (runs: Run, metrics: Metric) = train(nums.value group all)
let last = loop(max_iters = 2) {
  let seen = [...nums, ...prior]
  let prior = sql\`SELECT value FROM \${seen} WHERE value < 0\`
  let next = step(seen.value)
  return next
}
let again = twice(last)
let direct = plus(again.value)
`
/** The 1-based line of the code that starts with `text`. */
const at = (text, code = CODE) => code.split('\n').findIndex(l => l.trimStart().startsWith(text)) + 1
const PY = 'ops/work.py', TL = 'pipeline.tlane', site = text => `${TL}:${at(text)}`, impl = name => `${PY}:${at('def ' + name, OPS)}`

const binary = resolve(process.env.TL_BIN || 'target/debug/tl')
const root = mkdtempSync(join(tmpdir(), 'tl-entity-')), cwd = join(root, 'orchard')
const env = { ...process.env, HOME: root, XDG_CONFIG_HOME: join(root, '.config') }
for (const name of ['TL_STORE', 'TL_BRANCH', 'TL_AUTH_TOKEN', 'TL_SERVER']) delete env[name]
let browser, session
try {
  execFileSync('git', ['init', '-q', cwd], { env })
  execFileSync(binary, ['init'], { cwd, env })
  mkdirSync(join(cwd, 'ops'))
  writeFileSync(join(cwd, PY), OPS)
  writeFileSync(join(cwd, TL), CODE)
  writeFileSync(join(cwd, 'other.tlane'), 'let far = [9]\n')   // files are boxed where there are several
  writeFileSync(join(cwd, 'tl.toml'), readFileSync(join(cwd, 'tl.toml'), 'utf8') + `\n[run.daily]\ntargets = ["${TL}:nums"]\n`)
  execFileSync(binary, ['check', '--codegen'], { cwd, env })
  execFileSync(binary, ['run', TL], { cwd, env })
  session = spawn(binary, ['ui', '--port', '0', '--json'], { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] })
  const answer = await createInterface({ input: session.stdout })[Symbol.asyncIterator]().next()
  assert(!answer.done, 'No Workbench URL')
  browser = await chromium.launch({ executablePath: locateChromium(env), headless: true, args: ['--disable-dev-shm-usage'] })
  const page = await browser.newPage({ viewport: { width: 1600, height: 1000 } }), errors = []
  page.setDefaultTimeout(10000)
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(JSON.parse(answer.value).url)
  await page.locator('.graph .card').first().waitFor()

  const store = (fn, arg) => page.evaluate(`(async () => (${fn})(await import('/workbench/lib/store.js'), ${JSON.stringify(arg ?? null)}))()`)
  /** What is open: a table's rows, a line of code or a selection in Lineage. */
  const shows = async (want, what) => {
    const now = () => store(({ state }) => {
      if (state.view !== 'run') return state.view
      if (state.tab === 'data') return 'rows ' + state.table?.split(':')[1]
      if (state.tab === 'lineage') return ['lineage', state.sel.table?.split(':')[1] ?? state.data.nodes.find(n => n.id === state.sel.node)?.name, state.sel.column].filter(Boolean).join(' ')
      return state.flash ? `${state.flash.path}:${state.flash.line + 1}` : state.tab.slice(4)
    })
    for (let i = 0; await now() !== want; i++) { if (i > 60) assert.equal(await now(), want, what); await page.waitForTimeout(50) }
  }
  const menu = page.locator('.menu'), labels = () => menu.locator('.grow').allInnerTexts()
  const clicks = async (target, want, what) => { await target.click(); await shows(want, what) }
  /** Open the menu of `target`, compare the views it offers and press the one called `label`. */
  const opens = async (target, views, label, want, how = {}) => {
    await target.click({ button: 'right', ...how })
    const all = await labels(), runs = all.findIndex(l => l.startsWith('Plan & Run'))
    assert.deepEqual(runs < 0 ? all : all.slice(0, runs), views)
    if (label) { await menu.getByText(label, { exact: true }).click(); await shows(want) } else await page.keyboard.press('Escape')
    return runs >= 0
  }

  // What the resolver says of each kind of entity.
  const said = await page.evaluate(async ([PY, TL, plus]) => {
    const { state } = await import('/workbench/lib/store.js'), { callSites, entityMenuItems, facets } = await import('/workbench/lib/entity.js')
    const { expand } = await import('/workbench/graph/loops.js'), nodes = expand(state.data).nodes, id = name => nodes.find(n => n.name === name).id
    const text = (entity, options) => entityMenuItems(entity, options).map(i => i === '-' ? '-' : [i.label, i.hint, i.disabled && 'disabled'].filter(Boolean).join(' | '))
    const inner = expand(state.data).tables.find(t => t.binding === 'seen').name
    return { table: text({ table: TL + ':sums' }), column: text({ table: TL + ':sums', column: 'more' }), base: text({ table: TL + ':sums', column: 'value' }),
      inner: text({ table: inner }), returned: text({ table: TL + ':last' }), train: text({ node: id('train') }), body: text({ node: id('step') }),
      all: text({ file: PY, line: plus }), file: text({ file: TL }), python: text({ file: PY }), helper: text({ file: TL, line: 5, name: 'twice' }), gone: text({ node: 'none' }), none: facets({ table: 'x' }, null),
      here: ['rows', 'tlane', 'impl', 'lineage'].map(here => text({ table: TL + ':direct' }, { here }).length), runs: text({ table: TL + ':sums' }, { runs: true }).slice(3, 5),
      type: text({ file: TL, line: 2 }, { runs: true }), selected: facets({ table: TL + ':sums', column: 'more' }).lineage.sel.column, sites: callSites({ file: PY, line: plus }).map(s => s.label).sort() }
  }, [PY, TL, at('def plus', OPS) - 1])
  const calls = [site('let once'), site('more = plus'), site('let direct')].sort()
  const { all, ...rest } = said
  assert.deepEqual(rest, {
    table: ['Open Rows', `Open in .tlane | ${site('let sums')}`, 'Show in Lineage'],
    column: ['Open Rows', `Open in .tlane | ${site('more = plus')}`, `Open implementation | ${impl('plus')}`, 'Show in Lineage'],
    base: ['Open Rows', `Open in .tlane | ${site('let sums')}`, 'Show in Lineage'],
    inner: ['Open Rows | disabled', `Open in .tlane | ${site('let seen')}`, 'Show in Lineage'],
    returned: ['Open Rows', `Open in .tlane | ${site('let next')}`, `Open implementation | ${impl('step')}`, 'Show in Lineage'],
    train: ['Rows: runs', 'Rows: metrics', `Open in .tlane | ${site('let (runs')}`, `Open implementation | ${impl('train')}`, 'Show in Lineage'],
    body: ['Open Rows', `Open in .tlane | ${site('let next')}`, `Open implementation | ${impl('step')}`, 'Show in Lineage'],
    file: ['Open in .tlane | ' + TL, 'Show in Lineage'],
    python: [said.python[0], 'Open implementation | ' + PY, 'Show in Lineage'], helper: [`Open in .tlane | ${site('fn twice')}`, 'Show in Lineage'],
    gone: [], none: {}, here: [3, 3, 3, 3], runs: ['-', 'Plan & Run sums'], type: [`Open in .tlane | ${site('type Run')}`], selected: 'more', sites: calls })
  assert.match(said.python[0], /^Open in \.tlane \| pipeline\.tlane:\d+$/, 'one place for each file that calls it')
  assert.deepEqual(all.filter(l => l.startsWith('Rows: ')), ['Rows: sums', 'Rows: again', 'Rows: direct'], 'in source order')
  assert.deepEqual(all.filter(l => l.startsWith('Call site: ')).sort(), calls.map(c => 'Call site: ' + c))
  assert.deepEqual(all.slice(-2), [`Open implementation | ${impl('plus')}`, 'Show in Lineage'])

  // Lineage: a card of a table or an operation opens its definition, its count the rows; a box opens its place.
  const lineage = () => store(({ go }) => go.lineage({}))
  const graphCard = name => page.locator('.graph:visible .card').filter({ has: page.locator('.name', { hasText: new RegExp(`^${name}$`) }) })
  await page.locator('.gtools .zoom').click()
  await page.keyboard.press('f')
  const header = name => graphCard(name).locator('.name')
  await header('direct').dblclick()
  await shows(site('let direct'), 'a table with stored rows too')
  await lineage()
  await header('direct').click({ modifiers: ['Control'] })
  await shows(site('let direct'))
  // Right after a plain click too, which is no double click then.
  await lineage()
  await header('direct').click()
  await header('direct').click({ modifiers: ['Control'] })
  await shows(site('let direct'))
  // Between two branches there is no program: a card then opens nothing.
  await page.evaluate(async TL => {
    const { openCard } = await import('/workbench/graph/cardmenu.js'), { state } = await import('/workbench/lib/store.js'), { model } = await import('/workbench/graph/model.js')
    const { data } = state, { cards } = model(data)
    state.data = null
    try { for (const type of ['table', 'op']) openCard(cards.find(c => c.type === type)) } finally { state.data = data }
  }, TL)
  await shows(site('let direct'))
  await lineage()
  await header('seen').dblclick()
  await shows(site('let seen'), 'nothing stored')
  await lineage()
  await header('direct').click()
  await page.keyboard.press('Enter')
  await shows(site('let direct'))
  await lineage()
  const operation = page.locator('.graph .card.op').filter({ hasText: 'metrics' })
  for (const open of [() => operation.locator('.hd').dblclick(), () => operation.locator('.hd').click({ modifiers: ['Control'] }), async () => { await operation.locator('.hd').click(); await page.keyboard.press('Enter') }]) {
    await open()
    await shows(site('let (runs'))
    await lineage()
  }
  await clicks(operation.locator('.fn.link'), impl('train'), 'its name is its code')
  await lineage()
  await opens(operation.locator('.hd'), ['Rows: runs', 'Rows: metrics', 'Open in .tlane', 'Open implementation'], 'Rows: metrics', 'rows metrics')
  await lineage()
  assert(await opens(header('direct'), ['Open Rows', 'Open in .tlane', 'Open implementation'], 'Open implementation', impl('plus')), 'a table runs from there')
  await lineage()
  await graphCard('sums').hover()
  await clicks(graphCard('sums').locator('.card-rows'), 'rows sums')
  await lineage()
  await clicks(graphCard('sums').getByTitle('Open rows of ' + TL + ':sums').filter({ hasText: '2 rows' }), 'rows sums')
  assert.equal(await graphCard('seen').locator('.card-rows, .rows.link').count(), 0)
  for (const [kind, want] of [['fn', site('let again')], ['loop', site('let last')], ['file', TL]]) {
    await lineage()
    await clicks(page.locator(`.frame.${kind} .frame-jump`).filter({ hasText: kind === 'file' ? TL : '' }), want, kind)
  }

  // Explorer: one click is the code, wherever the entry is; the rows are a modifier or a button away.
  const tree = page.locator('#side .tree'), entry = name => tree.locator('.item').filter({ has: page.locator('.name', { hasText: new RegExp(`^${name}( →|$)`) }) })
  for (const path of [TL, PY]) if (!await tree.locator(`.group[title="${path}"][aria-expanded=true]`).count()) {
    if (path === PY && await tree.locator('.folder[aria-expanded=false]').count()) await tree.locator('.folder').first().click()
    await tree.locator(`.group[title="${path}"] .twisty`).click()
  }
  await store(({ set }) => set({ tables: [], table: null, tab: 'lineage', files: [] }))
  await entry('sums').dblclick()
  await shows(site('let sums'))
  assert.deepEqual(await store(({ state }) => [state.tables, state.files]), [[], [TL]], 'a double click opens one tab')
  await entry('sums').click({ modifiers: ['Control'] })
  await shows('rows sums')
  await clicks(entry('plus'), impl('plus'))
  await entry('plus').getByTitle('Show in Lineage').click()
  await until(page, async () => (await import('/workbench/lib/store.js')).state.tab === 'lineage')
  for (const from of [entry('train').first(), entry('train').last()]) await opens(from, ['Rows: runs', 'Rows: metrics', 'Open in .tlane', 'Open implementation', 'Show in Lineage'], 'Open in .tlane', site('let (runs'))
  assert(await opens(entry('sums'), ['Open Rows', 'Open in .tlane', 'Show in Lineage'], 'Show in Lineage', 'lineage sums'))
  await opens(entry('Metric'), ['Open in .tlane'], 'Open in .tlane', site('type Metric'))
  await opens(entry('twice'), ['Open in .tlane', 'Show in Lineage'])
  assert(await opens(tree.locator(`.group[title="${TL}"]`), ['Open in .tlane', 'Show in Lineage']))
  await opens(tree.locator(`.group[title="${PY}"]`), ['Open in .tlane', 'Open implementation', 'Show in Lineage'])

  // Code: a double click selects a word, a badge opens the rows, and Python leads back to its calls.
  const line = (path, n) => page.locator('.sourceview:visible .ln:not(.xln)').nth(n - 1), open = path => store(({ go }, path) => go.source(path), path)
  await open(TL)
  const nums = line(TL, at('let nums'))
  await nums.locator('.tx').getByText('nums').dblclick()
  assert.equal(await page.evaluate(() => getSelection().toString().trim()), 'nums')
  await shows(TL)
  await nums.locator('.tx').getByText('nums').click({ button: 'right' })
  assert.equal(await menu.count(), 0, 'the browser copies a selection')
  await page.evaluate(() => getSelection().removeAllRanges())
  assert(await opens(nums.locator('.tx').getByText('nums'), ['Open Rows', 'Show in Lineage']))
  await opens(line(TL, at('more = plus')).locator('.tx').getByText('plus'), ['Open Rows', 'Open implementation', 'Show in Lineage'], 'Show in Lineage', 'lineage sums more')
  await open(TL)
  await opens(line(TL, at('let (runs')).locator('.tx').getByText('metrics'), ['Open Rows', 'Open implementation', 'Show in Lineage'], 'Open Rows', 'rows metrics')
  await open(TL)
  await clicks(nums.locator('.eol-item'), 'rows nums')
  // A loop's binding that is never stored has no rows to open.
  await open(TL)
  const unstored = line(TL, at('let seen')).locator('.eol-item')
  assert.equal(await unstored.evaluate(el => el.classList.contains('link')), false)
  await clicks(unstored, TL)
  // Each table that is unpacked has a badge of its own; that of an operation that fills several lets one pick.
  const unpacked = line(TL, at('let (runs')).locator('.eol-item.link')
  assert.deepEqual(await unpacked.locator('.eol-name').allInnerTexts(), ['runs', 'metrics'])
  await clicks(unpacked.nth(1), 'rows metrics')
  await open(PY)
  await line(PY, at('def train', OPS)).locator('.eol-item.link').click()
  assert.deepEqual(await labels(), ['Rows: runs', 'Rows: metrics'])
  await clicks(menu.getByText('Rows: runs', { exact: true }), 'rows runs')
  // An answer that never comes leaves the page where it is; an unhandled rejection would be in `errors`.
  await open(TL)
  let refused = 0
  await page.route('**/Editor', route => { refused += Number(route.request().postData().includes('textDocument/definition')); return route.abort() })
  await line(TL, at('let direct')).locator('.tx').getByText('plus').click({ modifiers: ['Control'] })
  for (let seen = -1; !refused || seen !== refused;) { seen = refused; await page.waitForTimeout(600) }   // the SDK asks again after a pause
  await page.unroute('**/Editor')
  await shows(TL)
  await open(PY)
  const chip = n => line(PY, at('def ' + n, OPS)).locator('.call-sites')
  assert.equal(await chip('train').innerText(), '← ' + site('let (runs'))
  await clicks(chip('train'), site('let (runs'))
  await open(PY)
  assert.equal(await chip('plus').innerText(), '← 3 call sites')
  await chip('plus').click()
  assert.deepEqual((await labels()).sort(), calls)
  await clicks(menu.getByText(site('let direct'), { exact: true }), site('let direct'))
  await open(PY)
  await opens(line(PY, at('def train', OPS)).locator('.tx').getByText('train'), ['Rows: runs', 'Rows: metrics', 'Open in .tlane', 'Show in Lineage'])
  for (const jump of [target => target.click({ modifiers: ['Control'] }), async target => { await target.click(); await page.keyboard.press('F12') }]) {
    await open(PY)
    await jump(line(PY, at('def step', OPS)).locator('.tx').getByText('step'))
    await shows(site('let next'))
  }
  await open(TL)
  await line(TL, at('let direct')).locator('.tx').getByText('plus').click()
  await page.keyboard.press('F12')
  await shows(impl('plus'))
  await open(TL)
  await line(TL, at('let direct')).locator('.eol-item').hover()
  const hover = page.locator('.hover.float:visible')
  await hover.getByRole('button', { name: site('let direct') }).waitFor()
  await clicks(hover.getByRole('button', { name: 'Impl' }), impl('plus'))

  // The card of a column is about what computes it, not its table's rows.
  await open(TL)
  await line(TL, at('more = plus')).locator('.tx').getByText('more').hover()
  await hover.locator('.hc-field').waitFor()
  await hover.getByRole('button', { name: site('more = plus') }).waitFor()
  await clicks(hover.getByRole('button', { name: 'Impl' }), impl('plus'))

  // Data: the other views beside SQL, and each column's own.
  await store(({ go }, table) => go.data(table), TL + ':direct')
  const lead = page.locator('.data-lead:visible')
  await until(page, () => document.querySelectorAll('.data-lead button').length === 4)
  assert.deepEqual(await lead.locator('button').allInnerTexts(), ['SQL', 'Lineage', TL, impl('plus').split('/')[1]])
  await clicks(lead.getByText('Lineage'), 'lineage direct')
  await store(({ go }, table) => go.data(table), TL + ':sums')
  await opens(page.locator('.dgrid:visible .th').filter({ hasText: 'more' }), ['Open in .tlane', 'Open implementation', 'Show in Lineage'], 'Open in .tlane', site('more = plus'))
  const CLOSE = ['Close', 'Close Others', 'Close to the Right', 'Close to the Left', 'Close All'], tab = id => page.locator(`#tabsbar [data-tab="${id}"]`)
  await opens(tab(`tbl:${TL}:direct`), ['Open in .tlane', 'Open implementation', 'Show in Lineage', ...CLOSE], 'Open implementation', impl('plus'))
  await opens(tab('src:' + TL), ['Show in Lineage', ...CLOSE])

  // The drawer names operations, which open in Lineage; a finished call's row still opens on its single calls.
  await store(({ layout }) => layout({ bottomOpen: true, drawer: 'calls' }))
  const call = page.locator('table.calls tr.group').filter({ hasText: 'train' })
  await call.locator('td').last().click()
  await page.locator('table.calls tr.sub').first().waitFor()
  await call.getByRole('button', { name: 'train' }).click()
  await until(page, async () => (await import('/workbench/lib/store.js')).state.tab === 'lineage')
  assert.equal(await page.locator('table.calls tr.sub:visible').count() > 0, true, 'the name does not close the row')
  await opens(call, ['Rows: runs', 'Rows: metrics', 'Open in .tlane', 'Open implementation', 'Show in Lineage'], 'Open implementation', impl('train'))

  await store(({ layout }) => layout({ bottomOpen: true, drawer: 'logs' }))
  const logged = page.locator('.log').filter({ hasText: 'training' }).first().locator('button.lo')
  await opens(logged, ['Rows: runs', 'Rows: metrics', 'Open in .tlane', 'Open implementation', 'Show in Lineage'])
  assert.equal(await logged.evaluate(el => el === document.activeElement), true, 'Escape returns the focus')
  await logged.click()
  await until(page, async () => (await import('/workbench/lib/store.js')).state.tab === 'lineage')

  // The palette finds what the .tlane files declare, and opens a table's definition with Cmd/Ctrl+Enter.
  const palette = async (text, key = 'Enter') => { await page.keyboard.press('Control+k'); await page.locator('.pinput').fill(text); await page.locator('.pitem').first().waitFor(); await page.keyboard.press(key) }
  await page.keyboard.press('Control+k')
  await page.locator('.pinput').fill('twice')
  await clicks(page.locator('.pitem', { hasText: 'function, ' + site('fn twice') }), site('fn twice'))
  await palette('t direct', 'Control+Enter')
  await shows(site('let direct'))
  await palette('t direct')
  await shows('rows direct')
  await palette('daily')
  await until(page, async () => { const { state } = await import('/workbench/lib/store.js'); return state.view === 'compare' && state.changes.target === 'daily' })

  // Storage lists the same tables.
  await store(({ set }) => set({ view: 'storage' }))
  const stored = page.locator('.sto-row').filter({ hasText: 'direct' })
  await opens(stored, ['Open Rows', 'Open in .tlane', 'Open implementation', 'Show in Lineage'])
  assert.equal(await stored.evaluate(el => el === document.activeElement), true)
  await clicks(stored.getByRole('button', { name: 'Show direct in Lineage' }), 'lineage direct')

  // The graph of Changes keeps to its page: an operation's name selects its card there.
  await page.evaluate(async () => {
    const { changeMap } = await import('/workbench/views/changes/map.js'), { state } = await import('/workbench/lib/store.js')
    const root = Object.assign(document.createElement('div'), { id: 'changed', style: 'position:fixed;inset:0;z-index:99' }), ops = state.data.nodes.map(n => ({ id: n.id, name: n.name, node: n, reasons: [], status: 'recomputed' }))
    window.picked = []
    document.body.append(root)
    changeMap({ after: state.data, ops, tables: [] }, root, { selected: () => null, pick: item => window.picked.push(item) })
  })
  const changed = page.locator('#changed .card.op').filter({ hasText: 'metrics' })
  await changed.locator('span.fn').click()
  assert.deepEqual(await page.evaluate(() => window.picked.map(p => p.kind)), ['op'])
  await changed.click({ button: 'right' })
  assert.deepEqual([await menu.count(), await page.locator('#changed :is(.fn.link, .frame-jump, .card-rows)').count()], [0, 0])
  await shows('lineage direct')
  assert.deepEqual(await page.evaluate(async () => {
    const { frameEl } = await import('/workbench/graph/render.js'), { capped } = await import('/workbench/lib/entity.js'), box = { kind: 'dep', alias: 'up', label: '@up' }
    return [...[true, false].map(shown => frameEl(box, shown).querySelectorAll('.dep-badge').length), capped([1, 2, 3, 4, 5, 6, 7, 8], n => ({ label: n })).at(-1).label]
  }), [1, 0, '…and 2 more'], 'a dependency opens its project from Lineage only')

  // The details beside it leave for Lineage by a button, unless the opened version has no such card.
  assert.deepEqual(await page.evaluate(async TL => {
    const { opDetail, tableDetail } = await import('/workbench/views/changes/data.js'), { state } = await import('/workbench/lib/store.js')
    const node = state.data.nodes.find(n => n.name === 'train'), table = state.data.tables.find(t => t.name === TL + ':sums')
    const op = id => ({ id, name: node.name, node, reasons: [], status: 'recomputed', sites: { old: [], new: [] } }), ctx = { ops: [], tables: [], files: [] }
    const shown = el => [...el.querySelectorAll('button')].filter(b => b.textContent === 'Show in Lineage')
    const gone = shown(opDetail(op('gone'), ctx)).length, ofOp = shown(opDetail(op(node.id), ctx)).length
    shown(tableDetail({ name: table.name, title: 'sums', table, producers: [], columns: [], rows: [null, null], bytes: [], blocks: { changed: 0, added: 0, removed: 0 }, status: 'same' }, ctx))[0].click()
    return [gone, ofOp]
  }, TL), [0, 1])
  await shows('lineage sums')

  assert.deepEqual(errors, [])
  console.log('ok entities: menus and gestures of every surface')
} finally {
  await browser?.close()
  session?.kill()
  rmSync(root, { recursive: true, force: true })
}
