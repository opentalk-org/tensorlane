// Run the packaged extension on an isolated VS Code desktop and a real store.
// Arguments: /path/to/Code /path/to/tl /path/to/installed/extensions [screenshots]
import assert from 'node:assert/strict'
import {spawn,execFileSync} from 'node:child_process'
import {once} from 'node:events'
import {mkdtemp,readFile,writeFile,mkdir,rm} from 'node:fs/promises'
import {createRequire} from 'node:module'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {setTimeout as delay} from 'node:timers/promises'

const {chromium}=createRequire(new URL('../../ui/package.json',import.meta.url))('playwright-core')
const [code,binary,extensions,shots]=process.argv.slice(2).map(p=>resolve(p))
const root=await mkdtemp(join(tmpdir(),'tensorlane-desktop-'))
const profile=join(root,'profile'),cwd=join(root,'project')
const path=join(cwd,'main.tlane')
const op=factor=>writeFile(join(cwd,'ops.py'),'def scale_observations_by_coefficient(value: int) -> int:\n    """Scale each observation."""\n    return value * '+factor+'\n')
const run=()=>JSON.parse(execFileSync(binary,['--json','run','main.tlane'],{cwd,encoding:'utf8'}))
async function until(get,description) {
  const end=Date.now()+25000
  while(Date.now()<end) {
    const result=await get()
    if(result) return result
    await delay(80)
  }
  throw Error('Timed out waiting for '+description)
}
let app,browser
try {
  await mkdir(join(profile,'User'),{recursive:true})
  await mkdir(cwd)
  execFileSync('git',['init','-q'],{cwd})
  await op(7)
  await writeFile(path,'from "ops.py" import scale_observations_by_coefficient\nlet samples = [1,2,3,4,5]\nlet scores = scale_observations_by_coefficient(samples)\n')
  const original=run()
  assert.equal(original.status,'succeeded',JSON.stringify(original))
  const settings={'tensorlane.executable':binary,'workbench.startupEditor':'none','git.enabled':false,
    'telemetry.telemetryLevel':'off','extensions.autoUpdate':false,'extensions.ignoreRecommendations':true,
    'update.mode':'none','window.dialogStyle':'custom',
    'workbench.tips.enabled':false,'chat.disableAIFeatures':true,'editor.hover.delay':125,'editor.minimap.enabled':false}
  await writeFile(join(profile,'User/settings.json'),JSON.stringify(settings))
  app=spawn(code,['--disable-gpu','--disable-telemetry','--skip-welcome','--skip-release-notes','--disable-workspace-trust',
    '--user-data-dir='+profile,'--extensions-dir='+extensions,'--remote-debugging-port=0',cwd,path],{stdio:'ignore'})
  const port=await until(async()=>{
    assert.equal(app.exitCode,null)
    return (await readFile(join(profile,'DevToolsActivePort'),'utf8').catch(()=>'' )).split('\n')[0]
  },'VS Code')
  browser=await chromium.connectOverCDP('http://127.0.0.1:'+port)
  const p=await until(()=>browser.contexts()[0]?.pages().find(p=>p.url().includes('workbench.html')),'workbench')
  const shot=async label=>{if(shots){await mkdir(shots,{recursive:true});await p.screenshot({path:join(shots,label+'.png')})}}
  const frame=selector=>until(async()=>{
    for(const f of p.frames()) {
      // Switching revisions replaces the webview and detaches the old frame.
      try {
        if(!f.isDetached() && await f.locator(selector).count()) return f
      } catch(e) {
        if(p.isClosed() || !/closed|detached|destroyed/.test(e.message)) throw e
      }
    }
  },selector)
  const command=async name=>{
    await p.keyboard.press('F1')
    const picker=p.locator('.quick-input-widget:visible')
    await picker.locator('input').first().waitFor()
    await p.keyboard.type('Tensorlane: '+name)
    await picker.locator('.monaco-list-row').filter({hasText:name}).first().click()
    await picker.waitFor({state:'hidden'})
  }
  await until(async()=> (await p.locator('.statusbar-item').allTextContents()).some(t=>/2 cached|1 skipped · 1 cached/.test(t)),'saved plan')
  await p.locator('.activitybar [aria-label^=Tensorlane]').first().click()
  const score=p.locator('.view-line').getByText('scores',{exact:true}).first()
  await score.hover()
  await until(async()=> {
    if(await p.locator('.monaco-hover table').count()) return true
    if(await p.locator('.monaco-hover').filter({hasText:'Open Table Explorer'}).count()) {
      await p.mouse.move(20,40)
      await score.hover()
    }
  },'verified sample')
  assert.match((await p.locator('.monaco-hover table').first().innerText()),/35/)
  const tooltip=p.locator('.monaco-hover:visible').first()
  assert.match(await tooltip.innerText(),/IN SYNC/)
  assert.doesNotMatch(await tooltip.innerText(),/main\.tlane:| · from | · line |table scores/)
  assert.match((await tooltip.innerText()).replaceAll('\u00a0',' '),/interface scores/)
  assert.equal(await tooltip.locator('hr').count(),1)
  assert.equal(await tooltip.locator('a[data-href^="command:tensorlane.inspect"]').count(),1)
  await shot('hover')
  for(const glyph of ['diff','play','eye','question','type-hierarchy'])
    await p.locator('.codelens-decoration .codicon-'+glyph).first().waitFor({state:'visible',timeout:8000})
  await p.keyboard.press('Escape')
  await command('Show Pipeline Graph')
  const graph=await frame('#canvas')
  await graph.getByText('scores',{exact:true}).first().click()
  assert(await graph.locator('.node-head svg use').count()>=2)
  const labels=graph.locator('.node-head b,.node-head small,.fields :is(span,small,em),.file-box')
  assert(await graph.getByText('scale_observations_by_coefficient',{exact:true}).isVisible())
  assert.deepEqual(await labels.evaluateAll(all=>all.filter(el=>el.scrollWidth>el.clientWidth+1).map(el=>el.textContent)),[])
  const arrow=graph.locator('.wire.related use').first()
  assert.equal(await graph.locator('.wire title').first().textContent(),'samples.value → scores')
  assert(await graph.getByText('samples.value',{exact:true}).isVisible())
  await arrow.waitFor()
  assert.match(await arrow.getAttribute('transform'),/rotate\(0\)/)
  assert((await arrow.boundingBox()).width>=6)
  assert(await graph.locator('#tools button').evaluateAll(bs=>bs.every(b=>b.scrollWidth<=b.clientWidth+1)))
  await p.locator('.sidebar').getByText('Execution slots',{exact:true}).waitFor()
  await p.locator('.sidebar').getByText('0 / 4 in use',{exact:true}).waitFor()
  await shot('graph')
  // A diagnostic in another module should not destroy the graph or hide run history.
  const extra=join(cwd,'inputs.tlane')
  await writeFile(extra,'let other = [1]\nlet incomplete = ')
  const location=graph.locator('#selection [data-action=diagnostic]')
  await location.waitFor({timeout:15000})
  assert.match(await location.innerText(),/inputs\.tlane:2/)
  assert.equal(await graph.locator('[data-action=run]').count(),0)
  await shot('diagnostic')
  await location.click()
  await until(async()=>!!await p.locator('.tab.active').getByText('inputs.tlane',{exact:true}).count(),'cross-file error location')
  await writeFile(extra,'let other = [1]\n')
  await p.locator('.tab').getByText(/Tensorlane · main.tlane/).first().click()
  await location.waitFor({state:'detached',timeout:15000})
  await graph.locator('#selection [data-action=explain]').waitFor()
  await graph.locator('#selection [data-action=explain]').click()
  const plan=await frame('#decisions')
  await op(9)
  await plan.locator('#explain').getByText(/Operation code changed/).first().waitFor()
  assert.doesNotMatch(await plan.locator('#explain').innerText(),/main\.tlane:|Upstream data changed/)
  assert.equal(await plan.locator('#explain .cause').count(),1)
  await shot('invalidation')
  await plan.locator('#explain [data-do=run]').click()
  await p.locator('.monaco-dialog-box').getByRole('button',{name:/^Run/}).first().click()
  await until(async()=> (await p.locator('.sidebar').innerText()).includes('scores✓ cached'),'new commit')
  await plan.locator('#explain [data-do=inspect]').click()
  const explorer=await frame('#versions')
  const value=explorer.locator('#rows tr[data-row] td:last-child').first()
  await until(async()=>(await value.textContent()).trim()==='9','new value')
  assert.equal(await explorer.locator('[data-sort=_id]').count(),0)
  assert.equal(await value.evaluate(td=>td.parentElement.offsetHeight),30)
  await shot('grid')
  await value.click()
  await explorer.locator('#lineage').click()
  await explorer.getByText(/Aligned input/).first().waitFor()
  await explorer.getByText('scale_observations_by_coefficient(1)',{exact:true}).waitFor()
  await explorer.getByRole('button',{name:'Copy Python inputs'}).click()
  await explorer.getByText('Copied to clipboard',{exact:true}).waitFor()
  await shot('trace')
  await explorer.locator('#versions').click()
  await explorer.locator('#changes').getByText(/value · Changed/).waitFor()
  await shot('comparison')
  await explorer.locator('#dismiss').click()
  await explorer.locator('#revision').selectOption(original.commit)
  await until(()=>explorer.isDetached(),'old snapshot to close')
  const past=await frame('#versions')
  await until(async()=>(await past.locator('#rows tr[data-row] td:last-child').first().textContent()).trim()==='7','historical value')
  assert.equal(await past.locator('#run').count(),0)
  await past.locator('#sql-toggle').click()
  await past.locator('#query').fill('SELECT SUM(value) AS total FROM "main.tlane:scores"')
  await past.locator('#execute').click()
  await past.locator('#results td').filter({hasText:'105'}).first().waitFor()
  await shot('sql')
  await op(11)
  await p.keyboard.press('Control+Shift+g')
  const sidebar=p.locator('.sidebar')
  const history=sidebar.locator('.pane-header').filter({hasText:'Tensorlane Graph'})
  await history.waitFor()
  if(await history.getAttribute('aria-expanded')==='false') await history.click()
  const commits=await frame('#history .commit')
  await commits.locator('.commit.current .ref').filter({hasText:'main'}).waitFor()
  assert(await commits.locator('.commit .rail path').count()>=2)
  await commits.locator('.commit').nth(1).click()
  assert.match(await commits.locator('.details').innerText(),/completed rows/)
  await commits.locator('.commit').nth(1).click()
  await sidebar.getByText('scores',{exact:true}).first().click()
  const diff=p.locator('.monaco-diff-editor:visible')
  await until(async()=>{
    const lines=await diff.locator('.view-line').allTextContents()
    return [9,11].every(n=>lines.some(t=>t.replace(/\s/g,'').includes('value*'+n)))
  },'archived Python and working tree diff')
  await sidebar.locator('[aria-label="Source Control Input"]').first().click()
  const message='Recalibrate scores'
  await p.keyboard.type(message)
  await shot('source-control')
  await p.keyboard.press('Control+Enter')
  const confirm=p.locator('.monaco-dialog-box')
  await confirm.getByText(message,{exact:false}).first().waitFor()
  await confirm.getByRole('button',{name:/^Run/}).first().click()
  await commits.locator('.commit.current').filter({hasText:message}).waitFor()
  assert.equal(await commits.locator('.commit.current .ref').textContent(),'main')
  await sidebar.getByText('scores',{exact:true}).waitFor({state:'detached'})
  assert.equal(execFileSync('git',['diff','--cached','--name-only'],{cwd,encoding:'utf8'}),'')
  await shot('run-message')
  await p.locator('.tab').getByText('main.tlane',{exact:true}).first().click()
  // Verify colors in the running editor after semantic tokens have replaced the initial grammar.
  await writeFile(path,(await readFile(path,'utf8'))+'let report = sql`SELECT value FROM ${scores} WHERE value > 5`\n')
  await until(async()=> (await p.locator('.statusbar-item').allTextContents()).some(t=>/stale|new/.test(t)),'new query plan')
  await until(async()=>p.locator('.view-line').evaluateAll(lines=>{
    const spans=lines.flatMap(line=>[...line.querySelectorAll('span')].filter(s=>!s.children.length))
    const color=t=>spans.filter(s=>s.textContent.trim()===t).map(s=>getComputedStyle(s).color)
    const tables=color('scores')
    return tables.length>=2 && tables[0]===tables.at(-1) && color('scale_observations_by_coefficient').length &&
      color('SELECT').length && color('FROM').length && color('WHERE').length &&
      new Set([tables[0],color('scale_observations_by_coefficient')[0],color('SELECT')[0]]).size===3
  }),'distinct table, Python and SQL colors in current source')
  await shot('syntax')
  await p.locator('.activitybar [aria-label^=Tensorlane]').first().click()
  await writeFile(join(cwd,'ops.py'),'def scale_observations_by_coefficient(value: int) -> int:\n    import threading\n    threading.Event().wait(40)\n    return value\n')
  const cli=(...args)=>JSON.parse(execFileSync(binary,['--json',...args],{cwd,encoding:'utf8'}))
  const running=cli('run','main.tlane:scores','--detach')
  try {
    await command('Refresh Project')
    await sidebar.getByText('1 / 4 in use',{exact:true}).waitFor({timeout:18000})
    await sidebar.getByText('Local worker',{exact:true}).waitFor({timeout:5000})
    assert.equal(await p.locator('.notifications-toasts').getByText(/Tensorlane · queued/).count(),0)
    await shot('worker')
  } finally {
    assert.equal(cli('cancel',running.run_id).cancelled,true)
  }
  await command('Refresh Project')
  await sidebar.getByText('0 / 4 in use',{exact:true}).waitFor({timeout:18000})
  const projections='let raw = [{ id: 1, title: "sample", cost: 9 }]\nlet compact = raw pick { title, id }\nlet prices = raw omit { title }\n'
  await writeFile(path,projections)
  await p.locator('.view-line').getByText('compact',{exact:true}).first().waitFor()
  assert.equal(run().status,'succeeded')
  await command('Refresh Project')
  await command('Show Pipeline Graph')
  const views=await frame('#canvas')
  await views.locator('.node-head b').getByText('raw',{exact:true}).first().click()
  const picker=views.getByLabel('Table view',{exact:true})
  for(const [name,fields] of [['prices',['id','cost']],['compact',['title','id']]]) {
    await picker.selectOption('main.tlane:'+name)
    await until(async()=>JSON.stringify(await views.locator('.fields [data-col] span').allTextContents())===JSON.stringify(fields),name+' schema')
  }
  await shot('projections')
  await views.locator('#selection [data-action=inspect]').click()
  const preview=await frame('#versions')
  await preview.locator('#rows [data-row]').first().getByText('sample',{exact:true}).waitFor()
  assert.deepEqual(await preview.locator('[data-sort]').evaluateAll(bs=>bs.map(b=>b.dataset.sort)),['_pos','title','id'])
  await shot('projected-data')
  console.log('Installed extension passed live hover, graph, Python invalidation, confirmed run, lineage, comparison, historical SQL, Source Control, published run message and worker occupancy')
} catch(error) {
  const page=browser?.contexts()[0]?.pages().find(p=>p.url().includes('workbench.html'))
  if(page && shots) {
    await mkdir(shots,{recursive:true})
    await page.screenshot({path:join(shots,'failure.png'),timeout:3000}).catch(()=>{})
  }
  throw error
} finally {
  if(browser) await browser.close().catch(()=>{})
  if(app && app.exitCode===null && !app.signalCode) {
    const exit=once(app,'exit')
    app.kill()
    const timeout=setTimeout(()=>app.kill('SIGKILL'),5000)
    await exit
    clearTimeout(timeout)
  }
  await rm(root,{recursive:true,force:true,maxRetries:5})
}
