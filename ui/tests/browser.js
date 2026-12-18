import { chromium } from 'playwright-core'
import { execFileSync, spawn } from 'node:child_process'
import { mkdtempSync, writeFileSync, rmSync, mkdirSync, existsSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { strict as assert } from 'node:assert'

const binary = process.env.TL_BIN || fileURLToPath(new URL('../../target/debug/tl', import.meta.url))
const scratch = mkdtempSync(join(tmpdir(), 'tl-workbench-'))
const cwd = join(scratch, 'orchard')
mkdirSync(cwd)
const env = { ...process.env }
for (const name of ['TL_STORE','TL_BRANCH','TL_AUTH_TOKEN','TL_SERVER']) delete env[name]
const command = (cmd,...args) => execFileSync(cmd, args, {cwd,env,encoding:'utf8',timeout:45000})
const tl = (...args) => JSON.parse(command(binary, '--json', ...args))
const children = []
async function launch(args, source, environment = env) {
  const cmd = spawn(binary,args,{cwd:args[0]==="ui"?cwd:scratch,env:environment,stdio:['ignore','pipe','pipe']})
  children.push(cmd)
  const lines = createInterface({input:cmd[source]})
  const timer = setTimeout(()=>cmd.kill('SIGTERM'), 15000)
  try {
    for await (const line of lines) {
      if (source==='stdout') {
        const info = JSON.parse(line)
        return args[0] === 'node' ? info.workers : info.url
      }
      if (line.includes('listening at')) return line.split(' ').pop()
    }
    throw Error('Workbench failed to start')
  } finally {clearTimeout(timer)}
}
const locate = () => {
  if (process.env.CHROMIUM) return resolve(process.env.CHROMIUM)
  for(const name of ['chromium','chromium-browser','google-chrome']) {
    const path = env.PATH.split(':').map(p=>join(p,name)).find(p=>existsSync(p))
    if(path) return path
  }
  return chromium.executablePath()
}
let browser
const errors = []
const captures = process.env.TL_SCREENSHOTS
async function shot(page,name) {
  if(captures) {
    mkdirSync(captures,{recursive:true})
    await page.screenshot({path:join(captures,name+'.png'),fullPage:true})
  }
}
async function inspect(url, hosted) {
  const page = await browser.newPage({viewport:{width:1440,height:910}})
  page.setDefaultTimeout(7500)
  page.on('pageerror',e=>errors.push(e.message))
  page.on('console',e=>{ if(e.type()==='error' && !e.text().includes('404')) errors.push(e.text()) })
  const click = sel => page.locator(sel).first().click()
  const wait = sel => page.locator(sel).first().waitFor({state:'visible'})
  try {
    await page.goto(url)
    if(hosted) {
      await page.fill('#login [name=project]','orchard')
      await page.fill('#login [name=token]','test-owner')
      await click('#login button')
    }
    await wait('#graph [data-node]')
    const meta = await page.evaluate(async ()=>(await import('./app.js')).S.data)
    assert.equal(meta.project,'orchard')
    assert(meta.nodes.some(n=>n.runtime==='Rust'))
    assert(meta.nodes.some(n=>n.runtime==='Python'))
    assert(meta.nodes.some(n=>n.kind==='Sql'))
    await shot(page,hosted?'hosted':'graph')
    await page.selectOption('#tables','pipeline.tlane:nums')
    await wait('#rows tr[data-row="49"]')
    await click('#next')
    await wait('#previous:enabled')
    assert.equal((await page.locator('#rows tbody tr:first-child td:last-child').textContent()).trim(),'51')
    await click('#previous')
    await wait('#next:enabled')
    await page.fill('#position','120')
    await page.press('#position','Enter')
    await page.locator('#rows tbody tr:first-child').getByText('121',{exact:true}).waitFor()
    await click('#rows tr[data-row="1"]')
    await wait('#trace section')
    await click('[data-tab=columns]')
    await wait('#columns tr td')
    await click('[data-tab=data]')
    await page.fill('#filter','value > 125')
    await page.press('#filter','Enter')
    await page.locator('#rows tbody tr:first-child').getByText('126',{exact:true}).waitFor()
    assert.equal(await page.locator('#rows tbody tr').count(),3)
    await page.selectOption('#tables','pipeline.tlane:sounds')
    await wait('#rows .media')
    const audio = page.waitForResponse(r=>r.url().includes('/media/') && r.status()===206)
    await click('#rows .media')
    assert((await audio).headers()['content-range'].startsWith('bytes 0-'))
    await page.waitForFunction(()=>document.querySelector('#player audio')?.readyState >= 1)
    assert((await page.locator('#player audio').getAttribute('src')).startsWith('/preview/'))
    await click('#dismiss')
    await click('[data-view=code]')
    await wait('#code select')
    const syntax = await page.evaluate(async () => (await import('./syntax.js')).syntax("let notes = [1,2]"))
    assert(syntax.some(t=>t.kind==='keyword' && t.length===3))
    await shot(page,'code')
    await click('[data-view=graph]')
    await click('#sql-toggle')
    await page.fill('#query','SELECT sum(doubled) AS total FROM "pipeline.tlane:converted"')
    await click('#execute')
    await page.locator('#results').getByText('16768',{exact:true}).first().waitFor()
    await shot(page,'sql')
    await click('#sql-toggle')
    await click('#workers')
    await wait('dialog[open]')
    await click('#dismiss')
    await click('#storage')
    await click('#gc')
    await wait('#gc-actions h3')
    await click('#dismiss')
    {
      const waitRun = id => tl('wait',id,'--timeout','15s',...(hosted ? ['--store','origin:orchard'] : []))
      assert.equal(meta.history.length,2)
      await click('#compare')
      await click('#diff-form button')
      await wait('#diff-result table')
      await click('#dismiss')
      await click('#timeline [aria-current=false]')
      await wait('#mode.historic')
      assert.equal(await page.locator('#graph [data-action=slice]:enabled').count(),0)
      await click('#mode')
      await wait('#mode:not(.historic)')
      const changed = meta.nodes.find(n=>n.runtime==='Python')
      const keep = '#graph [data-node="'+changed.id+'"] [data-action=keep]'
      await click(keep)
      const posted = page.waitForResponse(r=>r.url().endsWith('/run'))
      await click('#run-form button')
      const reply = await posted
      assert.equal(reply.status(),200,await reply.text())
      const accepted = await reply.json()
      const done = waitRun(accepted.run_id)
      assert.equal(done.status,'succeeded')
      assert.notEqual(done.git_sha,meta.git_sha)
      await click('#refresh')
      await wait('#timeline [data-commit="'+done.commit+'"]')
      const slice = page.locator('#graph [data-node]').filter({hasText:'plus'}).locator('[data-action=slice]').first()
      await slice.click()
      await page.fill('#run-form [name=n]','2')
      const refresh = page.waitForResponse(r=>r.url().endsWith('/run'))
      await click('#run-form button')
      const result = await refresh
      assert.equal(result.status(),200,await result.text())
      const final = waitRun((await result.json()).run_id)
      assert.equal(final.status,'succeeded')
      await page.setViewportSize({width:390,height:850})
      await shot(page,hosted?'hosted-mobile':'mobile')
      await click('#open-inspector')
    }
    await click('#errors')
    await wait('#query')
    assert((await page.inputValue('#query')).toLowerCase().includes('errors'))
    assert.deepEqual(errors,[])
  } catch(e) {
    await shot(page,'failure')
    console.error(errors,(await page.locator('body').innerText()).slice(-900))
    throw e
  } finally {await page.close()}
}
try {
  tl('init')
  const write = (path,value) => writeFileSync(join(cwd,path),value)
  write('ops.py','def plus(v:int)->int:\n    return v+1\n')
  write('sounds.py',`import wave
import io
def audio(n:int)->bytes:
    buf = io.BytesIO()
    with wave.open(buf,'wb') as f:
        f.setnchannels(1)
        f.setsampwidth(2)
        f.setframerate(16000)
        f.writeframes(bytes(96000))
    return buf.getvalue()
`)
  write('ops.rs','pub fn twice(v:i64)->i64 {v*2}\n')
  write('pipeline.tlane',[
    'from "ops.py" import plus',
    'from "ops.rs" import twice',
    'from "sounds.py" import audio',
    'let tones = [1]',
    'let sounds = tones extend { audio = audio(tones.value)}',
    'let nums = ['+Array.from({length:128},(_,i)=>i+1).join(',')+']',
    'let converted = nums extend { inc = plus(nums.value) doubled = twice(converted.inc) }',
    'let filtered = sql`SELECT value, doubled FROM ${converted} WHERE doubled > 4`',''
  ].join('\n'))
  tl('check','--codegen')
  command('git','add','.')
  command('git','-c','user.name=Test','-c','user.email=test@example.test','commit','-qm','Initial code')
  tl('run','pipeline.tlane','converted','sounds','-m','Initial conversion')
  writeFileSync(join(scratch,"server.toml"),"token='test-owner'\n")
  const server = await launch(['server','--listen','127.0.0.1:0','--config',join(scratch,'server.toml')],'stderr')
  env.TL_SERVER=server
  env.TL_AUTH_TOKEN='test-owner'
  tl('push','main','--to','origin:orchard')
  tl('run','pipeline.tlane:filtered','-m','Filter small values')
  tl('push','main','--to','origin:orchard')
  const ticket = tl('auth','token','create','--role','node')
  const path = join(scratch,'join')
  writeFileSync(path,ticket.token,{mode:0o600})
  const worker = {...env, HOME:join(scratch,'node-home')}
  for(const [name, path] of Object.entries({
    UV_CACHE_DIR:'.cache/uv', UV_PYTHON_INSTALL_DIR:'.local/share/uv/python',
    RUSTUP_HOME:'.rustup', CARGO_HOME:'.cargo'
  })) worker[name] ??= join(env.HOME, path)
  delete worker.TL_AUTH_TOKEN
  assert.equal(await launch(['node','--json','--join-token-file',path],'stdout',worker),1)
  write('ops.py','def plus(v:int)->int:\n    return v+2\n')
  const url = await launch(['ui','--port','0','--json'],'stdout')
  browser=await chromium.launch({executablePath:locate(),headless:true,args:['--disable-dev-shm-usage']})
  await inspect(url,false)
  await inspect(server,true)
  console.log('Workbench local and hosted Chromium checks passed')
} finally {
  if(browser) await browser.close()
  for (const child of children) child.kill()
  rmSync(scratch,{recursive:true,force:true})
}
