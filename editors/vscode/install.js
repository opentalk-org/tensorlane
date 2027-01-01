// Install this extension together with the `tl` it needs: the two change
// together, and an older `tl` cannot serve the embedded Workbench.
// `tl` carries the Workbench, so the copy made here serves `tl ui` without the checkout.
// Usage: npm run install:local -- [/path/to/tl [/path/to/code]]; without a path it takes the release build.
const { execFileSync } = require('node:child_process')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const [tl = path.join(__dirname, '../../target/release/tl'), code = 'code'] = process.argv.slice(2)
if (!fs.existsSync(tl)) throw Error(tl + ' does not exist. Run `cargo build --release --locked -p tl`, or: npm run install:local -- /path/to/tl [/path/to/code]')
if (!/^\s+ui\s/m.test(execFileSync(tl, ['--help'], { encoding: 'utf8' }))) throw Error(tl + ' has no `tl ui`; build a current one')
const { version } = require('./package.json')
const run = (file, args) => execFileSync(file, args, { cwd: __dirname, stdio: 'inherit' })

const work = fs.mkdtempSync(path.join(os.tmpdir(), 'tensorlane-vscode-'))
try {
  const vsix = path.join(work, 'tensorlane.vsix')
  run('npx', ['--yes', '@vscode/vsce@3', 'package', '--skip-license', '--allow-missing-repository', '--out', vsix])
  // Each version keeps its own CLI, so going back is a setting. Renaming
  // replaces one that is running.
  const target = path.join(os.homedir(), '.local/share/tensorlane/vscode', version, 'tl')
  fs.mkdirSync(path.dirname(target), { recursive: true })
  fs.copyFileSync(tl, target + '.new')
  fs.chmodSync(target + '.new', 0o755)
  fs.renameSync(target + '.new', target)
  run(code, ['--install-extension', vsix, '--force'])
  console.log(`Set "tensorlane.executable" to "${target}" and reload the VS Code window.`)
} finally { fs.rmSync(work, { recursive: true, force: true }) }
