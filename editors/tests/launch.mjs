import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { delimiter, join } from 'node:path'
import { contains, executable, projectRoot } from '../vscode/launch.js'

const home = await mkdtemp(join(tmpdir(), 'tensorlane host '))
try {
  const name = process.platform === 'win32' ? 'tl.exe' : 'tl'
  const local = join(home, '.local', 'bin')
  const cargo = join(home, '.cargo', 'bin')
  const bin = join(home, 'bin')
  for (const dir of [bin, local, cargo]) await mkdir(dir, { recursive: true })
  await assert.rejects(executable('tl', '', home), /tensorlane.executable/)
  await writeFile(join(cargo, name), '', { mode: 0o755 })
  assert.equal(await executable('tl', '', home), join(cargo, name))
  await writeFile(join(local, name), '', { mode: 0o755 })
  assert.equal(await executable('tl', ['.', 'bin', ''].join(delimiter), home), join(local, name))
  await writeFile(join(bin, name), '', { mode: 0o755 })
  assert.equal(await executable('tl', bin, home), join(bin, name))
  assert.equal(await executable('~/.local/bin/tl', bin, home), join(local, name))
  assert.equal(await executable(join(cargo, name), bin, home), join(cargo, name))
  await assert.rejects(executable(join(home, 'missing', name), bin, home), /tensorlane.executable/)
  await assert.rejects(executable('./tl', bin, home), /tensorlane.executable/)
  if (process.platform !== 'win32') {
    await chmod(join(bin, name), 0o644)
    assert.equal(await executable('tl', bin, home), join(local, name))
  }

  const repo = join(home, 'project')
  const sub = join(repo, 'sub')
  await mkdir(sub, { recursive: true })
  await assert.rejects(projectRoot(home, sub), /Git working tree/)
  execFileSync('git', ['init', '-q'], { cwd: repo })
  assert.equal(await projectRoot(home, sub), repo)
  assert.equal(await projectRoot(sub, sub), sub)
  assert(contains('file:///project', 'file:///project/main.tlane'))
  assert(!contains('file:///project', 'file:///project2/main.tlane'))
  console.log('CLI discovery, missing CLI, Git roots and repository boundaries passed')
} finally {
  await rm(home, { recursive: true, force: true })
}
