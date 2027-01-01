// Which `tl` the client starts for the address of a folder.
import assert from 'node:assert/strict'
import { chmodSync, mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
import os from 'node:os'
import { dirname, join } from 'node:path'
import { afterEach, beforeEach, mock, test } from 'node:test'
import { connect } from '../index.js'
import { binary } from '../node.js'

const { PATH, HOME, TL_BIN } = process.env, before = process.cwd()
let root

const program = (place, said = '', mode = 0o755) => {
  const file = join(root, place)
  mkdirSync(dirname(file), { recursive: true })
  writeFileSync(file, `#!/bin/sh\necho '{"error":"${said}"}'\nexit 1\n`)
  chmodSync(file, mode)
  return file
}
beforeEach(() => {
  root = realpathSync(mkdtempSync(join(os.tmpdir(), 'tl-binary-')))
  Object.assign(process.env, { PATH: join(root, 'path'), HOME: join(root, 'home') })
  delete process.env.TL_BIN
})
afterEach(() => {
  process.chdir(before)
  for (const [name, value] of Object.entries({ PATH, HOME, TL_BIN })) {
    if (value === undefined) delete process.env[name]
    else process.env[name] = value
  }
  rmSync(root, { recursive: true })
})

test('each place wins over those after it', () => {
  assert.throws(binary, { code: 'ENOENT' })
  let made
  for (const place of ['home/.cargo/bin/tl', 'home/.local/bin/tl', 'path/tl']) {
    made = program(place)
    assert.equal(binary(), made)
  }
  process.env.TL_BIN = '/elsewhere/tl'
  assert.equal(binary(), '/elsewhere/tl')
  process.env.TL_BIN = ''
  assert.equal(binary(), made)
})

test('what cannot run is passed over', () => {
  program('path/tl', '', 0o644)
  mkdirSync(join(root, 'home/.local/bin/tl'), { recursive: true })
  const made = program('home/.cargo/bin/tl')
  assert.equal(binary(), made)
})

test('an account without a home is no error', () => {
  const made = program('path/tl')
  mock.method(os, 'homedir', () => { throw Error('no such user') })
  syncBuiltinESMExports()
  try {
    assert.equal(binary(), made)
    process.env.PATH = ''
    assert.throws(binary, { code: 'ENOENT' })
  } finally { mock.restoreAll(); syncBuiltinESMExports() }
})

test('a project never supplies tl', async () => {
  const mine = program('here/tl', 'mine')
  program('project/tl', 'theirs')
  process.chdir(join(root, 'here'))
  const asked = () => connect(join(root, 'project')).permissions()
  process.env.PATH = `.::${join(root, 'path')}`
  for (const name of [undefined, 'tl']) {
    if (name) process.env.TL_BIN = name
    await assert.rejects(asked(), /install tl, or connect to an https address/)
  }
  process.env.TL_BIN = './tl'
  assert.equal(binary(), mine)
  await assert.rejects(asked(), /: mine$/)
})
