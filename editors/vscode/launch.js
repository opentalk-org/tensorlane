const { execFile } = require('node:child_process')
const { constants, promises: fs } = require('node:fs')
const { homedir } = require('node:os')
const path = require('node:path')
const { promisify } = require('node:util')

const execute = promisify(execFile)

exports.executable = async function (name, search = process.env.PATH || '', home = homedir()) {
  if (name.startsWith('~/')) name = path.join(home, name.slice(2))
  if (process.platform === 'win32' && !path.extname(name)) name += '.exe'
  const dirs = search.split(path.delimiter).filter(path.isAbsolute)
  if (name === 'tl' || name === 'tl.exe') dirs.push(path.join(home, '.local/bin'), path.join(home, '.cargo/bin'))
  // Never pick a binary from the workspace just because it is the working directory.
  const paths = path.isAbsolute(name) ? [name] :
    path.basename(name) === name ? [...new Set(dirs)].map(dir => path.join(dir, name)) : []
  for (const candidate of paths) {
    try {
      if (!(await fs.stat(candidate)).isFile()) continue
      await fs.access(candidate, constants.X_OK)
      return candidate
    } catch (e) {
      if (!['ENOENT', 'ENOTDIR', 'EACCES'].includes(e.code)) throw e
    }
  }
  throw Error('Cannot run "' + name + '" on the extension host. Install the Tensorlane CLI there or set tensorlane.executable to its absolute path.')
}

exports.projectRoot = async function (folder, cwd) {
  let result
  try {
    result = await execute('git', ['rev-parse', '--show-toplevel'], { cwd, windowsHide: true, timeout: 5000 })
  } catch (e) {
    if (e.code === 'ENOENT') throw Error('Cannot start Git in ' + cwd + '. Check Git on the extension host.')
    throw Error('Open a .tlane file in a Git working tree. ' + (e.stderr || e.message).trim())
  }
  // For a workspace opened below the checkout root, keep the watcher inside it.
  const root = result.stdout.replace(/\r?\n$/, '')
  const relative = path.relative(folder, root)
  return relative === '..' || relative.startsWith('..' + path.sep) || path.isAbsolute(relative) ? folder : root
}

exports.contains = function (root, uri) {
  const base = root.toString()
  const file = uri.toString()
  return file === base || file.startsWith(base.endsWith('/') ? base : base + '/')
}
