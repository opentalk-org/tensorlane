// The extension and Workbench ship the same parser, grammar and highlight
// query, and colour each capture by the same token map (lib/tokens.js).
import { readFileSync } from 'node:fs'
import { Language, Parser, Query } from './dist/assets/tree-sitter.js'
import { TYPES, CAPTURES } from './dist/workbench/lib/tokens.js'

const asset = name => readFileSync(new URL('./dist/' + name, import.meta.url))
export const legend = [...new Set(Object.values(TYPES))]
const modifiers = ['declaration']

export async function syntax() {
  await Parser.init({ wasmBinary: asset('assets/tree-sitter.wasm') })
  const language = await Language.load(asset('assets/tlane.wasm'))
  const parser = new Parser()
  parser.setLanguage(language)
  const query = new Query(language, asset('highlights.scm').toString('utf8'))
  let tree, version, current, pending = false
  function edit({ document, contentChanges }) {
    if (document !== current || !tree || !contentChanges.length) return
    if (document.version !== version + 1 || contentChanges.length !== 1) {
      current = undefined
      return
    }
    const { range, text, rangeOffset, rangeLength } = contentChanges[0]
    const point = p => ({ row: p.line, column: p.character })
    tree.edit({
      startIndex: rangeOffset, oldEndIndex: rangeOffset + rangeLength,
      newEndIndex: rangeOffset + text.length,
      startPosition: point(range.start), oldEndPosition: point(range.end),
      newEndPosition: point(document.positionAt(rangeOffset + text.length))
    })
    version = document.version
    pending = true
  }
  function tokens(doc, range) {
    if (current !== doc || version !== doc.version || pending) {
      const reuse = current === doc && version === doc.version
      const next = parser.parse(doc.getText(), reuse ? tree : undefined)
      tree?.delete()
      tree = next
      current = doc
      version = doc.version
      pending = false
    }
    const matches = new Map()
    for (const { name, node } of query.captures(tree.rootNode, {
      startPosition: { row: range.start.line, column: 0 },
      endPosition: { row: range.end.line + 1, column: 0 }
    })) {
      const first = node.startPosition, last = node.endPosition
      // Punctuation has no type: the TextMate grammar colours it.
      const kind = legend.indexOf(CAPTURES[name.split('.')[0]])
      if (kind < 0) continue
      for (let line = Math.max(first.row, range.start.line); line <= Math.min(range.end.line, last.row); line++) {
        const col = line === first.row ? first.column : 0
        const end = line === last.row ? last.column : doc.lineAt(line).text.length
        if (end > col) matches.set(line + '/' + col, [line, col, end - col, kind, 0])
      }
    }
    return matches.values()
  }
  return { tokens, edit, dispose() { tree?.delete(); parser.delete(); query.delete() } }
}

export async function install(vscode, context) {
  const local = await syntax()
  context.subscriptions.push(local, vscode.workspace.onDidChangeTextDocument(local.edit),
    vscode.languages.registerDocumentRangeSemanticTokensProvider(
      { language: 'tlane', scheme: 'file' }, {
        provideDocumentRangeSemanticTokens(doc, range) {
          const builder = new vscode.SemanticTokensBuilder()
          for (const token of local.tokens(doc, range)) builder.push(...token)
          return builder.build()
        }
      }, new vscode.SemanticTokensLegend(legend, modifiers)))
}
