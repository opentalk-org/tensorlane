// One map from every token kind the editors paint to how it is coloured.
// `TYPES` covers the `tl lsp` semantic token types (tl-lsp src/semantic.rs
// LEGEND) and the Python and Rust kinds of ui/syntax.js; `CAPTURES` covers the
// first segment of each Tree-sitter capture in
// editors/tree-sitter-tlane/queries/highlights.scm. Both give the standard
// semantic token type VS Code colours a kind as: the superType of a
// Tensorlane type in the extension's package.json, and what its Tree-sitter
// provider (editors/vscode/media/local.mjs) reports. The Workbench colour
// role follows from that type. Each host takes the colours from its theme.
export const TYPES = {
  keyword: 'keyword', type: 'type', class: 'class', function: 'function', namespace: 'namespace',
  property: 'property', variable: 'variable', string: 'string', number: 'number', operator: 'operator',
  comment: 'comment', table: 'class', temp: 'class', op: 'function', actor: 'class', loop: 'namespace',
  tune: 'property', sqlKeyword: 'keyword', sqlColumn: 'property', storageKeyword: 'keyword',
  sqlFunction: 'function', constantTable: 'variable',
}
// Before the compiler answers, a bare .tlane identifier is most often a table
// binding. Punctuation has no type, so it keeps the editor's plain colour.
export const CAPTURES = {
  variable: 'class', constant: 'keyword', module: 'namespace', keyword: 'keyword', type: 'type',
  function: 'function', property: 'property', string: 'string', number: 'number', operator: 'operator',
  comment: 'comment',
}
// Standard type → Workbench colour role (a `.sx-<role>` rule in theme/shell.css).
const ROLE = { keyword: 'keyword', type: 'type', class: 'table', function: 'function', namespace: 'type',
  property: 'property', variable: 'property', string: 'string', number: 'number', operator: 'operator', comment: 'comment' }

/** The Workbench colour role of a token kind; null leaves it uncoloured. */
export const role = kind => kind === 'temp' ? 'temp' : ROLE[TYPES[kind]] ?? null
