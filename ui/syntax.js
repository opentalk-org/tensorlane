import {Parser, Language, Query} from "./assets/tree-sitter.js";
import {CAPTURES} from "./workbench/lib/tokens.js";

// Grammars and highlight queries, loaded on first use of each language.
// tlane is built from editors/tree-sitter-tlane (build_grammar.py). The others
// are the official tree-sitter org npm packages, files unmodified:
//   python.wasm, python.scm: tree-sitter-python 0.25.0 (tree-sitter-python.wasm,
//     queries/highlights.scm; ABI 15), MIT, tree-sitter-python.LICENSE
//   rust.wasm, rust.scm: tree-sitter-rust 0.24.0 (tree-sitter-rust.wasm,
//     queries/highlights.scm; ABI 14), MIT, tree-sitter-rust.LICENSE
// The runtime is web-tree-sitter 0.25.10 (tree-sitter.js/.wasm).
const asset = name => new URL("./assets/" + name, import.meta.url).href;
// Resolved from this module, never the page, so a host that serves the page
// from another origin (a VS Code webview) still finds the query.
const SOURCES = {
  tlane: {grammar: asset("tlane.wasm"), query: new URL("./highlights.scm", import.meta.url).href},
  python: {grammar: asset("python.wasm"), query: asset("python.scm")},
  rust: {grammar: asset("rust.wasm"), query: asset("rust.scm")},
};

// Capture name → token kind (coloured through workbench/lib/tokens.js). tlane
// maps the capture's first segment like the VS Code extension does (CAPTURES).
// Python and Rust use the upstream query's names; a
// name missing here (plain variables, parameters, punctuation, escapes inside
// strings) stays uncolored, like an unhighlighted identifier in .tlane.
const UPSTREAM = {
  keyword: "keyword", operator: "operator", string: "string", number: "number",
  comment: "comment", "comment.documentation": "comment",
  function: "function", "function.method": "function", "function.builtin": "function",
  "function.macro": "function", attribute: "function",
  type: "type", "type.builtin": "type", constructor: "type",
  property: "property", "variable.builtin": "keyword", label: "keyword",
  // true, false and None, colored like .tlane's true, false and none.
  "constant.builtin": "keyword",
};
const kindOf = (language, name) => language === "tlane" ? CAPTURES[name.split(".")[0]] : UPSTREAM[name];

let runtime;
const languages = new Map();
async function load(language) {
  const source = SOURCES[language];
  if (!source) throw new Error(`no Tree-sitter grammar for ${language}`);
  await (runtime ??= Parser.init({locateFile: () => asset("tree-sitter.wasm")}));
  const [grammar, query] = await Promise.all([Language.load(source.grammar),
    fetch(source.query).then(r => r.ok ? r.text() : Promise.reject(new Error(`${source.query}: HTTP ${r.status}`)))]);
  const parser = new Parser();
  parser.setLanguage(grammar);
  return {parser, query: new Query(grammar, query)};
}

/** Highlight tokens {line, start, length, kind} of `text` in `language`. */
export async function syntax(text, language = "tlane") {
  if (!languages.has(language)) languages.set(language, load(language).catch(e => { languages.delete(language); throw e; }));
  const {parser, query} = await languages.get(language);
  const tree = parser.parse(text);
  try {
    const lines = text.split("\n");
    const tokens = new Map();
    // Captures of one node arrive in pattern order; the later pattern wins.
    for (const {node,name} of query.captures(tree.rootNode)) {
      let kind = kindOf(language, name);
      // Python's word operators (and, in, not in, is not) read as keywords.
      if (kind === "operator" && language === "python" && /^[a-z]/.test(node.type)) kind = "keyword";
      // Rust captures numeric literals as constant.builtin too.
      if (name === "constant.builtin" && /^(integer|float)_literal$/.test(node.type)) kind = "number";
      if (!kind) continue;
      const first = node.startPosition;
      const last = node.endPosition;
      for (let line = first.row; line <= last.row; line++) {
        const start = line === first.row ? first.column : 0;
        const end = line === last.row ? last.column : lines[line].length;
        if (end > start) tokens.set(line + "/" + start, {line,start,length:end-start,kind});
      }
    }
    return [...tokens.values()];
  } finally { tree.delete(); }
}
