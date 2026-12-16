import {Parser, Language, Query} from "./assets/tree-sitter.js";

let ready;
async function initialize() {
  const wasm = new URL("./assets/tree-sitter.wasm", import.meta.url).href;
  await Parser.init({ locateFile: () => wasm });
  const parser = new Parser();
  const grammar = await Language.load(new URL("./assets/tlane.wasm", import.meta.url).href);
  parser.setLanguage(grammar);
  const source = await fetch("./highlights.scm").then(r => r.text());
  return {parser, query: new Query(grammar, source)};
}

export async function syntax(text) {
  const {parser, query} = await (ready ??= initialize());
  const tree = parser.parse(text);
  try {
    const lines = text.split("\n");
    const tokens = new Map();
    for (const {node,name} of query.captures(tree.rootNode)) {
      const first = node.startPosition;
      const last = node.endPosition;
      for (let line = first.row; line <= last.row; line++) {
        const start = line === first.row ? first.column : 0;
        const end = line === last.row ? last.column : lines[line].length;
        if (end > start) tokens.set(line + "/" + start,
          {line,start,length:end-start,kind:name.split(".")[0]});
      }
    }
    return [...tokens.values()];
  } finally { tree.delete(); }
}
