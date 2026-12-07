"use strict";

const vscode = require("vscode");

const LANGUAGE_ID = "tlane";

const TUNE_CACHE_MODES = ["value", "group"];

const TIER_LABELS = {
  "$~=": "$~= stored + local NVMe disk cache",
  "$=": "$= stored",
  "~=": "~= cached",
  "=": "= ephemeral",
};

const TLANE_KEYWORDS = [
  "project",
  "namespace",
  "vars",
  "from",
  "import",
  "as",
  "let",
  "type",
  "op",
  "fn",
  "return",
  "loop",
  "actor",
  "sql",
  "stream",
  "tune",
  "storage",
  "worker",
  "run",
];

const TLANE_BUILTINS = [
  "python",
  "remote",
  "secret",
  "env",
  "param",
  "from_jsonl",
  "from_parquet",
  "from_store",
  "Batch",
  "none",
  "true",
  "false",
];

const SIGIL_HOVER_DOCS = {
  "$~=": {
    title: "Storage Sigil `$~=` — Stored + Local NVMe Disk Cache",
    desc: "Persists results to the project store AND caches them on local worker NVMe (`cache = true, disk = true`; enters `fg.tables`).",
    example: "embedding $~= embed_chunks(chunks.cleaned)",
  },
  "$=": {
    title: "Storage Sigil `$=` — Stored",
    desc: "Persists and caches results in the project store (`store=True`; enters `fg.tables`).",
    example: "cleaned $= clean_chunk(chunks.raw_chunk)",
  },
  "~=": {
    title: "Storage Sigil `~=` — Cached Only",
    desc: "Caches results in the per-cell/op cache without materializing a persistent table.",
    example: "features ~= extract_features(docs.text)",
  },
  "=": {
    title: "Storage Sigil `=` — Ephemeral",
    desc: "Unstored and uncached intermediate binding; never enters `fg.tables`.",
    example: "let tmp = normalize_bid(events.bid_cents)",
  },
};

function makeDocHover(docInfo, range) {
  const md = new vscode.MarkdownString();
  md.appendMarkdown(`**${docInfo.title}**\n\n${docInfo.desc}\n\n`);
  md.appendCodeblock(docInfo.example, "tlane");
  return new vscode.Hover(md, range);
}

function getSpecialSyntaxHover(doc, position) {
  const line = doc.lineAt(position.line).text;
  const col = position.character;

  // 1. Version pin `@"tag"`
  const verRe = /@"[^"]*"/g;
  let vm;
  while ((vm = verRe.exec(line)) !== null) {
    if (col >= vm.index && col <= vm.index + vm[0].length) {
      return makeDocHover(
        {
          title: 'Version Pin `@"tag"`',
          desc: "Pins a table reference to a tagged snapshot for reproducible time-travel queries (`FOR VERSION AS OF`).",
          example: 'let eval $= sql`SELECT * FROM ${docs@"v1.0"}`',
        },
        new vscode.Range(position.line, vm.index, position.line, vm.index + vm[0].length)
      );
    }
  }

  // 2. Storage sigils (`$~=`, `$=`, `~=`, `=`)
  const sigilRe = /(\$~=|\$=|~=)|(?<![!<>=*~$/])=(?!=)/g;
  let sm;
  while ((sm = sigilRe.exec(line)) !== null) {
    const start = sm.index;
    const end = start + sm[0].length;
    if (col >= start && col <= end) {
      // Ignore `=` inside comments or inside `(...)` / `[...]` kwargs
      const prefix = line.slice(0, start);
      if (prefix.includes("//")) break;
      if (sm[0] === "=") {
        let depth = 0;
        for (const ch of prefix) {
          if (ch === "(" || ch === "[") depth++;
          else if (ch === ")" || ch === "]") depth = Math.max(0, depth - 1);
        }
        if (depth > 0) continue;
      }
      const info = SIGIL_HOVER_DOCS[sm[0]];
      if (info) {
        return makeDocHover(info, new vscode.Range(position.line, start, position.line, end));
      }
    }
  }

  return null;
}

const SEMANTIC_TOKEN_TYPES = [
  "function",
  "class",
  "property",
  "variable",
  "type",
  "operator",
  "keyword",
  "parameter",
  "namespace",
];
const SEMANTIC_TOKEN_MODIFIERS = ["declaration", "readonly"];
const SEMANTIC_LEGEND = new vscode.SemanticTokensLegend(
  SEMANTIC_TOKEN_TYPES,
  SEMANTIC_TOKEN_MODIFIERS
);

const TOK = {
  function: 0,
  class: 1,
  property: 2,
  variable: 3,
  type: 4,
  operator: 5,
  keyword: 6,
  parameter: 7,
  namespace: 8,
};
const MOD_DECL = 1 << 0;
const MOD_READONLY = 1 << 1;

module.exports = {
  LANGUAGE_ID,
  TUNE_CACHE_MODES,
  TIER_LABELS,
  TLANE_KEYWORDS,
  TLANE_BUILTINS,
  SIGIL_HOVER_DOCS,
  makeDocHover,
  getSpecialSyntaxHover,
  SEMANTIC_TOKEN_TYPES,
  SEMANTIC_TOKEN_MODIFIERS,
  SEMANTIC_LEGEND,
  TOK,
  MOD_DECL,
  MOD_READONLY,
};
