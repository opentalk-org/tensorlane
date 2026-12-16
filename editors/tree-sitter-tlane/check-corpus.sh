#!/usr/bin/env bash
# Parses every .tlane/.trun/.tvar file in the repository and every tlane/trun/tvar code block in
# manual/ with this grammar, and fails if any of them has an ERROR or MISSING node. Run it after
# changing the language (crates/fg-lane) or the grammar, so the two can't drift apart.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

list() {
  if git -C "$root" rev-parse --git-dir >/dev/null 2>&1; then
    git -C "$root" ls-files --cached --others --exclude-standard -- '*.tlane' '*.trun' '*.tvar'
  else
    (cd "$root" && find . \( -name target -o -name node_modules \) -prune -o \( -name '*.tlane' -o -name '*.trun' -o -name '*.tvar' \) -print | sed 's|^\./||')
  fi
}
files=()
while IFS= read -r f; do files+=("$root/$f"); done < <(list | grep -v '^editors/tree-sitter-tlane/test/')
python3 -I - "$root/manual" "$work" <<'EOF'
import pathlib, re, sys
manual, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
for md in sorted(manual.glob("*.md")):
    for i, m in enumerate(re.finditer(r"^```(tlane|trun|tvar)\n(.*?)^```", md.read_text(), re.S | re.M)):
        (out / f"{md.stem}-{i}.{m.group(1)}").write_text(m.group(2))
EOF
for f in "$work"/*; do files+=("$f"); done

cd "$here"
failed=0
for f in "${files[@]}"; do
  if ! tree-sitter parse --quiet "$f" >/dev/null 2>&1; then
    echo "parse errors: ${f#"$root/"}"
    tree-sitter parse --quiet "$f" 2>&1 | head -5 | sed 's/^/  /'
    failed=$((failed + 1))
  fi
done
echo "${#files[@]} files parsed, $failed with errors"
[ "$failed" -eq 0 ]
