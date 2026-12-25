# Running checks

See [acceptance criteria](requirements.md#verification) for required coverage. Run the [workspace checks](../scripts/verify.sh) from the checkout root. Give each run a fresh directory under `target/`.

```sh
mkdir -p target
TL_EVIDENCE="$(mktemp -d "$PWD/target/checks.XXXXXXXX")" bash scripts/verify.sh
```

Record the revision, local changes, commands, environment, failures and skips with the run. Keep measurements and logs there. Run the editor and Workbench checks separately.

```sh
npm test --prefix editors/tree-sitter-tlane
python3 editors/tests/protocol.py target/debug/tl
npm test --prefix editors/vscode
node ui/tests/grammar.js
node ui/tests/actions.js
```
