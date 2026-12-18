# Verification index

The [requirements](requirements.md) remain the acceptance criteria. This index uses original line numbers from `e49ed2bfa9e07580188b12c1c941eb716c0f2526`. Each identifier combines a source prefix, four digits for the original line and a one-based claim number after a dot. A line range covers its constituent claims. The inventory includes examples, signatures and headings. Splitting compound claims and auditing coverage are still in progress.

| Prefix | Frozen source | Lines |
| --- | --- | ---: |
| AG | [Project rules](../AGENTS.md) | 99 |
| GO | External acceptance instructions | 118 |
| API | [Generated API](api.md) | 547 |
| AR | [Architecture](architecture.md) | 160 |
| CLI | [Commands](cli.md) | 371 |
| CR | [Crate guide](crates/README.md) | 219 |
| GR | [Grammar](grammar.ebnf) | 98 |
| LA | [Language](language.md) | 399 |
| RP | [Workloads](reference-pipelines.md) | 102 |
| RQ | [Requirements](requirements.md) | 459 |
| RT | [Runtime](runtime.md) | 322 |
| ST | [Storage](storage.md) | 379 |

The external run ledger keeps the original text, claim records, exact commands, logs and trial samples outside the checkout. The frozen source-line inventory has SHA-256 `8a0e79ec0ca717b40245191352f1e2e68f99fbee9b0fc1b116cf9ae581d7ddf4`. Its initial claim inventory has SHA-256 `e874d9c691fc33f7e6bec33896f92332447ea98d8c0636b3919f41cde761967b`. Neither indexing a line nor linking a test establishes acceptance.

## Frontend evidence

A frozen development snapshot (`3b0b0f0be7e12d1c92f980236ecd804a19558eee2c622ae875dfe4d07e2a7f26`, SHA-256 of the sorted source checksum list) passed 249 core and language tests including six compile-fail cases. The pure loop timed 21 prebuilt runs of `cargo test --locked -p tl-core -p tl-lang --lib --tests` with three Rust test threads. All 243 tests ran each time. Wall time was 0.593 s at p50, 0.605 s at p95 and 0.606 s maximum. A previous run against the changing checkout encountered a rebuild and a new failing regression. It cannot establish the prebuilt limit.

On the same frozen snapshot, 68 individual guard changes targeted 66 tests. All 68 trials passed with the guard enabled, failed for the expected reason after mutation and passed after restoration. Earlier attempts included an ineffective mutation and diagnostic matcher errors. The counts apply to the corrected controls.

A later snapshot (`7b159e4bd0e0b92167ccb8b735d181853244172b6cbecd70f703f3cd2ed6ed99`) passed 265 core and language tests including the same six compile-fail cases. The 21 prebuilt runs each passed 259 tests, taking 0.622 s at p50, 0.637 s at p95 and 0.638 s maximum. Nineteen guard trials passed on this snapshot. These measurements precede further changes to macro arguments, editor syntax and Python signatures.

The next snapshot (`78bbe12d1947817023a46e38de970d085f85ae4ac12ae96103157001cead40cc`) passed 277 tests including six compile-fail cases. The 21 prebuilt runs passed 271 tests each. Wall times were 0.6635 s at p50, 0.6742 s at p95 and 0.6743 s maximum. All 116 guard changes targeting 110 distinct tests passed independent review of the enabled, disabled and restored logs. Ten additional grammar mutations failed on both native and WebAssembly parsers as expected. Each restoration reproduced the original parser bytes. These trials precede the six additional built-in expression cases below.

A subsequent development snapshot (`ad69aca328dc9fbc200f548d77ee2d8c2332eb863ef08a40490b8a1688cf426e`) passed 301 core and language tests including six compile-fail cases, five SDK tests and 31 launcher tests. The 21 prebuilt runs passed 295 tests each. Wall times were 0.6875 s at p50, 0.6953 s at p95 and 0.6982 s maximum. Independent review verified 168 guard changes targeting 149 distinct tests. All 168 passed with the guard enabled, failed for the expected reason with the guard removed and passed after restoration. A separate formatting check found two test module declarations out of order. They have since been reordered.

Snapshot `9de8a374f0414f0df33de85a5694e6a2707d46e84c54a376b522b9d45bf48b5b` passed 334 core and language tests including six compile-fail cases, five SDK tests and 31 launcher tests. The 21 prebuilt runs passed 328 tests each in 0.7361 s at p50, 0.7530 s at p95 and 0.7576 s maximum. Eleven grammar and seven scanner mutations failed as expected, then reproduced the original parser bytes after restoration. These measurements precede fixes to source diagnostics, file inputs and SQL alias binding.

Independent review of that snapshot verified 211 guard changes over 176 tests. Two initial mutations failed to establish the intended behavior. One failed to compile and another left a second check in place. The corrected trials all passed with the guard present, failed for the expected reason when disabled and passed after restoration.

Snapshot `60d796d23f19ac08e12c50c06c326c26d50b6027af38f8545b8f6477448c88d3` passed 354 core and language tests including six compile-fail cases, five SDK tests, 31 launcher tests and 113 Python worker tests. This run excluded the separate Python project SDK tests. Each of 21 prebuilt runs passed all 348 ordinary core and language tests in 0.7553 s at p50, 0.7724 s at p95 and 0.7870 s maximum. The guard trials on this snapshot covered 25 Rust mutations over 21 tests and seven Python worker mutations. All three phases passed independent review. The previous snapshot's other 210 Rust trials still require a rerun on the final source.

The generated Python probe ran under CPython 3.13. The first corresponding Rust build failed with E0433 because the generated records referenced an absent worker SDK. Rust 1.99.1 also rejected the primitive `f16` type with E0658. Checking Rust signatures and generated source does not establish worker execution.

After adding the [record SDK](crates/README.md#rust-operator-records), a direct Rust caller linked two separately compiled operator crates generated from one project. The probe checked raw names, declaration order, nullable lists, signed zero in half precision, both union routes, in-memory blob lengths and a price calculation. The two count results were 133 and 126, and the charge was 299. The probe also introduced stale Rust source, observed a failed check without writes and verified the regenerated bytes. Node admission and execution through `tl run` remain open.

Two three-way Git index merges combined independent changes to the leaf and its schema. Both orders correctly reported one stale Rust output and converged to clean generated bytes. A separate [tensor check](../crates/tl-lang/src/tests/codegen/tensors.rs) exercised typed inputs. An independent 11-case CLI probe initially found three accepted element type mismatches and four rejected valid arguments. All 11 outcomes matched after the binding fix.

A built CLI probe ran 17 checks against all ten [warning codes](cli.md#repository-tools). It exercised individual suppression, combined lists, warning denial, JSON positions, error output, edits and restoration. The initial unknown-code diagnostic omitted the invalid name. The corrected [command](../crates/tl/tests/check.rs) rejects it before writing.

A separate probe of [Python imports](../crates/tl-lang/src/tests/leaf/boundary.rs) found 16 mismatches in 42 cases. It exposed five missed paths through assignment aliases, seven accepted local definitions shadowing standard types and four rejected re-exports. The corrected checker matched all 42 expectations without writing the projects. A [Rust import probe](../crates/tl-lang/src/tests/codegen/rust.rs) compared the checker to a typed caller compiled with `rustc`. Both `lib.rs` and standalone `ops.rs` roots matched all 33 expected outcomes after initially missing 13 each. Six additional cases per layout exercised restricted visibility, private aliases and child module shadowing. Four initially failed. Both layouts then matched all 39 outcomes. These probes test static resolution.

The [generated record check](../crates/tl-lang/src/tests/codegen/python.rs) now checks field imports even when the generated bytes match. Eight of 16 CLI cases initially accepted a local module or package masking `pathlib.Path` or `datetime.datetime`. All 16 matched after the fix, including clean checks before the edit and after undo.

Follow-up [module tests](../crates/tl-lang/src/tests/codegen/python.rs) distinguish a namespace package, a regular package and an existing package member. The first CLI probe disagreed with CPython 3.13 on seven of 15 imports. Six more cases exposed two import-order errors. After both fixes all 21 matched. An additional 68 CLI checks covered ignored, tracked, linked and conflicting pipeline, Python and Rust sources, including transitive paths.

A separate probe loaded 25 import layouts through the Python worker and compared each annotation with the intended generated type. The CLI initially disagreed on 11 cases. After fixing dotted paths and re-exports, one case still failed when a package alias referred to an already loaded submodule without a package initializer. The checker now recognizes visible namespace packages in the source snapshot. All 25 cases agreed.

An existing [latest-input fixture](../crates/tl-lang/tests/latest.rs) loaded `ops.py` and imported `ops._types` from it. The [Python worker](../py/tensorlane/worker.py) raised `ModuleNotFoundError` on that input. The fixture now calls the same functions in `scores.py` and retains every delivery assertion. A separate regression checks rejection of the original path. With the new name, the worker loaded the generated type and the test call returned 18.

The [Rust glob tests](../crates/tl-lang/src/tests/codegen/globs.rs) cover direct, renamed and publicly re-exported records. Initial generation could omit a required type or include a declaration hidden behind a local struct. An independent comparison with 52 real Rust callers found 27 mismatches, then 19 after the first re-export fix. After sharing scope resolution, all 39 valid callers ran and matched expected results. Each of the 13 invalid cases failed with the expected compiler diagnostic.

Another 51 Rust cases exposed 23 discrepancies involving nested exports, local names and files outside the module tree. Generation now follows [module declarations](../crates/tl-lang/src/leaf/rust/modules.rs) from the operation entry points. The generator and checker resolve the same public imports, including aliases across siblings. All 51 cases matched after the change. The original 52 caller cases also passed again.

A [SQL interpolation probe](../crates/tl-lang/src/tests/query.rs) initially found 39 mismatches in 81 CLI cases. The compiler combined separate numeric tokens, misread JSON escapes and applied SQL rules to pipeline comments. After the fix the CLI accepted 53 typed queries, rejected 26 invalid substitutions and rejected two syntactically valid queries whose bare nulls lacked an output type. The formatter agreed with the syntax expectations on all 81 cases.

A [Cargo probe](../crates/tl-lang/tests/rust_dependencies/reachability.rs) compared operation hashes from a persistent editor and clean processes against 80 offline, locked Cargo builds and executable results. The two workspaces used a virtual manifest and a root package respectively. Each ran 27 ordinary and 13 custom target builds, counting edits and restorations. Earlier probes detected unrelated source and unused patch edits changing hashes. An intermediate harness also combined a profile restoration with a member edit, triggering a rebuild. The isolated trials preserved the hash and avoided rebuilding on warm checks and edits to unrelated members, unused patches, unselected versions and unreachable plain source files.

| Original lines | Check | Scope |
| --- | --- | --- |
| GR0030–0054, RQ0010 | [Grammar cases](../crates/tl-lang/tests/grammar.rs) | Token restrictions, formatter and diagnostics |
| LA0026–0048, RQ0011–0013 | [Annotations](../crates/tl-lang/tests/annotations.rs) | Computed schemas and nullable list elements |
| RQ0012–0016, LA0079, LA0350 | [Macros](../crates/tl-lang/tests/functions.rs) and [actor identity](../crates/tl-lang/tests/identity.rs) | Lowering, anonymous identities and forward references |
| LA0101, LA0394, ST0212 | [Spread cases](../crates/tl-lang/tests/spread.rs) | Per-occurrence writer and column inputs, order, nullable numeric widening, historical aliases |
| LA0152–0233, RQ0014–0018 | [Paired invocation matrix](../crates/tl-lang/tests/matrix.rs) and [inputs](../crates/tl-lang/tests/matrix/inputs.rs) | Logical calls, projection tags, ports and static rejection |
| RQ0039–0045 | [Workspace sources](../crates/tl-lang/tests/rust_dependencies.rs) and [generated types](../crates/tl-lang/src/tests/codegen.rs) | Source containment, invalidation and generation |
| GO0034–0035, RQ0354–0355 | [Calibration fixture](../crates/tl-lang/src/tests/sources/project.rs) | In-memory compilation and clean comparisons |

Run `cargo test --locked --release -p tl-lang --lib tests::sources::project -- --nocapture` for the larger fixture. The initial optimized run used 100 pipeline files, 500 Python files with 25,700 nonempty lines and 500 tables. Each of 21 processes compiled cold, repeated unchanged and edited an entry point, a shared dependency and a pipeline in sequence. Each edit also ran a fresh compiler. The test checks exact changed table sets and compares the resulting graphs.

The initial binary (SHA-256 `48984e4337a40ff793c7fd13cd3493e9f85932f6e27b51bc3c6c3a21ff5c101a`) produced the following baseline on a six-CPU host. Elapsed times include test counters and observation of start and stop messages from a parent process. The p95 uses inclusive interpolation. Peak child RSS was 72,132 KiB. These observations precede the change to declaration ordering. They cover compilation only.

| Build | p50 ms | p95 ms | Pipeline parses | Python parses |
| --- | ---: | ---: | ---: | ---: |
| Cold | 111.88 | 114.62 | 100 | 500 |
| Unchanged | 15.68 | 16.57 | 100 | 0 |
| Entry edit | 15.81 | 18.59 | 100 | 1 |
| Helper edit | 15.50 | 18.11 | 100 | 1 |
| Pipeline edit | 15.28 | 16.34 | 100 | 0 |

A second 21-process run after the ordering and type changes used optimized test binary `a2d4a36ab9f85342f5017682e9f8ab6b3fa8bfb0eab50eff4cbd55ec505b1a43`. Cold p50 and p95 were 114.08 and 118.22 ms. Unchanged p50 and p95 were 16.16 and 18.10 ms. Work counts stayed the same. Peak child RSS was 72,004 KiB. These runs do not establish worker performance or Python parity.

### Column projections

The integrated local CLI `99e79bd4` passed the 227-case SDK suite, 78 independent CLI checks and three additional nullable spread cases. Both [spread examples](language.md#spread-tables) ran after two formatting passes. Selecting `id, aug` from the combined table retained the missing value and used zero additional leases. The seven affected Rust packages passed 861 tests. The editor checks covered the Tree-sitter corpus, VS Code, Workbench grammar and actions, and the LSP protocol.

On that build, the five-row spread read four local ranges totaling 977 bytes. Switching from shared to per-writer selection, reordering columns, replacing the selections with equivalent omissions and restarting each used zero stages, leases, payload reads and payload writes. Six isolated changes disabled checks on historical selection, reopening, row-domain retention or [publication](../crates/tl-coord/tests/catalog/publication.rs). Each exposed the expected incorrect result and the restored test passed. These measurements cover local execution only.

The [projection cases](../py/tests/scenarios/pick.py) run through the local CLI and SDK. On `bbb64820` all 23 passed. In a separate set of 51 CLI checks the same binary preserved repeated rows, typed empty tables, reads of retained historical fields after reordering, opaque computed fields, projected SQL and zero-lease reuse after a restart. Five isolated compiler changes removed a missing-field check, reversed field order, skipped shared selectors, disabled physical ordering or reverted the spread version. Each failed the intended [compiler](../crates/tl-lang/tests/compiler.rs) or [spread](../crates/tl-lang/tests/spread.rs) case. Restoring each change restored the corresponding suite.

A wider current binding could previously expose an omitted column from an earlier commit. Selecting a computed historical column on its own could also lose the row domain. On `76d7b77c`, all 26 projection cases, the same 51 CLI checks and 27 separate history checks passed. The history cases include a second snapshot, sibling aliases, SQL after restart, and single computed fields. Of 38 [branch and commit previews](../crates/tl-coord/tests/catalog/history.rs), 18 retained the requested fields and 20 rejected unavailable fields. Both outcomes required zero object requests and no writes in the catalog tests.

The [shared spread tests](../crates/tl-lang/tests/spread/optional.rs) cover nullable columns, repeated and missing writers, incompatible types and cache identity by physical slot. On `d3a7df3c`, all nine [local CLI cases](../py/tests/scenarios/optional_pick.py) passed. With five stored input rows, a separate local probe observed one lease, five reads totaling 1,185 bytes and no reads of 494,886 hidden bytes. Selecting only `aug?` read 208 bytes from its supplier and no payload from the writer missing that field. Reordering and reopening used zero leases and zero payload operations. A selected value edit still reran the spread and its consumer.

A [worker regression test](../crates/tl-node/tests/relational.rs) measured 138,420,424 bytes in a single missing tensor column for 65,536 rows of 512 floats. Splitting before allocation kept each null array in this case within 8 MiB. The scalar case retained its original frame count. A separate local runtime limitation affects temporary spreads feeding a function. Both an ordinary selection and an optional selection failed with `temporary output has no live subscriber`.

A local release comparison used 200 views over one 200-field editable source in memory. Each of eight alternating pairs compiled a fresh repository once and recompiled it 31 times. All 248 warm samples per variant and shape are included. Selecting four columns took 6.586/7.412 ms at p50/p95 before borrowing the source table and 2.018/2.227 ms afterwards. Omitting four took 8.344/9.292 ms and 6.543/7.638 ms respectively. Both builds emitted one graph node. This measures the compiler alone.

On `24d183b9` a five-row, two-writer spread with stored inputs used one lease and four selected local reads totaling 977 bytes. No read intersected either omitted range. The equivalent per-writer, reordered and reopened runs with a named consumer used zero leases and zero payload reads or writes. Changing a selected value still caused full recomputation of the spread and consumer in that trial.

The [ordinal union reader](../crates/tl-exec/src/relational.rs) uses a new [operation version](../crates/tl-lang/src/source/union.rs). The former reader could swap values across aliases of the same anonymous physical source. Existing spreads need a one-time recomputation. In four local upgrades from `63e31122` to `6ff253e2` the source stayed cached, the spread used one lease and the first run after another restart needed zero leases. Prior commits retained their original roots.

### Pipeline syntax reuse

A [frontend](../crates/tl-lang/src/leaf/sources.rs) retains successful pipeline syntax up to a 1 MiB source budget including paths and file slots. This budget measures source and slots only, excluding heap allocations within syntax trees. Every build reads the current bytes, rechecks names, dependencies, generated files and locks, and builds the graph again. A new frontend starts without pipeline syntax. The host preview currently constructs a new frontend for each request.

The first reuse trial stored a second copy of each definition name. In 21 alternating pairs its unchanged median fell from 15.87 to 15.52 ms, while clean entry rebuilds rose from 115.64 to 117.31 ms at p50. The revised implementation keeps byte ranges into the same validated source.

The next trial compared optimized binaries `64cb994311f06d4306d5f6282c8277a8ff20beac2318405a4c49827a8b36ab9b` and `1b05ff59e8ed7347f5130e5561e3e4154e7af2849a690a9b235a2fcbebcf77be`. The same 21 alternating pairs used fresh processes and excluded no samples. Peak RSS across both variants was 73,600 KiB. Each fresh compilation parsed 100 pipeline and 500 Python modules. Neither variant reparsed an unchanged Python module on the warm or edit paths.

| Phase | Before p50 / p95 ms | After p50 / p95 ms | Pipeline parses before / after |
| --- | ---: | ---: | ---: |
| Cold | 116.72 / 118.76 | 115.91 / 119.60 | 100 / 100 |
| Unchanged | 15.98 / 17.45 | 15.74 / 16.90 | 100 / 0 |
| Entry edit | 16.16 / 17.48 | 15.72 / 17.48 | 100 / 0 |
| Helper edit | 16.02 / 17.23 | 15.66 / 17.45 | 100 / 0 |
| Pipeline edit | 15.59 / 16.30 | 15.35 / 16.84 | 100 / 1 |

All edited outputs matched clean builds. The reduction in parsing work was exact. Timing changes were mixed. Paired bootstrap intervals for the unchanged p50 and p95 ratios both crossed 1 (4,096 resamples, seed `0xe49ed2bf`).

The later optimized test binary `a955b16cbde511ff44824d4e3fc5e97982f4b5008a3d9ef70ede0764886b5a56` ran the same fixture in 21 processes. Cold p50 and p95 were 109.15 and 112.10 ms. Unchanged p50 and p95 were 15.79 and 17.13 ms. All work counts matched the revised implementation and all edits matched clean builds. Peak child RSS was 74,344 KiB.

Optimized binary `46a240c411aa1b74724e53fde7b4af811a6d39a71b796f1713c60d4f87f23eb0` repeated the calibration in 21 processes on snapshot `9de8a374`. Cold p50 and p95 were 117.82 and 122.62 ms. Unchanged p50 and p95 were 15.58 and 17.09 ms. Peak child RSS was 74,192 KiB. Each parse count and each clean comparison matched the fixture.

On snapshot `60d796d2` the optimized binary `f258858470072ded30faf2ea4c130490d22f3b1cd178d0686382bbf7bf7747b2` repeated all 21 trials with a peak child RSS of 74,416 KiB. Each fresh comparison matched. The parse counts below measure a persistent compiler. A CLI preview includes separate Git, service and planning costs.

| Phase | p50 ms | p95 ms | Pipeline parses | Python parses |
| --- | ---: | ---: | ---: | ---: |
| Cold | 116.97 | 122.09 | 100 | 500 |
| Unchanged | 15.58 | 17.15 | 0 | 0 |
| Entry edit | 16.04 | 17.83 | 0 | 1 |
| Helper edit | 15.32 | 16.54 | 0 | 1 |
| Pipeline edit | 15.33 | 16.03 | 1 | 0 |

### SQL template scanning

The initial fix for escaped interpolation strings restarted SQL tokenization over the remaining text when the SQL and pipeline lexers disagreed about the closing brace. A 7,728-byte query with 512 escaped quotes sent 1,977,136 bytes through the SQL tokenizer. The [scanner](../crates/tl-lang/src/query/template.rs) now asks SQL to identify an opening delimiter. It hands the enclosed text to the pipeline lexer, decodes JSON once and retains complete SQL terms when an apparent opening delimiter lies in quoted text. A separate work check includes bytes consumed by both lexers and mixes hidden and active substitutions.

Each comparison used 21 alternating process pairs without exclusions, four repetition counts from 32 to 512 and five cases per process. The optimized Rust tests counted the input bytes supplied to the SQL tokenizer separately from the pipeline lexer. Timing covered one formatting call, followed by a byte comparison and another call checking idempotence. The first six variants were rejected after a control slowed down. The seventh compared binaries `03a7b7c6523697e965283b33c9ad73aba195f4d059348fbf334d57274bf004f8` and `cd79fc09e29dc52cf543c9a774b710438de4c129ea195dfe48f2d1e3adec96fe`. The table shows the largest case for each input pattern.

| 512 terms | Before p50 / p95 ms | After p50 / p95 ms | SQL bytes before / after |
| --- | ---: | ---: | ---: |
| Unicode escape | 0.778 / 0.819 | 0.674 / 0.721 | 7,728 / 2,087 |
| Escaped quote | 71.853 / 73.658 | 0.576 / 0.612 | 1,977,136 / 2,087 |
| Pipeline line comment | 1.018 / 1.041 | 0.642 / 0.744 | 6,192 / 2,087 |
| Apostrophe in that comment | 51.606 / 53.393 | 0.634 / 0.688 | 1,583,152 / 2,087 |
| Quoted SQL text | 0.517 / 0.559 | 0.482 / 0.557 | 11,312 / 11,690 |

All 840 formatted outputs matched their corresponding references. Of 40 paired 95% bootstrap intervals for the p50 and p95 ratios, 30 were below 1 and ten crossed 1 (4,096 resamples, seed `0xe49ed2bf`). The built CLI also matched before and after on 64 formatting requests and eight schema checks each. These comparisons concern formatting only.

### Editor hosts

The [stdio suite](../crates/tl/tests/lsp.rs) and [role tests](../crates/tl/tests/lsp/roles.rs) check SQL references, alias renames, glob resolution, qualified columns and completion. A repository probe exercised full token responses, edits, deltas and undo across 12 pipelines and 4,356 tokens. Before the fix, restoring one file could classify a column as an unrelated operation. The corrected vectors matched clean responses. A second editor probe passed 95 assertions after initially missing 23.

The [native parser](../editors/tree-sitter-tlane/verify.py), [shipped WebAssembly parser](../ui/tests/grammar.js) and [Rust parser](../crates/tl-lang/tests/grammar.rs) reject the same [42 negative examples](../editors/tree-sitter-tlane/test/invalid.json). Earlier native and WebAssembly versions accepted 16 of the first 23, including unbounded loops, positional arguments after keywords and malformed type expressions. The Rust parser accepted all six additional examples with a qualified or versioned `secret`, `latest` or `broadcast`. The editor checks also exercise escaped letters in valid `@order` strings.

| Host | Observed scope |
| --- | --- |
| Neovim 0.12.4 | Headless [Tree-sitter and LSP example](../editors/tree-sitter-tlane/test/neovim.lua) with 16 tokens |
| VSCodium 1.116.02821 | [VS Code extension](../editors/tests/vscode.cjs) running in the desktop host with an explicit CLI and with two repositories and CLI discovery outside PATH |
| Zed 1.3.6 | The Preview 1 core module failed to load directly. The [Preview 2 component](../editors/README.md#zed) launched `tl lsp`. A trace confirmed initialization and the exact pipeline text in `textDocument/didOpen`. |
| Chromium 152.0.7977.82 | An isolated page loaded the shipped parser and query. All 53 syntax cases passed, covering 13 guide fragments, 12 pipelines and 28 other examples. |

The Chromium run then timed 31 calls per pipeline with the same text, including parsing and capture conversion. The worst sample took 1.97 ms. Three pipelines exceeded the 1 ms limit. The initial import, setup and first call took 33.72 ms separately. A grammar probe does not exercise a live Workbench.

For RQ0219, a broader run rotated the 12 repository pipelines across 31 fresh Node processes and 31 Chromium contexts. Each pipeline was opened, requested unchanged, edited and restored. Every token vector matched a clean parse. Timings include capture conversion. Import, initialization and the first small sample took 12.34 ms locally and 33.40 ms in Chromium at p50, separately from the table. These runs precede the escaped-order grammar change.

| Host | Requests | p50 ms | p95 ms | Maximum ms | At least 1 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local extension syntax service | 1,488 | 0.341 | 1.297 | 6.099 | 149 |
| Chromium | 1,488 | 0.420 | 2.780 | 12.430 | 217 |

A separate experiment read the parser's capture buffer directly. In 31 alternating pairs the control missed the limit 146 times locally and 223 times in Chromium. The experiment missed 3 and 82 times respectively. It was rejected.

A second experiment compiled parsing and query capture into a single WebAssembly module using the public Tree-sitter C API. A separate range probe passed 212 comparisons on 11 inputs. Across 31 alternating pairs all 2,976 vectors matched clean parsing. The control missed the limit 145 times locally and 274 times in Chromium. The experiment missed 15 and 51 times respectively. Its maximum times were 1.678 and 5.705 ms. It was also rejected.

Reusing unchanged immutable token spans in a third experiment still missed the limit 13 times locally and 52 times in Chromium. A diagnostic run pinning the main thread to a separate CPU also missed the limit in both environments. Neither change is part of the shipped code.

A fourth experiment changed WebAssembly loading to synchronous initialization. It missed 16 times locally and 56 times in Chromium. It was rejected. A separate diagnostic increased the JavaScript heap available to young objects in the third experiment. The local process went from 17 misses to zero, while Chromium went from 66 to 63. Its worst call took 14.765 ms. The diagnostic used modified host settings and cannot establish the shipped performance.

Two further experiments changed WebAssembly size optimization and the representation of capture ranges. In 31 pairs each, the smaller module missed 10 times locally and 45 times in Chromium. The range experiment missed 18 and 83 times including conversion to token objects. Both were rejected.

A separate injection probe found 34 failures in 42 cases on the shipped WebAssembly parser. Examples include apparent substitutions inside quoted SQL text, comments and dollar strings. The CLI formatter handled all 21 corresponding syntax forms. One of these queries used integer division unsupported by the schema validator. After adding a [SQL scanner](../editors/tree-sitter-tlane/src/scanner.c), all 42 matched. The native and WebAssembly parsers also passed 14 shared fixtures. Seven scanner mutations produced the required failure and restored the parser bytes on snapshot `8f96db9687912a9114332506472363bbe7af962f947fafdc25621c3fa0263651`. The stdio probe verified references on 20 valid queries and no checked references on the unsupported one.

Chromium then passed 70 grammar cases. Separate large inputs measured the following times over 21 syntax requests per input. The two longer cases exceeded 1 ms.

| Characters | p50 ms | p95 ms | Maximum ms |
| ---: | ---: | ---: | ---: |
| 16,431 | 0.305 | 0.415 | 0.625 |
| 131,119 | 2.200 | 2.445 | 2.670 |
| 1,048,623 | 17.230 | 18.255 | 18.820 |

On snapshot `9de8a374`, another 21 requests per size took 0.290, 2.210 and 17.420 ms at p50 in the same order. The p95 times were 0.455, 2.660 and 18.195 ms. Of the 63 requests, 42 exceeded 1 ms. The limit remains unmet.

On snapshot `60d796d2` the two larger inputs still exceeded the limit at both p50 and p95. The 131,119-character case took 2.280 and 2.540 ms respectively. The 1,048,623-character case took 17.390 and 18.535 ms.

### Repository and preview probes

The large project exposed a [Python diagnostic](../crates/tl-lang/src/tests/sources.rs) whose message reported byte 13 but whose start offset was zero. In focused trials 22 of 24 CLI locations and 50 of 52 editor locations pointed at the wrong character. The syntax cache now retains the parse error's byte offset. With the same inputs all 24 CLI and 56 editor requests matched the independent expectations, including UTF-16 ranges, non-BMP characters, CRLF, repeated checks, stale edits, corrections and undo. The 56 editor requests emitted 52 diagnostics.

The [file input tests](../crates/tl-lang/src/tests/sources/file_inputs.rs) cover relative paths in direct dependencies and macros. A local Git probe exposed eight failures involving JSONL and Parquet inputs with a namesake in the caller's checkout. After the fix all 36 checks matched. A change to the selected dependency file changed the plan hash. Changing only the caller's file preserved it. Removing the selected file produced `VersionGone`. No payload rows were read by the probe.

Separate probes identified open issues with transitive dependency aliases, override validation, Git index links, plan identity after input schema changes, cost estimates without history and SQL function coverage. A preview comparison used independent copies of the same stopped store. The 49 resident results matched 49 clean previews. Ten estimate expectations failed in both paths. A different store has a separate authorization identity and produced a different plan hash.

The [index test](../crates/tl-repo/tests/checkout.rs) exposed Git resolving a link before the snapshot code could inspect it. The adapter now resolves the Git directory of the current worktree and checks its index entry directly. All seven checkout tests passed, including an index replaced after opening, a link already present on opening, linked worktrees and restoration. Four of 20 initial CLI checks incorrectly accepted a linked index. After the fix all 20 CLI checks matched. The repeated preview probe also passed all 49 resident and clean pairs, including the ten previously incorrect estimates, and the separate store check. Another 12 JSON and human-readable estimate pairs agreed.

The [planner tests](../crates/tl-plan/tests/schemas.rs) exposed four stale probe replays across source type and key changes. The [pricing tests](../crates/tl-plan/tests/pricing.rs) found zero estimates with no basis and a rounding discrepancy for an exact historical multiplier. All eight focused tests passed after changing the binding and estimate calculations. The first broader run found that the new binding also changed a pinned admission hash for inline rows. The revised encoding adds schema records only for editable roots and file inputs. The original admission vectors and all five schema and three pricing tests then passed. Two [published-result tests](../crates/tl-coord/tests/catalog/preview.rs) checked JSON values for missing prices, explicit zero, full hits, refresh and one updated row. Their previews incurred zero additional payload requests and writes.

[SQL sort alias tests](../crates/tl-lang/src/tests/query/ordering.rs) cover two views of rows with `(k, cost)` values `(1, 8)` and `(2, 7)`. Ordering by `k AS cost` using the output name returns 1 first. Ordering by the source cost returns 2 first. The compiler previously gave both views the same identity and kept the first query for both. Six executions returned the wrong pair across ascending, descending and expression keys and both declaration orders. After the fix nine row and projection checks, nine identity comparisons and all six executions of joint graphs agreed with direct DataFusion results. A separate set of 19 query families with three statements each exposed eight disagreements, then passed all 19. These include grouped queries, quoted aliases, case distinctions, filters and derived tables. In an earlier exploratory set DataFusion rejected three inputs involving duplicate CTE names and ambiguous fields. Those cases and five comparisons involving them cannot demonstrate a successful execution.

The [compiler package tests](../crates/tl-lang/src/tests/sources/packages.rs) cover per-repository signature lookup, local and staged modules, pins and editor signature help. The CLI initially resolved a package imported in a direct dependency against the caller's repository. Eight of ten package checks failed. After the change a local Git probe passed all ten package cases, ten direct path controls and a host Git check. The transitive checks below used separate fixtures.

A separate CLI probe exercised two locked projects and a project with local overrides. It checked independent package versions and operations under the same name, a dependency named `pkg`, changed code, missing files, unpinned versions and invalid signatures. All 122 checks and 262 plans matched their expectations after the fix. Each case was compared with a clean project.

The editor run on 100 pipeline files, 500 Python modules and 500 tables compared a running language server with fresh servers. The cold, unchanged and three edited projects matched, including all 8,200 semantic tokens per project. Entry, helper and pipeline edits changed exactly three, six and five table identities respectively. Invalid Python and pipeline edits reported the expected locations. Restoring each file restored the original diagnostics, tokens and graph. Formatting all 100 pipelines twice produced identical bytes on the second pass. Native and WebAssembly parsers agreed on 800 capture vectors containing 75,910 captures across eight states including malformed input and formatting.

The [Python package process tests](../py/tests/test_package_sources.py) exercise a compiled operation from a dependency. A caller's package multiplies by two and the dependency's namesake multiplies by five. The real worker returned `[15, 50]` for inputs `[3, 10]` using the dependency. Earlier probes rejected valid scoped imports, then demonstrated wrong reuse across import roots and execution through symlinks. The revised adapter passed all nine package cases, including rejection before running a linked initializer. A separate probe passed 23 requests over 13 interpreters, including repeat calls, missing packages and attempts to switch import roots. This exercises worker loading and Arrow dispatch in isolated processes. Node admission and deployment remain open.

### Dependency selection and SQL

The first integrated planner and repository changes passed 533 Rust tests across six crates. Clippy then found an incorrect module path in a new launcher test. After moving that test beside the existing module, the host, lock and check suites passed all 29 cases. The new [launcher test](../crates/tl/tests/host/origins.rs) mounts one commit twice under different store policies and checks aliases, SQL, a loop and a shared row domain.

An independent run initially found 29 incorrect denials in 100 local previews with identical data in several source locations. After recording [project origins](../crates/tl-graph/src/bindings.rs) separately from logical identities, all 31 required denials and 69 permitted previews matched. Six nested configurations passed their checks and 108 preview decisions. Another probe found a remaining error in one of 48 previews. The only use of a required input was in a loop stop condition through a temporary field.

After the [loop condition](../crates/tl-lang/src/scope.rs) included the temporary field in its inputs, all 48 previews and eight checks passed. Another probe found two incorrect permissions in 144 previews when a file contained independent terminals with the same lineage. The [selector](../crates/tl-plan/src/targets.rs) now checks the origins of public projections before pruning anonymous terminals. All 144 cases passed, including 46 denials and 98 permitted previews.

The [repository](../crates/tl-repo/tests/dependencies.rs) and [launcher](../crates/tl/tests/locks.rs) probes covered nested paths, Git archives and concurrent capture, pin updates, aliases and overrides. Fourteen groups ran 305 checks, including 60 editor requests comparing resident and fresh processes. A further probe found five cases in six where an invalid local override caused a failed update to replace the previous root lock. After fixing validation all six cases passed alongside eight transitive updates and 50 override checks. A failed explicit update can have fetched Git objects into private refs.

The [map function](../crates/tl-sql/src/map_concat.rs) was initially missing from the session. All eight independent tests failed. After registration the 10 [integration cases](../crates/tl-sql/tests/map_concat.rs) and three direct tests passed. These include sliced arrays, null values, first-key order, scalar broadcasts, a later value replacing an earlier one, memory reservations and errors during streaming. A separate CLI probe found that a nested SQL `VALUES` clause was rejected before function resolution.

A later snapshot (`b402cfbd644a1edea7b64355d48cb6954a04428214a4ad69375ed4368ace3764`) passed 545 Rust tests and failed six new `VALUES` tests. The 52 launcher tests passed. In one CLI probe 14 of 56 commands failed with nested `VALUES`. Replacing the derived input with a `UNION ALL` preserved the values and passed all 56. Another probe found 34 failures in the 56 compiler and preview cases.

Snapshot `a01cda582562f3ce0c838b819e107f75a9e5348b72e05cb9dde4c310175ca1af` passed 551 Rust tests in six crates. Clippy flagged a redundant error conversion in a dependency test. The [SQL](../crates/tl-sql/tests/values.rs) and [compiler](../crates/tl-lang/src/tests/query/values.rs) guards now distinguish a nested row constructor from a standalone command. They also cover quoted function names. All 168 CLI cases passed, including 108 SQL calls in table, CSV, JSON and NDJSON formats, 30 locked checks and 30 locked previews.

The [catalog probe](../crates/tl-coord/tests/catalog/preview.rs) initially rejected a published historical value when a new alias with the same current lineage had no archived value. The selected occurrence now controls which name is looked up. A missing historical input inside a loop had also been accepted. The compiler now exposes it as an immutable loop dependency. A [typed probe](../crates/tl-plan/tests/versions.rs) found that a stale integer response could be replayed after widening to a float. The revised binding includes historical output schemas. The ten catalog cases, six schema cases and four version cases passed. Further probes of nested scopes and multiple historical names are separate.

Independent review of snapshot `b402cfbd` verified 61 individual mutations over 40 tests. These controls cover repository policies, selection, schema binding, estimates and map behavior. They predate the final nested SQL and historical changes.

The [predicate tests](../crates/tl/tests/host/origins.rs) exercise local and correlated columns with different store policies, shadowed names and temporary inputs. An independent set initially found ten wrong decisions in 49 requests. All 49 matched after checking the columns identified by DataFusion. Scalar and record tests found 23 wrong decisions across 96 cases. All 96 matched after retaining origins through constant evaluation.

The first fix for historical names compiled 24 of 64 proposals twice. A [KEEP case](../crates/tl-coord/tests/catalog/history.rs) also showed that changing the current producer could merge two different archived results. Binding the selected occurrences before applying current KEEP passed the case and the macro, loop and ordered spread tests. In a separate instrumented rerun, all 64 proposals compiled once. Of those, 56 also compiled one archived revision and eight needed none. All eight additional missing-input cases failed as expected. The [commit test](../crates/tl-plan/tests/versions.rs) checks rejection of a proof from a different revision with the same schema and projected rows. These tests do not establish coverage of every historical expression or archived dependency.

A subsequent frozen snapshot (`56d45472421508fa8c99ff212a05939cd660235111946f470ec98f001865ea6d`) passed 568 tests in seven Rust packages and 53 launcher tests. Each of 21 runs of the prebuilt core and language loop passed 368 tests. Wall time was 0.764 s at p50, 0.779 s at p95 and 0.792 s maximum. Independent review confirmed all 95 guard mutations over 62 tests on that snapshot. These runs precede the archive, loop and spread cases below.

Five independent [archive tests](../crates/tl-coord/tests/catalog/archive.rs) initially failed. Selection lost a separately stored column, listed a missing alias as another output, bound a repeated suffix to a local slot, reconstructed the wrong producer after an edit and rejected a valid projection at publication. The corrected tests use the published revision's bindings. A negative comparison also compiles the captured source without those bindings and checks that it gives a different result. All five tests and three [publication tests](../crates/tl-coord/tests/catalog/publication.rs) passed, including a real store close and reopen. A separate [tuple test](../crates/tl-lang/tests/spread.rs) checks the source, ordinals and ports of both computed columns.

Three further [archive cases](../crates/tl-coord/tests/catalog/archive.rs) found that an unpublished historical alias could appear in SQL and cache subqueries and change the storage policy of a temporary result. After excluding unresolved bindings from these lookups and keeping them separate during planning, all 24 catalog cases passed. The SQL control read the three stored strings in order. The missing alias required no object requests.

For RQ0133, 13 of 30 CLI previews had wrong loop work estimates, including a one-iteration loop with two outside inputs of two and five rows. It reported one chunk of two rows. The [corrected planner](../crates/tl-plan/tests/loop_domains.rs) reported two chunks and seven rows. All 30 locked checks and 30 previews passed, including the empty and unknown-size controls. The [handoff tests](../crates/tl-plan/tests/handoff.rs) then found an invalid spread cache hit and an accepted completion of four rows for a five-row input. The repeated writer, rejected proof, retry and overflow cases passed in a 109-test planner run. Large row counts in these unit tests use metadata only.

A [loop admission test](../crates/tl-plan/tests/handoff.rs) found that changing the concurrency inside a loop left the admission hash unchanged. A CLI probe also found that its first retention comparison was invalid because the selected output required storage in either configuration. The corrected probe observed ten collisions across 30 edit-and-restore sequences. Each used a locked check and preview before, during and after the edit. After including the inner settings, all 30 sequences passed. The direct planner test checks that identical lineage, logical input snapshots and work stages coexist with a changed admission hash and rejection of the old hash.

### Optimized local preview baseline

For GO0035 and RQ0355, snapshot `60d796d2` used release binary `195ee004945fdd046cf8837b904d9d599e42de4bec7ea037dd5409f8bc9f1217`. A separate process issued each locked JSON plan against a running local owner. The untracked Git project had 100 pipelines, 500 modules, 25,700 Python lines and 500 tables. The preset selected 100 terminals. Each of 21 series included the six requests below and four fresh comparisons. All 210 responses were checked, with no samples removed. The first interval ends at complete output. The second includes CLI exit and end of both output streams. Both start before process creation.

| Request | Full JSON p50 / p95 ms | Exit p50 / p95 ms |
| --- | ---: | ---: |
| Cold | 502.20 / 515.92 | 503.06 / 516.81 |
| Unchanged | 98.44 / 105.34 | 99.29 / 106.42 |
| Entry edit | 102.08 / 104.18 | 102.78 / 105.03 |
| Helper edit | 100.15 / 103.43 | 100.92 / 104.20 |
| Pipeline edit | 98.77 / 103.26 | 99.67 / 104.41 |
| Owner restart | 198.78 / 201.66 | 199.52 / 202.40 |

Per-process client RSS peaked at 23,352 KiB. Owner observations reached 70,756 KiB, a lower bound. Separate work measurements reproduced the responses and found 19 client and seven owner Git process starts, 1,102 blob reads for 601 sources and 1,441,104 bytes read on an unchanged request. The owner reparsed 100 pipelines on each request. The Python parse counts for the first five requests were 500, zero, one, one and zero. Entry, helper and pipeline edits affected three, six and five tables. This measures local planning only. Execution, object requests through publication, remote latency and Python parity require separate measurements.

A subsequent private experiment on snapshot `a01cda58` reused verified Git bytes within one proposal. It reduced blob reads from 1,102 to 601. Over 21 alternating pairs the control and experiment produced 420 checked responses and equal CLI output block counts in each phase. Unchanged terminal p50 and p95 fell from 98.69 and 101.58 ms to 87.03 and 90.05 ms. Cold p50 rose from 533.93 to 549.13 ms and p95 fell from 582.48 to 568.85 ms. Both cold 95% paired bootstrap intervals crossed 1. The second arm was slower on all 21 cold pairs. Observed peak owner RSS rose from 66,924 to 70,792 KiB. A difference was already present before the first command. Twelve of 40 timing comparisons were inconclusive. The experiment was rejected.

### Integrated local checks

Snapshot `cd75dbc648364e9ccc435ec6c4ed69c9734606edca1547ac4594a7aadd1d535f` passed 630 tests across nine Rust packages and 53 launcher tests. The debug launcher had SHA-256 `b72d8844c89e7213160c8a8e537a986e2ca1ba7d23e59a189b08292344a9e428`. Repository checks, formatting, generated types, the four editor hosts above and 80 offline Cargo build comparisons passed. In Chromium, 42 of 63 large-input timings still exceeded 1 ms. The two larger cases measured 2.205 and 17.345 ms at p50 and 2.635 and 18.260 ms at p95.

The prebuilt loop ran 369 core and language tests in each of 21 trials. It took 0.766 s at p50, 0.781 s at p95 and 0.783 s maximum. The [calibration project](../crates/tl-lang/src/tests/sources/project.rs) used the same 100 pipelines, 500 modules, 25,700 Python lines and 500 tables. The persistent compiler and the CLI used separate optimized binaries. The compiler binary had SHA-256 `5961ce5c9c734f7206d12c269ef233aa0ff49d04f664388358b3499a3d21757c` and peaked at 74,400 KiB. All 21 sets of edits matched fresh compilations.

For GO0035 and RQ0355, the optimized CLI had SHA-256 `3202e839f6ff1452142d291271f6b09348befa63af104976f0588fb4adae895a`. All 210 previews matched the independent checks, including four clean controls in each of 21 series. The local owner was listening before each command. The first timing column measures only compilation. The last two use the [CLI intervals](#optimized-local-preview-baseline).

| Request | Compiler p50 / p95 ms | CLI full JSON p50 / p95 ms | CLI exit p50 / p95 ms |
| --- | ---: | ---: | ---: |
| Cold | 115.43 / 118.00 | 507.21 / 521.32 | 508.00 / 522.15 |
| Unchanged | 15.63 / 17.32 | 98.79 / 103.46 | 99.61 / 104.36 |
| Entry edit | 16.03 / 17.88 | 100.23 / 102.13 | 101.00 / 102.92 |
| Helper edit | 15.28 / 16.31 | 101.34 / 102.91 | 102.13 / 103.66 |
| Pipeline edit | 15.24 / 16.37 | 100.43 / 103.20 | 101.13 / 103.98 |
| Owner restart | — | 202.52 / 207.69 | 203.28 / 208.48 |

Across the first five rows both paths parsed 500, zero, one, one and zero Python modules. The persistent compiler parsed 100 pipelines cold, one on the pipeline edit and zero otherwise. The owner parsed all 100 on each preview. The work probe still counted 1,102 Git blob reads for 601 identities per request. CLI peak RSS was 23,256 KiB. The highest owner sample was 71,432 KiB. The kernel reported 28 decreases in the sampled high-water mark, so this is a lower bound. This series measures local previews only.

The SQL probes passed 33 schemas, 14 rejection checks, 19 alias families, 24 sort checks, 39 identity comparisons and all 168 launcher cases described above. An exploratory probe again failed on the three invalid queries and their five dependent comparisons. They remain inconclusive. The 64 archive scenarios passed with and without instrumentation. Every observed proposal compiled once, with one additional archived compilation in 56 cases. Eight missing-input controls failed as expected.

Twenty groups of repository and dependency tests passed 574 checks. These included 399 previews, 100 checks through the launcher and six interrupted Git captures. Independent inspection reconstructed 17 run commit hashes from their Git contents. A comparison with previous binaries found changed admission hashes for all 271 successful previews. The test stores had distinct UUIDs. In a separate experiment, 13 isolated copies of the old catalogs used a synthetic starting term to reproduce the original owner term at startup. Another 13 used the next term. Matching store and term reproduced 263 hashes exactly. The other eight were the loop cases identified in advance from the [admission change](#dependency-selection-and-sql). Changing only the term changed all 271 hashes.

All 49 pairs of resident and clean previews matched. One additional hypothesis predicted that renaming a Python parameter would preserve the plan hash. A separate probe compared Python syntax trees and keyword calls with 17 CLI previews. Changing a parameter name changed the reached Python syntax tree and which keyword the checker and Python accepted. The positional call still returned the same value in Python. Its plan hash changed. A comment and whitespace edit preserved the hash. See [identity](runtime.md#identity) for the distinction between reached code and table display names.

The locked Python suite on this snapshot passed 118 tests and failed six. All six were [SDK cases](../py/tests/test_sdk.py). Two reached the unavailable edit path and four reached the unavailable run path. See the [command guide](cli.md#sdk) for the exposed operations.

Independent review matched 57 guard changes to 36 distinct tests on this snapshot. All 171 executions had the expected outcomes. Each trial passed before the change, failed at the intended assertion with the guard disabled and passed after restoration. These cases cover origin policies, cache filters, archived inputs, publication, loop estimates and spread coverage. The complete set of guard trials still needs to run on the final product.

### Speech project

The [speech model packages](../pipelines/tts-benchmark/models/pyproject.toml) now include the extracted decoding and inference helpers. The locked project suite ran 81 cases, with 70 passes, nine missing weight fixtures and two cases requiring the worker environment. Both worker cases passed in a separate locked build of the native worker. Seven focused CPU comparisons also passed before and after the split. Full synthesis with released weights remains unverified.

An isolated local planning probe used 243 files and a debug launcher. It made 78 requests covering the 12 pipeline files and six presets, including 24 fresh previews. All repeated plans matched the corresponding clean responses. An ASR revision changed the plan hashes for accuracy, quality and comparison. Undo restored all six. An initial expectation that all nodes on an empty store would be new failed for all six presets. An independent traversal of the graph then checked 1,112 statuses and 1,892 direct dependency blockers across four rounds. Each round had 40 new nodes and 238 marked `Stale` with `UpstreamChanged` because upstream inputs were unresolved. All matched the traversal. None of these previews performed inference.

On snapshot `cd75dbc6` the optimized launcher repeated all 78 previews. A reference graph that omitted the base row domain of extended columns gave the wrong prerequisites for three presets. Including both the domain and projected dependencies matched the four sets of six previews. The speech test environment again reported 70 passes and 11 skips. All three worker cases passed with the native worker installed, including the two skipped in the speech environment. Nine weight-dependent tests remain unverified.

## Local data path

[Local data path verification](local-data.md) records the storage and SQL evidence for GO0036 and RQ0356. It includes the [integration tests](local-data.md#local-storage-integration), regressions and [50 million persisted rows](local-data.md#local-persisted-rows). The hosted tests and complete scale and performance requirements remain open.

All milestones remain open. The [component tables](requirements.md#language-and-projects) describe the checks available at the starting revision and subsequent additions. Runtime, hosted, scale and parity evidence must be established separately.

## Local execution contracts

GO0037, GO0045, RQ0357 and CR0219 cover the move to local execution. The initial 13-package run on `1af460d1` passed 321 distinct Rust tests in 322 executions. The separate CLI build with default features disabled failed with 37 errors in the assembly target and four in the handoff target. Both depended on optional host imports.

On `e10da466`, the [launcher](../crates/tl/tests/assembly/main.rs), [node](../crates/tl-node/tests/worker.rs), [server](../crates/tl-server/tests/handoff.rs), [owner](../crates/tl-coord/tests/handoff/provenance.rs) and [client](../crates/tl-cli/tests/handoff.rs) retained all 14 original named assembly and handoff cases. The focused run passed 164 distinct Rust checks in 175 executions, including 11 repeated with CLI default features disabled. The [socket test](../crates/tl-cli/tests/assembly/main.rs) observed ordered selection, denied access, a second request and two response fragments. A test peer supplied the replies. The [real host tests](../crates/tl/tests/host.rs) separately exercised authorization and backpressure.

The [worker closure tests](../py/tests/test_closure.py) initially exposed 35 failures. The new [protocol](runtime.md#native-python-worker) passed 41 closure cases and the previous 113 worker tests. Seven Python and three native guard changes reproduced the expected failures and passed after restoration. An independent process observer counted 14 successful closures, eight errors and four process cuts. Worker-only tests exclude the SDK.

In a subsequent [assignment test](../crates/tl-coord/tests/handoff.rs) the owner accepted a build that supplied no binary. It also tracked a job without a worker. The [node](../crates/tl-node/tests/handoff.rs) accepted an empty authorization. After enforcing the identity checks at both boundaries, 25 focused tests passed on `59fc011d`. These checks do not prove a running scheduler, hosted admission or execution of a user workload.

### Local run probes

For GO0037 and RQ0357, snapshot `10276c58` passed 343 of 344 test executions. The speech project failed to parse a changed SQL expression. In an isolated copy with that expression corrected, `3fe26c10` passed 356 executions including repeat runs with reduced features, 343 unique cases and 34 distinct compile-fail tests. Clippy passed there. On the earlier assignment snapshot `cb6c519c`, disabling 24 individual guards caused the intended failures across 11 test cases. The restored checks passed.

The [edit capture](../crates/tl-repo/tests/edits.rs) change passed 36 repository cases and 12 guard removals on `6d287e4e`. A separate [staged edit](../crates/tl-store/tests/staging.rs) probe caught an invalid schema on a zero-row batch. Nine store and 11 repository cases passed after the fix. On `a16eeec6` the node and execution driver passed 28 cases including six Python process tests. All 12 tested guard removals failed for the expected reason. These are separate component results.

The debug launcher on `1f7204c6` passed five of eight local foreground scenarios. Inline input, a Python source, a map, a source followed by a map and a chain of maps each passed cold execution, a full-hit preview and rerun, rejection after a source edit and resubmission with a new hash. The checks compared SQL values, immutable Git revisions and branch generations. Pipeline SQL without inputs, SQL over input and a mixed pipeline failed at assignment. These tests did not establish zero requests, zero leases, row identity, progress, process recovery or parity. The initial local path used a separate in-memory write grant and a separate dispatch path. Durable grant fencing and binding the complete coverage receipt need independent tests.

Two subsequent debug binaries on `c6edeac1` and `2685a8f4` passed all eight foreground scenarios. An independent replay checked 216 commands per binary, including 120 previews, 32 submissions, 24 distinct successful publications, 40 exact SQL results and eight stale submissions with no ref change. Eight warm replies per binary reported zero leases. Independent lease, handler, RPC and object counts remain open.

On `2685a8f4` six of 11 SDK tests passed, including edits and rejection of derived-table edits. Two tests lacked wait and cancellation and three required actor execution. The [assignment regressions](../crates/tl-store/tests/publication/assigned.rs) first exposed late writes, publication with outstanding work and reads through an already superseded grant. Twenty publication and four revocation checks passed after the fixes. A separate Python driver comparison on `c31d7ba4` preserved 1,028 provisional rows over five frames including a late failure. Output schema checks fell from ten to five, width checks and field construction each from six to three and slot checks from four to two. All 19 tested guard removals produced semantic failures, followed by passing restored trials. This measures checks only.

The debug launcher on `faf32777` passed the same eight local foreground scenarios. An independent provider trace using 1,024 uploaded rows found one metadata probe, zero object requests and zero assignments for a full hit through publication. It counted two write transactions against a budget of one. With both maps retained, cold execution used two GETs and two PUTs. The second GET fetched the intermediate that the first worker had just written. A temporary intermediate failed at the assignment grant. A cold download used one GET. These observations use instrumented local storage. Remote and timing budgets remain open.

On `553e08ab` the eight foreground scenarios passed again. Seven of the eleven [SDK tests](../py/tests/test_sdk.py) passed, including a 5 ms wait timeout, cancellation and terminal wait. A detached source and map completed, but SQL failed on a projected extension. The other three failures require actor execution. The [observation tests](../crates/tl/tests/host/observation.rs) also exercise restart, branch selection, immutable parent pages and a terminal outcome racing a zero deadline.

On `553e08ab` and `40e21666` an independent replay of the eight scenarios checked 306 commands per binary. These included 24 successful publications, eight stale submissions, 24 status checks, 24 history queries and 66 SQL results with 334 rows. On `40e21666` and `9729802c`, four full-hit cases each made one WAL commit, one probe, zero object requests and zero assignments. These cover foreground and detached runs before and after restart. Cold retained runs still took two GETs and two PUTs. A temporary intermediate remains unsupported. A held upload allowed an independent operation and its consumer to complete. The dependent operation waited. A cancellation trace first exposed terminal failure before revocation. After joining the interrupted tasks, revocation preceded publication.

On `7ffc01fc` eight SDK tests passed, including a detached run and a read of an extension. Three actor tests failed. An independent 1,024-row Python chain on `40e21666` made 1,024 calls to each function cold and none on a full hit. SQL returned the expected values, identities and order. The one-cell upsert kept every ID but assignment rejected the one-row mask. The edited run needs separate verification.

A process kill after two completed jobs lost the visible row count on `553e08ab`. On `9729802c` the real owner was killed during an outstanding upload. Recovery preserved the plan hash, three leases, one cached operation and 2,048 completed rows. The terminal sequence advanced from five to six. Reopening again preserved the failed outcome. On that same build, a typed empty inline table passed cold execution and a full hit, including a count of zero in SQL. In a separate literal test, 2,049 rows needed three decodes and zero repeat value validations. Nine guard removals and one extra validation pass were detected.

### Local row execution

The [compiler regressions](../crates/tl-lang/tests/compiler.rs) caught an extension reference with no field ordinal and a filter that compiled in only one argument order. Both passed after binding each extension to column zero of its own port and selecting the most restricted compatible driving domain. The launcher on `45b04ad5` passed the extension cases but still paired filtered and unfiltered streams of different lengths. On `bc5f51a2` the singleton cases passed too.

On `e9fad997` all 16 primary CLI scenarios, 14 additional cases and seven identity comparisons passed. The primary scenarios included 11 cold runs, 11 full hits and five expected diagnostics. Filtering 2,049 parent rows retained positions 0, 1, 511, 1,023, 1,024, 1,801 and 2,048 and their original IDs. Both argument orders, repeated values, nested filters and empty selections passed. Grouping and record name collisions, independent row domains, an unrelated SQL result limited to one row and a temporary SQL input were rejected as required.

A standalone [SDK](../py/tensorlane/__init__.py) script and a separate worker trace on `680f7d3f` exercised a retained chain of two functions. The trace counted 1,024 invocations of each function cold, zero on a hit, one each after replacing the value at position 511 and zero on the next hit. All four revisions were distinct. The independent model matched values, order and identities in both maps and the source. The SDK upsert took one GET, one PUT and six write transactions. The subsequent run took four GETs, two PUTs and 14 write transactions. When the first map reproduced the same value, the subsequent run took two GETs, zero PUTs and five write transactions. The cold intermediate reread remains above budget. These local debug trials do not measure hosted or Python parity.

On `f89913a9` the [walkthrough](cli.md#walkthrough) with a fresh worker installation produced 4, 8 and 12. The second run used zero leases. All eight local run scenarios and all 37 row cases passed again. The [SDK suite](../py/tests/test_sdk.py) passed 11 of 14 tests. Three actor tests failed. A separate three-map trace on `680f7d3f` counted zero calls for an unrelated column change. Of three changed inputs, only one changed the first map's output. Each subsequent map ran once. On both revisions, killing the owner during the next upload preserved the edited input and one sealed row of progress. The rerun computed three rows and the next submission hit the cache.

### Local branch operations

For CLI0044–45, CLI0265–66, ST0355 and RQ0150, the launcher on `f89913a9` rejected both commands. The [branch handler](../crates/tl-coord/src/project/branches.rs) on `1fb5ac64` passed 12 independent CLI scenarios. The first run failed a fixture check which treated ignored local configuration as Git input. A separate digest for that file verified flag, environment and local precedence. All 12 then passed together. Six clients contested one deletion. Only one succeeded. Two worker holds tested resetting the destination to its previous value and deleting then recreating it. Both stale jobs failed to advance the branch, including after restart. A separate parser and setup check found 13 public commands available locally.

On `837a6812`, 191 focused Rust tests passed. These included [branch changes](../crates/tl/tests/host/branches.rs), [132 additional branch names and missing data](../crates/tl-store/tests/publication/refs.rs) and [withdrawn ports](../crates/tl-coord/tests/catalog.rs). A read-only session could list and could neither reset nor delete. An initial test closed the client before receiving replies. The repeat kept the connection open through a second read. Hosted policy, very long histories and old unindexed catalogs remain unverified.

On `51b088d2`, ten separate guard removals changed the expected result for extension binding, filtered inputs, an attached extension, narrowed propagation, branch pagination, strict ancestry, missing data, withdrawal, protected names and read-only authorization. All ten tests passed before each change and after restoring the guard.

### Local two-function release baseline

On `f89913a9`, the local release executable processed 1,024 ordered integers and retained both outputs. Each row uses 42 pairs with 21 submissions in each arm order. Cold and hit submissions used new client processes against the same running owner. Each Python command used a fresh interpreter. The retained Python controls included a Git revision and SQLite history. The bare controls used ordinary files. All controls wrote durable results before returning. Times in milliseconds include the foreground command and the parsed reference. The intervals use 20,000 paired bootstrap resamples with seed 4201307. Verification checked ordered values and IDs after restart.

| Python control | Phase | TL p50 / p95 | Python p50 / p95 | TL / Python p50 [CI] | TL / Python p95 [CI] |
| --- | --- | ---: | ---: | ---: | ---: |
| Retained scalar | cold | 197.874 / 264.793 | 41.472 / 43.719 | 4.771 [4.688,4.856] | 6.057 [4.898,6.185] |
| Retained scalar | hit | 37.663 / 39.719 | 38.956 / 41.776 | 0.967 [0.953,0.984] | 0.951 [0.925,0.989] |
| Bare scalar | cold | 198.968 / 215.190 | 23.823 / 25.303 | 8.352 [8.231,8.493] | 8.505 [8.036,15.715] |
| Bare scalar | hit | 37.749 / 39.771 | 15.216 / 16.307 | 2.481 [2.433,2.530] | 2.439 [2.197,2.524] |
| Retained Arrow | cold | 195.610 / 205.311 | 89.770 / 95.947 | 2.179 [2.162,2.221] | 2.140 [2.067,2.238] |
| Retained Arrow | hit | 37.487 / 40.222 | 85.251 / 89.702 | 0.440 [0.435,0.444] | 0.448 [0.421,0.878] |
| Bare Arrow | cold | 196.368 / 207.954 | 79.073 / 84.478 | 2.483 [2.460,2.539] | 2.462 [1.555,3.311] |
| Bare Arrow | hit | 37.791 / 39.965 | 15.279 / 16.512 | 2.473 [2.426,2.513] | 2.420 [2.378,2.471] |

All four cold comparisons failed. Hits were slower than both bare controls. The local layouts and isolation guarantees differed. These results establish neither equivalent-guarantees parity nor performance with R2. Each cold run committed 14 catalog transactions and each hit committed one. A separate system-call trace counted 33 Git launches in each path, two Python workers cold and none on a hit. It saw two 8,403-byte reads and two writes cold, no object traffic on the hit and one such read on download. The cold read count exceeded the one-read budget.

### Standalone Rust execution

On `6eea8f88`, 11 independent local CLI scenarios passed after correcting the test's assumptions about singleton identity and the number of builds per file. A separate crash test found that stopping the owner during compilation lost one reported lease on restart. The [storage regression](../crates/tl-store/tests/publication/refs.rs) checks recovery during and after a build, rejection of a failed receipt and a branch moving away and back. The [CLI test](../crates/tl/tests/host/rust.py) passed a cold chain, a hit, stale input rejection, a compilation error and a successful edit on the launcher from `d5898f1f`.

On `a5c7df7d`, the standalone test passed again. Four independent restart and control cases passed. While the compiler was held, live and durable state showed one lease and sequence 1. After killing and reopening the host the failed run kept the lease and advanced to sequence 2. With the operator held, the two states showed two leases and sequence 3. After recovery the sequence was 4. In both cases the destination stayed unchanged. A new run then returned five exact values and a repeat needed zero leases.

The same launcher passed 11 separate Rust scenarios and three mixed-language and record cases. Each chain with alternating Python and Rust functions processed 20 rows on five leases, zero on a hit and 15 on four leases after changing the first map. A stale preview failed before capture. The repeat after owner restart used zero leases. A generated record with fields in declaration order passed nine input rows, including duplicates. A related node build tested the Linux parent-death signal. With the signal missing, both operators survived the two-second observation window. The stopped compiler exited on SIGHUP. With the signal enabled the compiler, Rust operator and Python worker exited within six milliseconds of owner loss. This covers direct children already running.

### Local delivery experiment

An isolated build (`df54796a`) passed sealed, in-process Arrow frames to other jobs on the same node. Against `d52afef3` the local two-function trace fell from two reads to one, with two writes, one probe, two compute leases and 14 catalog commits cold. Hits used zero object requests, zero compute leases and one commit. A cold download used one read. Both release builds wrote 51 WAL frames cold and 12 on hits. The earlier `f89913a9` trace recorded 50 and 11. The extra page was in the reverse links index.

Across 42 alternating pairs the cold median went from 195.535 to 194.659 ms. The paired 95% intervals for the time ratio were 0.988–1.008 at p50 and 0.974–1.019 at p95. For hits they were 0.980–1.033 and 0.969–1.038. All four comparisons were inconclusive. The median cold peak RSS of the owner rose from 45,800 to 48,100 KiB. A difference in resident executable pages was already visible before submission. The experiment remains outside the product. The reduction in reads does not establish Python parity.

### Local row maps and refresh

On `4a8c3d10` the [append checks](../crates/tl-store/tests/publication/append.rs) passed with an independent clean comparison. Five isolated reversions or guard removals changed the outcome for tail support, ordinal, row count, positions and membership. Restoring each change restored its passing result. The SDK test first used a live ordinal in place of the base position. After deletion of position 4 it now requires position 5 and a new ID.

On `cdd4f41d` 159 focused Rust tests passed. A three-map run on 2,049 rows processed 6,147 calls. A single append processed three and an edit to the appended row processed three. The two full hits processed zero calls. Separate cold evaluations agreed at every step. Whole refresh of the middle and final stages each used one lease and processed 1,024 rows. Conditional refresh remains open. The [planner's 50B case](../crates/tl-plan/tests/multiblock.rs) covers synthetic metadata only.

The [store test](../crates/tl-store/tests/publication/append.rs) on `3910c692` exercised 8,199 input rows over five blocks, including empty leading, middle and trailing blocks after deletion. Short output failed. The complete result preserved each original ID and needed one object write. Three SDK variants passed with 4, 2,048 and 2,052 survivors. An independent SQL filter check preserved the positions of 7 of 2,049 rows and 4, 2,925 and all of 4,097 rows. Repeating two appends before execution, deleting keys and rerunning after a late failure still led to excess work in separate histories. The exact work checks remain failed.

Three isolated changes to ancestor access, membership and trailing empty blocks failed their targeted tests on `3910c692`. The first experiment that forced one block per pack escaped the write counter. An incomplete attempt had already written the first block before measurement began. On `70ccc204` the test counts writes before that attempt as well. The same change then failed with a premature write. All four checks passed on restoration.

With the binary from `402ad0b9` a [three-map SDK scenario](../py/tests/test_sdk.py) made 27 calls over 9 rows. Two separate appends then needed 6 calls, down from 33. A mixed upsert needed 7 calls. A later update across two blocks needed 4. In both edits some outputs stayed equal and stopped propagation. The full hit needed zero calls. The comparison checked every ID, position and value at each stage. Independent histories also matched clean runs across three changed blocks and after a late failure. Deletion still required 24 unnecessary calls for eight surviving rows.

A process test killed the local owner after the first of two selected blocks. The reopened run recorded two leases, one accepted row and a failure. The branch stayed unchanged. A new run made six calls, then the hit made zero. This exercises a new submission. See [linked retry](#local-linked-retry) for separate tests.

The [publication test](../crates/tl-store/tests/publication/append.rs) first exposed premature publication between writing and acceptance. On `f311bd43` six isolated mutations each failed at the intended assertion. They covered outstanding work after writing, outstanding work between blocks, a partial certificate, reassignment to another run, a changed index and changed dependencies. Each restored test passed. A further case accepted the wrong operation under the same node ID. On `3b1aba4f` the store checks the operation hash and routes owner acceptance through `Store::seal_job`. Removing the hash check reproduced the substitution and restoring it fixed the test. All 168 focused Rust cases passed.

### Local linked retry

For CLI0057 and RQ0143 the [six local cases](../py/tests/sdk_retry.py) run through the SDK suite with a built launcher and installed worker. A process received the three first-stage calls and held a port to make the next function fail. After a checkout change, retry used the archived tree with a fresh Git SHA. It ran one assignment for three rows and returned 11, 15 and 19. The first function made no new calls. A conflicting edit prevented capture. An independent two-stage recovery probe exercised worker caps of one and two, with observed peaks of one and two processes and 22 calls in each case.

This covers a failure at a whole assignment, including `--only-errors` and constant true filters. It leaves prefix replay, general filters, sampled inputs, crash recovery of partial emissions and hosted parity open. See [local limitations](cli.md#planning-and-runs).

### Finite Python invocations

The [CLI cases](../py/tests/cli_shapes.py) run with the launcher and installed Python worker through the SDK suite. A first comparison on `40c58d68` passed two of 30 cold and cached scenarios. On `4621caa5` all 30 passed, including ready order on closed inputs. On `4f361cda` 41 passed, including a three-domain composite cogroup, ordered windows with a sampled side input, empty ranks, independent tuple lengths, nested cells, expansion-key reorder and four late duplicate sizes. Successful repeated runs reported zero leases. This does not measure storage requests.

An independent check on `4f361cda` showed that a plain SQL projection changed the visible row IDs after expansion and a row map. Only the filtered variants preserved them. The [compiler](../crates/tl-lang/src/query.rs) now distinguishes an aligned projection from a filter and an arbitrary query. On `6473be06` all four variants with and without a rename and filter preserved IDs under upsert, key move and deletion. [Additional cases](../py/tests/sdk_sides.py) compare child identities across changes to the first parent and check closed broadcast and latest delivery. These scenarios do not prove streaming between assignments, prefix recovery or Python parity.

For [linked retry](#local-linked-retry), six isolated negative controls broke filter exclusion, input conflict, archive validation, error selection, accepted-stage reuse or full-hit reuse. On two independent targets the full-hit control changed zero leases to two and zero observed calls to six. Restoring the guard returned both counts to zero.

### Local streaming and state

The local integration build `6da37cee` passed 521 focused Rust cases and 98 SDK tests with the installed worker. With the same binary and the added open SQL cases, `e6eab363` passed 108 SDK tests. The [rendezvous cases](../py/tests/sdk_fanin.py) hold both producers until the client observes two active leases. The list consumer then returns 25. On open inputs a consumer observes 11 or its doubled value before the source can emit 12. A full two-row window returns 23 before release of 13. The checks include mutable yields, early exit, a late failure with no branch, and input sizes 0, 1, 1,023, 1,024 and 1,025. On the earlier `8f79a111` build an independent filesystem trace counted one installed pack for a three-stage chain with temporary intermediates and three with both intermediates retained. Remote request counts remain unverified.

The [actor](../py/tests/scenarios/actors.py) and [feedback](../py/tests/scenarios/loops.py) cases exercise equal constructors, whole-input replay, a changed stop rule, tuple exports, failed iteration retry and checkpoint retention. [Ordered predicates](../py/tests/scenarios/refresh.py) include gaps after deletion. [SQL changes](../py/tests/scenarios/sql_delta.py) distinguish selected projections from filters that change membership. [Open SQL](../py/tests/scenarios/live_sql.py) checks delivery before EOF, late failure and preservation of IDs and positions across projection and filtering. Run the SDK suite with the [local worker setup](cli.md#walkthrough) and the built launcher. The checks do not establish remote streaming, crash recovery of open cursors or performance parity.

### Live fan-in and Rust invocations

With the two earlier producers blocked before their first yield, a global Python consumer read 303 from the third producer. The [three-source cases](../py/tests/scenarios/streams.py) check all four leases, reversed pulls and failed publication after an early return. The first [two-source case](../py/tests/sdk_fanin.py) failed on `6da37cee` and stopped the run. On `6cd102f5` all three combinations passed. On `3309fcb0` 22 focused SDK cases passed, including repeated arguments of one source, spill, early exit and five mixed list and iterator cases that failed before those changes. Four isolated guard removals on the shared reader broke terminal consistency, release or spill accounting. Restoring them passed all four cases.

The [Rust CLI test](../crates/tl/tests/host/rust.py) on `0c222c36` exercised 15 targets. A cold run reported 20 leases and 57 completed rows. A repeat reported zero for both. The test checks a vector width violation and a panic after partial emission. It leaves tuple ports, the full cross-language matrix and performance unverified.

### Live maps and loop SQL

After live fan-in, `27f29029` passed 126 local SDK tests. On `ad67ece2` the suite passed 144 including the [row map rendezvous](../py/tests/scenarios/streams.py) and [loop SQL](../py/tests/scenarios/loop_sql.py). Two additional cases failed when an outer filter or map separated a captured input from its ancestor.

On `6bdfe526` the local suite passed all 150 SDK tests and 526 focused Rust tests. In the rendezvous test the final iterator observed 3 before releasing the producer's second value. The temporary chain left one payload file. The [retry case](../py/tests/sdk_retry.py) failed twice after sealing the consumer of a temporary parent. Both linked retries needed only the final lease.

An independent capture test used 5,123 rows, two predicates and both argument orders. A full-block deletion with seven sparse deletions, four edits, removal of every match and three restorations left 635, 422, 425, 0 and 3 rows including the initial result. Ordered values matched a Python calculation. Ten repeats used zero leases.

With the same launcher and standalone Rust SDK `60613a29`, a second [15-target graph](../crates/tl/tests/host/rust.py) exercised aligned and independent tuples, list cells, keyed outputs and empty legs. It reported 11 leases and 63 completed rows, then zero for both. Hosted acceptance and Python performance parity remain open.

Three isolated changes tested the guards. Accepting a short [map receipt](../crates/tl-coord/src/project/schedule/forms.rs) and writing temporary payloads both broke the intended assertions. Discarding the row counts of preceding storage blocks initially went undetected with 1,029 rows in a single block. At 4,107 rows it broke both argument orders. Restoring each guard passed its targeted tests.

The [literal domain case](../py/tests/scenarios/streams.py) first failed with no live subscriber. With `51204282` 18 focused SDK tests passed, including identity and position checks after a temporary map. With `003ac1ef` 21 focused SDK tests passed. The [live Rust test](../crates/tl/tests/host/rust.py) required the final consumer to see the first value while the second was withheld. With the combined Rust SDK `a999bc23` it reported five leases and five completed rows, then zero on a hit. Refreshing only the source used two leases and completed two rows. An earlier SDK build without the tuple support failed to link this launcher’s wrapper.

### Shared state and live receipts

The local CLI with [shared Python actors](../py/tests/scenarios/shared_actors.py) passed 170 SDK tests at `a5af5499`. An independent three-call calculation over 2,051 rows covered prefix edits and deletions. Earlier runs exposed a Unix socket length failure and a stranded run after a damaged journal advanced the eviction epoch. The [long-path test](../py/tests/sdk_project.py) uses a deep Unicode path and checks the same socket inode across requests. At `08254707` 531 focused Rust tests passed. Disabling the recovery path, admitting a stale full hit or allowing revoked work each broke the [publication test](../crates/tl-store/tests/publication/loss.rs).

The [fan-out tests](../py/tests/scenarios/fanout.py) hold one reader, release another and observe a late failure. Disabling the readiness check prevented a lagging consumer from draining a queued page. An independent mixed test observed two Rust readers and a Python reader before the Rust producer released its second value. A further SQL-to-iterator branch still stalled in this test series.

With binary `60ea0a97` the [SQL feedback test](../py/tests/scenarios/loop_sql.py) killed the isolated owner in iteration three. Retry observed 16, 32 and 64 after the interrupted sequence 4, 8 and 16. The sealed result was `[2, 64]`. The initial test expected the input to the final iteration, before the feedback update. A separate eight-iteration calculation killed the host twice and compared the recovered values, row IDs and positions to a clean run.

An observer at the [seal boundary](../crates/tl-store/src/history/seal.rs) found that live maps presented provisional units, dependencies and execution IDs even when the final proofs agreed. At `bdeed464` with that observer, eight cases paired live and stored inputs of 0, 1, 5 and 4,117 rows. Three more used one, two or four workers on retry. The accepted receipts, coverage, artifacts, committed proofs and ordered SQL identities agreed. The [lease test](../crates/tl-coord/src/project/schedule/forms.rs) rejects premature substitution of each identity. These cases cover local maps.

### Local policies and mixed loops

The [mixed loop test](../crates/tl/tests/host/rust_loop.py) passed locally with binary `e7f6628c`. With two Rust modules an interrupted iteration retried on the pinned sources and produced 14 and 30. A separate Python, SQL and Rust case used two symbols in one module. Editing the Rust source changed the result from 217 to 813. Unchanged reruns used zero leases. The [sibling tests](../py/tests/scenarios/descendants.py) extend earlier direct fan-out work through a SQL filter and an asymmetric branch. An independent set of 20 local checks exercised early delivery, late failure, cancellation and single-slot retry. A previous Rust tuple run on `8b98aac2` had a connection reset. Eight fresh projects and 80 refreshes passed on repeat. Its cause is still open.

With [owner prices](runtime.md#cache-and-cost) and two 2 MiB rows, a subscriber failed before publication. With a six-hour break-even point, retention gains of −$1 and +$1 led to 0 and 4,194,553 new object bytes respectively before failure. The test stopped the owner and reversed the prices. Retry used two leases for the dropped case and one for the retained case. Both produced 111109. Without an owner grant the [example](../crates/tl/examples/retention.rs) retains the payload. This measures local object files.

The [reuse tests](../crates/tl-exec/tests/driver/reuse.rs) cover signed zero, nulls and page boundaries. An independent observer saw 13 calls for 4,107 positions with forced probing and filling. Disabled and automatic modes each made 4,107 calls. A sparse edit initially invoked four rows instead of two. Enabling reuse on assigned [page masks](../crates/tl-plan/tests/pricing.rs) passed all 15 independent cases.

An optimized local run at `75065c1c` alternated disabled and forced reuse in 21 pairs per case. Each trial used a fresh Git project. Times cover a pinned `Project::run` through publication after separate planning. Inputs were `7*i % n` for 4,107 consecutive positions, with `n` equal to 13 or 4,107. The cheap function returned `x*x - 17`. The expensive one iterated `(65537*x + 1) % 1000000007` 1,200 times. A downstream check verified every result. The paired bootstrap used 10,000 resamples with seed 48273 and no exclusions.

| Repeated input | Disabled p50 / p95 in ms | Forced p50 / p95 in ms | Forced over disabled, 95% interval at p50 / p95 |
|---|---|---|---|
| Cheap | 343.252 / 353.266 | 194.425 / 198.952 | 0.557–0.581 / 0.544–0.573 |
| Expensive | 577.596 / 603.633 | 196.068 / 205.833 | 0.334–0.347 / 0.333–0.347 |

With unique inputs all four execution intervals crossed 1. Separate planning for unique expensive inputs was slower at p95, 11.555 to 12.316 ms. Each of the 168 cold runs used three leases, four GETs, five PUTs, 66,976 bytes read and 67,192 bytes written. Full hits added zero leases and zero object requests. Reuse can avoid a worker launch as well as calls. These local comparisons between explicit policy settings do not measure Python parity or remote transfers.

The combined source at `159c4fff` passed 543 focused Rust tests and 182 SDK tests with binary `e7f6628c`. Removing sparse masks from reuse eligibility failed the pricing test with an absent value policy. At `08b06a80` the integrated Rust suite passed cold, full-hit, live-delivery, port and loop cases. The earlier intermittent reset remains unexplained.

### Projected changes and predicate refresh

At `58d6a0ad` 39 selected SDK tests passed. At `c4d6f532` six independent local cases passed through the built CLI. Three [aligned SQL](../py/tests/scenarios/sql_delta.py) edits originally recomputed 4, 7 and 6 rows. Restricting work to the projected changes produced 3, 5 and 5, with the same SQL results and IDs. A TCP observer over 4,103 inputs with two deletions recorded 8, 10, 6, 6, 0 and 0 calls across edits. A separate clean run checked the outputs. The earlier field-mask candidate at `cabf2e7e` passed five mutation checks. Filters that change membership and general SQL joins remain open.

The [SDK selection test](../py/tests/scenarios/refresh.py) first failed at the one-block limit. With 4,111 input positions and three gaps, one lease now covers selected rows in multiple blocks. A separate run used 69,651 positions across 35 blocks. It refreshed 139 rows, then 35 with mixed ordered actions, then zero with selective undo. The observer checked every value and ID after each step. An independent run with seven gaps in 4,103 positions checked branch stability on a last-block failure, owner restart, replay, selective undo and full hits. All 4,096 surviving positions retained their IDs.

The [action tests](../crates/tl-store/src/data/assignment/refresh.rs) vary the SQL frame cut and include an empty block. Six separate mutations accepted surplus actions inside a frame, accepted an extra frame, ignored an unknown action, lost an undo, padded a missing action or swallowed a late failure. Each failed its targeted assertion. Both restored tests passed.

### Actor replies and filtered SQL

The local SDK suite passed 200 cases using source `bed2c325` with CLI `ef58424c`. [Actor tests](../py/tests/scenarios/actor_rpc.py) exercise ordered futures, timeouts, state after exceptions, separate handles, argument types, blocked startup and recovery. The [store tests](../crates/tl-store/src/actor/tests.rs) reopened 67 calls in three segments with zero object requests. Disabling checks for writer exclusivity, scope, request identity, sequence, state, batch length, reply tag and the read and write branch fences caused nine separate failures. A held call originally reported success after branch movement. The same test with the write fence rejected that result.

An independent test killed the isolated owner or the worker after six undelivered calls sealed together. Both recovered the exact replies, including an exception, and state 38113 without repeating a method. Before segment reuse the local file trace showed seven reads totaling 36,702,995 bytes. On `b4803a86` it showed one read of 5,243,285 bytes in each trial. Both versions wrote two objects totaling 9,437,657 bytes. Three separate 64-call bursts on that build created no objects and added 64 SQLite commits and 1,907,560 WAL bytes each. A fourth, traced run recorded zero object calls, 63 commits and 1,825,160 WAL bytes. These local measurements do not establish hosted budgets, end-to-end parity or general recovery of external effects.

A predicate edit originally emitted 3,090 rows instead of one. On `de5e7ab5`, [selected filters](../py/tests/scenarios/sql_delta.py) handled deletion gaps, an empty result, changes across survivor block boundaries and re-entry with the original identity. Seventeen fresh local recomputations matched the source, filter and downstream table roots and SQL values, including three host restarts after forced termination. Six guard removals admitted an invalid ordinal or count, broke tree trimming, expanded work, left a stale value or changed a re-entering row's identity. Each failed its targeted check. Joins, aggregate deltas and the general selectivity policy remain open.
