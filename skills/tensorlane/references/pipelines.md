---
name: tensorlane-pipelines
description: Write, review, run and reproduce Tensorlane .tlane pipelines and typed Python or Rust operations. Use for pipeline reuse, grouping, streaming, cache invalidation and tl job or version management.
---

# Tensorlane pipelines

Start at the requested output. Identify what one row represents, what identifies it, what one call sees and what a one-cell edit should rerun. Trace existing targets, tables and operations before adding any. Select the narrowest target that answers the request.

## Reuse code and data

- Same data twice? Import the existing table, e.g. `import "features.tlane" as features`. Same computation on different data? Import the typed leaf. Extract a `fn` for a repeated subgraph. Configure a reusable model with `op`. Reserve `actor` for ordered stateful calls (including across `loop` iterations) or long-lived stateful RPC services passed to ops; actor calls bypass reuse by default unless declared `deterministic actor`.
- Declare editable data once with `external`. Its immutable root ID in `tl.lock` defines identity (renaming or moving the declaration preserves its ID). Apply SDK edits there when supported. For files use typed `parquet` or `jsonl`. Define records in `.tlane` and generate bindings.
- Keep imports explicit and Git-visible. For another project, declare `[deps]` in `tl.toml`, lock the revision and use `import "@dep/pipeline.tlane" as prep`. Set `store = true` on the dependency when its published data is required. Record the resolved origin commit.
- Keep orchestration and hyperparameters in `.tlane`. Name stages when they change row meaning or merit independent reuse, inspection or caching. Leave small helpers inside the leaf. Avoid duplicate graphs per model, private caches, manual sharding, file handoffs and nested `tl` calls in workers.

## Choose by the desired result

| Need | Use |
| --- | --- |
| Keep or remove columns | `raw pick { id, text }` lists columns in output order. `raw omit { debug }` keeps the remaining order. |
| Filter, join row pairs, aggregate, rank or sort | Focused read-only SQL with explicit projections, e.g. `` sql`SELECT id FROM ${t} WHERE active` ``. SQL equality is `=`. |
| Concatenate compatible rows in order, preserving duplicates | `[...a, ...b]` |
| Custom per-row calculation | `f(t.x, t.y)` for aligned cells. Join independent rows in SQL first. |
| Custom per-key calculation within one table | `f(t.x group by t.user)` |
| Independent collections for each key | `f(a.x, b.y cogroup by a.user == b.uid)` |
| One call across complete inputs, even empty | `f(t group all)` or `f(a, b cogroup all)` |
| Inference, decoding, training or custom expansion | Typed Python or Rust leaves. Use a seeded, bounded `loop` for feedback. |

Use `[...train, ...test] pick { id, text }` to require both columns from each writer. Use `[...train omit { aug }, ...test pick { id, text }]` for different source columns. A spread matches by name and preserves writer and row order. A shared `pick` sets output column order. Avoid duplicate names, empty lists and removing the last field.

Use `[...train, ...test] pick { id, text, aug? }` if only some writers have `aug`. At least one writer must supply it and the supplied types must be compatible. Read the result as `result.aug` if you named the binding `result`. The field stays nullable even when every writer supplies it. Missing cells become `none`. Use `?` only in a shared spread `pick`. On individual writers, bound tables and in `omit`, all names must exist.

Two orders and three payments for one user produce six matching SQL pairs. Cogroup calls Python once with two collections of lengths two and three. A missing side is empty. Never implicitly zip independent inputs.

Use `group` for one set of aligned rows and `cogroup` for two or more independent sets. Put the scope clause after the last ordinary argument, before comma-separated `@` options. For composite cogroups join `==` chains with `and`. Each chain covers every driving domain once with matching non-null types. Key columns appear on outputs under their leftmost names. Pass them explicitly if Python needs them.

Constants and `broadcast(t)` add dependencies without driving calls. Broadcast only small finite lookups. Pipeline SQL excludes `UNION` (use spread), `UNNEST` and `LATERAL` (use expansion), and recursive CTEs (use `loop`).

## Make cache boundaries visible

```tlane
from "ops/asr.py" import error_rate, transcribe

external clips: {
  key id: int,
  audio: blob,
  reference: str
}
let scored = clips pick { id, reference } extend {
  hypothesis = transcribe(clips.audio, revision = "asr-v3", @batch<=16)
  wer = error_rate(scored.hypothesis, clips.reference)
}
```

The projection keeps audio out of the result. The leaf still reads `clips.audio` from the original table. Chain `pick`, `omit` and `extend` left to right. A projection needs no worker and reordering visible columns preserves the inputs of individually named consumers.

Assume `asr-v3` resolves to immutable weights. Correcting a reference should rerun only that row’s scoring. Project only consumed columns. Pass blobs through until their bytes are needed. Separate expensive stable work from frequently edited logic. Changes to reachable code, dependencies or model parameters can invalidate every call of that operation.

- `extend` adds one value per row per column. Bind expansions and reductions separately. Per logical call, `T` returns one row and `list[T]` or `Iterator[T]` returns zero or more. Keep vectors in record fields. Use `@key="segment_id"` for stable emissions unique per call and port. Bind tuples positionally and unions by record type.
- `@batch<=16` vectorizes independent rows. Here `transcribe` accepts `list[Path]` and returns `list[str]` in input order, one per miss, even at width one. `@batch=16` defines logical windows. Changing their size changes cache identity. `tune` can override either size. Use `replicas` for capacity and `concurrency` for overlapping calls. `@ranks` makes independent partitions without synchronization.
- Grouped drivers take `list[T]` or `Iterator[T]`. Lists wait for closure. Iterators can stream finite snapshots, including stored outputs. Connect a yielding producer to an iterator consumer for early results. A prefix cannot prove completion.
- Use the 4-tier persistence ladder (`temp < auto < store < disk`) via inline prefixes on `let` and `extend` columns (`temp let`, `store let`, `disk let`) or `tune { persist = "temp" | "auto" | "store" | "disk" }`. `temp` streams without durable writes or disk cache (outside SQL/`latest`/`external`); `auto` (default) uses `gc_pricing` for cost-based retention and admits worker NVMe cache on 2nd read; `store` always persists durably; `disk` persists durably and pins in worker NVMe cache from the 1st read.

Test reuse on a small fixture. Rerun unchanged, then edit one cell and check which calls ran. Moving a row between keys affects both groups. A global trainer may rerun in full. Compare the edited result with a clean computation.

## Make replay testable

Pin model and data versions. Capture mutable API responses as immutable inputs. Use idempotency keys for retryable writes. Use `secret("NAME")` for credentials. Secret values are excluded from cache identity. Pass output-affecting revisions explicitly.

Derive randomness from seed and stable sample identity. Fix sort ties. Prefer input order. Use `@order="ready"` only if completion order is acceptable. `latest(t)` samples a committed row per call. Record actual order and sampled versions for replay. Training also needs weights, optimizer, RNG and consumed-input state.

Use [CLI and recovery](cli.md) for all changes, runs and replays. Run `tl fmt --check` and `tl check --locked` after edits. Report what actually ran and what remains unverified.
