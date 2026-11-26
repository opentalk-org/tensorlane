# Rewrite plan: shared brief for every planning agent

Goal: plan a rewrite of Fieldgraph so complete that the code is then written in one pass,
compiled and tested once. Everything here is Markdown. Nothing is run.

## Hard rules

- **Do not run code.** No cargo, no pytest, no python scripts, no benchmarks, no builds, no git
  commands that change anything. Read files only (Read, Grep, Glob, read-only shell such as
  `cat`, `grep`, `ls`, `git log`/`git show`). Write only your own output file under
  `~/projects/fieldgraph/plan/`. Do not edit any other file. Do not commit.
- **Every claim has a source**: `path:line` in the code, or a note file and its section. If
  you could not verify something, write "unverified:" and what would settle it. Never guess a
  number; derive it step by step from the notation below.
- **Plain English.** Short sentences. No invented jargon or catchy names; use the names the
  code and docs use. No filler.
- **API and features are fixed.** Every feature of `python/fieldgraph/__init__.pyi`,
  `docs/features/*.md` and the `fg` CLI stays. Internals may be replaced wholesale.

## Read first (all of them, in full)

- `~/projects/fieldgraph/redesign-requests.md`: request accounting, caps (§6c), named steps
  (§6d), throughput (§6e), the shared `Pipe` (§6f). Use its notation.
- `~/projects/fieldgraph/redesign-step4.md`, `redesign.md`, `redesign-baseline.md`.
- `~/projects/fieldgraph/invariants.md`, `user-stories.md`, `docs/design.md`,
  `docs/features/*.md`, `python/fieldgraph/__init__.pyi`.
- Owner notes: every file in `~/.claude/projects/-home-coder-projects-fieldgraph/memory/`
  and in `~/fieldgraph-handoff/` (read only), including `correctness-backlog.md`.
- Every other `*.md` in `~/projects/fieldgraph` (top level and `docs/`). Read a lot; the
  owner's decisions are spread across them.

## Notation (from redesign-requests.md §6c–6d)

- Links: client↔coordinator, coordinator↔node, node↔node, node↔store, coordinator↔store,
  node↔worker (shm, not network). Latency topologies to cover: 0.2 / 20 / 150 ms everywhere,
  and 150/170/20 (node↔coordinator / node↔store / coordinator↔store).
- A step is a network transfer the job's end waits for: ½ = one-way message, 1 = request with
  reply; transfers in parallel are one step. Name each step and its link.
- Count separately: total requests, total request time (sum of round trips), sequential steps
  on the path, path time.
- Target design: publish (nodes PUT files, send names and parts under 256 KB inline), the
  coordinator commits per table (data ∥ txn, then manifest), one commit per table in flight,
  rows hand off in memory / shm / node-to-node streams, one shared `Pipe` with a window
  ≥ 2 × rate × latency on every link.

## Format of a case

```
### <ID>. <short title>
- User does: <exact API calls / CLI>
- Expected: <results, versions, statuses, errors, exactly>
- Data moves: <each hop: in process / shm / node→node / node→store / coordinator>
- Requests, step by step: <numbered, each named with its link, ½ or 1>
- Counts: total requests N, request time X s, sequential steps S, path time Y s (at the
  topologies that matter for this case)
- Invariants / owner rules it touches: <invariants.md numbers, memory notes>
- Today's code: <path:line of the current handling, and what is wrong with it, if anything>
- Target module: <which part of the rewrite handles it>
- Covered by test: <existing tests/... test name, or "none: new test needed: <name>">
```

Keep cases distinct: no two cases that test the same thing with different numbers.

## Old data (owner, 2026-11-25)

The owner reimports all old data into the rewrite. No store, catalog or table written by
today's code needs to be read, migrated or refused: no compatibility code, no format checks
for old stores.

## Gate tolerance (owner, 2026-11-25)

A target may miss its gate by at most 20%: allowed = gate × 1.2, rounded up to the next whole
request latency (one round trip of the link that case is measured at). Example at 150 ms: a
2.7 RTT gate allows 3.24 → 4 RTT (600 ms); a 200 ms gate (1.33 RTT) allows 1.6 → 2 RTT (300 ms);
a 100 ms per-hop gate (0.67 RTT) allows 0.8 → 1 RTT (150 ms). Above that it is a miss and
needs a fix.

## Which file wins (2026-11-25)

When files disagree, the order is: owner decisions in this README > `plan/interfaces.md` >
`redesign-requests.md` > `plan/risks-*.md` > `plan/coverage.md` > `plan/latency-*.md` and
`plan/usecases-*.md` > `redesign-step4.md` > `redesign.md`. Older files keep their case
analysis; their verdicts and mechanisms are superseded where a higher file changed them.

## Review rules (owner process, 2026-11-25)

Owner's process: "iterate as long as 2 subagents approve … after approving write all code in one
go … test all at end and fix bugs … if after implementing target not meeted by more than 100%
then go back to full redesign loop". So timings that only a run can show (CPU per step, store
time per request, provider idle-connection behaviour, prefix scaling) are judged after the
rewrite against that rule. Reviewers check counted steps, requests and logic; "unmeasured" is
not a blocking issue.

A **blocking issue** is exactly one of, with evidence:
1. data loss or corruption, or a broken invariant (invariants.md);
2. a gate miss beyond the tolerance above, with the recomputed numbers;
3. a dropped or changed public feature (python/fieldgraph/__init__.pyi, docs/features/*.md, fg CLI);
4. a place where a coder would have to invent a design decision: a missing type, message,
   field or rule, or two rules that contradict.
Everything else is non-blocking.

Reviewers skip `plan/history.md` (changelogs and rationale of earlier rounds).

## Rare operations (owner, 2026-11-25)

"cancel dont must be ultra fast... like i dont do it often". Cancel (LJ040 and other cancel
cases) has no latency gate: it must be correct and bounded (no hang, no lost or extra rows),
not fast. Gates apply to the frequent paths: running jobs, reruns, edits, first row, reads,
throughput.

## Writing phase: cargo check allowed (owner, 2026-11-25)

During the one-pass write, `cargo check -p <crate>` may run once a crate is fully written,
before the crates that depend on it are started (order: core, protocol, graph, store,
coordinator, node, ui, apps). Only to catch wrong shared types early; no tests, no runs, no
benchmarks until everything is written. `timeout 120` per command. No `cargo build`, no `cargo test`, no maturin or `uv sync`: check only type-checks, it does not compile or link.

## The plan files (2026-11-25, supersedes "Which file wins" above)

The plan is `plan/spec.md` plus `plan/signatures-base.md`, `plan/signatures-store.md` and
`plan/signatures-runtime.md`. Order when they disagree: owner decisions in this README >
spec.md > signatures-*.md > every other file (interfaces.md, redesign-requests.md, open-fixes.md,
dedup.md, coverage.md, usecases-*, latency-*, risks-*, which are sources and evidence only).

## Speed first (owner, 2026-11-25)

"focus on running ... focus on speed now ... you can make it grow". Priority: get the rewrite in
next/ running and meeting the speed gates. Line count may grow; size work comes after speed.
Testing phase: builds and runs are allowed (each command ≤ 2 min, `timeout 120`, one per call).
