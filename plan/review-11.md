VERDICT: REJECT

# Review 11 of the rewrite plan (spec.md + signatures-base/store/runtime), 2026-11-25

Reviewer 11. Read-only; nothing was run. I judged each issue against the README's definition
of a blocking issue. Three issues are blocking. B1 and B2 are kind 4 (a coder would have to invent a design
decision), both in the store write path that every commit, base file, op file and blob pack
goes through. B3 is a gate miss (kind 2).

---

## Blocking issues

### B1. `StorePut` / `PutPart` cannot be built as specified (kind 4; also criterion 5, a library risk left open)

**What.** The one PUT link, `Pipe<StorePut>`, is missing fields and has no workable multipart
design. Every node file, pack, tag, sidecar and contract write goes through it (store
"Conventions", spec 3.7, 3.8).

**Where.** spec §3 links table, `StorePut` row (spec.md:307). signatures-store §2
`Store::put` (:129-131). §25 `PutPart`, `PartId`, `StorePut`, `put_object` (:1693-1709).

**Evidence.**

1. **No mode field.** `Store::put(path, bytes, mode: PutMode)` says "a create is one
   whole-object `PutPart` carrying the mode" (store:129-131). But
   `PutPart { path, part: u32, bytes }` (store:1696, spec:307) has no mode. Several rules
   depend on `PutMode::Create`:
   - output tags (spec 5.44 "`PutMode::Create` … A conflict means the tag already holds this
     job's version");
   - `tag_put` (store:510 "an `AlreadyExists` is success");
   - `claim_commits` and `write_contract` ("if absent").

   As written, a coder cannot send a create through the pipe.
2. **Part 0 is ambiguous.** `put_object` sends "a single `PutPart{part: 0}` when ≤ 16 MiB,
   else numbered parts then the complete (part = u32::MAX)" (store:1707-1709). Nothing says:
   - whether numbered parts start at 0 or 1, so `StorePut::send` cannot tell a whole-object
     PUT from the first part of a multipart;
   - when `CreateMultipart` happens, or whether a part waits for it;
   - which upload a part belongs to (there is no upload id; the key is only `Path`, so two
     uploads to one path collide);
   - how `Abort` is sent (`put_file` needs `AbortMultipart`, spec 5.59);
   - how the `PartId`s reach `Complete`.
3. **A retried part breaks the upload.** `StorePut.uploads` is
   `Mutex<HashMap<Path, Box<dyn MultipartUpload>>>` and `Resp = PartId` (store:1699-1703).
   In object_store 0.14.2:
   - `MultipartUpload::put_part(&mut self, data) -> UploadPart` takes no part index and
     returns no `PartId` (`object_store-0.14.2/src/upload.rs:69`).
   - The S3 impl numbers parts by call order (`self.part_idx += 1`, `src/aws/mod.rs:509-512`).
     Its own part retry runs only when a `PutMultipartOptions::with_retry_policy` is given
     (`src/retry.rs:109-127`, `:144-150`), and the plan sets none.
   - `complete` fails with "Missing part" when the number of `put_part` calls differs from
     the parts that succeeded (`src/client/parts.rs:37-47`).

   The Pipe resends a failed request "with the same key" (spec 3.5, 3.8 `STORE`), and object
   clients have `max_retries: 0` (spec 3.7). So one transient 503 on any part of a file over
   16 MiB uses up a part index, and `complete` then fails every time. That covers the 2 GB
   blobs of LJ021, large op files, multipart packs and `put_file` uploads. The job then fails
   instead of retrying. An index-addressed API exists: `MultipartStore::put_part(path, id,
   part_idx, data) -> PartId` (`src/multipart.rs:84-100`). S3, GCS, Azure and InMemory
   implement it (`aws/mod.rs:565`, `gcp/mod.rs:246`, `azure/mod.rs:330`, `memory.rs:422`).
   LocalFileSystem does not, and `Store.object_store` is a type-erased `Arc<dyn ObjectStore>`
   that cannot reach it. No plan file mentions `MultipartStore` or how part retries work
   (grep over plan/*.md).

**Fix.**
- Replace `PutPart` with an operation enum:
  - `Whole { path, bytes, mode: PutMode }`;
  - `Start { path }` → upload id;
  - `Part { path, upload, idx, bytes }` → `PartId`;
  - `Complete { path, upload, parts: Vec<PartId> }`;
  - `Abort { path, upload }`.
- Build `StorePut` over `Arc<dyn MultipartStore>`, kept beside the `dyn ObjectStore` in
  `Store::open` for S3, GCS and Azure, so a resend of `Part` reuses its index.
- State the local-filesystem path: whole-file write, or temp file plus rename, as `put_file`
  already does on a local store.
- Say that `put_object` awaits every `Part` before `Complete`.

### B2. No rule for a commit that fails with anything other than `CommitConflict` (kind 4)

**What.** Spec 6.13 and 5.35 handle only `CommitConflict` ("re-reads the head once … then the
cycle is built again"). Nothing in spec or signatures says what `run_cycle` does when
`Committer::commit` returns any other error. The plan leaves these choices open:
- whether the taken parts go back to their queues, keeping seq order, or are acked with an
  error;
- whether the jobs whose parts the cycle took fail;
- whether `in_flight` is cleared and the cycle retried, and with what backoff and deadline;
- what happens to inline PUTs already started, the sidecar and output tags already PUT.

**Where.** spec 6.13, 6.14, 5.35. signatures-store §18 `Committer::commit`, "Errors: `Storage`
(a failed armed write, the PUT); a second conflict → `Storage(..)`" (:1243). signatures-runtime
`run_cycle` (:842-843), which has no error branch. A grep of signatures-runtime :600-860 for
fail/error finds only lease-level `Publish.error` handling.

**Evidence that this path is common, not rare.**
- The manifest PUT does not go through `Pipe<StorePut>`. Lance writes it through its own
  `ObjectStore`, which is `BlockWrap`→`Cached`, and `Cached` passes PUTs through to the raw
  client ("PUTs pass through", store:1754).
- That raw client has `RetryConfig{max_retries: 0}`, and Lance params set
  `client_max_retries=0`, `lance_aimd_max_retries=0` (spec 3.7).
- So the manifest PUT, the one request every commit makes, has no retry layer at all. One 503
  or connection reset fails the cycle.
- The same holds for armed writes that fail (store:267 "the armed write's error").
- Spec 5.44 already assumes a retry ("deletes the tag and PUTs it again for the version that
  did commit"), but no rule says one happens.

Lance's lost-success case is not the problem. It is handled: `verify_commit_outcome` returns
Ok for a commit that landed (risks-lance R19 "settled", `L/io/commit.rs:1807-1825`,
`:1865-1891`). The gap is every other failure. The README's invariants make the answer
mandatory: "resilient to failures/crashes" (invariants.md:8). Two coders could build two incompatible behaviours: re-queue and retry forever, or fail
every job in the cycle.

**Fix.** Add one rule (6.13a) and the matching `run_cycle` text:
- A transient error (`is_transient`, or a failed armed write) keeps the cycle's batch and
  retries `Committer::commit` under `Retry::STORE` (600 s deadline). Lance's own
  verify-outcome covers a PUT that landed. `in_flight` stays set, so order is kept.
- Past the deadline, or on a non-transient error, every taken part is acked None with the
  error, and every job with a part in the cycle fails naming the table and the store error.
- Tags already PUT for the failed version are deleted.

Alternatively, route Lance's manifest PUT through `Pipe<StorePut>` in `Cached::put_opts` and
say so.

### B3. LJ052 (editable delete) misses its allowance at C after idle: 1,200 > 1,050 (kind 2; also kind 4, two texts disagree)

**What.** The spec gate table counts LJ052 at C after idle as ½ 75 + deletion PUT 150 +
manifest (1 + 4) 750 + ½ 75 = 1,050, with "0 ⚑ at the allowance" (spec.md:161). The allowance
is 800 × 1.2 = 960, rounded up to 7 RTT = 1,050. But the store text the code would follow adds
one more step.

**Where.** spec.md:161 (LJ052 row and note). signatures-store §11 `resolve_deletes`: `Ids`
resolve "through the id tail and `existing_rows`", with requests "0 warm; else +1 CS step: 1
ranged GET per fragment not in the block cache" (store:815). `existing_rows` is `probe_index`
plus a take of `_pos`/`_job`/`_parent` (store:838-841).

**Evidence (recomputed).** For one random row of a large table after idle, that fragment's
column page is not cached, so the take is one CS ranged GET: 75 + 150 (GET) + 150 (deletion
PUT) + 750 + 75 = 1,200 ms > 1,050 allowed. Spec counts no such GET; store says it happens.

**Fix.** State in store §11 that an `Ids` delete takes fragment and offset from the row
addresses `probe_index`/`probe_ids` return (fragment = addr >> 32, offset = the low 32 bits;
store:975-978), from pinned id pages with 0 requests and no take. Then 1,050 holds.

---

## Non-blocking issues

1. **Upload and actor-call streams: where the envelope travels is not stated.** Spec 3.17
   lists uploads and actor calls as ordered streams, and 3.18 says every message on one has
   `env: {pipe, key, from}`. Both go as `Message::Request`, which has no `env`
   (signatures-base:470), and `Message::env()` does not list `Request` (base:489-492). Yet
   `Upload::send` says "Request \"upload\" with env" (base:1299), and `on_upload` takes an
   `Env` (runtime:999). `ActorCallLink`'s `Req` tuple has no key either (runtime:5695-5697),
   though `PipeSend::send(key, req)` receives one. `UploadChunk.{upload, offset}` could serve
   for dedup, so I do not count this as blocking. Fix: add `#[serde(default)] env:
   Option<Env>` to `Request`, or put `{pipe, key, from}` in those methods' args, and say which.
2. **LJ058's plan leaves out the store read.**
   - Spec plan: 230 warm / 675 after idle. The case reads pages through the Pipe
     (latency-jobs LJ058), and spec 11.2 S counts "column GETs 1".
   - Recomputed warm: ½ 75 + 1 NS 150 + 100 MB / 1.25 GB/s 80 + ½ 75 = 380 ≤ 750.
   - After idle, with the store link and the client link ramping together (3.11:
     ⌈log2(16 × 100 MB / 187.5 MB + 1)⌉ = 4 RTT): ≈ 75 + 600 + 75 = 750 = allowed.
   - It passes, but at the allowance, not with the 0.5 RTT margin shown.
   - The client "opens its k_open data connections at the session's first query" (3.12). If
     the case is a session's first query, those TCP and TLS handshakes are on the path too.
     State that LJ058 is not a first query, or count the handshakes.
3. **Lance's own writes have no retry layer.** Index segments, `index_ids`, `index_column`,
   `upkeep` and Lance's `ObjectWriter` run on the raw client with 0 retries (spec 3.7) and do
   not go through a Pipe. A transient error fails that maintenance batch. Say whether it is
   queued again (it is off the path, but under 5.28 the id tail must stay ≤ 2 cycles).
4. **`PipeSend::Req: Clone` differs.** Spec 3 has `type Req: Clone + …`; signatures-base 2.6
   has `type Req: Send + Sync` with `unacked … where S::Req: Clone`. Spec wins; align the
   signature.
5. **`PrevCall.yields` differs.** Spec §4 has `Option<YieldPoint>`; signatures-base 3.9 has
   `Vec<RewindPoint>` and says why. Spec wins under the README order, but spec's form cannot
   compute `Rewind`, which needs the cursor positions. Change spec to the signatures' form.
6. **`PipeRecv::accept` and `from` differ.** Spec 3 says `accept` applies `next = max(next,
   from)` itself; signatures-base adds a separate `from()` that callers must call first.
   Pick one.
7. **The gate-rounding link is worded two ways.**
   - README: "one round trip of the link that case is measured at". Spec §1: "the shortest
     link on the case's path (at D: 20 ms when a CS step is on the path)".
   - Spec is not applied consistently: "1,000 new rows, first" at D lists allowed 1,050
     (150 ms grid), while the stated 20 ms rule gives 853 × 1.2 = 1,023.6 → 1,040.
   - No verdict flips under either reading.
8. **Budgets.** Total 42,884 lines against 37,815 (+13%). transport/data.rs is +277%,
   config.rs +136%, seal.rs +87%. Spec §2's file table still shows config 36 / seal 45. These
   are reported, not hidden; tidy spec §2.
9. **Output-tag PUTs depend on B1.** `tag_put`'s success-on-`AlreadyExists` and spec 5.44
   "a conflict means the tag already holds this job's version" both need `PutMode::Create`
   in the pipe. B1's fix covers them; listed so the fix is checked against both callers.

## Checked and found consistent

- **Gate table** (allowances recomputed as gate × 1.2, rounded up; the figure after "against" is the plan's, re-added step by step only for LJ005, LJ016 and boot):
  - Boot first row / done at C: 750 / 1,650 against plans ≤ 300 / ≤ 750; at D: 900 / 980
    against ≤ 320 / ≤ 510.
  - Rerun at C: 600 against 300.
  - LJ005: 1,650 against 75 + 75 + 150 + 75 + 150 + 750 + 75 = 1,350.
  - LJ016 at D: 75 + 75 + 170 + 150 + 75 + 20 + 20 + 75 = 660 ≤ 1,220; at C: 6 RTT = 900 ≤
    1,800.
  - LJ012: 750 against 450 (600 with a cold page).
  - LJ055: 600 against 450. LJ059: 300 against 150.
  - LJ060: 600 against 450 (600 if tag DELETEs precede the LIST: still within).
  - LJ048: 600 against 450. LJ022: 2,700 against 2,280. LJ021: 9.75 s against 6.0 s.
  - Per-hop: 0.2 / 20 / 150 against 0.14 / 14 / 75.
  - No other gate misses its allowance; LJ052 is B3.
- **Lost-success commits** are handled by Lance (risks-lance R19, `ConditionalPutCommitHandler`
  maps AlreadyExists/Precondition to `CommitConflict`, `lance-table-13.0.0
  src/io/commit.rs:1660`, and `verify_commit_outcome` returns Ok). No duplicate commit.
- **Features.**
  - The CLI subcommands and flags match `apps/fg/src/lib.rs` (Server, Node, Worker, Project,
    Secret, Sql, Gc, Graph, Wait, Ui, Token, Share, Store, Update).
  - `fg wait` exit codes match `apps/fg/src/lib.rs:763-765`.
  - `p.gc(target) -> dict` and `p.drop(name)` are in `__init__.pyi:217`, `:230`.
  - The deleted `table_version`/`table_uri` are `_native` internals, not in `__init__.pyi`.
- **No old-store compatibility code** (spec §1 conventions, catalog `SCHEMA` without
  migrations, contract 4 with no refusal). The `serde(default)` on `Hello` fields serves only
  protocol-version errors, not old stores.

## What I read

- **In full:** `plan/README.md`, `plan/spec.md`, `plan/signatures-base.md`,
  `plan/signatures-store.md`, `invariants.md`.
- **In part:**
  - `plan/signatures-runtime.md`: read :842-860, :990-1002, :4755-4790; grep hits only at
    :290, :344, :600-860 (Publisher), :3529-3539, :3930-3960, :4180, :4615-4640 (`PublishLink`,
    `NodePublisher`), :5685-5714 (`ActorCallLink`), plus greps for PutPart, PutMode,
    calls_recent, CallRecord, call_end and ActorCall.
  - `plan/latency-jobs.md`: LJ052, LJ053-LJ059.
  - `plan/risks-lance.md`: R19 and "R19 / review-1 N4 settled".
- **Library source:**
  - `object_store-0.14.2`: `src/upload.rs:40-80`, `src/aws/mod.rs:509-534`, `:565`,
    `:691-712`, `src/client/parts.rs:37-47`, `src/retry.rs:106-160`, and the
    `MultipartStore` impls by grep.
  - `lance-table-13.0.0`: `src/io/commit.rs`, grep of the conflict mapping (:1591-1596,
    :1612-1661).
- **Current code:** `apps/fg/src/lib.rs` (Command enum, `wait` exit codes);
  `python/fieldgraph/__init__.pyi` (greps).
- **Not read**, as instructed: other `plan/review-*.md` files and `plan/history.md`.
