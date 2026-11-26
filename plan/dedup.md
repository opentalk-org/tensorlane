# Duplicated code, extra handling and needless conversions in the rewrite plan (2026-11-25)

Scope: `plan/spec.md`, `plan/signatures-base.md` (B), `plan/signatures-store.md` (S),
`plan/signatures-runtime.md` (R). Line numbers are `file:line` as read on 2026-11-25. Another
agent was editing these files at the time, so a line may have moved; the item names do not.
Nothing was run. Today's code was read only to check two claims (`P/` = `crates/protocol/src/`).

Each finding has: the items; what is duplicated or converted; the path and how often; the cost;
the fix; lines saved (− = fewer lines, + = more); the feature and rule check. Confidence:
**H** high, **M** medium, **L** low. "unverified:" says what would settle a point.

The fixes do not change public API, CLI or features (`__init__.pyi`, `docs/features/*.md`,
`fg`). Where a fix changes a spec rule text, the finding says which one.

---

## 1. Hot path (per row, per batch, per message, per file, per commit)

### H1. Edge batches on bulk are wrapped in a `Chunk` frame for no reason (H)
- Items: B:1193-1195 `Peer::send` ("a frame ≤ CHUNK_PAYLOAD goes whole …; larger ones as
  Chunk frames over … the bulk set (Lane::Bulk or > PATH_MAX)"); B:1019 `split_chunks`;
  B:1021 `Reassembly`; spec 3.12.
- What: every edge batch over 14,336 B (an edge batch can be up to 1 MiB, spec 3.25) becomes
  one `Chunk` of up to 16 MiB. The sender copies it in `split_chunks` and again in
  `encode_raw`. The receiver puts it in the `Reassembly` map, concatenates it (a copy) and
  parses a second JSON header.
- Path: per edge batch per hop. The same happens to `SqlRows`, `IndexPages` and uploads.
- Cost: 3 copies of up to 1 MiB, one HashMap insert and one extra header parse per batch.
  The per-hop CPU budget at A is 0.04 ms (spec 11.4).
- Fix: on bulk, a frame ≤ `BULK_CHUNK` (16 MiB) goes whole on one bulk connection, picked by
  key mod k. `Chunk` is used only above 16 MiB on bulk, and above 14,336 B on path. Change the
  spec 3.12 text to say so.
- Saves: 0 lines; 3 copies per batch per hop.
- Check: order is kept because the receiver's `PipeRecv` orders by `env.key` (3.17, 3.18), not
  by connection. Striping still spreads batches over the k connections. Spec 3.9 (path
  messages ≤ 256 KiB cost ½ RTT) is unchanged.

### H2. Chunk splitting copies each message twice (H)
- Items: B:1019 `split_chunks(.., frame: &[u8], ..) -> Vec<(Chunk, Bytes)>` (copies into new
  `Bytes`); B:851 `encode_raw` (copies the payload into a new frame Vec, `P/frame.rs`).
- Path: every path message over 14,336 B up to 256 KiB (leases, publishes, `Committed`), and
  every bulk message over 16 MiB once H1 is done.
- Cost: 2 copies of the whole message.
- Fix: `split_chunks` takes `Bytes` and returns `Bytes::slice`s. Add `Tx::send_raw(header:
  &[u8], payload: Bytes)`, which writes both with one vectored write.
- Saves: 0 lines; 2 copies per chunked message.
- Check: the frame bytes on the wire are the same.

### H3. Every shm worker batch hex-encodes its Arrow schema (H, checked in today's code)
- Items: B:1244 `buffers.rs` (reused unchanged): `schema_hex` and `schema_from_hex`
  (`P/transport/buffers.rs:135-160`, used at `:182` and `:291`).
- What: for every body ≥ 64 KiB on the node ↔ worker link (`BodyKind::Buffers`), the IPC
  schema is written as hex with `format!("{b:02x}")`, one allocation per byte. The receiver
  parses the hex back.
- Path: per batch, both ways (`Batch` and `Result`).
- Cost: about 1,000 allocations per 1 KB schema per batch each way. The per-hop CPU budget is
  40 µs (spec 11.4).
- Fix: put the raw IPC schema bytes in the body after the JSON header, with a length prefix.
  The sender keeps them per `Arc<Schema>`. Both ends are Rust (the worker uses `_native`), so
  this format is internal.
- Saves: −10 lines.
- Check: `worker.py` never reads this field (spec 3.29 mirrors only the message JSON shapes).

### H4. A publish passes three retry layers and three queues (H)
- Items:
  - R:4903 `Inner::sender`: its own `inflight` deque, up to 8 in flight, "a transient error
    resends every unacked publish in order".
  - R:1720-1733 `Driven` and R:1748 `CoordLink::lease_pipe`: the per-lease
    `Pipe<PublishLink>`, which already resends unacked requests in key order with the same
    key (spec 3.5, 3.20).
  - R:1752 `restart_streams`: fails the futures so that the publisher resends.
- What: one publish goes through `closed` → `Driven` queue → Pipe queue, and it can be resent
  by two layers. The window is also given three different ways: R:1748 `Bytes{CONTROL_FLOOR,
  MAX}` with the shared 16 MiB counter; R:4725 "cap 4 MiB × 8, `Retry::STORE`"; R:4903 "8 in
  flight". Spec 3.8 says `PublishLink` uses `{None, 100 ms, 5 s, no deadline}`, which is
  `Retry::PUBLISH`, not `STORE`.
- Path: per publish.
- Cost: 2 extra task hops and a oneshot per publish. A coder must also choose between three
  windows, which is a blocking issue of kind 4.
- Fix: `sender` pushes closed publishes into one `Pipe<PublishLink>` per lease and reads the
  acks in order with `Pipe::next`. Delete the `inflight` deque and the resend code in
  `sender`, the `Driven` wrapper for publishes, and `restart_streams`. A coordinator restart
  opens a new pipe and pushes `Pipe::unacked()` in order with their part seqs (spec 3.20).
  The only window is spec's `Bytes{CONTROL_FLOOR, MAX}` with the shared counter; the only
  retry is `Retry::PUBLISH`.
- Saves: −35 lines.
- Check: spec 7.13-7.15 still hold: order per stream, the same part seqs on resend (6.6
  dedup), spill of unacked bodies (the spill keeps a body until its ack, and the pipe holds
  only references), and a `None` version drops the parts of a fenced generation.

### H5. `Pipe` has no per-request future, so every caller wraps it in a task (H)
- Items: R:1720-1733 `Driven`/`drive`, a task plus `Mutex<VecDeque>`, `Notify` and oneshots;
  R:645 `Mutex<Pipe<TableCommit>>`; R:1272 `tokio::Mutex<Pipe<NodeControl>>`; R:5619
  `Client.control: tokio::sync::Mutex<Pipe<Control>>`. R:8380 (B-10) names the gap. On ack
  streams `Peer::acked` (B:1198) also registers a oneshot per message.
- What: worker batches, control calls and publishes each pay one extra task hop and a
  oneshot. The client's mutex makes a long `wait` block every other call to the coordinator.
- Path: per worker batch, per control call, per publish.
- Cost: one task hop and one oneshot per request; head-of-line blocking on the client.
- Fix: add to `pipe.rs` `Pipe::call(&self, req) -> Result<Resp>` (the window is taken inside,
  and the result goes to the caller's future) and `Pipe::withdraw(pick)` (for 7.5 `Shrink`).
  `Peer` keeps one `watch::Sender<u64>` of the acked key per pipe instead of a oneshot per key.
  Delete `Driven`, `drive` and the three mutex wrappers.
- Saves: −27 net (R) − 5 (B) − 5 (client) = −37 lines.
- Check: the window rules 3.1-3.3 are unchanged. Key order and resend are unchanged (3.5).
  `withdraw` keeps 7.5. The `Control` link row of the links table stays.

### H6. Five limits on the node → worker path (M)
- Items: the stage `Inflight` semaphore (R:3633, 2·r·T rows); `ChunkRows.lanes` (R:3647,
  `CHUNKS` = 64); `Batcher` `Policy.inflight` (R:2604); `JobPool::acquire` "room in its window"
  (R:2201); the per-process `Pipe<WorkerBatch>` window (R:2173, `Proc.window` R:2037).
- What: spec 7.4 ("two batches per process") and the links table (2 × rate × dispatch latency)
  describe one bound. The plan enforces it in five places.
- Path: per unit (batch) dispatched.
- Cost: 2-3 semaphore acquires per batch, and five numbers to keep in step.
- Fix: keep the per-process pipe window, which `acquire` reads, and `Batcher.inflight` (it
  gates the prepared next batch, 7.4). `ChunkRows` keeps only the rows per chunk. Delete
  `Inflight` and `ChunkRows.lanes`.
- Saves: −25 lines.
- Check: 7.4 (two batches per process, prepared next batch) and 7.5 (first batch 1 row, then
  ≤ 1 s) stay in the pool and the batcher.

### H7. One spill format written three times (M)
- Items: the edge spill `encode`/`decode` (R:3107-3109: u32 length ‖ JSON (kind, fragment) ‖
  IPC); `ReorderBuffer::write`/`read` (R:3245-3247: a flags byte, which needs
  `RowKind::to_byte`/`from_byte`); the publish `Spill::write`/`read`/`free` (R:4855-4859).
  `LiveLog::spill_oldest` (B:1678) is a fourth file spill.
- What: three codecs and three file managers for "append a batch to a file, read it back,
  free it".
- Path: per spilled batch or publish body.
- Fix: one `SpillFile { append(&Msg or body) -> (offset, len), read, free }` in
  `execution/util.rs`, with one header (JSON kind and fragment). Delete `to_byte`/`from_byte`.
  `LiveLog` can use it too if its edit rewrite fits; it is not counted here.
- Saves: −50 lines.
- Check: 7.10 and 7.15 (spill within the disk budget, "publish buffer full") and 7.20 (spill
  deleted at start) are kept: they are rules about where and how much, not about the format.

### H8. A failed `fg.Batch` batch is split by two splitters (H)
- Items: `Queue::finish` (R:2645, kept `N/batching.rs:281`: "a failure splits up to
  log2(max_items)+1 times"); `stage::bisect` (R:3594) with the bisect branch of `RowOp::run`
  (R:3712).
- Path: per failed batch.
- Cost: up to twice the extra calls, and two copies of the same logic.
- Fix: keep the batcher's split (kept code). Delete `bisect` and the branch.
- Saves: −30 lines.
- Check: LT031 and I9 ("a failed row NULLs only its cell", 7.22) stay covered by the batcher.

### H9. A worker crash is retried `attempts × retries` times (M)
- Items: `JobPool::batch` (R:2221, attempts = max(retries, 2)); `all_failed` (R:2226) turns
  them into row errors; `with_retries` (R:3589) retries those rows again.
- Path: per batch whose worker died.
- Fix: the pool makes one attempt and gets a new process on a crash. `with_retries` is the one
  retry loop, for row errors and crashes alike.
- Saves: −20 lines.
- Check: `retries=` keeps its meaning (attempts per row). GPU handles still go only on the
  first attempt.

### H10. Test mode encodes and decodes data that never leaves the process (M)
- Items:
  - `ControlPlane::publish(p, body: Option<RecordBatch>)` (B:668) and `Inner::body` (R:4914):
    each inline part is IPC bytes in a LargeBinary row of the IPC body; `Publisher::submit`
    (R:797) decodes it. This happens in test mode too.
  - `lease_local`/`input_head` (R:380, 410) zstd-encode a filtered `pb::Manifest` that
    `Ctx::open_input` (R:3009) decodes, though host and runtime share `Tables` (R:5889).
  - `notice` (R:854) encodes a manifest delta that `apply_delta` applies again to the same
    `Tables`.
  - `PyWorkerPool` (R:6221) uses `in_process_pair()`, a byte stream. Every `Batch`/`Result`
    then pays a JSON header, an IPC body, a copy and a decode, both ways.
- Path: per publish, per input per job, per commit, per worker batch, in test mode (topology A,
  the gates marked "⚑ CPU unmeasured" in spec §1).
- Fix:
  - `ControlPlane::publish(p, inline: Vec<RecordBatch>, rows: Body)`; only `CoordLink` packs
    them into one body.
  - In test mode `InputHead.manifest = None` means "use the shared head", and the notice
    carries no delta.
  - A `TransportKind::InProcess` whose `Tx`/`Rx` move `Frame` values over an mpsc channel. The
    messages and `Worker.run` stay the same.
- Saves: +25 lines (+10 R, +15 protocol); per publish 1 IPC encode and decode; per input 1
  protobuf encode and decode; per worker batch 2 encodes and 2 decodes.
- Check: the commit path is still one path ("Test mode … is the same commit path", spec §1).
  Only the transport of the bytes differs.

### H11. Block-cache reads are written three times, and two of them have no retry (H/M)
- Items: `Store::get_range` "block cache first" (S:118); `StoreRead::send` "block cache, else
  1 GET" (S:1532); `Cached::get_opts` (S:1515) under Lance. `Store::put/list/delete`
  (S:116-122) run on a client with `max_retries: 0` (S:134) and outside any Pipe.
- What: three copies of "look up the block, else GET, keep the block". Spec 3.7 says one retry
  layer, the Pipe. `Store::put/list/delete` (tag PUT, sidecar, contract, gc LIST) have none,
  so one 503 fails them.
- Path: per cold page or block read (per batch); per tag or sidecar PUT (per commit).
- Fix: one private `BlockCache::fill(path, range)` that GETs through the process's
  `Pipe<StoreRead>`. `StoreRead::send` and `Cached::get_opts` call it, and `Store::get_range`
  is `fill`. `Store::put` goes through `Pipe<StorePut>`. `list`/`delete` get a small
  `Retry::run(f)` next to `Retry::delay` (B:907), using `Retry::STORE`.
- Saves: −25 lines; also closes the missing retry.
- Check: 3.7 (one retry layer) is now true. 3.15 (pooled connections) and 5.45 are unchanged.

### H12. Two maps of object sizes, filled on every open (H)
- Items: `LanceSession::know_size/head_size` with `HeadsHandler.sizes: VecDeque` (S:175-176,
  S:193); `BlockCache::know_size` with `sizes: HashMap` (S:1464, S:1480). `Tables::open` fills
  both (S:576, 649).
- Path: per lease per input table, and per `Committed` applied.
- Fix: keep `BlockCache.sizes`; `HeadsHandler` reads it when it builds `ManifestLocation.size`.
  Delete `HeadsHandler.sizes`, `know_size` and `head_size`.
- Saves: −20 lines; one lock and one map entry per open.
- Check: R7-B6 (no HEAD before an open) still holds; 3.36 `know_size` keeps its single caller.

### H13. The manifest is decoded from bytes again per lease and per commit (M)
- Items: `Head{manifest: Bytes, dataset}` (S:409) keeps raw bytes; `input_head` (S:594) calls
  `decode_manifest` (S:638) per lease or `head` reply; `manifest_delta(old, new)` (S:623)
  decodes both manifests per commit; the node's `apply_delta` (S:604) goes bytes → pb → edit
  → bytes.
- Path: per lease per input; per commit; per `Committed` per node.
- Cost: one protobuf decode of up to 448 KB (spec 5.27) each time.
- Fix: `Head` also holds `pb: Arc<pb::Manifest>`, decoded once in `set_head`. `input_head` and
  `manifest_delta` use it. The node keeps it too and encodes once for
  `with_serialized_manifest`.
- unverified: whether Lance 13 `DatasetBuilder` takes a decoded manifest; if it does, the last
  encode goes too.
- Saves: −5 lines; 2 decodes per commit and 1 per lease.
- Check: the bytes sent in `InputHead.manifest` and `Committed.fragments` are unchanged.

### H14. Inline blobs are cut into pieces and joined again for the pack (M)
- Items: `Blobs::put_pack(Vec<(Key, Bytes)>)` (S:1381). Inline blobs arrive as
  `(hash FixedSizeBinary(32), bytes LargeBinary)` rows (spec 5.37, 3.31 `RowKind::Blobs`).
- What: the coordinator slices each value into `Bytes`, then concatenates them into the pack.
  The values buffer of the `LargeBinaryArray` already is that concatenation, and the offsets
  give each (offset, len).
- Path: per `blobs.lance` cycle.
- Fix: `put_pack(hashes: &FixedSizeBinaryArray, blobs: &LargeBinaryArray)`. It PUTs the values
  buffer as it is and builds the rows from the offsets. The node's packs from worker Arrow use
  the same signature.
- Saves: 0 lines; 1 copy of every inline blob byte.
- Check: the pack layout and `BlobLoc` are the same.

### H15. One SQL text is parsed 6–9 times (M)
- Items: `classify` (S:2026), `referenced_tables`/`identifiers` (S:2063-2064), `ref_shape`
  (S:1973), `reads_unversioned`/`selects_id` (S:2031-2032), `rewrite_versions`/
  `normalized_sql` (S:2061-2062), `register_refs`/`register_external` (S:1899-1901). Each one
  parses the text itself. `register_refs` writes text back, which DataFusion parses again.
- Path: per `p.sql` or view query (LJ054, where the CPU allowance at A is tight) and per view
  definition.
- Fix: parse once into `sqlparser::ast::Statement`; the analysis functions take `&Query`.
  Rewrite version refs on the AST and give DataFusion the statement
  (`SessionState::statement_to_plan`). The `_native` wrappers (R:5562-5576) parse once and
  call the same functions.
- Saves: −25 lines; 5–8 parses per query.
- Check: the error texts come from the same functions.

### H16. File uploads are not batched: 2 sequential requests per file (H; a gate miss)
- Items: codec `_to_arrow_value`/`_put_path` call `put_blob` per `Path` value (R:7333,
  R:7365) → `Project._put_blob` (R:6475) → `Client.put_blob` (R:5738) → `Client.upload`
  (R:5658): "1 × `has_blob`; if absent, a `Pipe<Upload>` …, then 1 × `put_blob`". The node
  serves only `has_blob` (R:1972, R:1900). Spec 3.33 replaced `has_blob` by
  `has_blobs(hashes ≤ 65,536) → bitmap`, and R:6473 claims "the client's `has_blobs` batch",
  but no Rust item does it.
- Path: per file value. LJ023 has 100k files.
- Cost: 100k × (`has_blob` + `put_blob`) one after another = 200k round trips. At C (150 ms)
  that is about 30,000 s, against the gate of 4.0 s (spec §1 row "Upload 100k × 30 KB").
- Fix: the codec gathers the paths of a batch first. One `Backend.put_blobs(paths, hashes) ->
  list[str]` sends `has_blobs` per 65,536 hashes, one `Pipe<Upload>` with small files joined
  into one chunk (links table `Upload`), and one `settle`. The node serves `has_blobs`. Delete
  the per-file `put_blob` pymethod and the node's `has_blob`. Keep `put_blob_bytes`.
- Saves: −10 lines; about 200k requests become about 4.
- Check: the same rows and blobs; content addressing stays. This is the plan of spec 3.33 and
  the LJ023 gate row, now in the signatures.

### H17. The client hashes each new file twice (M)
- Items: Python `keys.path_hash` with its on-disk "paths" record (R:7225); `Client.put_blob`
  reads and hashes the file again with mmap BLAKE3 (R:5736). The worker's `_BlobPaths.hash`
  (R:7598) is a third path → hash cache. The node hashes again at upload end (R:1972); that
  check stays.
- Path: per new file (3 GB in LJ023).
- Fix: `put_blobs` (H16) takes the hash from the record. Rust does not hash again; the node
  check catches a file that changed.
- unverified: that `path_hash(file)` equals the blob hash for a directory (a hash of hashes vs
  a tar). Read `py/cache/keys.py:739-755`; if they differ, keep the Rust hash for directories.
- Saves: −10 lines; one full read and hash per new file.
- Check: the "file changed while it was sent" error stays (the node check).

### H18. A local worker sends one `put_blob` request per blob it makes (M)
- Items: `Worker._put_blob` → `Link.request("put_blob")` (R:7533, R:7719); node handler
  `worker_request` (R:2121), which hashes the file and calls `Blobs::put_file`.
- Path: per produced blob (LJ024: 100k blobs, 100k worker ↔ node round trips inside the op).
- Fix: for a local worker, the `Result`/`Yield` body carries the file path in the BLOB column.
  The node hashes and calls `put_file` while it handles the Result; it hashes today anyway. A
  TCP (remote) worker keeps the request, because its bytes must travel.
- Saves: −15 lines; one shm round trip per blob.
- Check: 7.23 (pack PUT, spill counting, `put_blob` waits when full) moves to the Result
  handler unchanged.

### H19. Actor call arguments are decoded and encoded again (H)
- Items: Python IPC bytes copied into `Arc<Vec<u8>>` (R:6020, R:6120); `Call::args()` decodes
  them (R:6026); `ClusterRoute.call` encodes them to IPC again for the frame (R:5811).
- Path: per actor call (LJ049: 1,000 calls/s).
- Fix: `ClusterRoute` sends the bytes as they are (`encode_raw(Request, Inline, &args)`, B
  §2.5). Only `LocalRoute` decodes. Hold the args as `bytes::Bytes`, with no copy.
- Saves: 0 lines; 1 decode, 1 encode and 1 copy per call.
- Check: the bytes on the wire are the same.

### H20. Worker headers make a JSON round trip in `_native` (L/M)
- Items: `WorkerLink.recv` re-serializes the `Message` that `decode_raw` just parsed and
  returns JSON text to Python (R:6181). `send(header)` parses Python's JSON and serializes it
  again (R:6184).
- Path: per worker message, both ways.
- Fix: keep the raw header bytes in `RawFrame` and pass them through. On send, read only
  `type` and `seq`.
- Saves: 0 lines; 2 JSON passes per message.
- Check: spec 3.29 (the JSON shapes in `worker.py`) is unchanged.

### H21. A merge with one producer still gathers (L)
- Items: `merge` (R:3207) gathers through `util::gather` even when the inbox has one stream.
- Fix: pass the batches through when there is one stream.
- Saves: +3 lines; one copy per batch on ordered remote readers.
- Check: 7.9 order rules are unchanged.

### H22. To check: blob fetches and point lookups may read whole 16 MiB blocks (M, unverified)
- Items: `Blobs` holds `store` and `cache` (S:1367); `BlobFetch::send` (S:1421).
- What: if `BlobFetch` reads through `Cached`, a 30 KB blob miss GETs a 16 MiB block (LJ025)
  and keeps the bytes twice: in the block cache and in `blobs/<hash>`. A cold point lookup
  (LJ055) has the same question.
- unverified: whether a `Cached` miss GETs the whole block or only the range.
- Fix: `BlobFetch` GETs the exact span on the raw store and keeps it only in `blobs/<hash>`.
  `disk.rs` states that a miss GETs `range ∪ block` only for sequential reads.
- Saves: 0 lines.

### H23. Coverage rows written per commit may be all rows, not the change (M, wording)
- Items: `Coverage::rows(table) -> Vec<Covered>` (S:1318-1320), "the rows to persist … with the
  commit's catalog transaction".
- What: read as written, every commit writes O(fragments × consumers) catalog rows. The owner
  rule is "work scales with change, not table size".
- Fix: `rows_changed(table, touched: &[u64]) -> Vec<Covered>`, the set `on_commit` changed.
- Saves: 0 lines; catalog writes become O(touched).

---

## 2. Control path (per request, lease, job, restart)

### C1. Request arguments go typed → `Value` → text → `Value` → typed (M/H)
- Items: `Request{args: serde_json::Value}` and `Reply{value}` (B:433-434); `Peer::call`/
  `call_frame` (B:1191-1192); `server.rs` `parse`/`arg`/`arg_str` (R:1023-1035) and
  `client.rs` `de` (R:5676), the same helpers in two crates. In `Client.submit`/`declare`/
  `diagram`/`register_worker` (R:5687-5781), Python's JSON text is parsed into a
  `RunRequest`, turned back into a `Value`, then into frame text, which the coordinator parses
  again.
- Path: per control request (`submit` on every rerun, `head`, `join`, `declare`). The rerun CPU
  budget at A is 0.16 ms (spec 11.4).
- Fix: `args: Box<serde_json::value::RawValue>`; `Peer::call<T: Serialize, R:
  DeserializeOwned>`. The client passes Python's JSON text through as `RawValue` (the
  coordinator validates once). One `arg`/`parse` helper in fg-protocol.
- Saves: −27 lines (−10 call sites, −12 server parse, −5 client `de`); 2 serde passes per
  request each way.
- Check: the wire JSON is the same. This needs serde_json's `raw_value` feature.

### C2. Two error wire forms, and fields parsed back out of the message text (M)
- Items: `Message::Error{kind, message, ids}` with `Error::{kind, text, ids, from_wire}` and
  `Message::{error, as_error}` (B:111-122, B:455-458); `WireError` in `Publish.error` and
  `PublishAck.errors` (spec 3.31); `wire_error` (R:2942), `row_error` (R:2177),
  `Error::from_wire` (R:1705). Spec 2.1: "the `TypeConflict` table and column and the
  `SecretRevoked` name are in `message` and parsed back by the receiver".
- Path: per error reply; per failed part.
- Fix: one pair `WireError::from(&Error)` / `WireError::to_error()` in fg-protocol;
  `Message::error` uses it. `TypeConflict` sends `ids = [table, column]` and `SecretRevoked`
  sends `ids = [name]`; there is no text parse. Change the last sentence of spec 2.1.
- Saves: −16 lines.
- Check: the user-facing error texts are the same.

### C3. Progress is counted twice, with two 1 s timers, and the parts disagree (H; blocking kind 4)
- Items: `Ctx.progress` with `report_progress` (R:2935, R:2995) sends deltas to `CoordLink`
  (R:1742, summed by `AddAssign`), which `progress_every` (R:1848) sends once a second.
  `JobRecords::record_progress` (R:533) says "the latest cumulative `Progress` of one lease
  replaces its earlier one". The node sends deltas, so the coordinator would undercount.
  `Message::Progress.ops` plus `Progress.op`, and `units_left` both on the message and in
  `Progress` (B:429, B:631, B:466-473).
- Path: once a second per lease.
- Fix: delete `Ctx.progress` and `report_progress`; `Ctx::count` adds to `CoordLink`'s per-op
  totals, and `progress_every` sends cumulative totals per lease. `record_progress` keeps
  "latest replaces". `ControlPlane::progress(job, generation, op, p)`; drop `Progress.op` and
  `Progress.units_left` (`units_left` only on the message).
- Saves: −19 lines; one task per lease; up to 1 s less lag.
- Check: req §6c (≤ once a second) and UC020 (progress as the liveness signal) are kept.

### C4. Hashes are hex `String`s, converted at every use (H)
- Items: `Fetch.hash`, `Blob.hash`, `Assign.op_key`, `Assign.bundle` (B:378, B:392-393);
  probably `Covered.base` and `digest`. Today's code has about 30 `from_hex` call sites
  outside the transport.
- Path: per blob fetch (LJ025: 100k), per assign.
- Fix: type them as `fg_core::Key`. `Key` serializes as hex (B:162), so the JSON is the same
  bytes and `worker.py` does not change.
- Saves: −15 lines.
- Check: the wire is unchanged.

### C5. `ControlPlane` returns `BodyIdx` without its `Body` (H; blocking kind 4)
- Items: B:672 `committed() -> broadcast::Receiver<Committed>` and B:674 `head -> InputHead`,
  while the runtime decision R:51-113 item 4 and R:293, R:1764, R:2933 use `(Committed,
  Option<Arc<Body>>)` and `(InputHead, Body)`. `ProjectHost.notify` (R:186),
  `Publisher.notify` (R:612), `CoordLink.committed` (R:1741), `Follower.notices` (R:4201) and
  `ActorState.notices` (R:4400) still carry bare `Committed`.
- What: two types for one channel, and a `BodyIdx` that cannot be read without the body.
- Fix: one alias `pub type Notice = Arc<(Committed, Option<Body>)>` in fg-protocol, used by
  every sender and receiver; `head -> (InputHead, Body)`. The `Arc` also stops a clone of
  each notice per subscriber.
- Saves: 0 lines; one clone per notice per subscriber.

### C6. The graph has two slots in a lease (M/L)
- Items: `LeaseSpec.plan: Box<JobPlan>` keeps a `graph` field "left empty", next to
  `LeaseSpec.graph` (B:566; spec 3.31).
- Fix: delete `JobPlan.graph`. The node holds `(Arc<GraphSpec>, JobPlan)` by `graph_hash`.
- Saves: 0 lines; one empty field and its clone per node lease.
- Check: 6.37 (graph sent only when the node lacks it) is unchanged.

### C7. `Covered.spec` is JSON text inside the JSON header (M)
- Items: `Covered.spec: String` (`P/control.rs:100`), which holds `fg_store::coverage::Spec`.
- Path: per covered fragment per publish.
- Fix: type it as `serde_json::Value`, or move `Spec` into fg-protocol.
- Saves: −2 lines; one escape and one parse per row.

### C8. Fence, cancel and generation state are kept in 3–4 places (M)
- Items:
  - Fenced: `JobState.fenced` (R:1144), `JobPub.fenced` (R:716), `LeaseStatus::Fenced`
    (R:1175), `JobRecord.generations` (R:520).
  - Cancel: `JobState.cancel`, `JobPub.cancelled`, `JobRecord.cancelled`.
  - The `Fence` trait with two impls (R:542, R:1196) and `check_generation` (R:1194).
  - Leased ranges: `LeaseShape.positions`, `JobState.positions`, `JobPub.prefixes.leased`.
- Path: per publish (a `Jobs` lock), per fence.
- Fix: the publisher's `JobPub` is the fence. `lease()` registers generations, `fence()`
  marks them, and `writers` covers an ended job's lease that is not done. Delete the `Fence`
  trait, its impls and `JobRecord.generations`; derive `JobState.fenced` from
  `LeaseRecord.status`.
- Saves: −30 lines; one lock per publish.
- Check: 6.27 (fence every generation, re-lease whole) and open-fixes §1 rules 6-7 are kept.

### C9. Two `GraphSpec` caches by `graph_hash` on a node (H)
- Items: `NodeHost.graphs`/`graph_for` (R:1604, R:1827: memory and disk);
  `NodeRuntime.graphs`/`graph` (R:2852, R:2911).
- Fix: keep `graph_for`; `on_lease` already fills `plan.graph`. Delete the runtime pair.
  Test-mode `lease_local` always sends the graph.
- Saves: −12 lines.

### C10. `Tables::apply_delta` and the assumed `apply_notice` do the same job (H)
- Items: `apply_delta` (R:1837, S:604); `apply_notice` (R:4210, need D-N9).
- Fix: `Follower::changes` uses `apply_delta`; drop need D-N9.
- Saves: −10 lines.

### C11. `TableCommit` is a `Pipe` that adds nothing (H)
- Items: `TableCommit` and `CycleReq` (R:763-776): `Count(1)`, `retryable` false (R:775), a
  take-once request behind two mutexes; `Mutex<Pipe<TableCommit>>` (R:645); `in_flight`
  (R:646) already keeps one cycle per table. The links table says Retry `STORE`, which
  `retryable = false` contradicts.
- Fix: `run_cycle` calls `Committer::commit(batch, writes)` directly. Delete `TableCommit`
  and `CycleReq`. Change the `TableCommit` row of the links table to "no pipe: one cycle per
  table (`in_flight`), conflict rebuilt by the committer".
- Saves: −20 lines.
- Check: 6.10 (one cycle in flight per table) is kept by `in_flight`; 6.13 by the
  committer's rebuild on `CommitConflict`.

### C12. `jobs.json` needs base64, which the plan deletes (M)
- Items: `JobEntry.body: Vec<String>` (R:915) is base64 of the call-site pickles; spec §3
  deletes the base64 helpers. `plan` already stores each pickle as a blob (R:374).
- Fix: store the blob hashes; `recover_jobs` reads the blobs.
- unverified: that the blob pack PUT is durable before the `JobEntry` line is written. If it
  is not, keep the pickles but write them as a raw length-prefixed record.
- Saves: 0 lines; no base64 code.

### C13. Retry and redial loops outside the `Pipe` (M)
- Items: `NodeHost::rejoin` (R:1819: 100 ms doubling to 2 s); actor `drive` (R:6098: 50 ms
  doubling to 2 s); `client.rs` `connect` (R:5670) next to the `Control` pipe's own redial
  (R:5642); ui `Cluster.data` reopen (R:5110); `supervise` BACKOFF (R:2092). Spec 3.7 says
  "one retry layer: the Pipe". `Retry::BACKOFF` and `Retry::PUBLISH` are the same value
  (B:908, B:911).
- Fix: one `Retry::run(f)` helper in `pipe.rs` (shared with H11), used by these five places,
  with the existing `Retry` constants. Delete `connect`. Keep one of `BACKOFF`/`PUBLISH`.
- Saves: −12 lines.
- Check: the times stay (60 s client redial, rejoin forever, actor `RESTARTS` = 8).

### C14. Two records of uploaded bundles, which disagree (H)
- Items: Python `_UploadedBundles` (R:6583); Rust `Client.bundles` marker directory used by
  `upload_bundle` (R:5630, R:5706). Rust writes its marker after the upload; spec 9.5 says the
  record is written only once a job id came back.
- Fix: keep the Python record; delete the Rust field and markers.
- Saves: −10 lines.
- Check: UA091 (one `BundleMissing` retry after a stale record) is kept.

### C15. `sync_literal` encodes the rows to IPC twice (M)
- Items: `Key::of(ipc_bytes(batch))` (R:5694, R:5903), then the frame encodes the same rows.
- Path: per literal table per run.
- Fix: encode once, hash those bytes, send them as the body.
- Saves: 0 lines; one IPC encode per literal.

### C16. `Job.progress` takes two requests (L/M)
- Items: `progress` plus an SQL query of `fg.jobs` (R:6341, R:6406).
- Fix: the `progress` reply also carries `started` and `finished` (`ProjectHost.progress`,
  R:560, holds the job record).
- Saves: −5 lines; one request per call.

### C17. `VersionRead` mirrors `VersionRow` (M)
- Items: `VersionInfo`/`VersionRead` (S:626-636); `VersionRow` (S:1758).
  `versions_since` builds the first, and restart converts it to the second; the fields are the
  same.
- Fix: `versions_since` returns `Vec<(VersionRow, Option<Records>, BTreeMap)>`. Delete
  `VersionRead`.
- Saves: −15 lines; one conversion per version at restart.

### C18. Call records are in the commit batch twice (H; blocking kind 4)
- Items: `Maintenance::Records(Vec<CallRecord>)` (S:1061) and `CommitBatch.records.calls`
  (S:1044). It is undefined which one wins.
- Fix: `Maintenance::Records` becomes a unit variant; the calls stay in `batch.records`.
- Saves: −3 lines.

### C19. The coordinator disk has a second pinned file cache (M)
- Items: `IdPages::save_manifest/manifest/forget_manifest/save_deletion/deletion`
  (S:1571-1577), with their own `manifests/` and `deletions/` directories. `BlockCache`
  already has `put_range`, `pin` and `reserve` (S:1470-1477).
- Fix: write these objects with `BlockCache::put_range(path, 0, bytes)` plus `pin`, keyed by
  their store path. Readers then hit them through `Cached`. `IdPages` keeps only segment
  lookups and filters.
- Saves: −35 lines.
- Check: 5.2 (pinned copies, written from the PUT buffer) is kept; the disk bound 5.57 now also
  covers these copies.

### C20. Two eviction loops, and two owners of the env/image sweep (M)
- Items: `BlockCache::sweep` (S:1474, every 60 s) and `evict` behind `reserve` (S:1491,
  S:1584). R:8385 B-11: `BlockCache::sweep` and node `budget.rs` `free_up` both claim "envs
  and images go only under 10% free".
- Fix: `sweep` = `evict(held − limit)`. `budget.rs` owns envs, images and bundles. Delete the
  env/image sentence and code from S §25.
- Saves: −20 (store) − 10 (env/image branch) = −30 lines.
- Check: 5.3 and 5.57 are kept; the 10% rule has one owner.

### C21. Byte counters copied from `fg_core::Budget` (H/M)
- Items: `SharedBytes` (B:949-952: limit, used, Notify, take/release) copies `Budget`/`Holder`
  (B:218); `PipeBudget.take_edge/release_edge` (B:941) is a third byte counter for edge bytes,
  next to the pipe window and the node `Budget` (3.25).
- Fix: the publish counter is `Budget::new(16 MiB)` with one holder per pipe; edge bytes are
  an edge `Budget`.
- Saves: −24 lines.
- Check: 3.4 (one 16 MiB counter for the publish streams) and 3.1 (edge cap 2·BW·L) are kept.

### C22. `Config.inflight_batches` is kept, but the spec deletes it (H)
- Items: B:196 keeps it; spec §2 ("inflight_batches is deleted: the WorkerBatch window is in
  the links table").
- Fix: delete it.
- Saves: −3 lines.

---

## 3. Code duplication only

| # | Items | Fix | Saves | Conf. |
|---|---|---|---|---|
| D1 | `Runtime` (R:5887-5996) and `Client` (R:5678-5785) implement the same ~30 `Backend` methods; `server.rs` `client_call` (R:1066-1109) is a third dispatch of the same methods | `ProjectHost::call(method, args, body)` holds the project-scoped arms (moved from server.rs). Test mode calls it in process, and one set of pymethods serves both modes. Keep the local-only methods (`put_blob_bytes`, `blob_path`, `_sql_queries`, `settle_uploads`) | −110 | M |
| D2 | `SourceCall`/`StreamCall` (R:3360-3373) and `Source`/`Stream` (R:2262-2285) differ only in the chunk type | one trait returning `StreamChunk` (`positions: None` for sources) | −60 | H |
| D3 | two DDP `Group` types with `stop(kill)`: stream.rs (R:3975) and actor.rs (R:4341) | one `Group` with optional `rows`/`ranks` | −15 | M |
| D4 | three "values back in row order, types unified": `merge_rows`/`remap_rows` (R:2247-2251), `RowOp::merge` (R:3717), the batcher parts | one `util::scatter(n, parts)` on `common_type`/`cast_to` | −30 | M |
| D5 | three rows/s estimators per process: `Proc.window` (R:2037), `JobPool.rates` (R:2194), `RateSizer.rate` (R:2656). Also `WorkerBatch` is `Bytes` in the links table but `Count` in pool.rs (R:2173), a choice to make | keep `JobPool.rates`; the window and the sizer read it. The window is `Bytes`, as in the links table | −12 | M |
| D6 | node `JobState.leases` and `JobState.body`, two maps per generation (R:1644-1645) | one map of `(LeaseSpec, Body)` | −2 | H |
| D7 | lazy data-node connection, reopened after a drop, written 3 times: ui `Cluster.data` (R:5110), `Client.data` (R:5651), `fg sql` (R:5463) | one `transport::DataConn::get()` in `data.rs` | −23 | M |
| D8 | three chunked blob downloaders and three disk caches: ui `Cluster.blob` (R:5128); `Client.fetch`/`blob_path` with `<cache>/blobs` (R:5657, R:5744); link.rs `fetch`/`cache_file`/`cache_chunks`/`worker_cache` (R:6190-6205). All need `fetch_chunks`, which B deletes (R:8605) | keep `fetch_chunks`; add one `fetch_to(peer, hash, dir) -> PathBuf` used by all three | −35 | M |
| D9 | catalog-only SQL routing in 3 places (`Client.catalog_only` R:5673, `cmd_sql` R:5463, server R:1018) and missing in ui `Cluster.sql` (R:5119), so the ui's `/source` query of `fg.jobs` (R:5208) goes to a data node, whose `NodeCatalog` has only `head` and `job_status` (R:1999) | one `fg_store::sql::catalog_only`, also used by the ui. unverified: whether a data node can serve `fg.jobs` at all | −6 | M |
| D10 | progress JSON built 3 times: ui `progress_json`/`Local.progress` (R:5064, R:5084), `cmd_graph` local (R:5469), `ProjectHost.progress` (R:560) | `cmd_graph` uses `fg_ui::Local`/`Cluster`; one `fg_coordinator::job_progress_json` | −30 | M |
| D11 | `PyWorkerPool` only forwards to `JobPool` (R:6216-6237; its own note says so) | `new` returns `JobPool::in_process(..)` as `Arc<dyn WorkerPool>` | −28 | H |
| D12 | Python `Link(Protocol)` (R:7556) has one implementation left | delete it | −14 | H |
| D13 | `OpKey` repeats 5 fields of `Reached` (R:7066, R:7076) | `OpKey(key, reached: Reached)` | −6 | H |
| D14 | constants in Rust and Python: `SEED` (frame.rs and worker.py R:7549), `HANDLES` (frame.rs and tensors.py R:7410) | export them from `_native` at module init | 0 (no drift) | L |
| D15 | `read.rs::row_hashes` (S:788) does what `keys::hash_row_values` (S:1154) does | `row_hashes` = `hash_row_values(user columns + _pos)`; `sync_literal` uses it too | −12 | H |
| D16 | `write_refs` (S:987) has the signature and result of `write_fragment` (S:673) | `write_refs` calls `write_fragment(store, view, &ref_schema, runs)` | −25 | H |
| D17 | `cache/store.rs::cell_keys` (S:1227) wraps `keys::cell_keys` (S:1153) under the same name | delete the wrapper; callers map `.stored()` | −5 | H |
| D18 | `probe_ids` (S:895), `existing_rows` (S:766) and `by_ids` (S:763) each walk `__fg_id_idx` pages; `probe_index` (S:1256) exists | each is `probe_index` plus a take | −40 | M |
| D19 | `engine::bind` (S:1897) wraps `rewrite::bind_params` (S:2055) | delete `bind` | −5 | H |
| D20 | kind checks in `check_kinds`, `align_to_schema`, `unify_part` (S:474-485); `type_conflict`/`unify_schemas` overlap `unify_part` | the two call `check_kinds`; `type_conflict` = first error of `unify_part`; drop `unify_schemas` if it has no caller | −20 | M |
| D21 | `Blobs.head` with `known`/`locate` (S:1370, S:1388-1391) re-implements `OpCache` (S:1228-1236); `Blobs.cache` (S:1367) duplicates `Store.cache` (S:92) | `Blobs` holds `Mutex<Option<Arc<OpCache>>>` over `blobs.lance`; delete `Blobs.cache` | −20 | L |
| D22 | fg-graph copies: free `loops()` wraps the method (B:1408, −4); `listed` and `listed_tables` walk the targets twice (B:1357-1361, −25); `DiskCached` wraps a `BTreeSet` (B:1308, −15); `Inputs.listed/live_tables` copy `JobPlan`'s and `Recorded.views` copies `Inputs.views` (B:1428-1431, B:1529, −5); closures `SetBased`/`ViewReads` repeat `ViewFacts` (B:1761-1763, −10); `Recorded.{policy, unseen, unlocked}` copied 1:1 into `PlanError`s (B:1530-1532, −20); `Key::stored()` next to `From<Key> for StoredKey` (B:155-159, −5) | as listed: keep the method, one `listed`, return the set, pass `inputs`, one `ViewFacts` map, push the `PlanError`s directly, keep `From` | −84 | M/H |
| D23 | `TableRow.kind: String` (S:1792) parsed by `TableKind::parse` on every read | `TableRow.kind: TableKind` | 0 | L |

Check for every row: each fix keeps one implementation of the same behaviour, so no feature or
rule is lost. D1 makes test mode use the cluster's dispatch, at the cost of one JSON `Value`
per control call (µs). D9 probably fixes a ui bug on clusters.

### Not counted: a design question for the owner

Call records are kept four times, each with its own code: the catalog `calls` table,
`system/calls.lance`, `calls_recent` (5.50: pending records, `fg.pending_from`,
`pending_records`, `calls_provider`) and the `fg.calls` transaction property (5.49). Recovery
needs only the property, and lookups need only the catalog. The 5.50 code is 100+ lines across
three crates. `plan/history.md` should say why `fg.calls` is a Lance table before anything is
removed.

---

## 4. All fixes

Lines: − = saved, + = added. "Blocking" = README blocking issue kind 2 (gate miss) or 4
(contradiction or missing type).

| # | Path | Fix | Lines | Other gain |
|---|---|---|---|---|
| H1 | hot, per edge batch | bulk frames ≤ 16 MiB go whole | 0 | −3 copies per batch per hop |
| H2 | hot, per chunked message | `Bytes::slice` chunks, vectored write | 0 | −2 copies |
| H3 | hot, per worker batch | raw schema bytes, not hex | −10 | −~1,000 allocations per batch |
| H4 | hot, per publish | one `Pipe<PublishLink>`, no second resend layer | −35 | **blocking 4**: three windows; −2 task hops |
| H5 | hot, per request | `Pipe::call(&self)`, delete `Driven` and mutexes | −37 | −1 task hop; no client head-of-line block |
| H6 | hot, per batch | one worker window | −25 | −2-3 semaphores per batch |
| H7 | hot, per spill | one `SpillFile` | −50 | – |
| H8 | hot, per failed batch | one splitter | −30 | – |
| H9 | hot, per crash | one retry loop | −20 | no retries × retries |
| H10 | hot, test mode | in-process bodies and frames | +25 | −IPC/pb encodes per publish, input, batch |
| H11 | hot, per cold read | one `BlockCache::fill` via the Pipe | −25 | retries on put/list/delete (spec 3.7) |
| H12 | hot, per open | one size map | −20 | – |
| H13 | hot, per commit, lease | decoded manifest kept in `Head` | −5 | −2 decodes per commit |
| H14 | hot, per blob cycle | pack from the Arrow buffer | 0 | −1 copy of blob bytes |
| H15 | hot, per query | parse SQL once | −25 | −5-8 parses per query |
| H16 | hot, per file | batched `has_blobs` and upload | −10 | **blocking 2**: LJ023 200k → ~4 requests |
| H17 | hot, per file | hash once on the client | −10 | −1 read and hash per file |
| H18 | hot, per blob | blob path in the `Result` | −15 | −1 shm round trip per blob |
| H19 | hot, per actor call | send args bytes as they are | 0 | −1 decode, −1 encode, −1 copy |
| H20 | hot, per worker message | raw header pass-through | 0 | −2 JSON passes |
| H21 | hot, per batch | no gather for one stream | +3 | −1 copy |
| H22 | hot, per blob miss | exact-span blob GET | 0 | to check: up to 500× less read |
| H23 | hot, per commit | coverage rows of the change only | 0 | O(touched) catalog writes |
| C1 | control, per request | `RawValue` args, one helper | −27 | −2 serde passes |
| C2 | control, per error | one `WireError` conversion, ids not text | −16 | – |
| C3 | control, 1/s | one progress counter, cumulative | −19 | **blocking 4**: delta vs cumulative |
| C4 | control, per fetch | hashes as `Key` | −15 | – |
| C5 | control, per notice | one `Notice` type with body | 0 | **blocking 4**: type gap |
| C6 | control, per lease | no `JobPlan.graph` | 0 | – |
| C7 | control, per publish | `Covered.spec` typed | −2 | – |
| C8 | control, per publish | `JobPub` is the fence | −30 | −1 lock per publish |
| C9 | control, per lease | one graph cache | −12 | – |
| C10 | control, per notice | one `apply_delta` | −10 | – |
| C11 | control, per commit | no `TableCommit` pipe | −20 | removes a links-table contradiction |
| C12 | control, per job | blob hashes in `jobs.json` | 0 | no base64 |
| C13 | control, reconnect | one `Retry::run` | −12 | spec 3.7 holds |
| C14 | control, per run | one bundle record | −10 | settles spec 9.5 |
| C15 | control, per literal | IPC once | 0 | −1 encode |
| C16 | control, per call | progress in one reply | −5 | −1 request |
| C17 | control, restart | no `VersionRead` | −15 | – |
| C18 | control, per commit | one place for call records | −3 | **blocking 4**: which wins |
| C19 | control, per commit | `IdPages` copies in `BlockCache` | −35 | – |
| C20 | control, 60 s | one eviction loop, one sweep owner | −30 | settles B-11 |
| C21 | control | byte counters are `Budget`s | −24 | – |
| C22 | control | delete `inflight_batches` | −3 | – |
| D1-D23 | code only | see §3 table | −582 | D9 probably fixes the ui `/source` query |

Sums:
- Hot path: −317 saved, +28 added (H10, H21), net **−289**.
- Control path: **−288**.
- Code duplication only: **−582** (D1-D23).
- **Total: about −1,159 lines.**

Also: about 3-5 fewer copies of each edge batch or path message (H1, H2, H10, H21); per job
fewer serde, IPC and protobuf passes (H13, C1, H19, H20); and fewer sequential requests (H16:
about 200k fewer in LJ023; H18: one fewer per worker blob; C16: one fewer per progress call).

Fixes that change spec text: 3.12 (H1), the `TableCommit` row of the links table (C11), the
`PublishLink` retry in R:4725 (H4), the last sentence of 2.1 (C2), and S §25's env/image
sentence (C20). The other fixes change only the signature files.
