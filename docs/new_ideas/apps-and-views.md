# Proposal: Scoped apps, static views, and persistent data/blob API

> **Status:** Proposed design (not implemented). Independent of [real-time streaming](realtime-streaming.md), [online actors](online-actors.md), and [open gateways](open-gateways.md).

## Problem and use cases

Tensorlane's Workbench provides a generic table grid, graph, SQL drawer, and media preview ([ui.rs](../../crates/tl-server/src/session/ui.rs)), while the Python SDK spawns a CLI subprocess per operation ([__init__.py](../../py/tensorlane/__init__.py)). Two recurring workflows suffer high friction today:

1. **Ad-hoc LLM experiment views**: After downloading weights on GPU, running inference on samples, and storing outputs in Tensorlane, building a tailored inspection page (side-by-side branch comparison, audio players, error galleries, score charts) requires either exporting gigabytes of media out of the store or hand-rolling a custom backend proxy.
2. **Interactive & external-user apps**: Workflows that cannot run as pure client-side SQL over static HTML:
   - **External-user rating (MOS)**: Public or invite-link raters who must never have raw SQL access or see model identities in DevTools.
   - **Adaptive A/B calibration**: Stateful server-side pair selection (e.g., Bradley-Terry / TrueSkill information gain with active leases to avoid duplicate pairs across concurrent raters) writing into `external votes`.
   - **External-API prompting studios**: Calling external services (e.g., third-party TTS/LLM APIs) using server-side `secret(...)` credentials, saving every generated audio blob + parameters immediately into Tensorlane for curation and downstream finetuning.
   - **Recording studios**: Assigning prompts, uploading raw browser mic audio directly as blobs, running inline loudness/SNR/ASR quality checks before accepting, and appending accepted takes to `external recordings`.
   - **External production apps**: Existing web/mobile backends (Next.js, FastAPI, Go, etc.) hosted outside `tl server` that want to read/write Tensorlane tables and blobs safely.

## Architecture: two-tier UI + one scoped API

Rather than building a web framework inside `tl-server` or `.tlane`, expose **one scoped HTTP/Arrow/Blob API** (`tl-app`) and support two lightweight UI tiers plus external clients:

| Tier | Best for | What you write | Auth & hosting |
| --- | --- | --- | --- |
| **Tier 1: Static views** (`views/*.html` + `/tl.js`) | Internal experiment inspection, branch A/B comparison, error galleries | One self-contained HTML/JS file (handwritten or LLM-generated) | Served by `tl ui` / `tl server` in a sandboxed iframe/route using the caller's session or read-only share token |
| **Tier 2: Managed interactive apps** (`tl app`) | Research/team tools needing server-side state, external APIs, secrets, mic uploads, or blind rater logic | Standard lightweight web app (e.g., FastAPI/Starlette + WS/WebRTC + HTML) using the persistent `tl` SDK | Launched by `tl app run` locally or reverse-proxied by `tl server` under `/apps/<name>/*` with least-privilege App Token |
| **External apps** | Production services, custom auth/OAuth, existing web stacks | Any backend/frontend hosted anywhere | Talks over HTTPS to the exact same scoped API using an App Token (and explicit CORS allowlist if browser-direct) |

Because the trust boundary lives at the **scoped API + App Token** (not at the viewer or proxy), `tl app` hosting is purely zero-ops convenience — an experiment prototype can graduate to a standalone external service without changing its Tensorlane integration.

## Scoped API and persistent SDK contracts

### 1. Schema discovery (`tl schema --json` / `GET /api/schema`)

Returns machine-readable metadata for a branch or commit: declared tables, column names and Arrow/Tensorlane types, which columns are `blob`/media, which tables are writable `external` roots (with primary keys), and declared `actor`s. This gives any LLM or external tool everything needed to generate a working view or app in one prompt.

### 2. Persistent pure-Python client (`py/tensorlane`)

Replace subprocess-per-call invocation with a persistent connection (sync + `asyncio`) over `host.sock` (local) or HTTPS/TLS (hosted), keeping `py/tensorlane` 100% pure Python with no PyO3/worker dependency:

- `client.sql(query, params=None, *, branch=None, commit=None, limit=...)` / `iter_sql(...)` — cursor-paginated or streaming Arrow IPC / JSON reads (lifting the fixed 500-row Workbench preview cap in [query.rs](../../crates/tl-server/src/session/ui/query.rs) under explicit per-app budgets).
- `client.table("file.tlane:ext").append(rows)` / `.upsert(rows)` / `.delete(rows)` — schema-checked `external` mutations.
- `client.blobs.put(bytes | Path | AsyncIterator[bytes]) -> BlobRef` — direct streaming upload returning a 52-byte content-addressed `BlobRef` ready to embed in `external` rows.
- `client.blobs.sign_url(blob_ref, *, ttl=600) -> str` — returns an opaque, Range-capable playback URL.
- `client.actor("name")` — direct RPC to warm actors.
- `client.secret("NAME")` — opt-in runtime secret fetch for explicitly granted apps.
- `client.subscribe(...)` — optional hook consuming changefeeds when [real-time streaming](realtime-streaming.md) is enabled.

### 3. Direct blob ingress and blind media tickets

- **Direct `blobs.put`**:
  - Locally: streams straight to the store's immutable blob writer and registers short-TTL pending protection so GC cannot reclaim the blob before its referencing `external` row commits.
  - Hosted: reuses Tensorlane's direct-upload architecture ([runtime.md](../runtime.md#uploads)) — issues a scoped presigned PUT / multipart grant directly to object storage (or a data node), then registers the verified hash and length with the coordinator in a small metadata call. **Payload bytes never transit the hosted coordinator.**
- **Blind media playback (`blobs.sign_url`)**:
  - Generalizes the random ticket engine in [media.rs](../../crates/tl-server/src/session/ui/media.rs).
  - Tickets are opaque random tokens scoped to one blob and short TTL, serving HTTP `206 Partial Content` Range requests directly from disk or R2 with zero file copying.
  - Because tickets contain no filenames, table names, or model metadata, blind MOS and A/B listening tests cannot leak model identities in browser DevTools.

### 4. Tier 1: Static views (`views/*.html` + `/tl.js`)

- Any repo may include `views/*.html` (or open an ephemeral scratch file with `tl ui --view path/to/file.html`).
- Workbench exposes a **Views** switcher alongside Graph/Data/SQL, rendering the view in a sandboxed iframe/origin and providing a minimal `/tl.js` browser client (`tl.sql`, `tl.media`, `tl.subscribe`, and explicitly gated `tl.table(...).upsert` / `tl.run` when the caller holds `Edit`/`Run`).
- Because `views/*.html` lives in Git, selecting a historical commit in Workbench opens the view version that matches that commit's schema.

### 5. Tier 2: App manifest and least-privilege grants

Optional `[app.<name>]` declarations in `tl.toml` (validated statically by `tl check` so table/actor typos fail offline):

```toml
[app.mos_rater]
entry = "apps/mos_rater/app.py"
read = ["graph/synthesis.tlane:takes"]
write = ["graph/mos.tlane:ratings"]
actors = []
secrets = []
```

- Mint scoped credentials via `tl auth token create --app mos_rater` (extending `identity/share.rs`).
- Every API request checks the token's exact allowlist at the server boundary. An app granted `read = ["synthesis.tlane:takes"]` and `write = ["mos.tlane:ratings"]` cannot query any other table, cannot read Workbench admin state, cannot trigger GC or branch deletion, and cannot access raw storage credentials.
- External apps (hosted outside `tl server`) use the exact same `TL_APP_TOKEN` minted for an `[app.<name>]` declaration.

## Workbench (`tl ui`) integration

Integrates into the existing frame ([frame.js](../../ui/workbench/shell/frame.js)) without duplicating Grid/SQL/Graph controls:

- **Run workspace — `Views` tab** (alongside `Graph | Code | Data`):
  - Lists `views/*.html` present in the selected commit (plus any `--view <path>` scratch file) and renders the selected view inside a sandboxed iframe bound to the active branch and commit.
  - Includes **Pop out** (standalone tab), **Reload**, and **Copy share link** buttons.
- **Activity bar — `Apps` view**:
  - Lists declared `[app.<name>]` services and active external App Tokens with their granted scopes (`read`, `write`, `actors`, `secrets`).
  - Provides **Start / Stop** (local), **Open URL**, **Create / Revoke App Token**, and live request/upload quota readouts.
- **Command Palette (`⌘K`) & Data tab**:
  - Quick-open any view or app, plus a **Copy schema JSON** button (`tl schema --json`) for one-click LLM prompting.

## Security, guardrails, and hot-path invariants

| Risk | Required guardrail |
| --- | --- |
| **CSRF / credential leak from external sites** | Bearer tokens only (no ambient cookies on API endpoints). Explicit CORS `allowed_origins` list; reject `*` with credentials. Public/untrusted browser users talk to the app backend, using direct `tl server` URLs only for short-lived blind `media/<ticket>` playback. |
| **Secret exfiltration** | `secrets` access is empty by default and opt-in per app grant. Prefer wrapping sensitive external-API calls inside a Tensorlane `actor` when an external backend should never see raw keys. |
| **Orphan / unbounded blob uploads** | Per-upload max size + per-app byte quota on `blobs.put`. Unreferenced blobs carry a short pending-protection TTL (e.g., 15–60 min) and are reclaimed automatically by existing GC if never attached to a commit. |
| **Expensive SQL starving cluster** | Per-app query budgets (timeout, max rows/bytes, max concurrent queries) routed to dedicated query pools/nodes in hosted mode. |
| **Coordinator payload bottleneck** | Hosted `blobs.put` uses direct-to-storage presigned grants; coordinator handles control/metadata only. |
| **Core compute/cache regression** | `tl-app` runs entirely off the `tl-plan` / `tl-exec` / worker hot path (0% impact on batch execution or full cache hits). |

## Proposed crate and component changes

- **New crate `tl-app`** (`core`, `api`, `run`, `net`, `store`, `coord`, `server`): scoped HTTP/Arrow/SSE/Blob API, sandboxed static view serving (`views/` + `/tl.js`), local app launcher, and reverse-proxy mount.
- **`tl-api`**: add pure types for `Schema`, `BlobPut`, `BlobSign`, and `AppGrant`.
- **`tl-lang` (`src/config.rs` only)**: parse and statically validate optional `[app.<name>]` sections in `tl.toml`.
- **`tl-store`**: add owner-authorized direct blob write with short-TTL pending protection.
- **`tl-coord`**: add `schema`, `put_blob`, and `sign_blob` owner operations.
- **`tl-node`**: support direct-to-storage blob upload grants in hosted mode.
- **`tl-server`**: add scoped App tokens in `identity/`, generalize `session/ui/media.rs` for `tl-app`, wire new session ops, and mount `/views/*`, `/apps/*`, `/api/*`.
- **`tl-cli` & `tl`**: add `tl schema`, `tl ui --view`, `tl app run/list`, `tl auth token create --app`, and wire `tl-app`.
- **`py/tensorlane` & `ui/workbench`**: add persistent sync/`asyncio` client + `/tl.js` helper + Workbench Views switcher.
- **Untouched**: `tl-core`, `tl-source`, `tl-graph`, `tl-work`, `tl-catalog`, `tl-job`, `tl-plan`, `tl-gc`, `tl-exec`, `tl-sql`, `tl-repo`, `tl-storage`, `tl-net`, `tl-python`, `rs-worker`, `rs-worker-derive`.

## Verification criteria

- **Local & hosted parity**: identical `schema`, `sql`, `blobs.put`, `blobs.sign_url`, and `external` edit behavior over local `host.sock` and hosted TLS.
- **Scope enforcement**: App token rejected on non-granted tables, non-granted `external` writes, non-granted secrets, admin/GC/branch endpoints, and cross-project routes.
- **Blind media test**: `sign_url` response headers and ticket strings contain zero table/model/path metadata; Range seeks work for audio/video; expired tickets return 416/403.
- **Orphan blob GC**: uploading a blob via `blobs.put` without referencing it in an `external` commit is reclaimed cleanly after pending TTL expires, while referenced blobs remain protected.
- **Browser safety**: unallowlisted `Origin` rejected; unauthenticated/cookie-only requests rejected; sandboxed `views/*.html` cannot access Workbench admin token or ungranted origins.
- **End-to-end app fixtures**: automated tests covering (a) static branch-diff view with media Range playback, (b) MOS/adaptive A/B app with concurrent votes and blind playback, and (c) binary audio upload -> `external` append -> downstream `.tlane` run.
