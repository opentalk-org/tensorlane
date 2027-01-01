// JSDoc type definitions for Tensorlane Workbench state and `tl-server` /
// `tl-coord` JSON payloads. Checked statically via `tsc --noEmit` (`ui/tsconfig.json`).

/**
 * @typedef {{
 *   name: string,
 *   commit?: string,
 *   updated_at?: number,
 * }} BranchRef
 */

/**
 * @typedef {{
 *   run: string,
 *   state: string | Record<string, any>,
 *   completed_rows?: number,
 *   failed_rows?: number,
 *   prefetched_rows?: number,
 * }} RunProgress
 */

/**
 * @typedef {{
 *   state: 'Running' | 'Done' | 'Reused' | 'Failed',
 *   calls: number,
 *   rows_sealed: number,
 * }} LiveOpState
 */

/**
 * @typedef {{
 *   sequence: number,
 *   call?: string,
 *   worker?: string,
 *   attempts?: number,
 *   rows: Array<[string, string]>,
 * }} RunFailure
 */

/**
 * @typedef {{
 *   progress?: RunProgress,
 *   run_message?: string,
 *   plan_hash?: string,
 *   branch?: string,
 *   cached?: number,
 *   leases?: number,
 *   workers?: Record<string, number>,
 *   error?: string | Record<string, any>,
 *   failures?: Record<string, RunFailure[]>,
 *   live?: {
 *     completed_stages?: number,
 *     pending_stages?: number,
 *     stalled?: boolean,
 *     rows_per_s_5m?: number,
 *     elapsed_ms?: number,
 *     stage_eta_s?: number,
 *     ops?: Record<string, LiveOpState>,
 *     nodes?: Record<string, WorkerNodeInfo>,
 *   },
 * }} RunObservation
 */

/**
 * @typedef {{
 *   slots?: number,
 *   available?: number,
 *   cpu_millis?: number,
 *   ram_bytes?: number,
 *   gpu_millis?: number,
 *   disk_bytes?: number,
 *   labels?: string[],
 *   usage?: {
 *     cpu_time_us?: number,
 *     throttled_us?: number,
 *     rss_bytes?: number,
 *     build_cache?: Record<string, any>,
 *   },
 * }} WorkerNodeInfo
 */

/**
 * @typedef {{
 *   execution_slots?: number,
 *   available_slots?: number,
 *   nodes?: Record<string, WorkerNodeInfo>,
 *   health?: Record<string, any>,
 * }} ResourcesSnapshot
 */

/**
 * @typedef {{
 *   id: string,
 *   name: string,
 *   binding?: string,
 *   kind: string,
 *   runtime?: string,
 *   shape?: string,
 *   invocation?: string,
 *   args?: Array<{ name: string, value: string }>,
 *   constructor?: Array<{ name: string, value: string }>,
 *   actor?: boolean,
 *   keep?: string | null,
 *   path?: string,
 *   line?: number,
 *   range?: { start: { line: number, character: number }, end: { line: number, character: number } },
 *   tables?: string[],
 *   inputs?: Array<{ id: string, slot?: string, column?: string, port?: string, ordinal?: number }>,
 *   source?: { file: string, line: number } | null,
 *   status?: string | null,
 *   rows?: number,
 *   slice_target?: string,
 *   steps?: number,
 *   methods?: string[],
 *   plan?: { state: string, reasons: string[], pending?: number } | null,
 *   live?: { calls: number, rows: number, active?: boolean } | null,
 *   evicted?: { at?: number, column?: string } | null,
 *   spread?: { calls: string[], views?: string[], inputs?: Array<{ id: string, slot?: string, column?: string, port?: string, ordinal?: number }> },
 *   spreadCount?: number,
 *   spreadCalls?: string[],
 * }} GraphNode
 */

/**
 * @typedef {{
 *   name: string,
 *   file?: string,
 *   node: string,
 *   row: { node: string, port?: string },
 *   producers?: Record<string, { node: string, port?: string }>,
 *   schema?: Array<{ name: string, type: string, key?: boolean }>,
 *   fields?: Record<string, { start: { line: number, character: number }, end: { line: number, character: number } }>,
 *   range?: { start: { line: number, character: number }, end: { line: number, character: number } },
 *   temp?: boolean,
 *   stored?: boolean,
 *   external?: boolean,
 *   rows?: number,
 *   columns?: Array<{ name: string, type: string }>,
 *   dep?: Record<string, any>,
 *   evicted?: { at?: number, column?: string } | null,
 *   binding?: string,
 *   declaredIn?: string,
 *   outer?: { file?: string, range?: { start: { line: number, character: number } } },
 *   expansion?: Array<{ function: string, call: any, body: any }>,
 *   loop?: string,
 *   loops?: Array<{ key: string, kind: string, label: string, node: any }>,
 *   exports?: string[],
 * }} TableInfo
 */

/**
 * @typedef {{
 *   path: string,
 *   text: string | null,
 *   semantic?: number[],
 *   symbols?: any[],
 * }} SourceFile
 */

/**
 * @typedef {{
 *   file: string,
 *   error?: string,
 *   summary?: {
 *     plan_hash?: string,
 *     stages: Array<{ name: string }>,
 *     nodes: Array<{ name: string, state: string, reasons: string[], outputs: string[], pending?: number }>,
 *     est_worker_s?: number,
 *     est_usd?: number,
 *   },
 * }} PlanEntry
 */

/**
 * @typedef {{
 *   project?: string,
 *   branch: string,
 *   commit: string | null,
 *   head: string | null,
 *   git_sha?: string | null,
 *   run_id?: string | null,
 *   branches?: Array<string | BranchRef>,
 *   resources?: ResourcesSnapshot,
 *   run?: RunObservation | null,
 *   evicted?: any[] | null,
 *   can_collect?: boolean,
 *   can_manage?: boolean,
 *   can_edit?: boolean,
 *   can_run?: boolean,
 *   mode?: 'history' | 'plan' | 'live',
 *   checkout?: boolean,
 *   hosted?: boolean,
 *   fingerprint?: string | null,
 *   replanError?: string,
 *   source?: any,
 *   plans?: PlanEntry[],
 *   files: SourceFile[],
 *   legend: string[],
 *   tables: TableInfo[],
 *   nodes: GraphNode[],
 *   deps?: Record<string, { git?: string, rev?: string, sha?: string }>,
 *   presets?: string[],
 * }} WorkbenchData
 */

/**
 * @typedef {{
 *   side: number,
 *   runs: number,
 *   bottom: number,
 *   inspector: number,
 *   sideOpen: boolean,
 *   sideNarrow: boolean,
 *   minimap: boolean,
 *   bottomOpen: boolean,
 *   drawer: 'info' | 'logs' | 'errors' | 'calls',
 *   inlay: boolean,
 * }} LayoutPrefs
 */

/**
 * @typedef {{
 *   node?: string,
 *   table?: string,
 *   column?: string,
 *   row?: Record<string, any>,
 *   open?: boolean,
 *   trace?: boolean,
 * }} Selection
 */

/**
 * @typedef {{
 *   status: 'connecting' | 'refreshing' | 'ready' | 'error',
 *   error: Error | null,
 * }} ConnectionState
 */

/**
 * @typedef {{
 *   project: string | null,
 *   branch: string | null,
 *   run_id: string,
 *   target: string,
 *   debounce_ms: number,
 *   started_at: number,
 * }} ContinuousRunState
 */

/**
 * `output` is the end of what a failed app printed.
 * @typedef {{ status: 'unknown' | 'starting' | 'running' | 'stopped' | 'ended' | 'failed', port: number | null, error?: string, output?: string[] }} AppRun
 */

/**
 * @typedef {{
 *   theme: 'dark' | 'light',
 *   layout: LayoutPrefs,
 *   live: boolean,
 *   conn: ConnectionState,
 *   data: WorkbenchData | null,
 *   branch: string | null,
 *   commit: string | null,
 *   view: string,
 *   tab: string,
 *   files: string[],
 *   tables: string[],
 *   pages: string[],
 *   apps: Record<string, AppRun>,
 *   table: string | null,
 *   sql: number | false,
 *   queries: number[],
 *   flash: { path: string, line: number, end?: number } | null,
 *   changes: { a?: string | null, b?: string | null, file?: string | null, target?: string | null, mode?: 'try' | 'watch' } | null,
 *   seed: { sql: string, run: boolean, id: number, table: string | null, at: number } | null,
 *   sel: Selection,
 *   run: RunObservation | null,
 *   picked: { target: string, shown: string | null } | null,
 *   continuous: Record<string, ContinuousRunState>,
 *   again: boolean,
 *   local: { fingerprint: string, head: string | null } | null,
 * }} WorkbenchState
 */

export {}
