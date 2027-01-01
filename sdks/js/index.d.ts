/** Answers keep the field names of the API, so they are in snake_case. */

/** Integers beyond 2^53 are `bigint`. Stored files are a `FileRef`. */
export type Value = null | boolean | number | bigint | string | Uint8Array | FileRef | Value[] | { [field: string]: Value }
export type Row = Record<string, any>
/** Values for `?` in order, or for `:name`. */
export type Parameters = readonly Parameter[] | Record<string, Parameter>
export type Parameter = null | boolean | number | bigint | string | Date
/** A branch, a tag or a commit. */
export interface At { at?: string }
/** Code that a plan froze. */
export interface Source { Proposed: [object, object] }
/** The files on disk, which need not compile. */
export interface Checkout { checkout: true }
/** Which source to read. `'Checkout'` is the same as `{ checkout: true }`, as the `source` of a plan says it. */
export interface Revision { at?: string | Source | Checkout }
export interface Signal { signal?: AbortSignal }

export interface Options {
  /** Without one, a local project allows everything. */
  token?: string
  /** The branch of every call that names none. */
  branch?: string
  /** The version that reads without `at` see, instead of the branch's newest. */
  commit?: string
  project?: string
  /** A private trust root, in Node. */
  ca?: string | Uint8Array
}
export function connect(address?: string, options?: Options): Project
export function connect(options: Options): Project

/** A hosted server, or a window over a folder of projects (`tl ui --scan`), at its address without a project. */
export function server(address?: string, options?: { token?: string; /** One per project of a hosted server. */ tokens?: string[]; ca?: string | Uint8Array }): Server
/** The same for whoever enters without a token. `TL_TOKEN` is not read. */
export function anonymous(address?: string, options?: { ca?: string | Uint8Array }): Server
export interface Server {
  projects(options?: { fingerprints?: string[] }): Promise<{ name: string; branch: string; state: string; [more: string]: any }[]>
  project(name: string, options?: { branch?: string; commit?: string }): Project
  /** Only a window has the rest. Several tokens are asked in turn, and their answers are one. `pending` projects are not indexed yet: ask again. */
  search(query: string): Promise<{ results: any[]; matches: number; projects: number; pending: number; failed: { project: string; error: string }[] }>
  dependencies(): Promise<{ projects: any[]; edges: any[] }>
  impact(project: string): Promise<{ upstream: string; projects: any[] }>
  screen: {
    tabs(): Promise<{ tab: string; person: string; focused_s: number; [more: string]: any }[]>
    state(options?: { tab?: string; full?: boolean }): Promise<any>
    /** Open a target, a page or both, as `tl ui show` does. */
    show(target: string | Show, options?: Show & { tab?: string }): Promise<any>
    /** One request to the window itself. `page` takes HTML. */
    window(route: 'tabs' | 'ask' | 'page', body: object | string): Promise<any>
  }
}

/** What a tab is asked to show. Names are those of `tl ui show`. */
export interface Show {
  target?: string
  page?: 'graph' | 'app' | 'apps' | 'views' | 'view' | 'sql' | 'changes' | 'plan' | 'history' | 'fleet' | 'storage' | 'projects' | 'errors' | 'logs'
  project?: string
  branch?: string
  /** A run, commit or git ID or the start of one, a branch, a tag, `latest`, `local` or `parent`. */
  run?: string
  /** Of a table. `row` is an `_id` or `_pos`, and `trace` shows its lineage. */
  where?: string
  sort?: string
  desc?: boolean
  row?: string
  trace?: boolean
  app?: string
  /** A page of HTML by the number that the window gave it, and the title of its tab. */
  html?: number
  title?: string
  /** With the page `view`: `views/<name>.html`, also without `views/`. */
  view?: string
  /** With the page `sql`: read at the shown commit. */
  sql?: string
  /** With the page `changes`: nothing for the shown run or the local changes, one run to compare with its parent, or two.
      The first of two can also be `none`, before the first run, or `parent` of the second. */
  changes?: string[]
  /** With the page `plan`. Default: `run`. */
  plan_mode?: 'run' | 'try' | 'watch'
  /** With the page `changes` or `plan`: the full diff of every changed file. */
  all_files?: boolean
  layout?: 'list' | 'graph'
  /** The drawer below the pipeline, also beside a pipeline page or target. */
  drawer?: 'info' | 'logs' | 'errors' | 'calls'
  /** In the drawer: one operation, by its name or a table that it writes. */
  op?: string
  stream?: 'stdout' | 'stderr' | 'stdout+stderr'
  /** Words to find in the drawer or the history. */
  filter?: string
}

export interface Project {
  /** The same project with another branch for every call without one. */
  on(branch: string): Project
  /** Rows as they arrive. Nothing is asked before they are read. */
  sql<T = Row>(statement: string, parameters?: Parameters | null, options?: At & Signal): Rows<T>
  /** SQL over one version, or one block of a table. `snapshot` describes the version's tables once rows arrive. */
  inspect<T = Row>(statement: string, read: { commit: string; live?: boolean; block?: number | null; position?: number | null; trace?: boolean; trace_column?: string } & Signal): Rows<T> & { snapshot: any }
  table<T = Row>(address: string): Table<T>
  files: Files
  /** A page of the names of a version's tables. `after` is `next` of the page before. */
  snapshotTables(commit: string, options?: { after?: string | null }): Promise<{ run_id: string; names: string[]; next: string | null }>
  schema(options?: At): Promise<Schema>
  /** What the token may do here, such as `["read", "run"]`. */
  permissions(): Promise<string[]>
  /** Calls of one actor keep its state until it is closed. */
  actor(name: string, options?: { at?: string; commit?: string }): Actor

  plan(target: Target, options?: RunOptions & Signal): Promise<Plan>
  /** What a run of each file would do. `source` is the planned code, which `code` and `changes` read as a version.
      With `sourceOnly` nothing is planned, and that code need not compile. */
  planFiles(options?: { commit?: string; sourceOnly?: boolean }): Promise<{ source: Source | string; hosted: boolean; fingerprint: string | null; plans: { file: string; summary?: Plan; error?: string }[] }>
  planFingerprint(): Promise<{ fixed: boolean; fingerprint: string | null; head: string | null; local: boolean | null }>
  run(target: Target, options?: RunOptions & {
    message?: string
    /** Refuse to run when this plan is no longer what would run. */
    plan?: Plan | string
    /** Run again whenever an input changes, until it is cancelled. */
    continuous?: boolean
    debounceMs?: number
    /** End a continuous run after this long without a change. */
    idleTtlS?: number
    /** Compute only this many first rows of each target, into `try/<branch>`, which replaces the previous try. */
    tryRows?: number
  }): Promise<Run>
  runs: {
    get(run: string): Promise<Run>
    latest(): Promise<Run>
    /** A handle on a run that something else told of, as the API describes it. Nothing is asked. */
    of(info: object): Run
    /** A run, or the latest, once it ends or `timeoutMs` is over. A failed one is no error here. */
    wait(run?: string | null, options?: Signal & { timeoutMs?: number | null }): Promise<Run>
    /** False when it had ended. */
    cancel(run: string): Promise<boolean>
    /** Without a run, the latest that failed. */
    retry(run?: string | null, options?: Retry): Promise<Run>
    failed(options?: { after?: [string, string] | null; prefix?: string }): Promise<{ latest: FailedRun | null; entries: FailedRun[]; next: [string, string] | null }>
  }

  code: {
    files(options?: Revision & Signal): Promise<string[]>
    read(path: string, options?: Revision & Signal): Promise<string>
    check(options?: Revision & Signal): Promise<{ path: string; diagnostics: { message: string; range?: object; severity?: number }[] }[]>
    /** Edits that format the file, as a language server gives them. */
    format(path: string, options?: Revision & Signal): Promise<object[]>
    /** Source text with a type for the rows of each `type` in the project. */
    types(language: 'python' | 'typescript' | 'rust', options?: Revision & Signal): Promise<string>
    /** Requests of the language server protocol, answered together. */
    editor(requests: { path: string; method: string; params: object }[], options?: Revision & Signal): Promise<{ result?: any; error?: string }[]>
    ask(method: string, path: string, params: object, options?: Revision & Signal): Promise<any>
  }

  /** Delete all data of the project. Without `confirm`, its name, and the `preview` it is based on, only say what would go. */
  delete(options?: { confirm?: string; preview?: Removal | string; force?: boolean }): Promise<Removal | null>

  log(options?: At & { limit?: number }): Promise<Version[]>
  diff(before: string, after: string): Promise<Record<string, any>[]>
  /** Changed lines and rows. `null` is before everything. */
  changes(before: string | null | Source | Checkout, after?: string | Source | Checkout, options?: { path?: string; oldPath?: string; line?: number }): Promise<any>
  branches(): Promise<{ name: string; commit: string; updated_at: number }[]>
  branches(options: { compare: string }): Promise<BranchComparison[]>
  branch(name: string): {
    delete(): Promise<null>
    reset(to: string): Promise<string>
    fastForward(to: string): Promise<string>
  }
  /** A page of tags. `after` is the `version` of the page before and its last name. */
  tags(options?: { after?: [string, string] | null }): Promise<{ version: string; entries: { name: string; commit: string; run_id: string; created_at: number }[] }>
  tag(name: string, run: Run): Promise<null>
  untag(name: string): Promise<null>
  /** Change exactly the tag that a page of `tags` or a run told of. */
  changeTag(name: string, commit: string, change: { Create: { run: string } } | { Remove: { version: string } }): Promise<null>
  /** Keeps a table or a whole commit from being cleaned up. */
  pin(what: string, options?: { at?: string | null }): Promise<{ id: string; commit: string; path: string }>
  pins(): Promise<{ id: string; commit: string; path: string }[]>
  unpin(id: string): Promise<null>

  /** Copy a table for others to read. All its columns, if none are named. `filter` is a condition in SQL. */
  share(table: string, options?: At & { columns?: string[]; filter?: string | null }): Promise<Shared>
  /** False when there was no such share. */
  revokeShare(shareId: string): Promise<boolean>
  /** Read a branch of another store without copying it. `url` is where the server reaches that store, `remote` what this project calls it. */
  fetch(remote: string, url: string, branch: string, options?: Slice): Promise<Transferred>
  /** Copy a branch of another store into this one. */
  pull(remote: string, url: string, branch: string, options?: Slice): Promise<Transferred>
  /** Copy a branch of this store into another. */
  push(remote: string, url: string, branch: string, options?: Slice): Promise<Transferred>
  /** Keep the refs in object storage or in Postgres. */
  migrateRefs(to: 'object' | 'postgres'): Promise<Migrated>

  health(): Promise<{ store: string; owner_term: number; active_queries: number; active_runs: number }>
  resources(): Promise<Record<string, any>>
  doctor(): Promise<Record<string, any>>
  telemetry(): Promise<Record<string, any>>
  services(): Promise<{ name: string; replicas: number; qps: number; p50_ms: number; p99_ms: number; [more: string]: any }[]>
  service(name: string): { scale(replicas: number): Promise<null>; drain(): Promise<null> }
  storage: {
    usage(): Promise<any>
    evicted(options?: At): Promise<any>
    policy(): Promise<any>
    setPolicy(policy: object): Promise<any>
    /** What was or would be freed. With the `stamp` of a dry run it goes on only if nothing changed since.
        `candidates` adds those of the same dry run. By `mode`, which is 'manual' by default, it takes only what nothing
        uses, with 'auto' also history that the policy gives up, with 'compact' also mostly unused packs, and with
        'full' all of that. `drop` withdraws a table or column instead, and takes no other `mode`. */
    collect(options?: { dryRun?: boolean; drop?: string | null; policy?: Record<string, any> | null; stamp?: number | null; mode?: 'manual' | 'auto' | 'compact' | 'full'; candidates?: boolean }): Promise<Record<string, any>>
    /** Each stored output the policy considers, and why it stays or goes. */
    candidates(): Promise<Record<string, any>[]>
  }
  secrets: {
    list(): Promise<string[]>
    get(name: string): Promise<string>
    set(name: string, value: string): Promise<null>
    remove(name: string): Promise<null>
  }
  tokens: {
    list(): Promise<Token[]>
    /** The secret is shown only here. */
    create(name: string, options?: Grant): Promise<{ token: Token; secret: string }>
    /** By ID, or by name for every token of that name. */
    revoke(token: string): Promise<null>
  }
  apps: {
    list(options?: Revision & Signal): Promise<App[]>
    /** The paths of its HTML pages. `db.code.read` reads one. */
    views(options?: Revision & Signal): Promise<string[]>
    /** The port at the project's address where its page answers. A failure carries `output`, the end of what it printed. */
    start(name: string): Promise<number>
    stop(name: string): Promise<void>
    /** Its port, or null while it does not run. */
    status(name: string): Promise<number | null>
  }
}

/** A copy of one table that others may read. */
export interface Shared { share_id: string; source_commit: string; share_commit: string; /** All, if empty. */ columns: string[]; filter_sql: string | null; created_ms: number }
/** A query over one table that selects rows. */
export interface Slice { slice?: string | null }
/** What `fetch`, `pull` or `push` did. */
export interface Transferred { /** The other store. */ origin: number | bigint; commit: string; /** Git commit behind a version that was fetched, or "". */ git: string; objects_copied: number }
export interface Migrated { from: 'object' | 'postgres'; to: 'object' | 'postgres'; refs_copied: number; commits_mirrored: number }

/** A preset such as `"nightly"`, tables such as `"a.tlane:x"`, or a file of any name. */
export type Target = string | string[] | { File: { path: string; names: string[] } } | { Preset: string }
export interface Retry { onlyErrors?: boolean; filter?: string | null; workers?: number | null }
export interface RunOptions {
  branch?: string
  /** A Git commit, or a version, whose code to use instead of the project's current code. */
  commit?: string
  /** Where a new branch starts. */
  from?: string | null
  cache?: any
  locked?: boolean
}
export interface Plan { plan_hash: string; branch: string; cached: number; targets: string[]; nodes: any[]; stages: any[]; warnings: string[]; refused?: string; [more: string]: any }

export interface Rows<T> extends AsyncIterable<T> {
  /** Known once rows were asked for. */
  columns: Column[] | null
  batches(): AsyncIterable<T[]>
  all(): Promise<T[]>
  first(): Promise<T | null>
  /** The rows as one Arrow table. Needs the package `apache-arrow`. */
  arrow(): Promise<import('apache-arrow').Table>
}
export type ColumnType = string | { List: ColumnType } | { Struct: { name: string; type: ColumnType }[] }
export interface Column { name: string; type: ColumnType }

export interface EditOptions extends Signal { branch?: string; coalesceMs?: number }
export interface Table<T> {
  /** A page of rows. Give `next` as `after` for the following one. */
  rows(options?: At & Signal & { where?: string; params?: Record<string, Parameter>; sort?: string; columns?: string[]; limit?: number; after?: any }): Promise<{ rows: T[]; columns: Column[]; next: any }>
  append(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
  upsert(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
  /** By key. */
  delete(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
  /** `UpsertId` and `DeleteId` name rows by `_id`. */
  edit(action: 'Append' | 'Upsert' | 'Delete' | 'UpsertId' | 'DeleteId', rows: Row | Row[], options?: EditOptions): Promise<Edited>
  /** The rows and code that made a value. `row` is its position, `_pos` in SQL. */
  trace(row: number, options?: At & { column?: string }): Promise<{ commit: string; lineage: Record<string, any>[]; [more: string]: any }>
  /** Each change after the commit `since`, or else from the first one on. */
  watch(options?: Signal & { since?: string; branch?: string }): AsyncGenerator<Change>
}
export interface Edited { commit: string; rows: number }
export interface Change { commit_id: string; parent_commit_id: string | null; table: string; rows_added: number; rows_updated: number; rows_deleted: number; /** Changes were missed: read the table again. */ lagged: boolean }

export class FileRef {
  readonly length: number
  /** Also accepts the text of a `FileRef`. */
  static from(file: FileRef | string): FileRef
  toString(): string
}
export interface Files {
  put(data: Blob | Uint8Array | string | ReadableStream<Uint8Array> | AsyncIterable<Uint8Array>, options?: { ttlS?: number }): Promise<FileRef>
  /** A link that opens this one file for a while. */
  url(file: FileRef | string, options?: { ttlS?: number }): Promise<string>
  read(file: FileRef | string | Uint8Array, options?: { start?: number; end?: number }): Promise<Uint8Array>
  /** The same as a Blob, with the kind of file it is. */
  blob(file: FileRef | string | Uint8Array, options?: { start?: number; end?: number }): Promise<Blob>
}

/** Where a project answers, for a page or proxy that makes the requests itself. */
export interface Place { /** Without a path of the API. `''` is the page's own address. */ url: string; project: string; token?: string | null; branch?: string; fetch: typeof fetch }
/** The requests of a project. `find` is asked again once its owner left. */
export class Wire {
  constructor(find: () => Place | Promise<Place>)
  where(): Promise<Place>
}

/** A project whose requests a page or proxy makes itself. Others open one with `connect`. */
export const Project: new (wire: Wire, branch?: string, commit?: string) => Project
/** The same for what spans projects. `find` is asked for each token. */
export const Server: new (find: (token: string | null) => Omit<Place, 'project'> | Promise<Omit<Place, 'project'>>, tokens: (string | null)[]) => Server

export class Run {
  readonly id: string
  readonly branch: string
  /** As last seen. */
  readonly info: RunInfo
  status(): Promise<RunInfo>
  watch(options?: Signal): AsyncGenerator<RunInfo>
  /** Fails when the run did. After `timeoutMs` it returns a run still going. */
  wait(options?: Signal & { timeoutMs?: number | null }): Promise<RunInfo>
  /** Whether it was still going. */
  cancel(): Promise<boolean>
  retry(options?: Retry): Promise<Run>
  errors(): Promise<Record<string, any[]>>
  logs(): Rows<{ job: string; op: string; worker: string; process: string; stream: string; line: string; time: any }>
}
export interface RunInfo {
  state: 'queued' | 'running' | 'succeeded' | 'partial' | 'failed' | 'cancelled'
  commit: string | null
  completed_rows: number
  failed_rows: number
  branch: string
  git_sha: string
  run_message: string
  plan_hash: string
  cached: number
  failures: Record<string, any[]>
  [more: string]: any
}
export interface FailedRun { run_id: string; status: string; created_at: number; git_sha: string; run_message: string; retry_of?: string; error?: string }

export interface Actor {
  call(method: string, ...args: any[]): Promise<any>
  /** What a method yields. One argument may be an async iterable. */
  stream(method: string, ...args: any[]): AsyncGenerator<any>
  /** One call before it is made. `named` holds arguments after those of `args`, by their names. */
  method(method: string, args?: any[], options?: Signal & { named?: Record<string, any> }): { result(): Promise<any>; stream(): AsyncGenerator<any> }
  close(): Promise<void>
}

export interface Schema {
  branch: string
  commit: string | null
  branches: string[]
  tables: { target: string; external: boolean; columns: { name: string; ty: string; nullable: boolean; is_key: boolean; is_media: boolean }[] }[]
  actors: { target: string; methods: string[] }[]
  apps: App[]
}
export interface Removal { project: string; bytes: number; files: number; runs: number; branches: number; commits: number; active_runs: string[]; consumers: { project: string; alias: string; kind: string }[]; token: string; [more: string]: any }
export interface App { name: string; entry: string | null; read: string[]; write: string[]; actors: string[]; secrets: string[]; allowed_origins: string[] }
export interface Version { commit: string; parent: string | null; branch: string; run_id: string; git_sha: string; run_message: string; status: string; created_at: number; targets: string[]; completed_rows: number; [more: string]: any }
export interface BranchComparison { name: string; head: Version; ahead: number | null; behind: number | null; unrelated: boolean; protected: boolean }

export type Permission = 'read' | 'edit' | 'run' | 'code' | 'call' | 'branches' | 'services' | 'use-secret' | 'read-secret' | 'secrets' | 'storage' | 'workers' | 'screen' | 'delete'
export interface Limits { requests_per_s?: number; rows?: number; bytes?: number; upload_bytes_per_min?: number }
export interface Grant {
  preset?: string
  /** The items of each permission, or `true` for all of them. */
  allow?: Partial<Record<Permission, true | string[]>>
  branches?: string[]
  origins?: string[]
  /** Such as `"30d"`. */
  expires?: string
  limits?: Limits
}
export interface Token { id: string; name: string; access: object; created_at_s: number }

/** `mayHaveHappened` marks a change or a call that was cut off. */
export class TensorlaneError extends Error { mayHaveHappened: boolean; code: string; table?: string; column?: string; operation?: string; run?: string }
export class DefinitionError extends TensorlaneError {}
export class SchemaError extends TensorlaneError {}
export class PlanningError extends TensorlaneError {}
export class PermissionDenied extends TensorlaneError {}
export class NotFound extends TensorlaneError {}
export class PlanStale extends TensorlaneError {}
export class VersionGone extends TensorlaneError {}
export class RateLimited extends TensorlaneError { retryAfterMs?: number }
export class ExecutionError extends TensorlaneError { /** The end of what an app printed that did not start. */ output?: string[] }
/** No answer. */
export class ConnectionLost extends TensorlaneError {}
/** What an actor's method raised. */
export class ActorError extends ExecutionError { type: string }
export function failure(about: { code: string; message: string }): TensorlaneError
