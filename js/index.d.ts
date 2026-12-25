/** Answers keep the field names of the API, so they are in snake_case. */

/** Integers beyond 2^53 are `bigint`. Stored files are a `FileRef`. */
export type Value = null | boolean | number | bigint | string | Uint8Array | FileRef | Value[] | { [field: string]: Value }
export type Row = Record<string, any>
/** Values for `?` in order, or for `:name`. */
export type Parameters = readonly Parameter[] | Record<string, Parameter>
export type Parameter = null | boolean | number | bigint | string
/** A branch, a tag or a commit. */
export interface At { at?: string }
/** Code that a plan froze. */
export interface Source { Proposed: [object, object] }
/** The files on disk, which need not compile. */
export interface Checkout { checkout: true }
/** Which source to read. */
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
export interface Server {
  projects(options?: { fingerprints?: string[] }): Promise<{ name: string; branch: string; state: string; [more: string]: any }[]>
  project(name: string, options?: { branch?: string; commit?: string }): Project
  /** Only a window has the rest. `pending` projects are not indexed yet: ask again. */
  search(query: string): Promise<{ results: any[]; matches: number; projects: number; pending: number; failed: { project: string; error: string }[] }>
  dependencies(): Promise<{ projects: any[]; edges: any[] }>
  impact(project: string): Promise<{ upstream: string; projects: any[] }>
  screen: {
    tabs(): Promise<{ tab: string; person: string; focused_s: number; [more: string]: any }[]>
    state(options?: { tab?: string; full?: boolean }): Promise<any>
    show(target: string | { page: string; [option: string]: any }, options?: { tab?: string; [option: string]: any }): Promise<any>
  }
}

export interface Project {
  /** Rows as they arrive. Nothing is asked before they are read. */
  sql<T = Row>(statement: string, parameters?: Parameters | null, options?: At & Signal): Rows<T>
  /** SQL over one version, or one block of a table. `snapshot` describes the version's tables once rows arrive. */
  inspect<T = Row>(statement: string, read: { commit: string; live?: boolean; block?: number | null; position?: number | null } & Signal): Rows<T> & { snapshot: any }
  table<T = Row>(address: string): Table<T>
  files: Files
  schema(options?: At): Promise<Schema>
  /** What the token may do here, such as `["read", "run"]`. */
  permissions(): Promise<string[]>
  /** Calls of one actor keep its state until it is closed. */
  actor(name: string, options?: { at?: string; commit?: string }): Actor

  plan(target: Target, options?: RunOptions): Promise<Plan>
  /** What a run of each file would do. `source` is the planned code, which `code` and `changes` read as a version. */
  planFiles(options?: { commit?: string }): Promise<{ source: Source; hosted: boolean; fingerprint: string | null; plans: { file: string; summary?: Plan; error?: string }[] }>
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
    failed(options?: { after?: [string, string] | null; prefix?: string }): Promise<{ latest: FailedRun | null; entries: FailedRun[]; next: [string, string] | null }>
  }

  code: {
    files(options?: Revision): Promise<string[]>
    read(path: string, options?: Revision): Promise<string>
    check(options?: Revision): Promise<{ path: string; diagnostics: { message: string; range?: object; severity?: number }[] }[]>
    /** Edits that format the file, as a language server gives them. */
    format(path: string, options?: Revision): Promise<object[]>
    /** Source text with a type for the rows of each `type` in the project. */
    types(language: 'python' | 'typescript' | 'rust', options?: Revision): Promise<string>
    /** Requests of the language server protocol, answered together. */
    editor(requests: { path: string; method: string; params: object }[], options?: Revision & Signal): Promise<{ result?: any; error?: string }[]>
    ask(method: string, path: string, params: object, options?: Revision): Promise<any>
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
  tags(options?: { after?: string | null }): Promise<{ version: string; entries: { name: string; commit: string; run_id: string; created_at: number }[] }>
  tag(name: string, run: Run): Promise<null>
  untag(name: string): Promise<null>
  /** Keeps a table or a whole commit from being cleaned up. */
  pin(what: string, options?: { at?: string | null }): Promise<{ id: string; commit: string; path: string }>
  pins(): Promise<{ Pin: { id: string; commit: string; path: string } }[]>
  unpin(id: string): Promise<null>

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
    /** What was or would be freed. With the `stamp` of a dry run it goes on only if nothing changed since. */
    collect(options?: { dryRun?: boolean; drop?: string | null; policy?: Record<string, any> | null; stamp?: number | null }): Promise<Record<string, any>>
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
    list(options?: Revision): Promise<App[]>
    /** The paths of its HTML pages. `db.code.read` reads one. */
    views(options?: Revision): Promise<string[]>
    /** The port at the project's address where its page answers. A failure carries `output`, the end of what it printed. */
    start(name: string): Promise<number>
    stop(name: string): Promise<void>
    /** Its port, or null while it does not run. */
    status(name: string): Promise<number | null>
  }
}

/** A preset such as `"nightly"`, or tables such as `"a.tlane:x"`. */
export type Target = string | string[]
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
  rows(options?: At & Signal & { where?: string; params?: Parameters; sort?: string; columns?: string[]; limit?: number; after?: any }): Promise<{ rows: T[]; columns: Column[]; next: any }>
  append(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
  upsert(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
  /** By key. */
  delete(rows: Partial<T> | Partial<T>[], options?: EditOptions): Promise<Edited>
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
  retry(options?: { onlyErrors?: boolean; filter?: string | null; workers?: number | null }): Promise<Run>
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
export class ExecutionError extends TensorlaneError {}
/** No answer. */
export class ConnectionLost extends TensorlaneError {}
/** What an actor's method raised. */
export class ActorError extends TensorlaneError { type: string; traceback?: string }
export function failure(about: { code: string; message: string }): TensorlaneError
