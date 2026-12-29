// Type declarations for vendored browser runtimes and newer Web APIs.
interface CSSHighlights {
  has(name: string): boolean
  get(name: string): Set<Range> | undefined
  set(name: string, value: Set<Range>): void
}

interface HighlightConstructor {
  new (...ranges: Range[]): Set<Range>
}

declare var Highlight: HighlightConstructor
declare namespace CSS {
  const highlights: CSSHighlights | undefined
}

interface Window {
  ELK?: any
}

interface DedicatedWorkerGlobalScope {
  ELK?: any
}

interface JSON {
  parse(text: string, reviver?: (this: any, key: string, value: any, context?: { source?: string }) => any): any
}

/** The JavaScript SDK (sdks/js/), which the owner serves beside the Workbench. */
declare module '*/sdk/index.js' {
  export const Project: any, Server: any, Wire: any, FileRef: any, connect: any, server: any
  export const NotFound: any, PlanStale: any, PermissionDenied: any, TensorlaneError: any, ConnectionLost: any, VersionGone: any
}
