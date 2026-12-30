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

/** The JavaScript SDK (sdks/js/), which the owner serves beside the Workbench, with its own declarations. */
declare module '*/sdk/index.js' {
  type Sdk = typeof import('../../sdks/js/index.js')
  export const connect: Sdk['connect'], server: Sdk['server'], Wire: Sdk['Wire'], FileRef: Sdk['FileRef']
  export const Project: Sdk['Project'], Server: Sdk['Server']
  export const NotFound: Sdk['NotFound'], PlanStale: Sdk['PlanStale'], PermissionDenied: Sdk['PermissionDenied']
  export const TensorlaneError: Sdk['TensorlaneError'], ConnectionLost: Sdk['ConnectionLost'], VersionGone: Sdk['VersionGone']
}
