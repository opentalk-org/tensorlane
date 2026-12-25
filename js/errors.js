// Failures as every SDK names them (docs/sdk.md, Errors).

/** `code`, `message` and, where known, `table`, `column`, `operation` and `run`.
    `mayHaveHappened` marks a change or a call that was cut off. */
export class TensorlaneError extends Error {
  constructor(message, about = {}) {
    super(message)
    this.name = new.target.name
    Object.assign(this, { mayHaveHappened: false }, about)
  }
}
export class DefinitionError extends TensorlaneError {}
export class SchemaError extends TensorlaneError {}
export class PlanningError extends TensorlaneError {}
export class PermissionDenied extends TensorlaneError {}
export class NotFound extends TensorlaneError {}
export class PlanStale extends TensorlaneError {}
export class VersionGone extends TensorlaneError {}
/** `retryAfterMs` says when to try again. */
export class RateLimited extends TensorlaneError {}
export class ExecutionError extends TensorlaneError {}
/** No answer. */
export class ConnectionLost extends TensorlaneError {}

const BY_CODE = {
  Definition: DefinitionError, Schema: SchemaError, Planning: PlanningError, PermissionDenied, NotFound,
  PlanStale, VersionGone, RateLimited,
}

export function failure({ message, retry_after_ms, ...about }) {
  if (retry_after_ms !== undefined) about.retryAfterMs = retry_after_ms
  return new (BY_CODE[about.code] ?? ExecutionError)(message, about)
}
