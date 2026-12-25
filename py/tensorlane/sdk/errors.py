"""Failures as every SDK names them (docs/sdk.md, Errors)."""


class TensorlaneError(RuntimeError):
    """`code` and, where known, `table`, `column`, `operation` and `run`.
    `may_have_happened` marks a change or a call that was cut off."""

    code = table = column = operation = run = None
    may_have_happened = False

    def __init__(self, message, **about):
        super().__init__(message)
        self.message = message
        self.__dict__.update(about)


class DefinitionError(TensorlaneError):
    pass


class SchemaError(TensorlaneError):
    pass


class PlanningError(TensorlaneError):
    pass


class PermissionDenied(TensorlaneError, PermissionError):
    pass


class NotFound(TensorlaneError):
    pass


class PlanStale(TensorlaneError):
    pass


class VersionGone(TensorlaneError):
    pass


class RateLimited(TensorlaneError):
    """`retry_after_ms` says when to try again."""


class ExecutionError(TensorlaneError):
    pass


class ActorError(ExecutionError):
    """What an actor's method raised. `type` is the exception's own name."""


class ConnectionLost(TensorlaneError, ConnectionError):
    """No answer."""


BY_CODE = {
    "Definition": DefinitionError, "Schema": SchemaError, "Planning": PlanningError,
    "PermissionDenied": PermissionDenied, "NotFound": NotFound, "PlanStale": PlanStale,
    "VersionGone": VersionGone, "RateLimited": RateLimited,
}


def failure(fault):
    fault = dict(fault)
    return BY_CODE.get(fault.get("code"), ExecutionError)(fault.pop("message"), **fault)
