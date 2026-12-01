# Actors and futures

## Creation and validation

`Project.actor(name, op, idle="10m")` returns an `Actor` without starting its execution. It validates the name and checks stored table kind, so construction can contact the runtime. The op must wrap a class. `batch`, `by`, explicit `stream`, and `concurrency > 1` are rejected. Public generator/async-generator methods and class definitions of `stop`, `__enter__`, or `__exit__` are rejected. A table with the same name that is not an actor log is rejected; an already registered local table handle also conflicts.

`idle` is `None` or a string matching a nonnegative decimal number followed by `s`, `m`, or `h`. There are no spaces or days in that parser. `None` disables idle stopping. The value changes lifetime, not cache identity.

## Calls

`actor.method(*args, **kwargs)` is constructed by attribute access to a public callable on the wrapped class. Unknown/private names raise `AttributeError`. Arguments are bound against the method signature; ordinary instance methods omit `self`, while static/class methods use their bound signatures.

Calling encodes arguments, uploads path arguments where needed, and opens the actor link on first use. It then returns `Future`. This includes serialization and connection work; “returns a future” does not mean no work can block before return. Calls of one method travel in batches of up to 4,096 (`ActorCall` with one row per call), sent when full, when another method is called, when a result or `stop` needs them, and otherwise 1 ms after the batch's first call; an actor with `resume=`, or a method without arguments or with `*args`, `**kwargs` or keyword-only parameters, sends each call alone. The native link limits unanswered sends to 64 and also applies a 64 MiB retained-argument budget (one oversized call can proceed when nothing is held). Both can apply backpressure.

Calls are sequenced in an actor log (method, args, reply or error), with no replay or rewind. A restart loads the last `resume=` checkpoint, or initializes fresh when there is none; calls answered after that checkpoint lose their effect. When the process dies, calls in flight raise at once and later calls work. `stop()` raises when calls answered since the last checkpoint would be lost.

Only one driving handle is accepted for an active actor by the actor ownership path. This is distinct from multiple consumers reading its committed log through SQL. A multi-rank actor runs each call on all ranks; rank zero replies.

## Future.result

`Future.result(timeout=None)` waits through the native reply, decodes the returned record, resolves blobs to local paths, and caches a successful Python result on that future. A timeout raises `TimeoutError` while leaving the call active. Successful repeated calls return the cached value.

A raised method reply is reconstructed from a serialized exception when possible; otherwise it becomes `RuntimeError` containing the recorded type, message, and traceback. Raised replies do not set the Python future's successful-result cache. Exceptions in a stateful method do not imply rollback of the instance's prior mutations.

## Stop and context management

`Actor.stop()` calls native stop if a link has been opened. An unopened actor is a no-op. The stop path drains prior calls and releases execution; a later call can restart from recorded state. `__enter__` returns the same handle, and `__exit__` calls `stop()` without suppressing the body's exception.

Idle stopping frees execution without discarding the call log. Actor logs remain data readable by other nodes at their selected committed version. Actor calls do not provide atomic transactions with external tools or services.

