# Batching

How the node runtime packs the rows of a 1→1 op with `batch=fg.Batch(...)` into worker
calls (design §7). The code is `crates/node/src/batching.rs` (the queue) and
`crates/node/src/execution/stages/misses.rs` (how a table stage uses it).

- **One queue per op and arguments.** Table stages of a job that call the same op with the
  same plain arguments and the same input types share one queue, so rows of several tables
  share batches. Rows with different plain arguments never share a batch: the function gets
  one value for each plain argument.
- **Window.** The queue waits until it holds `4 × max_items` rows or its oldest row has waited
  `max_wait_ms`, then sorts the window by cost and cuts batches of at most `max_items` rows
  and `max_cost` total cost. A row whose cost alone exceeds `max_cost` is a batch of one.
- **Cost.** `cost="col"` reads a numeric argument of the op, or else a column of the table
  (NULL counts 0). `cost=fn` is called as `fn(**row)` by the worker, once per request over
  all its rows, with the row's arguments.
- **In flight.** At most `count × concurrency` batches of one queue are in flight, `count`
  of the worker serving the op (1 for the default worker).
- **Out of memory.** A batch fails as out of memory when the function raises an exception
  whose type is named `OutOfMemoryError` (e.g. `torch.cuda.OutOfMemoryError`) or
  `MemoryError`, or whose message contains "out of memory" (CUDA errors), or when its
  worker process is killed by its cgroup's memory limit (`memory=` in `p.worker`). The
  batch is not sent again whole: the queue splits it in half and sends both halves. These
  splits do not use up `retries`. A single row that runs out of memory gets `retries`
  attempts like any failure, then it is one row of `fg.errors` with its `attempts` and the
  exception's type as `error_type` (`MemoryError` for a `MemoryError`).
- **In flight after out of memory.** Each out-of-memory outcome halves the batches the
  queue keeps in flight (at least 1). Every 8 batches that fit add one back, up to
  `count × concurrency`. This changes placement only.
- **Results.** Packing changes placement only. Cell keys, values and the order of the table
  do not depend on it. Padding inside a batch may change GPU numerics; that is the
  non-determinism of design §4, and keys ignore it.
