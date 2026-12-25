## Dependency boundaries

The server can invoke the project directly. A session must not reach
the scheduler, manufacture an accepted event or open a SQL engine.

```compile_fail,E0616
fn bypass<C: tl_store::Catalog, D: tl_job::Dispatch>(owner: &tl_coord::Coordinator<C, D>) {
    let _ = &owner.workers;
}
```

```compile_fail,E0308
fn bypass(journal: &impl tl_coord::RunJournal, event: tl_job::JobEvent) {
    let _ = journal.record(&[event]);
}
```

```compile_fail,E0432
use tl_sql::Engine;
```

```compile_fail,E0432
use tl_exec::WorkerCall;
```

```compile_fail,E0432
use tl_graph::Compilation;
```

```compile_fail,E0432
use tl_source::Vfs;
```
