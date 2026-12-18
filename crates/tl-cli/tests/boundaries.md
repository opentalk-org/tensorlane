## Dependency boundaries

```compile_fail,E0432
use tl_store::Catalog;
```

```compile_fail,E0432
use tl_coord::Project;
```

```compile_fail,E0432
use tl_node::WorkerPool;
```

```compile_fail,E0432
use tl_server::Registry;
```

```compile_fail,E0432
use tl_job::Dispatch;
```

```compile_fail,E0432
use tl_exec::WorkerCall;
```

```compile_fail,E0432
use tl_gc::RetentionPolicy;
```

```compile_fail,E0432
use tl_graph::Compilation;
```

```compile_fail,E0432
use tl_plan::ExecutionPlan;
```
