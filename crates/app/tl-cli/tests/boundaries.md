## Dependency boundaries

A local project is an engine in this process and a remote one is a server over HTTP. There is no way around either.

```compile_fail,E0432
use tl_net::Session;
```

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
use tl_job::Dispatch;
```

```compile_fail,E0432
use tl_gc::ActiveRuns;
```

```compile_fail,E0432
use tl_plan::ExecutionPlan;
```

```compile_fail,E0432
use tl_exec::WorkerCall;
```

```compile_fail,E0432
use tl_mesh::Mesh;
```

```compile_fail,E0432
use tl_gateway::config_from_env;
```

```compile_fail,E0432
use tl_cli::Session;
```

```compile_fail,E0432
use tl_cli::CopyPack;
```

Only what `tl` needs is public.

```compile_fail,E0603
use tl_cli::place;
```
