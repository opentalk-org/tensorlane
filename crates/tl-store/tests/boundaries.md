## Dependency boundaries

```compile_fail,E0432
use tl_job::JobAssignment;
```

```compile_fail,E0432
use tl_plan::ExecutionPlan;
```

```compile_fail,E0432
use tl_gc::RetentionPolicy;
```
