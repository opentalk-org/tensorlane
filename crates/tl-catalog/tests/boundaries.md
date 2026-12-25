## Dependency boundaries

```compile_fail,E0432
use tl_store::PublicationStore;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```

```compile_fail,E0432
use tl_plan::PlanRequest;
```
