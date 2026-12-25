## Dependency boundaries

```compile_fail,E0432
use tl_store::ArtifactReader;
```

```compile_fail,E0432
use tl_sql::Engine;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```
