## Dependency boundaries

Planning receives facts as values. It cannot open source snapshots or assign jobs.

```compile_fail,E0432
use tl_source::Vfs;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```
