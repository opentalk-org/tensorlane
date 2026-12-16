## Dependency boundaries

Source checking has no run, work or worker dependencies.

```compile_fail,E0432
use tl_core::JobEvent;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```

```compile_fail,E0432
use tl_run::GitRun;
```

```compile_fail,E0432
use tl_work::StageWork;
```
