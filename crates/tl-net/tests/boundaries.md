## Dependency boundaries

The caller supplies the peer identity type. Transport has no access to job assignments.

```compile_fail,E0432
use tl_job::JobAssignment;
```
