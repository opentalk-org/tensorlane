## Dependency boundaries

Planning receives facts as values. It cannot open source snapshots or assign jobs.

```compile_fail,E0432
use tl_source::Vfs;
```

```compile_fail,E0432
use tl_job::JobAssignment;
```

Only binding can construct a KEEP rule after checking both call signatures.

```compile_fail,E0639
use tl_plan::CacheRule;
let _ = CacheRule::Keep { node: Default::default(), base: Default::default(), wildcard: false };
```
