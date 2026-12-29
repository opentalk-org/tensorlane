## Dependency boundaries

Planning receives facts as values. It cannot open the store or dispatch work.

```compile_fail,E0432
use tl_storage::ObjectStorage;
```

```compile_fail,E0432
use tl_mesh::Mesh;
```

Only binding can construct a KEEP rule after checking both call signatures.

```compile_fail,E0639
use tl_plan::CacheRule;
let _ = CacheRule::Keep { node: Default::default(), base: Default::default(), wildcard: false };
```
