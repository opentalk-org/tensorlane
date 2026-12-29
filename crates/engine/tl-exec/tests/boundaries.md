## Dependency boundaries

Execution cannot name a store, another engine crate or the worker runtime.

```compile_fail,E0432
use tl_tables::TableReader;
```

```compile_fail,E0432
use tl_sql::Engine;
```

```compile_fail,E0432
use tl_mesh::Peer;
```

```compile_fail,E0432
use tl_plan::Plan;
```
