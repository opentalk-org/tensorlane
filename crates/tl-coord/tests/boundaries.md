## Dependency boundaries

```compile_fail,E0432
use tl_net::PeerTicket;
```

```compile_fail,E0432
use tl_store::PublicationStore;
```

```compile_fail,E0432
use tl_gc::RetentionPolicy;
```

```compile_fail,E0432
use tl_sql::Engine;
```
