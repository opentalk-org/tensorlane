## Dependency boundaries

A node drives an execution. It cannot reach the owner or planner, and the
execution driver cannot advance a branch or reclaim payloads.

```compile_fail,E0432
use tl_coord::Project;
```

```compile_fail,E0432
use tl_store::Store;
```

```compile_fail,E0432
use tl_plan::ExecutionPlan;
```

```compile_fail,E0432
use tl_storage::ObjectStore;
```

```compile_fail,E0432
use tl_server::Registry;
```

```compile_fail,E0599
fn cannot_publish(driver: &impl tl_exec::Driver) {
    driver.publish();
}
```

```compile_fail,E0599
fn cannot_delete(driver: &impl tl_exec::Driver) {
    driver.delete();
}
```
