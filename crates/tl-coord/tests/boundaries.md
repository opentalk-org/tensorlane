## Dependency boundaries

```compile_fail,E0432
use tl_net::PeerTicket;
```

```compile_fail,E0599
fn read_grant_cannot_publish(reader: &impl tl_store::Catalog, h: tl_store::Head, m: tl_store::CommitManifest) {
    use tl_store::PublicationStore;
    reader.publish(h, m);
}
```

```compile_fail,E0432
use tl_gc::RetentionPolicy;
```

```compile_fail,E0599
fn query_engine_cannot_edit(engine: &impl tl_sql::Engine, edit: tl_store::RefEdit) {
    use tl_store::References;
    engine.edit_ref(edit);
}
```

```compile_fail,E0308
fn bypass(journal: &impl tl_coord::RunJournal, raw: tl_job::JobEvent) {
    let _ = journal.record(&[raw]);
}
```

```compile_fail,E0599
use tl_coord::Project;
use tl_job::JobEvent;
use tl_storage::Local;
fn submit(client: &Project<Local>, event: JobEvent) {
    client.report(event);
}
```
