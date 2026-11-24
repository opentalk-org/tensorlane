use super::*;

impl TableStage {
    pub(super) async fn compute(
        &self,
        ctx: &Arc<Ctx>,
        c: &ColumnPlan,
        batch: RecordBatch,
        failed: &mut [bool],
        lazy: Option<&mut Lazy>,
        worked: &mut Worked,
    ) -> Result<(RecordBatch, bool)> {
        let n = batch.num_rows();
        let arrays = self.key_arrays(c, &batch)?;
        // Inside a feedback loop streams are read live, and cells are not cached on their own
        // (the loop is cached as a whole, design §3.10).
        let looped = ctx.plan.loop_of(&c.node).is_some();
        let in_loop = ctx.loop_logs(&c.node);
        let streams = match in_loop {
            Some(_) => None,
            None => super::super::stream::row_feed(ctx, &c.op.name, &c.args).await?,
        };
        // The streams' identity as planned (a listed producer by its node, an unlisted table
        // by its version): a stored view rewritten with the same rows changes no cell key.
        let stream_ids = match (&streams, ctx.plan.calls.get(&c.node)) {
            (Some(_), Some(plan)) => plan.streams.clone(),
            _ => streams.as_ref().map(|s| s.1.clone()).unwrap_or_default(),
        };
        let keys = cell_keys(&c.key_base, &arrays, &stream_ids, n);
        let ids = strings(&batch, "_id");
        let refresh = looped || c.refreshed;
        // `refresh={op: slice}`: the slice's rows take no hit.
        let sliced: Vec<bool> = match &c.slice {
            Some(s) => ids
                .iter()
                .map(|id| id.as_deref().is_some_and(|id| s.contains(id)))
                .collect(),
            None => vec![false; n],
        };
        let recipe = ctx.recipe(&self.table, &c.name).and_then(Key::from_hex);

        // Probe 1: the row already holds this cell under this key (a rerun reading its own table),
        // computed by the current recipe. A cell under any other recipe reads as NULL
        // (`mask_stale`): it is no hit.
        let mut source: Vec<Option<(usize, usize)>> = vec![None; n];
        if !refresh
            && c.op.options.store
            && let Some(k) = batch.column_by_name(&internal_key_column(&c.name))
        {
            let stamps = batch.column_by_name(&internal_recipe_column(&c.name));
            let current = recipe.map(|k| k.stored());
            for (i, hit) in merge_probe(&keys, k.as_ref()).into_iter().enumerate() {
                if !hit || failed[i] || sliced[i] {
                    continue;
                }
                match stamps.map(|rc| key_at(rc.as_ref(), i)) {
                    Some(at) if at == current => {}
                    Some(_) => continue,
                    None => {}
                }
                source[i] = Some((0, i));
            }
        }
        // Probe 2: the op cache, for any table's rows.
        let want: Vec<Key> = (0..n)
            .filter(|i| !failed[*i] && !sliced[*i] && source[*i].is_none())
            .map(|i| keys[i])
            .collect();
        let mut cached_batch: Option<RecordBatch> = None;
        if !refresh && c.op.options.store && !want.is_empty() {
            // The columns probe one after another: the first probe opens every op cache.
            let opens = self.columns.iter().filter(|c| c.op.options.store);
            let (cache, _) = futures::future::try_join(
                ctx.op_cache(&c.op.name),
                futures::future::try_join_all(opens.map(|c| ctx.op_cache(&c.op.name))),
            )
            .await?;
            let found = cache.cells(&ctx.tables, &want).await?;
            if let Some(cb) = found {
                let mut at: HashMap<StoredKey, usize> = HashMap::new();
                for (j, k) in entry_keys(&cb).into_iter().enumerate() {
                    if let Some(k) = k {
                        at.entry(k).or_insert(j);
                    }
                }
                for i in 0..n {
                    if !failed[i]
                        && !sliced[i]
                        && source[i].is_none()
                        && let Some(j) = at.get(&keys[i].stored())
                    {
                        source[i] = Some((1, *j));
                    }
                }
                cached_batch = Some(cb);
            }
        }
        let own_hits = source.iter().filter(|s| matches!(s, Some((0, _)))).count() as u64;
        let cache_hits = source.iter().filter(|s| matches!(s, Some((1, _)))).count() as u64;

        // Misses go to a worker, with the lazy columns they read computed for them first.
        let mut misses: Vec<u32> = (0..n as u32)
            .filter(|i| !failed[*i as usize] && source[*i as usize].is_none())
            .collect();
        let batch = match lazy {
            Some(lazy) if !misses.is_empty() => {
                let batch = self.fill_args(ctx, c, batch, &misses, lazy, worked).await?;
                for i in &misses {
                    if lazy_args_failed(&self.columns, c, lazy, *i as usize) {
                        failed[*i as usize] = true;
                    }
                }
                misses.retain(|i| !failed[*i as usize]);
                batch
            }
            _ => batch,
        };
        let (_, input) = call_args(&c.node, &c.args, &batch, &self.computed, &c.values)?;
        let (batch, input, handed) = Self::hand_over_handles(&c.args, batch, input)?;
        let mut computed_values: Option<(ArrayRef, crate::execution::util::Metadata)> = None;
        let mut computed_handles: Option<(ArrayRef, String)> = None;
        let mut computed_ok = 0u64;
        let mut errors_n = 0u64;
        let mut slow = false;
        if !handed.is_empty() {
            // GPU handles of rows that do not run (hits, failed rows) reach no reader.
            let idle: Vec<u32> = (0..n as u32)
                .filter(|i| failed[*i as usize] || source[*i as usize].is_some())
                .collect();
            if !idle.is_empty() {
                let idle = take_rows(&input, &idle)?;
                for (h, producer) in fg_protocol::split_handles(&idle).1 {
                    ctx.workers.discard(&producer, h).await;
                }
            }
        }
        // The batch is pending while its misses run; a row whose input cell failed is a
        // failed row of this column too.
        ctx.control.progress(
            &ctx.job_id,
            &c.op.name,
            Progress {
                rows_in: n as u64,
                done: 0,
                cached: own_hits + cache_hits,
                failed: failed.iter().filter(|f| **f).count() as u64,
                ..Default::default()
            },
        );
        if !misses.is_empty() {
            let mut req_input = take_rows(&input, &misses)?;
            if in_loop.is_some() {
                let (host_only, handles) = fg_protocol::split_handles(&req_input);
                for (h, producer) in handles {
                    ctx.workers.discard(&producer, h).await;
                }
                req_input = host_only;
            }
            let started = Instant::now();
            let call_id = new_call_id();
            let mut times = None;
            let resp = match &in_loop {
                Some(logs) => {
                    let node = ctx
                        .plan
                        .graph
                        .node(&c.node)
                        .ok_or_else(|| Error::NotFound(format!("node {}", c.node)))?;
                    let seeds: Vec<u64> = misses
                        .iter()
                        .map(|i| fg_protocol::seed(&keys[*i as usize]))
                        .collect();
                    super::super::loop_rows::loop_cells(
                        ctx, node, &c.op.name, &req_input, &seeds, logs,
                    )
                    .await?
                }
                None => {
                    let mut blobs = Vec::new();
                    fg_store::batch_blobs(&req_input, &mut blobs);
                    let fetching = Instant::now();
                    if !blobs.is_empty() {
                        let hashes: Vec<String> = blobs.iter().map(|k| k.to_hex()).collect();
                        let store = ctx.tables.store().blobs();
                        if let Err(e) = ctx.workers.fetch_blobs(&c.op.name, store, &hashes).await {
                            tracing::debug!("fetching blobs ahead of {}: {e}", c.op.name);
                        }
                    }
                    let calling = Instant::now();
                    let blob = calling.duration_since(fetching);
                    let resp = super::super::misses::call(
                        ctx,
                        c,
                        &batch,
                        &misses,
                        crate::execution::util::set_column(
                            &req_input,
                            fg_protocol::SEED,
                            crate::execution::util::seeds(&keys, &misses),
                            Default::default(),
                        )?,
                        streams
                            .as_ref()
                            .map(|s| s.0.clone() as Arc<dyn crate::execution::worker::StreamFeed>),
                    )
                    .await?;
                    let wait = calling.elapsed().saturating_sub(resp.compute);
                    worked.queued += wait;
                    times = Some(CallTimes {
                        wait: wait.as_secs_f64(),
                        blob: blob.as_secs_f64(),
                        worker: resp.in_worker.map(|w| w.as_secs_f64()),
                        transfer: resp
                            .in_worker
                            .map(|w| resp.compute.saturating_sub(w).as_secs_f64()),
                        bytes_in: req_input.get_array_memory_size() as u64,
                        bytes_out: resp.values.get_array_memory_size() as u64,
                    });
                    resp
                }
            };
            let miss_ids: Vec<Option<String>> =
                misses.iter().map(|i| ids[*i as usize].clone()).collect();
            worked.compute += resp.compute;
            report_errors(ctx, &c.op.name, Some(&call_id), &miss_ids, &resp.errors);
            let mut bad = vec![false; misses.len()];
            for e in &resp.errors {
                bad[e.row as usize] = true;
            }
            for (j, i) in misses.iter().enumerate() {
                if bad[j] {
                    failed[*i as usize] = true;
                } else {
                    source[*i as usize] = Some((2, j));
                }
            }
            errors_n = bad.iter().filter(|b| **b).count() as u64;
            computed_ok = misses.len() as u64 - errors_n;
            let vi = resp
                .values
                .schema()
                .index_of("value")
                .map_err(|_| Error::Worker("worker result has no value column".into()))?;
            let values = resp.values.column(vi).clone();
            let meta = resp.values.schema().field(vi).metadata().clone();
            computed_handles = fg_protocol::split_handles(&resp.values).1.pop();
            ctx.system.call(CallEvent {
                id: call_id,
                job: ctx.job_id.clone(),
                op: c.op.name.clone(),
                op_key: c.op_key.to_hex(),
                call_key: None,
                partition: self.partition_of(&batch, misses[0] as usize),
                worker: resp.worker.clone(),
                attempt: 1,
                started: fg_catalog_now() - started.elapsed().as_micros() as i64,
                finished: Some(fg_catalog_now()),
                status: if errors_n == 0 {
                    "succeeded".into()
                } else {
                    "failed".into()
                },
                rows_in: n as u64,
                rows_out: computed_ok + own_hits + cache_hits,
                rows_cached: own_hits + cache_hits,
                cursor: None,
                gpu_seconds: 0.0,
                times,
                args: Some(c.call_args.clone()),
            });
            // Cache entries for the cells just computed.
            let ok: Vec<u32> = (0..misses.len() as u32)
                .filter(|j| !bad[*j as usize])
                .collect();
            if c.op.options.store && !looped && !ok.is_empty() {
                let entry = if c.keep == Keep::Table {
                    let (ok_keys, ok_ids): (Vec<Key>, Vec<&str>) = ok
                        .iter()
                        .filter_map(|j| {
                            let row = misses[*j as usize] as usize;
                            ids[row].as_deref().map(|id| (keys[row], id))
                        })
                        .unzip();
                    cell_entries(&ok_keys, &self.table, &c.name, &ok_ids, &ctx.job_id)?
                } else {
                    let ok_keys = ok.iter().map(|j| keys[misses[*j as usize] as usize]);
                    let v = take_rows(
                        &RecordBatch::try_new(resp.values.schema(), resp.values.columns().to_vec())
                            .map_err(Error::storage)?,
                        &ok,
                    )?;
                    let entry =
                        RecordBatch::try_from_iter([(CACHE_KEY, key_array(ok_keys.map(Some)))])
                            .map_err(Error::storage)?;
                    set_column(&entry, "value", v.column(vi).clone(), meta.clone())?
                };
                let sink = ctx.sink(&format!("cache:{}", c.op.name));
                // The replaced keys are tombstoned: a table holding their old cells misses.
                if c.refreshed || c.slice.is_some() {
                    let ok_keys = ok.iter().map(|j| keys[misses[*j as usize] as usize]);
                    sink.write(Write::Delete(entries_of(ok_keys))).await?;
                }
                sink.write(Write::Append(entry)).await?;
            }
            computed_values = Some((values, meta));
            slow = resp.compute > ctx.config.commit_interval;
        } else if own_hits + cache_hits > 0 {
            // All hits: no worker ran, but the rows and hits still count.
            let hits = own_hits + cache_hits;
            c.hits_only.add(hits, hits, hits, None);
        }

        // Assemble the column from its three sources.
        let existing = batch
            .column_by_name(&c.name)
            .cloned()
            .unwrap_or_else(|| new_null_array(&arrow::datatypes::DataType::Null, n));
        let existing_meta = batch
            .schema()
            .field_with_name(&c.name)
            .map(|f| f.metadata().clone())
            .unwrap_or_default();
        let (cached_vals, cached_meta) = match &cached_batch {
            Some(cb) => {
                let i = cb.schema().index_of("value").map_err(Error::storage)?;
                (
                    cb.column(i).clone(),
                    cb.schema().field(i).metadata().clone(),
                )
            }
            None => (
                new_null_array(&arrow::datatypes::DataType::Null, 0),
                Default::default(),
            ),
        };
        let (computed, computed_meta) = computed_values.unwrap_or_else(|| {
            (
                new_null_array(&arrow::datatypes::DataType::Null, 0),
                Default::default(),
            )
        });
        let dt = common_type(&[&computed, &cached_vals, &existing]);
        let meta = [&computed_meta, &cached_meta, &existing_meta]
            .into_iter()
            .find(|m| !m.is_empty())
            .cloned()
            .unwrap_or_default();
        let pieces = [
            cast_to(&existing, &dt)?,
            cast_to(&cached_vals, &dt)?,
            cast_to(&computed, &dt)?,
        ];
        let nulls = new_null_array(&dt, 1);
        let refs: Vec<&dyn Array> = vec![
            pieces[0].as_ref(),
            pieces[1].as_ref(),
            pieces[2].as_ref(),
            nulls.as_ref(),
        ];
        let idx: Vec<(usize, usize)> = source.iter().map(|s| s.unwrap_or((3, 0))).collect();
        // One source in row order (every row computed now, or every row as stored): the
        // column is that array, not a copy, so a tensor a worker handed over in shared
        // memory goes on to the next reader in place.
        let whole = (0..3)
            .find(|p| pieces[*p].len() == n && idx.iter().enumerate().all(|(i, s)| *s == (*p, i)));
        let column = match whole {
            Some(p) => pieces[p].clone(),
            None => interleave(&refs, &idx).map_err(Error::storage)?,
        };
        let mut out = set_column(&batch, &c.name, column.clone(), meta.clone())?;
        if c.keep == Keep::Identity {
            out = set_column(
                &out,
                &internal_key_column(&c.name),
                key_array(keys.iter().copied().map(Some)),
                Default::default(),
            )?;
        }
        if let Some((h, producer)) = computed_handles {
            if whole == Some(2) {
                // The column is the worker's values as they came: its GPU handles go along
                // to the next reader of the column.
                let meta = [(fg_protocol::PRODUCER.to_string(), producer)].into();
                out = set_column(
                    &out,
                    &format!("{}{}", fg_protocol::HANDLES, c.name),
                    h,
                    meta,
                )?;
            } else {
                ctx.workers.discard(&producer, h).await;
            }
        }

        // Cells to commit: computed or taken from the cache (the row did not hold them yet).
        if c.keep == Keep::Table {
            let write: Vec<u32> = (0..n as u32)
                .filter(|i| matches!(source[*i as usize], Some((1, _)) | Some((2, _))))
                .collect();
            if !write.is_empty() {
                let wk = key_array(write.iter().map(|i| Some(keys[*i as usize])));
                let mut cells = RecordBatch::try_from_iter([(
                    "_id",
                    str_array(write.iter().map(|i| ids[*i as usize].clone()).collect()),
                )])
                .map_err(Error::storage)?;
                if let Some(a) = batch.column_by_name(ROWADDR_COLUMN) {
                    let a = take_values(a, &write)?;
                    cells = set_column(&cells, ROWADDR_COLUMN, a, Default::default())?;
                }
                let vals = take_values(&column, &write)?;
                let cells = set_column(&cells, &c.name, vals, meta)?;
                let cells = set_column(
                    &cells,
                    &internal_key_column(&c.name),
                    wk,
                    Default::default(),
                )?;
                let cells = set_column(
                    &cells,
                    &internal_recipe_column(&c.name),
                    key_array(vec![recipe; write.len()]),
                    Default::default(),
                )?;
                ctx.sink(&self.table).write(Write::Cells(cells)).await?;
                out = set_column(
                    &out,
                    &internal_key_column(&c.name),
                    key_array(keys.iter().copied().map(Some)),
                    Default::default(),
                )?;
            }
        }
        // An op slower than the commit interval commits each batch as it finishes (the table's
        // commit takes the cache entries of its cells along); the batch goes on meanwhile.
        if slow && c.op.options.store {
            match c.keep {
                Keep::Table => ctx.sink(&self.table).soon().await,
                _ => ctx.sink(&format!("cache:{}", c.op.name)).soon().await,
            }
        }
        ctx.control.progress(
            &ctx.job_id,
            &c.op.name,
            Progress {
                rows_in: 0,
                done: computed_ok,
                cached: 0,
                failed: errors_n,
                ..Default::default()
            },
        );
        // Cells a reader has not seen: written now. A store=False column's values follow
        // from its inputs, so they alone do not make the rows fresh.
        let written = (computed_ok > 0 && c.op.options.store) || cache_hits > 0;
        Ok((out, written))
    }
}
