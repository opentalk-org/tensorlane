use super::*;

impl StreamStage {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_call(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        key: Key,
        base: Key,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        values: Option<RecordBatch>,
        mut start: Start,
        out: Option<Sender>,
        mut pushed: Option<Pushed>,
        had_output: bool,
    ) -> Result<()> {
        let retries = self.op.options.retries;
        let mut skipped: HashSet<String> = match &start {
            Start::Resume { skipped, .. } => skipped.iter().cloned().collect(),
            Start::Fresh => HashSet::new(),
        };
        let mut fails: HashMap<Option<String>, u32> = HashMap::new();
        // Read positions where the call's process was last killed by its memory limit.
        let mut oom_at: Option<Vec<Position>> = None;
        let mut run_calls: Vec<String>;
        let mut attempt = 0u32;
        // Readers in this job saw the yields a failed attempt or an in-job rewind leaves
        // behind; they get deletes.
        let mut replaced = false;
        loop {
            attempt += 1;
            ctx.check_cancelled()?;
            let call_id = new_call_id();
            // Only this attempt's yields survive past the resume point.
            run_calls = vec![call_id.clone()];
            let keep_until = match &start {
                Start::Resume { keep_until, .. } => Some(*keep_until),
                Start::Fresh => None,
            };
            // A bucket without earlier output has nothing to replace in its first attempt.
            let earlier = had_output || replaced;
            if self.stored() && earlier {
                let readers = out.as_ref().filter(|_| replaced);
                self.drop_after(ctx, p, keep_until, &run_calls, readers)
                    .await?;
                // Readers in this job get the yields a resumed call keeps, then its own.
                if keep_until.is_some() && !replaced {
                    self.replay(ctx, &[p], out.as_ref()).await?;
                }
            }
            let record = |status, rows_out, result_blob: Option<String>, cursor: Option<String>| {
                CallRecord {
                    id: call_id.clone(),
                    job_id: ctx.job_id.clone(),
                    op: self.op.name.clone(),
                    call_key: key,
                    table: self.table.clone(),
                    status,
                    rows_out,
                    result_blob,
                    cursor,
                    base: Some(base),
                }
            };
            let slot = self.slot().await?;
            ctx.control
                .record_call(record(CallStatus::Running, 0, None, None))
                .await?;
            drop(slot);
            let started = fg_catalog_now();
            let feed_params = self.sources(ctx, logs);
            let feeds: Vec<Arc<CallFeed>> = (0..self.plan.ranks.max(1))
                .map(|r| {
                    let mut feed = CallFeed::new(
                        ctx.clone(),
                        feed_params.clone(),
                        self.select(p, r),
                        self.op.options.by.clone(),
                        skipped.clone(),
                    )
                    .fetching_blobs(&self.op.name);
                    // Only a first attempt reads the shared reader's rows; a retry reads its
                    // bucket again from the start.
                    if let Some(rows) = pushed.take() {
                        feed = feed.pushed(rows);
                    }
                    Arc::new(feed)
                })
                .collect();
            let outcome = self
                .attempt(
                    ctx,
                    p,
                    attempt,
                    &call_id,
                    fg_protocol::seed(&key),
                    &feeds,
                    values.clone(),
                    &start,
                    out.as_ref(),
                )
                .await?;
            match outcome {
                Attempt::Done {
                    result,
                    positions,
                    yields,
                } => {
                    let result_blob = match &result {
                        Some(b) => Some(ctx.put_result(b).await?),
                        None => None,
                    };
                    let cursor = CallCursor {
                        streams: feeds[0].reads(&positions).await?,
                        skipped: skipped.iter().cloned().collect(),
                    };
                    if let Some(t) = &self.table
                        && self.stored()
                    {
                        let sink = ctx.sink(t);
                        sink.flush().await?;
                        if earlier {
                            self.drop_after(ctx, p, keep_until, &run_calls, None)
                                .await?;
                            sink.flush().await?;
                        }
                    }
                    let cursor_json = cursor.to_json();
                    let slot = self.slot().await?;
                    ctx.control
                        .record_call(record(
                            CallStatus::Succeeded,
                            yields,
                            result_blob,
                            Some(cursor_json.clone()),
                        ))
                        .await?;
                    drop(slot);
                    let rows_in: u64 = cursor
                        .streams
                        .iter()
                        .flat_map(|s| s.passes.iter().map(|p| p.rows))
                        .sum();
                    ctx.system.call(CallEvent {
                        id: call_id.clone(),
                        job: ctx.job_id.clone(),
                        op: self.op.name.clone(),
                        op_key: group_op_key(self.op.op_key, self.plan.ranks).to_hex(),
                        call_key: Some(key.to_hex()),
                        partition: p,
                        worker: "default".into(),
                        attempt,
                        started,
                        finished: Some(fg_catalog_now()),
                        status: "succeeded".into(),
                        rows_in,
                        rows_out: yields,
                        rows_cached: 0,
                        cursor: Some(cursor_json),
                        gpu_seconds: 0.0,
                        times: None,
                        args: Some(self.call_args.clone()),
                    });
                    ctx.control.progress(
                        &ctx.job_id,
                        &self.op.name,
                        Progress {
                            rows_in: yields,
                            done: yields,
                            cached: 0,
                            failed: 0,
                            ..Default::default()
                        },
                    );
                    return Ok(());
                }
                Attempt::Failed {
                    positions,
                    row,
                    error,
                } => {
                    replaced = true;
                    let n = fails.entry(row.clone()).or_default();
                    *n += 1;
                    let tries = *n;
                    // `fg.errors` has the row (or call) once, when its attempts are spent.
                    let report = || {
                        report_errors(
                            ctx,
                            &self.op.name,
                            Some(&call_id),
                            std::slice::from_ref(&row),
                            &[crate::execution::worker::RowError {
                                row: 0,
                                attempt: tries,
                                ..error.clone()
                            }],
                        )
                    };
                    let slot = self.slot().await?;
                    ctx.control
                        .record_call(record(
                            CallStatus::Failed,
                            0,
                            None,
                            Some(serde_json::to_string(&positions).unwrap_or_default()),
                        ))
                        .await?;
                    drop(slot);
                    ctx.system.call(CallEvent {
                        id: call_id.clone(),
                        job: ctx.job_id.clone(),
                        op: self.op.name.clone(),
                        op_key: group_op_key(self.op.op_key, self.plan.ranks).to_hex(),
                        call_key: Some(key.to_hex()),
                        partition: p,
                        worker: "default".into(),
                        attempt,
                        started,
                        finished: Some(fg_catalog_now()),
                        status: "failed".into(),
                        rows_in: 0,
                        rows_out: 0,
                        rows_cached: 0,
                        cursor: None,
                        gpu_seconds: 0.0,
                        times: None,
                        args: Some(self.call_args.clone()),
                    });
                    if error.out_of_memory && row.is_none() {
                        if oom_at.as_ref() == Some(&positions) {
                            report();
                            ctx.system.flush().await?;
                            return Err(Error::Worker(format!(
                                "{}: OutOfMemory: call {call_id} was killed by its memory limit \
                                 twice at the same read positions: {}",
                                self.op.name, error.message
                            )));
                        }
                        oom_at = Some(positions.clone());
                    }
                    // A row that keeps failing is skipped (design §3.5); a call that keeps
                    // failing fails the job.
                    let spent = tries >= retries;
                    if spent || attempt > 64 {
                        report();
                    }
                    if let Some(id) = row.as_ref().filter(|_| spent) {
                        skipped.insert(id.clone());
                        ctx.control.progress(
                            &ctx.job_id,
                            &self.op.name,
                            Progress {
                                failed: 1,
                                ..Default::default()
                            },
                        );
                    }
                    if (spent && row.is_none()) || attempt > 64 {
                        ctx.system.flush().await?;
                        return Err(Error::Worker(format!(
                            "{}: {}: {}",
                            self.op.name, error.error_type, error.message
                        )));
                    }
                    start = match self.last_resume(ctx, p, &start).await? {
                        Some(r) => resume_from(r, skipped.iter().cloned().collect()),
                        None => Start::Fresh,
                    };
                }
                Attempt::Rewound { limits } => {
                    replaced = true;
                    if let Some(t) = &self.table {
                        ctx.sink(t).flush().await?;
                    }
                    let yields = self.yield_points(ctx, p).await?;
                    start = match resume_point(&yields, &limits) {
                        Some(point) => {
                            self.resume_at(ctx, p, point, skipped.iter().cloned().collect())
                                .await?
                        }
                        None => Start::Fresh,
                    };
                }
            }
        }
    }

    /// With `resume=`, the newest yield of the resume type committed so far (by this run's
    /// calls or kept from the call it continues).
    pub(super) async fn last_resume(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        start: &Start,
    ) -> Result<Option<ResumeState>> {
        if self.op.options.resume.is_none() || !self.stored() {
            return Ok(None);
        }
        if let Some(t) = &self.table {
            ctx.sink(t).flush().await?;
        }
        let yields = self.yield_points(ctx, p).await?;
        let Some(point) = resume_point(&yields, &[]) else {
            return Ok(match start {
                Start::Resume {
                    keep_until,
                    value: Some(v),
                    continues,
                    ..
                } => Some(ResumeState {
                    index: *keep_until,
                    value: v.clone(),
                    positions: serde_json::from_str(continues).unwrap_or_default(),
                }),
                _ => None,
            });
        };
        let Some(value) = self.yield_value(ctx, p, point.index).await? else {
            return Ok(None);
        };
        Ok(Some(ResumeState {
            index: point.index,
            value,
            positions: point.positions.clone(),
        }))
    }

    /// Delete yields of this partition that the current run replaces: those after
    /// `keep_until`, except the ones this run's calls wrote.
    pub(super) async fn drop_after(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        keep_until: Option<u64>,
        run_calls: &[String],
        out: Option<&Sender>,
    ) -> Result<()> {
        let Some(t) = &self.table else { return Ok(()) };
        let sink = ctx.sink(t);
        sink.flush().await?;
        if ctx.tables.latest(t).await?.is_none() {
            return Ok(());
        }
        let mut conds = Vec::new();
        if self.plan.by.is_some() {
            conds.push(format!("array_element(_pos, {}) = {p}", self.element(1)));
        }
        if let Some(k) = keep_until {
            let depth = self.element(self.prefix_pos(p).len() + 1);
            conds.push(format!("array_element(_pos, {depth}) > {k}"));
        }
        if let Some(w) = &self.scope {
            conds.push(w.only());
        }
        let calls: Vec<String> = run_calls.iter().map(|c| quote(c)).collect();
        conds.push(format!(
            "(_call IS NULL OR _call NOT IN ({}))",
            calls.join(",")
        ));
        // Readers get the rows that go, in full.
        let columns = match out {
            Some(_) => "*, _pos, _job, _parent, _call, _cursor",
            None => "_id",
        };
        let sql = format!(
            "SELECT {columns} FROM \"{}\" WHERE {}",
            t.replace('"', "\"\""),
            conds.join(" AND ")
        );
        let slot = self.slot().await?;
        let mut rows = ctx.sql.query(&sql, &Params::None, &own_rows(ctx)).await?;
        let mut gone = Vec::new();
        while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
            gone.extend(
                strings(&b, "_id")
                    .into_iter()
                    .flatten()
                    .map(|id| quote(&id)),
            );
            if let Some(o) = out
                && b.num_rows() > 0
            {
                o.send(Msg::deleted_rows(b)).await?;
            }
        }
        drop(slot);
        for chunk in gone.chunks(1000) {
            sink.write(Write::Delete(format!("_id IN ({})", chunk.join(","))))
                .await?;
        }
        sink.flush().await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn attempt(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        attempt: u32,
        call_id: &str,
        seed: u64,
        feeds: &[Arc<CallFeed>],
        values: Option<RecordBatch>,
        start: &Start,
        out: Option<&Sender>,
    ) -> Result<Attempt> {
        let (resume, starts, mut next_index) = match start {
            Start::Fresh => (None, Vec::new(), 0),
            Start::Resume {
                keep_until,
                value,
                starts,
                ..
            } => (value.clone(), starts.clone(), keep_until + 1),
        };
        let mut calls: Vec<Box<dyn StreamCall>> = Vec::new();
        for (rank, feed) in feeds.iter().enumerate() {
            let started = ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: ctx.job_id.clone(),
                    node: self.node.id.clone(),
                    op: self.op.name.clone(),
                    call_id: call_id.to_string(),
                    seed,
                    row: None,
                    values: values.clone(),
                    resume: resume.clone(),
                    starts: starts.clone(),
                    feed: feed.clone(),
                    rank: rank as u32,
                    ranks: feeds.len() as u32,
                    // A retried bucket moves on to the next process, with its own state.
                    partition: self.plan.by.map_or(0, |n| (p + attempt - 1) % n.max(1)),
                })
                .await;
            let call = match started {
                // A rank's process is not back yet: this attempt of the group fails.
                Err(e) if feeds.len() > 1 && !matches!(e, Error::Cancelled) => {
                    for mut c in calls {
                        c.abort().await;
                    }
                    return Ok(Attempt::Failed {
                        positions: Vec::new(),
                        row: None,
                        error: rank_died(&e).chunk.errors.remove(0),
                    });
                }
                r => r?,
            };
            calls.push(call);
        }
        let mut lead = calls.remove(0);
        // Other ranks run alongside; their yields are not the call's (rank 0's are).
        let (fail_tx, mut fail_rx) = tokio::sync::mpsc::channel::<StreamChunk>(1);
        let (abort_tx, abort_rx) = tokio::sync::watch::channel(false);
        let mut others = JoinSet::new();
        for mut c in calls {
            let fail_tx = fail_tx.clone();
            let mut abort = abort_rx.clone();
            // Each rank's call comes back when it ends or the attempt is over, so the attempt
            // decides how all of them stop.
            others.spawn(async move {
                loop {
                    tokio::select! {
                        r = c.next() => match r {
                            Ok(Some(chunk)) if !chunk.chunk.errors.is_empty() => {
                                let _ = fail_tx.send(chunk).await;
                                break;
                            }
                            Ok(Some(_)) => {}
                            Ok(None) => break,
                            Err(e) => {
                                let _ = fail_tx.send(rank_died(&e)).await;
                                break;
                            }
                        },
                        Ok(()) = abort.changed() => break,
                    }
                }
                c
            });
        }
        drop(fail_tx);
        let mut positions: Vec<Position> = Vec::new();
        let prefix_pos = self.prefix_pos(p);
        let timeout = self
            .op
            .options
            .timeout
            .map(std::time::Duration::from_secs_f64);
        // Edits of live inputs the call reads: (parameter, log, epoch when it started).
        let mut live: Vec<(String, Arc<LiveLog>, tokio::sync::watch::Receiver<u64>, u64)> = feeds
            [0]
        .live_logs()
        .into_iter()
        .map(|(param, log)| {
            let rx = log.epochs();
            let epoch = *rx.borrow();
            (param, log, rx, epoch)
        })
        .collect();
        let outcome = loop {
            ctx.check_cancelled()?;
            // Resolves only on an edit this call must rewind for: any other edit leaves the
            // pending `next` running (a dropped `next` would leave the generator mid-step).
            let edited = async {
                if live.is_empty() {
                    return std::future::pending().await;
                }
                loop {
                    let changes = live.iter_mut().map(|(_, _, rx, _)| Box::pin(rx.changed()));
                    let _ = futures::future::select_all(changes).await;
                    let limits = rewind_limits(&feeds[0], &mut live).await?;
                    if !limits.is_empty() {
                        return Ok::<_, Error>(limits);
                    }
                }
            };
            // A cancel stops the call wherever it is: blocked in user code with nothing to
            // yield, or mid-step on the rows it read.
            let next = async {
                tokio::select! {
                    c = lead.next() => c.map(|c| match c {
                        Some(c) => Next::Chunk(c, true),
                        None => Next::End,
                    }),
                    Some(c) = fail_rx.recv() => Ok(Next::Chunk(c, false)),
                    r = edited => r.map(Next::Edited),
                    _ = ctx.cancelled() => Ok(Next::Cancelled),
                }
            };
            let next = match (timeout, feeds.len() > 1) {
                (Some(t), true) => match tokio::time::timeout(t, next).await {
                    Ok(r) => r,
                    // The group stopped making progress: restart it from its last yield.
                    Err(_) => {
                        break Attempt::Failed {
                            positions: positions.clone(),
                            row: None,
                            error: stall_error(t),
                        };
                    }
                },
                _ => next.await,
            };
            let next = match next {
                // A rank's process died: the group restarts from its last yield.
                Err(e) if feeds.len() > 1 && !matches!(e, Error::Cancelled) => {
                    break Attempt::Failed {
                        positions: positions.clone(),
                        row: None,
                        error: rank_died(&e).chunk.errors.remove(0),
                    };
                }
                // The call's process died: a failed attempt, resumed like any other (§3.5).
                Err(e @ (Error::Protocol(_) | Error::Worker(_))) => {
                    break Attempt::Failed {
                        positions: positions.clone(),
                        row: None,
                        error: process_died(&e),
                    };
                }
                r => r,
            };
            let (chunk, is_lead) = match next? {
                Next::Chunk(c, lead) => (c, lead),
                Next::End => {
                    let result = lead.result().await?;
                    break Attempt::Done {
                        result,
                        positions,
                        yields: next_index,
                    };
                }
                Next::Edited(limits) => break Attempt::Rewound { limits },
                Next::Cancelled => {
                    let _ = abort_tx.send(true);
                    lead.abort().await;
                    while let Some(c) = others.join_next().await {
                        if let Ok(mut c) = c {
                            c.abort().await;
                        }
                    }
                    return Err(Error::Cancelled);
                }
            };
            if let Some(ps) = &chunk.positions
                && is_lead
            {
                positions = parse_positions(ps);
            }
            report_logs(ctx, &self.op.name, "default", &chunk.chunk.logs);
            if let Some(e) = chunk.chunk.errors.first() {
                let row = chunk.positions.as_deref().and_then(failed_row);
                break Attempt::Failed {
                    positions: positions.clone(),
                    row,
                    error: e.clone(),
                };
            }
            let rows = chunk.chunk.rows;
            if rows.num_rows() == 0 || rows.column_by_name(INDEX).is_none() {
                continue;
            }
            let batch = self
                .yield_rows(ctx, &rows, call_id, &prefix_pos, next_index, &feeds[0])
                .await?;
            next_index += batch.num_rows() as u64;
            if let Some(t) = &self.table
                && self.stored()
            {
                ctx.sink(t).write(Write::Upsert(batch.clone())).await?;
            }
            if let Some(o) = out {
                let sending = Instant::now();
                o.send(Msg::rows(batch, true)).await?;
                Waited::Blocked(sending.elapsed()).report(ctx, [&self.op.name]);
            }
        };
        if feeds.len() > 1 && matches!(outcome, Attempt::Failed { .. } | Attempt::Rewound { .. }) {
            // Every rank's process ends, so the next attempt starts the whole group fresh.
            let _ = abort_tx.send(true);
            lead.abort().await;
            while let Some(c) = others.join_next().await {
                if let Ok(mut c) = c {
                    c.abort().await;
                }
            }
        } else if matches!(outcome, Attempt::Rewound { .. }) {
            // The call may be blocked reading the live input: its reads end, then it closes.
            feeds[0].cancel();
            lead.close().await;
            others.abort_all();
        } else {
            if matches!(outcome, Attempt::Failed { .. }) || feeds.len() > 1 {
                lead.close().await;
            }
            others.abort_all();
        }
        Ok(outcome)
    }

    /// Table rows of yielded records: `_id` from the key field or `<call>:<index>`, `_pos`
    /// = [partition,] index, `_call`, and `_cursor` from the positions at each yield.
    pub(super) async fn yield_rows(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
        call_id: &str,
        prefix_pos: &[u64],
        start_index: u64,
        feed: &CallFeed,
    ) -> Result<RecordBatch> {
        let n = rows.num_rows();
        let index: ArrayRef = Arc::new(arrow::array::UInt32Array::from(
            (0..n)
                .map(|i| (start_index + i as u64) as u32)
                .collect::<Vec<_>>(),
        ));
        let rows = set_column(rows, INDEX, index, Default::default())?;
        let cursors = strings(&rows, CURSOR);
        let keep: Vec<usize> = (0..rows.num_columns())
            .filter(|i| rows.schema().field(*i).name() != CURSOR)
            .collect();
        let rows = rows.project(&keep).map_err(Error::storage)?;
        let owners: Vec<Owner<'_>> = (0..n)
            .map(|_| Owner {
                id: call_id,
                pos: prefix_pos,
                key: None,
                is_parent: false,
            })
            .collect();
        let batch = rows_from_entries(
            &rows,
            &owners,
            self.table.as_deref().unwrap_or(&self.op.name),
            &ctx.job_id,
            Some(call_id),
            self.scope.as_ref(),
        )?;
        let keep: Vec<usize> = (0..batch.num_columns())
            .filter(|i| batch.schema().field(*i).name() != KEY_COLUMN)
            .collect();
        let batch = batch.project(&keep).map_err(Error::storage)?;
        let cursor = cursor_rows(&cursors, &self.streams, feed).await;
        set_column(&batch, "_cursor", cursor, Default::default())
    }
}
