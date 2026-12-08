//! Graph pruning and local Python source bundling for `.lane` execution.

use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch, StringArray};
use fg_lane::{CheckReport, Lowered};
use fg_logic::ir::{GraphSpec, Name, Node, Param, Target};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

fn node_op_name(node: &Node) -> Option<&str> {
    match node {
        Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. } | Node::Actor { op, .. } => {
            Some(&op.name)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}

pub(crate) fn prune_graph_to_targets(
    graph: &mut GraphSpec,
    tables: &[fg_lane::TableInit],
) -> (BTreeSet<String>, BTreeSet<String>) {
    let (mut by_table, mut all_tables) = (BTreeMap::<String, Vec<Name>>::new(), BTreeSet::new());
    for n in graph.nodes.keys() {
        if let Some(t) = n.table() {
            all_tables.insert(t.to_owned());
            by_table.entry(t.to_owned()).or_default().push(n.clone());
        }
    }
    all_tables.extend(tables.iter().map(|t| t.name.clone()));
    if graph.targets.is_empty() {
        return (
            graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect(),
            all_tables,
        );
    }
    let (mut keep, mut keep_tbls, mut stack) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let touch = |t: &str, kt: &mut BTreeSet<String>, st: &mut Vec<Name>| {
        kt.insert(t.to_owned());
        if let Some(ns) = by_table.get(t) {
            st.extend(ns.iter().cloned());
        }
    };
    for tgt in &graph.targets {
        match tgt {
            Target::Table(t) => touch(t, &mut keep_tbls, &mut stack),
            Target::Column { table, column } => {
                keep_tbls.insert(table.clone());
                stack.push(Name::Column { table: table.clone(), column: column.clone() });
            }
            Target::Value(v) => stack.push(Name::Value(v.clone())),
            Target::Writer { table, source } => {
                keep_tbls.extend([table.clone(), source.clone()]);
                stack.push(Name::Writer { table: table.clone(), source: source.clone() });
            }
        }
    }
    while let Some(name) = stack.pop() {
        if !keep.insert(name.clone()) {
            continue;
        }
        if let Some(t) = name.table() {
            keep_tbls.insert(t.to_owned());
        }
        if let Name::Writer { source, .. } = &name {
            touch(source.split('@').next().unwrap_or(source), &mut keep_tbls, &mut stack);
        }
        if let Some(node) = graph.nodes.get(&name) {
            if let Node::Rows { over: Some(t), .. } = node {
                touch(t, &mut keep_tbls, &mut stack);
            }
            node.streams().iter().for_each(|s| touch(s, &mut keep_tbls, &mut stack));
            for p in node.params().values() {
                if let Param::Stream { table, .. } | Param::Result { table, .. } = p {
                    touch(table, &mut keep_tbls, &mut stack);
                }
            }
            if let Node::View { sql, .. } = node {
                all_tables
                    .iter()
                    .filter(|t| sql.contains(t.as_str()))
                    .for_each(|t| touch(t, &mut keep_tbls, &mut stack));
            }
        }
        for dep in graph.deps(&name) {
            if let Some(t) = dep.table() {
                keep_tbls.insert(t.to_owned());
            }
            if !keep.contains(&dep) {
                stack.push(dep);
            }
        }
        if let Some(t) = name.table()
            && let Some(ns) = by_table.get(t)
        {
            stack.extend(
                ns.iter().filter(|n| !matches!(n, Name::Column { .. }) && !keep.contains(*n)).cloned(),
            );
        }
    }
    graph.nodes.retain(|n, _| keep.contains(n));
    graph.groups.retain(|_, ms| {
        ms.retain(|n| keep.contains(n));
        !ms.is_empty()
    });
    (graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect(), keep_tbls)
}

pub(crate) fn prune_lowered(lowered: &Lowered, keep_tables: &BTreeSet<String>) -> Lowered {
    let mut out = lowered.clone();
    out.tables.retain(|t| keep_tables.contains(&t.name));
    out.seeds.retain(|t, _| keep_tables.contains(t));
    out.table_options.retain(|t, _| keep_tables.contains(t));
    out
}

pub fn reachable_ops_for_lowered(lowered: &Lowered) -> BTreeSet<String> {
    let mut g = lowered.graph.clone();
    if !lowered.runs.is_empty() {
        g.targets = lowered.runs.values().flat_map(|s| s.targets.iter().cloned()).collect();
    }
    prune_graph_to_targets(&mut g, &lowered.tables).0
}

pub(crate) fn prune_report(report: &CheckReport, reachable_ops: &BTreeSet<String>) -> CheckReport {
    let mut out = report.clone();
    out.ops.retain(|name, info| reachable_ops.contains(name) || reachable_ops.contains(&info.local_name));
    out
}

pub fn bundle_local_py_files(base_dir: &Path, report: &CheckReport) -> Result<Vec<(String, Vec<u8>)>> {
    let bc = std::fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
    let base = bc.ancestors().find(|a| a.join("fg.toml").is_file()).map(Path::to_path_buf).unwrap_or(bc);
    let mut bundled: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut add = |key: String, path: &Path| -> Result<()> {
        if let std::collections::btree_map::Entry::Vacant(e) = bundled.entry(key) {
            let b = std::fs::read(path)
                .map_err(|e| Error::Failed(format!("read python file {}: {e}", path.display())))?;
            e.insert(b);
        }
        Ok(())
    };
    let mut insert_file = |p: &Path| -> Result<()> {
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if !canon.is_file() {
            return Ok(());
        }
        let rp = canon
            .strip_prefix(&base)
            .or_else(|_| p.strip_prefix(base_dir))
            .ok()
            .or_else(|| canon.file_name().map(Path::new))
            .unwrap_or(&canon);
        let rel = rp.to_string_lossy().replace('\\', "/");
        add(rel.strip_prefix("./").unwrap_or(&rel).to_owned(), &canon)?;
        let mut dir = canon.parent();
        while let Some(d) = dir
            && d.starts_with(&base)
            && d != base
        {
            let init = d.join("__init__.py");
            if init.is_file()
                && let Ok(r) = init.strip_prefix(&base)
            {
                add(r.to_string_lossy().replace('\\', "/"), &init)?;
            }
            dir = d.parent();
        }
        Ok(())
    };
    for op in report.ops.values() {
        if ["github:", "git:", "http://", "https://"].iter().any(|p| op.source.starts_with(p)) {
            continue;
        }
        let resolved = if !op.resolved_path.as_os_str().is_empty() && op.resolved_path.exists() {
            op.resolved_path.clone()
        } else {
            let Ok(r) = fg_lane::resolve_py_source(&op.source, base_dir) else { continue };
            r
        };
        if resolved.is_dir() {
            let mut files: Vec<_> = std::fs::read_dir(&resolved)
                .map_err(|e| Error::Failed(format!("read python dir {}: {e}", resolved.display())))?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| matches!(p.extension().and_then(|s| s.to_str()), Some("py" | "pyi")))
                .collect();
            files.sort();
            for f in files {
                insert_file(&f)?;
            }
        } else {
            insert_file(&resolved)?;
        }
        if let Some((_, reached)) = fg_lane::op_key_for_path(&resolved, &op.py_name) {
            let root =
                if resolved.is_dir() { resolved.as_path() } else { resolved.parent().unwrap_or(base_dir) };
            for label in reached {
                let Some((rf, _)) = label.rsplit_once(':') else { continue };
                if let Some(p) =
                    [root.join(rf), base_dir.join(rf), base.join(rf)].into_iter().find(|p| p.is_file())
                {
                    insert_file(&p)?;
                }
            }
        }
    }
    Ok(bundled.into_iter().collect())
}

type Extra = Vec<(String, Vec<u8>)>;

pub fn build_py_bundle_batch(base_dir: &Path, report: &CheckReport) -> Result<Option<(String, RecordBatch)>> {
    build_py_bundle_batch_with_extra(base_dir, report, vec![])
}

pub(crate) fn build_py_bundle_batch_with_extra(
    base: &Path,
    rep: &CheckReport,
    extra: Extra,
) -> Result<Option<(String, RecordBatch)>> {
    let mut map: BTreeMap<String, Vec<u8>> = bundle_local_py_files(base, rep)?.into_iter().collect();
    for (k, v) in extra {
        map.entry(k).or_insert(v);
    }
    if map.is_empty() {
        return Ok(None);
    }
    let bytes = tar_ustar_zst(&map.into_iter().collect::<Vec<_>>())?;
    let hash = fg_store::store::blob_hash(&bytes);
    let h: ArrayRef = Arc::new(StringArray::from(vec![hash.as_str()]));
    let b: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values([bytes]));
    Ok(Some((hash, crate::client::blob_frame(h, b, "")?)))
}

fn tar_ustar_zst(files: &[(String, Vec<u8>)]) -> Result<Vec<u8>> {
    let mut tar = Vec::new();
    for (rel, data) in files {
        let (mut hdr, name) = ([0u8; 512], rel.as_bytes());
        if name.len() <= 100 {
            hdr[..name.len()].copy_from_slice(name);
        } else {
            let err = || Error::Invalid(format!("bundle path too long for ustar: {rel}"));
            let s = rel
                .rmatch_indices('/')
                .map(|(i, _)| i)
                .find(|&i| i <= 155 && rel.len() - i - 1 <= 100)
                .ok_or_else(err)?;
            hdr[..rel.len() - s - 1].copy_from_slice(&name[s + 1..]);
            hdr[345..345 + s].copy_from_slice(&name[..s]);
        }
        let sz = format!("{:011o}\0", data.len());
        let fields: [(usize, &[u8]); 8] = [
            (100, b"0000644\0"),
            (108, b"0000000\0"),
            (116, b"0000000\0"),
            (124, sz.as_bytes()),
            (136, b"00000000000\0"),
            (148, b"        "),
            (156, b"0"),
            (257, b"ustar\x0000"),
        ];
        fields.into_iter().for_each(|(o, b)| hdr[o..o + b.len()].copy_from_slice(b));
        let sum: u32 = hdr.iter().map(|&b| b as u32).sum();
        hdr[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&hdr);
        tar.extend_from_slice(data);
        tar.resize(tar.len() + (512 - (data.len() % 512)) % 512, 0);
    }
    tar.resize(tar.len() + 1024, 0);
    zstd::bulk::compress(&tar, 3).map_err(|e| Error::Failed(format!("compress python bundle: {e}")))
}
