//! Canonicalize call and constructor arguments for semantic hashing without
//! altering runtime wire slot keys (`pos:0`, `kw:name`) on `CallSpec` or `OpNode`.
use crate::{Arg, Map, leaf::Param};
use tl_graph::Projection;

pub(super) fn canonical_args(params: &[Param], bound: &Map<String, Arg>) -> Map<String, Arg> {
    let mut out = Map::new();
    for (idx, param) in params.iter().enumerate() {
        let canonical = format!("arg:{idx}");
        let pos_key = format!("pos:{idx}");
        let kw_key = format!("kw:{}", param.name);
        if let Some((slot, arg)) = bound
            .get(&pos_key)
            .map(|a| (pos_key.as_str(), a))
            .or_else(|| bound.get(&kw_key).map(|a| (kw_key.as_str(), a)))
        {
            out.insert(canonical.clone(), rewrite_arg(arg, slot, &canonical));
        } else if param.default
            && let Some(lit) = &param.default_literal
        {
            out.insert(canonical, Arg::Literal(lit.clone()));
        }
    }
    out
}

fn rewrite_slot(value: &str, from: &str, to: &str) -> String {
    if value == from {
        to.to_owned()
    } else if let Some(rest) = value.strip_prefix(from)
        && rest.starts_with('.')
    {
        format!("{to}{rest}")
    } else {
        value.to_owned()
    }
}

fn rewrite_arg(arg: &Arg, from: &str, to: &str) -> Arg {
    match arg {
        Arg::Input { value, domain, delivery } => {
            let value = match value {
                Projection::Slot(slot) => Projection::Slot(rewrite_slot(slot, from, to)),
                Projection::Record(tag, fields) => Projection::Record(
                    tag.clone(),
                    fields.iter().map(|(k, v)| (k.clone(), rewrite_slot(v, from, to))).collect(),
                ),
            };
            let domain = match domain.strip_prefix("side:") {
                Some(slot) => format!("side:{}", rewrite_slot(slot, from, to)),
                None => domain.clone(),
            };
            Arg::Input { value, domain, delivery: *delivery }
        }
        Arg::Tuple(items) => Arg::Tuple(items.iter().map(|a| rewrite_arg(a, from, to)).collect()),
        Arg::List(items) => Arg::List(items.iter().map(|a| rewrite_arg(a, from, to)).collect()),
        Arg::Record(tag, fields) => Arg::Record(
            tag.clone(),
            fields.iter().map(|(k, v)| (k.clone(), rewrite_arg(v, from, to))).collect(),
        ),
        other => other.clone(),
    }
}
