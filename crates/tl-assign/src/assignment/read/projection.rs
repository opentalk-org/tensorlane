//! A disjoint suffix of a closed, partitionable SQL stage. Only its primary
//! writer can seal output, after both ordered streams close successfully.
use crate::assignment::read::*;
use tl_graph::TypeSpec;
use tl_stream::{FeedLink, ProjectionInput, SqlProjection, projection_channel};
use tl_table::split_key_ranges;

fn fixed(field: &Field) -> bool {
    let ty = match &field.ty {
        TypeSpec::Nullable(item) => item.as_ref(),
        ty => ty,
    };
    matches!(ty, TypeSpec::Int | TypeSpec::Bool | TypeSpec::Float | TypeSpec::Timestamp)
}

impl IssuedInputs {
    pub fn split_projection(
        &mut self,
        node: &OpNode,
        stage: &tl_work::StageWork,
        id: Hash,
        ordered: Option<(Vec<usize>, bool)>,
    ) -> Option<SqlProjection> {
        let inputs = &mut self.inputs;
        let OpKind::Sql(spec) = &node.kind else { return None };
        let output = node.outputs.get("")?;
        if !matches!(stage.mask, tl_work::MaskSpec::None)
            || (!spec.streams_rows() && ordered.is_none())
            || spec.volatile
            || !spec.system_inputs.is_empty()
            || inputs.incoming.is_some()
            || inputs.outgoing.is_some()
            || inputs.selection.is_some()
            || inputs.selected.is_some()
            || !inputs.subscribers.is_empty()
            || !inputs.ordered.is_empty()
            || !inputs.gathered.is_empty()
            || !inputs.direct.is_empty()
            || !(1..=2).contains(&spec.columns.len())
            || !(1..=16).contains(&output.len())
            || !output.iter().all(fixed)
        {
            return None;
        }
        let mut sources = Vec::new();
        for (i, columns) in spec.columns.iter().enumerate() {
            if !(1..=16).contains(&columns.len()) {
                return None;
            }
            let (root, schema, _) = inputs.slots.get(&format!("$in{i}"))?;
            let mut schema = schema.clone();
            let mut indices = Vec::new();
            for (j, label) in columns.iter().enumerate() {
                let (source, _, projection) = inputs.slots.get(&format!("$in{i}.{j}"))?;
                let [ordinal] = projection.as_slice() else { return None };
                let field = schema.get_mut(*ordinal)?;
                if root != source || !fixed(field) || indices.contains(ordinal) {
                    return None;
                }
                field.name.clone_from(label);
                indices.push(*ordinal);
            }
            sources.push(ProjectionInput { root: root.clone(), schema, indices });
        }
        let root = &sources.first()?.root;
        let (local, grants) = if let Some((columns, descending)) = ordered {
            if columns.len() != sources.len() {
                return None;
            }
            let mut keys = Map::new();
            for (input, i) in sources.iter().zip(columns) {
                let ordinal = *input.indices.get(i)?;
                if input.schema.get(ordinal)?.ty != TypeSpec::Int
                    || keys.insert(input.root.clone(), ordinal).is_some()
                {
                    return None;
                }
            }
            let mut parts = split_key_ranges(&inputs.grants, &keys, descending, 2)?.into_iter();
            (parts.next()?, parts.next()?)
        } else {
            let mut grants = IssuedGrants::new(std::mem::take(&mut inputs.grants));
            grants.allow_ranges(root.clone(), Map::new());
            let parts = grants.partitions(2);
            inputs.grants = grants.reads;
            let mut ranges = parts?.into_iter();
            (ranges.next()?, ranges.next()?)
        };
        let first = local.widths(root).ok()?.into_iter().map(|n| n as u64).sum();
        inputs.grants = local;
        self.approved.clear();
        let width = output.len() + usize::from(spec.filtered());
        let link = FeedLink { id, columns: (0..width).map(|i| (projection_channel(i), Some(i))).collect() };
        inputs.incoming = Some(link.clone());
        Some(SqlProjection { spec: spec.clone(), first, grants, inputs: sources, link })
    }
}
