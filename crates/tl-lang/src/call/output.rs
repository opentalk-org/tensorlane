use super::{Compiler, Field, Map, OutputDelivery, Result, Schema, TypeSpec, invalid};
use crate::leaf::Annotation;

pub(super) struct Outputs {
    pub delivery: OutputDelivery,
    pub fields: Map<String, Schema>,
    pub records: Map<String, String>,
}

impl Compiler<'_> {
    pub(super) fn outputs(
        &self,
        file: &str,
        annotation: Annotation,
        vectorized: bool,
        keys: &Schema,
    ) -> Result<Outputs> {
        use Annotation::*;
        let logical = if vectorized { remove_batch(annotation)? } else { annotation };
        let (delivery, item) = match logical {
            List(inner) => (OutputDelivery::List, *inner),
            Iterator(inner) => (OutputDelivery::Iterator, *inner),
            Tuple(parts) if parts.iter().all(|p| matches!(p, List(_))) => {
                let items = parts
                    .into_iter()
                    .map(|p| match p {
                        List(inner) => *inner,
                        _ => unreachable!(),
                    })
                    .collect();
                (OutputDelivery::Independent, Tuple(items))
            }
            item => (OutputDelivery::Single, item),
        };
        let ports = match item {
            Union(names) => {
                names.into_iter().map(|name| (name.clone(), Cell(TypeSpec::Named(name)))).collect()
            }
            Tuple(parts) => parts.into_iter().enumerate().map(|(i, part)| (i.to_string(), part)).collect(),
            one => vec![(String::new(), one)],
        };
        let mut outputs = Map::new();
        let mut records = Map::new();
        for (port, part) in ports {
            let fields = match part.cell()? {
                TypeSpec::Named(name) => {
                    let schema = self.idx.leaf_record(file, &name)?;
                    records.insert(port.clone(), name);
                    schema
                }
                ty => vec![Field::new("value", ty)],
            };
            if let Some(key) = keys.iter().find(|k| fields.iter().any(|f| f.name == k.name)) {
                return Err(invalid(format!(
                    "grouping column '{}' collides with an output field. Rename one of them",
                    key.name
                )));
            }
            let mut schema = keys.clone();
            schema.extend(fields);
            outputs.insert(port, schema);
        }
        Ok(Outputs { delivery, fields: outputs, records })
    }
}

fn remove_batch(annotation: Annotation) -> Result<Annotation> {
    use Annotation::*;
    match annotation {
        List(inner) => Ok(*inner),
        Iterator(inner) => {
            if let Tuple(mut parts) = *inner
                && parts.len() == 2
                && parts[0] == Cell(TypeSpec::Int)
            {
                return Ok(Iterator(Box::new(parts.remove(1))));
            }
            Err(invalid("batched expansion must yield (parent_index, child)"))
        }
        _ => Err(invalid("batched calls require an aligned outer list")),
    }
}

impl Compiler<'_> {
    pub(crate) fn bind_outputs(
        &mut self,
        file: &str,
        op: &str,
        args: &crate::syntax::Arguments,
        binding: &crate::Binding,
    ) -> Result<()> {
        let first = crate::key(file, &binding.names[0]);
        let (node, origins) = self.call(&first, op, args, None)?;
        let positional = node.outputs.contains_key("0");
        if positional != binding.variants.is_empty() {
            return Err(invalid("bind tuples by position and union alternatives by record type"));
        }
        if binding.names.len() != node.outputs.len() {
            return Err(invalid(format!("{op} produces {} output ports", node.outputs.len())));
        }
        let ports = if positional {
            (0..binding.names.len()).map(|i| i.to_string()).collect::<Vec<_>>()
        } else {
            binding
                .variants
                .iter()
                .map(|name| Ok(self.idx.record_definition(file, name)?.0.clone()))
                .collect::<Result<Vec<_>>>()?
        };
        if ports.iter().collect::<crate::Set<_>>().len() != ports.len()
            || ports.iter().any(|name| !node.outputs.contains_key(name))
        {
            return Err(invalid(format!("bind each record type of {op} exactly once")));
        }
        let aligned = positional
            && matches!(&node.kind,crate::OpKind::Compute { call,.. } if call.output != OutputDelivery::Independent);
        // A shared operation may already exist under other display names.
        let mut schemas = node.outputs.clone();
        let row = self.emit(&first, node, binding.temp)?.row;
        for (i, (name, port)) in binding.names.iter().zip(ports).enumerate() {
            let target = crate::key(file, name);
            let fields = schemas.remove(&port).expect("checked output port");
            if !positional {
                self.records.insert(target.clone(), port.clone());
            }
            let mut table = crate::port(crate::InputRef { port: Some(port), ..row.clone() }, fields);
            table.origins.clone_from(&origins);
            table.ephemeral = binding.temp;
            if aligned && i != 0 {
                self.alias(&target, &first);
            }
            self.bind_table(target, table);
        }
        Ok(())
    }
}
