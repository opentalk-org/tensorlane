//! Prepare field lookups and tensor dimensions once per page.
use super::*;
use arrow_schema::Fields;

pub(super) struct Record<'a> {
    padding_left: &'a std::cell::Cell<usize>,
    pub fields: &'a Fields,
    pub indices: HashMap<&'a str, usize>,
    pub shapes: Vec<Option<Box<Shape<'a>>>>,
}
impl<'a> Record<'a> {
    pub(crate) fn new(fields: &'a Fields, budget: &'a std::cell::Cell<usize>) -> tl_core::Result<Self> {
        let mut shapes = Vec::with_capacity(fields.len());
        let mut indices = HashMap::with_capacity(fields.len());
        for (index, field) in fields.iter().enumerate() {
            shapes.push(shape(field, budget)?);
            indices.insert(field.name().as_str(), index);
        }
        Ok(Self { fields, indices, shapes, padding_left: budget })
    }
    /// Let every blob field of the record name a stored file.
    pub(crate) fn accept_files(&mut self) {
        for (field, shape) in self.fields.iter().zip(&mut self.shapes) {
            if file::is_blob(field) {
                *shape = Some(Box::new(Shape::File(Default::default())));
            }
        }
    }

    pub(crate) fn files(self) -> Vec<StoredFile> {
        let named = self.fields.iter().zip(self.shapes).filter_map(|(field, shape)| match *shape? {
            Shape::File(found) => Some((field.name(), found.into_inner())),
            _ => None,
        });
        let file = |field: &str, (row, descriptor)| StoredFile { field: field.into(), row, descriptor };
        named.flat_map(|(field, found)| found.into_iter().map(move |one| file(field, one))).collect()
    }

    // A compact null or {} can allocate a slot in every child. Charge
    // implicit values, including offsets and an allowance for validity.
    pub(crate) fn hidden<E: Error>(&self, i: usize) -> Result<(), E> {
        let bytes = match self.fields[i].data_type() {
            D::Utf8 | D::Binary | D::List(_) => 4,
            ty => ty.primitive_width().unwrap_or(0),
        };
        reserve(self.padding_left, bytes + 1)
    }
}

pub(super) fn reserve<E: Error>(left: &std::cell::Cell<usize>, bytes: usize) -> Result<(), E> {
    let next =
        left.get().checked_sub(bytes).ok_or_else(|| E::custom("implicit padding exceeds block budget"))?;
    left.set(next);
    Ok(())
}

// A list stores the tensor declaration on its element. Preserve outer and
// element nullability independently, but always require dense tensor values.
pub(super) enum Shape<'a> {
    Record(Record<'a>),
    Tensor {
        axes: Vec<usize>,
        element: Field,
        padding_left: &'a std::cell::Cell<usize>,
    },
    /// The stored files that cells of this column name.
    File(file::Found),
}

fn shape<'a>(
    mut field: &'a Field,
    padding_left: &'a std::cell::Cell<usize>,
) -> tl_core::Result<Option<Box<Shape<'a>>>> {
    while let D::List(item) = field.data_type() {
        field = item;
    }
    if let D::Struct(fields) = field.data_type() {
        return Ok(Some(Box::new(Shape::Record(Record::new(fields, padding_left)?))));
    }
    let D::FixedSizeList(item, width) = field.data_type() else {
        return Ok(None);
    };
    let encoded = field.metadata().get("tensorlane.type").ok_or_else(|| invalid("missing tensor type"))?;
    let tl_graph::TypeSpec::Tensor(args) = serde_json::from_str(encoded).map_err(runtime)? else {
        return Err(invalid("expected a tensor declaration"));
    };
    let axes =
        args.iter().skip(1).map(|d| d.parse().map_err(runtime)).collect::<tl_core::Result<Vec<usize>>>()?;
    if axes.is_empty() || axes.iter().try_fold(1usize, |n, d| n.checked_mul(*d)) != Some(*width as usize) {
        return Err(invalid("invalid tensor dimensions"));
    }
    Ok(Some(Box::new(Shape::Tensor {
        axes,
        element: item.as_ref().clone().with_nullable(false),
        padding_left,
    })))
}
