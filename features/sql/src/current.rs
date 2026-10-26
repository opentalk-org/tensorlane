//! `__fg_current(value, recipe, 'v')`: the value where the cell's recipe is the current one,
//! else NULL. A function (not `CASE`) so the column keeps its field metadata, which tells
//! clients how to rebuild values.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, new_null_array};
use arrow::compute::kernels::zip::zip;
use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct Current {
    signature: Signature,
}

impl ScalarUDFImpl for Current {
    fn name(&self) -> &str {
        "__fg_current"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(
            args.arg_fields[0].as_ref().clone().with_nullable(true),
        ))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let [value, recipe, current] = args.args.as_slice() else {
            return exec_err!("__fg_current takes 3 arguments");
        };
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(current))) = current else {
            return exec_err!("__fg_current needs a recipe literal");
        };
        let value = value.to_array(n)?;
        let recipe = recipe.to_array(n)?;
        let current = fg_core::Key::from_hex(current).map(|k| k.stored());
        let keep = BooleanArray::from(
            (0..n)
                .map(|i| current.is_some() && fg_tables::key_at(recipe.as_ref(), i) == current)
                .collect::<Vec<_>>(),
        );
        let nulls = new_null_array(value.data_type(), n);
        Ok(ColumnarValue::Array(zip(&keep, &value, &nulls)?))
    }
}

pub(crate) fn udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Current {
        signature: Signature::any(3, Volatility::Immutable),
    })
}
