//! `min` and `max` of floats per group. DataFusion 55 starts every group at the
//! largest finite number, which then wins over an infinity, and lets a NaN
//! forget all rows before it. Without `GROUP BY`, over windows and in
//! `ORDER BY` it uses the total order, where NaN is the largest. So does this:
//! integers in the order of the floats go through its integer version.
use datafusion::{
    arrow::{
        array::{ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array},
        compute::cast,
        datatypes::{DataType, Field, Float64Type, Int64Type},
    },
    common::{Result, ScalarValue},
    functions_aggregate::min_max::{max_udaf, min_udaf},
    logical_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF,
        SetMonotonicity, Signature, StatisticsArgs, function::AccumulatorArgs,
        utils::AggregateOrderSensitivity,
    },
};
use std::sync::Arc;

/// Replacements for the standard functions of the same names.
pub(super) fn functions() -> [AggregateUDF; 2] {
    [min_udaf(), max_udaf()].map(|standard| AggregateUDF::new_from_impl(Extreme((*standard).clone())))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Extreme(AggregateUDF);

struct Ordinals {
    /// The standard function over 64-bit integers.
    inner: Box<dyn GroupsAccumulator>,
    float: DataType,
}

/// The place of a float in the total order. This is its own inverse.
fn flip(bits: i64) -> i64 {
    bits ^ (((bits >> 63) as u64) >> 1) as i64
}

impl Ordinals {
    /// Any narrower float is exact as `f64`, in the same order.
    fn encode(values: &[ArrayRef]) -> Result<[ArrayRef; 1]> {
        let wide = cast(&values[0], &DataType::Float64)?;
        let ordinals: Int64Array =
            wide.as_primitive::<Float64Type>().unary(|value| flip(value.to_bits() as i64));
        Ok([Arc::new(ordinals)])
    }

    fn decode(&self, ordinals: &ArrayRef) -> Result<ArrayRef> {
        let wide: Float64Array =
            ordinals.as_primitive::<Int64Type>().unary(|value| f64::from_bits(flip(value) as u64));
        Ok(cast(&(Arc::new(wide) as ArrayRef), &self.float)?)
    }
}

impl GroupsAccumulator for Ordinals {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.inner.update_batch(&Self::encode(values)?, groups, filter, total)
    }
    fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.inner.merge_batch(&Self::encode(values)?, groups, total)
    }
    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let ordinals = self.inner.evaluate(emit)?;
        self.decode(&ordinals)
    }
    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let ordinals = self.inner.state(emit)?;
        ordinals.iter().map(|ordinals| self.decode(ordinals)).collect()
    }
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let ordinals = self.inner.convert_to_state(&Self::encode(values)?, filter)?;
        ordinals.iter().map(|ordinals| self.decode(ordinals)).collect()
    }
    fn size(&self) -> usize {
        self.inner.size()
    }
}

impl AggregateUDFImpl for Extreme {
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        let float = args.return_field.data_type().clone();
        if !matches!(float, DataType::Float16 | DataType::Float32 | DataType::Float64) {
            return self.0.create_groups_accumulator(args);
        }
        let return_field = Arc::new(Field::new(args.return_field.name(), DataType::Int64, true));
        let inner = self.0.create_groups_accumulator(AccumulatorArgs { return_field, ..args })?;
        Ok(Box::new(Ordinals { inner, float }))
    }

    fn name(&self) -> &str {
        self.0.name()
    }
    fn signature(&self) -> &Signature {
        self.0.signature()
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.0.return_type(types)
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        self.0.coerce_types(types)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.0.accumulator(args)
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.0.create_sliding_accumulator(args)
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.0.groups_accumulator_supported(args)
    }
    fn is_descending(&self) -> Option<bool> {
        self.0.is_descending()
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.0.order_sensitivity()
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        self.0.inner().reverse_expr()
    }
    fn value_from_stats(&self, args: &StatisticsArgs) -> Option<ScalarValue> {
        self.0.value_from_stats(args)
    }
    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.0.inner().set_monotonicity(data_type)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.0.documentation()
    }
}
