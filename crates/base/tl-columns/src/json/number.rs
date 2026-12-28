//! Numbers a JSON reader would lose, which an SDK therefore sends as text,
//! as query answers do. Every other number stays a JSON number, so text is
//! never quietly taken for one.
use super::Cell;
use arrow_schema::DataType as D;
use serde::de::{Error, Visitor};

/// The largest integer every JSON reader keeps exact.
const EXACT: u64 = (1 << 53) - 1;

pub(super) fn text<E: Error>(cell: Cell<'_>, value: &str) -> Result<(), E> {
    let float = matches!(cell.0.data_type(), D::Float32 | D::Float64);
    match value {
        "NaN" if float => return cell.special(f64::NAN),
        "Infinity" if float => return cell.special(f64::INFINITY),
        "-Infinity" if float => return cell.special(f64::NEG_INFINITY),
        _ => {}
    }
    // One spelling per number: no sign, space or zero that reads as another.
    if let Ok(number) = value.parse::<i64>()
        && number.unsigned_abs() > EXACT
        && number.to_string() == value
    {
        return cell.visit_i64(number);
    }
    if let Ok(number) = value.parse::<u64>()
        && number > EXACT
        && number.to_string() == value
    {
        return cell.visit_u64(number);
    }
    Err(E::custom("expected a JSON number"))
}
