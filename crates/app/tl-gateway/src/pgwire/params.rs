//! Values of parameters. They reach the engine as values, never as SQL.
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, TimestampMicrosecondArray};
use arrow_cast::display::array_value_to_string;
use tl_api::{Parameters, Scalar};

use super::binary::{EPOCH_DAYS, EPOCH_MICROS};
use super::refusal::Refusal;

const BOOL: u32 = 16;
const INT8: u32 = 20;
const INT2: u32 = 21;
const INT4: u32 = 23;
const TEXT: u32 = 25;
const OID: u32 = 26;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const DATE: u32 = 1082;
const TIMESTAMP: u32 = 1114;
const TIMESTAMPTZ: u32 = 1184;

/// The type that a statement casts a parameter to, by its name in SQL. Text can stand for all others.
fn named(name: &str) -> u32 {
    match name.to_ascii_lowercase().as_str() {
        "bool" | "boolean" => BOOL,
        "smallint" | "int2" => INT2,
        "int" | "integer" | "int4" => INT4,
        "bigint" | "int8" => INT8,
        "real" | "float4" => FLOAT4,
        "double" | "float" | "float8" => FLOAT8,
        "date" => DATE,
        "timestamp" => TIMESTAMP,
        "timestamptz" => TIMESTAMPTZ,
        _ => TEXT,
    }
}

/// The type of each parameter: what the client says, or else what the statement casts it to.
pub(super) fn types(declared: &[u32], casts: &[Option<&str>]) -> Vec<u32> {
    let count = declared.len().max(casts.len());
    let one = |at: usize| match declared.get(at) {
        Some(declared) if *declared != 0 => *declared,
        _ => casts.get(at).copied().flatten().map_or(TEXT, named),
    };
    (0..count).map(one).collect()
}

/// Values that stand for others of the same types, to check a statement before there are any.
pub(super) fn samples(types: &[u32]) -> Parameters {
    let one = |oid: &u32| match *oid {
        BOOL => Scalar::Bool(false),
        INT2 | INT4 | INT8 | OID => Scalar::Int(1),
        FLOAT4 | FLOAT8 => Scalar::Float(1.0),
        // A text could be compared with something that it cannot be converted to.
        _ => Scalar::Null,
    };
    Parameters { positional: types.iter().map(one).collect(), ..Default::default() }
}

/// Read the value of a parameter, which has this type.
pub(super) fn decode(oid: u32, binary: bool, value: &[u8]) -> Result<Scalar, Refusal> {
    let read = if binary { from_binary(oid, value) } else { from_text(oid, value) };
    match read {
        Ok(Some(Scalar::Float(value))) if !value.is_finite() => {
            Err(Refusal::new("22003", "parameters cannot be infinite or NaN"))
        }
        Ok(Some(value)) => Ok(value),
        Ok(None) => {
            let format = if binary { "binary" } else { "text" };
            let message =
                format!("parameters of type {oid} are not supported as {format}, send text instead");
            Err(Refusal::new("0A000", message))
        }
        Err(sqlstate) => Err(Refusal::new(sqlstate, format!("invalid value for a parameter of type {oid}"))),
    }
}

/// `None` for a type without support, otherwise the value or the SQLSTATE of what is wrong with it.
type Decoded = Result<Option<Scalar>, &'static str>;

fn from_text(oid: u32, value: &[u8]) -> Decoded {
    const INVALID: &str = "22P02";
    let text = std::str::from_utf8(value).map_err(|_| "22021")?;
    let trimmed = text.trim();
    let int = |min: i64, max: i64| match trimmed.parse::<i64>() {
        Ok(value) if (min..=max).contains(&value) => Ok(Scalar::Int(value)),
        Ok(_) => Err("22003"),
        Err(_) => Err(INVALID),
    };
    Ok(Some(match oid {
        BOOL => match trimmed.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Scalar::Bool(true),
            "f" | "false" | "n" | "no" | "off" | "0" => Scalar::Bool(false),
            _ => return Err(INVALID),
        },
        INT2 => int(i16::MIN.into(), i16::MAX.into())?,
        INT4 => int(i32::MIN.into(), i32::MAX.into())?,
        INT8 => int(i64::MIN, i64::MAX)?,
        OID => int(0, u32::MAX.into())?,
        // A client that sends 0.1 as a float4 means the same value as in binary.
        FLOAT4 => Scalar::Float(trimmed.parse::<f32>().map_err(|_| INVALID)?.into()),
        FLOAT8 => Scalar::Float(trimmed.parse().map_err(|_| INVALID)?),
        _ if textual(oid) => Scalar::Text(text.to_owned()),
        // SQL reads these from text, as it would in a statement: json, time and uuid too.
        DATE | TIMESTAMP | TIMESTAMPTZ | 114 | 1083 | 2950 => Scalar::Text(text.to_owned()),
        _ => return Ok(None),
    }))
}

/// Text, varchar, char, name and what has no type, whose binary form is the text itself.
fn textual(oid: u32) -> bool {
    matches!(oid, TEXT | 1043 | 1042 | 19 | 705)
}

fn from_binary(oid: u32, value: &[u8]) -> Decoded {
    fn exactly<const N: usize>(value: &[u8]) -> Result<[u8; N], &'static str> {
        value.try_into().map_err(|_| "22P03")
    }
    let shown = |array: ArrayRef| array_value_to_string(&array, 0).map(Scalar::Text).map_err(|_| "22008");
    Ok(Some(match oid {
        BOOL => Scalar::Bool(exactly::<1>(value)? != [0]),
        INT2 => Scalar::Int(i16::from_be_bytes(exactly(value)?).into()),
        INT4 => Scalar::Int(i32::from_be_bytes(exactly(value)?).into()),
        INT8 => Scalar::Int(i64::from_be_bytes(exactly(value)?)),
        OID => Scalar::Int(u32::from_be_bytes(exactly(value)?).into()),
        FLOAT4 => Scalar::Float(f32::from_be_bytes(exactly(value)?).into()),
        FLOAT8 => Scalar::Float(f64::from_be_bytes(exactly(value)?)),
        DATE => {
            let days = i32::from_be_bytes(exactly(value)?).checked_add(EPOCH_DAYS).ok_or("22008")?;
            shown(Arc::new(Date32Array::from(vec![days])))?
        }
        TIMESTAMP | TIMESTAMPTZ => {
            let micros = i64::from_be_bytes(exactly(value)?).checked_add(EPOCH_MICROS).ok_or("22008")?;
            let zone = (oid == TIMESTAMPTZ).then_some("+00:00");
            shown(Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_timezone_opt(zone)))?
        }
        _ if textual(oid) => Scalar::Text(std::str::from_utf8(value).map_err(|_| "22021")?.to_owned()),
        _ => return Ok(None),
    }))
}

#[test]
fn values_have_the_type_of_their_parameter() {
    let read = |oid, binary, value: &[u8]| {
        decode(oid, binary, value).map(|value| format!("{value:?}")).map_err(|refusal| refusal.sqlstate)
    };
    for (oid, value, expected) in [
        (INT4, &b"-7"[..], Ok("Int(-7)")),
        (INT2, b"40000", Err("22003")),
        (INT8, b"1; DROP", Err("22P02")),
        (BOOL, b"t", Ok("Bool(true)")),
        (BOOL, b"maybe", Err("22P02")),
        (FLOAT8, b"1.5", Ok("Float(1.5)")),
        (FLOAT8, b"0.1", Ok("Float(0.1)")),
        (FLOAT4, b"0.1", Ok("Float(0.10000000149011612)")),
        (FLOAT4, b"1e39", Err("22003")),
        (FLOAT8, b"NaN", Err("22003")),
        (TEXT, b"it's", Ok("Text(\"it's\")")),
        (TEXT, b"\xff", Err("22021")),
        (DATE, b"2020-02-03", Ok("Text(\"2020-02-03\")")),
        (1700, b"1.10", Err("0A000")),
    ] {
        assert_eq!(read(oid, false, value), expected.map(str::to_owned), "{oid}");
    }
    for (oid, value, expected) in [
        (INT2, &[0xff, 0xfe][..], Ok("Int(-2)")),
        (INT4, &[0, 0, 1, 0], Ok("Int(256)")),
        (INT8, &[0, 0, 1, 0], Err("22P03")),
        (FLOAT4, &0.1f32.to_be_bytes(), Ok("Float(0.10000000149011612)")),
        (DATE, &1i32.to_be_bytes(), Ok("Text(\"2000-01-02\")")),
        (DATE, &i32::MAX.to_be_bytes(), Err("22008")),
        (TIMESTAMP, &1_000_000i64.to_be_bytes(), Ok("Text(\"2000-01-01T00:00:01\")")),
        (TIMESTAMPTZ, &0i64.to_be_bytes(), Ok("Text(\"2000-01-01T00:00:00Z\")")),
        (17, b"\x01", Err("0A000")),
    ] {
        assert_eq!(read(oid, true, value), expected.map(str::to_owned), "{oid}");
    }
    assert_eq!(types(&[0, INT2], &[Some("int"), Some("text"), None]), [INT4, INT2, TEXT]);
    let zoned = crate::sql::casts("SELECT $1::timestamp with time zone, $2::timestamp").unwrap();
    assert_eq!(types(&[], &zoned), [TIMESTAMPTZ, TIMESTAMP]);
}
