//! Executor-neutral result values and their matchers.

use std::fmt;

use crate::arrow::array::{Array, AsArray};
use crate::arrow::datatypes::{
    DataType as ArrowType, Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType,
};
use crate::expressions::Scalar;
use crate::{KernelError, KernelResult};

/// One decoded cell of an executor's result.
///
/// Values carry no field names or nullability: the runner checks the result schema separately, so
/// a value only records what the executor computed. Structs, arrays and maps are positional.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Byte(i8),
    Short(i16),
    Integer(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    Binary(Vec<u8>),
    /// Days since the Unix epoch.
    Date(i32),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    /// Microseconds since the Unix epoch, no time zone.
    TimestampNtz(i64),
    Decimal {
        bits: i128,
        precision: u8,
        scale: u8,
    },
    Struct(Vec<Value>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

/// What a case accepts for one cell.
#[derive(Debug, Clone)]
pub enum Expected {
    /// Exactly this value. Floats compare bit for bit, except that any NaN matches any NaN.
    Value(Value),
    /// A non-null struct whose fields match positionally.
    Struct(Vec<Expected>),
    /// Any of these, for results the contract leaves open (e.g. NULL struct vs struct of NULLs).
    OneOf(Vec<Expected>),
}

impl Expected {
    /// A NULL cell.
    pub const NULL: Expected = Expected::Value(Value::Null);

    /// Accepts any of `options`.
    pub fn one_of(options: impl IntoIterator<Item = impl Into<Expected>>) -> Self {
        Self::OneOf(options.into_iter().map(Into::into).collect())
    }

    /// Whether `actual` satisfies this expectation.
    pub fn matches(&self, actual: &Value) -> bool {
        match self {
            Expected::Value(expected) => expected.same_as(actual),
            Expected::Struct(fields) => match actual {
                Value::Struct(values) => {
                    fields.len() == values.len()
                        && fields.iter().zip(values).all(|(f, v)| f.matches(v))
                }
                _ => false,
            },
            Expected::OneOf(options) => options.iter().any(|option| option.matches(actual)),
        }
    }
}

impl Value {
    /// Value equality used by the comparator: floats compare bit for bit (so `-0.0 != 0.0`), any
    /// NaN equals any NaN, and map entries compare regardless of entry order.
    pub fn same_as(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Float(a), Value::Float(b)) => {
                a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
            }
            (Value::Double(a), Value::Double(b)) => {
                a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
            }
            (Value::Struct(a), Value::Struct(b)) | (Value::Array(a), Value::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.same_as(b))
            }
            (Value::Map(a), Value::Map(b)) => {
                a.len() == b.len()
                    && a.iter().all(|(key, value)| {
                        b.iter().any(|(other_key, other_value)| {
                            key.same_as(other_key) && value.same_as(other_value)
                        })
                    })
            }
            _ => self == other,
        }
    }
}

impl From<Value> for Expected {
    fn from(value: Value) -> Self {
        Expected::Value(value)
    }
}

impl From<Scalar> for Expected {
    fn from(scalar: Scalar) -> Self {
        Expected::Value(Value::from(scalar))
    }
}

impl From<Scalar> for Value {
    fn from(scalar: Scalar) -> Self {
        match scalar {
            Scalar::Integer(v) => Value::Integer(v),
            Scalar::Long(v) => Value::Long(v),
            Scalar::Short(v) => Value::Short(v),
            Scalar::Byte(v) => Value::Byte(v),
            Scalar::Float(v) => Value::Float(v),
            Scalar::Double(v) => Value::Double(v),
            Scalar::String(v) => Value::String(v),
            Scalar::Boolean(v) => Value::Boolean(v),
            Scalar::Timestamp(v) => Value::Timestamp(v),
            Scalar::TimestampNtz(v) => Value::TimestampNtz(v),
            Scalar::Date(v) => Value::Date(v),
            Scalar::Binary(v) => Value::Binary(v),
            Scalar::Decimal(d) => Value::Decimal {
                bits: d.bits(),
                precision: d.precision(),
                scale: d.scale(),
            },
            Scalar::Null(_) => Value::Null,
            Scalar::Struct(data) => {
                Value::Struct(data.values().iter().cloned().map(Value::from).collect())
            }
            Scalar::Array(data) => Value::Array(
                data.array_elements()
                    .iter()
                    .cloned()
                    .map(Value::from)
                    .collect(),
            ),
            Scalar::Map(data) => Value::Map(
                data.pairs()
                    .iter()
                    .cloned()
                    .map(|(k, v)| (Value::from(k), Value::from(v)))
                    .collect(),
            ),
            // Interval results cannot cross the Arrow boundary as distinct kernel types, so no
            // case expects them; render them so a misuse fails loudly instead of matching.
            Scalar::IntervalYearMonth(_) | Scalar::IntervalDayTime(_) => {
                Value::String(format!("<unsupported expected scalar {scalar:?}>"))
            }
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = |f: &mut fmt::Formatter<'_>, open, close, values: &[Value]| {
            write!(f, "{open}")?;
            for (i, value) in values.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{value}")?;
            }
            write!(f, "{close}")
        };
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Boolean(v) => write!(f, "{v}"),
            Value::Byte(v) => write!(f, "{v}::BYTE"),
            Value::Short(v) => write!(f, "{v}::SHORT"),
            Value::Integer(v) => write!(f, "{v}::INT"),
            Value::Long(v) => write!(f, "{v}::LONG"),
            Value::Float(v) => write!(f, "{v:?}::FLOAT"),
            Value::Double(v) => write!(f, "{v:?}::DOUBLE"),
            Value::String(v) => write!(f, "{v:?}"),
            Value::Binary(v) => {
                write!(f, "X'")?;
                v.iter().try_for_each(|b| write!(f, "{b:02x}"))?;
                write!(f, "'")
            }
            Value::Date(v) => write!(f, "DATE({v})"),
            Value::Timestamp(v) => write!(f, "TIMESTAMP({v})"),
            Value::TimestampNtz(v) => write!(f, "TIMESTAMP_NTZ({v})"),
            Value::Decimal {
                bits,
                precision,
                scale,
            } => write!(f, "{bits}e-{scale}::DECIMAL({precision},{scale})"),
            Value::Struct(values) => list(f, "{", "}", values),
            Value::Array(values) => list(f, "[", "]", values),
            Value::Map(entries) => {
                write!(f, "map(")?;
                for (i, (key, value)) in entries.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{key} -> {value}")?;
                }
                write!(f, ")")
            }
        }
    }
}

impl fmt::Display for Expected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Expected::Value(value) => write!(f, "{value}"),
            Expected::Struct(fields) => {
                write!(f, "{{")?;
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{field}")?;
                }
                write!(f, "}}")
            }
            Expected::OneOf(options) => {
                write!(f, "one of (")?;
                for (i, option) in options.iter().enumerate() {
                    if i > 0 {
                        write!(f, " | ")?;
                    }
                    write!(f, "{option}")?;
                }
                write!(f, ")")
            }
        }
    }
}

/// Decodes row `row` of `array`. Accepts every Arrow representation that kernel's Arrow schema
/// conversion maps to a kernel type (e.g. any string encoding, any timestamp unit).
pub(super) fn decode_cell(array: &dyn Array, row: usize) -> KernelResult<Value> {
    if array
        .logical_nulls()
        .is_some_and(|nulls| nulls.is_null(row))
    {
        return Ok(Value::Null);
    }
    let value = match array.data_type() {
        ArrowType::Null => Value::Null,
        ArrowType::Boolean => Value::Boolean(array.as_boolean().value(row)),
        ArrowType::Int8 => Value::Byte(array.as_primitive::<Int8Type>().value(row)),
        ArrowType::Int16 => Value::Short(array.as_primitive::<Int16Type>().value(row)),
        ArrowType::Int32 => Value::Integer(array.as_primitive::<Int32Type>().value(row)),
        ArrowType::Int64 => Value::Long(array.as_primitive::<Int64Type>().value(row)),
        ArrowType::Float32 => Value::Float(array.as_primitive::<Float32Type>().value(row)),
        ArrowType::Float64 => Value::Double(array.as_primitive::<Float64Type>().value(row)),
        ArrowType::Utf8 => Value::String(array.as_string::<i32>().value(row).to_string()),
        ArrowType::LargeUtf8 => Value::String(array.as_string::<i64>().value(row).to_string()),
        ArrowType::Utf8View => Value::String(array.as_string_view().value(row).to_string()),
        ArrowType::Binary => Value::Binary(array.as_binary::<i32>().value(row).to_vec()),
        ArrowType::LargeBinary => Value::Binary(array.as_binary::<i64>().value(row).to_vec()),
        ArrowType::BinaryView => Value::Binary(array.as_binary_view().value(row).to_vec()),
        ArrowType::FixedSizeBinary(_) => {
            Value::Binary(array.as_fixed_size_binary().value(row).to_vec())
        }
        ArrowType::Date32 => Value::Date(array.as_primitive::<Date32Type>().value(row)),
        ArrowType::Date64 => {
            let millis = array.as_primitive::<Date64Type>().value(row);
            let days = i32::try_from(millis.div_euclid(86_400_000))
                .map_err(|_| KernelError::generic(format!("Date64 {millis} out of range")))?;
            Value::Date(days)
        }
        ArrowType::Timestamp(unit, tz) => {
            let micros = match unit {
                TimeUnit::Microsecond => {
                    array.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Millisecond => {
                    let millis = array.as_primitive::<TimestampMillisecondType>().value(row);
                    millis.checked_mul(1000).ok_or_else(|| {
                        KernelError::generic(format!("timestamp {millis}ms out of range"))
                    })?
                }
                TimeUnit::Nanosecond => array
                    .as_primitive::<TimestampNanosecondType>()
                    .value(row)
                    .div_euclid(1000),
                TimeUnit::Second => {
                    return Err(KernelError::generic(
                        "conformance: second-precision timestamps have no kernel type",
                    ));
                }
            };
            match tz {
                Some(_) => Value::Timestamp(micros),
                None => Value::TimestampNtz(micros),
            }
        }
        ArrowType::Decimal128(precision, scale) => Value::Decimal {
            bits: array.as_primitive::<Decimal128Type>().value(row),
            precision: *precision,
            scale: u8::try_from(*scale)
                .map_err(|_| KernelError::generic(format!("negative decimal scale {scale}")))?,
        },
        ArrowType::Struct(_) => Value::Struct(
            array
                .as_struct()
                .columns()
                .iter()
                .map(|column| decode_cell(column.as_ref(), row))
                .collect::<KernelResult<_>>()?,
        ),
        ArrowType::List(_) => decode_list(array.as_list::<i32>().value(row).as_ref())?,
        ArrowType::LargeList(_) => decode_list(array.as_list::<i64>().value(row).as_ref())?,
        ArrowType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let (keys, values) = (entries.column(0), entries.column(1));
            Value::Map(
                (0..entries.len())
                    .map(|i| Ok((decode_cell(keys, i)?, decode_cell(values, i)?)))
                    .collect::<KernelResult<_>>()?,
            )
        }
        other => {
            return Err(KernelError::generic(format!(
                "conformance: cannot decode result column of Arrow type {other}"
            )));
        }
    };
    Ok(value)
}

fn decode_list(elements: &dyn Array) -> KernelResult<Value> {
    Ok(Value::Array(
        (0..elements.len())
            .map(|i| decode_cell(elements, i))
            .collect::<KernelResult<_>>()?,
    ))
}
