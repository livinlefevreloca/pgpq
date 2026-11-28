#![allow(clippy::redundant_closure_call)]

use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::compute::concat;
use arrow_array::builder::GenericByteBuilder;
use arrow_array::types::GenericBinaryType;
use arrow_array::{self, new_empty_array, Array, ArrayRef};
use arrow_array::{
    BooleanArray, Date32Array, Float32Array, Float64Array, GenericListArray, GenericStringArray,
    Int16Array, Int32Array, Int64Array, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, FieldRef};
use std::sync::Arc;

use crate::buffer_view::BufferView;
use crate::encoders::{
    ARRAY_LOWER_BOUND, DATE_INFINITY, DATE_NEG_INFINITY, PG_BASE_DATE_OFFSET,
    PG_BASE_TIMESTAMP_OFFSET_US, TIMESTAMP_INFINITY, TIMESTAMP_NEG_INFINITY,
};
use crate::error::ErrorKind;
use crate::interval::{interval_fields, PgInterval, INTERVAL_SIZE};
use crate::numeric::numeric_to_string;
use crate::pg_schema::{Column, PostgresSchema, PostgresType, MAX_ARRAY_DIMENSIONS};

/// Trait defining the methods needed to decode a Postgres type into an Arrow array
pub(crate) trait Decoder {
    fn decode(&mut self, buf: &mut BufferView) -> Result<(), ErrorKind>;
    fn finish(&mut self, column_len: usize) -> ArrayRef;
    fn name(&self) -> String;
}

macro_rules! impl_decode {
    ($struct_name:ident, $size:expr, $transform:expr, $array_kind:ident) => {
        impl Decoder for $struct_name {
            fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
                let field_size = buf.consume_into_u32()?;
                if field_size == u32::MAX {
                    self.arr.push(None);
                    return Ok(());
                }
                if field_size != $size {
                    return Err(ErrorKind::IncompleteData);
                }

                let data = buf.consume_into_vec_n(field_size as usize)?;
                //
                // Unwrap is safe here because have checked the field size is the expected size
                // above
                let value = $transform(data.try_into().unwrap());
                self.arr.push(Some(value));

                Ok(())
            }

            fn name(&self) -> String {
                self.name.to_string()
            }

            fn finish(&mut self, column_len: usize) -> ArrayRef {
                self.arr.resize(column_len, None);
                // Taking the values resets the decoder for the next batch.
                let data = std::mem::take(&mut self.arr);
                let array = Arc::new($array_kind::from(data));
                array as ArrayRef
            }
        }
    };
}

macro_rules! impl_decode_fallible {
    ($struct_name:ident, $size:expr, $transform:expr, $array_kind:ident) => {
        impl Decoder for $struct_name {
            fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
                let field_size = buf.consume_into_u32()?;

                if field_size == u32::MAX {
                    self.arr.push(None);
                    return Ok(());
                }

                if field_size != $size {
                    return Err(ErrorKind::IncompleteData);
                }

                let data = buf.consume_into_vec_n(field_size as usize)?;

                // Unwrap is safe here because have checked the field size is the expected size
                // above
                match $transform(data.try_into().unwrap()) {
                    Ok(v) => self.arr.push(Some(v)),
                    Err(e) => {
                        // If the error is a decode error, return a decode error with the name of the field
                        return match e {
                            ErrorKind::Decode { reason, .. } => {
                                return Err(ErrorKind::Decode {
                                    reason,
                                    name: self.name.to_string(),
                                })
                            }
                            _ => Err(e),
                        };
                    }
                };

                Ok(())
            }

            fn name(&self) -> String {
                self.name.to_string()
            }

            fn finish(&mut self, column_len: usize) -> ArrayRef {
                self.arr.resize(column_len, None);
                // Taking the values resets the decoder for the next batch.
                let data = std::mem::take(&mut self.arr);
                let array = Arc::new($array_kind::from(data));
                array as ArrayRef
            }
        }
    };
}

macro_rules! impl_decode_variable_size {
    ($struct_name:ident, $transform:expr, $extra_bytes:expr, $array_kind:ident, $offset_size:ident) => {
        impl Decoder for $struct_name {
            fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
                let field_size = buf.consume_into_u32()?;
                if field_size == u32::MAX {
                    self.arr.push(None);
                    return Ok(());
                }

                let field_size = field_size as usize;
                if field_size > buf.remaining() {
                    return Err(ErrorKind::IncompleteData);
                }

                // Skip bytes at the start of the field that are not part of the
                // value, such as jsonb's version byte. The field length counts
                // them, so the value is that many bytes shorter.
                let value_size = field_size
                    .checked_sub($extra_bytes)
                    .ok_or(ErrorKind::IncompleteData)?;
                buf.swallow($extra_bytes);

                let data = buf.consume_into_vec_n(value_size)?;
                match $transform(data.try_into().unwrap()) {
                    Ok(v) => self.arr.push(Some(v)),
                    Err(e) => {
                        // If the error is a decode error, return a decode error with the name of the field
                        return match e {
                            ErrorKind::Decode { reason, .. } => {
                                return Err(ErrorKind::Decode {
                                    reason,
                                    name: self.name.to_string(),
                                })
                            }
                            _ => Err(e),
                        };
                    }
                };

                Ok(())
            }

            fn name(&self) -> String {
                self.name.to_string()
            }

            fn finish(&mut self, column_len: usize) -> ArrayRef {
                self.arr.resize(column_len, None);
                // Taking the values resets the decoder for the next batch.
                let data = std::mem::take(&mut self.arr);
                let array = Arc::new($array_kind::<$offset_size>::from(data));
                array as ArrayRef
            }
        }
    };
}

#[allow(dead_code)]
#[derive(Debug)]
pub struct BooleanDecoder {
    name: String,
    arr: Vec<Option<bool>>,
}

impl_decode!(BooleanDecoder, 1, |b: [u8; 1]| b[0] == 1, BooleanArray);

#[derive(Debug)]
pub struct Int16Decoder {
    name: String,
    arr: Vec<Option<i16>>,
}

impl_decode!(Int16Decoder, 2, i16::from_be_bytes, Int16Array);

#[derive(Debug)]
pub struct Int32Decoder {
    name: String,
    arr: Vec<Option<i32>>,
}

impl_decode!(Int32Decoder, 4, i32::from_be_bytes, Int32Array);

#[derive(Debug)]
pub struct Int64Decoder {
    name: String,
    arr: Vec<Option<i64>>,
}

impl_decode!(Int64Decoder, 8, i64::from_be_bytes, Int64Array);

#[derive(Debug)]
pub struct Float32Decoder {
    name: String,
    arr: Vec<Option<f32>>,
}

impl_decode!(Float32Decoder, 4, f32::from_be_bytes, Float32Array);

#[derive(Debug)]
pub struct Float64Decoder {
    name: String,
    arr: Vec<Option<f64>>,
}

impl_decode!(Float64Decoder, 8, f64::from_be_bytes, Float64Array);

/// Convert Postgres timestamps (microseconds since 2000-01-01) to Arrow timestamps (mircroseconds since 1970-01-01)
#[inline(always)]
fn convert_pg_timestamp_to_arrow_timestamp_microseconds(
    timestamp_us: i64,
) -> Result<i64, ErrorKind> {
    if timestamp_us == TIMESTAMP_INFINITY || timestamp_us == TIMESTAMP_NEG_INFINITY {
        return Ok(timestamp_us);
    }

    // adjust the timestamp from microseconds since 2000-01-01 to microseconds since 1970-01-01 checking for overflows and underflow
    let overflow = || {
        ErrorKind::Decode {
        reason: "Overflow converting microseconds since 2000-01-01 (Postgres) to microseconds since 1970-01-01 (Arrow)".to_string(),
        name: "".to_string(),
    }
    };
    let arrow_timestamp_us = timestamp_us
        .checked_add(PG_BASE_TIMESTAMP_OFFSET_US)
        .ok_or_else(overflow)?;

    // One finite timestamp, in the year 294247, lands on the value that means
    // infinity in Arrow, and would read back as infinity.
    if arrow_timestamp_us == TIMESTAMP_INFINITY {
        return Err(overflow());
    }

    Ok(arrow_timestamp_us)
}

#[derive(Debug)]
pub struct TimestampMicrosecondDecoder {
    name: String,
    arr: Vec<Option<i64>>,
}

impl_decode_fallible!(
    TimestampMicrosecondDecoder,
    8,
    |b| {
        let timestamp_us = i64::from_be_bytes(b);
        convert_pg_timestamp_to_arrow_timestamp_microseconds(timestamp_us)
    },
    TimestampMicrosecondArray
);

#[derive(Debug)]
pub struct TimestampTzMicrosecondDecoder {
    name: String,
    arr: Vec<Option<i64>>,
    timezone: String,
}

impl Decoder for TimestampTzMicrosecondDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        if field_size != 8 {
            return Err(ErrorKind::IncompleteData);
        }

        let data = buf.consume_into_vec_n(field_size as usize)?;
        let timestamp_us = i64::from_be_bytes(data.try_into().unwrap());
        let timestamp_us = convert_pg_timestamp_to_arrow_timestamp_microseconds(timestamp_us)?;
        self.arr.push(Some(timestamp_us));

        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let data = std::mem::take(&mut self.arr);
        let array = Arc::new(
            TimestampMicrosecondArray::from(data).with_timezone(self.timezone.to_string()),
        );
        array as ArrayRef
    }
}

/// Convert Postgres dates (days since 2000-01-01) to Arrow dates (days since 1970-01-01)
#[inline(always)]
fn convert_pg_date_to_arrow_date(date: i32) -> Result<i32, ErrorKind> {
    // Postgres's last and first dates are far from i32's limits, so no finite
    // date lands on the infinities after the shift.
    if date == DATE_INFINITY || date == DATE_NEG_INFINITY {
        return Ok(date);
    }

    date.checked_add(PG_BASE_DATE_OFFSET).ok_or_else(|| ErrorKind::Decode {
        reason: "Overflow converting days since 2000-01-01 (Postgres) to days since 1970-01-01 (Arrow)".to_string(),
        name: "".to_string(),
    })
}

#[derive(Debug)]
pub struct Date32Decoder {
    name: String,
    arr: Vec<Option<i32>>,
}

impl_decode_fallible!(
    Date32Decoder,
    4,
    |b| {
        let date = i32::from_be_bytes(b);
        convert_pg_date_to_arrow_date(date)
    },
    Date32Array
);

#[derive(Debug)]
pub struct Time64MicrosecondDecoder {
    name: String,
    arr: Vec<Option<i64>>,
}

impl_decode!(
    Time64MicrosecondDecoder,
    8,
    i64::from_be_bytes,
    Time64MicrosecondArray
);

/// Decodes an interval column into a struct of months, days and microseconds.
#[derive(Debug)]
pub struct IntervalDecoder {
    name: String,
    arr: Vec<Option<PgInterval>>,
}

impl Decoder for IntervalDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        if field_size as usize != INTERVAL_SIZE {
            return Err(ErrorKind::IncompleteData);
        }

        let data = buf.consume_into_vec_n(INTERVAL_SIZE)?;
        // The length was checked against INTERVAL_SIZE above, so try_into cannot fail.
        self.arr
            .push(Some(PgInterval::decode(data.try_into().unwrap())));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let intervals = std::mem::take(&mut self.arr);

        // A null interval's parts are zero under the struct's null.
        let months =
            Int32Array::from_iter_values(intervals.iter().map(|i| i.map_or(0, |i| i.months)));
        let days = Int32Array::from_iter_values(intervals.iter().map(|i| i.map_or(0, |i| i.days)));
        let microseconds =
            Int64Array::from_iter_values(intervals.iter().map(|i| i.map_or(0, |i| i.microseconds)));

        let validity: Vec<bool> = intervals.iter().map(Option::is_some).collect();
        let nulls = if validity.iter().all(|valid| *valid) {
            None
        } else {
            Some(NullBuffer::from(BooleanBuffer::from(validity)))
        };

        Arc::new(StructArray::new(
            interval_fields(),
            vec![Arc::new(months), Arc::new(days), Arc::new(microseconds)],
            nulls,
        )) as ArrayRef
    }
}

#[derive(Debug)]
pub struct StringDecoder {
    name: String,
    arr: Vec<Option<String>>,
}

impl_decode_variable_size!(
    StringDecoder,
    |b: Vec<u8>| {
        String::from_utf8(b).map_err(|_| ErrorKind::Decode {
            reason: "Invalid UTF-8 string".to_string(),
            name: "".to_string(),
        })
    },
    0,
    GenericStringArray,
    i32
);

#[derive(Debug)]
pub struct BinaryDecoder {
    name: String,
    arr: Vec<Option<Vec<u8>>>,
}

impl Decoder for BinaryDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        let data = buf.consume_into_vec_n(field_size as usize)?;
        self.arr.push(Some(data));

        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let data = std::mem::take(&mut self.arr);
        let mut builder: GenericByteBuilder<GenericBinaryType<i32>> = GenericByteBuilder::new();
        for v in data {
            match v {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }
        Arc::new(builder.finish()) as ArrayRef
    }
}

#[derive(Debug)]
pub struct JsonbDecoder {
    name: String,
    arr: Vec<Option<String>>,
}

impl_decode_variable_size!(
    JsonbDecoder,
    |b: Vec<u8>| {
        String::from_utf8(b).map_err(|_| ErrorKind::Decode {
            reason: "Invalid UTF-8 string".to_string(),
            name: "".to_string(),
        })
    },
    // Remove the first byte which is the version number
    // https://www.postgresql.org/docs/16/datatype-json.html
    1,
    GenericStringArray,
    i32
);

#[derive(Debug)]
pub struct NumericDecoder {
    name: String,
    arr: Vec<Option<String>>,
}

impl_decode_variable_size!(
    NumericDecoder,
    |data: Vec<u8>| numeric_to_string(&data),
    0,
    GenericStringArray,
    i32
);

/// Decodes a Postgres array column into an Arrow List, nested once per
/// dimension.
///
/// Postgres sends an array as its dimension lengths followed by every element
/// in row-major order. The elements go through the inner decoder as one flat
/// run, and each dimension after the first adds a level of list offsets around
/// them. The child fields come from the schema, so a row that is null, empty
/// or holds only null elements does not change the List's type.
#[derive(Debug)]
pub struct ArrayDecoder {
    name: String,
    /// The column's element field, then the element field of each level of
    /// list below it. The last is the field of the array's elements.
    level_fields: Vec<FieldRef>,
    arr: Vec<Option<ArrayRef>>,
    inner: Box<PostgresDecoder>,
}

impl ArrayDecoder {
    fn invalid(&self, reason: String) -> ErrorKind {
        ErrorKind::Decode {
            reason,
            name: self.name.clone(),
        }
    }

    /// Wraps a row's elements in one level of lists for each dimension after
    /// the first, so the result holds one item per index of the first.
    fn nest(&self, elements: ArrayRef, lengths: &[usize]) -> ArrayRef {
        let mut nested = elements;
        // The innermost dimension is wrapped first, in the field of its elements.
        for (length, field) in lengths[1..].iter().zip(&self.level_fields[1..]).rev() {
            let lists = nested.len() / length;
            let offsets: Vec<i32> = (0..=lists).map(|list| (list * length) as i32).collect();
            nested = Arc::new(GenericListArray::new(
                field.clone(),
                OffsetBuffer::new(offsets.into()),
                nested,
                None,
            ));
        }
        nested
    }
}

impl Decoder for ArrayDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        let ndim = buf.consume_into_u32()? as usize;
        let _flags = buf.consume_into_u32()?;
        let _elemtype = buf.consume_into_u32()?;

        // An empty array has no dimensions, and so no elements.
        if ndim == 0 {
            self.arr
                .push(Some(new_empty_array(self.level_fields[0].data_type())));
            return Ok(());
        }

        // The schema fixes the nesting depth, and Arrow cannot hold a row of another.
        if ndim != self.level_fields.len() {
            return Err(self.invalid(format!(
                "a row has an array of {ndim} dimensions but the schema declares {}",
                self.level_fields.len()
            )));
        }

        let mut lengths = Vec::with_capacity(ndim);
        for _ in 0..ndim {
            lengths.push(buf.consume_into_u32()? as usize);
            let lower_bound = buf.consume_into_u32()? as i32;

            // An array such as '[0:2]={1,2,3}' starts at another index, which a list cannot hold.
            if lower_bound != ARRAY_LOWER_BOUND {
                return Err(self.invalid(format!(
                    "an array starts at index {lower_bound} rather than {ARRAY_LOWER_BOUND}"
                )));
            }
        }

        let nitems = lengths.iter().product::<usize>();

        // Postgres sends an empty array with no dimensions, but a zero-length
        // dimension holds no elements either, and has no lists to nest.
        if nitems == 0 {
            self.arr
                .push(Some(new_empty_array(self.level_fields[0].data_type())));
            return Ok(());
        }

        for _ in 0..nitems {
            self.inner.decode(buf)?;
        }
        let elements = self.inner.finish(nitems);
        self.arr.push(Some(self.nest(elements, &lengths)));

        Ok(())
    }

    fn finish(&mut self, _column_len: usize) -> ArrayRef {
        let rows = std::mem::take(&mut self.arr);

        let element_field = &self.level_fields[0];
        let mut offsets = vec![0i32];
        let mut validity = Vec::with_capacity(rows.len());
        let mut elements: Vec<ArrayRef> = vec![];
        for row in rows {
            let end = *offsets.last().unwrap();
            match row {
                None => {
                    offsets.push(end);
                    validity.push(false);
                }
                Some(array) => {
                    offsets.push(end + array.len() as i32);
                    validity.push(true);
                    elements.push(array);
                }
            }
        }

        // concat needs at least one array, and a batch whose rows are all null
        // or empty has none.
        let values = if elements.is_empty() {
            new_empty_array(element_field.data_type())
        } else {
            let element_refs: Vec<&dyn Array> = elements.iter().map(|a| a.as_ref()).collect();
            concat(&element_refs).unwrap()
        };

        let nulls = if validity.iter().all(|valid| *valid) {
            None
        } else {
            Some(NullBuffer::from(BooleanBuffer::from(validity)))
        };

        Arc::new(GenericListArray::new(
            element_field.clone(),
            OffsetBuffer::new(offsets.into()),
            values,
            nulls,
        )) as ArrayRef
    }

    fn name(&self) -> String {
        self.name.to_string()
    }
}

/// The element field of a list type and of each list nested in it, outermost
/// first.
fn list_level_fields(data_type: &DataType) -> Vec<FieldRef> {
    let mut fields = vec![];
    let mut level = data_type;
    while let DataType::List(field) = level {
        fields.push(field.clone());
        level = field.data_type();
    }
    fields
}

//
#[derive(Debug)]
pub enum PostgresDecoder {
    Boolean(BooleanDecoder),
    Int16(Int16Decoder),
    Int32(Int32Decoder),
    Int64(Int64Decoder),
    Float32(Float32Decoder),
    Float64(Float64Decoder),
    Numeric(NumericDecoder),
    TimestampMicrosecond(TimestampMicrosecondDecoder),
    TimestampTzMicrosecond(TimestampTzMicrosecondDecoder),
    Date32(Date32Decoder),
    Time64Microsecond(Time64MicrosecondDecoder),
    Interval(IntervalDecoder),
    String(StringDecoder),
    Binary(BinaryDecoder),
    Jsonb(JsonbDecoder),
    List(ArrayDecoder),
}

pub(crate) fn create_decoders(schema: &PostgresSchema) -> Result<Vec<PostgresDecoder>, ErrorKind> {
    schema
        .iter()
        .map(|(name, column)| PostgresDecoder::new(name, column))
        .collect()
}

impl PostgresDecoder {
    /// The decoder for a column, or an error for a type with no decoder.
    pub fn new(name: &str, column: &Column) -> Result<Self, ErrorKind> {
        let decoder = match column.data_type {
            PostgresType::Bool => PostgresDecoder::Boolean(BooleanDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Int2 => PostgresDecoder::Int16(Int16Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Int4 => PostgresDecoder::Int32(Int32Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Int8 => PostgresDecoder::Int64(Int64Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Float4 => PostgresDecoder::Float32(Float32Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Float8 => PostgresDecoder::Float64(Float64Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Numeric => PostgresDecoder::Numeric(NumericDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Timestamp => {
                PostgresDecoder::TimestampMicrosecond(TimestampMicrosecondDecoder {
                    name: name.to_string(),
                    arr: vec![],
                })
            }
            PostgresType::TimestampTz(ref timezone) => {
                PostgresDecoder::TimestampTzMicrosecond(TimestampTzMicrosecondDecoder {
                    name: name.to_string(),
                    arr: vec![],
                    timezone: timezone.to_string(),
                })
            }
            PostgresType::Date => PostgresDecoder::Date32(Date32Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Time => PostgresDecoder::Time64Microsecond(Time64MicrosecondDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Interval => PostgresDecoder::Interval(IntervalDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Text
            | PostgresType::Char
            | PostgresType::Varchar
            | PostgresType::Json => PostgresDecoder::String(StringDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Jsonb => PostgresDecoder::Jsonb(JsonbDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Bytea => PostgresDecoder::Binary(BinaryDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::List(_) => {
                let level_fields = list_level_fields(&DataType::from(column.data_type.clone()));
                if level_fields.len() > MAX_ARRAY_DIMENSIONS {
                    return Err(ErrorKind::InvalidArrayDimensions {
                        column: name.to_string(),
                        dimensions: level_fields.len(),
                        reason: "an array has 1 to 6 dimensions".to_string(),
                    });
                }
                // Every level holds lists until the last, so the schema's array has an element.
                let element = column.data_type.array_element().unwrap();
                let element_name = level_fields.last().unwrap().name().clone();
                PostgresDecoder::List(ArrayDecoder {
                    name: name.to_string(),
                    level_fields,
                    arr: vec![],
                    inner: Box::new(PostgresDecoder::new(&element_name, element)?),
                })
            }
            PostgresType::Null => {
                return Err(ErrorKind::UnsupportedColumnType {
                    typ: format!("null (column {name})"),
                })
            }
        };
        Ok(decoder)
    }

    pub(crate) fn decode(&mut self, buf: &mut BufferView) -> Result<(), ErrorKind> {
        match *self {
            PostgresDecoder::Boolean(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int16(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int32(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int64(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Float32(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Float64(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Numeric(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::TimestampMicrosecond(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::TimestampTzMicrosecond(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Date32(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Time64Microsecond(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Interval(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::String(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Binary(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Jsonb(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::List(ref mut decoder) => decoder.decode(buf),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn name(&self) -> String {
        match *self {
            PostgresDecoder::Boolean(ref decoder) => decoder.name(),
            PostgresDecoder::Int16(ref decoder) => decoder.name(),
            PostgresDecoder::Int32(ref decoder) => decoder.name(),
            PostgresDecoder::Int64(ref decoder) => decoder.name(),
            PostgresDecoder::Float32(ref decoder) => decoder.name(),
            PostgresDecoder::Float64(ref decoder) => decoder.name(),
            PostgresDecoder::Numeric(ref decoder) => decoder.name(),
            PostgresDecoder::TimestampMicrosecond(ref decoder) => decoder.name(),
            PostgresDecoder::TimestampTzMicrosecond(ref decoder) => decoder.name(),
            PostgresDecoder::Date32(ref decoder) => decoder.name(),
            PostgresDecoder::Time64Microsecond(ref decoder) => decoder.name(),
            PostgresDecoder::Interval(ref decoder) => decoder.name(),
            PostgresDecoder::String(ref decoder) => decoder.name(),
            PostgresDecoder::Binary(ref decoder) => decoder.name(),
            PostgresDecoder::Jsonb(ref decoder) => decoder.name(),
            PostgresDecoder::List(ref decoder) => decoder.name(),
        }
    }

    pub(crate) fn finish(&mut self, column_len: usize) -> ArrayRef {
        match *self {
            PostgresDecoder::Boolean(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int16(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int32(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int64(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Float32(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Float64(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Numeric(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::TimestampMicrosecond(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::TimestampTzMicrosecond(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Date32(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Time64Microsecond(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Interval(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::String(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Binary(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Jsonb(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::List(ref mut decoder) => decoder.finish(column_len),
        }
    }
}
