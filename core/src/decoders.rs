#![allow(clippy::redundant_closure_call)]

use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::concat;
use arrow_array::builder::GenericByteBuilder;
use arrow_array::types::GenericBinaryType;
use arrow_array::{self, new_empty_array, Array, ArrayRef};
use arrow_array::{
    BooleanArray, Date32Array, FixedSizeBinaryArray, Float32Array, Float64Array, GenericListArray,
    GenericStringArray, Int16Array, Int32Array, Int64Array, StringArray, StructArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::DataType;
use std::sync::Arc;

use crate::array::{ArrayHeader, ArrayShape, ListLevels};
use crate::buffer_view::BufferView;
use crate::encoders::{
    DATE_INFINITY, DATE_NEG_INFINITY, PG_BASE_DATE_OFFSET, PG_BASE_TIMESTAMP_OFFSET_US,
    TIMESTAMP_INFINITY, TIMESTAMP_NEG_INFINITY,
};
use crate::error::ErrorKind;
use crate::inet::{inet_fields, PgInet};
use crate::interval::{interval_fields, PgInterval, INTERVAL_SIZE};
use crate::numeric::numeric_to_string;
use crate::pg_schema::{
    Column, PostgresSchema, PostgresType, MACADDR8_SIZE, MACADDR_SIZE, MAX_ARRAY_DIMENSIONS,
    UUID_SIZE,
};
use crate::tid::{tid_fields, PgTid, TID_SIZE};
use crate::timetz::{timetz_fields, PgTimeTz, TIMETZ_SIZE};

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

                let value = $transform(buf.consume_array()?);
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

                match $transform(buf.consume_array()?) {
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

#[derive(Debug)]
pub struct UInt8Decoder {
    name: String,
    arr: Vec<Option<u8>>,
}

impl_decode!(UInt8Decoder, 1, u8::from_be_bytes, UInt8Array);

#[derive(Debug)]
pub struct UInt32Decoder {
    name: String,
    arr: Vec<Option<u32>>,
}

impl_decode!(UInt32Decoder, 4, u32::from_be_bytes, UInt32Array);

#[derive(Debug)]
pub struct UInt64Decoder {
    name: String,
    arr: Vec<Option<u64>>,
}

impl_decode!(UInt64Decoder, 8, u64::from_be_bytes, UInt64Array);

/// Decodes a fixed-size binary type, such as uuid, of N bytes.
#[derive(Debug)]
pub struct FixedSizeBinaryDecoder<const N: usize> {
    name: String,
    arr: Vec<Option<[u8; N]>>,
}

impl<const N: usize> Decoder for FixedSizeBinaryDecoder<N> {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        if field_size as usize != N {
            return Err(ErrorKind::IncompleteData);
        }

        self.arr.push(Some(buf.consume_array()?));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let values = std::mem::take(&mut self.arr);
        // A null value's slot holds zeros under the null.
        let bytes: Vec<u8> = values
            .iter()
            .flat_map(|value| value.unwrap_or([0; N]))
            .collect();
        Arc::new(FixedSizeBinaryArray::new(
            N as i32,
            bytes.into(),
            null_buffer(&values),
        )) as ArrayRef
    }
}

/// Decodes a timetz column into a struct of the local time and its UTC offset.
#[derive(Debug)]
pub struct TimeTzDecoder {
    name: String,
    arr: Vec<Option<PgTimeTz>>,
}

impl Decoder for TimeTzDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        if field_size as usize != TIMETZ_SIZE {
            return Err(ErrorKind::IncompleteData);
        }

        self.arr.push(Some(PgTimeTz::decode(buf.consume_array()?)));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let values = std::mem::take(&mut self.arr);
        let parts: Vec<PgTimeTz> = values.iter().map(|v| v.unwrap_or_default()).collect();
        let time = Time64MicrosecondArray::from_iter_values(parts.iter().map(|p| p.microseconds));
        let offset = Int32Array::from_iter_values(parts.iter().map(|p| p.utc_offset_seconds));

        Arc::new(StructArray::new(
            timetz_fields(),
            vec![Arc::new(time), Arc::new(offset)],
            null_buffer(&values),
        )) as ArrayRef
    }
}

/// Decodes a tid column into a struct of its block and offset.
#[derive(Debug)]
pub struct TidDecoder {
    name: String,
    arr: Vec<Option<PgTid>>,
}

impl Decoder for TidDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        if field_size as usize != TID_SIZE {
            return Err(ErrorKind::IncompleteData);
        }

        self.arr.push(Some(PgTid::decode(buf.consume_array()?)));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let values = std::mem::take(&mut self.arr);
        let parts: Vec<PgTid> = values.iter().map(|v| v.unwrap_or_default()).collect();
        let block = UInt32Array::from_iter_values(parts.iter().map(|p| p.block));
        let offset = UInt16Array::from_iter_values(parts.iter().map(|p| p.offset));

        Arc::new(StructArray::new(
            tid_fields(),
            vec![Arc::new(block), Arc::new(offset)],
            null_buffer(&values),
        )) as ArrayRef
    }
}

/// Decodes an inet or cidr column into a struct of the address as text and
/// the netmask length.
#[derive(Debug)]
pub struct InetDecoder {
    name: String,
    arr: Vec<Option<PgInet>>,
}

impl Decoder for InetDecoder {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let field_size = buf.consume_into_u32()?;
        if field_size == u32::MAX {
            self.arr.push(None);
            return Ok(());
        }

        let data = buf.consume_into_vec_n(field_size as usize)?;
        let inet = PgInet::decode(&data).map_err(|reason| ErrorKind::Decode {
            reason,
            name: self.name.clone(),
        })?;
        self.arr.push(Some(inet));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let values = std::mem::take(&mut self.arr);
        // A null value's slot holds an empty address under the struct's null.
        let address = StringArray::from_iter_values(
            values
                .iter()
                .map(|v| v.map_or_else(String::new, |inet| inet.address.to_string())),
        );
        let netmask_bits =
            UInt8Array::from_iter_values(values.iter().map(|v| v.map_or(0, |i| i.netmask_bits)));

        Arc::new(StructArray::new(
            inet_fields(),
            vec![Arc::new(address), Arc::new(netmask_bits)],
            null_buffer(&values),
        )) as ArrayRef
    }
}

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

        self.arr
            .push(Some(PgInterval::decode(buf.consume_array()?)));
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        let intervals = std::mem::take(&mut self.arr);

        let parts: Vec<PgInterval> = intervals.iter().map(|i| i.unwrap_or_default()).collect();
        let months = Int32Array::from_iter_values(parts.iter().map(|part| part.months));
        let days = Int32Array::from_iter_values(parts.iter().map(|part| part.days));
        let microseconds = Int64Array::from_iter_values(parts.iter().map(|part| part.microseconds));

        Arc::new(StructArray::new(
            interval_fields(),
            vec![Arc::new(months), Arc::new(days), Arc::new(microseconds)],
            null_buffer(&intervals),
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
    levels: ListLevels,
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
    fn nest(&self, elements: ArrayRef, shape: &ArrayShape) -> ArrayRef {
        let mut nested = elements;
        // The innermost dimension is wrapped first, in the field of its elements.
        let levels = shape.inner_lengths().iter().zip(self.levels.inner());
        for (length, field) in levels.rev() {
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

        let header = ArrayHeader::decode(buf, &self.name)?;

        // An empty array has no elements to nest. Postgres sends one with no
        // dimensions, so its dimensions cannot be checked against the schema's.
        if header.shape.is_empty() {
            self.arr
                .push(Some(new_empty_array(self.levels.outer().data_type())));
            return Ok(());
        }

        // The schema fixes the nesting depth, and Arrow cannot hold a row of another.
        if header.shape.dimensions() != self.levels.dimensions() {
            return Err(self.invalid(format!(
                "a row has an array of {} dimensions but the schema declares {}",
                header.shape.dimensions(),
                self.levels.dimensions()
            )));
        }

        let nitems = header.shape.element_count();
        for _ in 0..nitems {
            self.inner.decode(buf)?;
        }
        let elements = self.inner.finish(nitems);
        self.arr.push(Some(self.nest(elements, &header.shape)));

        Ok(())
    }

    fn finish(&mut self, _column_len: usize) -> ArrayRef {
        let rows = std::mem::take(&mut self.arr);
        let nulls = null_buffer(&rows);

        // A null row takes no items, so its offset repeats the one before it.
        let offsets: OffsetBuffer<i32> = OffsetBuffer::from_lengths(
            rows.iter()
                .map(|row| row.as_ref().map_or(0, |items| items.len())),
        );
        let elements: Vec<ArrayRef> = rows.into_iter().flatten().collect();

        // concat needs at least one array, and a batch whose rows are all null
        // or empty has none.
        let values = if elements.is_empty() {
            new_empty_array(self.levels.outer().data_type())
        } else {
            let element_refs: Vec<&dyn Array> = elements.iter().map(|a| a.as_ref()).collect();
            concat(&element_refs).unwrap()
        };

        Arc::new(GenericListArray::new(
            self.levels.outer().clone(),
            offsets,
            values,
            nulls,
        )) as ArrayRef
    }

    fn name(&self) -> String {
        self.name.to_string()
    }
}

/// The null buffer of a column's values, or None when none is null.
fn null_buffer<T>(values: &[Option<T>]) -> Option<NullBuffer> {
    let has_nulls = !values.iter().all(Option::is_some);
    has_nulls.then(|| values.iter().map(Option::is_some).collect())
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
    TimeTz(TimeTzDecoder),
    UInt8(UInt8Decoder),
    UInt32(UInt32Decoder),
    UInt64(UInt64Decoder),
    Uuid(FixedSizeBinaryDecoder<{ UUID_SIZE as usize }>),
    MacAddr(FixedSizeBinaryDecoder<{ MACADDR_SIZE as usize }>),
    MacAddr8(FixedSizeBinaryDecoder<{ MACADDR8_SIZE as usize }>),
    Inet(InetDecoder),
    Tid(TidDecoder),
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
            PostgresType::TimeTz => PostgresDecoder::TimeTz(TimeTzDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Money => PostgresDecoder::Int64(Int64Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::InternalChar => PostgresDecoder::UInt8(UInt8Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Oid(_) => PostgresDecoder::UInt32(UInt32Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Xid8 | PostgresType::PgLsn => PostgresDecoder::UInt64(UInt64Decoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Uuid => PostgresDecoder::Uuid(FixedSizeBinaryDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::MacAddr => PostgresDecoder::MacAddr(FixedSizeBinaryDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::MacAddr8 => PostgresDecoder::MacAddr8(FixedSizeBinaryDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Inet | PostgresType::Cidr => PostgresDecoder::Inet(InetDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Tid => PostgresDecoder::Tid(TidDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Text
            | PostgresType::Char
            | PostgresType::Varchar
            | PostgresType::Name
            | PostgresType::Xml
            | PostgresType::Json => PostgresDecoder::String(StringDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            // jsonpath, like jsonb, is its text after a version byte.
            PostgresType::Jsonb | PostgresType::JsonPath => PostgresDecoder::Jsonb(JsonbDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Bytea => PostgresDecoder::Binary(BinaryDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::List(_) => {
                // A List type always has levels.
                let levels = ListLevels::of(&DataType::from(column.data_type.clone()))
                    .expect("an array's Arrow type is a List");
                if levels.dimensions() > MAX_ARRAY_DIMENSIONS {
                    return Err(ErrorKind::InvalidArrayDimensions {
                        column: name.to_string(),
                        dimensions: levels.dimensions(),
                        reason: "an array has 1 to 6 dimensions".to_string(),
                    });
                }
                let element = column
                    .data_type
                    .array_element()
                    .expect("an array has an element type");
                PostgresDecoder::List(ArrayDecoder {
                    name: name.to_string(),
                    inner: Box::new(PostgresDecoder::new(levels.element().name(), element)?),
                    levels,
                    arr: vec![],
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
            PostgresDecoder::TimeTz(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::UInt8(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::UInt32(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::UInt64(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Uuid(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::MacAddr(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::MacAddr8(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Inet(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Tid(ref mut decoder) => decoder.decode(buf),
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
            PostgresDecoder::TimeTz(ref decoder) => decoder.name(),
            PostgresDecoder::UInt8(ref decoder) => decoder.name(),
            PostgresDecoder::UInt32(ref decoder) => decoder.name(),
            PostgresDecoder::UInt64(ref decoder) => decoder.name(),
            PostgresDecoder::Uuid(ref decoder) => decoder.name(),
            PostgresDecoder::MacAddr(ref decoder) => decoder.name(),
            PostgresDecoder::MacAddr8(ref decoder) => decoder.name(),
            PostgresDecoder::Inet(ref decoder) => decoder.name(),
            PostgresDecoder::Tid(ref decoder) => decoder.name(),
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
            PostgresDecoder::TimeTz(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::UInt8(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::UInt32(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::UInt64(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Uuid(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::MacAddr(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::MacAddr8(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Inet(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Tid(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::String(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Binary(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Jsonb(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::List(ref mut decoder) => decoder.finish(column_len),
        }
    }
}
