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

/// Bytes of a fixed size that one field holds.
pub(crate) trait FixedBytes: Sized {
    /// Consumes a field: its bytes, or None for a null. A field of another
    /// size is an error.
    fn consume(buf: &mut BufferView) -> Result<Option<Self>, ErrorKind>;
}

impl<const N: usize> FixedBytes for [u8; N] {
    fn consume(buf: &mut BufferView) -> Result<Option<Self>, ErrorKind> {
        buf.consume_fixed_field()
    }
}

/// A Postgres type of fixed size, and the Arrow array its values make.
///
/// Bytes is the type's size as a type, such as [u8; 8], so a decoder reads
/// exactly that many bytes for each field, and convert takes exactly those.
pub(crate) trait FixedSizeType: std::fmt::Debug {
    type Bytes: FixedBytes;
    type Value: Clone + std::fmt::Debug;

    /// The value that a non-null field's bytes hold.
    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind>;

    /// The Arrow array of one batch's values.
    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef;
}

/// Decodes a column of a fixed-size type. The type sets how many bytes each
/// field holds, what they decode to, and the Arrow array they make.
#[derive(Debug)]
pub(crate) struct FixedSizeDecoder<T: FixedSizeType> {
    name: String,
    pg_type: T,
    arr: Vec<Option<T::Value>>,
}

impl<T: FixedSizeType> FixedSizeDecoder<T> {
    fn new(name: &str, pg_type: T) -> Self {
        Self {
            name: name.to_string(),
            pg_type,
            arr: vec![],
        }
    }
}

impl<T: FixedSizeType> Decoder for FixedSizeDecoder<T> {
    fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
        let value = T::Bytes::consume(buf)?
            .map(T::convert)
            .transpose()
            .map_err(|e| e.in_column(&self.name))?;
        self.arr.push(value);
        Ok(())
    }

    fn name(&self) -> String {
        self.name.to_string()
    }

    fn finish(&mut self, column_len: usize) -> ArrayRef {
        self.arr.resize(column_len, None);
        // Taking the values resets the decoder for the next batch.
        self.pg_type.to_array(std::mem::take(&mut self.arr))
    }
}

macro_rules! impl_decode_variable_size {
    ($struct_name:ident, $transform:expr, $extra_bytes:expr, $array_kind:ident, $offset_size:ident) => {
        impl Decoder for $struct_name {
            fn decode(&mut self, buf: &mut BufferView<'_>) -> Result<(), ErrorKind> {
                let value = buf
                    .consume_field()?
                    .map(|mut data| {
                        // Bytes at the start of the field that are not part
                        // of the value, such as jsonb's version byte, are
                        // dropped. A field too short to hold them is cut off.
                        if data.get(..$extra_bytes).is_none() {
                            return Err(ErrorKind::IncompleteData);
                        }
                        data.drain(..$extra_bytes);
                        $transform(data)
                    })
                    .transpose()
                    .map_err(|e| e.in_column(&self.name))?;
                self.arr.push(value);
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

/// bool, one byte that is 1 for true.
#[derive(Debug)]
pub(crate) struct Bool;

impl FixedSizeType for Bool {
    type Bytes = [u8; 1];
    type Value = bool;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(bytes[0] == 1)
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(BooleanArray::from(values))
    }
}

/// int2.
#[derive(Debug)]
pub(crate) struct Int2;

impl FixedSizeType for Int2 {
    type Bytes = [u8; 2];
    type Value = i16;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(i16::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Int16Array::from(values))
    }
}

/// int4.
#[derive(Debug)]
pub(crate) struct Int4;

impl FixedSizeType for Int4 {
    type Bytes = [u8; 4];
    type Value = i32;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(i32::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }
}

/// int8, and money, which is int8 cents.
#[derive(Debug)]
pub(crate) struct Int8;

impl FixedSizeType for Int8 {
    type Bytes = [u8; 8];
    type Value = i64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(i64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Int64Array::from(values))
    }
}

/// float4.
#[derive(Debug)]
pub(crate) struct Float4;

impl FixedSizeType for Float4 {
    type Bytes = [u8; 4];
    type Value = f32;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(f32::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Float32Array::from(values))
    }
}

/// float8.
#[derive(Debug)]
pub(crate) struct Float8;

impl FixedSizeType for Float8 {
    type Bytes = [u8; 8];
    type Value = f64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(f64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Float64Array::from(values))
    }
}

/// time, in microseconds since midnight.
#[derive(Debug)]
pub(crate) struct Time;

impl FixedSizeType for Time {
    type Bytes = [u8; 8];
    type Value = i64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(i64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Time64MicrosecondArray::from(values))
    }
}

/// The single-byte "char" type.
#[derive(Debug)]
pub(crate) struct InternalChar;

impl FixedSizeType for InternalChar {
    type Bytes = [u8; 1];
    type Value = u8;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(bytes[0])
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(UInt8Array::from(values))
    }
}

/// oid, xid, cid and the reg* types, which share one format.
#[derive(Debug)]
pub(crate) struct Oid;

impl FixedSizeType for Oid {
    type Bytes = [u8; 4];
    type Value = u32;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(u32::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(UInt32Array::from(values))
    }
}

/// xid8 and pg_lsn, which share one format.
#[derive(Debug)]
pub(crate) struct UInt64;

impl FixedSizeType for UInt64 {
    type Bytes = [u8; 8];
    type Value = u64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(u64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(UInt64Array::from(values))
    }
}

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

/// timestamp, in microseconds since Arrow's epoch.
#[derive(Debug)]
pub(crate) struct Timestamp;

impl FixedSizeType for Timestamp {
    type Bytes = [u8; 8];
    type Value = i64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        convert_pg_timestamp_to_arrow_timestamp_microseconds(i64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(values))
    }
}

/// timestamptz, in microseconds since Arrow's epoch, labeled with a time zone.
#[derive(Debug)]
pub(crate) struct TimestampTz {
    timezone: String,
}

impl FixedSizeType for TimestampTz {
    type Bytes = [u8; 8];
    type Value = i64;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        convert_pg_timestamp_to_arrow_timestamp_microseconds(i64::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone(self.timezone.to_string()))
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

/// date, in days since Arrow's epoch.
#[derive(Debug)]
pub(crate) struct Date;

impl FixedSizeType for Date {
    type Bytes = [u8; 4];
    type Value = i32;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        convert_pg_date_to_arrow_date(i32::from_be_bytes(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        Arc::new(Date32Array::from(values))
    }
}

/// A fixed-size binary type of N bytes, such as uuid.
#[derive(Debug)]
pub(crate) struct FixedSizeBinary<const N: usize>;

impl<const N: usize> FixedSizeType for FixedSizeBinary<N> {
    type Bytes = [u8; N];
    type Value = [u8; N];

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(bytes)
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        // A null value's slot holds zeros under the null.
        let bytes: Vec<u8> = values
            .iter()
            .flat_map(|value| value.unwrap_or([0; N]))
            .collect();
        Arc::new(FixedSizeBinaryArray::new(
            N as i32,
            bytes.into(),
            null_buffer(&values),
        ))
    }
}

/// timetz, as a struct of the local time and its UTC offset.
#[derive(Debug)]
pub(crate) struct TimeTz;

impl FixedSizeType for TimeTz {
    type Bytes = [u8; TIMETZ_SIZE];
    type Value = PgTimeTz;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(PgTimeTz::decode(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        let parts: Vec<PgTimeTz> = values.iter().map(|v| v.unwrap_or_default()).collect();
        let time = Time64MicrosecondArray::from_iter_values(parts.iter().map(|p| p.microseconds));
        let offset = Int32Array::from_iter_values(parts.iter().map(|p| p.utc_offset_seconds));
        Arc::new(StructArray::new(
            timetz_fields(),
            vec![Arc::new(time), Arc::new(offset)],
            null_buffer(&values),
        ))
    }
}

/// tid, as a struct of its block and offset.
#[derive(Debug)]
pub(crate) struct Tid;

impl FixedSizeType for Tid {
    type Bytes = [u8; TID_SIZE];
    type Value = PgTid;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(PgTid::decode(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        let parts: Vec<PgTid> = values.iter().map(|v| v.unwrap_or_default()).collect();
        let block = UInt32Array::from_iter_values(parts.iter().map(|p| p.block));
        let offset = UInt16Array::from_iter_values(parts.iter().map(|p| p.offset));
        Arc::new(StructArray::new(
            tid_fields(),
            vec![Arc::new(block), Arc::new(offset)],
            null_buffer(&values),
        ))
    }
}

/// interval, as a struct of months, days and microseconds.
#[derive(Debug)]
pub(crate) struct Interval;

impl FixedSizeType for Interval {
    type Bytes = [u8; INTERVAL_SIZE];
    type Value = PgInterval;

    fn convert(bytes: Self::Bytes) -> Result<Self::Value, ErrorKind> {
        Ok(PgInterval::decode(bytes))
    }

    fn to_array(&self, values: Vec<Option<Self::Value>>) -> ArrayRef {
        let parts: Vec<PgInterval> = values.iter().map(|v| v.unwrap_or_default()).collect();
        let months = Int32Array::from_iter_values(parts.iter().map(|p| p.months));
        let days = Int32Array::from_iter_values(parts.iter().map(|p| p.days));
        let microseconds = Int64Array::from_iter_values(parts.iter().map(|p| p.microseconds));
        Arc::new(StructArray::new(
            interval_fields(),
            vec![Arc::new(months), Arc::new(days), Arc::new(microseconds)],
            null_buffer(&values),
        ))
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
        let inet = buf
            .consume_field()?
            .map(|data| PgInet::decode(&data))
            .transpose()
            .map_err(|reason| ErrorKind::Decode {
                reason,
                name: self.name.clone(),
            })?;
        self.arr.push(inet);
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
        self.arr.push(buf.consume_field()?);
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
        // A null array has no header. A non-null one's header and elements
        // fill its length.
        if buf.consume_field_length()?.is_none() {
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

/// The decoder of one column, by the Postgres type it reads.
#[derive(Debug)]
pub(crate) enum PostgresDecoder {
    Bool(FixedSizeDecoder<Bool>),
    Int2(FixedSizeDecoder<Int2>),
    Int4(FixedSizeDecoder<Int4>),
    Int8(FixedSizeDecoder<Int8>),
    Float4(FixedSizeDecoder<Float4>),
    Float8(FixedSizeDecoder<Float8>),
    Numeric(NumericDecoder),
    Timestamp(FixedSizeDecoder<Timestamp>),
    TimestampTz(FixedSizeDecoder<TimestampTz>),
    Date(FixedSizeDecoder<Date>),
    Time(FixedSizeDecoder<Time>),
    Interval(FixedSizeDecoder<Interval>),
    TimeTz(FixedSizeDecoder<TimeTz>),
    InternalChar(FixedSizeDecoder<InternalChar>),
    Oid(FixedSizeDecoder<Oid>),
    UInt64(FixedSizeDecoder<UInt64>),
    Uuid(FixedSizeDecoder<FixedSizeBinary<{ UUID_SIZE as usize }>>),
    MacAddr(FixedSizeDecoder<FixedSizeBinary<{ MACADDR_SIZE as usize }>>),
    MacAddr8(FixedSizeDecoder<FixedSizeBinary<{ MACADDR8_SIZE as usize }>>),
    Inet(InetDecoder),
    Tid(FixedSizeDecoder<Tid>),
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
            PostgresType::Bool => PostgresDecoder::Bool(FixedSizeDecoder::new(name, Bool)),
            PostgresType::Int2 => PostgresDecoder::Int2(FixedSizeDecoder::new(name, Int2)),
            PostgresType::Int4 => PostgresDecoder::Int4(FixedSizeDecoder::new(name, Int4)),
            PostgresType::Int8 | PostgresType::Money => {
                PostgresDecoder::Int8(FixedSizeDecoder::new(name, Int8))
            }
            PostgresType::Float4 => PostgresDecoder::Float4(FixedSizeDecoder::new(name, Float4)),
            PostgresType::Float8 => PostgresDecoder::Float8(FixedSizeDecoder::new(name, Float8)),
            PostgresType::Timestamp => {
                PostgresDecoder::Timestamp(FixedSizeDecoder::new(name, Timestamp))
            }
            PostgresType::Date => PostgresDecoder::Date(FixedSizeDecoder::new(name, Date)),
            PostgresType::Time => PostgresDecoder::Time(FixedSizeDecoder::new(name, Time)),
            PostgresType::Interval => {
                PostgresDecoder::Interval(FixedSizeDecoder::new(name, Interval))
            }
            PostgresType::TimeTz => PostgresDecoder::TimeTz(FixedSizeDecoder::new(name, TimeTz)),
            PostgresType::InternalChar => {
                PostgresDecoder::InternalChar(FixedSizeDecoder::new(name, InternalChar))
            }
            PostgresType::Oid(_) => PostgresDecoder::Oid(FixedSizeDecoder::new(name, Oid)),
            PostgresType::Xid8 | PostgresType::PgLsn => {
                PostgresDecoder::UInt64(FixedSizeDecoder::new(name, UInt64))
            }
            PostgresType::Uuid => {
                PostgresDecoder::Uuid(FixedSizeDecoder::new(name, FixedSizeBinary))
            }
            PostgresType::MacAddr => {
                PostgresDecoder::MacAddr(FixedSizeDecoder::new(name, FixedSizeBinary))
            }
            PostgresType::MacAddr8 => {
                PostgresDecoder::MacAddr8(FixedSizeDecoder::new(name, FixedSizeBinary))
            }
            PostgresType::Tid => PostgresDecoder::Tid(FixedSizeDecoder::new(name, Tid)),
            PostgresType::TimestampTz(ref timezone) => {
                PostgresDecoder::TimestampTz(FixedSizeDecoder::new(
                    name,
                    TimestampTz {
                        timezone: timezone.to_string(),
                    },
                ))
            }
            PostgresType::Numeric => PostgresDecoder::Numeric(NumericDecoder {
                name: name.to_string(),
                arr: vec![],
            }),
            PostgresType::Inet | PostgresType::Cidr => PostgresDecoder::Inet(InetDecoder {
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
            PostgresDecoder::Bool(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int2(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int4(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Int8(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Float4(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Float8(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Numeric(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Timestamp(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::TimestampTz(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Date(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Time(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Interval(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::TimeTz(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::InternalChar(ref mut decoder) => decoder.decode(buf),
            PostgresDecoder::Oid(ref mut decoder) => decoder.decode(buf),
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
            PostgresDecoder::Bool(ref decoder) => decoder.name(),
            PostgresDecoder::Int2(ref decoder) => decoder.name(),
            PostgresDecoder::Int4(ref decoder) => decoder.name(),
            PostgresDecoder::Int8(ref decoder) => decoder.name(),
            PostgresDecoder::Float4(ref decoder) => decoder.name(),
            PostgresDecoder::Float8(ref decoder) => decoder.name(),
            PostgresDecoder::Numeric(ref decoder) => decoder.name(),
            PostgresDecoder::Timestamp(ref decoder) => decoder.name(),
            PostgresDecoder::TimestampTz(ref decoder) => decoder.name(),
            PostgresDecoder::Date(ref decoder) => decoder.name(),
            PostgresDecoder::Time(ref decoder) => decoder.name(),
            PostgresDecoder::Interval(ref decoder) => decoder.name(),
            PostgresDecoder::TimeTz(ref decoder) => decoder.name(),
            PostgresDecoder::InternalChar(ref decoder) => decoder.name(),
            PostgresDecoder::Oid(ref decoder) => decoder.name(),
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
            PostgresDecoder::Bool(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int2(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int4(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Int8(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Float4(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Float8(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Numeric(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Timestamp(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::TimestampTz(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Date(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Time(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Interval(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::TimeTz(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::InternalChar(ref mut decoder) => decoder.finish(column_len),
            PostgresDecoder::Oid(ref mut decoder) => decoder.finish(column_len),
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
