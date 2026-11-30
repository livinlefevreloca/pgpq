#![allow(clippy::redundant_closure_call)]

use arrow_array::cast::AsArray;
use arrow_array::{self, Array, ArrayRef, ArrowNativeTypeOp, GenericListArray, OffsetSizeTrait};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use bytes::{BufMut, BytesMut};
use enum_dispatch::enum_dispatch;
use std::collections::HashMap;
use std::{any::type_name, convert::identity, sync::Arc};

use crate::array::{ArrayHeader, ArrayShape, ListLevels};
use crate::bit_string::is_bit_string_struct;
use crate::error::ErrorKind;
use crate::geometric::{geometric_type, point_fields};
use crate::inet::{is_inet_struct, PgInet, ADDRESS_FIELD, NETMASK_BITS_FIELD};
use crate::interval::{
    is_interval_struct, PgInterval, DAYS_FIELD, INTERVAL_SIZE, MICROSECONDS_FIELD, MONTHS_FIELD,
};
use crate::numeric::string_to_numeric;
use crate::pg_schema::{
    Column, OidKind, PostgresType, RangeKind, TypeSize, MAX_ARRAY_DIMENSIONS, PG_TYPE_METADATA_KEY,
};
use crate::range::{range_element, LOWER_FIELD};
use crate::struct_fields::fields_match;
use crate::text_search::{is_lexeme_struct, is_tsquery_node_struct};
use crate::tid::{is_tid_struct, PgTid, BLOCK_FIELD, OFFSET_FIELD, TID_SIZE};
use crate::timetz::{is_timetz_struct, PgTimeTz, TIMETZ_SIZE, TIME_FIELD, UTC_OFFSET_FIELD};
use crate::value_encoders::{
    BitStringColumn, BoxColumn, CircleColumn, ColumnEncoder, LineColumn, LsegColumn,
    MultirangeEncoder, PathColumn, PointColumn, PolygonColumn, RangeEncoder, TsQueryColumn,
    TsVectorColumn,
};

#[inline]
pub(crate) fn downcast_checked<'a, T: 'static>(
    arr: &'a dyn Array,
    field: &str,
) -> Result<&'a T, ErrorKind> {
    match arr.as_any().downcast_ref::<T>() {
        Some(v) => Ok(v),
        None => Err(ErrorKind::mismatched_column_type(
            field,
            type_name::<T>(),
            arr.data_type(),
        )),
    }
}

#[enum_dispatch]
pub trait Encode: std::fmt::Debug {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind>;
    fn size_hint(&self) -> Result<usize, ErrorKind>;
}

#[enum_dispatch(Encode)]
#[derive(Debug)]
pub enum Encoder<'a> {
    Boolean(BooleanEncoder<'a>),
    UInt8(UInt8Encoder<'a>),
    UInt16(UInt16Encoder<'a>),
    UInt32(UInt32Encoder<'a>),
    Int8(Int8Encoder<'a>),
    Int16(Int16Encoder<'a>),
    Int32(Int32Encoder<'a>),
    Int64(Int64Encoder<'a>),
    Float16(Float16Encoder<'a>),
    Float32(Float32Encoder<'a>),
    Float64(Float64Encoder<'a>),
    TimestampMicrosecond(TimestampMicrosecondEncoder<'a>),
    TimestampMillisecond(TimestampMillisecondEncoder<'a>),
    TimestampSecond(TimestampSecondEncoder<'a>),
    Date32(Date32Encoder<'a>),
    Time32Millisecond(Time32MillisecondEncoder<'a>),
    Time32Second(Time32SecondEncoder<'a>),
    Time64Microsecond(Time64MicrosecondEncoder<'a>),
    DurationMicrosecond(DurationMicrosecondEncoder<'a>),
    DurationMillisecond(DurationMillisecondEncoder<'a>),
    DurationSecond(DurationSecondEncoder<'a>),
    IntervalMonthDayNano(IntervalMonthDayNanoEncoder<'a>),
    Interval(IntervalEncoder<'a>),
    TimeTz(TimeTzEncoder<'a>),
    InternalChar(InternalCharEncoder<'a>),
    Oid(OidEncoder<'a>),
    UInt64(UInt64Encoder<'a>),
    FixedSizeBinary(FixedSizeBinaryEncoder<'a>),
    Inet(InetEncoder<'a>),
    Tid(TidEncoder<'a>),
    Point(ColumnEncoder<'a, PointColumn<'a>>),
    Line(ColumnEncoder<'a, LineColumn<'a>>),
    Lseg(ColumnEncoder<'a, LsegColumn<'a>>),
    Box(ColumnEncoder<'a, BoxColumn<'a>>),
    Circle(ColumnEncoder<'a, CircleColumn<'a>>),
    Path(ColumnEncoder<'a, PathColumn<'a>>),
    Polygon(ColumnEncoder<'a, PolygonColumn<'a>>),
    BitString(ColumnEncoder<'a, BitStringColumn<'a>>),
    TsVector(ColumnEncoder<'a, TsVectorColumn<'a>>),
    TsQuery(ColumnEncoder<'a, TsQueryColumn<'a>>),
    Range(RangeEncoder<'a>),
    Multirange(MultirangeEncoder<'a>),
    Binary(BinaryEncoder<'a>),
    LargeBinary(LargeBinaryEncoder<'a>),
    String(StringEncoder<'a>),
    LargeString(LargeStringEncoder<'a>),
    List(ListEncoder<'a>),
    LargeList(LargeListEncoder<'a>),
}

#[inline]
const fn type_size_fixed(size: TypeSize) -> usize {
    match size {
        TypeSize::Fixed(v) => v,
        _ => panic!("attempted to extract a fixed size for a variable sized type"),
    }
}

macro_rules! impl_encode {
    ($struct_name:ident, $field_size:expr, $transform:expr, $write:expr) => {
        impl<'a> Encode for $struct_name<'a> {
            fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
                if self.arr.is_null(row) {
                    buf.put_i32(-1)
                } else {
                    buf.put_i32($field_size as i32);
                    let v = self.arr.value(row);
                    let tv = $transform(v);
                    $write(buf, tv);
                }
                Ok(())
            }
            fn size_hint(&self) -> Result<usize, ErrorKind> {
                let null_count = self.arr.null_count();
                let item_count = self.arr.len();
                Ok((item_count - null_count) * $field_size + item_count)
            }
        }
    };
}

macro_rules! impl_encode_fallible {
    ($struct_name:ident, $field_size:expr, $transform:expr, $write:expr) => {
        impl<'a> Encode for $struct_name<'a> {
            fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
                if self.arr.is_null(row) {
                    buf.put_i32(-1)
                } else {
                    buf.put_i32($field_size as i32);
                    let v = self.arr.value(row);
                    let tv = $transform(&self.field, v)?;
                    $write(buf, tv);
                }
                Ok(())
            }
            fn size_hint(&self) -> Result<usize, ErrorKind> {
                let null_count = self.arr.null_count();
                let item_count = self.arr.len();
                Ok((item_count - null_count) * $field_size + item_count)
            }
        }
    };
}

#[derive(Debug)]
pub struct BooleanEncoder<'a> {
    arr: &'a arrow_array::BooleanArray,
}
impl_encode!(
    BooleanEncoder,
    type_size_fixed(PostgresType::Bool.size()),
    u8::from,
    BufMut::put_u8
);

#[derive(Debug)]
pub struct UInt8Encoder<'a> {
    arr: &'a arrow_array::UInt8Array,
}
impl_encode!(
    UInt8Encoder,
    type_size_fixed(PostgresType::Int2.size()),
    i16::from,
    BufMut::put_i16
);

#[derive(Debug)]
pub struct UInt16Encoder<'a> {
    arr: &'a arrow_array::UInt16Array,
}
impl_encode!(
    UInt16Encoder,
    type_size_fixed(PostgresType::Int4.size()),
    i32::from,
    BufMut::put_i32
);

#[derive(Debug)]
pub struct UInt32Encoder<'a> {
    arr: &'a arrow_array::UInt32Array,
}
impl_encode!(
    UInt32Encoder,
    type_size_fixed(PostgresType::Int8.size()),
    i64::from,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct Int8Encoder<'a> {
    arr: &'a arrow_array::Int8Array,
}
impl_encode!(
    Int8Encoder,
    type_size_fixed(PostgresType::Int2.size()),
    i16::from,
    BufMut::put_i16
);

#[derive(Debug)]
pub struct Int16Encoder<'a> {
    arr: &'a arrow_array::Int16Array,
}
impl_encode!(
    Int16Encoder,
    type_size_fixed(PostgresType::Int2.size()),
    identity,
    BufMut::put_i16
);

#[derive(Debug)]
pub struct Int32Encoder<'a> {
    arr: &'a arrow_array::Int32Array,
}
impl_encode!(
    Int32Encoder,
    type_size_fixed(PostgresType::Int4.size()),
    identity,
    BufMut::put_i32
);

#[derive(Debug)]
pub struct Int64Encoder<'a> {
    arr: &'a arrow_array::Int64Array,
}
impl_encode!(
    Int64Encoder,
    type_size_fixed(PostgresType::Int8.size()),
    identity,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct Float16Encoder<'a> {
    arr: &'a arrow_array::Float16Array,
}
impl_encode!(
    Float16Encoder,
    type_size_fixed(PostgresType::Float4.size()),
    f32::from,
    BufMut::put_f32
);

#[derive(Debug)]
pub struct Float32Encoder<'a> {
    arr: &'a arrow_array::Float32Array,
}
impl_encode!(
    Float32Encoder,
    type_size_fixed(PostgresType::Float4.size()),
    identity,
    BufMut::put_f32
);

#[derive(Debug)]
pub struct Float64Encoder<'a> {
    arr: &'a arrow_array::Float64Array,
}
impl_encode!(
    Float64Encoder,
    type_size_fixed(PostgresType::Float8.size()),
    identity,
    BufMut::put_f64
);

/// Encodes a UInt8 column as the single-byte "char" type.
#[derive(Debug)]
pub struct InternalCharEncoder<'a> {
    arr: &'a arrow_array::UInt8Array,
}
impl_encode!(
    InternalCharEncoder,
    type_size_fixed(PostgresType::InternalChar.size()),
    identity,
    BufMut::put_u8
);

/// Encodes a UInt32 column as oid, xid, cid or a reg* type, which share one
/// format.
#[derive(Debug)]
pub struct OidEncoder<'a> {
    arr: &'a arrow_array::UInt32Array,
}
impl_encode!(
    OidEncoder,
    type_size_fixed(PostgresType::Oid(OidKind::Oid).size()),
    identity,
    BufMut::put_u32
);

/// Encodes a UInt64 column as xid8 or pg_lsn, which share one format.
#[derive(Debug)]
pub struct UInt64Encoder<'a> {
    arr: &'a arrow_array::UInt64Array,
}
impl_encode!(
    UInt64Encoder,
    type_size_fixed(PostgresType::Xid8.size()),
    identity,
    BufMut::put_u64
);

pub(crate) const PG_BASE_TIMESTAMP_OFFSET_US: i64 = 946_684_800_000_000; // microseconds between 2000-01-01 at midnight (Postgres's epoch) and 1970-01-01 (Arrow's / UNIX epoch)
const PG_BASE_TIMESTAMP_OFFSET_MS: i64 = 946_684_800_000; // milliseconds between 2000-01-01 at midnight (Postgres's epoch) and 1970-01-01 (Arrow's / UNIX epoch)
const PG_BASE_TIMESTAMP_OFFSET_S: i64 = 946_684_800; // seconds between 2000-01-01 at midnight (Postgres's epoch) and 1970-01-01 (Arrow's / UNIX epoch)

/// Postgres stores timestamp 'infinity' and '-infinity' as the largest and
/// smallest i64. Arrow has no infinite timestamp, so the decoder keeps these
/// two values unchanged rather than moving them to Arrow's epoch, and the
/// encoder writes them back as the infinities, whatever the Arrow time unit.
pub(crate) const TIMESTAMP_INFINITY: i64 = i64::MAX;
pub(crate) const TIMESTAMP_NEG_INFINITY: i64 = i64::MIN;

/// Date 'infinity' and '-infinity', the largest and smallest i32, kept the
/// same way as the timestamp infinities.
pub(crate) const DATE_INFINITY: i32 = i32::MAX;
pub(crate) const DATE_NEG_INFINITY: i32 = i32::MIN;

/// Whether an Arrow timestamp, in any unit, stands for a Postgres infinity.
#[inline(always)]
fn is_infinite_timestamp(timestamp: i64) -> bool {
    timestamp == TIMESTAMP_INFINITY || timestamp == TIMESTAMP_NEG_INFINITY
}

#[inline(always)]
fn convert_arrow_timestamp_microseconds_to_pg_timestamp(
    _field: &str,
    timestamp_us: i64,
) -> Result<i64, ErrorKind> {
    if is_infinite_timestamp(timestamp_us) {
        return Ok(timestamp_us);
    }

    // adjust the timestamp from microseconds since 1970-01-01 to microseconds since 2000-01-01 checking for overflows and underflow
    timestamp_us
        .checked_sub(PG_BASE_TIMESTAMP_OFFSET_US)
        .ok_or_else(|| ErrorKind::Encode {
            reason: "Underflow converting microseconds since 1970-01-01 (Arrow) to microseconds since 2000-01-01 (Postgres)".to_string(),
        })
}

/// Convert from Arrow timestamps (milliseconds since 1970-01-01) to Postgres timestamps (microseconds since 2000-01-01)
#[inline(always)]
fn convert_arrow_timestamp_milliseconds_to_pg_timestamp(
    _field: &str,
    timestamp_ms: i64,
) -> Result<i64, ErrorKind> {
    if is_infinite_timestamp(timestamp_ms) {
        return Ok(timestamp_ms);
    }

    let timestamp_ms = timestamp_ms.checked_sub(PG_BASE_TIMESTAMP_OFFSET_MS).ok_or_else(|| ErrorKind::Encode {
        reason: "Underflow converting milliseconds since 1970-01-01 (Arrow) to microseconds since 2000-01-01 (Postgres)".to_string(),
    })?;
    // convert to microseconds, checking for overflows
    timestamp_ms
        .checked_mul(1_000)
        .ok_or_else(|| ErrorKind::Encode {
            reason: "Overflow converting milliseconds to microseconds".to_string(),
        })
}

#[inline(always)]
fn convert_arrow_timestamp_seconds_to_pg_timestamp(
    _field: &str,
    timestamp_s: i64,
) -> Result<i64, ErrorKind> {
    if is_infinite_timestamp(timestamp_s) {
        return Ok(timestamp_s);
    }

    let timestamp_s = timestamp_s.checked_sub(PG_BASE_TIMESTAMP_OFFSET_S).ok_or_else(|| ErrorKind::Encode {
        reason: "Underflow converting seconds since 1970-01-01 (Arrow) to microseconds since 2000-01-01 (Postgres)".to_string(),
    })?;
    // convert to microseconds, checking for overflows
    timestamp_s
        .checked_mul(1_000_000)
        .ok_or_else(|| ErrorKind::Encode {
            reason: "Overflow converting seconds to microseconds".to_string(),
        })
}

#[derive(Debug)]
pub struct TimestampMicrosecondEncoder<'a> {
    arr: &'a arrow_array::TimestampMicrosecondArray,
    field: String,
}
impl_encode_fallible!(
    TimestampMicrosecondEncoder,
    type_size_fixed(PostgresType::Timestamp.size()),
    convert_arrow_timestamp_microseconds_to_pg_timestamp,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct TimestampMillisecondEncoder<'a> {
    arr: &'a arrow_array::TimestampMillisecondArray,
    field: String,
}
impl_encode_fallible!(
    TimestampMillisecondEncoder,
    type_size_fixed(PostgresType::Timestamp.size()),
    convert_arrow_timestamp_milliseconds_to_pg_timestamp,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct TimestampSecondEncoder<'a> {
    arr: &'a arrow_array::TimestampSecondArray,
    field: String,
}
impl_encode_fallible!(
    TimestampSecondEncoder,
    type_size_fixed(PostgresType::Timestamp.size()),
    convert_arrow_timestamp_seconds_to_pg_timestamp,
    BufMut::put_i64
);

pub(crate) const PG_BASE_DATE_OFFSET: i32 = 10_957; // Number of days between PostgreSQL's epoch (2000-01-01) and Arrow's / UNIX epoch (1970-01-01)

#[inline(always)]
fn convert_arrow_date32_to_postgres_date(_field: &str, date: i32) -> Result<i32, ErrorKind> {
    if date == DATE_INFINITY || date == DATE_NEG_INFINITY {
        return Ok(date);
    }

    // adjust the date from days since 1970-01-01 to days since 2000-01-01 checking for overflows and underflow
    date.checked_sub(PG_BASE_DATE_OFFSET).ok_or_else(|| ErrorKind::Encode {
        reason: "Underflow converting days since 1970-01-01 (Arrow) to days since 2000-01-01 (Postgres)".to_string(),
    })
}

#[derive(Debug)]
pub struct Date32Encoder<'a> {
    arr: &'a arrow_array::Date32Array,
    field: String,
}
impl_encode_fallible!(
    Date32Encoder,
    4,
    convert_arrow_date32_to_postgres_date,
    BufMut::put_i32
);

fn convert_arrow_time_seconds_to_postgres_time(
    _field: &str,
    time_s: i32,
) -> Result<i64, ErrorKind> {
    // convert to microseconds, checking for overflows
    let time_s = time_s as i64;
    time_s
        .checked_mul(1_000_000)
        .ok_or_else(|| ErrorKind::Encode {
            reason: "Overflow converting seconds to microseconds".to_string(),
        })
}

fn convert_arrow_time_milliseconds_to_postgres_time(
    _field: &str,
    time_ms: i32,
) -> Result<i64, ErrorKind> {
    // convert to microseconds, checking for overflows
    let time_ms = time_ms as i64;
    time_ms.checked_mul(1_000).ok_or_else(|| ErrorKind::Encode {
        reason: "Overflow converting milliseconds to microseconds".to_string(),
    })
}

#[derive(Debug)]
pub struct Time32MillisecondEncoder<'a> {
    arr: &'a arrow_array::Time32MillisecondArray,
    field: String,
}
impl_encode_fallible!(
    Time32MillisecondEncoder,
    type_size_fixed(PostgresType::Time.size()),
    convert_arrow_time_milliseconds_to_postgres_time,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct Time32SecondEncoder<'a> {
    arr: &'a arrow_array::Time32SecondArray,
    field: String,
}
impl_encode_fallible!(
    Time32SecondEncoder,
    type_size_fixed(PostgresType::Time.size()),
    convert_arrow_time_seconds_to_postgres_time,
    BufMut::put_i64
);

#[derive(Debug)]
pub struct Time64MicrosecondEncoder<'a> {
    arr: &'a arrow_array::Time64MicrosecondArray,
}
impl_encode!(Time64MicrosecondEncoder, 8, identity, BufMut::put_i64);

#[derive(Debug)]
pub struct DurationMicrosecondEncoder<'a> {
    arr: &'a arrow_array::DurationMicrosecondArray,
}
impl_encode!(DurationMicrosecondEncoder, 16, identity, write_duration);

const NUM_US_PER_MS: i64 = 1_000;
const NUM_US_PER_S: i64 = 1_000_000;

#[inline]
fn write_duration(buf: &mut BytesMut, duration_us: i64) {
    PgInterval::from_microseconds(duration_us).encode(buf);
}

#[derive(Debug)]
pub struct DurationMillisecondEncoder<'a> {
    arr: &'a arrow_array::DurationMillisecondArray,
    field: String,
}
impl_encode_fallible!(
    DurationMillisecondEncoder,
    type_size_fixed(PostgresType::Interval.size()),
    |_: &str, v: i64| v.mul_checked(NUM_US_PER_MS).map_err(|_| {
        ErrorKind::Encode {
            reason: "Overflow encoding millisecond duration as microseconds".to_string(),
        }
    }),
    write_duration
);

#[derive(Debug)]
pub struct DurationSecondEncoder<'a> {
    arr: &'a arrow_array::DurationSecondArray,
    field: String,
}

impl_encode_fallible!(
    DurationSecondEncoder,
    type_size_fixed(PostgresType::Interval.size()),
    |_: &str, v: i64| v.mul_checked(NUM_US_PER_S).map_err(|_| {
        ErrorKind::Encode {
            reason: "Overflow encoding seconds duration as microseconds".to_string(),
        }
    }),
    write_duration
);

#[derive(Debug)]
pub struct IntervalMonthDayNanoEncoder<'a> {
    arr: &'a arrow_array::IntervalMonthDayNanoArray,
    field: String,
}

impl_encode_fallible!(
    IntervalMonthDayNanoEncoder,
    INTERVAL_SIZE,
    |_: &str, v| PgInterval::from_arrow(v),
    |buf: &mut BytesMut, interval: PgInterval| interval.encode(buf)
);

/// Encodes the struct of months, days and microseconds an interval decodes to.
#[derive(Debug)]
pub struct IntervalEncoder<'a> {
    arr: &'a arrow_array::StructArray,
    months: &'a arrow_array::Int32Array,
    days: &'a arrow_array::Int32Array,
    microseconds: &'a arrow_array::Int64Array,
}

impl<'a> Encode for IntervalEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        buf.put_i32(INTERVAL_SIZE as i32);
        PgInterval {
            microseconds: self.microseconds.value(row),
            days: self.days.value(row),
            months: self.months.value(row),
        }
        .encode(buf);
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let null_count = self.arr.null_count();
        let item_count = self.arr.len();
        Ok((item_count - null_count) * INTERVAL_SIZE + item_count)
    }
}

/// Encodes a timetz struct of the local time and its UTC offset.
#[derive(Debug)]
pub struct TimeTzEncoder<'a> {
    arr: &'a arrow_array::StructArray,
    time: &'a arrow_array::Time64MicrosecondArray,
    utc_offset_seconds: &'a arrow_array::Int32Array,
}

impl<'a> Encode for TimeTzEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        buf.put_i32(TIMETZ_SIZE as i32);
        PgTimeTz {
            microseconds: self.time.value(row),
            utc_offset_seconds: self.utc_offset_seconds.value(row),
        }
        .encode(buf);
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let null_count = self.arr.null_count();
        let item_count = self.arr.len();
        Ok((item_count - null_count) * TIMETZ_SIZE + item_count)
    }
}

/// Encodes a tid struct of a block and an offset.
#[derive(Debug)]
pub struct TidEncoder<'a> {
    arr: &'a arrow_array::StructArray,
    block: &'a arrow_array::UInt32Array,
    offset: &'a arrow_array::UInt16Array,
}

impl<'a> Encode for TidEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        buf.put_i32(TID_SIZE as i32);
        PgTid {
            block: self.block.value(row),
            offset: self.offset.value(row),
        }
        .encode(buf);
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let null_count = self.arr.null_count();
        let item_count = self.arr.len();
        Ok((item_count - null_count) * TID_SIZE + item_count)
    }
}

/// Encodes an inet struct of an address as text and a netmask length, as inet
/// or cidr.
#[derive(Debug)]
pub struct InetEncoder<'a> {
    arr: &'a arrow_array::StructArray,
    address: &'a arrow_array::StringArray,
    netmask_bits: &'a arrow_array::UInt8Array,
    is_cidr: bool,
    field: String,
}

impl<'a> InetEncoder<'a> {
    fn inet(&self, row: usize) -> Result<PgInet, ErrorKind> {
        PgInet::from_text(self.address.value(row), self.netmask_bits.value(row)).map_err(|reason| {
            ErrorKind::Encode {
                reason: format!("column {}: {reason}", self.field),
            }
        })
    }
}

impl<'a> Encode for InetEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        let inet = self.inet(row)?;
        buf.put_i32(inet.encoded_size() as i32);
        inet.encode(self.is_cidr, buf);
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let mut total = 0;
        for row in 0..self.arr.len() {
            if !self.arr.is_null(row) {
                total += self.inet(row)?.encoded_size();
            }
        }
        Ok(total)
    }
}

/// Encodes a fixed-size binary column as uuid, macaddr, macaddr8 or bytea.
#[derive(Debug)]
pub struct FixedSizeBinaryEncoder<'a> {
    arr: &'a arrow_array::FixedSizeBinaryArray,
}

impl<'a> Encode for FixedSizeBinaryEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        buf.put_i32(self.arr.value_length());
        buf.put_slice(self.arr.value(row));
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let null_count = self.arr.null_count();
        let item_count = self.arr.len();
        Ok((item_count - null_count) * self.arr.value_length() as usize + item_count)
    }
}

#[derive(Debug)]
pub struct GenericBinaryEncoder<'a, T: OffsetSizeTrait> {
    arr: &'a arrow_array::GenericBinaryArray<T>,
    field: String,
}

impl<'a, T: OffsetSizeTrait> Encode for GenericBinaryEncoder<'a, T> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
        } else {
            let v = self.arr.value(row);
            let len = v.len();
            match i32::try_from(len) {
                Ok(l) => buf.put_i32(l),
                Err(_) => return Err(ErrorKind::field_too_large(&self.field, len)),
            }
            buf.extend_from_slice(v);
        }
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let mut total = 0;
        for row in 0..self.arr.len() {
            total += self.arr.value(row).len();
        }
        Ok(total)
    }
}

type BinaryEncoder<'a> = GenericBinaryEncoder<'a, i32>;
type LargeBinaryEncoder<'a> = GenericBinaryEncoder<'a, i64>;

#[derive(Debug)]
pub struct GenericStringEncoder<'a, T: OffsetSizeTrait> {
    arr: &'a arrow_array::GenericStringArray<T>,
    field: String,
    output: StringOutputType,
}

impl<'a, T: OffsetSizeTrait> Encode for GenericStringEncoder<'a, T> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
        } else {
            if matches!(self.output, StringOutputType::Numeric) {
                let mut numeric = vec![];
                string_to_numeric(self.arr.value(row), &mut numeric).map_err(|reason| {
                    ErrorKind::Encode {
                        reason: format!("column {}: {reason}", self.field),
                    }
                })?;
                buf.put_i32(numeric.len() as i32);
                buf.extend_from_slice(&numeric);
                return Ok(());
            }
            let v = self.arr.value(row).as_bytes();
            let mut len = v.len();
            let version = self.output.version_byte();
            if version.is_some() {
                len += 1;
            }
            match i32::try_from(len) {
                Ok(l) => buf.put_i32(l),
                Err(_) => return Err(ErrorKind::field_too_large(&self.field, len)),
            }
            if let Some(version) = version {
                buf.put_u8(version)
            }
            buf.extend_from_slice(v);
        }
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let mut total = 0;
        for row in 0..self.arr.len() {
            total += self.arr.value(row).len();
        }
        if self.output.version_byte().is_some() {
            total += self.arr.len()
        }
        Ok(total)
    }
}

type StringEncoder<'a> = GenericStringEncoder<'a, i32>;
type LargeStringEncoder<'a> = GenericStringEncoder<'a, i64>;

#[derive(Debug)]
pub struct GenericListEncoder<'a, T: OffsetSizeTrait> {
    arr: &'a arrow_array::GenericListArray<T>,
    field: String,
    /// The encoder of the array's elements, below every level of nesting.
    inner_encoder_builder: Arc<EncoderBuilder>,
    levels: ListLevels,
}

impl<'a, T: OffsetSizeTrait> Encode for GenericListEncoder<'a, T> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
        } else {
            let value = ArrayValue::from_list(self.arr.value(row), &self.levels, &self.field)?;
            let elements = &value.elements;
            let inner_encoder = self.inner_encoder_builder.try_new(elements)?;

            let base_idx = buf.len();
            buf.put_i32(0); // the total number of bytes this element takes up, insert later
            let header = ArrayHeader {
                shape: value.shape,
                has_nulls: elements.null_count() != 0,
                element_oid: self.inner_encoder_builder.schema().data_type.oid().unwrap(),
            };
            header.encode(buf, &self.field)?;

            for inner_row in 0..elements.len() {
                inner_encoder.encode(inner_row, buf)?;
            }

            let total_len = buf.len() - base_idx - 4; // end - start - 4 bytes for the size i32 itself

            match i32::try_from(total_len) {
                Ok(v) => buf[base_idx..base_idx + 4].copy_from_slice(&v.to_be_bytes()),
                Err(_) => return Err(ErrorKind::field_too_large(&self.field, total_len)),
            };
        }
        Ok(())
    }
    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let mut total = 0;
        for row in 0..self.arr.len() {
            if !self.arr.is_null(row) {
                let value = ArrayValue::from_list(self.arr.value(row), &self.levels, &self.field)?;
                let inner_encoder = self.inner_encoder_builder.try_new(&value.elements)?;
                let size = inner_encoder.size_hint()?;
                total += size;
            }
        }
        Ok(total)
    }
}

/// One array value of a list column: its shape, and its elements in
/// row-major order, the order Postgres writes them in.
struct ArrayValue {
    shape: ArrayShape,
    elements: ArrayRef,
}

impl ArrayValue {
    /// The array in one row of a list column, with a dimension per level.
    ///
    /// Postgres arrays are rectangular, so the lists at one depth must all
    /// have the same length, and none of the lists below the top may be null.
    fn from_list(value: ArrayRef, levels: &ListLevels, field: &str) -> Result<Self, ErrorKind> {
        let mut lengths = vec![value.len()];
        let mut level = value;
        for _ in levels.inner() {
            // A null list inside an array, such as [[1, 2], null], has no Postgres form.
            if level.null_count() > 0 {
                return Err(ErrorKind::Encode {
                    reason: format!("field {field} has a null list inside an array"),
                });
            }

            let sublists = match level.data_type() {
                DataType::List(_) => Sublists::of(level.as_list::<i32>()),
                DataType::LargeList(_) => Sublists::of(level.as_list::<i64>()),
                other => return Err(ErrorKind::mismatched_column_type(field, "a list", other)),
            };

            // A ragged array, such as [[1, 2], [3]], has no Postgres form.
            let length = sublists.common_length().ok_or_else(|| ErrorKind::Encode {
                reason: format!(
                    "field {field} has lists of different lengths at one depth of an array"
                ),
            })?;

            lengths.push(length);
            level = sublists.values;
        }
        Ok(Self {
            shape: ArrayShape::new(lengths),
            elements: level,
        })
    }
}

/// The lists of a list array, and the values they cover.
struct Sublists {
    lengths: Vec<usize>,
    values: ArrayRef,
}

impl Sublists {
    fn of<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> Self {
        let offsets = list.value_offsets();
        let lengths = offsets
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_usize())
            .collect();
        // A sliced list array's offsets need not start at 0.
        let start = offsets[0].as_usize();
        let end = offsets[offsets.len() - 1].as_usize();
        Self {
            lengths,
            values: list.values().slice(start, end - start),
        }
    }

    /// The length every list has, or None when the lengths differ. No lists
    /// share a length of 0.
    fn common_length(&self) -> Option<usize> {
        let length = self.lengths.first().copied().unwrap_or(0);
        self.lengths
            .iter()
            .all(|sublist| *sublist == length)
            .then_some(length)
    }
}

/// The levels of a list field from its item field down, checked against
/// Postgres's limit on dimensions.
fn list_levels(field: &Field, items: &Arc<Field>) -> Result<ListLevels, ErrorKind> {
    let levels = ListLevels::below(items.clone());

    // Postgres rejects an array of more dimensions than this.
    if levels.dimensions() > MAX_ARRAY_DIMENSIONS {
        return Err(ErrorKind::type_unsupported(
            field.name(),
            field.data_type(),
            "a Postgres array has at most 6 dimensions",
        ));
    }

    Ok(levels)
}

type ListEncoder<'a> = GenericListEncoder<'a, i32>;
type LargeListEncoder<'a> = GenericListEncoder<'a, i64>;

#[enum_dispatch]
pub trait BuildEncoder: std::fmt::Debug + PartialEq {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind>;
    fn schema(&self) -> Column;
    fn field(&self) -> Arc<Field>;
}

macro_rules! impl_encoder_builder_stateless {
    ($struct_name:ident, $enum_name:expr, $encoder_name:ident, $pg_data_type:expr, $check_data_type:expr) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                if !$check_data_type(field.data_type()) {
                    return Err(ErrorKind::FieldTypeNotSupported {
                        encoder: stringify!($struct_name).to_string(),
                        tp: field.data_type().clone(),
                        field: field.name().clone(),
                    });
                }
                Ok(Self { field })
            }
        }
        impl BuildEncoder for $struct_name {
            fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
                Ok($enum_name($encoder_name {
                    arr: downcast_checked(arr, &self.field.name())?,
                }))
            }
            fn schema(&self) -> Column {
                Column {
                    data_type: $pg_data_type.clone(),
                    nullable: self.field.is_nullable(),
                }
            }
            fn field(&self) -> Arc<Field> {
                self.field.clone()
            }
        }
    };
}

macro_rules! impl_encoder_builder_stateless_with_field {
    ($struct_name:ident, $enum_name:expr, $encoder_name:ident, $pg_data_type_for_field:expr, $check_data_type:expr) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                if !$check_data_type(field.data_type()) {
                    return Err(ErrorKind::FieldTypeNotSupported {
                        encoder: stringify!($struct_name).to_string(),
                        tp: field.data_type().clone(),
                        field: field.name().clone(),
                    });
                }
                Ok(Self { field })
            }
        }
        impl BuildEncoder for $struct_name {
            fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
                let field = self.field.name();
                let arr = downcast_checked(arr, &field)?;
                Ok($enum_name($encoder_name {
                    arr,
                    field: field.to_string(),
                }))
            }
            fn schema(&self) -> Column {
                Column {
                    data_type: $pg_data_type_for_field(&self.field),
                    nullable: self.field.is_nullable(),
                }
            }
            fn field(&self) -> Arc<Field> {
                self.field.clone()
            }
        }
    };
}

macro_rules! impl_encoder_builder_stateless_with_variable_output {
    ($struct_name:ident, $enum_name:expr, $encoder_name:ident, $pg_data_type:expr, $allowed_pg_data_types:expr, $check_data_type:expr) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                if !$check_data_type(field.data_type()) {
                    return Err(ErrorKind::FieldTypeNotSupported {
                        encoder: stringify!($struct_name).to_string(),
                        tp: field.data_type().clone(),
                        field: field.name().clone(),
                    });
                }
                Ok(Self {
                    field,
                    output: $pg_data_type,
                })
            }
            pub fn new_with_output(
                field: Arc<Field>,
                output: PostgresType,
            ) -> Result<Self, ErrorKind> {
                if !$allowed_pg_data_types.contains(&output) {
                    return Err(ErrorKind::unsupported_encoding(
                        &field.name(),
                        &output,
                        &$allowed_pg_data_types,
                    ));
                }
                Ok(Self { field, output })
            }
        }
        impl BuildEncoder for $struct_name {
            fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
                let field = self.field.name();
                let arr = downcast_checked(arr, &field)?;
                Ok($enum_name($encoder_name { arr }))
            }
            fn schema(&self) -> Column {
                Column {
                    data_type: self.output.clone(),
                    nullable: self.field.is_nullable(),
                }
            }
            fn field(&self) -> Arc<Field> {
                self.field.clone()
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq)]
pub struct BooleanEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    BooleanEncoderBuilder,
    Encoder::Boolean,
    BooleanEncoder,
    PostgresType::Bool,
    |dt: &DataType| matches!(dt, DataType::Boolean)
);

#[derive(Debug, Clone, PartialEq)]
pub struct UInt8EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    UInt8EncoderBuilder,
    Encoder::UInt8,
    UInt8Encoder,
    PostgresType::Int2,
    |dt: &DataType| matches!(dt, DataType::UInt8)
);

#[derive(Debug, Clone, PartialEq)]
pub struct UInt16EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    UInt16EncoderBuilder,
    Encoder::UInt16,
    UInt16Encoder,
    PostgresType::Int4,
    |dt: &DataType| matches!(dt, DataType::UInt16)
);

#[derive(Debug, Clone, PartialEq)]
pub struct UInt32EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    UInt32EncoderBuilder,
    Encoder::UInt32,
    UInt32Encoder,
    PostgresType::Int8,
    |dt: &DataType| matches!(dt, DataType::UInt32)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Int8EncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_stateless_with_variable_output!(
    Int8EncoderBuilder,
    Encoder::Int8,
    Int8Encoder,
    PostgresType::Int2,
    [PostgresType::Char, PostgresType::Int2],
    |dt: &DataType| matches!(dt, DataType::Int8)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Int16EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Int16EncoderBuilder,
    Encoder::Int16,
    Int16Encoder,
    PostgresType::Int2,
    |dt: &DataType| matches!(dt, DataType::Int16)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Int32EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Int32EncoderBuilder,
    Encoder::Int32,
    Int32Encoder,
    PostgresType::Int4,
    |dt: &DataType| matches!(dt, DataType::Int32)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Int64EncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_stateless_with_variable_output!(
    Int64EncoderBuilder,
    Encoder::Int64,
    Int64Encoder,
    PostgresType::Int8,
    [PostgresType::Int8, PostgresType::Money],
    |dt: &DataType| matches!(dt, DataType::Int64)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Float16EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Float16EncoderBuilder,
    Encoder::Float16,
    Float16Encoder,
    PostgresType::Float4,
    |dt: &DataType| matches!(dt, DataType::Float16)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Float32EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Float32EncoderBuilder,
    Encoder::Float32,
    Float32Encoder,
    PostgresType::Float4,
    |dt: &DataType| matches!(dt, DataType::Float32)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Float64EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Float64EncoderBuilder,
    Encoder::Float64,
    Float64Encoder,
    PostgresType::Float8,
    |dt: &DataType| matches!(dt, DataType::Float64)
);

/// A timestamp with a time zone is a timestamptz, and one without is a
/// timestamp. Both are microseconds in the binary format.
fn timestamp_type(field: &Field) -> PostgresType {
    match field.data_type() {
        DataType::Timestamp(_, Some(timezone)) => PostgresType::TimestampTz(timezone.to_string()),
        _ => PostgresType::Timestamp,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimestampMicrosecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    TimestampMicrosecondEncoderBuilder,
    Encoder::TimestampMicrosecond,
    TimestampMicrosecondEncoder,
    timestamp_type,
    |dt: &DataType| matches!(dt, DataType::Timestamp(TimeUnit::Microsecond, _))
);

#[derive(Debug, Clone, PartialEq)]
pub struct TimestampMillisecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    TimestampMillisecondEncoderBuilder,
    Encoder::TimestampMillisecond,
    TimestampMillisecondEncoder,
    timestamp_type,
    |dt: &DataType| matches!(dt, DataType::Timestamp(TimeUnit::Millisecond, _))
);

#[derive(Debug, Clone, PartialEq)]
pub struct TimestampSecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    TimestampSecondEncoderBuilder,
    Encoder::TimestampSecond,
    TimestampSecondEncoder,
    timestamp_type,
    |dt: &DataType| matches!(dt, DataType::Timestamp(TimeUnit::Second, _))
);

#[derive(Debug, Clone, PartialEq)]
pub struct Date32EncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    Date32EncoderBuilder,
    Encoder::Date32,
    Date32Encoder,
    |_: &Field| PostgresType::Date,
    |dt: &DataType| matches!(dt, DataType::Date32)
);

#[derive(Debug, Clone, PartialEq)]
pub struct Time32MillisecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    Time32MillisecondEncoderBuilder,
    Encoder::Time32Millisecond,
    Time32MillisecondEncoder,
    |_: &Field| PostgresType::Time,
    |dt: &DataType| matches!(dt, DataType::Time32(TimeUnit::Millisecond))
);

#[derive(Debug, Clone, PartialEq)]
pub struct Time32SecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    Time32SecondEncoderBuilder,
    Encoder::Time32Second,
    Time32SecondEncoder,
    |_: &Field| PostgresType::Time,
    |dt: &DataType| matches!(dt, DataType::Time32(TimeUnit::Second))
);

#[derive(Debug, Clone, PartialEq)]
pub struct Time64MicrosecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    Time64MicrosecondEncoderBuilder,
    Encoder::Time64Microsecond,
    Time64MicrosecondEncoder,
    PostgresType::Time,
    |dt: &DataType| matches!(dt, DataType::Time64(TimeUnit::Microsecond))
);

#[derive(Debug, Clone, PartialEq)]
pub struct DurationMicrosecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    DurationMicrosecondEncoderBuilder,
    Encoder::DurationMicrosecond,
    DurationMicrosecondEncoder,
    PostgresType::Interval,
    |dt: &DataType| matches!(dt, DataType::Duration(TimeUnit::Microsecond))
);

#[derive(Debug, Clone, PartialEq)]
pub struct DurationMillisecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    DurationMillisecondEncoderBuilder,
    Encoder::DurationMillisecond,
    DurationMillisecondEncoder,
    |_: &Field| PostgresType::Interval,
    |dt: &DataType| matches!(dt, DataType::Duration(TimeUnit::Millisecond))
);

#[derive(Debug, Clone, PartialEq)]
pub struct DurationSecondEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    DurationSecondEncoderBuilder,
    Encoder::DurationSecond,
    DurationSecondEncoder,
    |_: &Field| PostgresType::Interval,
    |dt: &DataType| matches!(dt, DataType::Duration(TimeUnit::Second))
);

#[derive(Debug, Clone, PartialEq)]
pub struct IntervalMonthDayNanoEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    IntervalMonthDayNanoEncoderBuilder,
    Encoder::IntervalMonthDayNano,
    IntervalMonthDayNanoEncoder,
    |_: &Field| PostgresType::Interval,
    |dt: &DataType| matches!(dt, DataType::Interval(IntervalUnit::MonthDayNano))
);

/// Implements new and new_with_output for a builder whose Postgres output is
/// one of several types that share an Arrow type.
///
/// new takes the output from the field's pg_type metadata when it names an
/// allowed type, and otherwise the default for the field, or fails when there
/// is none.
macro_rules! impl_encoder_builder_output {
    ($struct_name:ident, $default:expr, $allowed:expr, $check_data_type:expr) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                let output = metadata_output(&field, &$allowed)
                    .or_else(|| $default(&field))
                    .ok_or_else(|| ErrorKind::unsupported_metadata_output(&field, &$allowed))?;
                Self::new_with_output(field, output)
            }

            pub fn new_with_output(
                field: Arc<Field>,
                output: PostgresType,
            ) -> Result<Self, ErrorKind> {
                if !$allowed.contains(&output) {
                    return Err(ErrorKind::unsupported_encoding(
                        field.name(),
                        &output,
                        &$allowed,
                    ));
                }

                if !$check_data_type(field.data_type(), &output) {
                    return Err(ErrorKind::FieldTypeNotSupported {
                        encoder: stringify!($struct_name).to_string(),
                        tp: field.data_type().clone(),
                        field: field.name().clone(),
                    });
                }

                Ok(Self { field, output })
            }
        }
    };
}

/// The Postgres type a field's pg_type metadata names, when it is one of the
/// allowed outputs.
fn metadata_output(field: &Field, allowed: &[PostgresType]) -> Option<PostgresType> {
    let typname = field.metadata().get(PG_TYPE_METADATA_KEY)?;
    PostgresType::from_typname(typname, field)
        .ok()
        .filter(|output| allowed.contains(output))
}

/// One part of a struct column, by name, downcast to its Arrow array type.
fn struct_part<'a, T: 'static>(
    arr: &'a arrow_array::StructArray,
    part: &str,
    field: &str,
    expected: &str,
) -> Result<&'a T, ErrorKind> {
    let column = arr
        .column_by_name(part)
        .ok_or_else(|| ErrorKind::mismatched_column_type(field, expected, arr.data_type()))?;
    downcast_checked(column.as_ref(), field)
}

/// The Postgres types a fixed-size binary column can be written as.
const FIXED_SIZE_BINARY_OUTPUTS: [PostgresType; 4] = [
    PostgresType::Bytea,
    PostgresType::Uuid,
    PostgresType::MacAddr,
    PostgresType::MacAddr8,
];

#[derive(Debug, Clone, PartialEq)]
pub struct FixedSizeBinaryEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    FixedSizeBinaryEncoderBuilder,
    |_: &Field| Some(PostgresType::Bytea),
    FIXED_SIZE_BINARY_OUTPUTS,
    // bytea takes any width, and the others only their own.
    |dt: &DataType, output: &PostgresType| match output {
        PostgresType::Bytea => matches!(dt, DataType::FixedSizeBinary(_)),
        other => *dt == DataType::from(other.clone()),
    }
);

impl BuildEncoder for FixedSizeBinaryEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::FixedSizeBinary(FixedSizeBinaryEncoder {
            arr: downcast_checked(arr, self.field.name())?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InternalCharEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless!(
    InternalCharEncoderBuilder,
    Encoder::InternalChar,
    InternalCharEncoder,
    PostgresType::InternalChar,
    |dt: &DataType| matches!(dt, DataType::UInt8)
);

#[derive(Debug, Clone, PartialEq)]
pub struct OidEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    OidEncoderBuilder,
    |_: &Field| Some(PostgresType::Oid(OidKind::Oid)),
    OidKind::ALL.map(PostgresType::Oid),
    |dt: &DataType, _: &PostgresType| matches!(dt, DataType::UInt32)
);

impl BuildEncoder for OidEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::Oid(OidEncoder {
            arr: downcast_checked(arr, self.field.name())?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

/// A UInt64 column has no default Postgres type: int8 cannot hold every
/// value, so the field's metadata has to name xid8 or pg_lsn.
#[derive(Debug, Clone, PartialEq)]
pub struct UInt64EncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    UInt64EncoderBuilder,
    |_: &Field| None,
    [PostgresType::Xid8, PostgresType::PgLsn],
    |dt: &DataType, _: &PostgresType| matches!(dt, DataType::UInt64)
);

impl BuildEncoder for UInt64EncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::UInt64(UInt64Encoder {
            arr: downcast_checked(arr, self.field.name())?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InetEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    InetEncoderBuilder,
    |_: &Field| Some(PostgresType::Inet),
    [PostgresType::Inet, PostgresType::Cidr],
    |dt: &DataType, _: &PostgresType| matches!(dt, DataType::Struct(fields) if is_inet_struct(fields))
);

impl BuildEncoder for InetEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        let field = self.field.name();
        let arr: &arrow_array::StructArray = downcast_checked(arr, field)?;
        Ok(Encoder::Inet(InetEncoder {
            arr,
            address: struct_part(arr, ADDRESS_FIELD, field, "an inet struct")?,
            netmask_bits: struct_part(arr, NETMASK_BITS_FIELD, field, "an inet struct")?,
            is_cidr: self.output == PostgresType::Cidr,
            field: field.clone(),
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimeTzEncoderBuilder {
    field: Arc<Field>,
}

impl TimeTzEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        match field.data_type() {
            DataType::Struct(fields) if is_timetz_struct(fields) => Ok(Self { field }),
            other => Err(ErrorKind::FieldTypeNotSupported {
                encoder: "TimeTzEncoderBuilder".to_string(),
                tp: other.clone(),
                field: field.name().clone(),
            }),
        }
    }
}

impl BuildEncoder for TimeTzEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        let field = self.field.name();
        let arr: &arrow_array::StructArray = downcast_checked(arr, field)?;
        Ok(Encoder::TimeTz(TimeTzEncoder {
            arr,
            time: struct_part(arr, TIME_FIELD, field, "a timetz struct")?,
            utc_offset_seconds: struct_part(arr, UTC_OFFSET_FIELD, field, "a timetz struct")?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: PostgresType::TimeTz,
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TidEncoderBuilder {
    field: Arc<Field>,
}

impl TidEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        match field.data_type() {
            DataType::Struct(fields) if is_tid_struct(fields) => Ok(Self { field }),
            other => Err(ErrorKind::FieldTypeNotSupported {
                encoder: "TidEncoderBuilder".to_string(),
                tp: other.clone(),
                field: field.name().clone(),
            }),
        }
    }
}

impl BuildEncoder for TidEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        let field = self.field.name();
        let arr: &arrow_array::StructArray = downcast_checked(arr, field)?;
        Ok(Encoder::Tid(TidEncoder {
            arr,
            block: struct_part(arr, BLOCK_FIELD, field, "a tid struct")?,
            offset: struct_part(arr, OFFSET_FIELD, field, "a tid struct")?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: PostgresType::Tid,
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

/// The geometric types, which a column's shape tells apart, except a
/// polygon, which is a list of points and needs its pg_type metadata.
const GEOMETRIC_OUTPUTS: [PostgresType; 7] = [
    PostgresType::Point,
    PostgresType::Line,
    PostgresType::Lseg,
    PostgresType::Box,
    PostgresType::Path,
    PostgresType::Polygon,
    PostgresType::Circle,
];

/// Whether an Arrow type is a list of point structs.
fn is_point_list(data_type: &DataType) -> bool {
    matches!(data_type, DataType::List(item)
        if matches!(item.data_type(), DataType::Struct(fields) if fields_match(fields, &point_fields())))
}

#[derive(Debug, Clone, PartialEq)]
pub struct GeometricEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    GeometricEncoderBuilder,
    |field: &Field| match field.data_type() {
        DataType::Struct(fields) => geometric_type(fields),
        _ => None,
    },
    GEOMETRIC_OUTPUTS,
    |dt: &DataType, output: &PostgresType| match dt {
        DataType::Struct(fields) => geometric_type(fields).as_ref() == Some(output),
        list => *output == PostgresType::Polygon && is_point_list(list),
    }
);

impl BuildEncoder for GeometricEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        let field = self.field.name();
        let encoder = match self.output {
            PostgresType::Point => Encoder::Point(ColumnEncoder::new(arr, field)?),
            PostgresType::Line => Encoder::Line(ColumnEncoder::new(arr, field)?),
            PostgresType::Lseg => Encoder::Lseg(ColumnEncoder::new(arr, field)?),
            PostgresType::Box => Encoder::Box(ColumnEncoder::new(arr, field)?),
            PostgresType::Path => Encoder::Path(ColumnEncoder::new(arr, field)?),
            PostgresType::Polygon => Encoder::Polygon(ColumnEncoder::new(arr, field)?),
            PostgresType::Circle => Encoder::Circle(ColumnEncoder::new(arr, field)?),
            ref other => {
                return Err(ErrorKind::unsupported_encoding(
                    field,
                    other,
                    &GEOMETRIC_OUTPUTS,
                ))
            }
        };
        Ok(encoder)
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BitStringEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
}
impl_encoder_builder_output!(
    BitStringEncoderBuilder,
    // varbit holds a bit string of any length, and bit only its declared one.
    |_: &Field| Some(PostgresType::VarBit),
    [PostgresType::Bit, PostgresType::VarBit],
    |dt: &DataType, _: &PostgresType| matches!(dt, DataType::Struct(fields) if is_bit_string_struct(fields))
);

impl BuildEncoder for BitStringEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::BitString(ColumnEncoder::new(
            arr,
            self.field.name(),
        )?))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TsVectorEncoderBuilder {
    field: Arc<Field>,
}

impl TsVectorEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        match field.data_type() {
            DataType::List(item) if matches!(item.data_type(), DataType::Struct(fields) if is_lexeme_struct(fields)) => {
                Ok(Self { field })
            }
            other => Err(ErrorKind::FieldTypeNotSupported {
                encoder: "TsVectorEncoderBuilder".to_string(),
                tp: other.clone(),
                field: field.name().clone(),
            }),
        }
    }
}

impl BuildEncoder for TsVectorEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::TsVector(ColumnEncoder::new(
            arr,
            self.field.name(),
        )?))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: PostgresType::TsVector,
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TsQueryEncoderBuilder {
    field: Arc<Field>,
}

impl TsQueryEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        match field.data_type() {
            DataType::List(item) if matches!(item.data_type(), DataType::Struct(fields) if is_tsquery_node_struct(fields)) => {
                Ok(Self { field })
            }
            other => Err(ErrorKind::FieldTypeNotSupported {
                encoder: "TsQueryEncoderBuilder".to_string(),
                tp: other.clone(),
                field: field.name().clone(),
            }),
        }
    }
}

impl BuildEncoder for TsQueryEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::TsQuery(ColumnEncoder::new(
            arr,
            self.field.name(),
        )?))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: PostgresType::TsQuery,
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

/// The range struct of a range field, or of a multirange field's list.
fn range_struct(data_type: &DataType) -> Option<&Fields> {
    match data_type {
        DataType::Struct(fields) if range_element(fields).is_some() => Some(fields),
        DataType::List(item) => range_struct(item.data_type()),
        _ => None,
    }
}

/// The range kind of a range or multirange field: the one its pg_type
/// metadata names, or else the one whose bounds have the field's bound type.
fn range_kind(field: &Field) -> Result<RangeKind, ErrorKind> {
    let from_metadata = field
        .metadata()
        .get(PG_TYPE_METADATA_KEY)
        .and_then(|typname| PostgresType::from_typname(typname, field).ok())
        .and_then(|pg_type| match pg_type {
            PostgresType::Range(kind) | PostgresType::Multirange(kind) => Some(kind),
            _ => None,
        });
    from_metadata
        .or_else(|| {
            range_struct(field.data_type())
                .and_then(range_element)
                .and_then(RangeKind::from_element_type)
        })
        .ok_or_else(|| {
            ErrorKind::type_unsupported(
                field.name(),
                field.data_type(),
                "a range's bounds must be int4, int8, numeric text, date or timestamp",
            )
        })
}

/// The encoder builder of a range's bounds: the bound field, with the range
/// element's Postgres type in its metadata, so numeric bounds are written as
/// numeric rather than text.
fn range_element_builder(field: &Field, kind: &RangeKind) -> Result<EncoderBuilder, ErrorKind> {
    let bound = range_struct(field.data_type())
        .and_then(|fields| fields.find(LOWER_FIELD))
        .map(|(_, bound)| bound.as_ref().clone())
        .ok_or_else(|| {
            ErrorKind::type_unsupported(field.name(), field.data_type(), "not a range")
        })?;
    let typname = kind.element().typname().unwrap_or_default();
    let bound = bound.with_metadata(HashMap::from([(PG_TYPE_METADATA_KEY.to_string(), typname)]));
    EncoderBuilder::try_new(Arc::new(bound))
}

#[derive(Debug, Clone, PartialEq)]
pub struct RangeEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
    element: Arc<EncoderBuilder>,
}

impl RangeEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        let kind = range_kind(&field)?;
        Self::new_with_output(field, PostgresType::Range(kind))
    }

    pub fn new_with_output(field: Arc<Field>, output: PostgresType) -> Result<Self, ErrorKind> {
        let PostgresType::Range(kind) = &output else {
            return Err(ErrorKind::unsupported_encoding(field.name(), &output, &[]));
        };

        // A range is a struct of bounds and flags.
        if !matches!(field.data_type(), DataType::Struct(fields) if range_element(fields).is_some())
        {
            return Err(ErrorKind::FieldTypeNotSupported {
                encoder: "RangeEncoderBuilder".to_string(),
                tp: field.data_type().clone(),
                field: field.name().clone(),
            });
        }

        let element = Arc::new(range_element_builder(&field, kind)?);
        Ok(Self {
            field,
            output,
            element,
        })
    }
}

impl BuildEncoder for RangeEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::Range(RangeEncoder::new(
            arr,
            &self.element,
            self.field.name(),
        )?))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MultirangeEncoderBuilder {
    field: Arc<Field>,
    output: PostgresType,
    element: Arc<EncoderBuilder>,
}

impl MultirangeEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        let kind = range_kind(&field)?;
        Self::new_with_output(field, PostgresType::Multirange(kind))
    }

    pub fn new_with_output(field: Arc<Field>, output: PostgresType) -> Result<Self, ErrorKind> {
        let PostgresType::Multirange(kind) = &output else {
            return Err(ErrorKind::unsupported_encoding(field.name(), &output, &[]));
        };

        // A multirange is a list of range structs.
        if !matches!(field.data_type(), DataType::List(item) if range_struct(item.data_type()).is_some())
        {
            return Err(ErrorKind::FieldTypeNotSupported {
                encoder: "MultirangeEncoderBuilder".to_string(),
                tp: field.data_type().clone(),
                field: field.name().clone(),
            });
        }

        let element = Arc::new(range_element_builder(&field, kind)?);
        Ok(Self {
            field,
            output,
            element,
        })
    }
}

impl BuildEncoder for MultirangeEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        Ok(Encoder::Multirange(MultirangeEncoder::new(
            arr,
            &self.element,
            self.field.name(),
        )?))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: self.output.clone(),
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntervalEncoderBuilder {
    field: Arc<Field>,
}

impl IntervalEncoderBuilder {
    pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        match field.data_type() {
            DataType::Struct(fields) if is_interval_struct(fields) => Ok(Self { field }),
            other => Err(ErrorKind::FieldTypeNotSupported {
                encoder: "IntervalEncoderBuilder".to_string(),
                tp: other.clone(),
                field: field.name().clone(),
            }),
        }
    }
}

impl BuildEncoder for IntervalEncoderBuilder {
    fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
        let field = self.field.name();
        let arr: &arrow_array::StructArray = downcast_checked(arr, field)?;
        Ok(Encoder::Interval(IntervalEncoder {
            arr,
            months: struct_part(arr, MONTHS_FIELD, field, "an interval struct")?,
            days: struct_part(arr, DAYS_FIELD, field, "an interval struct")?,
            microseconds: struct_part(arr, MICROSECONDS_FIELD, field, "an interval struct")?,
        }))
    }
    fn schema(&self) -> Column {
        Column {
            data_type: PostgresType::Interval,
            nullable: self.field.is_nullable(),
        }
    }
    fn field(&self) -> Arc<Field> {
        self.field.clone()
    }
}

#[derive(Debug, Clone, PartialEq)]
enum StringOutputType {
    Text,
    Char,
    Varchar,
    Json,
    Jsonb,
    Numeric,
    Name,
    Xml,
    JsonPath,
}

/// The format version byte that starts a binary jsonb or jsonpath.
const JSON_FORMAT_VERSION: u8 = 1;

impl StringOutputType {
    /// The byte written before the text, for the types whose binary format
    /// starts with a format version.
    fn version_byte(&self) -> Option<u8> {
        match self {
            StringOutputType::Jsonb | StringOutputType::JsonPath => Some(JSON_FORMAT_VERSION),
            _ => None,
        }
    }

    pub fn from_postgres_type(tp: PostgresType, field: &Field) -> Result<Self, ErrorKind> {
        match tp {
            PostgresType::Text => Ok(StringOutputType::Text),
            PostgresType::Char => Ok(StringOutputType::Char),
            PostgresType::Varchar => Ok(StringOutputType::Varchar),
            PostgresType::Json => Ok(StringOutputType::Json),
            PostgresType::Jsonb => Ok(StringOutputType::Jsonb),
            PostgresType::Numeric => Ok(StringOutputType::Numeric),
            PostgresType::Name => Ok(StringOutputType::Name),
            PostgresType::Xml => Ok(StringOutputType::Xml),
            PostgresType::JsonPath => Ok(StringOutputType::JsonPath),
            other => Err(ErrorKind::EncodingNotSupported {
                field: field.name().clone(),
                tp: other,
                allowed: vec![
                    PostgresType::Text,
                    PostgresType::Char,
                    PostgresType::Varchar,
                    PostgresType::Json,
                    PostgresType::Jsonb,
                    PostgresType::Numeric,
                    PostgresType::Name,
                    PostgresType::Xml,
                    PostgresType::JsonPath,
                ],
            }),
        }
    }
    /// The output for a string field whose metadata names a Postgres type.
    fn from_typname(typname: &str, field: &Field) -> Result<Self, ErrorKind> {
        match typname {
            "text" => Ok(StringOutputType::Text),
            "bpchar" => Ok(StringOutputType::Char),
            "varchar" => Ok(StringOutputType::Varchar),
            "json" => Ok(StringOutputType::Json),
            "jsonb" => Ok(StringOutputType::Jsonb),
            "numeric" => Ok(StringOutputType::Numeric),
            "name" => Ok(StringOutputType::Name),
            "xml" => Ok(StringOutputType::Xml),
            "jsonpath" => Ok(StringOutputType::JsonPath),
            _ => Err(ErrorKind::MetadataTypeMismatch {
                field: field.name().clone(),
                pg_type: typname.to_string(),
                data_type: field.data_type().clone(),
            }),
        }
    }

    pub fn postgres_datatype(&self) -> PostgresType {
        match self {
            StringOutputType::Text => PostgresType::Text,
            StringOutputType::Char => PostgresType::Char,
            StringOutputType::Varchar => PostgresType::Varchar,
            StringOutputType::Json => PostgresType::Json,
            StringOutputType::Jsonb => PostgresType::Jsonb,
            StringOutputType::Numeric => PostgresType::Numeric,
            StringOutputType::Name => PostgresType::Name,
            StringOutputType::Xml => PostgresType::Xml,
            StringOutputType::JsonPath => PostgresType::JsonPath,
        }
    }
}

macro_rules! impl_encoder_builder_with_variable_output {
    ($struct_name:ident, $enum_name:expr, $encoder_name:ident, $check_data_type:expr) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                if !$check_data_type(field.data_type()) {
                    return Err(ErrorKind::FieldTypeNotSupported {
                        encoder: stringify!($struct_name).to_string(),
                        tp: field.data_type().clone(),
                        field: field.name().clone(),
                    });
                }
                Ok(Self {
                    field,
                    output: StringOutputType::Text,
                })
            }
            pub fn new_with_output(
                field: Arc<Field>,
                output: PostgresType,
            ) -> Result<Self, ErrorKind> {
                let output = StringOutputType::from_postgres_type(output, &field)?;
                Ok(Self { field, output })
            }
        }
        impl BuildEncoder for $struct_name {
            fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
                let field = self.field.name();
                let arr = downcast_checked(arr, &field)?;
                Ok($enum_name($encoder_name {
                    field: self.field.name().clone(),
                    arr,
                    output: self.output.clone(),
                }))
            }
            fn schema(&self) -> Column {
                Column {
                    data_type: self.output.postgres_datatype().clone(),
                    nullable: self.field.is_nullable(),
                }
            }
            fn field(&self) -> Arc<Field> {
                self.field.clone()
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq)]
pub struct StringEncoderBuilder {
    field: Arc<Field>,
    output: StringOutputType,
}
impl_encoder_builder_with_variable_output!(
    StringEncoderBuilder,
    Encoder::String,
    StringEncoder,
    |dt: &DataType| matches!(dt, DataType::Utf8)
);

#[derive(Debug, Clone, PartialEq)]
pub struct LargeStringEncoderBuilder {
    field: Arc<Field>,
    output: StringOutputType,
}

impl_encoder_builder_with_variable_output!(
    LargeStringEncoderBuilder,
    Encoder::LargeString,
    LargeStringEncoder,
    |dt: &DataType| matches!(dt, DataType::LargeUtf8)
);

#[derive(Debug, Clone, PartialEq)]
pub struct BinaryEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    BinaryEncoderBuilder,
    Encoder::Binary,
    BinaryEncoder,
    |_: &Field| PostgresType::Bytea,
    |dt: &DataType| matches!(dt, DataType::Binary)
);

#[derive(Debug, Clone, PartialEq)]
pub struct LargeBinaryEncoderBuilder {
    field: Arc<Field>,
}
impl_encoder_builder_stateless_with_field!(
    LargeBinaryEncoderBuilder,
    Encoder::LargeBinary,
    LargeBinaryEncoder,
    |_: &Field| PostgresType::Bytea,
    |dt: &DataType| matches!(dt, DataType::LargeBinary)
);

macro_rules! impl_list_encoder_builder {
    ($struct_name:ident, $enum_name:expr, $encoder_name:ident) => {
        impl $struct_name {
            pub fn new(field: Arc<Field>) -> Result<Self, ErrorKind> {
                let levels = list_levels(&field, &Self::items(&field)?)?;
                let inner_encoder_builder = EncoderBuilder::try_new(levels.element().clone())?;
                Ok(Self {
                    field,
                    inner_encoder_builder: Arc::new(inner_encoder_builder),
                    levels,
                })
            }
            /// A builder that encodes the array's elements, below every level
            /// of nesting, with the given builder.
            pub fn new_with_inner(
                field: Arc<Field>,
                inner_encoder_builder: EncoderBuilder,
            ) -> Result<Self, ErrorKind> {
                let levels = list_levels(&field, &Self::items(&field)?)?;
                Ok(Self {
                    field,
                    inner_encoder_builder: Arc::new(inner_encoder_builder),
                    levels,
                })
            }
            /// The field of the items of a list field's outermost list.
            fn items(field: &Field) -> Result<Arc<Field>, ErrorKind> {
                match field.data_type() {
                    DataType::List(element)
                    | DataType::LargeList(element)
                    | DataType::FixedSizeList(element, _) => Ok(element.clone()),
                    _ => Err(ErrorKind::type_unsupported(
                        &field.name(),
                        field.data_type(),
                        format!("{:?} is not a list type", field.data_type()).as_str(),
                    )),
                }
            }
        }
        impl BuildEncoder for $struct_name {
            fn try_new<'a, 'b: 'a>(&'b self, arr: &'a dyn Array) -> Result<Encoder<'a>, ErrorKind> {
                let field = self.field.name().clone();
                let arr = downcast_checked(arr, &field)?;
                let inner_encoder_builder = self.inner_encoder_builder.clone();
                Ok($enum_name($encoder_name {
                    arr,
                    field,
                    inner_encoder_builder,
                    levels: self.levels.clone(),
                }))
            }
            fn schema(&self) -> Column {
                let mut column = self.inner_encoder_builder.schema();
                for _ in 0..self.levels.dimensions() {
                    column = Column {
                        data_type: PostgresType::List(("".to_string(), Box::new(column))),
                        nullable: true,
                    };
                }
                column.nullable = self.field.is_nullable();
                column
            }
            fn field(&self) -> Arc<Field> {
                self.field.clone()
            }
        }

        impl $struct_name {
            pub fn inner_encoder_builder(&self) -> EncoderBuilder {
                (*self.inner_encoder_builder).clone()
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq)]
pub struct ListEncoderBuilder {
    field: Arc<Field>,
    inner_encoder_builder: Arc<EncoderBuilder>,
    levels: ListLevels,
}

impl_list_encoder_builder!(ListEncoderBuilder, Encoder::List, ListEncoder);

#[derive(Debug, Clone, PartialEq)]
pub struct LargeListEncoderBuilder {
    field: Arc<Field>,
    inner_encoder_builder: Arc<EncoderBuilder>,
    levels: ListLevels,
}
impl_list_encoder_builder!(
    LargeListEncoderBuilder,
    Encoder::LargeList,
    LargeListEncoder
);

#[enum_dispatch(BuildEncoder)]
#[derive(Debug, Clone, PartialEq)]
pub enum EncoderBuilder {
    Boolean(BooleanEncoderBuilder),
    UInt8(UInt8EncoderBuilder),
    UInt16(UInt16EncoderBuilder),
    UInt32(UInt32EncoderBuilder),
    Int8(Int8EncoderBuilder),
    Int16(Int16EncoderBuilder),
    Int32(Int32EncoderBuilder),
    Int64(Int64EncoderBuilder),
    Float16(Float16EncoderBuilder),
    Float32(Float32EncoderBuilder),
    Float64(Float64EncoderBuilder),
    TimestampMicrosecond(TimestampMicrosecondEncoderBuilder),
    TimestampMillisecond(TimestampMillisecondEncoderBuilder),
    TimestampSecond(TimestampSecondEncoderBuilder),
    Date32(Date32EncoderBuilder),
    Time32Millisecond(Time32MillisecondEncoderBuilder),
    Time32Second(Time32SecondEncoderBuilder),
    Time64Microsecond(Time64MicrosecondEncoderBuilder),
    DurationMicrosecond(DurationMicrosecondEncoderBuilder),
    DurationMillisecond(DurationMillisecondEncoderBuilder),
    DurationSecond(DurationSecondEncoderBuilder),
    IntervalMonthDayNano(IntervalMonthDayNanoEncoderBuilder),
    Interval(IntervalEncoderBuilder),
    TimeTz(TimeTzEncoderBuilder),
    InternalChar(InternalCharEncoderBuilder),
    Oid(OidEncoderBuilder),
    UInt64(UInt64EncoderBuilder),
    FixedSizeBinary(FixedSizeBinaryEncoderBuilder),
    Inet(InetEncoderBuilder),
    Tid(TidEncoderBuilder),
    Geometric(GeometricEncoderBuilder),
    BitString(BitStringEncoderBuilder),
    TsVector(TsVectorEncoderBuilder),
    TsQuery(TsQueryEncoderBuilder),
    Range(RangeEncoderBuilder),
    Multirange(MultirangeEncoderBuilder),
    String(StringEncoderBuilder),
    LargeString(LargeStringEncoderBuilder),
    Binary(BinaryEncoderBuilder),
    LargeBinary(LargeBinaryEncoderBuilder),
    List(ListEncoderBuilder),
    LargeList(LargeListEncoderBuilder),
}

impl EncoderBuilder {
    /// Picks the encoder for a field.
    ///
    /// When the field's metadata names a Postgres type, the encoder writes that
    /// type, and a field whose Arrow type cannot be encoded as it is an error.
    /// Without metadata, the Postgres type is inferred from the Arrow type.
    pub fn try_new(field: Arc<Field>) -> Result<Self, ErrorKind> {
        let builder = Self::for_arrow_type(field.clone())?;
        let Some(pg_type) = field.metadata().get(PG_TYPE_METADATA_KEY) else {
            return Ok(builder);
        };

        let encoded = builder.schema().data_type.typname();
        if encoded.as_ref() != Some(pg_type) {
            return Err(ErrorKind::MetadataTypeMismatch {
                field: field.name().clone(),
                pg_type: pg_type.clone(),
                data_type: field.data_type().clone(),
            });
        }
        Ok(builder)
    }

    fn for_arrow_type(field: Arc<Field>) -> Result<Self, ErrorKind> {
        let string_output = match field.metadata().get(PG_TYPE_METADATA_KEY) {
            Some(typname) if matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) => {
                StringOutputType::from_typname(typname, &field)?
            }
            _ => StringOutputType::Text,
        };
        // The Postgres type the field's metadata names, which picks the
        // encoder when several Postgres types share the field's Arrow type.
        let metadata_type = field
            .metadata()
            .get(PG_TYPE_METADATA_KEY)
            .and_then(|typname| PostgresType::from_typname(typname, &field).ok());
        let data_type = field.data_type();
        let res = match data_type {
            DataType::Boolean => Self::Boolean(BooleanEncoderBuilder { field }),
            DataType::UInt8 if metadata_type == Some(PostgresType::InternalChar) => {
                Self::InternalChar(InternalCharEncoderBuilder { field })
            }
            DataType::UInt8 => Self::UInt8(UInt8EncoderBuilder { field }),
            DataType::UInt16 => Self::UInt16(UInt16EncoderBuilder { field }),
            DataType::UInt32 if matches!(metadata_type, Some(PostgresType::Oid(_))) => {
                Self::Oid(OidEncoderBuilder::new(field)?)
            }
            DataType::UInt32 => Self::UInt32(UInt32EncoderBuilder { field }),
            DataType::UInt64 => Self::UInt64(UInt64EncoderBuilder::new(field)?),
            // Note that rust-postgres encodes int8 to CHAR by default
            DataType::Int8 => Self::Int8(Int8EncoderBuilder {
                field,
                output: PostgresType::Int2,
            }),
            DataType::Int16 => Self::Int16(Int16EncoderBuilder { field }),
            DataType::Int32 => Self::Int32(Int32EncoderBuilder { field }),
            DataType::Int64 => {
                let output = match metadata_type {
                    Some(PostgresType::Money) => PostgresType::Money,
                    _ => PostgresType::Int8,
                };
                Self::Int64(Int64EncoderBuilder { field, output })
            }
            DataType::Float16 => Self::Float16(Float16EncoderBuilder { field }),
            DataType::Float32 => Self::Float32(Float32EncoderBuilder { field }),
            DataType::Float64 => Self::Float64(Float64EncoderBuilder { field }),
            DataType::Timestamp(unit, _) => match unit {
                TimeUnit::Nanosecond => {
                    return Err(ErrorKind::type_unsupported(
                        field.name(),
                        data_type,
                        "Postgres does not support ns precision; convert to us",
                    ))
                }
                TimeUnit::Microsecond => {
                    Self::TimestampMicrosecond(TimestampMicrosecondEncoderBuilder { field })
                }
                TimeUnit::Millisecond => {
                    Self::TimestampMillisecond(TimestampMillisecondEncoderBuilder { field })
                }
                TimeUnit::Second => Self::TimestampSecond(TimestampSecondEncoderBuilder { field }),
            },
            DataType::Date32 => Self::Date32(Date32EncoderBuilder { field }),
            DataType::Time32(unit) => match unit {
                TimeUnit::Millisecond => {
                    Self::Time32Millisecond(Time32MillisecondEncoderBuilder { field })
                }
                TimeUnit::Second => Self::Time32Second(Time32SecondEncoderBuilder { field }),
                _ => unreachable!(),
            },
            DataType::Time64(unit) => match unit {
                TimeUnit::Nanosecond => {
                    return Err(ErrorKind::type_unsupported(
                        field.name(),
                        data_type,
                        "Postgres does not support ns precision; convert to us",
                    ))
                }
                TimeUnit::Microsecond => {
                    Self::Time64Microsecond(Time64MicrosecondEncoderBuilder { field })
                }
                _ => unreachable!(),
            },
            DataType::Duration(unit) => match unit {
                TimeUnit::Nanosecond => {
                    return Err(ErrorKind::type_unsupported(
                        field.name(),
                        data_type,
                        "Postgres does not support ns precision; convert to us",
                    ))
                }
                TimeUnit::Microsecond => {
                    Self::DurationMicrosecond(DurationMicrosecondEncoderBuilder { field })
                }
                TimeUnit::Millisecond => {
                    Self::DurationMillisecond(DurationMillisecondEncoderBuilder { field })
                }
                TimeUnit::Second => Self::DurationSecond(DurationSecondEncoderBuilder { field }),
            },
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                Self::IntervalMonthDayNano(IntervalMonthDayNanoEncoderBuilder { field })
            }
            DataType::Struct(fields) if is_interval_struct(fields) => {
                Self::Interval(IntervalEncoderBuilder { field })
            }
            DataType::Struct(fields) if is_timetz_struct(fields) => {
                Self::TimeTz(TimeTzEncoderBuilder { field })
            }
            DataType::Struct(fields) if is_inet_struct(fields) => {
                Self::Inet(InetEncoderBuilder::new(field)?)
            }
            DataType::Struct(fields) if is_tid_struct(fields) => {
                Self::Tid(TidEncoderBuilder { field })
            }
            DataType::Utf8 => Self::String(StringEncoderBuilder {
                field,
                output: string_output,
            }),
            DataType::LargeUtf8 => Self::LargeString(LargeStringEncoderBuilder {
                field,
                output: string_output,
            }),
            DataType::Binary => Self::Binary(BinaryEncoderBuilder { field }),
            DataType::LargeBinary => Self::LargeBinary(LargeBinaryEncoderBuilder { field }),
            DataType::FixedSizeBinary(_) => {
                Self::FixedSizeBinary(FixedSizeBinaryEncoderBuilder::new(field)?)
            }
            DataType::Struct(fields) if geometric_type(fields).is_some() => {
                Self::Geometric(GeometricEncoderBuilder::new(field)?)
            }
            DataType::Struct(fields) if is_bit_string_struct(fields) => {
                Self::BitString(BitStringEncoderBuilder::new(field)?)
            }
            DataType::Struct(fields) if range_element(fields).is_some() => {
                Self::Range(RangeEncoderBuilder::new(field)?)
            }
            // A list of points is a point[] unless its metadata says polygon,
            // and a list of ranges a range[] unless it says multirange.
            DataType::List(_) if metadata_type == Some(PostgresType::Polygon) => {
                Self::Geometric(GeometricEncoderBuilder::new(field)?)
            }
            DataType::List(_) if matches!(metadata_type, Some(PostgresType::Multirange(_))) => {
                Self::Multirange(MultirangeEncoderBuilder::new(field)?)
            }
            DataType::List(item) if matches!(item.data_type(), DataType::Struct(fields) if is_lexeme_struct(fields)) => {
                Self::TsVector(TsVectorEncoderBuilder::new(field)?)
            }
            DataType::List(item) if matches!(item.data_type(), DataType::Struct(fields) if is_tsquery_node_struct(fields)) => {
                Self::TsQuery(TsQueryEncoderBuilder::new(field)?)
            }
            DataType::List(items) => {
                let levels = list_levels(&field, items)?;
                Self::List(ListEncoderBuilder {
                    inner_encoder_builder: Arc::new(Self::try_new(levels.element().clone())?),
                    field,
                    levels,
                })
            }
            DataType::LargeList(items) | DataType::FixedSizeList(items, _) => {
                let levels = list_levels(&field, items)?;
                Self::LargeList(LargeListEncoderBuilder {
                    inner_encoder_builder: Arc::new(Self::try_new(levels.element().clone())?),
                    field,
                    levels,
                })
            }
            _ => {
                return Err(ErrorKind::type_unsupported(
                    field.name(),
                    data_type,
                    "unknown type",
                ))
            }
        };
        Ok(res)
    }
}
