//! Postgres's interval in its binary format, and the Arrow struct it decodes to.
//!
//! An interval decodes to a struct of its three parts as Postgres stores them.
//! Arrow's month-day-nanosecond interval holds the same parts, but Parquet
//! cannot store it, and Parquet's own interval keeps only milliseconds.

use std::sync::Arc;

use arrow_array::types::IntervalMonthDayNano;
use arrow_schema::{DataType, Field, Fields};
use bytes::{BufMut, BytesMut};

use crate::error::ErrorKind;

/// The size of a binary interval: microseconds (8 bytes), days (4), months (4).
pub(crate) const INTERVAL_SIZE: usize = 16;

const NANOSECONDS_PER_MICROSECOND: i64 = 1_000;

pub(crate) const MONTHS_FIELD: &str = "months";
pub(crate) const DAYS_FIELD: &str = "days";
pub(crate) const MICROSECONDS_FIELD: &str = "microseconds";

/// The fields of the struct an interval decodes to. A null interval is a null
/// struct, so the parts themselves are never null.
pub(crate) fn interval_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(MONTHS_FIELD, DataType::Int32, false)),
        Arc::new(Field::new(DAYS_FIELD, DataType::Int32, false)),
        Arc::new(Field::new(MICROSECONDS_FIELD, DataType::Int64, false)),
    ])
}

/// Whether a struct's fields are an interval's parts, by name and type.
pub(crate) fn is_interval_struct(fields: &Fields) -> bool {
    let expected = interval_fields();
    fields.len() == expected.len()
        && fields.iter().zip(expected.iter()).all(|(field, part)| {
            field.name() == part.name() && field.data_type() == part.data_type()
        })
}

/// An interval as Postgres stores it.
///
/// Postgres keeps months, days and time apart, because a month and a day have
/// no fixed length. Its 'infinity' and '-infinity', from Postgres 17, have
/// every part at its largest or smallest value, and the struct holds them as
/// they are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgInterval {
    pub microseconds: i64,
    pub days: i32,
    pub months: i32,
}

impl PgInterval {
    /// 'infinity', from Postgres 17: every part at its largest value.
    const INFINITY: Self = Self {
        microseconds: i64::MAX,
        days: i32::MAX,
        months: i32::MAX,
    };

    /// '-infinity', from Postgres 17: every part at its smallest value.
    const NEG_INFINITY: Self = Self {
        microseconds: i64::MIN,
        days: i32::MIN,
        months: i32::MIN,
    };

    /// An interval of only microseconds, as an Arrow duration holds.
    pub(crate) fn from_microseconds(microseconds: i64) -> Self {
        Self {
            microseconds,
            days: 0,
            months: 0,
        }
    }

    /// Reads an interval from its binary format.
    pub(crate) fn decode(bytes: [u8; INTERVAL_SIZE]) -> Self {
        // Each range is a fixed slice of a fixed-size array, so try_into cannot fail.
        Self {
            microseconds: i64::from_be_bytes(bytes[..8].try_into().unwrap()),
            days: i32::from_be_bytes(bytes[8..12].try_into().unwrap()),
            months: i32::from_be_bytes(bytes[12..].try_into().unwrap()),
        }
    }

    /// Writes the interval in its binary format.
    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.microseconds);
        buf.put_i32(self.days);
        buf.put_i32(self.months);
    }

    /// The Postgres interval with the same parts as an Arrow interval.
    ///
    /// Postgres keeps whole microseconds, so leftover nanoseconds are an error
    /// rather than being rounded away.
    pub(crate) fn from_arrow(interval: IntervalMonthDayNano) -> Result<Self, ErrorKind> {
        if interval == IntervalMonthDayNano::MAX {
            return Ok(Self::INFINITY);
        }

        if interval == IntervalMonthDayNano::MIN {
            return Ok(Self::NEG_INFINITY);
        }

        // A fraction of a microsecond would be lost.
        if interval.nanoseconds % NANOSECONDS_PER_MICROSECOND != 0 {
            return Err(ErrorKind::Encode {
                reason: format!(
                    "an interval's time part of {} nanoseconds is not a whole number of microseconds",
                    interval.nanoseconds
                ),
            });
        }

        Ok(Self {
            microseconds: interval.nanoseconds / NANOSECONDS_PER_MICROSECOND,
            days: interval.days,
            months: interval.months,
        })
    }
}
