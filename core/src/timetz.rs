//! Postgres's timetz in its binary format, and the Arrow struct it decodes to.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, TimeUnit};
use bytes::{Buf, BufMut, BytesMut};

use crate::struct_fields::fields_match;

/// The size of a binary timetz: microseconds since midnight (8 bytes), then
/// the zone offset (4).
pub(crate) const TIMETZ_SIZE: usize = 12;

pub(crate) const TIME_FIELD: &str = "time";
pub(crate) const UTC_OFFSET_FIELD: &str = "utc_offset_seconds";

/// The fields of the struct a timetz decodes to: the local time, and the
/// offset from UTC in seconds, positive east of Greenwich as in '+05:30'.
pub(crate) fn timetz_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(
            TIME_FIELD,
            DataType::Time64(TimeUnit::Microsecond),
            false,
        )),
        Arc::new(Field::new(UTC_OFFSET_FIELD, DataType::Int32, false)),
    ])
}

/// Whether a struct's fields are a timetz's parts.
pub(crate) fn is_timetz_struct(fields: &Fields) -> bool {
    fields_match(fields, &timetz_fields())
}

/// A time of day with a UTC offset, as Postgres stores it.
///
/// The default, midnight at UTC, fills a null timetz's slot under the
/// struct's null.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PgTimeTz {
    /// Microseconds since midnight, local time.
    pub microseconds: i64,
    /// Seconds east of UTC, so '+05:30' is 19800.
    pub utc_offset_seconds: i32,
}

impl PgTimeTz {
    /// Reads a timetz from its binary format.
    pub(crate) fn decode(bytes: [u8; TIMETZ_SIZE]) -> Self {
        let mut bytes = &bytes[..];
        let microseconds = bytes.get_i64();
        // Postgres stores the zone as seconds west of UTC, the sign of POSIX
        // time zones, so '+05:30' is stored as -19800.
        let seconds_west = bytes.get_i32();
        Self {
            microseconds,
            utc_offset_seconds: -seconds_west,
        }
    }

    /// Writes the timetz in its binary format.
    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.microseconds);
        buf.put_i32(-self.utc_offset_seconds);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_reads_the_offset_east_of_utc() {
        // '08:00:00+05:30' as Postgres sends it.
        let bytes = [0, 0, 0, 6, 0xb4, 0x9d, 0x20, 0, 0xff, 0xff, 0xb2, 0xa8];
        let timetz = PgTimeTz::decode(bytes);
        assert_eq!(timetz.microseconds, 8 * 3600 * 1_000_000);
        assert_eq!(timetz.utc_offset_seconds, 19_800);

        let mut buf = BytesMut::new();
        timetz.encode(&mut buf);
        assert_eq!(&buf[..], &bytes[..]);
    }
}
