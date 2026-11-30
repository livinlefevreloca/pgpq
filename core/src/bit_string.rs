//! Postgres's bit and varbit in their binary format, and the Arrow struct they
//! decode to.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use bytes::{Buf, BufMut, BytesMut};

use crate::struct_fields::fields_match;

/// The size of the bit count before the bits.
const BIT_LENGTH_SIZE: usize = 4;

const BITS_PER_BYTE: usize = 8;

pub(crate) const BIT_LENGTH_FIELD: &str = "bit_length";
pub(crate) const BYTES_FIELD: &str = "bytes";

/// The fields of the struct a bit or varbit decodes to: the number of bits,
/// and the bits packed into bytes, first bit highest, as Postgres stores them.
pub(crate) fn bit_string_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(BIT_LENGTH_FIELD, DataType::UInt32, false)),
        Arc::new(Field::new(BYTES_FIELD, DataType::Binary, false)),
    ])
}

/// Whether a struct's fields are a bit string's parts.
pub(crate) fn is_bit_string_struct(fields: &Fields) -> bool {
    fields_match(fields, &bit_string_fields())
}

/// A bit string, such as B'10110': 5 bits, packed as the byte 0b1011_0000.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgBitString {
    pub bit_length: u32,
    pub bytes: Vec<u8>,
}

impl PgBitString {
    /// The bits as Postgres sends them: their number, then the bytes.
    pub(crate) fn new(bit_length: u32, bytes: Vec<u8>) -> Result<Self, String> {
        let expected = (bit_length as usize).div_ceil(BITS_PER_BYTE);

        // The bytes must hold exactly the bits, rounded up to a whole byte.
        if bytes.len() != expected {
            return Err(format!(
                "{bit_length} bits take {expected} bytes, not {}",
                bytes.len()
            ));
        }

        Ok(Self { bit_length, bytes })
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < BIT_LENGTH_SIZE {
            return Err(format!(
                "a bit string of {} bytes has no length",
                bytes.len()
            ));
        }

        let mut bytes = bytes;
        let bit_length = bytes.get_u32();
        Self::new(bit_length, bytes.to_vec())
    }

    pub(crate) fn encoded_size(&self) -> usize {
        BIT_LENGTH_SIZE + self.bytes.len()
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(self.bit_length);
        buf.put_slice(&self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bits_round_trip() {
        // B'10110' as Postgres sends it.
        let bytes = [0, 0, 0, 5, 0b1011_0000];
        let bits = PgBitString::decode(&bytes).unwrap();
        assert_eq!(bits.bit_length, 5);

        let mut buf = BytesMut::new();
        bits.encode(&mut buf);
        assert_eq!(&buf[..], &bytes[..]);
    }

    #[test]
    fn bytes_that_do_not_fit_the_length_are_an_error() {
        assert!(PgBitString::new(9, vec![0xff]).is_err());
        assert!(PgBitString::new(0, vec![0]).is_err());
    }
}
