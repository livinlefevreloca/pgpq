//! Postgres's tid, a row's physical location, and the Arrow struct it decodes
//! to.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use bytes::{Buf, BufMut, BytesMut};

use crate::struct_fields::fields_match;

/// The size of a binary tid: the block number (4 bytes), then the item's
/// offset in the block (2).
pub(crate) const TID_SIZE: usize = 6;

pub(crate) const BLOCK_FIELD: &str = "block";
pub(crate) const OFFSET_FIELD: &str = "offset";

/// The fields of the struct a tid decodes to.
pub(crate) fn tid_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(BLOCK_FIELD, DataType::UInt32, false)),
        Arc::new(Field::new(OFFSET_FIELD, DataType::UInt16, false)),
    ])
}

/// Whether a struct's fields are a tid's parts.
pub(crate) fn is_tid_struct(fields: &Fields) -> bool {
    fields_match(fields, &tid_fields())
}

/// A tuple identifier, such as '(3,7)': block 3, item 7.
///
/// The default, '(0,0)', fills a null tid's slot under the struct's null.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PgTid {
    pub block: u32,
    pub offset: u16,
}

impl PgTid {
    /// Reads a tid from its binary format.
    pub(crate) fn decode(bytes: [u8; TID_SIZE]) -> Self {
        let mut bytes = &bytes[..];
        Self {
            block: bytes.get_u32(),
            offset: bytes.get_u16(),
        }
    }

    /// Writes the tid in its binary format.
    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(self.block);
        buf.put_u16(self.offset);
    }
}
