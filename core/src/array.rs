//! Postgres's array binary format, and the nested Arrow lists an array maps to.
//!
//! An array of n dimensions maps to n nested Lists. Only the innermost List
//! holds the elements. Each List above it holds offsets into the one below.

use arrow_schema::{DataType, Field, FieldRef};
use bytes::{BufMut, BytesMut};

use crate::buffer_view::BufferView;
use crate::error::ErrorKind;
use crate::pg_schema::{PostgresType, ARRAY_TYPNAME_PREFIX, PG_TYPE_METADATA_KEY};

/// The first index of every dimension of an array pgpq reads or writes.
pub(crate) const ARRAY_LOWER_BOUND: i32 = 1;

/// The has-nulls flag in an array header, set when any element is null.
const HAS_NULLS_FLAG: i32 = 1;

/// The length of each dimension of one array value, outermost first.
///
/// Postgres arrays are rectangular: every sub-array at one depth has the same
/// length. So the lengths alone place every element, which Postgres writes in
/// row-major order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArrayShape {
    lengths: Vec<usize>,
}

impl ArrayShape {
    pub(crate) fn new(lengths: Vec<usize>) -> Self {
        Self { lengths }
    }

    pub(crate) fn dimensions(&self) -> usize {
        self.lengths.len()
    }

    /// The number of elements across every dimension.
    pub(crate) fn element_count(&self) -> usize {
        // An array of no dimensions is empty, though an empty product is 1.
        if self.lengths.is_empty() {
            return 0;
        }
        self.lengths.iter().product()
    }

    /// Whether the array holds no elements. Postgres sends an empty array with
    /// no dimensions, but a dimension of length 0 holds no elements either.
    pub(crate) fn is_empty(&self) -> bool {
        self.element_count() == 0
    }

    /// The lengths of the dimensions after the outermost, outermost first.
    /// Each one is a level of lists inside the array.
    pub(crate) fn inner_lengths(&self) -> &[usize] {
        self.lengths.get(1..).unwrap_or_default()
    }
}

/// The header that starts every binary array value, after its field length.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArrayHeader {
    pub shape: ArrayShape,
    pub has_nulls: bool,
    /// The OID of the element type. Postgres rejects an array whose element
    /// OID does not match the column's.
    pub element_oid: u32,
}

impl ArrayHeader {
    /// Reads a header: the number of dimensions, the has-nulls flag, the
    /// element OID, then the length and lower bound of each dimension.
    pub(crate) fn decode(buf: &mut BufferView, column: &str) -> Result<Self, ErrorKind> {
        let dimensions = buf.consume_into_u32()? as usize;
        let has_nulls = buf.consume_into_i32()? == HAS_NULLS_FLAG;
        let element_oid = buf.consume_into_u32()?;

        let mut lengths = Vec::with_capacity(dimensions);
        for _ in 0..dimensions {
            lengths.push(buf.consume_into_u32()? as usize);
            let lower_bound = buf.consume_into_i32()?;

            // Each dimension of a Postgres array carries its own first index,
            // its lower bound. It is 1 unless something set it: a literal
            // with explicit bounds such as '[0:2]={1,2,3}', or an assignment
            // below the first index, since a[0] := 9 on '{1,2,3}' makes
            // '[0:3]={9,1,2,3}'. The bound is part of the value, and
            // '[0:2]={1,2,3}' = '{1,2,3}' is false. An Arrow List always
            // starts at 0 and has nowhere to keep a bound, so reading the
            // array as a List would change it with no error.
            if lower_bound != ARRAY_LOWER_BOUND {
                return Err(ErrorKind::Decode {
                    reason: format!(
                        "an array starts at index {lower_bound} rather than {ARRAY_LOWER_BOUND}"
                    ),
                    name: column.to_string(),
                });
            }
        }

        Ok(Self {
            shape: ArrayShape::new(lengths),
            has_nulls,
            element_oid,
        })
    }

    /// Writes the header, with every dimension starting at index 1.
    pub(crate) fn encode(&self, buf: &mut BytesMut, column: &str) -> Result<(), ErrorKind> {
        buf.put_i32(self.shape.dimensions() as i32);
        buf.put_i32(if self.has_nulls { HAS_NULLS_FLAG } else { 0 });
        buf.put_u32(self.element_oid);
        for &length in &self.shape.lengths {
            let length =
                i32::try_from(length).map_err(|_| ErrorKind::field_too_large(column, length))?;
            buf.put_i32(length);
            buf.put_i32(ARRAY_LOWER_BOUND);
        }
        Ok(())
    }
}

/// Whether a list field is a level of an array, rather than a value of a
/// Postgres type that decodes to a list, such as tsvector or polygon.
///
/// A field's pg_type metadata names an array type for an array level. With no
/// metadata, a list is an array level unless its shape is a Postgres type's.
fn is_array_level(field: &Field) -> bool {
    match field.metadata().get(PG_TYPE_METADATA_KEY) {
        Some(typname) => typname.starts_with(ARRAY_TYPNAME_PREFIX),
        None => PostgresType::try_from(field.data_type().clone())
            .map_or(true, |pg_type| matches!(pg_type, PostgresType::List(_))),
    }
}

/// The item fields of a nested List type, one per array dimension.
///
/// The outermost is the field of the items of the column's own List. Each
/// field below it is the field of the items of the List one level down. The
/// last is the field of the array's elements, the only level that holds
/// values.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ListLevels {
    outer: FieldRef,
    /// The fields below the outermost, outermost first. Empty for an array of
    /// one dimension, whose outermost field is also its element field.
    inner: Vec<FieldRef>,
}

impl ListLevels {
    /// The levels of a List or LargeList type, or None for any other type.
    pub(crate) fn of(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::List(items) | DataType::LargeList(items) => Some(Self::below(items.clone())),
            _ => None,
        }
    }

    /// The levels from a list's item field down, following nested Lists and
    /// LargeLists while they are levels of the array.
    pub(crate) fn below(outer: FieldRef) -> Self {
        let mut inner = vec![];
        let mut level = &outer;
        while let (true, DataType::List(items) | DataType::LargeList(items)) =
            (is_array_level(level), level.data_type())
        {
            inner.push(items.clone());
            level = items;
        }
        Self { outer, inner }
    }

    pub(crate) fn dimensions(&self) -> usize {
        1 + self.inner.len()
    }

    /// The field of the items of the column's own List.
    pub(crate) fn outer(&self) -> &FieldRef {
        &self.outer
    }

    /// The field of the array's elements, below every level of lists.
    pub(crate) fn element(&self) -> &FieldRef {
        self.inner.last().unwrap_or(&self.outer)
    }

    /// The fields below the outermost, outermost first. Each one is the field
    /// of a level of lists inside one array, lined up with
    /// ArrayShape::inner_lengths.
    pub(crate) fn inner(&self) -> &[FieldRef] {
        &self.inner
    }
}
