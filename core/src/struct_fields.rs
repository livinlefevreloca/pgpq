//! Arrow struct types that stand for one Postgres type, recognized by their
//! fields.

use arrow_schema::{DataType, Fields};

/// Whether a struct's fields have the expected names and shapes, in order.
pub(crate) fn fields_match(fields: &Fields, expected: &Fields) -> bool {
    fields.len() == expected.len()
        && fields.iter().zip(expected.iter()).all(|(field, part)| {
            field.name() == part.name() && same_shape(field.data_type(), part.data_type())
        })
}

/// Whether two Arrow types have the same shape: structs whose fields match,
/// lists whose items have the same shape, or otherwise the same type.
///
/// Nullability and a list's item name are not compared. A struct read back
/// from Parquet can come back with nullable fields, and with its lists' items
/// renamed from "item" to "element".
pub(crate) fn same_shape(data_type: &DataType, expected: &DataType) -> bool {
    match (data_type, expected) {
        (DataType::Struct(fields), DataType::Struct(expected)) => fields_match(fields, expected),
        (DataType::List(items), DataType::List(expected))
        | (DataType::LargeList(items), DataType::LargeList(expected)) => {
            same_shape(items.data_type(), expected.data_type())
        }
        _ => data_type == expected,
    }
}
