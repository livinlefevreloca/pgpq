//! Arrow struct types that stand for one Postgres type, recognized by their
//! fields.

use arrow_schema::Fields;

/// Whether a struct's fields have the expected names and types, in order.
/// Nullability is not compared, since a struct read back from Parquet can
/// come back with nullable fields.
pub(crate) fn fields_match(fields: &Fields, expected: &Fields) -> bool {
    fields.len() == expected.len()
        && fields.iter().zip(expected.iter()).all(|(field, part)| {
            field.name() == part.name() && field.data_type() == part.data_type()
        })
}
