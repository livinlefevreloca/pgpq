use arrow_schema::{ArrowError, DataType, Field};
use thiserror::Error;

use crate::pg_schema::PostgresType;

#[derive(Debug, Error)]
pub enum ErrorKind {
    #[error("Type mismatch for column {field}: expected {expected} but got {actual:?}")]
    ColumnTypeMismatch {
        field: String,
        expected: String,
        actual: DataType,
    },
    #[error("Arrow type {tp} for field {field} is not supported (detail: {msg})")]
    TypeNotSupported {
        field: String,
        tp: DataType,
        msg: String,
    },
    #[error("field {field} exceeds the maximum allowed size for binary copy ({size} bytes)")]
    FieldTooLarge { field: String, size: usize },
    #[error("error encoding message: {reason}")]
    Encode {
        // E.g. because Postgres' binary format only supports fields up to 32bits
        reason: String,
    },
    #[error("Type {tp:?} for {field} not supported; supported types are {allowed:?}")]
    EncodingNotSupported {
        field: String,
        tp: PostgresType,
        allowed: Vec<PostgresType>,
    },
    #[error("Encoder {encoder:?} does not support field type {tp:?} for field {field:?}")]
    FieldTypeNotSupported {
        encoder: String,
        tp: DataType,
        field: String,
    },
    #[error(
        "Field {field} has Postgres type {pg_type} in its metadata, which cannot be encoded from Arrow type {data_type}"
    )]
    MetadataTypeMismatch {
        field: String,
        pg_type: String,
        data_type: DataType,
    },
    #[error("Column {column} cannot have {dimensions} array dimensions: {reason}")]
    InvalidArrayDimensions {
        column: String,
        dimensions: usize,
        reason: String,
    },
    #[error("Invalid schema JSON: {reason}")]
    InvalidSchemaJson { reason: String },
    #[error("Missing encoder for field {field}")]
    EncoderMissing { field: String },
    #[error("No fields match supplied encoder fields: {fields:?}")]
    UnknownFields { fields: Vec<String> },

    // Decoding
    #[error("Error decoding column {name}: {reason}")]
    Decode { reason: String, name: String },
    #[error("Got invalid binary file header {bytes:?}")]
    InvalidBinaryHeader {
        bytes: [u8; crate::HEADER_MAGIC_LEN],
    },
    #[error("Reached EOF in the middle of a tuple. partial tuple: {remaining_bytes:?}")]
    IncompleteDecode { remaining_bytes: Vec<u8> },
    #[error("The stream ended without the COPY trailer")]
    MissingTrailer,
    #[error("Data followed the COPY trailer")]
    DataAfterTrailer,
    #[error("A row has {actual} fields but the schema has {expected} columns")]
    UnexpectedFieldCount { expected: usize, actual: i16 },
    #[error("Malformed row: {reason}")]
    MalformedRow { reason: String },
    #[error("Unsupported COPY header flags {flags:#x}; rows with OIDs are not supported")]
    UnsupportedHeaderFlags { flags: u32 },
    #[error("The batch size must be at least one row")]
    InvalidBatchSize,
    #[error("The decoder already failed and cannot accept more data")]
    DecoderFailed,
    #[error("Expected data size was not found")]
    IncompleteData,
    #[error("Invalid column specification: {spec}")]
    InvalidColumnSpec { spec: String },
    #[error("Invalid column type found while parsing schema: {typ}")]
    UnsupportedColumnType { typ: String },
    #[error("Got an error in an IO Operation: {io_error:?}")]
    IOError { io_error: std::io::Error },
    #[error("Got an error: {name} in Arrow while decoding: {reason}")]
    ArrowErrorDecode { reason: String, name: String },
    #[error("ArrowType: {typ:?} not currently supported for decoding")]
    UnsupportedArrowType { typ: DataType },
}

impl From<std::io::Error> for ErrorKind {
    fn from(io_error: std::io::Error) -> Self {
        ErrorKind::IOError { io_error }
    }
}

impl From<ArrowError> for ErrorKind {
    fn from(arrow_error: ArrowError) -> Self {
        ErrorKind::ArrowErrorDecode {
            reason: arrow_error.to_string(),
            name: "ArrowError".to_string(),
        }
    }
}

impl ErrorKind {
    pub(crate) fn field_too_large(field: &str, size: usize) -> ErrorKind {
        ErrorKind::FieldTooLarge {
            field: field.to_string(),
            size,
        }
    }

    /// The error with a decode error's column set to name. Other errors are
    /// unchanged.
    pub(crate) fn in_column(self, name: &str) -> ErrorKind {
        match self {
            ErrorKind::Decode { reason, .. } => ErrorKind::Decode {
                reason,
                name: name.to_string(),
            },
            other => other,
        }
    }

    pub(crate) fn type_unsupported(field: &str, tp: &DataType, msg: &str) -> ErrorKind {
        ErrorKind::TypeNotSupported {
            field: field.to_string(),
            tp: tp.clone(),
            msg: msg.to_string(),
        }
    }

    /// A field whose Arrow type has no default Postgres type, and whose
    /// pg_type metadata names none of the types it can be written as.
    pub(crate) fn unsupported_metadata_output(
        field: &Field,
        allowed: &[PostgresType],
    ) -> ErrorKind {
        ErrorKind::type_unsupported(
            field.name(),
            field.data_type(),
            &format!(
                "a field of this type needs pg_type metadata naming one of {}",
                allowed
                    .iter()
                    .filter_map(PostgresType::typname)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )
    }

    pub(crate) fn unsupported_encoding(
        field: &str,
        tp: &PostgresType,
        allowed: &[PostgresType],
    ) -> ErrorKind {
        ErrorKind::EncodingNotSupported {
            field: field.to_string(),
            tp: tp.clone(),
            allowed: allowed.to_owned(),
        }
    }

    pub(crate) fn mismatched_column_type(
        field: &str,
        expected: &str,
        actual: &DataType,
    ) -> ErrorKind {
        ErrorKind::ColumnTypeMismatch {
            field: field.to_string(),
            expected: expected.to_string(),
            actual: actual.clone(),
        }
    }
}
