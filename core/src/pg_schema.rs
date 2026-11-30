use crate::bit_string::{bit_string_fields, is_bit_string_struct};
use crate::error::ErrorKind;
use crate::geometric::{
    box_fields, circle_fields, geometric_type, line_fields, lseg_fields, path_fields, point_fields,
    points_type,
};
use crate::inet::{inet_fields, is_inet_struct};
use crate::interval::{interval_fields, is_interval_struct};
use crate::range::{multirange_type, range_element, range_fields};
use crate::text_search::{is_lexeme_struct, is_tsquery_node_struct, tsquery_type, tsvector_type};
use crate::tid::{is_tid_struct, tid_fields};
use crate::timetz::{is_timetz_struct, timetz_fields};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit};
use std::collections::HashMap;
use std::sync::Arc;

/// The Arrow field metadata key that holds a column's Postgres type name.
///
/// The decoder writes it on every field, and the encoder reads it, so data that
/// went through Arrow or Parquet loads back into the type it came from.
pub const PG_TYPE_METADATA_KEY: &str = "pg_type";

/// The time zone of a timestamptz column when none is given.
pub const DEFAULT_TIMEZONE: &str = "UTC";

/// The schema of the catalog's built-in types. Extension and user-defined
/// types live in other schemas and have no decoder yet.
const BUILTIN_TYPE_SCHEMA: &str = "pg_catalog";

/// The most dimensions a Postgres array can have, MAXDIM in Postgres's source.
pub const MAX_ARRAY_DIMENSIONS: usize = 6;

/// The byte widths of the fixed-size binary types.
pub(crate) const UUID_SIZE: i32 = 16;
pub(crate) const MACADDR_SIZE: i32 = 6;
pub(crate) const MACADDR8_SIZE: i32 = 8;

/// The prefix of an array type's pg_type.typname: int4's array is _int4.
pub(crate) const ARRAY_TYPNAME_PREFIX: char = '_';

/// Arrow's usual name for a list's element field.
const LIST_ELEMENT_NAME: &str = "item";

#[derive(Debug, Clone, PartialEq)]
pub enum TypeSize {
    Fixed(usize),
    Variable,
}

/// The built-in types stored as a 4-byte unsigned integer: object
/// identifiers, transaction and command ids, and the reg* types, which are
/// oids that print as the name of the object they point to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OidKind {
    Oid,
    Xid,
    Cid,
    RegClass,
    RegCollation,
    RegConfig,
    RegDictionary,
    RegNamespace,
    RegOper,
    RegOperator,
    RegProc,
    RegProcedure,
    RegRole,
    RegType,
}

impl OidKind {
    pub const ALL: [OidKind; 14] = [
        OidKind::Oid,
        OidKind::Xid,
        OidKind::Cid,
        OidKind::RegClass,
        OidKind::RegCollation,
        OidKind::RegConfig,
        OidKind::RegDictionary,
        OidKind::RegNamespace,
        OidKind::RegOper,
        OidKind::RegOperator,
        OidKind::RegProc,
        OidKind::RegProcedure,
        OidKind::RegRole,
        OidKind::RegType,
    ];

    /// The type's name in pg_type.typname.
    pub const fn typname(self) -> &'static str {
        match self {
            OidKind::Oid => "oid",
            OidKind::Xid => "xid",
            OidKind::Cid => "cid",
            OidKind::RegClass => "regclass",
            OidKind::RegCollation => "regcollation",
            OidKind::RegConfig => "regconfig",
            OidKind::RegDictionary => "regdictionary",
            OidKind::RegNamespace => "regnamespace",
            OidKind::RegOper => "regoper",
            OidKind::RegOperator => "regoperator",
            OidKind::RegProc => "regproc",
            OidKind::RegProcedure => "regprocedure",
            OidKind::RegRole => "regrole",
            OidKind::RegType => "regtype",
        }
    }

    pub const fn oid(self) -> u32 {
        match self {
            OidKind::Oid => 26,
            OidKind::Xid => 28,
            OidKind::Cid => 29,
            OidKind::RegClass => 2205,
            OidKind::RegCollation => 4191,
            OidKind::RegConfig => 3734,
            OidKind::RegDictionary => 3769,
            OidKind::RegNamespace => 4089,
            OidKind::RegOper => 2203,
            OidKind::RegOperator => 2204,
            OidKind::RegProc => 24,
            OidKind::RegProcedure => 2202,
            OidKind::RegRole => 4096,
            OidKind::RegType => 2206,
        }
    }

    /// The kind with this pg_type.typname, or None for another type.
    pub fn from_typname(typname: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.typname() == typname)
    }
}

/// The built-in range types, by their element type. Each has a multirange
/// type, a set of ranges, from Postgres 14.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeKind {
    Int4,
    Int8,
    Numeric,
    Date,
    Timestamp,
    /// tstzrange, whose bounds decode in the given time zone.
    TimestampTz(String),
}

impl RangeKind {
    /// Every kind, with tstzrange in the given time zone.
    fn all(timezone: &str) -> [RangeKind; 6] {
        [
            RangeKind::Int4,
            RangeKind::Int8,
            RangeKind::Numeric,
            RangeKind::Date,
            RangeKind::Timestamp,
            RangeKind::TimestampTz(timezone.to_string()),
        ]
    }

    /// The type of the range's bounds.
    pub fn element(&self) -> PostgresType {
        match self {
            RangeKind::Int4 => PostgresType::Int4,
            RangeKind::Int8 => PostgresType::Int8,
            RangeKind::Numeric => PostgresType::Numeric,
            RangeKind::Date => PostgresType::Date,
            RangeKind::Timestamp => PostgresType::Timestamp,
            RangeKind::TimestampTz(timezone) => PostgresType::TimestampTz(timezone.clone()),
        }
    }

    pub const fn range_typname(&self) -> &'static str {
        match self {
            RangeKind::Int4 => "int4range",
            RangeKind::Int8 => "int8range",
            RangeKind::Numeric => "numrange",
            RangeKind::Date => "daterange",
            RangeKind::Timestamp => "tsrange",
            RangeKind::TimestampTz(_) => "tstzrange",
        }
    }

    pub const fn multirange_typname(&self) -> &'static str {
        match self {
            RangeKind::Int4 => "int4multirange",
            RangeKind::Int8 => "int8multirange",
            RangeKind::Numeric => "nummultirange",
            RangeKind::Date => "datemultirange",
            RangeKind::Timestamp => "tsmultirange",
            RangeKind::TimestampTz(_) => "tstzmultirange",
        }
    }

    pub const fn range_oid(&self) -> u32 {
        match self {
            RangeKind::Int4 => 3904,
            RangeKind::Int8 => 3926,
            RangeKind::Numeric => 3906,
            RangeKind::Date => 3912,
            RangeKind::Timestamp => 3908,
            RangeKind::TimestampTz(_) => 3910,
        }
    }

    pub const fn multirange_oid(&self) -> u32 {
        match self {
            RangeKind::Int4 => 4451,
            RangeKind::Int8 => 4536,
            RangeKind::Numeric => 4532,
            RangeKind::Date => 4535,
            RangeKind::Timestamp => 4533,
            RangeKind::TimestampTz(_) => 4534,
        }
    }

    fn from_range_typname(typname: &str, timezone: &str) -> Option<Self> {
        Self::all(timezone)
            .into_iter()
            .find(|kind| kind.range_typname() == typname)
    }

    fn from_multirange_typname(typname: &str, timezone: &str) -> Option<Self> {
        Self::all(timezone)
            .into_iter()
            .find(|kind| kind.multirange_typname() == typname)
    }

    /// The kind whose bounds decode to the given Arrow type.
    pub fn from_element_type(data_type: &DataType) -> Option<Self> {
        let kind = match data_type {
            DataType::Int32 => RangeKind::Int4,
            DataType::Int64 => RangeKind::Int8,
            DataType::Utf8 => RangeKind::Numeric,
            DataType::Date32 => RangeKind::Date,
            DataType::Timestamp(TimeUnit::Microsecond, None) => RangeKind::Timestamp,
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)) => {
                RangeKind::TimestampTz(timezone.to_string())
            }
            _ => return None,
        };
        Some(kind)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum PostgresType {
    Bool,
    Bytea,
    Int8,
    Int2,
    Int4,
    Char,
    Varchar,
    Text,
    Json,
    Jsonb,
    Float4,
    Float8,
    Numeric,
    Date,
    Time,
    Timestamp,
    TimestampTz(String),
    Interval,
    TimeTz,
    Name,
    Xml,
    JsonPath,
    Money,
    Uuid,
    MacAddr,
    MacAddr8,
    /// The single-byte "char" type, not bpchar.
    InternalChar,
    Oid(OidKind),
    Xid8,
    PgLsn,
    Inet,
    Cidr,
    Tid,
    Range(RangeKind),
    Multirange(RangeKind),
    TsVector,
    TsQuery,
    Point,
    Line,
    Lseg,
    Box,
    Path,
    Polygon,
    Circle,
    Bit,
    VarBit,
    List((String, Box<Column>)),
    Null,
}

impl PostgresType {
    pub const fn size(&self) -> TypeSize {
        match &self {
            PostgresType::Bool => TypeSize::Fixed(1),
            PostgresType::Bytea => TypeSize::Variable,
            PostgresType::Int2 => TypeSize::Fixed(2),
            PostgresType::Int4 => TypeSize::Fixed(4),
            PostgresType::Int8 => TypeSize::Fixed(8),
            PostgresType::Char => TypeSize::Variable,
            PostgresType::Varchar => TypeSize::Variable,
            PostgresType::Text => TypeSize::Variable,
            PostgresType::Json => TypeSize::Variable,
            PostgresType::Jsonb => TypeSize::Variable,
            PostgresType::Float4 => TypeSize::Fixed(4),
            PostgresType::Float8 => TypeSize::Fixed(8),
            PostgresType::Date => TypeSize::Fixed(4),
            PostgresType::Time => TypeSize::Fixed(8),
            PostgresType::Timestamp => TypeSize::Fixed(8),
            PostgresType::TimestampTz(_) => TypeSize::Fixed(8),
            PostgresType::Interval => TypeSize::Fixed(16),
            PostgresType::TimeTz => TypeSize::Fixed(12),
            PostgresType::Name => TypeSize::Variable,
            PostgresType::Xml => TypeSize::Variable,
            PostgresType::JsonPath => TypeSize::Variable,
            PostgresType::Money => TypeSize::Fixed(8),
            PostgresType::Uuid => TypeSize::Fixed(16),
            PostgresType::MacAddr => TypeSize::Fixed(6),
            PostgresType::MacAddr8 => TypeSize::Fixed(8),
            PostgresType::InternalChar => TypeSize::Fixed(1),
            PostgresType::Oid(_) => TypeSize::Fixed(4),
            PostgresType::Xid8 => TypeSize::Fixed(8),
            PostgresType::PgLsn => TypeSize::Fixed(8),
            PostgresType::Inet => TypeSize::Variable,
            PostgresType::Cidr => TypeSize::Variable,
            PostgresType::Tid => TypeSize::Fixed(6),
            PostgresType::Range(_) => TypeSize::Variable,
            PostgresType::Multirange(_) => TypeSize::Variable,
            PostgresType::TsVector => TypeSize::Variable,
            PostgresType::TsQuery => TypeSize::Variable,
            PostgresType::Point => TypeSize::Fixed(16),
            PostgresType::Line => TypeSize::Fixed(24),
            PostgresType::Lseg => TypeSize::Fixed(32),
            PostgresType::Box => TypeSize::Fixed(32),
            PostgresType::Path => TypeSize::Variable,
            PostgresType::Polygon => TypeSize::Variable,
            PostgresType::Circle => TypeSize::Fixed(24),
            PostgresType::Bit => TypeSize::Variable,
            PostgresType::VarBit => TypeSize::Variable,
            PostgresType::Numeric => TypeSize::Variable,
            PostgresType::List(_) => TypeSize::Variable,
            PostgresType::Null => TypeSize::Fixed(0),
        }
    }
    pub fn oid(&self) -> Option<u32> {
        match &self {
            PostgresType::Bool => Some(16),
            PostgresType::Bytea => Some(17),
            PostgresType::Int8 => Some(20),
            PostgresType::Int2 => Some(21),
            PostgresType::Int4 => Some(23),
            PostgresType::Char => Some(1042),
            PostgresType::Varchar => Some(1043),
            PostgresType::Text => Some(25),
            PostgresType::Json => Some(114),
            PostgresType::Jsonb => Some(3802),
            PostgresType::Float4 => Some(700),
            PostgresType::Float8 => Some(701),
            PostgresType::Numeric => Some(1700),
            PostgresType::Date => Some(1082),
            PostgresType::Time => Some(1083),
            PostgresType::Timestamp => Some(1114),
            PostgresType::TimestampTz(_) => Some(1184),
            PostgresType::Interval => Some(1186),
            PostgresType::TimeTz => Some(1266),
            PostgresType::Name => Some(19),
            PostgresType::Xml => Some(142),
            PostgresType::JsonPath => Some(4072),
            PostgresType::Money => Some(790),
            PostgresType::Uuid => Some(2950),
            PostgresType::MacAddr => Some(829),
            PostgresType::MacAddr8 => Some(774),
            PostgresType::InternalChar => Some(18),
            PostgresType::Oid(kind) => Some(kind.oid()),
            PostgresType::Xid8 => Some(5069),
            PostgresType::PgLsn => Some(3220),
            PostgresType::Inet => Some(869),
            PostgresType::Cidr => Some(650),
            PostgresType::Tid => Some(27),
            PostgresType::Range(kind) => Some(kind.range_oid()),
            PostgresType::Multirange(kind) => Some(kind.multirange_oid()),
            PostgresType::TsVector => Some(3614),
            PostgresType::TsQuery => Some(3615),
            PostgresType::Point => Some(600),
            PostgresType::Line => Some(628),
            PostgresType::Lseg => Some(601),
            PostgresType::Box => Some(603),
            PostgresType::Path => Some(602),
            PostgresType::Polygon => Some(604),
            PostgresType::Circle => Some(718),
            PostgresType::Bit => Some(1560),
            PostgresType::VarBit => Some(1562),
            PostgresType::List(_) => None,
            PostgresType::Null => None,
        }
    }
    pub fn name(&self) -> Option<String> {
        let v = match &self {
            PostgresType::Bool => "BOOL".to_string(),
            PostgresType::Bytea => "BYTEA".to_string(),
            PostgresType::Int8 => "INT8".to_string(),
            PostgresType::Int2 => "INT2".to_string(),
            PostgresType::Int4 => "INT4".to_string(),
            PostgresType::Char => "BPCHAR".to_string(),
            PostgresType::Varchar => "VARCHAR".to_string(),
            PostgresType::Text => "TEXT".to_string(),
            PostgresType::Json => "JSON".to_string(),
            PostgresType::Jsonb => "JSONB".to_string(),
            PostgresType::Float4 => "FLOAT4".to_string(),
            PostgresType::Float8 => "FLOAT8".to_string(),
            PostgresType::Numeric => "DECIMAL".to_string(),
            PostgresType::Date => "DATE".to_string(),
            PostgresType::Time => "TIME".to_string(),
            PostgresType::Timestamp => "TIMESTAMP".to_string(),
            PostgresType::TimestampTz(_) => "TIMESTAMPTZ".to_string(),
            PostgresType::Interval => "INTERVAL".to_string(),
            PostgresType::TimeTz => "TIMETZ".to_string(),
            PostgresType::Name => "NAME".to_string(),
            PostgresType::Xml => "XML".to_string(),
            PostgresType::JsonPath => "JSONPATH".to_string(),
            PostgresType::Money => "MONEY".to_string(),
            PostgresType::Uuid => "UUID".to_string(),
            PostgresType::MacAddr => "MACADDR".to_string(),
            PostgresType::MacAddr8 => "MACADDR8".to_string(),
            // Quoted, since a bare CHAR is bpchar.
            PostgresType::InternalChar => "\"char\"".to_string(),
            PostgresType::Oid(kind) => kind.typname().to_uppercase(),
            PostgresType::Xid8 => "XID8".to_string(),
            PostgresType::PgLsn => "PG_LSN".to_string(),
            PostgresType::Inet => "INET".to_string(),
            PostgresType::Cidr => "CIDR".to_string(),
            PostgresType::Tid => "TID".to_string(),
            PostgresType::Range(kind) => kind.range_typname().to_uppercase(),
            PostgresType::Multirange(kind) => kind.multirange_typname().to_uppercase(),
            PostgresType::TsVector => "TSVECTOR".to_string(),
            PostgresType::TsQuery => "TSQUERY".to_string(),
            PostgresType::Point => "POINT".to_string(),
            PostgresType::Line => "LINE".to_string(),
            PostgresType::Lseg => "LSEG".to_string(),
            PostgresType::Box => "BOX".to_string(),
            PostgresType::Path => "PATH".to_string(),
            PostgresType::Polygon => "POLYGON".to_string(),
            PostgresType::Circle => "CIRCLE".to_string(),
            PostgresType::Bit => "BIT".to_string(),
            PostgresType::VarBit => "VARBIT".to_string(),
            PostgresType::List((_, column)) => {
                // arrays of structs and such are not supported
                let inner_tp = column.data_type.name().unwrap();
                format!("{inner_tp}[]")
            }
            PostgresType::Null => "NULL".to_string(),
        };
        Some(v)
    }
}

impl PostgresType {
    /// The type's name in pg_type.typname. An array is named after its element
    /// with a leading underscore, as in the catalog. Null has no Postgres type.
    pub fn typname(&self) -> Option<String> {
        let name = match &self {
            PostgresType::Bool => "bool",
            PostgresType::Bytea => "bytea",
            PostgresType::Int8 => "int8",
            PostgresType::Int2 => "int2",
            PostgresType::Int4 => "int4",
            PostgresType::Char => "bpchar",
            PostgresType::Varchar => "varchar",
            PostgresType::Text => "text",
            PostgresType::Json => "json",
            PostgresType::Jsonb => "jsonb",
            PostgresType::Float4 => "float4",
            PostgresType::Float8 => "float8",
            PostgresType::Numeric => "numeric",
            PostgresType::Date => "date",
            PostgresType::Time => "time",
            PostgresType::Timestamp => "timestamp",
            PostgresType::TimestampTz(_) => "timestamptz",
            PostgresType::Interval => "interval",
            PostgresType::TimeTz => "timetz",
            PostgresType::Name => "name",
            PostgresType::Xml => "xml",
            PostgresType::JsonPath => "jsonpath",
            PostgresType::Money => "money",
            PostgresType::Uuid => "uuid",
            PostgresType::MacAddr => "macaddr",
            PostgresType::MacAddr8 => "macaddr8",
            PostgresType::InternalChar => "char",
            PostgresType::Oid(kind) => kind.typname(),
            PostgresType::Xid8 => "xid8",
            PostgresType::PgLsn => "pg_lsn",
            PostgresType::Inet => "inet",
            PostgresType::Cidr => "cidr",
            PostgresType::Tid => "tid",
            PostgresType::Range(kind) => kind.range_typname(),
            PostgresType::Multirange(kind) => kind.multirange_typname(),
            PostgresType::TsVector => "tsvector",
            PostgresType::TsQuery => "tsquery",
            PostgresType::Point => "point",
            PostgresType::Line => "line",
            PostgresType::Lseg => "lseg",
            PostgresType::Box => "box",
            PostgresType::Path => "path",
            PostgresType::Polygon => "polygon",
            PostgresType::Circle => "circle",
            PostgresType::Bit => "bit",
            PostgresType::VarBit => "varbit",
            PostgresType::List((_, column)) => {
                return match &column.data_type {
                    // Postgres has one array type per element type, whatever the
                    // number of dimensions, so a nested list has the name of the
                    // list inside it.
                    PostgresType::List(_) => column.data_type.typname(),
                    element => element.typname().map(|element| format!("_{element}")),
                };
            }
            PostgresType::Null => return None,
        };
        Some(name.to_string())
    }

    /// The number of dimensions of an array, the depth of its nested lists, or
    /// 0 for a type that is not an array.
    pub fn array_dimensions(&self) -> usize {
        match self {
            PostgresType::List((_, column)) => 1 + column.data_type.array_dimensions(),
            _ => 0,
        }
    }

    /// The element column of an array of any number of dimensions, or None for
    /// a type that is not an array.
    pub fn array_element(&self) -> Option<&Column> {
        match self {
            PostgresType::List((_, column)) => match &column.data_type {
                PostgresType::List(_) => column.data_type.array_element(),
                _ => Some(column),
            },
            _ => None,
        }
    }

    /// The time zone of a timestamptz, or of the elements of a timestamptz array.
    pub fn timezone(&self) -> Option<&str> {
        match self {
            PostgresType::TimestampTz(timezone)
            | PostgresType::Range(RangeKind::TimestampTz(timezone))
            | PostgresType::Multirange(RangeKind::TimestampTz(timezone)) => Some(timezone),
            PostgresType::List((_, column)) => column.data_type.timezone(),
            _ => None,
        }
    }

    /// The scalar type with this pg_type.typname, or None for an array or a
    /// type with no decoder. A timestamptz takes the given time zone.
    fn from_scalar_typname(typname: &str, timezone: &str) -> Option<Self> {
        let pg_type = match typname {
            "bool" => PostgresType::Bool,
            "bytea" => PostgresType::Bytea,
            "int8" => PostgresType::Int8,
            "int2" => PostgresType::Int2,
            "int4" => PostgresType::Int4,
            "bpchar" => PostgresType::Char,
            "varchar" => PostgresType::Varchar,
            "text" => PostgresType::Text,
            "json" => PostgresType::Json,
            "jsonb" => PostgresType::Jsonb,
            "float4" => PostgresType::Float4,
            "float8" => PostgresType::Float8,
            "numeric" => PostgresType::Numeric,
            "date" => PostgresType::Date,
            "time" => PostgresType::Time,
            "timestamp" => PostgresType::Timestamp,
            "timestamptz" => PostgresType::TimestampTz(timezone.to_string()),
            "interval" => PostgresType::Interval,
            "timetz" => PostgresType::TimeTz,
            "name" => PostgresType::Name,
            "xml" => PostgresType::Xml,
            "jsonpath" => PostgresType::JsonPath,
            "money" => PostgresType::Money,
            "uuid" => PostgresType::Uuid,
            "macaddr" => PostgresType::MacAddr,
            "macaddr8" => PostgresType::MacAddr8,
            "char" => PostgresType::InternalChar,
            "xid8" => PostgresType::Xid8,
            "pg_lsn" => PostgresType::PgLsn,
            "inet" => PostgresType::Inet,
            "cidr" => PostgresType::Cidr,
            "tid" => PostgresType::Tid,
            "tsvector" => PostgresType::TsVector,
            "tsquery" => PostgresType::TsQuery,
            "point" => PostgresType::Point,
            "line" => PostgresType::Line,
            "lseg" => PostgresType::Lseg,
            "box" => PostgresType::Box,
            "path" => PostgresType::Path,
            "polygon" => PostgresType::Polygon,
            "circle" => PostgresType::Circle,
            "bit" => PostgresType::Bit,
            "varbit" => PostgresType::VarBit,
            other => {
                return OidKind::from_typname(other)
                    .map(PostgresType::Oid)
                    .or_else(|| {
                        RangeKind::from_range_typname(other, timezone).map(PostgresType::Range)
                    })
                    .or_else(|| {
                        RangeKind::from_multirange_typname(other, timezone)
                            .map(PostgresType::Multirange)
                    })
            }
        };
        Some(pg_type)
    }

    /// The Postgres type a field's metadata names, with the parts the name
    /// leaves out, an array's element and a timestamptz's time zone, taken
    /// from the field's Arrow type.
    pub(crate) fn from_typname(typname: &str, field: &Field) -> Result<Self, ErrorKind> {
        if typname.starts_with(ARRAY_TYPNAME_PREFIX) {
            return match field.data_type() {
                DataType::List(element) | DataType::LargeList(element) => Ok(PostgresType::List((
                    element.name().to_string(),
                    Box::new(Column::try_from(element.as_ref())?),
                ))),
                other => Err(ErrorKind::MetadataTypeMismatch {
                    field: field.name().to_string(),
                    pg_type: typname.to_string(),
                    data_type: other.clone(),
                }),
            };
        }
        let timezone =
            arrow_timezone(field.data_type()).unwrap_or_else(|| DEFAULT_TIMEZONE.to_string());
        PostgresType::from_scalar_typname(typname, &timezone).ok_or_else(|| {
            ErrorKind::UnsupportedColumnType {
                typ: typname.to_string(),
            }
        })
    }
}

/// The time zone of a timestamp in an Arrow type: the type itself, a range's
/// bounds, or a multirange's ranges.
fn arrow_timezone(data_type: &DataType) -> Option<String> {
    match data_type {
        DataType::Timestamp(_, Some(timezone)) => Some(timezone.to_string()),
        DataType::Struct(fields) => range_element(fields).and_then(arrow_timezone),
        DataType::List(items) => arrow_timezone(items.data_type()),
        _ => None,
    }
}

impl From<PostgresType> for DataType {
    fn from(pg_type: PostgresType) -> Self {
        match pg_type {
            PostgresType::Bool => DataType::Boolean,
            PostgresType::Bytea => DataType::Binary,
            PostgresType::Int8 => DataType::Int64,
            PostgresType::Int2 => DataType::Int16,
            PostgresType::Int4 => DataType::Int32,
            PostgresType::Char => DataType::Utf8,
            PostgresType::Varchar => DataType::Utf8,
            PostgresType::Text => DataType::Utf8,
            PostgresType::Json => DataType::Utf8,
            PostgresType::Jsonb => DataType::Utf8,
            PostgresType::Float4 => DataType::Float32,
            PostgresType::Float8 => DataType::Float64,
            PostgresType::Numeric => DataType::Utf8,
            PostgresType::Date => DataType::Date32,
            PostgresType::Time => DataType::Time64(TimeUnit::Microsecond),
            PostgresType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            PostgresType::TimestampTz(timezone) => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(timezone.into()))
            }
            PostgresType::Interval => DataType::Struct(interval_fields()),
            PostgresType::TimeTz => DataType::Struct(timetz_fields()),
            PostgresType::Name => DataType::Utf8,
            PostgresType::Xml => DataType::Utf8,
            PostgresType::JsonPath => DataType::Utf8,
            PostgresType::Money => DataType::Int64,
            PostgresType::Uuid => DataType::FixedSizeBinary(UUID_SIZE),
            PostgresType::MacAddr => DataType::FixedSizeBinary(MACADDR_SIZE),
            PostgresType::MacAddr8 => DataType::FixedSizeBinary(MACADDR8_SIZE),
            PostgresType::InternalChar => DataType::UInt8,
            PostgresType::Oid(_) => DataType::UInt32,
            PostgresType::Xid8 => DataType::UInt64,
            PostgresType::PgLsn => DataType::UInt64,
            PostgresType::Inet | PostgresType::Cidr => DataType::Struct(inet_fields()),
            PostgresType::Tid => DataType::Struct(tid_fields()),
            PostgresType::Range(kind) => DataType::Struct(range_fields(kind.element().into())),
            PostgresType::Multirange(kind) => multirange_type(kind.element().into()),
            PostgresType::TsVector => tsvector_type(),
            PostgresType::TsQuery => tsquery_type(),
            PostgresType::Point => DataType::Struct(point_fields()),
            PostgresType::Line => DataType::Struct(line_fields()),
            PostgresType::Lseg => DataType::Struct(lseg_fields()),
            PostgresType::Box => DataType::Struct(box_fields()),
            PostgresType::Path => DataType::Struct(path_fields()),
            PostgresType::Polygon => points_type(),
            PostgresType::Circle => DataType::Struct(circle_fields()),
            PostgresType::Bit | PostgresType::VarBit => DataType::Struct(bit_string_fields()),
            PostgresType::List((name, column)) => {
                let name = name.replace("list_", "");
                DataType::List(Arc::new(column.to_field(&name)))
            }
            PostgresType::Null => DataType::Null,
        }
    }
}

impl TryFrom<DataType> for PostgresType {
    type Error = ErrorKind;
    fn try_from(data_type: DataType) -> Result<Self, ErrorKind> {
        // A geometric or range struct is told apart by its fields.
        if let DataType::Struct(fields) = &data_type {
            if let Some(pg_type) = geometric_type(fields) {
                return Ok(pg_type);
            }

            if let Some(element) = range_element(fields) {
                return RangeKind::from_element_type(element)
                    .map(PostgresType::Range)
                    .ok_or(ErrorKind::UnsupportedArrowType { typ: data_type });
            }
        }

        let pg_type = match data_type {
            DataType::Boolean => PostgresType::Bool,
            DataType::Binary => PostgresType::Bytea,
            DataType::Int64 => PostgresType::Int8,
            DataType::Int32 => PostgresType::Int4,
            DataType::Int16 => PostgresType::Int2,
            DataType::Utf8 => PostgresType::Text,
            DataType::Float32 => PostgresType::Float4,
            DataType::Float64 => PostgresType::Float8,
            DataType::Date32 => PostgresType::Date,
            DataType::Time64(_) => PostgresType::Time,
            DataType::Timestamp(_, tz) => {
                if let Some(timezone) = tz {
                    PostgresType::TimestampTz(timezone.to_string())
                } else {
                    PostgresType::Timestamp
                }
            }
            DataType::Duration(_) | DataType::Interval(IntervalUnit::MonthDayNano) => {
                PostgresType::Interval
            }
            DataType::Struct(ref fields) if is_interval_struct(fields) => PostgresType::Interval,
            DataType::Struct(ref fields) if is_timetz_struct(fields) => PostgresType::TimeTz,
            DataType::Struct(ref fields) if is_inet_struct(fields) => PostgresType::Inet,
            DataType::Struct(ref fields) if is_tid_struct(fields) => PostgresType::Tid,
            // Without metadata a bit string is a varbit, which holds any length.
            DataType::Struct(ref fields) if is_bit_string_struct(fields) => PostgresType::VarBit,
            DataType::List(ref items) if matches!(items.data_type(), DataType::Struct(fields) if is_lexeme_struct(fields)) => {
                PostgresType::TsVector
            }
            DataType::List(ref items) if matches!(items.data_type(), DataType::Struct(fields) if is_tsquery_node_struct(fields)) => {
                PostgresType::TsQuery
            }
            DataType::List(element) | DataType::LargeList(element) => PostgresType::List((
                element.name().to_string(),
                Box::new(Column::try_from(element.as_ref())?),
            )),
            DataType::Null => PostgresType::Null,
            _ => return Err(ErrorKind::UnsupportedArrowType { typ: data_type }),
        };
        Ok(pg_type)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub data_type: PostgresType,
    pub nullable: bool,
}

impl Column {
    /// The Arrow field for this column, with its Postgres type in the field's
    /// metadata.
    pub fn to_field(&self, name: &str) -> Field {
        let field = Field::new(name, self.data_type.clone().into(), self.nullable);
        match self.data_type.typname() {
            Some(typname) => {
                field.with_metadata(HashMap::from([(PG_TYPE_METADATA_KEY.to_string(), typname)]))
            }
            None => field,
        }
    }

    /// A column from its type's name in pg_type.typname. An array is named
    /// after its element with a leading underscore, as in the catalog.
    pub fn from_typname(typname: &str, nullable: bool, timezone: &str) -> Result<Self, ErrorKind> {
        let data_type = match typname.strip_prefix(ARRAY_TYPNAME_PREFIX) {
            Some(element) => PostgresType::List((
                LIST_ELEMENT_NAME.to_string(),
                Box::new(Column::from_typname(element, true, timezone)?),
            )),
            None => PostgresType::from_scalar_typname(typname, timezone).ok_or_else(|| {
                ErrorKind::UnsupportedColumnType {
                    typ: typname.to_string(),
                }
            })?,
        };
        Ok(Column {
            data_type,
            nullable,
        })
    }

    /// The same array column with the given number of dimensions, as nested
    /// lists of its element. The catalog cannot say how many dimensions an
    /// array column holds, so a schema built from it has one until told
    /// otherwise.
    pub fn with_array_dimensions(
        &self,
        column: &str,
        dimensions: usize,
    ) -> Result<Self, ErrorKind> {
        let invalid = |reason: &str| ErrorKind::InvalidArrayDimensions {
            column: column.to_string(),
            dimensions,
            reason: reason.to_string(),
        };
        let element = self
            .data_type
            .array_element()
            .ok_or_else(|| invalid("the column is not an array"))?;
        if dimensions == 0 || dimensions > MAX_ARRAY_DIMENSIONS {
            return Err(invalid("an array has 1 to 6 dimensions"));
        }

        let mut nested = element.clone();
        for _ in 0..dimensions {
            nested = Column {
                data_type: PostgresType::List((LIST_ELEMENT_NAME.to_string(), Box::new(nested))),
                // A sub-array is never null. Only the column's own nullability
                // is set below.
                nullable: true,
            };
        }
        nested.nullable = self.nullable;
        Ok(nested)
    }

    pub fn from_parts(
        name: &str,
        type_str: &str,
        nullable: &str,
        timezone: String,
    ) -> Result<Self, ErrorKind> {
        match type_str {
            "boolean" => Ok(Column {
                data_type: PostgresType::Bool,
                nullable: nullable == "t",
            }),
            "bytea" => Ok(Column {
                data_type: PostgresType::Bytea,
                nullable: nullable == "t",
            }),
            "bigint" => Ok(Column {
                data_type: PostgresType::Int8,
                nullable: nullable == "t",
            }),
            "smallint" => Ok(Column {
                data_type: PostgresType::Int2,
                nullable: nullable == "t",
            }),
            "integer" => Ok(Column {
                data_type: PostgresType::Int4,
                nullable: nullable == "t",
            }),
            "character" => Ok(Column {
                data_type: PostgresType::Char,
                nullable: nullable == "t",
            }),
            "character varying" => Ok(Column {
                data_type: PostgresType::Varchar,
                nullable: nullable == "t",
            }),
            "text" => Ok(Column {
                data_type: PostgresType::Text,
                nullable: nullable == "t",
            }),
            "json" => Ok(Column {
                data_type: PostgresType::Json,
                nullable: nullable == "t",
            }),
            "jsonb" => Ok(Column {
                data_type: PostgresType::Jsonb,
                nullable: nullable == "t",
            }),
            "real" => Ok(Column {
                data_type: PostgresType::Float4,
                nullable: nullable == "t",
            }),
            "double precision" => Ok(Column {
                data_type: PostgresType::Float8,
                nullable: nullable == "t",
            }),
            "numeric" => Ok(Column {
                data_type: PostgresType::Numeric,
                nullable: nullable == "t",
            }),
            "date" => Ok(Column {
                data_type: PostgresType::Date,
                nullable: nullable == "t",
            }),
            "time" => Ok(Column {
                data_type: PostgresType::Time,
                nullable: nullable == "t",
            }),
            "timestamp without time zone" => Ok(Column {
                data_type: PostgresType::Timestamp,
                nullable: nullable == "t",
            }),
            "timestamp with time zone" => Ok(Column {
                data_type: PostgresType::TimestampTz(timezone),
                nullable: nullable == "t",
            }),
            "interval" => Ok(Column {
                data_type: PostgresType::Interval,
                nullable: nullable == "t",
            }),
            typ if typ.ends_with("[]") => Ok(Column {
                data_type: PostgresType::List((
                    name.to_string(),
                    Box::new(Column {
                        data_type: Column::from_parts(name, &typ[..typ.len() - 2], "f", timezone)?
                            .data_type,
                        nullable: true,
                    }),
                )),
                nullable: nullable == "t",
            }),
            _ => Err(ErrorKind::UnsupportedColumnType {
                typ: type_str.to_string(),
            }),
        }
    }
}

/// One column of a table or query as the catalog describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogColumn {
    pub name: String,
    /// The schema the column's type belongs to, pg_namespace.nspname.
    pub type_schema: String,
    /// The type's pg_type.typname. An array type's name starts with an underscore.
    pub typname: String,
    pub nullable: bool,
}

#[derive(Debug, Clone)]
pub struct PostgresSchema {
    pub columns: Vec<(String, Column)>,
}

impl TryFrom<&Field> for Column {
    type Error = ErrorKind;

    /// Reads the Postgres type from the field's metadata, or infers it from the
    /// Arrow type when the field has none.
    fn try_from(field: &Field) -> Result<Column, ErrorKind> {
        let data_type = match field.metadata().get(PG_TYPE_METADATA_KEY) {
            Some(typname) => PostgresType::from_typname(typname, field)?,
            None => PostgresType::try_from(field.data_type().clone())?,
        };
        Ok(Column {
            data_type,
            nullable: field.is_nullable(),
        })
    }
}

impl From<PostgresSchema> for SchemaRef {
    fn from(pg_schema: PostgresSchema) -> Self {
        let fields: Vec<Field> = pg_schema
            .columns
            .iter()
            .map(|(name, col)| col.to_field(name))
            .collect();
        Arc::new(Schema::new(fields))
    }
}

impl TryFrom<Schema> for PostgresSchema {
    type Error = ErrorKind;
    fn try_from(schema: Schema) -> Result<PostgresSchema, ErrorKind> {
        let columns: Result<Vec<_>, ErrorKind> = schema
            .fields()
            .iter()
            .map(|field| Ok((field.name().to_string(), Column::try_from(field.as_ref())?)))
            .collect();

        Ok(PostgresSchema { columns: columns? })
    }
}

impl PostgresSchema {
    pub fn from_reader<R: std::io::Read>(
        mut reader: R,
        delim: char,
        timezone: String,
    ) -> Result<Self, ErrorKind> {
        let mut schema_str = String::new();
        reader.read_to_string(&mut schema_str)?;

        let schema = schema_str
            .split('\n')
            .filter(|s| !s.is_empty())
            .map(|s| {
                let parts: Vec<&str> = s.splitn(3, delim).collect();
                if parts.len() != 3 {
                    return Err(ErrorKind::InvalidColumnSpec {
                        spec: s.to_string(),
                    });
                }
                let name = parts[0];
                let typ = parts[1];
                let nullable = parts[2];
                let col = Column::from_parts(name, typ, nullable, timezone.to_string())?;
                Ok((name.to_string(), col))
            })
            .collect::<Result<Vec<(String, Column)>, ErrorKind>>()
            .map(|columns| PostgresSchema { columns })?;

        Ok(schema)
    }

    /// Builds a schema from catalog rows, one per column in order. Domains
    /// must already be resolved to their base types.
    pub fn from_catalog(columns: &[CatalogColumn], timezone: &str) -> Result<Self, ErrorKind> {
        let columns = columns
            .iter()
            .map(|column| {
                if column.type_schema != BUILTIN_TYPE_SCHEMA {
                    return Err(ErrorKind::UnsupportedColumnType {
                        typ: format!(
                            "{}.{} (column {})",
                            column.type_schema, column.typname, column.name
                        ),
                    });
                }
                let col = Column::from_typname(&column.typname, column.nullable, timezone)
                    .map_err(|_| ErrorKind::UnsupportedColumnType {
                        typ: format!("{} (column {})", column.typname, column.name),
                    })?;
                Ok((column.name.clone(), col))
            })
            .collect::<Result<Vec<_>, ErrorKind>>()?;
        Ok(PostgresSchema { columns })
    }

    /// The same schema with one array column given a number of dimensions.
    pub fn with_array_dimensions(
        &self,
        column: &str,
        dimensions: usize,
    ) -> Result<Self, ErrorKind> {
        let mut columns = self.columns.clone();
        let (_, target) = columns
            .iter_mut()
            .find(|(name, _)| name == column)
            .ok_or_else(|| ErrorKind::InvalidArrayDimensions {
                column: column.to_string(),
                dimensions,
                reason: "the schema has no such column".to_string(),
            })?;
        *target = target.with_array_dimensions(column, dimensions)?;
        Ok(PostgresSchema { columns })
    }

    /// The schema as JSON: a list of columns, each with its name, its type's
    /// pg_type.typname, whether it is nullable, for timestamptz and its arrays
    /// its time zone, and for an array of more than one dimension its number
    /// of dimensions.
    pub fn to_json(&self) -> String {
        let columns: Vec<serde_json::Value> = self
            .columns
            .iter()
            .map(|(name, column)| {
                let mut entry = serde_json::json!({
                    "name": name,
                    "type": column.data_type.typname(),
                    "nullable": column.nullable,
                });
                if let Some(timezone) = column.data_type.timezone() {
                    entry["timezone"] = serde_json::Value::from(timezone);
                }
                let dimensions = column.data_type.array_dimensions();
                if dimensions > 1 {
                    entry["dimensions"] = serde_json::Value::from(dimensions);
                }
                entry
            })
            .collect();
        serde_json::Value::from(columns).to_string()
    }

    /// Reads a schema written by to_json.
    pub fn from_json(json: &str) -> Result<Self, ErrorKind> {
        let invalid = |reason: String| ErrorKind::InvalidSchemaJson { reason };
        let entries: Vec<serde_json::Value> =
            serde_json::from_str(json).map_err(|e| invalid(e.to_string()))?;
        let columns = entries
            .iter()
            .map(|entry| {
                let text = |key: &str| {
                    entry[key]
                        .as_str()
                        .ok_or_else(|| invalid(format!("{key} must be a string in {entry}")))
                };
                let name = text("name")?;
                let nullable = entry["nullable"]
                    .as_bool()
                    .ok_or_else(|| invalid(format!("nullable must be a boolean in {entry}")))?;
                let timezone = entry["timezone"].as_str().unwrap_or(DEFAULT_TIMEZONE);
                let column = Column::from_typname(text("type")?, nullable, timezone)?;
                let column = match &entry["dimensions"] {
                    serde_json::Value::Null => column,
                    dimensions => {
                        let dimensions = dimensions.as_u64().ok_or_else(|| {
                            invalid(format!("dimensions must be a whole number in {entry}"))
                        })?;
                        column.with_array_dimensions(name, dimensions as usize)?
                    }
                };
                Ok((name.to_string(), column))
            })
            .collect::<Result<Vec<_>, ErrorKind>>()?;
        Ok(PostgresSchema { columns })
    }

    pub fn iter(&self) -> impl Iterator<Item = &(String, Column)> {
        self.columns.iter()
    }
}
