use crate::utils::PythonRepr;
use pyo3::class::basic::CompareOp;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyNotImplemented;

macro_rules! impl_simple {
    ($struct:ident, $pg_type:expr) => {
        impl_simple!($struct, $pg_type, stringify!($struct));
    };
    ($struct:ident, $pg_type:expr, $py_name:expr) => {
        #[pymethods]
        impl $struct {
            #[new]
            fn new() -> Self {
                Self {}
            }
            fn __repr__(&self, py: Python) -> String {
                self.py_repr(py)
            }
            fn __str__(&self, py: Python) -> String {
                self.__repr__(py)
            }
            fn __richcmp__(
                &self,
                other: &Self,
                op: CompareOp,
                py: Python<'_>,
            ) -> PyResult<PyObject> {
                let res = match op {
                    CompareOp::Eq => (self == other)
                        .into_pyobject(py)?
                        .to_owned()
                        .into_any()
                        .unbind(),
                    CompareOp::Ne => (self != other)
                        .into_pyobject(py)?
                        .to_owned()
                        .into_any()
                        .unbind(),
                    _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
                };
                Ok(res)
            }
            fn ddl(&self) -> Option<String> {
                pgpq::pg_schema::PostgresType::from(self.clone()).name()
            }
        }
        impl From<$struct> for pgpq::pg_schema::PostgresType {
            fn from(_val: $struct) -> Self {
                $pg_type
            }
        }
        impl PythonRepr for $struct {
            fn py_repr(&self, _py: Python) -> String {
                format!("{}()", $py_name)
            }
        }
    };
}

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Bool;
impl_simple!(Bool, pgpq::pg_schema::PostgresType::Bool);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Bytea;
impl_simple!(Bytea, pgpq::pg_schema::PostgresType::Bytea);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int8;
impl_simple!(Int8, pgpq::pg_schema::PostgresType::Int8);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int2;
impl_simple!(Int2, pgpq::pg_schema::PostgresType::Int2);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int4;
impl_simple!(Int4, pgpq::pg_schema::PostgresType::Int4);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Char;
impl_simple!(Char, pgpq::pg_schema::PostgresType::Char);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Varchar;
impl_simple!(Varchar, pgpq::pg_schema::PostgresType::Varchar);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Text;
impl_simple!(Text, pgpq::pg_schema::PostgresType::Text);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Json;
impl_simple!(Json, pgpq::pg_schema::PostgresType::Json);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Jsonb;
impl_simple!(Jsonb, pgpq::pg_schema::PostgresType::Jsonb);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Float4;
impl_simple!(Float4, pgpq::pg_schema::PostgresType::Float4);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Float8;
impl_simple!(Float8, pgpq::pg_schema::PostgresType::Float8);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Numeric;
impl_simple!(Numeric, pgpq::pg_schema::PostgresType::Numeric);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Date;
impl_simple!(Date, pgpq::pg_schema::PostgresType::Date);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Time;
impl_simple!(Time, pgpq::pg_schema::PostgresType::Time);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Timestamp;
impl_simple!(Timestamp, pgpq::pg_schema::PostgresType::Timestamp);

/// timestamp with time zone. Decoded values carry timezone in their Arrow type.
#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TimestampTz {
    #[pyo3(get)]
    timezone: String,
}

#[pymethods]
impl TimestampTz {
    #[new]
    #[pyo3(signature = (timezone = "UTC".to_string()))]
    fn new(timezone: String) -> Self {
        Self { timezone }
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
    fn ddl(&self) -> Option<String> {
        Some("TIMESTAMPTZ".to_string())
    }
}

impl From<TimestampTz> for pgpq::pg_schema::PostgresType {
    fn from(val: TimestampTz) -> Self {
        pgpq::pg_schema::PostgresType::TimestampTz(val.timezone)
    }
}

impl PythonRepr for TimestampTz {
    fn py_repr(&self, _py: Python) -> String {
        format!("TimestampTz({:?})", self.timezone)
    }
}

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Interval;
impl_simple!(Interval, pgpq::pg_schema::PostgresType::Interval);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int4Range;
impl_simple!(
    Int4Range,
    pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Int4)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int8Range;
impl_simple!(
    Int8Range,
    pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Int8)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct NumRange;
impl_simple!(
    NumRange,
    pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Numeric)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct DateRange;
impl_simple!(
    DateRange,
    pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Date)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TsRange;
impl_simple!(
    TsRange,
    pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Timestamp)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int4Multirange;
impl_simple!(
    Int4Multirange,
    pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Int4)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Int8Multirange;
impl_simple!(
    Int8Multirange,
    pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Int8)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct NumMultirange;
impl_simple!(
    NumMultirange,
    pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Numeric)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct DateMultirange;
impl_simple!(
    DateMultirange,
    pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Date)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TsMultirange;
impl_simple!(
    TsMultirange,
    pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Timestamp)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TsVector;
impl_simple!(TsVector, pgpq::pg_schema::PostgresType::TsVector);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TsQuery;
impl_simple!(TsQuery, pgpq::pg_schema::PostgresType::TsQuery);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Point;
impl_simple!(Point, pgpq::pg_schema::PostgresType::Point);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Line;
impl_simple!(Line, pgpq::pg_schema::PostgresType::Line);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Lseg;
impl_simple!(Lseg, pgpq::pg_schema::PostgresType::Lseg);

/// box, named GeometricBox in Rust so it does not hide Rust's Box.
#[pyclass(module = "pgpq._pgpq", name = "Box")]
#[derive(Debug, Clone, PartialEq)]
pub struct GeometricBox;
impl_simple!(GeometricBox, pgpq::pg_schema::PostgresType::Box, "Box");

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Path;
impl_simple!(Path, pgpq::pg_schema::PostgresType::Path);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Polygon;
impl_simple!(Polygon, pgpq::pg_schema::PostgresType::Polygon);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Circle;
impl_simple!(Circle, pgpq::pg_schema::PostgresType::Circle);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Bit;
impl_simple!(Bit, pgpq::pg_schema::PostgresType::Bit);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct VarBit;
impl_simple!(VarBit, pgpq::pg_schema::PostgresType::VarBit);

/// tstzrange, whose bounds decode in the given time zone.
#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TstzRange {
    #[pyo3(get)]
    timezone: String,
}

#[pymethods]
impl TstzRange {
    #[new]
    #[pyo3(signature = (timezone = "UTC".to_string()))]
    fn new(timezone: String) -> Self {
        Self { timezone }
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
    fn ddl(&self) -> Option<String> {
        Some("TSTZRANGE".to_string())
    }
}

impl From<TstzRange> for pgpq::pg_schema::PostgresType {
    fn from(val: TstzRange) -> Self {
        pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::TimestampTz(val.timezone))
    }
}

impl PythonRepr for TstzRange {
    fn py_repr(&self, _py: Python) -> String {
        format!("TstzRange({:?})", self.timezone)
    }
}

/// tstzmultirange, whose bounds decode in the given time zone.
#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TstzMultirange {
    #[pyo3(get)]
    timezone: String,
}

#[pymethods]
impl TstzMultirange {
    #[new]
    #[pyo3(signature = (timezone = "UTC".to_string()))]
    fn new(timezone: String) -> Self {
        Self { timezone }
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
    fn ddl(&self) -> Option<String> {
        Some("TSTZMULTIRANGE".to_string())
    }
}

impl From<TstzMultirange> for pgpq::pg_schema::PostgresType {
    fn from(val: TstzMultirange) -> Self {
        pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::TimestampTz(
            val.timezone,
        ))
    }
}

impl PythonRepr for TstzMultirange {
    fn py_repr(&self, _py: Python) -> String {
        format!("TstzMultirange({:?})", self.timezone)
    }
}

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct TimeTz;
impl_simple!(TimeTz, pgpq::pg_schema::PostgresType::TimeTz);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Name;
impl_simple!(Name, pgpq::pg_schema::PostgresType::Name);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Xml;
impl_simple!(Xml, pgpq::pg_schema::PostgresType::Xml);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct JsonPath;
impl_simple!(JsonPath, pgpq::pg_schema::PostgresType::JsonPath);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Money;
impl_simple!(Money, pgpq::pg_schema::PostgresType::Money);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Uuid;
impl_simple!(Uuid, pgpq::pg_schema::PostgresType::Uuid);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct MacAddr;
impl_simple!(MacAddr, pgpq::pg_schema::PostgresType::MacAddr);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct MacAddr8;
impl_simple!(MacAddr8, pgpq::pg_schema::PostgresType::MacAddr8);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct InternalChar;
impl_simple!(InternalChar, pgpq::pg_schema::PostgresType::InternalChar);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Oid;
impl_simple!(
    Oid,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Oid)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Xid;
impl_simple!(
    Xid,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Xid)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Cid;
impl_simple!(
    Cid,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Cid)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegClass;
impl_simple!(
    RegClass,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegClass)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegCollation;
impl_simple!(
    RegCollation,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegCollation)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegConfig;
impl_simple!(
    RegConfig,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegConfig)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegDictionary;
impl_simple!(
    RegDictionary,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegDictionary)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegNamespace;
impl_simple!(
    RegNamespace,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegNamespace)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegOper;
impl_simple!(
    RegOper,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegOper)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegOperator;
impl_simple!(
    RegOperator,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegOperator)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegProc;
impl_simple!(
    RegProc,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegProc)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegProcedure;
impl_simple!(
    RegProcedure,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegProcedure)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegRole;
impl_simple!(
    RegRole,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegRole)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct RegType;
impl_simple!(
    RegType,
    pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegType)
);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Xid8;
impl_simple!(Xid8, pgpq::pg_schema::PostgresType::Xid8);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct PgLsn;
impl_simple!(PgLsn, pgpq::pg_schema::PostgresType::PgLsn);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Inet;
impl_simple!(Inet, pgpq::pg_schema::PostgresType::Inet);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Cidr;
impl_simple!(Cidr, pgpq::pg_schema::PostgresType::Cidr);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Tid;
impl_simple!(Tid, pgpq::pg_schema::PostgresType::Tid);

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone)]
pub struct List {
    name: String,
    inner: Box<Column>,
}

// Two lists are the same Postgres type when their elements are. The name is the
// Arrow child field's name, which Postgres never sees.
impl PartialEq for List {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

#[pymethods]
impl List {
    #[new]
    #[pyo3(signature = (inner, name = "item".to_string()))]
    fn new(inner: Column, name: String) -> Self {
        Self {
            name,
            inner: Box::new(inner),
        }
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
    fn ddl(&self) -> Option<String> {
        pgpq::pg_schema::PostgresType::from(self.clone()).name()
    }
}

impl From<List> for pgpq::pg_schema::PostgresType {
    fn from(val: List) -> Self {
        pgpq::pg_schema::PostgresType::List((val.name, Box::new((*val.inner).into())))
    }
}

impl PythonRepr for List {
    fn py_repr(&self, py: Python) -> String {
        let py_inner = (*self.inner).clone();
        format!("List({})", py_inner.py_repr(py))
    }
}

#[derive(FromPyObject, Debug, Clone, PartialEq)]
pub enum PostgresType {
    Bool(Bool),
    Bytea(Bytea),
    Int2(Int2),
    Int4(Int4),
    Int8(Int8),
    Char(Char),
    Varchar(Varchar),
    Text(Text),
    Json(Json),
    Jsonb(Jsonb),
    Float4(Float4),
    Float8(Float8),
    Numeric(Numeric),
    Date(Date),
    Time(Time),
    Timestamp(Timestamp),
    TimestampTz(TimestampTz),
    Interval(Interval),
    Int4Range(Int4Range),
    Int8Range(Int8Range),
    NumRange(NumRange),
    DateRange(DateRange),
    TsRange(TsRange),
    Int4Multirange(Int4Multirange),
    Int8Multirange(Int8Multirange),
    NumMultirange(NumMultirange),
    DateMultirange(DateMultirange),
    TsMultirange(TsMultirange),
    TsVector(TsVector),
    TsQuery(TsQuery),
    Point(Point),
    Line(Line),
    Lseg(Lseg),
    Box(GeometricBox),
    Path(Path),
    Polygon(Polygon),
    Circle(Circle),
    Bit(Bit),
    VarBit(VarBit),
    TstzRange(TstzRange),
    TstzMultirange(TstzMultirange),
    TimeTz(TimeTz),
    Name(Name),
    Xml(Xml),
    JsonPath(JsonPath),
    Money(Money),
    Uuid(Uuid),
    MacAddr(MacAddr),
    MacAddr8(MacAddr8),
    InternalChar(InternalChar),
    Oid(Oid),
    Xid(Xid),
    Cid(Cid),
    RegClass(RegClass),
    RegCollation(RegCollation),
    RegConfig(RegConfig),
    RegDictionary(RegDictionary),
    RegNamespace(RegNamespace),
    RegOper(RegOper),
    RegOperator(RegOperator),
    RegProc(RegProc),
    RegProcedure(RegProcedure),
    RegRole(RegRole),
    RegType(RegType),
    Xid8(Xid8),
    PgLsn(PgLsn),
    Inet(Inet),
    Cidr(Cidr),
    Tid(Tid),
    List(List),
}

impl From<PostgresType> for pgpq::pg_schema::PostgresType {
    fn from(value: PostgresType) -> Self {
        match value {
            PostgresType::Bool(inner) => inner.into(),
            PostgresType::Bytea(inner) => inner.into(),
            PostgresType::Int2(inner) => inner.into(),
            PostgresType::Int4(inner) => inner.into(),
            PostgresType::Int8(inner) => inner.into(),
            PostgresType::Char(inner) => inner.into(),
            PostgresType::Varchar(inner) => inner.into(),
            PostgresType::Text(inner) => inner.into(),
            PostgresType::Json(inner) => inner.into(),
            PostgresType::Jsonb(inner) => inner.into(),
            PostgresType::Float4(inner) => inner.into(),
            PostgresType::Float8(inner) => inner.into(),
            PostgresType::Numeric(inner) => inner.into(),
            PostgresType::Date(inner) => inner.into(),
            PostgresType::Time(inner) => inner.into(),
            PostgresType::Timestamp(inner) => inner.into(),
            PostgresType::TimestampTz(inner) => inner.into(),
            PostgresType::Interval(inner) => inner.into(),
            PostgresType::Int4Range(inner) => inner.into(),
            PostgresType::Int8Range(inner) => inner.into(),
            PostgresType::NumRange(inner) => inner.into(),
            PostgresType::DateRange(inner) => inner.into(),
            PostgresType::TsRange(inner) => inner.into(),
            PostgresType::Int4Multirange(inner) => inner.into(),
            PostgresType::Int8Multirange(inner) => inner.into(),
            PostgresType::NumMultirange(inner) => inner.into(),
            PostgresType::DateMultirange(inner) => inner.into(),
            PostgresType::TsMultirange(inner) => inner.into(),
            PostgresType::TsVector(inner) => inner.into(),
            PostgresType::TsQuery(inner) => inner.into(),
            PostgresType::Point(inner) => inner.into(),
            PostgresType::Line(inner) => inner.into(),
            PostgresType::Lseg(inner) => inner.into(),
            PostgresType::Box(inner) => inner.into(),
            PostgresType::Path(inner) => inner.into(),
            PostgresType::Polygon(inner) => inner.into(),
            PostgresType::Circle(inner) => inner.into(),
            PostgresType::Bit(inner) => inner.into(),
            PostgresType::VarBit(inner) => inner.into(),
            PostgresType::TstzRange(inner) => inner.into(),
            PostgresType::TstzMultirange(inner) => inner.into(),
            PostgresType::TimeTz(inner) => inner.into(),
            PostgresType::Name(inner) => inner.into(),
            PostgresType::Xml(inner) => inner.into(),
            PostgresType::JsonPath(inner) => inner.into(),
            PostgresType::Money(inner) => inner.into(),
            PostgresType::Uuid(inner) => inner.into(),
            PostgresType::MacAddr(inner) => inner.into(),
            PostgresType::MacAddr8(inner) => inner.into(),
            PostgresType::InternalChar(inner) => inner.into(),
            PostgresType::Oid(inner) => inner.into(),
            PostgresType::Xid(inner) => inner.into(),
            PostgresType::Cid(inner) => inner.into(),
            PostgresType::RegClass(inner) => inner.into(),
            PostgresType::RegCollation(inner) => inner.into(),
            PostgresType::RegConfig(inner) => inner.into(),
            PostgresType::RegDictionary(inner) => inner.into(),
            PostgresType::RegNamespace(inner) => inner.into(),
            PostgresType::RegOper(inner) => inner.into(),
            PostgresType::RegOperator(inner) => inner.into(),
            PostgresType::RegProc(inner) => inner.into(),
            PostgresType::RegProcedure(inner) => inner.into(),
            PostgresType::RegRole(inner) => inner.into(),
            PostgresType::RegType(inner) => inner.into(),
            PostgresType::Xid8(inner) => inner.into(),
            PostgresType::PgLsn(inner) => inner.into(),
            PostgresType::Inet(inner) => inner.into(),
            PostgresType::Cidr(inner) => inner.into(),
            PostgresType::Tid(inner) => inner.into(),
            PostgresType::List(inner) => inner.into(),
        }
    }
}

impl From<pgpq::pg_schema::PostgresType> for PostgresType {
    fn from(value: pgpq::pg_schema::PostgresType) -> Self {
        match value {
            pgpq::pg_schema::PostgresType::Bool => PostgresType::Bool(Bool),
            pgpq::pg_schema::PostgresType::Bytea => PostgresType::Bytea(Bytea),
            pgpq::pg_schema::PostgresType::Int2 => PostgresType::Int2(Int2),
            pgpq::pg_schema::PostgresType::Int4 => PostgresType::Int4(Int4),
            pgpq::pg_schema::PostgresType::Int8 => PostgresType::Int8(Int8),
            pgpq::pg_schema::PostgresType::Char => PostgresType::Char(Char),
            pgpq::pg_schema::PostgresType::Varchar => PostgresType::Varchar(Varchar),
            pgpq::pg_schema::PostgresType::Text => PostgresType::Text(Text),
            pgpq::pg_schema::PostgresType::Json => PostgresType::Json(Json),
            pgpq::pg_schema::PostgresType::Jsonb => PostgresType::Jsonb(Jsonb),
            pgpq::pg_schema::PostgresType::Float4 => PostgresType::Float4(Float4),
            pgpq::pg_schema::PostgresType::Float8 => PostgresType::Float8(Float8),
            pgpq::pg_schema::PostgresType::Numeric => PostgresType::Numeric(Numeric),
            pgpq::pg_schema::PostgresType::Date => PostgresType::Date(Date),
            pgpq::pg_schema::PostgresType::Time => PostgresType::Time(Time),
            pgpq::pg_schema::PostgresType::Timestamp => PostgresType::Timestamp(Timestamp),
            pgpq::pg_schema::PostgresType::TimestampTz(timezone) => {
                PostgresType::TimestampTz(TimestampTz { timezone })
            }
            pgpq::pg_schema::PostgresType::Interval => PostgresType::Interval(Interval),
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Int4) => {
                PostgresType::Int4Range(Int4Range)
            }
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Int8) => {
                PostgresType::Int8Range(Int8Range)
            }
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Numeric) => {
                PostgresType::NumRange(NumRange)
            }
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Date) => {
                PostgresType::DateRange(DateRange)
            }
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::Timestamp) => {
                PostgresType::TsRange(TsRange)
            }
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Int4) => {
                PostgresType::Int4Multirange(Int4Multirange)
            }
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Int8) => {
                PostgresType::Int8Multirange(Int8Multirange)
            }
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Numeric) => {
                PostgresType::NumMultirange(NumMultirange)
            }
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Date) => {
                PostgresType::DateMultirange(DateMultirange)
            }
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::Timestamp) => {
                PostgresType::TsMultirange(TsMultirange)
            }
            pgpq::pg_schema::PostgresType::TsVector => PostgresType::TsVector(TsVector),
            pgpq::pg_schema::PostgresType::TsQuery => PostgresType::TsQuery(TsQuery),
            pgpq::pg_schema::PostgresType::Point => PostgresType::Point(Point),
            pgpq::pg_schema::PostgresType::Line => PostgresType::Line(Line),
            pgpq::pg_schema::PostgresType::Lseg => PostgresType::Lseg(Lseg),
            pgpq::pg_schema::PostgresType::Box => PostgresType::Box(GeometricBox),
            pgpq::pg_schema::PostgresType::Path => PostgresType::Path(Path),
            pgpq::pg_schema::PostgresType::Polygon => PostgresType::Polygon(Polygon),
            pgpq::pg_schema::PostgresType::Circle => PostgresType::Circle(Circle),
            pgpq::pg_schema::PostgresType::Bit => PostgresType::Bit(Bit),
            pgpq::pg_schema::PostgresType::VarBit => PostgresType::VarBit(VarBit),
            pgpq::pg_schema::PostgresType::Range(pgpq::pg_schema::RangeKind::TimestampTz(
                timezone,
            )) => PostgresType::TstzRange(TstzRange { timezone }),
            pgpq::pg_schema::PostgresType::Multirange(pgpq::pg_schema::RangeKind::TimestampTz(
                timezone,
            )) => PostgresType::TstzMultirange(TstzMultirange { timezone }),
            pgpq::pg_schema::PostgresType::TimeTz => PostgresType::TimeTz(TimeTz),
            pgpq::pg_schema::PostgresType::Name => PostgresType::Name(Name),
            pgpq::pg_schema::PostgresType::Xml => PostgresType::Xml(Xml),
            pgpq::pg_schema::PostgresType::JsonPath => PostgresType::JsonPath(JsonPath),
            pgpq::pg_schema::PostgresType::Money => PostgresType::Money(Money),
            pgpq::pg_schema::PostgresType::Uuid => PostgresType::Uuid(Uuid),
            pgpq::pg_schema::PostgresType::MacAddr => PostgresType::MacAddr(MacAddr),
            pgpq::pg_schema::PostgresType::MacAddr8 => PostgresType::MacAddr8(MacAddr8),
            pgpq::pg_schema::PostgresType::InternalChar => PostgresType::InternalChar(InternalChar),
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Oid) => {
                PostgresType::Oid(Oid)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Xid) => {
                PostgresType::Xid(Xid)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::Cid) => {
                PostgresType::Cid(Cid)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegClass) => {
                PostgresType::RegClass(RegClass)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegCollation) => {
                PostgresType::RegCollation(RegCollation)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegConfig) => {
                PostgresType::RegConfig(RegConfig)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegDictionary) => {
                PostgresType::RegDictionary(RegDictionary)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegNamespace) => {
                PostgresType::RegNamespace(RegNamespace)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegOper) => {
                PostgresType::RegOper(RegOper)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegOperator) => {
                PostgresType::RegOperator(RegOperator)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegProc) => {
                PostgresType::RegProc(RegProc)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegProcedure) => {
                PostgresType::RegProcedure(RegProcedure)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegRole) => {
                PostgresType::RegRole(RegRole)
            }
            pgpq::pg_schema::PostgresType::Oid(pgpq::pg_schema::OidKind::RegType) => {
                PostgresType::RegType(RegType)
            }
            pgpq::pg_schema::PostgresType::Xid8 => PostgresType::Xid8(Xid8),
            pgpq::pg_schema::PostgresType::PgLsn => PostgresType::PgLsn(PgLsn),
            pgpq::pg_schema::PostgresType::Inet => PostgresType::Inet(Inet),
            pgpq::pg_schema::PostgresType::Cidr => PostgresType::Cidr(Cidr),
            pgpq::pg_schema::PostgresType::Tid => PostgresType::Tid(Tid),
            pgpq::pg_schema::PostgresType::List((name, inner)) => {
                PostgresType::List(List::new((*inner).into(), name))
            }
            _ => PostgresType::Text(Text),
        }
    }
}

impl PythonRepr for PostgresType {
    fn py_repr(&self, py: Python) -> String {
        match &self {
            PostgresType::Bool(inner) => inner.py_repr(py),
            PostgresType::Bytea(inner) => inner.py_repr(py),
            PostgresType::Int2(inner) => inner.py_repr(py),
            PostgresType::Int4(inner) => inner.py_repr(py),
            PostgresType::Int8(inner) => inner.py_repr(py),
            PostgresType::Char(inner) => inner.py_repr(py),
            PostgresType::Varchar(inner) => inner.py_repr(py),
            PostgresType::Text(inner) => inner.py_repr(py),
            PostgresType::Json(inner) => inner.py_repr(py),
            PostgresType::Jsonb(inner) => inner.py_repr(py),
            PostgresType::Float4(inner) => inner.py_repr(py),
            PostgresType::Float8(inner) => inner.py_repr(py),
            PostgresType::Numeric(inner) => inner.py_repr(py),
            PostgresType::Date(inner) => inner.py_repr(py),
            PostgresType::Time(inner) => inner.py_repr(py),
            PostgresType::Timestamp(inner) => inner.py_repr(py),
            PostgresType::TimestampTz(inner) => inner.py_repr(py),
            PostgresType::Interval(inner) => inner.py_repr(py),
            PostgresType::Int4Range(inner) => inner.py_repr(py),
            PostgresType::Int8Range(inner) => inner.py_repr(py),
            PostgresType::NumRange(inner) => inner.py_repr(py),
            PostgresType::DateRange(inner) => inner.py_repr(py),
            PostgresType::TsRange(inner) => inner.py_repr(py),
            PostgresType::Int4Multirange(inner) => inner.py_repr(py),
            PostgresType::Int8Multirange(inner) => inner.py_repr(py),
            PostgresType::NumMultirange(inner) => inner.py_repr(py),
            PostgresType::DateMultirange(inner) => inner.py_repr(py),
            PostgresType::TsMultirange(inner) => inner.py_repr(py),
            PostgresType::TsVector(inner) => inner.py_repr(py),
            PostgresType::TsQuery(inner) => inner.py_repr(py),
            PostgresType::Point(inner) => inner.py_repr(py),
            PostgresType::Line(inner) => inner.py_repr(py),
            PostgresType::Lseg(inner) => inner.py_repr(py),
            PostgresType::Box(inner) => inner.py_repr(py),
            PostgresType::Path(inner) => inner.py_repr(py),
            PostgresType::Polygon(inner) => inner.py_repr(py),
            PostgresType::Circle(inner) => inner.py_repr(py),
            PostgresType::Bit(inner) => inner.py_repr(py),
            PostgresType::VarBit(inner) => inner.py_repr(py),
            PostgresType::TstzRange(inner) => inner.py_repr(py),
            PostgresType::TstzMultirange(inner) => inner.py_repr(py),
            PostgresType::TimeTz(inner) => inner.py_repr(py),
            PostgresType::Name(inner) => inner.py_repr(py),
            PostgresType::Xml(inner) => inner.py_repr(py),
            PostgresType::JsonPath(inner) => inner.py_repr(py),
            PostgresType::Money(inner) => inner.py_repr(py),
            PostgresType::Uuid(inner) => inner.py_repr(py),
            PostgresType::MacAddr(inner) => inner.py_repr(py),
            PostgresType::MacAddr8(inner) => inner.py_repr(py),
            PostgresType::InternalChar(inner) => inner.py_repr(py),
            PostgresType::Oid(inner) => inner.py_repr(py),
            PostgresType::Xid(inner) => inner.py_repr(py),
            PostgresType::Cid(inner) => inner.py_repr(py),
            PostgresType::RegClass(inner) => inner.py_repr(py),
            PostgresType::RegCollation(inner) => inner.py_repr(py),
            PostgresType::RegConfig(inner) => inner.py_repr(py),
            PostgresType::RegDictionary(inner) => inner.py_repr(py),
            PostgresType::RegNamespace(inner) => inner.py_repr(py),
            PostgresType::RegOper(inner) => inner.py_repr(py),
            PostgresType::RegOperator(inner) => inner.py_repr(py),
            PostgresType::RegProc(inner) => inner.py_repr(py),
            PostgresType::RegProcedure(inner) => inner.py_repr(py),
            PostgresType::RegRole(inner) => inner.py_repr(py),
            PostgresType::RegType(inner) => inner.py_repr(py),
            PostgresType::Xid8(inner) => inner.py_repr(py),
            PostgresType::PgLsn(inner) => inner.py_repr(py),
            PostgresType::Inet(inner) => inner.py_repr(py),
            PostgresType::Cidr(inner) => inner.py_repr(py),
            PostgresType::Tid(inner) => inner.py_repr(py),
            PostgresType::List(inner) => inner.py_repr(py),
        }
    }
}

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    data_type: PostgresType,
    #[pyo3(get)]
    nullable: bool,
}

#[pymethods]
impl Column {
    #[new]
    fn new(nullable: bool, data_type: PostgresType) -> Self {
        Self {
            nullable,
            data_type,
        }
    }
    #[getter]
    fn get_data_type(&self, py: Python) -> PyResult<PyObject> {
        let obj = match &self.data_type {
            PostgresType::Bool(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Bytea(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int2(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int4(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int8(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Char(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Varchar(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Text(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Json(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Jsonb(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Float4(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Float8(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Numeric(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Date(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Time(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Timestamp(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::TimestampTz(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::Interval(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int4Range(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int8Range(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::NumRange(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::DateRange(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::TsRange(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Int4Multirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::Int8Multirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::NumMultirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::DateMultirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::TsMultirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::TsVector(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::TsQuery(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Point(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Line(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Lseg(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Box(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Path(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Polygon(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Circle(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Bit(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::VarBit(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::TstzRange(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::TstzMultirange(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::TimeTz(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Name(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Xml(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::JsonPath(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Money(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Uuid(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::MacAddr(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::MacAddr8(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::InternalChar(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::Oid(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Xid(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Cid(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegClass(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegCollation(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::RegConfig(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegDictionary(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::RegNamespace(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::RegOper(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegOperator(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::RegProc(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegProcedure(inner) => {
                inner.clone().into_pyobject(py)?.into_any().unbind()
            }
            PostgresType::RegRole(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::RegType(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Xid8(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::PgLsn(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Inet(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Cidr(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::Tid(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
            PostgresType::List(inner) => inner.clone().into_pyobject(py)?.into_any().unbind(),
        };
        Ok(obj)
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
}

impl From<pgpq::pg_schema::Column> for Column {
    fn from(value: pgpq::pg_schema::Column) -> Self {
        Self {
            data_type: value.data_type.into(),
            nullable: value.nullable,
        }
    }
}

impl From<Column> for pgpq::pg_schema::Column {
    fn from(value: Column) -> Self {
        pgpq::pg_schema::Column {
            data_type: value.data_type.into(),
            nullable: value.nullable,
        }
    }
}

impl PythonRepr for Column {
    fn py_repr(&self, py: Python) -> String {
        format!("Column({}, {})", self.data_type.py_repr(py), self.nullable)
    }
}

#[pyclass(module = "pgpq._pgpq")]
#[derive(Debug, Clone, PartialEq)]
pub struct PostgresSchema {
    #[pyo3(get)]
    columns: Vec<(String, Column)>,
}

#[pymethods]
impl PostgresSchema {
    #[new]
    fn new(columns: Vec<(String, Column)>) -> Self {
        Self { columns }
    }
    /// Builds a schema from catalog rows of (name, type schema, typname,
    /// nullable), one per column in order.
    #[staticmethod]
    #[pyo3(signature = (columns, timezone = pgpq::pg_schema::DEFAULT_TIMEZONE.to_string()))]
    fn from_catalog(
        columns: Vec<(String, String, String, bool)>,
        timezone: String,
    ) -> PyResult<Self> {
        let rows: Vec<pgpq::pg_schema::CatalogColumn> = columns
            .into_iter()
            .map(
                |(name, type_schema, typname, nullable)| pgpq::pg_schema::CatalogColumn {
                    name,
                    type_schema,
                    typname,
                    nullable,
                },
            )
            .collect();
        pgpq::pg_schema::PostgresSchema::from_catalog(&rows, &timezone)
            .map(Into::into)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
    /// The same schema with one array column given a number of dimensions.
    fn with_array_dimensions(&self, column: &str, dimensions: usize) -> PyResult<Self> {
        pgpq::pg_schema::PostgresSchema::from(self.clone())
            .with_array_dimensions(column, dimensions)
            .map(Into::into)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
    fn to_json(&self) -> String {
        pgpq::pg_schema::PostgresSchema::from(self.clone()).to_json()
    }
    #[staticmethod]
    fn from_json(json: &str) -> PyResult<Self> {
        pgpq::pg_schema::PostgresSchema::from_json(json)
            .map(Into::into)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
    fn __repr__(&self, py: Python) -> String {
        self.py_repr(py)
    }
    fn __str__(&self, py: Python) -> String {
        self.__repr__(py)
    }
    fn __richcmp__(&self, other: &Self, op: CompareOp, py: Python<'_>) -> PyResult<PyObject> {
        let res = match op {
            CompareOp::Eq => (self == other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            CompareOp::Ne => (self != other)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind(),
            _ => PyNotImplemented::get(py).to_owned().into_any().unbind(),
        };
        Ok(res)
    }
}

impl From<pgpq::pg_schema::PostgresSchema> for PostgresSchema {
    fn from(value: pgpq::pg_schema::PostgresSchema) -> Self {
        Self {
            columns: value
                .columns
                .iter()
                .map(|(field_name, col)| (field_name.clone(), col.clone().into()))
                .collect(),
        }
    }
}

impl From<PostgresSchema> for pgpq::pg_schema::PostgresSchema {
    fn from(value: PostgresSchema) -> Self {
        pgpq::pg_schema::PostgresSchema {
            columns: value
                .columns
                .iter()
                .map(|(field_name, col)| (field_name.clone(), col.clone().into()))
                .collect(),
        }
    }
}

impl PythonRepr for PostgresSchema {
    fn py_repr(&self, py: Python) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|(f_name, col)| format!("('{}', {})", f_name, col.py_repr(py)))
            .collect();
        format!("PostgresSchema([{}])", columns.join(", "))
    }
}
