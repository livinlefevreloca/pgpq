use crate::utils::PythonRepr;
use pyo3::class::basic::CompareOp;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyNotImplemented;

macro_rules! impl_simple {
    ($struct:ident, $pg_type:path) => {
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
                format!("{}()", stringify!($struct))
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
