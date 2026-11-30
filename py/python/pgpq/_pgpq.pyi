import os
from typing import Iterator, Mapping, Union

import pyarrow

class Bool:
    def ddl(self) -> str | None: ...

class Bytea:
    def ddl(self) -> str | None: ...

class Int8:
    def ddl(self) -> str | None: ...

class Int2:
    def ddl(self) -> str | None: ...

class Int4:
    def ddl(self) -> str | None: ...

class Char:
    def ddl(self) -> str | None: ...

class Varchar:
    def ddl(self) -> str | None: ...

class Text:
    def ddl(self) -> str | None: ...

class Json:
    def ddl(self) -> str | None: ...

class Jsonb:
    def ddl(self) -> str | None: ...

class Numeric:
    def ddl(self) -> str | None: ...

class Float4:
    def ddl(self) -> str | None: ...

class Float8:
    def ddl(self) -> str | None: ...

class Date:
    def ddl(self) -> str | None: ...

class Time:
    def ddl(self) -> str | None: ...

class Timestamp:
    def ddl(self) -> str | None: ...

class TimestampTz:
    def __init__(self, timezone: str = "UTC") -> None: ...
    @property
    def timezone(self) -> str: ...
    def ddl(self) -> str | None: ...

class Interval:
    def ddl(self) -> str | None: ...

class Int4Range:
    def ddl(self) -> str | None: ...

class Int8Range:
    def ddl(self) -> str | None: ...

class NumRange:
    def ddl(self) -> str | None: ...

class DateRange:
    def ddl(self) -> str | None: ...

class TsRange:
    def ddl(self) -> str | None: ...

class Int4Multirange:
    def ddl(self) -> str | None: ...

class Int8Multirange:
    def ddl(self) -> str | None: ...

class NumMultirange:
    def ddl(self) -> str | None: ...

class DateMultirange:
    def ddl(self) -> str | None: ...

class TsMultirange:
    def ddl(self) -> str | None: ...

class TsVector:
    def ddl(self) -> str | None: ...

class TsQuery:
    def ddl(self) -> str | None: ...

class Point:
    def ddl(self) -> str | None: ...

class Line:
    def ddl(self) -> str | None: ...

class Lseg:
    def ddl(self) -> str | None: ...

class Box:
    def ddl(self) -> str | None: ...

class Path:
    def ddl(self) -> str | None: ...

class Polygon:
    def ddl(self) -> str | None: ...

class Circle:
    def ddl(self) -> str | None: ...

class Bit:
    def ddl(self) -> str | None: ...

class VarBit:
    def ddl(self) -> str | None: ...

class TstzRange:
    def __init__(self, timezone: str = "UTC") -> None: ...
    @property
    def timezone(self) -> str: ...
    def ddl(self) -> str | None: ...

class TstzMultirange:
    def __init__(self, timezone: str = "UTC") -> None: ...
    @property
    def timezone(self) -> str: ...
    def ddl(self) -> str | None: ...

class TimeTz:
    def ddl(self) -> str | None: ...

class Name:
    def ddl(self) -> str | None: ...

class Xml:
    def ddl(self) -> str | None: ...

class JsonPath:
    def ddl(self) -> str | None: ...

class Money:
    def ddl(self) -> str | None: ...

class Uuid:
    def ddl(self) -> str | None: ...

class MacAddr:
    def ddl(self) -> str | None: ...

class MacAddr8:
    def ddl(self) -> str | None: ...

class InternalChar:
    def ddl(self) -> str | None: ...

class Oid:
    def ddl(self) -> str | None: ...

class Xid:
    def ddl(self) -> str | None: ...

class Cid:
    def ddl(self) -> str | None: ...

class RegClass:
    def ddl(self) -> str | None: ...

class RegCollation:
    def ddl(self) -> str | None: ...

class RegConfig:
    def ddl(self) -> str | None: ...

class RegDictionary:
    def ddl(self) -> str | None: ...

class RegNamespace:
    def ddl(self) -> str | None: ...

class RegOper:
    def ddl(self) -> str | None: ...

class RegOperator:
    def ddl(self) -> str | None: ...

class RegProc:
    def ddl(self) -> str | None: ...

class RegProcedure:
    def ddl(self) -> str | None: ...

class RegRole:
    def ddl(self) -> str | None: ...

class RegType:
    def ddl(self) -> str | None: ...

class Xid8:
    def ddl(self) -> str | None: ...

class PgLsn:
    def ddl(self) -> str | None: ...

class Inet:
    def ddl(self) -> str | None: ...

class Cidr:
    def ddl(self) -> str | None: ...

class Tid:
    def ddl(self) -> str | None: ...

class List:
    def __init__(self, __type: Column) -> None: ...
    def ddl(self) -> str | None: ...

class Column:
    def __init__(self, __nullable: bool, __type: PostgresType) -> None: ...
    @property
    def data_type(self) -> PostgresType: ...
    @property
    def nullable(self) -> bool: ...

class PostgresSchema:
    def __init__(self, columns: list[tuple[str, Column]]) -> None: ...
    @staticmethod
    def from_catalog(
        columns: list[tuple[str, str, str, bool]], timezone: str = "UTC"
    ) -> PostgresSchema: ...
    def with_array_dimensions(self, column: str, dimensions: int) -> PostgresSchema: ...
    def to_json(self) -> str: ...
    @staticmethod
    def from_json(json: str) -> PostgresSchema: ...
    @property
    def columns(self) -> list[tuple[str, Column]]: ...

PostgresType = Union[
    Bool,
    Bytea,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Char,
    Varchar,
    Text,
    Json,
    Jsonb,
    Numeric,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Int4Range,
    Int8Range,
    NumRange,
    DateRange,
    TsRange,
    Int4Multirange,
    Int8Multirange,
    NumMultirange,
    DateMultirange,
    TsMultirange,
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
    TstzRange,
    TstzMultirange,
    TimeTz,
    Name,
    Xml,
    JsonPath,
    Money,
    Uuid,
    MacAddr,
    MacAddr8,
    InternalChar,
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
    Xid8,
    PgLsn,
    Inet,
    Cidr,
    Tid,
    List,
]

DEFAULT_BATCH_SIZE: int

class DecodeError(ValueError): ...
class EncodeError(ValueError): ...

class PostgresBinaryToArrowReader:
    def __init__(self, schema: PostgresSchema, batch_size: int = ...) -> None: ...
    def write(
        self, data: bytes | bytearray | memoryview
    ) -> list[pyarrow.RecordBatch]: ...
    def finish(self) -> None: ...
    @property
    def arrow_schema(self) -> pyarrow.Schema: ...

class PostgresBinaryFileDecoder:
    def __init__(
        self,
        path: str | os.PathLike[str],
        schema: PostgresSchema,
        batch_size: int = ...,
    ) -> None: ...
    def __iter__(self) -> Iterator[pyarrow.RecordBatch]: ...
    def __next__(self) -> pyarrow.RecordBatch: ...
    @property
    def arrow_schema(self) -> pyarrow.Schema: ...

class ArrowToPostgresBinaryEncoder:
    def __init__(self, __schema: pyarrow.Schema) -> None: ...
    @staticmethod
    def new_with_encoders(
        __schema: pyarrow.Schema, __encoders: Mapping[str, EncoderBuilder]
    ) -> ArrowToPostgresBinaryEncoder: ...
    def write_header(self) -> bytes: ...
    def write_batch(self, __batch: pyarrow.RecordBatch) -> bytes: ...
    def finish(self) -> bytes: ...
    def schema(self) -> PostgresSchema: ...
    @staticmethod
    def infer_encoder(__field: pyarrow.Field) -> EncoderBuilder: ...

class BooleanEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class UInt8EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class UInt16EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class UInt32EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Int8EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Char | Int2
    ) -> Int8EncoderBuilder: ...

class Int16EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Int32EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Int64EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Int8 | Money
    ) -> Int64EncoderBuilder: ...

class Float16EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Float32EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Float64EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TimestampMicrosecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TimestampMillisecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TimestampSecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Date32EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Time32MillisecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Time32SecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class Time64MicrosecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class DurationMicrosecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class DurationMillisecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class DurationSecondEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class IntervalEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TimeTzEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class InternalCharEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TidEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TsVectorEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class TsQueryEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class GeometricEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls,
        field: pyarrow.Field,
        output: Point | Line | Lseg | Box | Path | Polygon | Circle,
    ) -> GeometricEncoderBuilder: ...

class BitStringEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Bit | VarBit
    ) -> BitStringEncoderBuilder: ...

class RangeEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls,
        field: pyarrow.Field,
        output: Int4Range | Int8Range | NumRange | DateRange | TsRange | TstzRange,
    ) -> RangeEncoderBuilder: ...

class MultirangeEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls,
        field: pyarrow.Field,
        output: (
            Int4Multirange
            | Int8Multirange
            | NumMultirange
            | DateMultirange
            | TsMultirange
            | TstzMultirange
        ),
    ) -> MultirangeEncoderBuilder: ...

class FixedSizeBinaryEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Bytea | Uuid | MacAddr | MacAddr8
    ) -> FixedSizeBinaryEncoderBuilder: ...

class OidEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls,
        field: pyarrow.Field,
        output: (
            Oid
            | Xid
            | Cid
            | RegClass
            | RegCollation
            | RegConfig
            | RegDictionary
            | RegNamespace
            | RegOper
            | RegOperator
            | RegProc
            | RegProcedure
            | RegRole
            | RegType
        ),
    ) -> OidEncoderBuilder: ...

class UInt64EncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Xid8 | PgLsn
    ) -> UInt64EncoderBuilder: ...

class InetEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Inet | Cidr
    ) -> InetEncoderBuilder: ...

class IntervalMonthDayNanoEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class StringEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Text | Jsonb
    ) -> Int8EncoderBuilder: ...

class LargeStringEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_output(
        cls, field: pyarrow.Field, output: Text | Jsonb
    ) -> Int8EncoderBuilder: ...

class BinaryEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class LargeBinaryEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...

class ListEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_inner(
        cls, field: pyarrow.Field, inner_encoder_builder: EncoderBuilder
    ) -> ListEncoderBuilder: ...

class LargeListEncoderBuilder:
    def __init__(self, field: pyarrow.Field) -> None: ...
    @classmethod
    def new_with_inner(
        cls, field: pyarrow.Field, inner_encoder_builder: EncoderBuilder
    ) -> LargeListEncoderBuilder: ...

EncoderBuilder = (
    BooleanEncoderBuilder
    | UInt8EncoderBuilder
    | UInt16EncoderBuilder
    | UInt32EncoderBuilder
    | Int8EncoderBuilder
    | Int16EncoderBuilder
    | Int32EncoderBuilder
    | Int64EncoderBuilder
    | Float16EncoderBuilder
    | Float32EncoderBuilder
    | Float64EncoderBuilder
    | TimestampMicrosecondEncoderBuilder
    | TimestampMillisecondEncoderBuilder
    | TimestampSecondEncoderBuilder
    | Date32EncoderBuilder
    | Time32MillisecondEncoderBuilder
    | Time32SecondEncoderBuilder
    | Time64MicrosecondEncoderBuilder
    | DurationMicrosecondEncoderBuilder
    | DurationMillisecondEncoderBuilder
    | DurationSecondEncoderBuilder
    | IntervalEncoderBuilder
    | TimeTzEncoderBuilder
    | InternalCharEncoderBuilder
    | TidEncoderBuilder
    | TsVectorEncoderBuilder
    | TsQueryEncoderBuilder
    | GeometricEncoderBuilder
    | BitStringEncoderBuilder
    | RangeEncoderBuilder
    | MultirangeEncoderBuilder
    | FixedSizeBinaryEncoderBuilder
    | OidEncoderBuilder
    | UInt64EncoderBuilder
    | InetEncoderBuilder
    | IntervalMonthDayNanoEncoderBuilder
    | StringEncoderBuilder
    | LargeStringEncoderBuilder
    | BinaryEncoderBuilder
    | LargeBinaryEncoderBuilder
    | ListEncoderBuilder
    | LargeListEncoderBuilder
)
