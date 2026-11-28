"""Intervals, infinite timestamps and dates, and multidimensional arrays, through
a real Postgres: COPY out, decode, Parquet, encode, and COPY back in."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pgpq
from pgpq.schema import Column, Int4, List as PgList, PostgresSchema
from test_pgpq.conftest import Connection

# Interval 'infinity' exists from Postgres 17.
INTERVAL_INFINITY_MIN_SERVER_VERSION = 170000

I64_MAX = 2**63 - 1
I64_MIN = -(2**63)
I32_MAX = 2**31 - 1
I32_MIN = -(2**31)


def round_trip(
    dbconn: Connection,
    tmp_path: Path,
    pg_type: str,
    values: Sequence[Optional[str]],
    array_dimensions: Optional[Dict[str, int]] = None,
) -> pa.Table:
    """Loads values into a table, copies it out and decodes it, writes the
    batches to Parquet, reads them back, encodes them and copies them into a
    second table. Asserts both tables hold the same text, which tells apart
    values Postgres's equality does not, such as '1 mon' and '30 days'.
    Returns the decoded table."""
    try:
        with dbconn.cursor() as cursor:
            cursor.execute(f"CREATE TEMP TABLE source (id int4, v {pg_type})")
            for i, value in enumerate(values):
                cursor.execute(
                    f"INSERT INTO source VALUES (%s, %s::{pg_type})", (i, value)
                )
            schema = pgpq.schemas_for_tables(
                cursor, ["source"], array_dimensions={"source": array_dimensions or {}}
            )["source"]
            with cursor.copy(
                "COPY (SELECT * FROM source ORDER BY id) TO STDOUT WITH (FORMAT binary)"
            ) as copy:
                data = b"".join(bytes(chunk) for chunk in copy)

            path = tmp_path / "decoded.parquet"
            pq.write_table(pa.Table.from_batches(pgpq.decode_bytes(data, schema)), path)
            table = pq.read_table(path)

            encoder = pgpq.ArrowToPostgresBinaryEncoder(table.schema)
            buffer = bytearray(encoder.write_header())
            for batch in table.to_batches():
                buffer.extend(encoder.write_batch(batch))
            buffer.extend(encoder.finish())

            cursor.execute(f"CREATE TEMP TABLE target (id int4, v {pg_type})")
            with cursor.copy("COPY target FROM STDIN WITH (FORMAT binary)") as copy:
                copy.write(bytes(buffer))

            text = "SELECT id, v::text FROM {} ORDER BY id"
            cursor.execute(text.format("source"))
            expected = cursor.fetchall()
            cursor.execute(text.format("target"))
            assert cursor.fetchall() == expected
    finally:
        dbconn.rollback()
    return table


def column_values(table: pa.Table, cast_to: Optional[pa.DataType] = None) -> List[Any]:
    column = table.column("v")
    if cast_to is not None:
        column = column.cast(cast_to)
    return column.to_pylist()


def test_interval_keeps_months_days_and_microseconds(
    dbconn: Connection, tmp_path: Path
) -> None:
    values: List[Optional[str]] = [
        "1 mon",
        "30 days",
        "1 mon 2 days 03:00:00.000004",
        "-1 year -2 days -00:00:00.000001",
        None,
    ]
    expected = [
        {"months": 1, "days": 0, "microseconds": 0},
        {"months": 0, "days": 30, "microseconds": 0},
        {"months": 1, "days": 2, "microseconds": 10_800_000_004},
        {"months": -12, "days": -2, "microseconds": -1},
        None,
    ]
    if dbconn.info.server_version >= INTERVAL_INFINITY_MIN_SERVER_VERSION:
        values += ["infinity", "-infinity"]
        expected += [
            {"months": I32_MAX, "days": I32_MAX, "microseconds": I64_MAX},
            {"months": I32_MIN, "days": I32_MIN, "microseconds": I64_MIN},
        ]

    table = round_trip(dbconn, tmp_path, "interval", values)

    assert table.schema.field("v").metadata == {b"pg_type": b"interval"}
    assert column_values(table) == expected


@pytest.mark.parametrize(
    "pg_type, cast_to, finite, sentinels",
    [
        ("timestamp", pa.int64(), "2024-01-01 12:00", (I64_MAX, I64_MIN)),
        ("timestamptz", pa.int64(), "2024-01-01 12:00+00", (I64_MAX, I64_MIN)),
        ("date", pa.int32(), "2024-01-01", (I32_MAX, I32_MIN)),
    ],
)
def test_infinity_round_trips(
    dbconn: Connection,
    tmp_path: Path,
    pg_type: str,
    cast_to: pa.DataType,
    finite: str,
    sentinels: Sequence[int],
) -> None:
    table = round_trip(
        dbconn, tmp_path, pg_type, ["infinity", "-infinity", finite, None]
    )

    infinity, neg_infinity, finite_value, null = column_values(table, cast_to)
    assert (infinity, neg_infinity) == tuple(sentinels)
    assert finite_value not in sentinels
    assert null is None


def test_two_dimensional_array_nests_lists(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(
        dbconn,
        tmp_path,
        "int4[]",
        ["{{1,2,3},{4,5,6}}", "{{NULL,8}}", "{}", None],
        array_dimensions={"v": 2},
    )

    assert table.schema.field("v").type == pa.list_(
        pa.field(
            "item",
            pa.list_(pa.field("item", pa.int32(), metadata={"pg_type": "int4"})),
            metadata={"pg_type": "_int4"},
        )
    )
    assert column_values(table) == [[[1, 2, 3], [4, 5, 6]], [[None, 8]], [], None]


def test_three_dimensional_text_array(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(
        dbconn,
        tmp_path,
        "text[]",
        ['{{{"a","b"},{"c","d"}},{{"e","f"},{"g",NULL}}}'],
        array_dimensions={"v": 3},
    )

    assert column_values(table) == [
        [[["a", "b"], ["c", "d"]], [["e", "f"], ["g", None]]]
    ]


def copy_value(dbconn: Connection, sql: str) -> bytes:
    try:
        with dbconn.cursor() as cursor:
            with cursor.copy(
                f"COPY (SELECT {sql} AS v) TO STDOUT WITH (FORMAT binary)"
            ) as copy:
                return b"".join(bytes(chunk) for chunk in copy)
    finally:
        dbconn.rollback()


def test_array_with_more_dimensions_than_declared_fails(dbconn: Connection) -> None:
    data = copy_value(dbconn, "'{{1,2},{3,4}}'::int4[]")
    schema = PostgresSchema([("v", Column(True, PgList(Column(True, Int4()))))])

    with pytest.raises(
        pgpq.DecodeError, match="2 dimensions but the schema declares 1"
    ):
        pgpq.decode_bytes(data, schema)


def test_array_starting_at_another_index_fails(dbconn: Connection) -> None:
    data = copy_value(dbconn, "'[0:2]={1,2,3}'::int4[]")
    schema = PostgresSchema([("v", Column(True, PgList(Column(True, Int4()))))])

    with pytest.raises(pgpq.DecodeError, match="starts at index 0"):
        pgpq.decode_bytes(data, schema)


@pytest.mark.parametrize(
    "rows, message",
    [
        ([[[1, 2], [3]]], "different lengths"),
        ([[[1, 2], None]], "null list inside an array"),
    ],
)
def test_encoder_rejects_arrays_postgres_cannot_hold(
    rows: List[Any], message: str
) -> None:
    batch = pa.record_batch({"v": pa.array(rows, type=pa.list_(pa.list_(pa.int32())))})
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    encoder.write_header()

    with pytest.raises(pgpq.EncodeError, match=message):
        encoder.write_batch(batch)


def test_month_day_nano_interval_encodes(dbconn: Connection) -> None:
    values = [pa.MonthDayNano([1, 2, 3_000]), None]
    expected = ["1 mon 2 days 00:00:00.000003", None]
    if dbconn.info.server_version >= INTERVAL_INFINITY_MIN_SERVER_VERSION:
        values.append(pa.MonthDayNano([I32_MAX, I32_MAX, I64_MAX]))
        expected.append("infinity")
    batch = pa.record_batch({"v": pa.array(values, type=pa.month_day_nano_interval())})

    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    data = encoder.write_header() + encoder.write_batch(batch) + encoder.finish()
    try:
        with dbconn.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE intervals (v interval)")
            with cursor.copy("COPY intervals FROM STDIN WITH (FORMAT binary)") as copy:
                copy.write(bytes(data))
            cursor.execute("SELECT v::text FROM intervals")
            assert [v for (v,) in cursor.fetchall()] == expected
    finally:
        dbconn.rollback()


def test_month_day_nano_interval_with_a_fraction_of_a_microsecond_fails() -> None:
    batch = pa.record_batch(
        {"v": pa.array([pa.MonthDayNano([0, 0, 1])], type=pa.month_day_nano_interval())}
    )
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    encoder.write_header()

    with pytest.raises(pgpq.EncodeError, match="not a whole number of microseconds"):
        encoder.write_batch(batch)


def test_array_dimensions_survive_json() -> None:
    schema = PostgresSchema(
        [("v", Column(True, PgList(Column(True, Int4()))))]
    ).with_array_dimensions("v", 2)

    json = schema.to_json()

    assert '"dimensions":2' in json
    assert PostgresSchema.from_json(json) == schema


@pytest.mark.parametrize(
    "column, dimensions, message",
    [
        ("id", 2, "not an array"),
        ("v", 7, "1 to 6 dimensions"),
        ("v", 0, "1 to 6 dimensions"),
        ("missing", 2, "no such column"),
    ],
)
def test_invalid_array_dimensions_raise(
    column: str, dimensions: int, message: str
) -> None:
    schema = PostgresSchema(
        [
            ("id", Column(False, Int4())),
            ("v", Column(True, PgList(Column(True, Int4())))),
        ]
    )

    with pytest.raises(ValueError, match=message):
        schema.with_array_dimensions(column, dimensions)


def test_nested_empty_lists_load_as_an_empty_array(dbconn: Connection) -> None:
    batch = pa.record_batch(
        {"v": pa.array([[[], []], []], type=pa.list_(pa.list_(pa.int32())))}
    )
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    data = encoder.write_header() + encoder.write_batch(batch) + encoder.finish()
    try:
        with dbconn.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE arrays (v int4[])")
            with cursor.copy("COPY arrays FROM STDIN WITH (FORMAT binary)") as copy:
                copy.write(bytes(data))
            cursor.execute("SELECT v::text FROM arrays")
            assert [v for (v,) in cursor.fetchall()] == ["{}", "{}"]
    finally:
        dbconn.rollback()
