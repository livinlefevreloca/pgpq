"""Intervals, infinite timestamps and dates, and multidimensional arrays, through
a real Postgres: COPY out, decode, Parquet, encode, and COPY back in."""

from __future__ import annotations

import datetime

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


# xid8 and regcollation exist from Postgres 13.
XID8_MIN_SERVER_VERSION = 130000


@pytest.mark.parametrize(
    "pg_type, values, arrow_type",
    [
        ("name", ["pg_class", "a" * 63], pa.string()),
        # Postgres's binary send drops a default declaration such as
        # <?xml version='1.0'?>, so a value with one comes back without it.
        ("xml", ["<a>b</a>", '<a x="1"><b/></a>'], pa.string()),
        ("jsonpath", ["$.a[*] ? (@ > 1)", "strict $.b"], pa.string()),
        ("money", ["$1.50", "-$92,233,720,368,547,758.08"], pa.int64()),
        ("uuid", ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"], pa.binary(16)),
        ("macaddr", ["08:00:2b:01:02:03"], pa.binary(6)),
        ("macaddr8", ["08:00:2b:01:02:03:04:05"], pa.binary(8)),
        ('"char"', ["a", "Z"], pa.uint8()),
        ("oid", ["0", "4294967295"], pa.uint32()),
        ("xid", ["12345"], pa.uint32()),
        ("cid", ["7"], pa.uint32()),
        ("regclass", ["pg_class"], pa.uint32()),
        ("regtype", ["integer"], pa.uint32()),
        ("regproc", ["now"], pa.uint32()),
        ("regprocedure", ["now()"], pa.uint32()),
        ("regoper", ["||/"], pa.uint32()),
        ("regoperator", ["+(integer,integer)"], pa.uint32()),
        ("regconfig", ["english"], pa.uint32()),
        ("regdictionary", ["simple"], pa.uint32()),
        ("regnamespace", ["pg_catalog"], pa.uint32()),
        ("regrole", ["pg_monitor"], pa.uint32()),
        ("pg_lsn", ["16/B374D848", "FFFFFFFF/FFFFFFFF"], pa.uint64()),
        (
            "timetz",
            ["08:00:00+05:30", "23:59:59.999999-12", "00:00:00+00"],
            pa.struct(
                [
                    pa.field("time", pa.time64("us"), nullable=False),
                    pa.field("utc_offset_seconds", pa.int32(), nullable=False),
                ]
            ),
        ),
        (
            "inet",
            ["192.168.1.5/24", "10.0.0.1", "::1", "2001:db8::ff/64"],
            pa.struct(
                [
                    pa.field("address", pa.string(), nullable=False),
                    pa.field("netmask_bits", pa.uint8(), nullable=False),
                ]
            ),
        ),
        (
            "cidr",
            ["10.0.0.0/8", "2001:db8::/32"],
            pa.struct(
                [
                    pa.field("address", pa.string(), nullable=False),
                    pa.field("netmask_bits", pa.uint8(), nullable=False),
                ]
            ),
        ),
        (
            "tid",
            ["(3,7)", "(4294967295,65535)"],
            pa.struct(
                [
                    pa.field("block", pa.uint32(), nullable=False),
                    pa.field("offset", pa.uint16(), nullable=False),
                ]
            ),
        ),
    ],
)
def test_builtin_type_round_trips(
    dbconn: Connection,
    tmp_path: Path,
    pg_type: str,
    values: List[str],
    arrow_type: pa.DataType,
) -> None:
    table = round_trip(dbconn, tmp_path, pg_type, [*values, None])

    field = table.schema.field("v")
    assert field.type == arrow_type
    assert field.metadata == {b"pg_type": pg_type.strip('"').encode()}
    assert column_values(table)[-1] is None


@pytest.mark.parametrize(
    "pg_type, values, arrow_type",
    [
        ("xid8", ["18446744073709551615"], pa.uint64()),
        ("regcollation", ['"C"'], pa.uint32()),
    ],
)
def test_builtin_type_from_postgres_13_round_trips(
    dbconn: Connection,
    tmp_path: Path,
    pg_type: str,
    values: List[str],
    arrow_type: pa.DataType,
) -> None:
    if dbconn.info.server_version < XID8_MIN_SERVER_VERSION:
        pytest.skip(f"{pg_type} exists from Postgres 13")

    table = round_trip(dbconn, tmp_path, pg_type, [*values, None])

    assert table.schema.field("v").type == arrow_type


@pytest.mark.parametrize(
    "pg_type, values",
    [
        ("uuid[]", ["{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,NULL}"]),
        ("inet[]", ["{192.168.1.5/24,::1}"]),
        ("timetz[]", ["{08:00:00+05:30,NULL}"]),
        ("tid[]", ['{"(3,7)","(0,1)"}']),
        ("money[]", ["{$1.50,-$2.00}"]),
        ('"char"[]', ["{a,b}"]),
        ("regclass[]", ["{pg_class,pg_type}"]),
    ],
)
def test_builtin_type_arrays_round_trip(
    dbconn: Connection, tmp_path: Path, pg_type: str, values: List[str]
) -> None:
    round_trip(dbconn, tmp_path, pg_type, [*values, "{}", None])


def test_timetz_offset_is_east_of_utc(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(dbconn, tmp_path, "timetz", ["08:00:00+05:30"])

    assert column_values(table) == [
        {"time": datetime.time(8), "utc_offset_seconds": 19_800}
    ]


def test_inet_address_is_text(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(dbconn, tmp_path, "inet", ["192.168.1.5/24", "::1"])

    assert column_values(table) == [
        {"address": "192.168.1.5", "netmask_bits": 24},
        {"address": "::1", "netmask_bits": 128},
    ]


def test_inet_with_an_invalid_address_fails() -> None:
    inet = pa.array(
        [{"address": "not an address", "netmask_bits": 24}],
        type=pa.struct(
            [
                pa.field("address", pa.string(), nullable=False),
                pa.field("netmask_bits", pa.uint8(), nullable=False),
            ]
        ),
    )
    batch = pa.record_batch({"v": inet})
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    encoder.write_header()

    with pytest.raises(pgpq.EncodeError, match="not an IP address"):
        encoder.write_batch(batch)


def test_uint64_without_metadata_names_its_choices() -> None:
    schema = pa.schema([pa.field("v", pa.uint64())])

    with pytest.raises(ValueError, match="xid8, pg_lsn"):
        pgpq.ArrowToPostgresBinaryEncoder(schema)


def test_fixed_size_binary_without_metadata_encodes_as_bytea(
    dbconn: Connection,
) -> None:
    batch = pa.record_batch({"v": pa.array([b"\x00\x01\x02"], type=pa.binary(3))})
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    data = encoder.write_header() + encoder.write_batch(batch) + encoder.finish()
    try:
        with dbconn.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE blobs (v bytea)")
            with cursor.copy("COPY blobs FROM STDIN WITH (FORMAT binary)") as copy:
                copy.write(bytes(data))
            cursor.execute("SELECT v FROM blobs")
            assert cursor.fetchall() == [(b"\x00\x01\x02",)]
    finally:
        dbconn.rollback()


# Multiranges exist from Postgres 14.
MULTIRANGE_MIN_SERVER_VERSION = 140000

POINT = pa.struct(
    [
        pa.field("x", pa.float64(), nullable=False),
        pa.field("y", pa.float64(), nullable=False),
    ]
)
POINTS = pa.list_(pa.field("item", POINT, nullable=False))


def range_of(element: pa.DataType) -> pa.DataType:
    return pa.struct(
        [
            pa.field("lower", element),
            pa.field("upper", element),
            pa.field("lower_inclusive", pa.bool_(), nullable=False),
            pa.field("upper_inclusive", pa.bool_(), nullable=False),
            pa.field("empty", pa.bool_(), nullable=False),
        ]
    )


@pytest.mark.parametrize(
    "pg_type, values, arrow_type",
    [
        ("int4range", ["[1,10)", "(,5]", "[3,)", "empty", "(,)"], range_of(pa.int32())),
        ("int8range", ["[1,9223372036854775807)"], range_of(pa.int64())),
        ("numrange", ["[1.50,2.250]", "(,0)"], range_of(pa.string())),
        (
            "daterange",
            ["[2024-01-01,2024-02-01)", "[infinity,)"],
            range_of(pa.date32()),
        ),
        (
            "tsrange",
            ["[2024-01-01 00:00,2024-02-01 12:30)"],
            range_of(pa.timestamp("us")),
        ),
        (
            "tstzrange",
            ["[2024-01-01 00:00+00,2024-02-01 12:30+05)"],
            range_of(pa.timestamp("us", tz="UTC")),
        ),
        ("point", ["(1,2)", "(-1.5,1e300)"], POINT),
        (
            "line",
            ["{1,2,3}"],
            pa.struct([pa.field(n, pa.float64(), nullable=False) for n in "abc"]),
        ),
        (
            "lseg",
            ["[(1,2),(3,4)]"],
            pa.struct(
                [
                    pa.field("start", POINT, nullable=False),
                    pa.field("end", POINT, nullable=False),
                ]
            ),
        ),
        (
            "box",
            ["(3,4),(1,2)"],
            pa.struct(
                [
                    pa.field("high", POINT, nullable=False),
                    pa.field("low", POINT, nullable=False),
                ]
            ),
        ),
        (
            "path",
            ["[(1,2),(3,4)]", "((1,2),(3,4),(5,6))"],
            pa.struct(
                [
                    pa.field("closed", pa.bool_(), nullable=False),
                    pa.field("points", POINTS, nullable=False),
                ]
            ),
        ),
        ("polygon", ["((0,0),(1,0),(0,1))"], POINTS),
        (
            "circle",
            ["<(1,2),3>"],
            pa.struct(
                [
                    pa.field("center", POINT, nullable=False),
                    pa.field("radius", pa.float64(), nullable=False),
                ]
            ),
        ),
        (
            "varbit",
            ["10110", "", "1111111100000000"],
            pa.struct(
                [
                    pa.field("bit_length", pa.uint32(), nullable=False),
                    pa.field("bytes", pa.binary(), nullable=False),
                ]
            ),
        ),
        (
            "bit(5)",
            ["10110"],
            pa.struct(
                [
                    pa.field("bit_length", pa.uint32(), nullable=False),
                    pa.field("bytes", pa.binary(), nullable=False),
                ]
            ),
        ),
        ("tsvector", ["a:1A fat:2,3C rat", "", "'with space':5"], None),
        ("tsquery", ["fat:AB* & !rat <2> cat | dog", "fat", "a <-> b"], None),
    ],
)
def test_more_builtin_types_round_trip(
    dbconn: Connection,
    tmp_path: Path,
    pg_type: str,
    values: List[str],
    arrow_type: Optional[pa.DataType],
) -> None:
    table = round_trip(dbconn, tmp_path, pg_type, [*values, None])

    field = table.schema.field("v")
    if arrow_type is not None:
        assert field.type == arrow_type
    assert field.metadata == {b"pg_type": pg_type.split("(")[0].encode()}
    assert not table.column("v")[-1].is_valid


@pytest.mark.parametrize(
    "pg_type, values",
    [
        ("int4multirange", ["{[1,3),[5,7)}", "{}"]),
        ("nummultirange", ["{[1.5,2.5],(,0)}"]),
        ("tstzmultirange", ["{[2024-01-01 00:00+00,2024-02-01 00:00+00)}"]),
    ],
)
def test_multiranges_round_trip(
    dbconn: Connection, tmp_path: Path, pg_type: str, values: List[str]
) -> None:
    if dbconn.info.server_version < MULTIRANGE_MIN_SERVER_VERSION:
        pytest.skip("multiranges exist from Postgres 14")

    table = round_trip(dbconn, tmp_path, pg_type, [*values, None])

    assert table.schema.field("v").metadata == {b"pg_type": pg_type.encode()}


@pytest.mark.parametrize(
    "pg_type, values",
    [
        ("int4range[]", ['{"[1,3)","(,5]",empty}']),
        ("point[]", ['{"(1,2)","(3,4)"}']),
        ("tsvector[]", ["{\"'a':1\",\"'b'\"}"]),
        ("varbit[]", ["{101,1}"]),
    ],
)
def test_more_builtin_type_arrays_round_trip(
    dbconn: Connection, tmp_path: Path, pg_type: str, values: List[str]
) -> None:
    round_trip(dbconn, tmp_path, pg_type, [*values, "{}", None])


def test_range_bounds_and_flags(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(dbconn, tmp_path, "int4range", ["[1,10)", "(,5]", "empty"])

    assert column_values(table) == [
        {
            "lower": 1,
            "upper": 10,
            "lower_inclusive": True,
            "upper_inclusive": False,
            "empty": False,
        },
        # Postgres stores an inclusive upper bound of an integer range as the
        # next value, exclusive.
        {
            "lower": None,
            "upper": 6,
            "lower_inclusive": False,
            "upper_inclusive": False,
            "empty": False,
        },
        {
            "lower": None,
            "upper": None,
            "lower_inclusive": False,
            "upper_inclusive": False,
            "empty": True,
        },
    ]


def test_tsvector_lexemes_and_positions(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(dbconn, tmp_path, "tsvector", ["a:1A fat:2,3C rat"])

    assert column_values(table) == [
        [
            {"lexeme": "a", "positions": [{"position": 1, "weight": "A"}]},
            {
                "lexeme": "fat",
                "positions": [
                    {"position": 2, "weight": "D"},
                    {"position": 3, "weight": "C"},
                ],
            },
            {"lexeme": "rat", "positions": []},
        ]
    ]


def test_tsquery_nodes(dbconn: Connection, tmp_path: Path) -> None:
    table = round_trip(dbconn, tmp_path, "tsquery", ["fat:AB* <2> !rat"])

    operator = {"lexeme": None, "weights": None, "prefix": None}
    operand = {"operator": None, "distance": None}
    assert column_values(table) == [
        [
            {**operator, "operator": "<->", "distance": 2},
            {**operator, "operator": "!", "distance": None},
            {**operand, "lexeme": "rat", "weights": "", "prefix": False},
            {**operand, "lexeme": "fat", "weights": "AB", "prefix": True},
        ]
    ]


def test_bit_string_bytes_must_fit_the_length() -> None:
    bits = pa.array(
        [{"bit_length": 9, "bytes": b"\xff"}],
        type=pa.struct(
            [
                pa.field("bit_length", pa.uint32(), nullable=False),
                pa.field("bytes", pa.binary(), nullable=False),
            ]
        ),
    )
    batch = pa.record_batch({"v": bits})
    encoder = pgpq.ArrowToPostgresBinaryEncoder(batch.schema)
    encoder.write_header()

    with pytest.raises(pgpq.EncodeError, match="9 bits take 2 bytes"):
        encoder.write_batch(batch)


def test_points_list_without_metadata_is_a_point_array() -> None:
    schema = pa.schema([pa.field("v", POINTS)])

    encoder = pgpq.ArrowToPostgresBinaryEncoder(schema)

    assert encoder.schema().columns[0][1].data_type == PgList(
        Column(False, pgpq.schema.Point())
    )
