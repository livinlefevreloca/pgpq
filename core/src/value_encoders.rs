//! Encoders for the Postgres types that decode to Arrow structs and lists.
//!
//! Each type has a value type that writes its own binary format (PgEncode),
//! and a column reader that reads one row of the Arrow column as that value
//! (ValueColumn). ColumnEncoder writes any such column. Ranges and
//! multiranges write their bounds with the element type's own encoder, so
//! they have encoders of their own.

use std::marker::PhantomData;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, GenericListArray, StringArray, StructArray,
    UInt16Array, UInt32Array,
};
use bytes::{BufMut, BytesMut};

use crate::bit_string::{PgBitString, BIT_LENGTH_FIELD, BYTES_FIELD};
use crate::encoders::{downcast_checked, BuildEncoder, Encode, Encoder, EncoderBuilder};
use crate::error::ErrorKind;
use crate::geometric::{
    PgCircle, PgLine, PgPath, PgPoint, PgPointPair, PgPolygon, A_FIELD, B_FIELD, CENTER_FIELD,
    CIRCLE_SIZE, CLOSED_FIELD, C_FIELD, END_FIELD, HIGH_FIELD, LINE_SIZE, LOW_FIELD, LSEG_SIZE,
    POINTS_FIELD, POINT_SIZE, RADIUS_FIELD, START_FIELD, X_FIELD, Y_FIELD,
};
use crate::range::{
    RangeFlags, EMPTY_FIELD, LOWER_FIELD, LOWER_INCLUSIVE_FIELD, UPPER_FIELD, UPPER_INCLUSIVE_FIELD,
};
use crate::text_search::{
    Lexeme, LexemePosition, PgTsQuery, PgTsVector, TsOperator, TsQueryNode, Weight, DISTANCE_FIELD,
    LEXEME_FIELD, OPERATOR_FIELD, POSITIONS_FIELD, POSITION_FIELD, PREFIX_FIELD, WEIGHTS_FIELD,
    WEIGHT_FIELD,
};

/// A Postgres value that writes itself in its binary format.
pub trait PgEncode {
    fn encoded_size(&self) -> usize;
    fn encode(&self, buf: &mut BytesMut);
}

/// A struct or list column whose rows read as one Postgres value each.
pub trait ValueColumn<'a>: std::fmt::Debug + Sized {
    type Value: PgEncode;

    /// The reader of a column's array.
    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind>;

    /// The column's array, whose nulls are the column's nulls.
    fn array(&self) -> &'a dyn Array;

    /// The value in a row that is not null.
    fn value(&self, row: usize) -> Result<Self::Value, ErrorKind>;
}

/// Encodes a column through its reader, one value per row.
#[derive(Debug)]
pub struct ColumnEncoder<'a, C: ValueColumn<'a>> {
    column: C,
    field: String,
    _array: PhantomData<&'a ()>,
}

impl<'a, C: ValueColumn<'a>> ColumnEncoder<'a, C> {
    pub(crate) fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        Ok(Self {
            column: C::new(arr, field)?,
            field: field.to_string(),
            _array: PhantomData,
        })
    }
}

impl<'a, C: ValueColumn<'a>> Encode for ColumnEncoder<'a, C> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.column.array().is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        let value = self.column.value(row)?;
        let size = value.encoded_size();
        let size =
            i32::try_from(size).map_err(|_| ErrorKind::field_too_large(&self.field, size))?;
        buf.put_i32(size);
        value.encode(buf);
        Ok(())
    }

    fn size_hint(&self) -> Result<usize, ErrorKind> {
        let array = self.column.array();
        (0..array.len())
            .filter(|row| !array.is_null(*row))
            .map(|row| Ok(self.column.value(row)?.encoded_size()))
            .sum()
    }
}

/// An encode error for a column.
fn invalid(field: &str, reason: impl std::fmt::Display) -> ErrorKind {
    ErrorKind::Encode {
        reason: format!("column {field}: {reason}"),
    }
}

/// One child of a struct column, by name, downcast to its Arrow array type.
fn child<'a, T: 'static>(
    arr: &'a StructArray,
    name: &str,
    field: &str,
) -> Result<&'a T, ErrorKind> {
    let column = arr
        .column_by_name(name)
        .ok_or_else(|| invalid(field, format!("the struct has no field {name}")))?;
    downcast_checked(column.as_ref(), field)
}

/// The rows of a list column's values that one row covers.
fn list_range(list: &GenericListArray<i32>, row: usize) -> std::ops::Range<usize> {
    let offsets = list.value_offsets();
    offsets[row] as usize..offsets[row + 1] as usize
}

impl PgEncode for PgPoint {
    fn encoded_size(&self) -> usize {
        POINT_SIZE
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgPoint::encode(self, buf)
    }
}

impl PgEncode for PgLine {
    fn encoded_size(&self) -> usize {
        LINE_SIZE
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgLine::encode(self, buf)
    }
}

impl PgEncode for PgPointPair {
    fn encoded_size(&self) -> usize {
        LSEG_SIZE
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgPointPair::encode(self, buf)
    }
}

impl PgEncode for PgCircle {
    fn encoded_size(&self) -> usize {
        CIRCLE_SIZE
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgCircle::encode(self, buf)
    }
}

impl PgEncode for PgPath {
    fn encoded_size(&self) -> usize {
        PgPath::encoded_size(self)
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgPath::encode(self, buf)
    }
}

impl PgEncode for PgPolygon {
    fn encoded_size(&self) -> usize {
        PgPolygon::encoded_size(self)
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgPolygon::encode(self, buf)
    }
}

impl PgEncode for PgBitString {
    fn encoded_size(&self) -> usize {
        PgBitString::encoded_size(self)
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgBitString::encode(self, buf)
    }
}

impl PgEncode for PgTsVector {
    fn encoded_size(&self) -> usize {
        PgTsVector::encoded_size(self)
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgTsVector::encode(self, buf)
    }
}

impl PgEncode for PgTsQuery {
    fn encoded_size(&self) -> usize {
        PgTsQuery::encoded_size(self)
    }
    fn encode(&self, buf: &mut BytesMut) {
        PgTsQuery::encode(self, buf)
    }
}

/// The x and y of a struct of points, which may be nested in another column.
#[derive(Debug)]
pub struct Points<'a> {
    x: &'a Float64Array,
    y: &'a Float64Array,
}

impl<'a> Points<'a> {
    fn of(arr: &'a StructArray, field: &str) -> Result<Self, ErrorKind> {
        Ok(Self {
            x: child(arr, X_FIELD, field)?,
            y: child(arr, Y_FIELD, field)?,
        })
    }

    /// A point struct nested in a struct column, by name.
    fn nested(arr: &'a StructArray, name: &str, field: &str) -> Result<Self, ErrorKind> {
        Self::of(child(arr, name, field)?, field)
    }

    fn point(&self, row: usize) -> PgPoint {
        PgPoint {
            x: self.x.value(row),
            y: self.y.value(row),
        }
    }
}

#[derive(Debug)]
pub struct PointColumn<'a> {
    arr: &'a StructArray,
    points: Points<'a>,
}

impl<'a> ValueColumn<'a> for PointColumn<'a> {
    type Value = PgPoint;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            points: Points::of(arr, field)?,
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.arr
    }
    fn value(&self, row: usize) -> Result<PgPoint, ErrorKind> {
        Ok(self.points.point(row))
    }
}

#[derive(Debug)]
pub struct LineColumn<'a> {
    arr: &'a StructArray,
    a: &'a Float64Array,
    b: &'a Float64Array,
    c: &'a Float64Array,
}

impl<'a> ValueColumn<'a> for LineColumn<'a> {
    type Value = PgLine;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            a: child(arr, A_FIELD, field)?,
            b: child(arr, B_FIELD, field)?,
            c: child(arr, C_FIELD, field)?,
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.arr
    }
    fn value(&self, row: usize) -> Result<PgLine, ErrorKind> {
        Ok(PgLine {
            a: self.a.value(row),
            b: self.b.value(row),
            c: self.c.value(row),
        })
    }
}

/// A struct column of two points, by the names of its fields.
#[derive(Debug)]
pub struct PointPairs<'a> {
    arr: &'a StructArray,
    first: Points<'a>,
    second: Points<'a>,
}

impl<'a> PointPairs<'a> {
    fn of(arr: &'a dyn Array, first: &str, second: &str, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            first: Points::nested(arr, first, field)?,
            second: Points::nested(arr, second, field)?,
        })
    }

    fn pair(&self, row: usize) -> PgPointPair {
        PgPointPair {
            first: self.first.point(row),
            second: self.second.point(row),
        }
    }
}

/// An lseg column: a struct of its start and end points.
#[derive(Debug)]
pub struct LsegColumn<'a>(PointPairs<'a>);

impl<'a> ValueColumn<'a> for LsegColumn<'a> {
    type Value = PgPointPair;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        PointPairs::of(arr, START_FIELD, END_FIELD, field).map(Self)
    }
    fn array(&self) -> &'a dyn Array {
        self.0.arr
    }
    fn value(&self, row: usize) -> Result<PgPointPair, ErrorKind> {
        Ok(self.0.pair(row))
    }
}

/// A box column: a struct of its upper right and lower left corners.
#[derive(Debug)]
pub struct BoxColumn<'a>(PointPairs<'a>);

impl<'a> ValueColumn<'a> for BoxColumn<'a> {
    type Value = PgPointPair;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        PointPairs::of(arr, HIGH_FIELD, LOW_FIELD, field).map(Self)
    }
    fn array(&self) -> &'a dyn Array {
        self.0.arr
    }
    fn value(&self, row: usize) -> Result<PgPointPair, ErrorKind> {
        Ok(self.0.pair(row))
    }
}

#[derive(Debug)]
pub struct CircleColumn<'a> {
    arr: &'a StructArray,
    center: Points<'a>,
    radius: &'a Float64Array,
}

impl<'a> ValueColumn<'a> for CircleColumn<'a> {
    type Value = PgCircle;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            center: Points::nested(arr, CENTER_FIELD, field)?,
            radius: child(arr, RADIUS_FIELD, field)?,
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.arr
    }
    fn value(&self, row: usize) -> Result<PgCircle, ErrorKind> {
        Ok(PgCircle {
            center: self.center.point(row),
            radius: self.radius.value(row),
        })
    }
}

/// A list column of points, read one row's points at a time.
#[derive(Debug)]
pub struct PointLists<'a> {
    list: &'a GenericListArray<i32>,
    points: Points<'a>,
}

impl<'a> PointLists<'a> {
    fn of(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let list: &GenericListArray<i32> = downcast_checked(arr, field)?;
        let points = list
            .values()
            .as_struct_opt()
            .ok_or_else(|| invalid(field, "a list of points holds structs"))?;
        Ok(Self {
            list,
            points: Points::of(points, field)?,
        })
    }

    fn points(&self, row: usize) -> Vec<PgPoint> {
        list_range(self.list, row)
            .map(|point| self.points.point(point))
            .collect()
    }
}

#[derive(Debug)]
pub struct PathColumn<'a> {
    arr: &'a StructArray,
    closed: &'a BooleanArray,
    points: PointLists<'a>,
}

impl<'a> ValueColumn<'a> for PathColumn<'a> {
    type Value = PgPath;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        let points = arr
            .column_by_name(POINTS_FIELD)
            .ok_or_else(|| invalid(field, "a path has points"))?;
        Ok(Self {
            arr,
            closed: child(arr, CLOSED_FIELD, field)?,
            points: PointLists::of(points.as_ref(), field)?,
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.arr
    }
    fn value(&self, row: usize) -> Result<PgPath, ErrorKind> {
        Ok(PgPath {
            closed: self.closed.value(row),
            points: self.points.points(row),
        })
    }
}

#[derive(Debug)]
pub struct PolygonColumn<'a>(PointLists<'a>);

impl<'a> ValueColumn<'a> for PolygonColumn<'a> {
    type Value = PgPolygon;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        PointLists::of(arr, field).map(Self)
    }
    fn array(&self) -> &'a dyn Array {
        self.0.list
    }
    fn value(&self, row: usize) -> Result<PgPolygon, ErrorKind> {
        Ok(PgPolygon {
            points: self.0.points(row),
        })
    }
}

#[derive(Debug)]
pub struct BitStringColumn<'a> {
    arr: &'a StructArray,
    bit_length: &'a UInt32Array,
    bytes: &'a BinaryArray,
    field: String,
}

impl<'a> ValueColumn<'a> for BitStringColumn<'a> {
    type Value = PgBitString;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            bit_length: child(arr, BIT_LENGTH_FIELD, field)?,
            bytes: child(arr, BYTES_FIELD, field)?,
            field: field.to_string(),
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.arr
    }
    fn value(&self, row: usize) -> Result<PgBitString, ErrorKind> {
        PgBitString::new(self.bit_length.value(row), self.bytes.value(row).to_vec())
            .map_err(|reason| invalid(&self.field, reason))
    }
}

/// A list column whose items are structs, and those structs.
fn struct_list<'a>(
    arr: &'a dyn Array,
    field: &str,
) -> Result<(&'a GenericListArray<i32>, &'a StructArray), ErrorKind> {
    let list: &GenericListArray<i32> = downcast_checked(arr, field)?;
    let items = list
        .values()
        .as_struct_opt()
        .ok_or_else(|| invalid(field, "the list holds structs"))?;
    Ok((list, items))
}

#[derive(Debug)]
pub struct TsVectorColumn<'a> {
    lexemes: &'a GenericListArray<i32>,
    text: &'a StringArray,
    positions: &'a GenericListArray<i32>,
    position: &'a UInt16Array,
    weight: &'a StringArray,
    field: String,
}

impl<'a> ValueColumn<'a> for TsVectorColumn<'a> {
    type Value = PgTsVector;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let (lexemes, lexeme) = struct_list(arr, field)?;
        let positions = lexeme
            .column_by_name(POSITIONS_FIELD)
            .ok_or_else(|| invalid(field, "a lexeme has positions"))?;
        let (positions, position) = struct_list(positions.as_ref(), field)?;
        Ok(Self {
            lexemes,
            text: child(lexeme, LEXEME_FIELD, field)?,
            positions,
            position: child(position, POSITION_FIELD, field)?,
            weight: child(position, WEIGHT_FIELD, field)?,
            field: field.to_string(),
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.lexemes
    }
    fn value(&self, row: usize) -> Result<PgTsVector, ErrorKind> {
        let lexemes = list_range(self.lexemes, row)
            .map(|lexeme| {
                let positions = list_range(self.positions, lexeme)
                    .map(|position| {
                        let letter = self.weight.value(position);
                        let weight = single_char(letter)
                            .and_then(Weight::from_letter)
                            .ok_or_else(|| {
                                invalid(&self.field, format!("{letter:?} is not a weight"))
                            })?;
                        Ok(LexemePosition {
                            position: self.position.value(position),
                            weight,
                        })
                    })
                    .collect::<Result<_, ErrorKind>>()?;
                Ok(Lexeme {
                    text: self.text.value(lexeme).to_string(),
                    positions,
                })
            })
            .collect::<Result<_, ErrorKind>>()?;
        Ok(PgTsVector { lexemes })
    }
}

/// The one character a string holds, or None for any other length.
fn single_char(text: &str) -> Option<char> {
    let mut chars = text.chars();
    let first = chars.next()?;
    chars.next().is_none().then_some(first)
}

#[derive(Debug)]
pub struct TsQueryColumn<'a> {
    nodes: &'a GenericListArray<i32>,
    operator: &'a StringArray,
    distance: &'a UInt16Array,
    lexeme: &'a StringArray,
    weights: &'a StringArray,
    prefix: &'a BooleanArray,
    field: String,
}

impl<'a> TsQueryColumn<'a> {
    fn node(&self, node: usize) -> Result<TsQueryNode, ErrorKind> {
        // A node with an operator is an operator, and any other an operand.
        if !self.operator.is_null(node) {
            let distance = (!self.distance.is_null(node)).then(|| self.distance.value(node));
            return TsOperator::from_symbol(self.operator.value(node), distance)
                .map(TsQueryNode::Operator)
                .map_err(|reason| invalid(&self.field, reason));
        }

        // An operand without a lexeme is neither kind of node.
        if self.lexeme.is_null(node) {
            return Err(invalid(
                &self.field,
                "a tsquery node has no operator or lexeme",
            ));
        }

        let letters = if self.weights.is_null(node) {
            ""
        } else {
            self.weights.value(node)
        };
        let weights = letters
            .chars()
            .map(|letter| {
                Weight::from_letter(letter)
                    .ok_or_else(|| invalid(&self.field, format!("{letter:?} is not a weight")))
            })
            .collect::<Result<_, _>>()?;
        Ok(TsQueryNode::Operand {
            lexeme: self.lexeme.value(node).to_string(),
            weights,
            prefix: !self.prefix.is_null(node) && self.prefix.value(node),
        })
    }
}

impl<'a> ValueColumn<'a> for TsQueryColumn<'a> {
    type Value = PgTsQuery;

    fn new(arr: &'a dyn Array, field: &str) -> Result<Self, ErrorKind> {
        let (nodes, node) = struct_list(arr, field)?;
        Ok(Self {
            nodes,
            operator: child(node, OPERATOR_FIELD, field)?,
            distance: child(node, DISTANCE_FIELD, field)?,
            lexeme: child(node, LEXEME_FIELD, field)?,
            weights: child(node, WEIGHTS_FIELD, field)?,
            prefix: child(node, PREFIX_FIELD, field)?,
            field: field.to_string(),
        })
    }
    fn array(&self) -> &'a dyn Array {
        self.nodes
    }
    fn value(&self, row: usize) -> Result<PgTsQuery, ErrorKind> {
        let nodes = list_range(self.nodes, row)
            .map(|node| self.node(node))
            .collect::<Result<_, _>>()?;
        Ok(PgTsQuery { nodes })
    }
}

/// Writes a field whose length is known only once its value is written: a
/// placeholder length, the value, then the real length over the placeholder.
fn write_length_prefixed(
    buf: &mut BytesMut,
    field: &str,
    write: impl FnOnce(&mut BytesMut) -> Result<(), ErrorKind>,
) -> Result<(), ErrorKind> {
    let start = buf.len();
    buf.put_i32(0);
    write(buf)?;
    let size = buf.len() - start - std::mem::size_of::<i32>();
    let size = i32::try_from(size).map_err(|_| ErrorKind::field_too_large(field, size))?;
    buf[start..start + std::mem::size_of::<i32>()].copy_from_slice(&size.to_be_bytes());
    Ok(())
}

/// Encodes a range struct: the flags, then each bound with the element type's
/// encoder. A null bound is unbounded.
#[derive(Debug)]
pub struct RangeEncoder<'a> {
    arr: &'a StructArray,
    lower: Box<Encoder<'a>>,
    upper: Box<Encoder<'a>>,
    lower_values: &'a dyn Array,
    upper_values: &'a dyn Array,
    lower_inclusive: &'a BooleanArray,
    upper_inclusive: &'a BooleanArray,
    empty: &'a BooleanArray,
    field: String,
}

impl<'a> RangeEncoder<'a> {
    pub(crate) fn new(
        arr: &'a dyn Array,
        element: &'a EncoderBuilder,
        field: &str,
    ) -> Result<Self, ErrorKind> {
        let arr: &StructArray = downcast_checked(arr, field)?;
        let bound = |name: &str| {
            arr.column_by_name(name)
                .map(|bound| bound.as_ref())
                .ok_or_else(|| invalid(field, format!("a range has a {name} bound")))
        };
        let (lower_values, upper_values) = (bound(LOWER_FIELD)?, bound(UPPER_FIELD)?);
        Ok(Self {
            arr,
            lower: Box::new(element.try_new(lower_values)?),
            upper: Box::new(element.try_new(upper_values)?),
            lower_values,
            upper_values,
            lower_inclusive: child(arr, LOWER_INCLUSIVE_FIELD, field)?,
            upper_inclusive: child(arr, UPPER_INCLUSIVE_FIELD, field)?,
            empty: child(arr, EMPTY_FIELD, field)?,
            field: field.to_string(),
        })
    }

    /// The flags of a row's range. An empty range has only the empty flag,
    /// and only a bound that is there can be inclusive.
    fn flags(&self, row: usize) -> RangeFlags {
        if self.empty.value(row) {
            return RangeFlags {
                empty: true,
                ..RangeFlags::default()
            };
        }

        let lower_infinite = self.lower_values.is_null(row);
        let upper_infinite = self.upper_values.is_null(row);
        RangeFlags {
            empty: false,
            lower_inclusive: !lower_infinite && self.lower_inclusive.value(row),
            upper_inclusive: !upper_infinite && self.upper_inclusive.value(row),
            lower_infinite,
            upper_infinite,
        }
    }
}

impl<'a> Encode for RangeEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        write_length_prefixed(buf, &self.field, |buf| {
            let flags = self.flags(row);
            buf.put_u8(flags.encode());
            if flags.has_lower() {
                self.lower.encode(row, buf)?;
            }
            if flags.has_upper() {
                self.upper.encode(row, buf)?;
            }
            Ok(())
        })
    }

    fn size_hint(&self) -> Result<usize, ErrorKind> {
        Ok(self.arr.len() + self.lower.size_hint()? + self.upper.size_hint()?)
    }
}

/// Encodes a multirange, a list of range structs: the number of ranges, then
/// each range as a field.
#[derive(Debug)]
pub struct MultirangeEncoder<'a> {
    arr: &'a GenericListArray<i32>,
    ranges: RangeEncoder<'a>,
    field: String,
}

impl<'a> MultirangeEncoder<'a> {
    pub(crate) fn new(
        arr: &'a dyn Array,
        element: &'a EncoderBuilder,
        field: &str,
    ) -> Result<Self, ErrorKind> {
        let arr: &GenericListArray<i32> = downcast_checked(arr, field)?;
        Ok(Self {
            arr,
            ranges: RangeEncoder::new(arr.values().as_ref(), element, field)?,
            field: field.to_string(),
        })
    }
}

impl<'a> Encode for MultirangeEncoder<'a> {
    fn encode(&self, row: usize, buf: &mut BytesMut) -> Result<(), ErrorKind> {
        if self.arr.is_null(row) {
            buf.put_i32(-1);
            return Ok(());
        }

        let ranges = list_range(self.arr, row);
        write_length_prefixed(buf, &self.field, |buf| {
            buf.put_u32(ranges.len() as u32);
            for range in ranges {
                // A multirange holds ranges, and a null is not one.
                if self.ranges.arr.is_null(range) {
                    return Err(invalid(&self.field, "a multirange holds a null range"));
                }
                self.ranges.encode(range, buf)?;
            }
            Ok(())
        })
    }

    fn size_hint(&self) -> Result<usize, ErrorKind> {
        Ok(self.arr.len() + self.ranges.size_hint()?)
    }
}
