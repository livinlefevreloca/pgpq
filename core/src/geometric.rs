//! Postgres's geometric types in their binary format, and the Arrow structs
//! they decode to.
//!
//! Every coordinate is a float8. A point is a struct of x and y, and the other
//! types are built from points: an lseg's two ends, a box's two corners, a
//! circle's center, and the points of a path or polygon.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use bytes::{Buf, BufMut, BytesMut};

use crate::pg_schema::PostgresType;
use crate::struct_fields::fields_match;

pub(crate) const POINT_SIZE: usize = 16;
pub(crate) const LINE_SIZE: usize = 24;
pub(crate) const LSEG_SIZE: usize = 32;
pub(crate) const BOX_SIZE: usize = 32;
pub(crate) const CIRCLE_SIZE: usize = 24;

/// The size of a path's header: the closed flag (1 byte) and the number of
/// points (4).
const PATH_HEADER_SIZE: usize = 5;

/// The size of a polygon's header: the number of points (4 bytes).
const POLYGON_HEADER_SIZE: usize = 4;

pub(crate) const X_FIELD: &str = "x";
pub(crate) const Y_FIELD: &str = "y";
pub(crate) const A_FIELD: &str = "a";
pub(crate) const B_FIELD: &str = "b";
pub(crate) const C_FIELD: &str = "c";
pub(crate) const START_FIELD: &str = "start";
pub(crate) const END_FIELD: &str = "end";
pub(crate) const HIGH_FIELD: &str = "high";
pub(crate) const LOW_FIELD: &str = "low";
pub(crate) const CENTER_FIELD: &str = "center";
pub(crate) const RADIUS_FIELD: &str = "radius";
pub(crate) const CLOSED_FIELD: &str = "closed";
pub(crate) const POINTS_FIELD: &str = "points";

/// Arrow's usual name for a list's item field.
const LIST_ITEM_NAME: &str = "item";

fn float(name: &str) -> Arc<Field> {
    Arc::new(Field::new(name, DataType::Float64, false))
}

fn point(name: &str) -> Arc<Field> {
    Arc::new(Field::new(name, DataType::Struct(point_fields()), false))
}

/// x and y.
pub(crate) fn point_fields() -> Fields {
    Fields::from(vec![float(X_FIELD), float(Y_FIELD)])
}

/// The coefficients of the line ax + by + c = 0.
pub(crate) fn line_fields() -> Fields {
    Fields::from(vec![float(A_FIELD), float(B_FIELD), float(C_FIELD)])
}

/// The two ends of a line segment.
pub(crate) fn lseg_fields() -> Fields {
    Fields::from(vec![point(START_FIELD), point(END_FIELD)])
}

/// The upper right and lower left corners of a box.
pub(crate) fn box_fields() -> Fields {
    Fields::from(vec![point(HIGH_FIELD), point(LOW_FIELD)])
}

/// A circle's center and radius.
pub(crate) fn circle_fields() -> Fields {
    Fields::from(vec![point(CENTER_FIELD), float(RADIUS_FIELD)])
}

/// The item field of a list of points.
pub(crate) fn point_item() -> Arc<Field> {
    Arc::new(Field::new(
        LIST_ITEM_NAME,
        DataType::Struct(point_fields()),
        false,
    ))
}

/// A list of points, the type of a polygon and of a path's points.
pub(crate) fn points_type() -> DataType {
    DataType::List(point_item())
}

/// Whether a path is closed, and its points.
pub(crate) fn path_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(CLOSED_FIELD, DataType::Boolean, false)),
        Arc::new(Field::new(POINTS_FIELD, points_type(), false)),
    ])
}

/// The geometric type a struct's fields make, if any. A polygon is a list of
/// points rather than a struct, so it is not one of them.
pub(crate) fn geometric_type(fields: &Fields) -> Option<PostgresType> {
    [
        (PostgresType::Point, point_fields()),
        (PostgresType::Line, line_fields()),
        (PostgresType::Lseg, lseg_fields()),
        (PostgresType::Box, box_fields()),
        (PostgresType::Circle, circle_fields()),
        (PostgresType::Path, path_fields()),
    ]
    .into_iter()
    .find(|(_, expected)| fields_match(fields, expected))
    .map(|(pg_type, _)| pg_type)
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PgPoint {
    pub x: f64,
    pub y: f64,
}

impl PgPoint {
    fn read(bytes: &mut &[u8]) -> Self {
        Self {
            x: bytes.get_f64(),
            y: bytes.get_f64(),
        }
    }

    pub(crate) fn decode(bytes: [u8; POINT_SIZE]) -> Self {
        Self::read(&mut &bytes[..])
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_f64(self.x);
        buf.put_f64(self.y);
    }
}

/// The line ax + by + c = 0.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PgLine {
    pub a: f64,
    pub b: f64,
    pub c: f64,
}

impl PgLine {
    pub(crate) fn decode(bytes: [u8; LINE_SIZE]) -> Self {
        let mut bytes = &bytes[..];
        Self {
            a: bytes.get_f64(),
            b: bytes.get_f64(),
            c: bytes.get_f64(),
        }
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_f64(self.a);
        buf.put_f64(self.b);
        buf.put_f64(self.c);
    }
}

/// A line segment, or a box, as its two points: an lseg's start and end, or a
/// box's upper right and lower left corners. Postgres writes both the same way.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PgPointPair {
    pub first: PgPoint,
    pub second: PgPoint,
}

impl PgPointPair {
    pub(crate) fn decode(bytes: [u8; LSEG_SIZE]) -> Self {
        let mut bytes = &bytes[..];
        Self {
            first: PgPoint::read(&mut bytes),
            second: PgPoint::read(&mut bytes),
        }
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        self.first.encode(buf);
        self.second.encode(buf);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PgCircle {
    pub center: PgPoint,
    pub radius: f64,
}

impl PgCircle {
    pub(crate) fn decode(bytes: [u8; CIRCLE_SIZE]) -> Self {
        let mut bytes = &bytes[..];
        Self {
            center: PgPoint::read(&mut bytes),
            radius: bytes.get_f64(),
        }
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        self.center.encode(buf);
        buf.put_f64(self.radius);
    }
}

/// A path: its points, and whether it is closed, joining the last point back
/// to the first.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PgPath {
    pub closed: bool,
    pub points: Vec<PgPoint>,
}

impl PgPath {
    /// Reads a path: the closed flag, then its points.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < PATH_HEADER_SIZE {
            return Err(format!("a path of {} bytes has no header", bytes.len()));
        }

        let mut bytes = bytes;
        let closed = bytes.get_u8() != 0;
        let points = read_points(bytes)?;
        Ok(Self { closed, points })
    }

    pub(crate) fn encoded_size(&self) -> usize {
        PATH_HEADER_SIZE + self.points.len() * POINT_SIZE
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(u8::from(self.closed));
        write_points(&self.points, buf);
    }
}

/// A polygon: its points. A polygon is always closed.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PgPolygon {
    pub points: Vec<PgPoint>,
}

impl PgPolygon {
    /// Reads a polygon: its points.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < POLYGON_HEADER_SIZE {
            return Err(format!("a polygon of {} bytes has no header", bytes.len()));
        }

        Ok(Self {
            points: read_points(bytes)?,
        })
    }

    pub(crate) fn encoded_size(&self) -> usize {
        POLYGON_HEADER_SIZE + self.points.len() * POINT_SIZE
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        write_points(&self.points, buf);
    }
}

/// Reads the number of points, then the points.
fn read_points(mut bytes: &[u8]) -> Result<Vec<PgPoint>, String> {
    let count = bytes.get_u32() as usize;

    // The count must match the bytes that follow it.
    if bytes.len() != count * POINT_SIZE {
        return Err(format!(
            "{count} points take {} bytes, not {}",
            count * POINT_SIZE,
            bytes.len()
        ));
    }

    Ok((0..count).map(|_| PgPoint::read(&mut bytes)).collect())
}

fn write_points(points: &[PgPoint], buf: &mut BytesMut) {
    buf.put_u32(points.len() as u32);
    for point in points {
        point.encode(buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn box_round_trips_high_corner_first() {
        // '(3,4),(1,2)' as Postgres sends it.
        let mut bytes = [0; BOX_SIZE];
        bytes[..8].copy_from_slice(&3f64.to_be_bytes());
        bytes[8..16].copy_from_slice(&4f64.to_be_bytes());
        bytes[16..24].copy_from_slice(&1f64.to_be_bytes());
        bytes[24..].copy_from_slice(&2f64.to_be_bytes());

        let corners = PgPointPair::decode(bytes);
        assert_eq!(corners.first, PgPoint { x: 3.0, y: 4.0 });
        assert_eq!(corners.second, PgPoint { x: 1.0, y: 2.0 });

        let mut buf = BytesMut::new();
        corners.encode(&mut buf);
        assert_eq!(&buf[..], &bytes[..]);
    }

    #[test]
    fn path_round_trips() {
        let path = PgPath {
            closed: true,
            points: vec![PgPoint { x: 1.0, y: 2.0 }, PgPoint { x: 3.0, y: 4.0 }],
        };
        let mut buf = BytesMut::new();
        path.encode(&mut buf);
        assert_eq!(buf.len(), path.encoded_size());
        assert_eq!(PgPath::decode(&buf).unwrap(), path);
    }

    #[test]
    fn a_point_count_that_does_not_match_is_an_error() {
        let mut buf = BytesMut::new();
        buf.put_u32(2);
        PgPoint { x: 1.0, y: 2.0 }.encode(&mut buf);
        assert!(PgPolygon::decode(&buf).is_err());
    }
}
