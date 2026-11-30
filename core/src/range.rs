//! Postgres's range types in their binary format, and the Arrow struct they
//! decode to.
//!
//! A range sends a flags byte, then each bound it has as a field of its
//! element type: a length, then the element's own binary format.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};

pub(crate) const LOWER_FIELD: &str = "lower";
pub(crate) const UPPER_FIELD: &str = "upper";
pub(crate) const LOWER_INCLUSIVE_FIELD: &str = "lower_inclusive";
pub(crate) const UPPER_INCLUSIVE_FIELD: &str = "upper_inclusive";
pub(crate) const EMPTY_FIELD: &str = "empty";

/// Arrow's usual name for a list's item field.
const LIST_ITEM_NAME: &str = "item";

/// The bits of a range's flags byte, RANGE_EMPTY to RANGE_UB_INF in Postgres's
/// source.
const EMPTY_BIT: u8 = 0x01;
const LOWER_INCLUSIVE_BIT: u8 = 0x02;
const UPPER_INCLUSIVE_BIT: u8 = 0x04;
const LOWER_INFINITE_BIT: u8 = 0x08;
const UPPER_INFINITE_BIT: u8 = 0x10;

/// The fields of the struct a range of the given element type decodes to. A
/// null bound is unbounded, as in '(,5]'.
pub(crate) fn range_fields(element: DataType) -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(LOWER_FIELD, element.clone(), true)),
        Arc::new(Field::new(UPPER_FIELD, element, true)),
        Arc::new(Field::new(LOWER_INCLUSIVE_FIELD, DataType::Boolean, false)),
        Arc::new(Field::new(UPPER_INCLUSIVE_FIELD, DataType::Boolean, false)),
        Arc::new(Field::new(EMPTY_FIELD, DataType::Boolean, false)),
    ])
}

/// The type a multirange of the given element type decodes to: a list of its
/// ranges.
pub(crate) fn multirange_type(element: DataType) -> DataType {
    DataType::List(range_item(element))
}

/// The item field of a multirange's list of ranges.
pub(crate) fn range_item(element: DataType) -> Arc<Field> {
    Arc::new(Field::new(
        LIST_ITEM_NAME,
        DataType::Struct(range_fields(element)),
        false,
    ))
}

/// The element type of a range struct, or None when the fields are not a
/// range's.
pub(crate) fn range_element(fields: &Fields) -> Option<&DataType> {
    let [lower, upper, lower_inclusive, upper_inclusive, empty] = fields.iter().as_slice() else {
        return None;
    };
    let is_flag = |field: &Arc<Field>, name: &str| {
        field.name() == name && field.data_type() == &DataType::Boolean
    };
    let is_range = lower.name() == LOWER_FIELD
        && upper.name() == UPPER_FIELD
        && lower.data_type() == upper.data_type()
        && is_flag(lower_inclusive, LOWER_INCLUSIVE_FIELD)
        && is_flag(upper_inclusive, UPPER_INCLUSIVE_FIELD)
        && is_flag(empty, EMPTY_FIELD);
    is_range.then(|| lower.data_type())
}

/// A range's flags byte: whether it is empty, and for each bound whether it
/// is inclusive and whether it is there at all.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RangeFlags {
    pub empty: bool,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
    pub lower_infinite: bool,
    pub upper_infinite: bool,
}

impl RangeFlags {
    pub(crate) fn decode(byte: u8) -> Self {
        Self {
            empty: byte & EMPTY_BIT != 0,
            lower_inclusive: byte & LOWER_INCLUSIVE_BIT != 0,
            upper_inclusive: byte & UPPER_INCLUSIVE_BIT != 0,
            lower_infinite: byte & LOWER_INFINITE_BIT != 0,
            upper_infinite: byte & UPPER_INFINITE_BIT != 0,
        }
    }

    pub(crate) fn encode(self) -> u8 {
        [
            (self.empty, EMPTY_BIT),
            (self.lower_inclusive, LOWER_INCLUSIVE_BIT),
            (self.upper_inclusive, UPPER_INCLUSIVE_BIT),
            (self.lower_infinite, LOWER_INFINITE_BIT),
            (self.upper_infinite, UPPER_INFINITE_BIT),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .fold(0, |byte, (_, bit)| byte | bit)
    }

    /// Whether the range sends its lower bound. An empty range sends neither.
    pub(crate) fn has_lower(self) -> bool {
        !self.empty && !self.lower_infinite
    }

    /// Whether the range sends its upper bound.
    pub(crate) fn has_upper(self) -> bool {
        !self.empty && !self.upper_infinite
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_round_trip() {
        // '(,5]' as Postgres sends it: no lower bound, upper inclusive.
        let flags = RangeFlags::decode(LOWER_INFINITE_BIT | UPPER_INCLUSIVE_BIT);
        assert!(!flags.has_lower());
        assert!(flags.has_upper());
        assert_eq!(flags.encode(), LOWER_INFINITE_BIT | UPPER_INCLUSIVE_BIT);
    }

    #[test]
    fn an_empty_range_sends_no_bounds() {
        let flags = RangeFlags::decode(EMPTY_BIT);
        assert!(!flags.has_lower());
        assert!(!flags.has_upper());
    }

    #[test]
    fn range_element_reads_the_bound_type() {
        let fields = range_fields(DataType::Int32);
        assert_eq!(range_element(&fields), Some(&DataType::Int32));
        assert_eq!(range_element(&Fields::empty()), None);
    }
}
