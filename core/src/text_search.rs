//! Postgres's full-text types, tsvector and tsquery, in their binary format,
//! and the Arrow lists they decode to.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use bytes::{Buf, BufMut, BytesMut};

use crate::struct_fields::fields_match;

/// Arrow's usual name for a list's item field.
const LIST_ITEM_NAME: &str = "item";

pub(crate) const LEXEME_FIELD: &str = "lexeme";
pub(crate) const POSITIONS_FIELD: &str = "positions";
pub(crate) const POSITION_FIELD: &str = "position";
pub(crate) const WEIGHT_FIELD: &str = "weight";
pub(crate) const OPERATOR_FIELD: &str = "operator";
pub(crate) const DISTANCE_FIELD: &str = "distance";
pub(crate) const WEIGHTS_FIELD: &str = "weights";
pub(crate) const PREFIX_FIELD: &str = "prefix";

/// The size of a tsvector's lexeme count and a tsquery's node count.
const COUNT_SIZE: usize = 4;

/// The size of a lexeme's position count, a position, and a phrase's
/// distance.
const COUNT_U16_SIZE: usize = 2;

/// The zero byte that ends a lexeme's text.
const CSTRING_END_SIZE: usize = 1;

/// The one-byte parts of a tsquery node: its type, an operator, and an
/// operand's weight mask and prefix flag.
const NODE_TYPE_SIZE: usize = 1;
const OPERATOR_SIZE: usize = 1;
const WEIGHTS_SIZE: usize = 1;
const PREFIX_SIZE: usize = 1;

/// The bits of a tsvector position that hold the position. The two above
/// them hold the weight.
const POSITION_MASK: u16 = 0x3fff;
const WEIGHT_SHIFT: u16 = 14;

/// A tsquery item's type byte, QI_VAL and QI_OPR in Postgres's source.
const OPERAND_ITEM: u8 = 1;
const OPERATOR_ITEM: u8 = 2;

/// A tsquery operator's byte, OP_NOT to OP_PHRASE in Postgres's source.
const NOT_BYTE: u8 = 1;
const AND_BYTE: u8 = 2;
const OR_BYTE: u8 = 3;
const PHRASE_BYTE: u8 = 4;

fn item_of(fields: Fields) -> Arc<Field> {
    Arc::new(Field::new(LIST_ITEM_NAME, DataType::Struct(fields), false))
}

/// The item field of a lexeme's list of positions.
pub(crate) fn position_item() -> Arc<Field> {
    item_of(position_fields())
}

/// The item field of a tsvector's list of lexemes.
pub(crate) fn lexeme_item() -> Arc<Field> {
    item_of(lexeme_fields())
}

/// The item field of a tsquery's list of nodes.
pub(crate) fn tsquery_node_item() -> Arc<Field> {
    item_of(tsquery_node_fields())
}

/// One position of a lexeme: where in the document, and its weight, A to D.
pub(crate) fn position_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(POSITION_FIELD, DataType::UInt16, false)),
        Arc::new(Field::new(WEIGHT_FIELD, DataType::Utf8, false)),
    ])
}

/// One lexeme of a tsvector and its positions, which may be none.
pub(crate) fn lexeme_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(LEXEME_FIELD, DataType::Utf8, false)),
        Arc::new(Field::new(
            POSITIONS_FIELD,
            DataType::List(position_item()),
            false,
        )),
    ])
}

/// The type a tsvector decodes to: a list of its lexemes.
pub(crate) fn tsvector_type() -> DataType {
    DataType::List(lexeme_item())
}

/// One node of a tsquery. An operator has operator, and distance when it is
/// <->. An operand has lexeme, weights and prefix. The other fields are null.
pub(crate) fn tsquery_node_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(OPERATOR_FIELD, DataType::Utf8, true)),
        Arc::new(Field::new(DISTANCE_FIELD, DataType::UInt16, true)),
        Arc::new(Field::new(LEXEME_FIELD, DataType::Utf8, true)),
        Arc::new(Field::new(WEIGHTS_FIELD, DataType::Utf8, true)),
        Arc::new(Field::new(PREFIX_FIELD, DataType::Boolean, true)),
    ])
}

/// The type a tsquery decodes to: a list of its nodes.
pub(crate) fn tsquery_type() -> DataType {
    DataType::List(tsquery_node_item())
}

/// Whether a list's item fields are a tsvector's lexemes.
pub(crate) fn is_lexeme_struct(fields: &Fields) -> bool {
    fields_match(fields, &lexeme_fields())
}

/// Whether a list's item fields are a tsquery's nodes.
pub(crate) fn is_tsquery_node_struct(fields: &Fields) -> bool {
    fields_match(fields, &tsquery_node_fields())
}

/// A lexeme's weight. D is the default and the lowest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Weight {
    A,
    B,
    C,
    D,
}

impl Weight {
    const ALL: [Weight; 4] = [Weight::A, Weight::B, Weight::C, Weight::D];

    pub(crate) fn letter(self) -> char {
        match self {
            Weight::A => 'A',
            Weight::B => 'B',
            Weight::C => 'C',
            Weight::D => 'D',
        }
    }

    pub(crate) fn from_letter(letter: char) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|weight| weight.letter() == letter)
    }

    /// The weight's two bits in a tsvector position, 3 for A down to 0 for D.
    fn position_bits(self) -> u16 {
        match self {
            Weight::A => 3,
            Weight::B => 2,
            Weight::C => 1,
            Weight::D => 0,
        }
    }

    /// The weight's bit in a tsquery operand's weight mask, 8 for A down to 1
    /// for D.
    fn mask_bit(self) -> u8 {
        1 << self.position_bits()
    }
}

/// A position of a lexeme in a tsvector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LexemePosition {
    /// The position, 1 to 16383.
    pub position: u16,
    pub weight: Weight,
}

impl LexemePosition {
    fn from_bits(bits: u16) -> Self {
        let weight = match bits >> WEIGHT_SHIFT {
            3 => Weight::A,
            2 => Weight::B,
            1 => Weight::C,
            _ => Weight::D,
        };
        Self {
            position: bits & POSITION_MASK,
            weight,
        }
    }

    fn bits(self) -> u16 {
        self.weight.position_bits() << WEIGHT_SHIFT | (self.position & POSITION_MASK)
    }
}

/// A lexeme of a tsvector, and its positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lexeme {
    pub text: String,
    pub positions: Vec<LexemePosition>,
}

/// A tsvector: its lexemes, in Postgres's sorted order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgTsVector {
    pub lexemes: Vec<Lexeme>,
}

impl PgTsVector {
    /// Reads a tsvector: the number of lexemes, then each lexeme's text, ended
    /// by a zero byte, its number of positions and the positions.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut bytes = bytes;
        let count = read_u32(&mut bytes, "a tsvector's lexeme count")?;
        let lexemes = (0..count)
            .map(|_| {
                let text = read_cstring(&mut bytes)?;
                let position_count = read_u16(&mut bytes, "a lexeme's position count")?;
                let positions = (0..position_count)
                    .map(|_| {
                        read_u16(&mut bytes, "a lexeme's position").map(LexemePosition::from_bits)
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Lexeme { text, positions })
            })
            .collect::<Result<_, String>>()?;
        Ok(Self { lexemes })
    }

    /// The size of the tsvector in its binary format.
    pub(crate) fn encoded_size(&self) -> usize {
        COUNT_SIZE
            + self
                .lexemes
                .iter()
                .map(|lexeme| {
                    lexeme.text.len()
                        + CSTRING_END_SIZE
                        + COUNT_U16_SIZE
                        + lexeme.positions.len() * COUNT_U16_SIZE
                })
                .sum::<usize>()
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(self.lexemes.len() as u32);
        for lexeme in &self.lexemes {
            buf.put_slice(lexeme.text.as_bytes());
            buf.put_u8(0);
            buf.put_u16(lexeme.positions.len() as u16);
            for position in &lexeme.positions {
                buf.put_u16(position.bits());
            }
        }
    }
}

/// A tsquery operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TsOperator {
    Not,
    And,
    Or,
    /// <->, or <N> for a distance of N.
    Phrase {
        distance: u16,
    },
}

impl TsOperator {
    /// The operator as tsquery writes it, with a phrase's distance kept apart.
    pub(crate) fn symbol(self) -> &'static str {
        match self {
            TsOperator::Not => "!",
            TsOperator::And => "&",
            TsOperator::Or => "|",
            TsOperator::Phrase { .. } => "<->",
        }
    }

    pub(crate) fn distance(self) -> Option<u16> {
        match self {
            TsOperator::Phrase { distance } => Some(distance),
            _ => None,
        }
    }

    pub(crate) fn from_symbol(symbol: &str, distance: Option<u16>) -> Result<Self, String> {
        match (symbol, distance) {
            ("!", None) => Ok(TsOperator::Not),
            ("&", None) => Ok(TsOperator::And),
            ("|", None) => Ok(TsOperator::Or),
            ("<->", Some(distance)) => Ok(TsOperator::Phrase { distance }),
            _ => Err(format!(
                "{symbol:?} with distance {distance:?} is not a tsquery operator"
            )),
        }
    }
}

/// One node of a tsquery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TsQueryNode {
    Operand {
        lexeme: String,
        /// The weights the lexeme matches, none meaning any.
        weights: Vec<Weight>,
        /// Whether the lexeme matches as a prefix, as in 'fat:*'.
        prefix: bool,
    },
    Operator(TsOperator),
}

impl TsQueryNode {
    /// The node's operator, or None for an operand.
    pub(crate) fn operator(&self) -> Option<TsOperator> {
        match self {
            TsQueryNode::Operator(operator) => Some(*operator),
            TsQueryNode::Operand { .. } => None,
        }
    }

    /// The operand's lexeme, or None for an operator.
    pub(crate) fn lexeme(&self) -> Option<&str> {
        match self {
            TsQueryNode::Operand { lexeme, .. } => Some(lexeme),
            TsQueryNode::Operator(_) => None,
        }
    }

    /// The operand's weights as letters, such as "AB", or None for an
    /// operator.
    pub(crate) fn weight_letters(&self) -> Option<String> {
        match self {
            TsQueryNode::Operand { weights, .. } => {
                Some(weights.iter().map(|weight| weight.letter()).collect())
            }
            TsQueryNode::Operator(_) => None,
        }
    }

    /// Whether the operand matches as a prefix, or None for an operator.
    pub(crate) fn prefix(&self) -> Option<bool> {
        match self {
            TsQueryNode::Operand { prefix, .. } => Some(*prefix),
            TsQueryNode::Operator(_) => None,
        }
    }
}

/// A tsquery, as the node list Postgres sends: each operator before its
/// operands, the right operand first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgTsQuery {
    pub nodes: Vec<TsQueryNode>,
}

impl PgTsQuery {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut bytes = bytes;
        let count = read_u32(&mut bytes, "a tsquery's node count")?;
        let nodes = (0..count)
            .map(|_| match read_u8(&mut bytes, "a tsquery node's type")? {
                OPERAND_ITEM => {
                    let mask = read_u8(&mut bytes, "an operand's weights")?;
                    let prefix = read_u8(&mut bytes, "an operand's prefix flag")? != 0;
                    let lexeme = read_cstring(&mut bytes)?;
                    let weights = Weight::ALL
                        .into_iter()
                        .filter(|weight| mask & weight.mask_bit() != 0)
                        .collect();
                    Ok(TsQueryNode::Operand {
                        lexeme,
                        weights,
                        prefix,
                    })
                }
                OPERATOR_ITEM => {
                    let operator = match read_u8(&mut bytes, "an operator")? {
                        NOT_BYTE => TsOperator::Not,
                        AND_BYTE => TsOperator::And,
                        OR_BYTE => TsOperator::Or,
                        PHRASE_BYTE => TsOperator::Phrase {
                            distance: read_u16(&mut bytes, "a phrase's distance")?,
                        },
                        other => return Err(format!("{other} is not a tsquery operator")),
                    };
                    Ok(TsQueryNode::Operator(operator))
                }
                other => Err(format!("{other} is not a tsquery node type")),
            })
            .collect::<Result<_, String>>()?;
        Ok(Self { nodes })
    }

    /// The size of the tsquery in its binary format.
    pub(crate) fn encoded_size(&self) -> usize {
        COUNT_SIZE
            + self
                .nodes
                .iter()
                .map(|node| match node {
                    TsQueryNode::Operand { lexeme, .. } => {
                        NODE_TYPE_SIZE
                            + WEIGHTS_SIZE
                            + PREFIX_SIZE
                            + lexeme.len()
                            + CSTRING_END_SIZE
                    }
                    TsQueryNode::Operator(TsOperator::Phrase { .. }) => {
                        NODE_TYPE_SIZE + OPERATOR_SIZE + COUNT_U16_SIZE
                    }
                    TsQueryNode::Operator(_) => NODE_TYPE_SIZE + OPERATOR_SIZE,
                })
                .sum::<usize>()
    }

    pub(crate) fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(self.nodes.len() as u32);
        for node in &self.nodes {
            match node {
                TsQueryNode::Operand {
                    lexeme,
                    weights,
                    prefix,
                } => {
                    buf.put_u8(OPERAND_ITEM);
                    buf.put_u8(
                        weights
                            .iter()
                            .fold(0, |mask, weight| mask | weight.mask_bit()),
                    );
                    buf.put_u8(u8::from(*prefix));
                    buf.put_slice(lexeme.as_bytes());
                    buf.put_u8(0);
                }
                TsQueryNode::Operator(operator) => {
                    buf.put_u8(OPERATOR_ITEM);
                    buf.put_u8(match operator {
                        TsOperator::Not => NOT_BYTE,
                        TsOperator::And => AND_BYTE,
                        TsOperator::Or => OR_BYTE,
                        TsOperator::Phrase { .. } => PHRASE_BYTE,
                    });
                    if let TsOperator::Phrase { distance } = operator {
                        buf.put_u16(*distance);
                    }
                }
            }
        }
    }
}

fn read_u8(bytes: &mut &[u8], what: &str) -> Result<u8, String> {
    if bytes.remaining() < 1 {
        return Err(format!("{what} is cut off"));
    }
    Ok(bytes.get_u8())
}

fn read_u16(bytes: &mut &[u8], what: &str) -> Result<u16, String> {
    if bytes.remaining() < 2 {
        return Err(format!("{what} is cut off"));
    }
    Ok(bytes.get_u16())
}

fn read_u32(bytes: &mut &[u8], what: &str) -> Result<u32, String> {
    if bytes.remaining() < 4 {
        return Err(format!("{what} is cut off"));
    }
    Ok(bytes.get_u32())
}

/// Reads text ended by a zero byte, and the zero byte.
fn read_cstring(bytes: &mut &[u8]) -> Result<String, String> {
    let end = bytes
        .iter()
        .position(|byte| *byte == 0)
        .ok_or("a lexeme has no end")?;
    let text = std::str::from_utf8(&bytes[..end])
        .map_err(|_| "a lexeme is not UTF-8".to_string())?
        .to_string();
    bytes.advance(end + 1);
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tsvector_round_trips() {
        // 'a:1A fat:2,3C rat' as Postgres sends it.
        let bytes = [
            0, 0, 0, 3, b'a', 0, 0, 1, 0xc0, 1, b'f', b'a', b't', 0, 0, 2, 0, 2, 0x40, 3, b'r',
            b'a', b't', 0, 0, 0,
        ];
        let tsvector = PgTsVector::decode(&bytes).unwrap();
        assert_eq!(
            tsvector.lexemes[0].positions,
            vec![LexemePosition {
                position: 1,
                weight: Weight::A
            }]
        );
        assert_eq!(tsvector.lexemes[1].positions[1].weight, Weight::C);
        assert!(tsvector.lexemes[2].positions.is_empty());

        let mut buf = BytesMut::new();
        tsvector.encode(&mut buf);
        assert_eq!(&buf[..], &bytes[..]);
    }

    #[test]
    fn tsquery_round_trips() {
        // 'fat:AB* & !rat <2> cat | dog' as Postgres sends it.
        let bytes = [
            0, 0, 0, 8, 2, 3, 1, 0, 0, b'd', b'o', b'g', 0, 2, 2, 2, 4, 0, 2, 1, 0, 0, b'c', b'a',
            b't', 0, 2, 1, 1, 0, 0, b'r', b'a', b't', 0, 1, 0x0c, 1, b'f', b'a', b't', 0,
        ];
        let tsquery = PgTsQuery::decode(&bytes).unwrap();
        assert_eq!(tsquery.nodes[0], TsQueryNode::Operator(TsOperator::Or));
        assert_eq!(
            tsquery.nodes[3],
            TsQueryNode::Operator(TsOperator::Phrase { distance: 2 })
        );
        assert_eq!(
            tsquery.nodes[7],
            TsQueryNode::Operand {
                lexeme: "fat".to_string(),
                weights: vec![Weight::A, Weight::B],
                prefix: true,
            }
        );

        let mut buf = BytesMut::new();
        tsquery.encode(&mut buf);
        assert_eq!(&buf[..], &bytes[..]);
    }

    #[test]
    fn a_cut_off_tsvector_is_an_error() {
        assert!(PgTsVector::decode(&[0, 0, 0, 1, b'a']).is_err());
    }
}
