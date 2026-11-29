//! Postgres's inet and cidr in their binary format, and the Arrow struct they
//! decode to.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use bytes::{Buf, BufMut, BytesMut};

use crate::struct_fields::fields_match;

/// The family byte of an IPv4 address, PGSQL_AF_INET in Postgres's source.
const FAMILY_IPV4: u8 = 2;

/// The family byte of an IPv6 address, PGSQL_AF_INET6 in Postgres's source.
const FAMILY_IPV6: u8 = 3;

const IPV4_LEN: usize = 4;
const IPV6_LEN: usize = 16;

/// The size of the header before the address: family, netmask bits, the
/// cidr flag and the address length, one byte each.
const HEADER_SIZE: usize = 4;

pub(crate) const ADDRESS_FIELD: &str = "address";
pub(crate) const NETMASK_BITS_FIELD: &str = "netmask_bits";

/// The fields of the struct an inet or cidr decodes to: the address as text,
/// such as '192.168.1.5' or '::1', and the netmask length in bits.
pub(crate) fn inet_fields() -> Fields {
    Fields::from(vec![
        Arc::new(Field::new(ADDRESS_FIELD, DataType::Utf8, false)),
        Arc::new(Field::new(NETMASK_BITS_FIELD, DataType::UInt8, false)),
    ])
}

/// Whether a struct's fields are an inet's parts.
pub(crate) fn is_inet_struct(fields: &Fields) -> bool {
    fields_match(fields, &inet_fields())
}

/// An inet or cidr value: an address and the length of its netmask.
///
/// '192.168.1.5/24' is the address 192.168.1.5 with 24 netmask bits. An
/// address with no netmask, '192.168.1.5', has every bit set, 32 for IPv4 and
/// 128 for IPv6.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgInet {
    pub address: IpAddr,
    pub netmask_bits: u8,
}

impl PgInet {
    /// Reads an inet or cidr from its binary format. The cidr flag is not
    /// read, since the column's type already says which it is.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        // A field shorter than its header is cut off.
        if bytes.len() < HEADER_SIZE {
            return Err(format!("an inet of {} bytes has no header", bytes.len()));
        }

        let mut header = &bytes[..HEADER_SIZE];
        let family = header.get_u8();
        let netmask_bits = header.get_u8();
        let _is_cidr = header.get_u8();
        let address_len = header.get_u8() as usize;
        let address = &bytes[HEADER_SIZE..];

        // The length byte must match the bytes that follow it.
        if address.len() != address_len {
            return Err(format!(
                "an inet says its address has {address_len} bytes but has {}",
                address.len()
            ));
        }

        let address = match (family, address) {
            (FAMILY_IPV4, &[a, b, c, d]) => IpAddr::V4(Ipv4Addr::new(a, b, c, d)),
            (FAMILY_IPV6, address) if address.len() == IPV6_LEN => {
                let mut octets = [0; IPV6_LEN];
                octets.copy_from_slice(address);
                IpAddr::V6(Ipv6Addr::from(octets))
            }
            _ => {
                return Err(format!(
                    "an inet has family {family} and an address of {} bytes",
                    address.len()
                ))
            }
        };

        Ok(Self {
            address,
            netmask_bits,
        })
    }

    /// The inet whose address is written as text, such as '192.168.1.5'.
    pub(crate) fn from_text(address: &str, netmask_bits: u8) -> Result<Self, String> {
        let address = address
            .parse()
            .map_err(|_| format!("{address:?} is not an IP address"))?;
        Ok(Self {
            address,
            netmask_bits,
        })
    }

    /// The size of the inet in its binary format.
    pub(crate) fn encoded_size(&self) -> usize {
        HEADER_SIZE
            + match self.address {
                IpAddr::V4(_) => IPV4_LEN,
                IpAddr::V6(_) => IPV6_LEN,
            }
    }

    /// Writes the inet in its binary format, flagged as a cidr or not.
    pub(crate) fn encode(&self, is_cidr: bool, buf: &mut BytesMut) {
        let (family, octets): (u8, &[u8]) = match &self.address {
            IpAddr::V4(address) => (FAMILY_IPV4, &address.octets()),
            IpAddr::V6(address) => (FAMILY_IPV6, &address.octets()),
        };
        buf.put_u8(family);
        buf.put_u8(self.netmask_bits);
        buf.put_u8(u8::from(is_cidr));
        buf.put_u8(octets.len() as u8);
        buf.put_slice(octets);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipv4_round_trips() {
        // '192.168.1.5/24' as Postgres sends it.
        let bytes = [2, 24, 0, 4, 192, 168, 1, 5];
        let inet = PgInet::decode(&bytes).unwrap();
        assert_eq!(inet, PgInet::from_text("192.168.1.5", 24).unwrap());

        let mut buf = BytesMut::new();
        inet.encode(false, &mut buf);
        assert_eq!(&buf[..], &bytes[..]);
        assert_eq!(inet.encoded_size(), bytes.len());
    }

    #[test]
    fn ipv6_round_trips_as_cidr() {
        let inet = PgInet::from_text("2001:db8::", 32).unwrap();
        let mut buf = BytesMut::new();
        inet.encode(true, &mut buf);
        assert_eq!(&buf[..4], &[3, 32, 1, 16]);
        assert_eq!(PgInet::decode(&buf).unwrap(), inet);
    }

    #[test]
    fn a_mismatched_address_length_is_an_error() {
        assert!(PgInet::decode(&[2, 32, 0, 4, 10, 0, 0]).is_err());
        assert!(PgInet::decode(&[3, 32, 0, 4, 10, 0, 0, 1]).is_err());
    }
}
