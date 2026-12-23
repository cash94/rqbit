//! BEP 55: ut_holepunch. Two peers behind NATs reach each other through a third one
//! both are connected to: the initiator sends it a rendezvous naming the target, it
//! sends both a connect naming the other, and both dial over uTP at once.

use std::io::Write;
use std::net::{IpAddr, SocketAddr};

use crate::{DoubleBufHelper, MessageDeserializeError, SerializeError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolepunchKind {
    /// Introduce me to the peer at `addr`.
    Rendezvous,
    /// Dial the peer at `addr` now, over uTP.
    Connect,
    /// The rendezvous with `addr` can't be: see the `ERR_` constants.
    Error(u32),
}

pub const ERR_NOT_CONNECTED: u32 = 2;
pub const ERR_NO_SUPPORT: u32 = 3;
pub const ERR_NO_SELF: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtHolepunch {
    pub kind: HolepunchKind,
    pub addr: SocketAddr,
}

impl UtHolepunch {
    pub(crate) fn serialize(&self, out: &mut impl Write) -> Result<(), SerializeError> {
        let (kind, err) = match self.kind {
            HolepunchKind::Rendezvous => (0u8, None),
            HolepunchKind::Connect => (1, None),
            HolepunchKind::Error(e) => (2, Some(e)),
        };
        match self.addr.ip() {
            IpAddr::V4(ip) => {
                out.write_all(&[kind, 0])?;
                out.write_all(&ip.octets())?;
            }
            IpAddr::V6(ip) => {
                out.write_all(&[kind, 1])?;
                out.write_all(&ip.octets())?;
            }
        }
        out.write_all(&self.addr.port().to_be_bytes())?;
        if let Some(e) = err {
            out.write_all(&e.to_be_bytes())?;
        }
        Ok(())
    }

    pub(crate) fn deserialize(buf: DoubleBufHelper<'_>) -> Result<Self, MessageDeserializeError> {
        let b = buf
            .get_contiguous(buf.len())
            .ok_or(MessageDeserializeError::NeedContiguous)?;
        Self::parse(b).ok_or(MessageDeserializeError::InvalidHolepunch)
    }

    fn parse(b: &[u8]) -> Option<Self> {
        let (head, rest) = b.split_at_checked(2)?;
        let (ip, rest) = match head[1] {
            0 => {
                let (ip, rest) = rest.split_first_chunk::<4>()?;
                (IpAddr::from(*ip), rest)
            }
            1 => {
                let (ip, rest) = rest.split_first_chunk::<16>()?;
                (IpAddr::from(*ip), rest)
            }
            _ => return None,
        };
        let (port, rest) = rest.split_first_chunk::<2>()?;
        let kind = match head[0] {
            0 => HolepunchKind::Rendezvous,
            1 => HolepunchKind::Connect,
            2 => HolepunchKind::Error(u32::from_be_bytes(*rest.first_chunk::<4>()?)),
            _ => return None,
        };
        Some(Self {
            kind,
            addr: SocketAddr::new(ip, u16::from_be_bytes(*port)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for kind in [
            HolepunchKind::Rendezvous,
            HolepunchKind::Connect,
            HolepunchKind::Error(ERR_NO_SUPPORT),
        ] {
            for addr in ["1.2.3.4:5678", "[2001:db8::1]:80"] {
                let m = UtHolepunch {
                    kind,
                    addr: addr.parse().unwrap(),
                };
                let mut out = Vec::new();
                m.serialize(&mut out).unwrap();
                assert_eq!(
                    UtHolepunch::deserialize(DoubleBufHelper::new(&out, &[])).unwrap(),
                    m
                );
                assert!(
                    UtHolepunch::deserialize(DoubleBufHelper::new(&out[..out.len() - 1], &[]))
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn wire_format() {
        let mut out = Vec::new();
        UtHolepunch {
            kind: HolepunchKind::Connect,
            addr: "1.2.3.4:258".parse().unwrap(),
        }
        .serialize(&mut out)
        .unwrap();
        assert_eq!(out, [1, 0, 1, 2, 3, 4, 1, 2]);
    }
}
