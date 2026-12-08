//! Request and response bodies, one module per API (contract sections 5–8
//! and 11).
//!
//! Each body has `encode` and `decode`. A body comes after its header in the
//! same frame; see [`crate::header`].

pub mod create_topic;
pub mod fetch;
pub mod list_offsets;
pub mod metadata;
pub mod produce;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::{DecodeError, EncodeError};
use crate::primitive::{get_bytes, get_i32, put_bytes};

/// Writes a message set field: a non-nullable `bytes`.
pub(crate) fn put_message_set(buf: &mut impl BufMut, set: &[u8]) -> Result<(), EncodeError> {
    put_bytes(buf, Some(set))
}

/// Reads a message set field; null is invalid.
pub(crate) fn get_message_set(buf: &mut impl Buf) -> Result<Bytes, DecodeError> {
    get_bytes(buf)?.ok_or(DecodeError::InvalidBytesLength(-1))
}

/// Reads a message set field as a mutable view into `buf`, without copying.
pub(crate) fn get_message_set_mut(buf: &mut BytesMut) -> Result<BytesMut, DecodeError> {
    let len = get_i32(buf)?;
    let len = usize::try_from(len).map_err(|_| DecodeError::InvalidBytesLength(len))?;
    if buf.len() < len {
        return Err(DecodeError::UnexpectedEof {
            needed: len,
            remaining: buf.len(),
        });
    }
    Ok(buf.split_to(len))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_set_field_round_trips_both_ways() {
        let mut buf = BytesMut::new();
        put_message_set(&mut buf, b"set").unwrap();
        put_message_set(&mut buf, b"set").unwrap();
        assert_eq!(&get_message_set(&mut buf).unwrap()[..], b"set");
        assert_eq!(&get_message_set_mut(&mut buf).unwrap()[..], b"set");
        assert!(buf.is_empty());
    }

    #[test]
    fn null_message_set_is_invalid() {
        let null = (-1i32).to_be_bytes();
        assert_eq!(
            get_message_set(&mut Bytes::copy_from_slice(&null)),
            Err(DecodeError::InvalidBytesLength(-1))
        );
        assert_eq!(
            get_message_set_mut(&mut BytesMut::from(&null[..])),
            Err(DecodeError::InvalidBytesLength(-1))
        );
    }

    #[test]
    fn truncated_mutable_message_set_is_eof() {
        let mut buf = BytesMut::from(&[0, 0, 0, 9, 1, 2][..]);
        assert!(matches!(
            get_message_set_mut(&mut buf),
            Err(DecodeError::UnexpectedEof { needed: 9, .. })
        ));
    }
}
