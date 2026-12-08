//! Framing (contract section 1).
//!
//! ```text
//! frame = length:u32  payload[length]
//! ```
//!
//! `length` is big-endian and counts the payload only. A frame above
//! [`MAX_FRAME_LEN`] is a protocol error: the codec returns an error and the
//! receiver closes the connection.

use tokio_util::codec::LengthDelimitedCodec;

/// Largest payload a frame may carry: 16 MiB.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Builds the codec that splits a TCP stream into frames and writes frames back.
///
/// Wrap a socket with `tokio_util::codec::Framed::new(stream, frame_codec())`.
/// Decoding yields each payload without its length prefix; encoding a payload
/// prepends it. Both directions fail on a payload above [`MAX_FRAME_LEN`].
pub fn frame_codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .big_endian()
        .length_field_length(4)
        .length_adjustment(0)
        .max_frame_length(MAX_FRAME_LEN)
        .new_codec()
}

#[cfg(test)]
mod tests {
    use bytes::{BufMut, Bytes, BytesMut};
    use tokio_util::codec::{Decoder, Encoder};

    use super::*;

    #[test]
    fn encodes_big_endian_length_without_itself() {
        let mut out = BytesMut::new();
        frame_codec()
            .encode(Bytes::from_static(b"abc"), &mut out)
            .unwrap();
        assert_eq!(&out[..], &[0, 0, 0, 3, b'a', b'b', b'c']);
    }

    #[test]
    fn decodes_frames_split_across_reads() {
        let mut codec = frame_codec();
        let mut buf = BytesMut::from(&[0, 0, 0, 2, b'h'][..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        buf.put_u8(b'i');
        buf.put_slice(&[0, 0, 0, 0]);
        assert_eq!(&codec.decode(&mut buf).unwrap().unwrap()[..], b"hi");
        assert_eq!(&codec.decode(&mut buf).unwrap().unwrap()[..], b"");
        assert!(buf.is_empty());
    }

    #[test]
    fn rejects_incoming_frame_over_max() {
        let len = u32::try_from(MAX_FRAME_LEN + 1).unwrap();
        let mut buf = BytesMut::from(&len.to_be_bytes()[..]);
        assert!(frame_codec().decode(&mut buf).is_err());
    }

    #[test]
    fn accepts_frame_of_exactly_max() {
        let len = u32::try_from(MAX_FRAME_LEN).unwrap();
        let mut buf = BytesMut::with_capacity(4 + MAX_FRAME_LEN);
        buf.put_u32(len);
        buf.put_bytes(0, MAX_FRAME_LEN);
        let frame = frame_codec().decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame.len(), MAX_FRAME_LEN);
    }

    #[test]
    fn refuses_to_send_frame_over_max() {
        let payload = Bytes::from(vec![0u8; MAX_FRAME_LEN + 1]);
        let mut out = BytesMut::new();
        assert!(frame_codec().encode(payload, &mut out).is_err());
        assert!(out.is_empty());
    }
}
