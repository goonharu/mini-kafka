//! Primitive wire types (contract section 2).
//!
//! All integers are big-endian. Writing a fixed-width integer cannot fail, so
//! encoders call [`BufMut`]'s own `put_i16`, `put_u32`, ... (big-endian by
//! default). Reading can run past the end of a frame, so this module offers
//! checked `get_*` functions that return [`DecodeError::UnexpectedEof`]
//! instead of panicking.
//!
//! | Type       | Encoding                                              |
//! |------------|-------------------------------------------------------|
//! | `string`   | `u16` length + UTF-8 bytes (not nullable)             |
//! | `bytes`    | `i32` length + raw bytes; `-1` = null, `0` = empty    |
//! | `array<T>` | `u32` count + `count` × `T` (not nullable)            |

use bytes::{Buf, BufMut, Bytes};

use crate::error::{DecodeError, EncodeError};

/// Fails with [`DecodeError::UnexpectedEof`] unless `buf` holds `needed` bytes.
fn ensure(buf: &impl Buf, needed: usize) -> Result<(), DecodeError> {
    let remaining = buf.remaining();
    if remaining < needed {
        return Err(DecodeError::UnexpectedEof { needed, remaining });
    }
    Ok(())
}

macro_rules! checked_get {
    ($(#[$doc:meta])* $name:ident, $ty:ty, $method:ident) => {
        $(#[$doc])*
        pub fn $name(buf: &mut impl Buf) -> Result<$ty, DecodeError> {
            ensure(buf, size_of::<$ty>())?;
            Ok(buf.$method())
        }
    };
}

checked_get!(
    /// Reads an `i8`.
    get_i8, i8, get_i8
);
checked_get!(
    /// Reads a `u8`.
    get_u8, u8, get_u8
);
checked_get!(
    /// Reads a big-endian `i16`.
    get_i16, i16, get_i16
);
checked_get!(
    /// Reads a big-endian `u16`.
    get_u16, u16, get_u16
);
checked_get!(
    /// Reads a big-endian `i32`.
    get_i32, i32, get_i32
);
checked_get!(
    /// Reads a big-endian `u32`.
    get_u32, u32, get_u32
);
checked_get!(
    /// Reads a big-endian `i64`.
    get_i64, i64, get_i64
);

/// Writes a `string`: `u16` length, then the UTF-8 bytes.
///
/// Writes nothing and fails if `s` is longer than `u16::MAX` bytes.
pub fn put_string(buf: &mut impl BufMut, s: &str) -> Result<(), EncodeError> {
    let len = u16::try_from(s.len()).map_err(|_| EncodeError::StringTooLong { len: s.len() })?;
    buf.put_u16(len);
    buf.put_slice(s.as_bytes());
    Ok(())
}

/// Reads a `string`: `u16` length, then that many UTF-8 bytes.
pub fn get_string(buf: &mut impl Buf) -> Result<String, DecodeError> {
    let len = usize::from(get_u16(buf)?);
    ensure(buf, len)?;
    let raw = buf.copy_to_bytes(len);
    std::str::from_utf8(&raw)
        .map(str::to_owned)
        .map_err(|_| DecodeError::InvalidUtf8)
}

/// Writes a `bytes`: `i32` length, then the raw bytes; `None` is written as length `-1`.
///
/// Writes nothing and fails if the value is longer than `i32::MAX` bytes.
pub fn put_bytes(buf: &mut impl BufMut, value: Option<&[u8]>) -> Result<(), EncodeError> {
    match value {
        None => buf.put_i32(-1),
        Some(v) => {
            let len =
                i32::try_from(v.len()).map_err(|_| EncodeError::BytesTooLong { len: v.len() })?;
            buf.put_i32(len);
            buf.put_slice(v);
        }
    }
    Ok(())
}

/// Reads a `bytes`: `i32` length, then the raw bytes; length `-1` reads as `None`.
///
/// When `buf` is a [`Bytes`], the result shares its memory instead of copying.
pub fn get_bytes(buf: &mut impl Buf) -> Result<Option<Bytes>, DecodeError> {
    let len = get_i32(buf)?;
    if len == -1 {
        return Ok(None);
    }
    let len = usize::try_from(len).map_err(|_| DecodeError::InvalidBytesLength(len))?;
    ensure(buf, len)?;
    Ok(Some(buf.copy_to_bytes(len)))
}

/// Writes an `array<T>`: `u32` count, then each item written by `put_item`.
///
/// Writes nothing and fails if there are more than `u32::MAX` items. If
/// `put_item` fails, the items before it stay written; callers discard the
/// buffer on error.
pub fn put_array<B: BufMut, T>(
    buf: &mut B,
    items: &[T],
    mut put_item: impl FnMut(&mut B, &T) -> Result<(), EncodeError>,
) -> Result<(), EncodeError> {
    let count =
        u32::try_from(items.len()).map_err(|_| EncodeError::ArrayTooLong { len: items.len() })?;
    buf.put_u32(count);
    for item in items {
        put_item(buf, item)?;
    }
    Ok(())
}

/// Reads an `array<T>`: `u32` count, then `count` items read by `get_item`.
pub fn get_array<B: Buf, T>(
    buf: &mut B,
    mut get_item: impl FnMut(&mut B) -> Result<T, DecodeError>,
) -> Result<Vec<T>, DecodeError> {
    let count = get_u32(buf)?;
    // Every element takes at least one byte, so a count above the bytes left
    // is a lie; capping the capacity stops a hostile count from allocating
    // gigabytes before the first element fails to decode.
    let count = usize::try_from(count).unwrap_or(usize::MAX);
    let mut items = Vec::with_capacity(count.min(buf.remaining()));
    for _ in 0..count {
        items.push(get_item(buf)?);
    }
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_ints_round_trip_big_endian() {
        let mut buf = Vec::new();
        buf.put_i8(-2);
        buf.put_u8(200);
        buf.put_i16(-300);
        buf.put_u16(60_000);
        buf.put_i32(-70_000);
        buf.put_u32(4_000_000_000);
        buf.put_i64(-5_000_000_000);
        assert_eq!(&buf[2..4], &(-300i16).to_be_bytes());

        let mut r = Bytes::from(buf);
        assert_eq!(get_i8(&mut r), Ok(-2));
        assert_eq!(get_u8(&mut r), Ok(200));
        assert_eq!(get_i16(&mut r), Ok(-300));
        assert_eq!(get_u16(&mut r), Ok(60_000));
        assert_eq!(get_i32(&mut r), Ok(-70_000));
        assert_eq!(get_u32(&mut r), Ok(4_000_000_000));
        assert_eq!(get_i64(&mut r), Ok(-5_000_000_000));
        assert!(!r.has_remaining());
    }

    #[test]
    fn fixed_int_on_short_buffer_is_eof_not_panic() {
        let mut r = Bytes::from_static(&[0, 0, 1]);
        assert_eq!(
            get_i32(&mut r),
            Err(DecodeError::UnexpectedEof {
                needed: 4,
                remaining: 3
            })
        );
        let mut empty = Bytes::new();
        assert!(get_i8(&mut empty).is_err());
        assert!(get_u8(&mut empty).is_err());
        assert!(get_i16(&mut empty).is_err());
        assert!(get_u16(&mut empty).is_err());
        assert!(get_u32(&mut empty).is_err());
        assert!(get_i64(&mut empty).is_err());
    }

    #[test]
    fn string_round_trip_and_layout() {
        let mut buf = Vec::new();
        put_string(&mut buf, "chat").unwrap();
        assert_eq!(buf, [0, 4, b'c', b'h', b'a', b't']);
        assert_eq!(get_string(&mut Bytes::from(buf)).unwrap(), "chat");
    }

    #[test]
    fn empty_string_round_trips() {
        let mut buf = Vec::new();
        put_string(&mut buf, "").unwrap();
        assert_eq!(buf, [0, 0]);
        assert_eq!(get_string(&mut Bytes::from(buf)).unwrap(), "");
    }

    #[test]
    fn string_too_long_writes_nothing() {
        let mut buf = Vec::new();
        let s = "x".repeat(usize::from(u16::MAX) + 1);
        assert_eq!(
            put_string(&mut buf, &s),
            Err(EncodeError::StringTooLong { len: 65_536 })
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn string_invalid_utf8_and_truncated() {
        let mut bad = Bytes::from_static(&[0, 1, 0xFF]);
        assert_eq!(get_string(&mut bad), Err(DecodeError::InvalidUtf8));
        let mut short = Bytes::from_static(&[0, 5, b'a']);
        assert!(matches!(
            get_string(&mut short),
            Err(DecodeError::UnexpectedEof { needed: 5, .. })
        ));
    }

    #[test]
    fn bytes_null_empty_and_value() {
        let mut buf = Vec::new();
        put_bytes(&mut buf, None).unwrap();
        put_bytes(&mut buf, Some(b"")).unwrap();
        put_bytes(&mut buf, Some(b"hi")).unwrap();
        assert_eq!(&buf[..4], &(-1i32).to_be_bytes());

        let mut r = Bytes::from(buf);
        assert_eq!(get_bytes(&mut r).unwrap(), None);
        assert_eq!(get_bytes(&mut r).unwrap(), Some(Bytes::new()));
        assert_eq!(get_bytes(&mut r).unwrap(), Some(Bytes::from_static(b"hi")));
        assert!(!r.has_remaining());
    }

    #[test]
    fn bytes_negative_length_other_than_null_is_rejected() {
        let mut r = Bytes::copy_from_slice(&(-2i32).to_be_bytes());
        assert_eq!(get_bytes(&mut r), Err(DecodeError::InvalidBytesLength(-2)));
    }

    #[test]
    fn bytes_from_bytes_shares_memory() {
        let mut buf = Vec::new();
        put_bytes(&mut buf, Some(b"payload")).unwrap();
        let src = Bytes::from(buf);
        let body_ptr = src[4..].as_ptr();
        let out = get_bytes(&mut src.clone()).unwrap().unwrap();
        assert_eq!(out.as_ptr(), body_ptr);
    }

    #[test]
    fn array_round_trip() {
        let topics = ["a".to_owned(), "chat".to_owned()];
        let mut buf = Vec::new();
        put_array(&mut buf, &topics, |b, t| put_string(b, t)).unwrap();
        assert_eq!(&buf[..4], &2u32.to_be_bytes());
        let got = get_array(&mut Bytes::from(buf), get_string).unwrap();
        assert_eq!(got, topics);
    }

    #[test]
    fn array_with_lying_count_fails_without_huge_allocation() {
        let mut r = Bytes::copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(
            get_array(&mut r, get_i32),
            Err(DecodeError::UnexpectedEof { .. })
        ));
    }

    #[test]
    fn put_array_stops_at_first_item_error() {
        let items = ["ok".to_owned(), "x".repeat(70_000)];
        let mut buf = Vec::new();
        assert!(put_array(&mut buf, &items, |b, s| put_string(b, s)).is_err());
    }
}
