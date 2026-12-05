//! Errors raised while encoding or decoding wire data.

use std::fmt;

/// A value cannot be written because it does not fit its wire encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodeError {
    /// A `string` is longer than `u16::MAX` bytes.
    StringTooLong {
        /// Length of the string in bytes.
        len: usize,
    },
    /// A `bytes` value is longer than `i32::MAX` bytes.
    BytesTooLong {
        /// Length of the value in bytes.
        len: usize,
    },
    /// An `array` has more than `u32::MAX` elements.
    ArrayTooLong {
        /// Number of elements.
        len: usize,
    },
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StringTooLong { len } => {
                write!(f, "string of {len} bytes exceeds the u16 length limit")
            }
            Self::BytesTooLong { len } => {
                write!(f, "bytes of {len} bytes exceeds the i32 length limit")
            }
            Self::ArrayTooLong { len } => {
                write!(f, "array of {len} elements exceeds the u32 count limit")
            }
        }
    }
}

impl std::error::Error for EncodeError {}

/// Received bytes do not form a valid value.
///
/// Any decode error on a request or response header is a protocol error:
/// the receiver closes the connection (contract section 9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// The buffer ended before the value did.
    UnexpectedEof {
        /// Bytes the value still needed.
        needed: usize,
        /// Bytes that were left in the buffer.
        remaining: usize,
    },
    /// A `string` is not valid UTF-8.
    InvalidUtf8,
    /// A `bytes` length is negative but not `-1` (null).
    InvalidBytesLength(i32),
    /// A request header names an `api_key` this protocol does not define.
    UnknownApiKey(u16),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof { needed, remaining } => {
                write!(
                    f,
                    "unexpected end of buffer: needed {needed} bytes, {remaining} left"
                )
            }
            Self::InvalidUtf8 => write!(f, "string is not valid UTF-8"),
            Self::InvalidBytesLength(len) => write!(f, "invalid bytes length {len}"),
            Self::UnknownApiKey(key) => write!(f, "unknown api_key {key}"),
        }
    }
}

impl std::error::Error for DecodeError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_error_display_names_the_length() {
        let msg = EncodeError::StringTooLong { len: 70_000 }.to_string();
        assert!(msg.contains("70000"));
    }

    #[test]
    fn decode_error_display_names_the_shortfall() {
        let msg = DecodeError::UnexpectedEof {
            needed: 4,
            remaining: 1,
        }
        .to_string();
        assert!(msg.contains('4') && msg.contains('1'));
    }
}
