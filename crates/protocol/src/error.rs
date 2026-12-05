//! Errors raised while encoding or decoding wire data.

use std::fmt;

use crate::header::ApiKey;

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
    /// A message's `size` field (`crc32` .. `value`) would exceed `i32::MAX`.
    MessageTooLarge {
        /// The size the message would need, in bytes.
        size: usize,
    },
    /// A frame payload would exceed [`crate::frame::MAX_FRAME_LEN`].
    FrameTooLarge {
        /// The payload length the frame would need, in bytes.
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
            Self::MessageTooLarge { size } => {
                write!(f, "message of {size} bytes exceeds the i32 size limit")
            }
            Self::FrameTooLarge { len } => {
                write!(f, "frame payload of {len} bytes exceeds the frame limit")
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
    /// A `bytes` length is below `-1`, or is `-1` (null) in a field that is
    /// not nullable, such as a message set.
    InvalidBytesLength(i32),
    /// A request header names an `api_key` this protocol does not define.
    UnknownApiKey(u16),
    /// A request header names a version of its API this protocol does not
    /// define (every API is v0 for now).
    UnsupportedVersion {
        /// The API the request calls.
        api_key: ApiKey,
        /// The version it asked for.
        version: u16,
    },
    /// Bytes are left in a frame after its body was read.
    TrailingBytes {
        /// How many bytes were left.
        len: usize,
    },
    /// A message's `size` is below the 22-byte minimum, or does not match
    /// the fields inside it.
    InvalidMessageSize(i32),
    /// A message's stored CRC does not match its contents.
    CrcMismatch {
        /// CRC read from the `crc32` field.
        stored: u32,
        /// CRC computed over `magic` .. `value`.
        computed: u32,
    },
    /// A message's `magic` byte names a format this protocol does not know.
    UnsupportedMagic(u8),
    /// A message's `attributes` byte is not 0 (no attribute is defined yet).
    UnsupportedAttributes(u8),
    /// A produced message set ends in a partial message.
    PartialMessage {
        /// Bytes left over after the last whole message.
        len: usize,
    },
}

impl DecodeError {
    /// Whether this error means a message itself is bad, which a broker
    /// answers with error code 2, CORRUPT_MESSAGE (contract section 9).
    pub fn is_corrupt_message(&self) -> bool {
        matches!(
            self,
            Self::InvalidMessageSize(_)
                | Self::CrcMismatch { .. }
                | Self::UnsupportedMagic(_)
                | Self::UnsupportedAttributes(_)
                | Self::PartialMessage { .. }
        )
    }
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
            Self::UnsupportedVersion { api_key, version } => {
                write!(f, "unsupported version {version} of {api_key:?}")
            }
            Self::TrailingBytes { len } => write!(f, "{len} unread bytes after the body"),
            Self::InvalidMessageSize(size) => write!(f, "invalid message size {size}"),
            Self::CrcMismatch { stored, computed } => write!(
                f,
                "message CRC mismatch: stored {stored:#010x}, computed {computed:#010x}"
            ),
            Self::UnsupportedMagic(magic) => write!(f, "unsupported message magic {magic}"),
            Self::UnsupportedAttributes(attrs) => {
                write!(f, "unsupported message attributes {attrs:#04x}")
            }
            Self::PartialMessage { len } => {
                write!(f, "message set ends in a partial message of {len} bytes")
            }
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

    #[test]
    fn only_message_errors_are_corrupt_message() {
        assert!(DecodeError::UnsupportedMagic(1).is_corrupt_message());
        assert!(
            DecodeError::CrcMismatch {
                stored: 1,
                computed: 2
            }
            .is_corrupt_message()
        );
        assert!(!DecodeError::InvalidUtf8.is_corrupt_message());
        assert!(!DecodeError::UnknownApiKey(9).is_corrupt_message());
    }
}
