//! The chat's message format, the same as `mk-chat` (apps/chat-tui), so
//! browser and terminal clients share rooms: the key is the room, the value is
//! `"<user>: <text>"`, and a room lives on one partition (D7).

use bytes::Bytes;

/// Between the user name and the text in a message's value.
pub const SEPARATOR: &str = ": ";

/// Longest user or room name, in bytes.
pub const MAX_NAME_LEN: usize = 32;

/// Longest message text, in characters.
pub const MAX_TEXT_CHARS: usize = 500;

/// One chat message read back from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatLine {
    /// Who wrote it; empty if the value had no valid `"<user>: "` prefix.
    pub user: String,
    /// What they wrote.
    pub text: String,
}

/// Checks a user or room name: 1 to [`MAX_NAME_LEN`] letters, digits, `-`,
/// `_` or `.`. `what` names the field in the error.
pub fn check_name(what: &str, name: &str) -> Result<(), String> {
    let ok = !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(format!(
            "{what} name must be 1 to {MAX_NAME_LEN} letters, digits, '-', '_' or '.'"
        ))
    }
}

/// Cleans text typed in the browser: control characters (newlines included)
/// become spaces, the ends are trimmed and the rest is cut to
/// [`MAX_TEXT_CHARS`]. `None` if nothing is left.
pub fn clean_text(text: &str) -> Option<String> {
    let spaced: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed: String = spaced.trim().chars().take(MAX_TEXT_CHARS).collect();
    let trimmed = trimmed.trim_end();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// The value of a message from `user`.
pub fn encode(user: &str, text: &str) -> String {
    format!("{user}{SEPARATOR}{text}")
}

/// Reads a message of `room`. `None` if its key is another room (rooms share
/// partitions).
pub fn decode(room: &str, key: Option<&Bytes>, value: Option<&Bytes>) -> Option<ChatLine> {
    if key.map(|k| k.as_ref()) != Some(room.as_bytes()) {
        return None;
    }
    let value = value.map_or_else(String::new, |v| String::from_utf8_lossy(v).into_owned());
    Some(match value.split_once(SEPARATOR) {
        Some((user, text)) if check_name("user", user).is_ok() => ChatLine {
            user: user.to_owned(),
            text: text.to_owned(),
        },
        _ => ChatLine {
            user: String::new(),
            text: value,
        },
    })
}

/// The partition holding `room`: CRC32 of the key mod the partition count
/// (D7), over the ids sorted, as the producer picks it. `None` if `ids` is
/// empty.
pub fn room_partition(room: &str, ids: &[i32]) -> Option<i32> {
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    let index = (crc32fast::hash(room.as_bytes()) as usize).checked_rem(sorted.len())?;
    sorted.get(index).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    #[test]
    fn names() {
        for good in [
            "room1",
            "alice",
            "a",
            "dev-ops_2.0",
            &"x".repeat(MAX_NAME_LEN),
        ] {
            assert_eq!(check_name("room", good), Ok(()), "{good:?}");
        }
        for bad in [
            "",
            "a b",
            "a:b",
            "café",
            "<b>",
            &"x".repeat(MAX_NAME_LEN + 1),
        ] {
            assert!(check_name("room", bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn text_is_cleaned() {
        assert_eq!(clean_text("  hi\nthere\t "), Some("hi there".into()));
        assert_eq!(clean_text(" \n\r "), None);
        assert_eq!(clean_text(""), None);
        let long = "é".repeat(MAX_TEXT_CHARS + 10);
        assert_eq!(
            clean_text(&long).map(|t| t.chars().count()),
            Some(MAX_TEXT_CHARS)
        );
    }

    #[test]
    fn encode_then_decode() {
        let value = Bytes::from(encode("alice", "hi: there"));
        assert_eq!(
            decode("room1", Some(&b("room1")), Some(&value)),
            Some(ChatLine {
                user: "alice".into(),
                text: "hi: there".into()
            })
        );
    }

    #[test]
    fn other_rooms_and_plain_values() {
        assert_eq!(decode("room1", Some(&b("room2")), Some(&b("a: b"))), None);
        assert_eq!(decode("room1", None, Some(&b("a: b"))), None);
        assert_eq!(
            decode("room1", Some(&b("room1")), Some(&b("hello"))),
            Some(ChatLine {
                user: String::new(),
                text: "hello".into()
            })
        );
    }

    #[test]
    fn partition_matches_the_producer() {
        // room1 hashes to partition 2 of 6, as `mk produce` and `mk-chat` place it.
        assert_eq!(room_partition("room1", &[5, 4, 3, 2, 1, 0]), Some(2));
        assert_eq!(room_partition("room1", &[]), None);
    }
}
