//! What a chat message is on the log, and which partition holds a room.
//!
//! A message is a record with key = room and value = `user: text`, the same
//! `room1:hello` shape `mk produce --key-separator :` sends (PLAN §1), so
//! `mk consume` and `apps/stats` read chat traffic as-is. Every message of a
//! room has the same key, so it lands on one partition and keeps its order
//! (Kafka paper: order within a partition; D7).

use bytes::Bytes;

/// Separator between the user and the text in a message value.
pub const SEPARATOR: &str = ": ";

/// Longest room or user name, in bytes.
pub const MAX_NAME_LEN: usize = 32;

/// One chat line read from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatLine {
    /// Who wrote it; empty if the value had no `user: ` part (e.g. sent with
    /// plain `mk produce`).
    pub user: String,
    /// What they wrote.
    pub text: String,
}

/// Checks a room or user name: 1 to [`MAX_NAME_LEN`] bytes of letters,
/// digits, `-`, `_` or `.`. Names never contain `:`, so `room:text` and
/// `user: text` split unambiguously.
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
            "{what} name {name:?} must be 1 to {MAX_NAME_LEN} letters, digits, '-', '_' or '.'"
        ))
    }
}

/// The record value for `text` written by `user`.
pub fn encode(user: &str, text: &str) -> String {
    format!("{user}{SEPARATOR}{text}")
}

/// The chat line in a record, if its key is `room`. Bytes that are not UTF-8
/// are replaced, so a stray binary record still shows.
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

/// The partition holding `room`, among a topic's partition ids: CRC32 of the
/// room mod the partition count, indexing the ids in sorted order, exactly as
/// the producer picks a partition for a key (D7). `None` if there are none.
pub fn room_partition(room: &str, ids: &[i32]) -> Option<i32> {
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    // u32 -> usize is lossless on the 32- and 64-bit targets we build for.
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
        for bad in ["", "a b", "a:b", "café", &"x".repeat(MAX_NAME_LEN + 1)] {
            assert!(check_name("room", bad).is_err(), "{bad:?}");
        }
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
    fn other_rooms_and_unkeyed_records_are_skipped() {
        let value = b("bob: hello");
        assert_eq!(decode("room1", Some(&b("room2")), Some(&value)), None);
        assert_eq!(decode("room1", None, Some(&value)), None);
    }

    #[test]
    fn plain_values_show_without_a_user() {
        // e.g. `echo room1:hello | mk produce chat --key-separator :`
        let line = decode("room1", Some(&b("room1")), Some(&b("hello"))).unwrap();
        assert_eq!((line.user.as_str(), line.text.as_str()), ("", "hello"));
        let line = decode("room1", Some(&b("room1")), None).unwrap();
        assert_eq!(line.text, "");
        let line = decode("room1", Some(&b("room1")), Some(&b("a b: c"))).unwrap();
        assert_eq!((line.user.as_str(), line.text.as_str()), ("", "a b: c"));
    }

    #[test]
    fn room_partition_is_crc32_mod_count_over_sorted_ids() {
        let ids = [5, 3, 0, 1, 2, 4];
        let expected = (crc32fast::hash(b"room1") % 6) as i32;
        assert_eq!(room_partition("room1", &ids), Some(expected));
        assert_eq!(room_partition("room1", &[]), None);
        assert_eq!(room_partition("anything", &[7]), Some(7));
    }
}
