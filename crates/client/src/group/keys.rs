//! etcd key building and name checks for consumer groups (D9, D10,
//! etcd-keys.md §2, §5).

use super::error::GroupError;

/// Root of every Mini Kafka key in etcd (etcd-keys.md §2).
const ROOT: &str = "/mk";
/// Longest topic, group or `client_id` (D9).
const MAX_NAME_LEN: usize = 200;

/// Checks a group name or `client_id`: `[A-Za-z0-9._-]`, 1 to 200 characters,
/// not `.` or `..` (D9).
pub fn validate_name(name: &str) -> Result<(), GroupError> {
    check(name, |b| {
        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
    })
}

/// Checks a topic name: lowercase `[a-z0-9._-]`, 1 to 200 characters, not `.` or
/// `..` (D9).
pub fn validate_topic(topic: &str) -> Result<(), GroupError> {
    check(topic, |b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
    })
}

fn check(name: &str, allowed: impl Fn(u8) -> bool) -> Result<(), GroupError> {
    let ok = (1..=MAX_NAME_LEN).contains(&name.len())
        && name != "."
        && name != ".."
        && name.bytes().all(allowed);
    if ok {
        Ok(())
    } else {
        Err(GroupError::InvalidName)
    }
}

/// Builds a consumer id `<client_id>-<suffix as 16 hex digits>` (etcd-keys.md §5).
/// The caller passes a fresh random `suffix` once per process.
pub fn consumer_id(client_id: &str, suffix: u64) -> Result<String, GroupError> {
    validate_name(client_id)?;
    Ok(format!("{client_id}-{suffix:016x}"))
}

/// Builds the member key `/mk/groups/<group>/members/<consumer_id>`.
pub fn member_key(group: &str, consumer_id: &str) -> Result<String, GroupError> {
    validate_name(group)?;
    check_consumer_id(consumer_id)?;
    Ok(format!("{ROOT}/groups/{group}/members/{consumer_id}"))
}

/// Builds a member key's value: the subscribed topics, comma-separated.
pub fn member_value<S: AsRef<str>>(topics: &[S]) -> Result<String, GroupError> {
    for t in topics {
        validate_topic(t.as_ref())?;
    }
    let names: Vec<&str> = topics.iter().map(AsRef::as_ref).collect();
    Ok(names.join(","))
}

/// A consumer id is a valid `client_id` plus `-` and 16 hex digits, so it can be
/// longer than 200 characters but uses the same charset.
fn check_consumer_id(id: &str) -> Result<(), GroupError> {
    match id.rsplit_once('-') {
        Some((client_id, hex)) if hex.len() == 16 && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
            validate_name(client_id)
        }
        _ => Err(GroupError::InvalidName),
    }
}

/// The prefix of a group's member keys: `/mk/groups/<group>/members/`.
/// Ends in `/`, so it never matches another group whose name starts the same.
pub fn members_prefix(group: &str) -> Result<String, GroupError> {
    validate_name(group)?;
    Ok(format!("{ROOT}/groups/{group}/members/"))
}

/// The prefix of a topic's partition keys: `/mk/topics/<topic>/partitions/`.
pub fn partitions_prefix(topic: &str) -> Result<String, GroupError> {
    validate_topic(topic)?;
    Ok(format!("{ROOT}/topics/{topic}/partitions/"))
}

/// Parses the partition number from a key under `prefix` (from
/// `partitions_prefix`). Returns `None` unless the rest is a canonical decimal
/// `i32` >= 0 (`"7"`, not `"07"` or `"+7"`), so etcd's text order never matters.
pub fn parse_partition_key(prefix: &str, key: &str) -> Option<i32> {
    let p: i32 = key.strip_prefix(prefix)?.parse().ok()?;
    let canonical = p >= 0 && key.len() == prefix.len() + p.to_string().len();
    canonical.then_some(p)
}

/// Parses a member key under `prefix` (from `members_prefix`) and its value into
/// the consumer id and its subscribed topics. Returns `None` for an invalid
/// consumer id; invalid topic names in the value are skipped.
pub fn parse_member(prefix: &str, key: &str, value: &str) -> Option<(String, Vec<String>)> {
    let id = key.strip_prefix(prefix)?;
    check_consumer_id(id).ok()?;
    let topics = value
        .split(',')
        .filter(|t| validate_topic(t).is_ok())
        .map(str::to_owned)
        .collect();
    Some((id.to_owned(), topics))
}

/// The prefix of all of a group's owner keys: `/mk/groups/<group>/owners/`.
pub fn owners_prefix(group: &str) -> Result<String, GroupError> {
    validate_name(group)?;
    Ok(format!("{ROOT}/groups/{group}/owners/"))
}

/// Builds the owner key `/mk/groups/<group>/owners/<topic>/<partition>`
/// (etcd-keys.md §6). `partition` comes from a snapshot, so it is >= 0.
pub fn owner_key(group: &str, topic: &str, partition: i32) -> Result<String, GroupError> {
    validate_name(group)?;
    validate_topic(topic)?;
    Ok(format!("{ROOT}/groups/{group}/owners/{topic}/{partition}"))
}

/// Builds the committed-offset key `/mk/groups/<group>/offsets/<topic>/<partition>`
/// (etcd-keys.md §7).
pub fn offset_key(group: &str, topic: &str, partition: i32) -> Result<String, GroupError> {
    validate_name(group)?;
    validate_topic(topic)?;
    Ok(format!("{ROOT}/groups/{group}/offsets/{topic}/{partition}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_and_offset_keys_use_the_contract_layout() {
        assert_eq!(owners_prefix("stats").unwrap(), "/mk/groups/stats/owners/");
        assert_eq!(
            owner_key("stats", "chat", 10).unwrap(),
            "/mk/groups/stats/owners/chat/10"
        );
        assert_eq!(
            offset_key("stats", "chat", 2).unwrap(),
            "/mk/groups/stats/offsets/chat/2"
        );
        assert!(
            owner_key("stats", "chat", 0)
                .unwrap()
                .starts_with(&owners_prefix("stats").unwrap())
        );
    }

    #[test]
    fn owner_and_offset_keys_reject_bad_names() {
        assert!(invalid(owners_prefix("a/b")));
        assert!(invalid(owner_key("a/b", "chat", 0)));
        assert!(invalid(owner_key("stats", "Chat", 0)));
        assert!(invalid(offset_key("a/b", "chat", 0)));
        assert!(invalid(offset_key("stats", "Chat", 0)));
    }

    fn invalid(r: Result<impl std::fmt::Debug, GroupError>) -> bool {
        matches!(r, Err(GroupError::InvalidName))
    }

    #[test]
    fn names_accept_the_d9_charset() {
        assert!(validate_name("Stats.v2_a-b").is_ok());
        assert!(validate_name(&"a".repeat(200)).is_ok());
        assert!(validate_name("...").is_ok());
    }

    #[test]
    fn names_reject_empty_long_dots_and_other_bytes() {
        for bad in ["", ".", "..", "a/b", "a b", "a,b", "é", "a:b"] {
            assert!(invalid(validate_name(bad)), "{bad:?}");
        }
        assert!(invalid(validate_name(&"a".repeat(201))));
    }

    #[test]
    fn topics_are_lowercase_only() {
        assert!(validate_topic("chat-1.x_y").is_ok());
        for bad in ["Chat", "", ".", "..", "a/b", "a,b"] {
            assert!(invalid(validate_topic(bad)), "{bad:?}");
        }
        assert!(invalid(validate_topic(&"a".repeat(201))));
    }

    #[test]
    fn consumer_id_appends_sixteen_hex_digits() {
        assert_eq!(
            consumer_id("stats", 0xab).unwrap(),
            "stats-00000000000000ab"
        );
        assert_eq!(
            consumer_id("stats", u64::MAX).unwrap(),
            "stats-ffffffffffffffff"
        );
        assert!(invalid(consumer_id("bad/id", 1)));
    }

    #[test]
    fn member_key_uses_the_contract_layout() {
        let id = consumer_id("mk-consumer", 1).unwrap();
        assert_eq!(
            member_key("stats", &id).unwrap(),
            "/mk/groups/stats/members/mk-consumer-0000000000000001"
        );
    }

    #[test]
    fn member_key_accepts_a_200_char_client_id() {
        let id = consumer_id(&"c".repeat(200), 7).unwrap();
        assert!(member_key("g", &id).is_ok());
    }

    #[test]
    fn member_key_rejects_bad_group_or_id() {
        let id = consumer_id("c", 1).unwrap();
        assert!(invalid(member_key("a/b", &id)));
        assert!(invalid(member_key("g", "no-suffix")));
        assert!(invalid(member_key("g", "c-000000000000000g")));
        assert!(invalid(member_key("g", "a/b-0000000000000001")));
        assert!(invalid(member_key("g", "-0000000000000001")));
    }

    #[test]
    fn prefixes_end_in_a_slash() {
        assert_eq!(
            members_prefix("stats").unwrap(),
            "/mk/groups/stats/members/"
        );
        assert_eq!(
            partitions_prefix("chat").unwrap(),
            "/mk/topics/chat/partitions/"
        );
        assert!(invalid(members_prefix("a/b")));
        assert!(invalid(partitions_prefix("Chat")));
    }

    #[test]
    fn partition_keys_parse_as_numbers_and_sort_numerically() {
        let prefix = partitions_prefix("chat").unwrap();
        // etcd returns keys in byte order: "10" between "1" and "2".
        let mut parts: Vec<i32> = ["0", "1", "10", "2"]
            .iter()
            .filter_map(|p| parse_partition_key(&prefix, &format!("{prefix}{p}")))
            .collect();
        parts.sort_unstable();
        assert_eq!(parts, vec![0, 1, 2, 10]);
    }

    #[test]
    fn partition_keys_reject_non_canonical_numbers() {
        let prefix = partitions_prefix("chat").unwrap();
        for bad in ["", "07", "+7", "-1", "-0", "x", "1/2", "2147483648"] {
            let key = format!("{prefix}{bad}");
            assert_eq!(parse_partition_key(&prefix, &key), None, "{bad:?}");
        }
        assert_eq!(
            parse_partition_key(&prefix, "/mk/topics/chat2/partitions/1"),
            None
        );
        let max = format!("{prefix}{}", i32::MAX);
        assert_eq!(parse_partition_key(&prefix, &max), Some(i32::MAX));
    }

    #[test]
    fn member_keys_parse_into_id_and_topics() {
        let prefix = members_prefix("stats").unwrap();
        let id = consumer_id("c", 1).unwrap();
        let key = member_key("stats", &id).unwrap();
        assert_eq!(
            parse_member(&prefix, &key, "chat,Bad,,logs"),
            Some((id.clone(), vec!["chat".to_owned(), "logs".to_owned()]))
        );
        assert_eq!(parse_member(&prefix, &key, ""), Some((id, vec![])));
        assert_eq!(
            parse_member(&prefix, &format!("{prefix}no-id"), "chat"),
            None
        );
        assert_eq!(
            parse_member(&prefix, "/mk/groups/other/members/x", "chat"),
            None
        );
    }

    #[test]
    fn member_value_joins_topics_with_commas() {
        assert_eq!(member_value(&["chat", "logs"]).unwrap(), "chat,logs");
        assert_eq!(member_value::<&str>(&[]).unwrap(), "");
        assert!(invalid(member_value(&["chat", "Logs"])));
    }
}
