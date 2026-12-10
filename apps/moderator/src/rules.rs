//! What counts as a bad message, strikes per user, and the events the
//! moderator writes. No I/O.

use std::collections::{HashMap, HashSet};

use serde_json::json;

/// Words removed when no `MOD_WORDS` is set: profanity with its common forms,
/// and racial slurs. Matching is whole-word, so each form is listed. `badword`
/// is there so the feature can be shown without swearing.
pub const DEFAULT_WORDS: &str = concat!(
    "badword,",
    "fuck,fucks,fucked,fucker,fuckers,fucking,fuckin,motherfucker,motherfuckers,",
    "shit,shits,shitty,shitting,bullshit,",
    "bitch,bitches,bitching,",
    "asshole,assholes,",
    "bastard,bastards,",
    "cunt,cunts,",
    "dick,dicks,dickhead,dickheads,",
    "slut,sluts,",
    "whore,whores,",
    "nigga,niggas,nigger,niggers,",
    "chink,chinks",
);

/// Bad messages before a ban, when no `MOD_STRIKES` is set.
pub const DEFAULT_STRIKES: u32 = 3;

/// The word list and the strike limit.
#[derive(Debug, Clone)]
pub struct Rules {
    words: HashSet<String>,
    /// Bad messages that get a user banned.
    pub strikes: u32,
}

impl Rules {
    /// Rules from a comma-separated word list (case is ignored).
    pub fn new(words: &str, strikes: u32) -> Self {
        Self {
            words: words
                .split(',')
                .map(|w| w.trim().to_lowercase())
                .filter(|w| !w.is_empty())
                .collect(),
            strikes: strikes.max(1),
        }
    }

    /// Rules from `MOD_WORDS` and `MOD_STRIKES`, or the defaults.
    pub fn from_env() -> Result<Self, String> {
        let words = std::env::var("MOD_WORDS")
            .ok()
            .filter(|w| !w.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_WORDS.to_owned());
        let strikes = match std::env::var("MOD_STRIKES") {
            Ok(s) if !s.trim().is_empty() => s
                .trim()
                .parse()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("MOD_STRIKES must be a whole number > 0, got {s:?}"))?,
            _ => DEFAULT_STRIKES,
        };
        Ok(Self::new(&words, strikes))
    }

    /// The first listed word in `text`, if any. Words are compared whole and
    /// lowercased, after undoing simple disguises (`sh1t`, `$hit`, `b.a.d`
    /// stays split, but `BADWORD!!` is caught).
    pub fn bad_word(&self, text: &str) -> Option<String> {
        let folded: String = text
            .chars()
            .map(|c| match c {
                '0' => 'o',
                '1' | '!' => 'i',
                '3' => 'e',
                '4' | '@' => 'a',
                '5' | '$' => 's',
                '7' => 't',
                c => c.to_ascii_lowercase(),
            })
            .collect();
        let found = folded
            .split(|c: char| !c.is_alphanumeric())
            .find(|w| self.words.contains(*w))
            .map(str::to_owned);
        // `!` folds to `i`, so "badword!" became "badwordi"; also try the
        // plain lowercase words.
        found.or_else(|| {
            text.to_lowercase()
                .split(|c: char| !c.is_alphanumeric())
                .find(|w| self.words.contains(*w))
                .map(str::to_owned)
        })
    }
}

/// Bad messages per user name.
#[derive(Debug, Default)]
pub struct Strikes {
    counts: HashMap<String, u32>,
}

impl Strikes {
    /// Adds one strike to `user`; returns their new total.
    pub fn add(&mut self, user: &str) -> u32 {
        let n = self.counts.entry(user.to_owned()).or_default();
        *n += 1;
        *n
    }
}

/// A chat message's room (its key) and its `"<user>: <text>"` value split
/// apart, as the chat apps write it. `None` if it has no key.
pub fn parse_chat(key: Option<&[u8]>, value: Option<&[u8]>) -> Option<(String, String, String)> {
    let room = String::from_utf8_lossy(key?).into_owned();
    let value = String::from_utf8_lossy(value.unwrap_or_default()).into_owned();
    let (user, text) = match value.split_once(": ") {
        Some((user, text)) => (user.to_owned(), text.to_owned()),
        None => (String::new(), value),
    };
    Some((room, user, text))
}

/// The event that hides one chat message.
pub fn hide_event(
    topic: &str,
    partition: i32,
    offset: i64,
    room: &str,
    user: &str,
    word: &str,
) -> String {
    json!({
        "action": "hide", "topic": topic, "partition": partition, "offset": offset,
        "room": room, "user": user, "word": word,
    })
    .to_string()
}

/// The event that bans the name `user`, naming the message that took them
/// over the limit.
pub fn ban_event(topic: &str, partition: i32, offset: i64, room: &str, user: &str) -> String {
    json!({
        "action": "ban", "topic": topic, "partition": partition, "offset": offset,
        "room": room, "user": user,
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_list_has_forms_and_slurs() {
        let rules = Rules::new(DEFAULT_WORDS, DEFAULT_STRIKES);
        for bad in [
            "what the fucking hell",
            "so shitty",
            "N1GGA",
            "you chink",
            "BullShit!",
        ] {
            assert!(rules.bad_word(bad).is_some(), "{bad:?}");
        }
        for fine in ["Dickens wrote this", "my country", "hello", "Scunthorpe"] {
            assert_eq!(rules.bad_word(fine), None, "{fine:?}");
        }
    }

    #[test]
    fn finds_listed_words_whole_and_disguised() {
        let rules = Rules::new("badword, Shit", 3);
        assert_eq!(
            rules.bad_word("this is a BADWORD!!"),
            Some("badword".into())
        );
        assert_eq!(rules.bad_word("oh sh1t"), Some("shit".into()));
        assert_eq!(rules.bad_word("oh $hit"), Some("shit".into()));
        assert_eq!(rules.bad_word("hello there"), None);
        assert_eq!(
            rules.bad_word("shitake is not shiitake"),
            None,
            "whole words only"
        );
    }

    #[test]
    fn strikes_count_per_user() {
        let mut s = Strikes::default();
        assert_eq!(s.add("bob"), 1);
        assert_eq!(s.add("bob"), 2);
        assert_eq!(s.add("amy"), 1);
    }

    #[test]
    fn strike_limit_is_at_least_one() {
        assert_eq!(Rules::new("x", 0).strikes, 1);
    }

    #[test]
    fn parses_chat_values() {
        assert_eq!(
            parse_chat(Some(b"room1"), Some(b"bob: hi: there")),
            Some(("room1".into(), "bob".into(), "hi: there".into()))
        );
        assert_eq!(
            parse_chat(Some(b"room1"), Some(b"plain")),
            Some(("room1".into(), String::new(), "plain".into()))
        );
        assert_eq!(parse_chat(None, Some(b"bob: hi")), None);
    }

    #[test]
    fn events_are_json() {
        let hide: serde_json::Value =
            serde_json::from_str(&hide_event("chat", 2, 7, "room1", "bob", "badword")).unwrap();
        assert_eq!(hide["action"], "hide");
        assert_eq!(hide["offset"], 7);
        let ban: serde_json::Value =
            serde_json::from_str(&ban_event("chat", 2, 9, "room1", "bob")).unwrap();
        assert_eq!(ban["action"], "ban");
        assert_eq!(ban["user"], "bob");
    }
}
