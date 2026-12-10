//! The gateway's view of the moderation topic: which chat messages are hidden
//! and which names are banned. Built by replaying the topic from its first
//! offset, so a restarted gateway (or a tab that joins later) sees the same
//! moderated chat.
//!
//! Bans are by name only. With no login a banned user can pick another name;
//! banning addresses too would also lock out everyone behind the same router
//! (a campus or café network).

use std::collections::HashSet;
use std::sync::Mutex;

use serde_json::Value;
use tokio::sync::broadcast;

/// A change every open tab may need to show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Update {
    /// The message at `partition`/`offset` of the chat topic is hidden.
    Hide {
        /// Its partition.
        partition: i32,
        /// Its offset.
        offset: i64,
    },
    /// `user` is banned.
    Ban {
        /// The banned name.
        user: String,
        /// The room of the message that got them banned.
        room: String,
    },
}

#[derive(Debug, Default)]
struct State {
    hidden: HashSet<(i32, i64)>,
    banned: HashSet<String>,
}

/// Hidden messages and bans, shared by every connection.
#[derive(Debug)]
pub struct Moderation {
    chat_topic: String,
    state: Mutex<State>,
    updates: broadcast::Sender<Update>,
}

impl Moderation {
    /// An empty view for events about `chat_topic`.
    pub fn new(chat_topic: impl Into<String>) -> Self {
        Self {
            chat_topic: chat_topic.into(),
            state: Mutex::new(State::default()),
            updates: broadcast::channel(1024).0,
        }
    }

    /// Live updates from now on.
    pub fn subscribe(&self) -> broadcast::Receiver<Update> {
        self.updates.subscribe()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        // A panic while holding the lock leaves plain sets behind; keep using them.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// True if the chat message at `partition`/`offset` is hidden.
    pub fn is_hidden(&self, partition: i32, offset: i64) -> bool {
        self.state().hidden.contains(&(partition, offset))
    }

    /// True if `user` is banned.
    pub fn is_banned(&self, user: &str) -> bool {
        self.state().banned.contains(user)
    }

    /// Applies one moderation event (a JSON value written by `mk-moderator`)
    /// and tells the open tabs. Returns the update, or `None` for an event
    /// that is malformed, about another topic, or already applied.
    pub fn apply(&self, event: &[u8]) -> Option<Update> {
        let v: Value = serde_json::from_slice(event).ok()?;
        if v["topic"].as_str()? != self.chat_topic {
            return None;
        }
        let update = {
            let mut state = self.state();
            match v["action"].as_str()? {
                "hide" => {
                    let partition = i32::try_from(v["partition"].as_i64()?).ok()?;
                    let offset = v["offset"].as_i64()?;
                    state
                        .hidden
                        .insert((partition, offset))
                        .then_some(Update::Hide { partition, offset })
                }
                "ban" => {
                    let user = v["user"].as_str()?.to_owned();
                    state.banned.insert(user.clone()).then(|| Update::Ban {
                        user,
                        room: v["room"].as_str().unwrap_or_default().to_owned(),
                    })
                }
                _ => None,
            }
        }?;
        // No tab listening is fine.
        let _ = self.updates.send(update.clone());
        Some(update)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hide_marks_one_message_once() {
        let m = Moderation::new("chat");
        let event =
            br#"{"action":"hide","topic":"chat","partition":2,"offset":7,"room":"r","user":"bob"}"#;
        assert_eq!(
            m.apply(event),
            Some(Update::Hide {
                partition: 2,
                offset: 7
            })
        );
        assert!(m.is_hidden(2, 7));
        assert!(!m.is_hidden(2, 8));
        assert_eq!(m.apply(event), None, "applying twice changes nothing");
    }

    #[test]
    fn ban_is_by_name_only() {
        let m = Moderation::new("chat");
        let event =
            br#"{"action":"ban","topic":"chat","partition":2,"offset":9,"room":"r","user":"bob"}"#;
        assert_eq!(
            m.apply(event),
            Some(Update::Ban {
                user: "bob".into(),
                room: "r".into()
            })
        );
        assert!(m.is_banned("bob"));
        assert!(!m.is_banned("bobby"));
        assert!(!m.is_banned("amy"));
        assert_eq!(m.apply(event), None, "banning twice changes nothing");
    }

    #[test]
    fn ignores_other_topics_and_junk() {
        let m = Moderation::new("chat");
        assert_eq!(
            m.apply(br#"{"action":"hide","topic":"other","partition":0,"offset":1}"#),
            None
        );
        assert_eq!(m.apply(b"not json"), None);
        assert_eq!(
            m.apply(br#"{"action":"shout","topic":"chat","partition":0,"offset":1}"#),
            None
        );
        assert!(!m.is_hidden(0, 1));
    }
}
