//! The gateway's view of the moderation topic: which chat messages are hidden
//! and who is banned. Built by replaying the topic from its first offset, so a
//! restarted gateway (or a tab that joins later) sees the same moderated chat.
//!
//! The moderator only knows user names; the gateway also remembers which IP
//! address sent each message it produced, so a ban event naming a message
//! bans that address too (until the gateway restarts: addresses are never
//! written to the log).

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::IpAddr;
use std::sync::Mutex;

use serde_json::Value;
use tokio::sync::broadcast;

/// Messages whose sender address is remembered; the oldest go first.
const MAX_ORIGINS: usize = 100_000;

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
    /// `user` is banned, and `ip` too if the gateway knew it.
    Ban {
        /// The banned name.
        user: String,
        /// The room of the message that got them banned.
        room: String,
        /// The sender's address, if this gateway produced that message.
        ip: Option<IpAddr>,
    },
}

#[derive(Debug, Default)]
struct State {
    hidden: HashSet<(i32, i64)>,
    banned_users: HashSet<String>,
    banned_ips: HashSet<IpAddr>,
    origin_order: VecDeque<(i32, i64)>,
    origins: HashMap<(i32, i64), IpAddr>,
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

    /// True if `user` or `ip` is banned.
    pub fn is_banned(&self, user: &str, ip: IpAddr) -> bool {
        let state = self.state();
        state.banned_users.contains(user) || state.banned_ips.contains(&ip)
    }

    /// Remembers that `ip` sent the chat message at `partition`/`offset`.
    pub fn remember(&self, partition: i32, offset: i64, ip: IpAddr) {
        let mut state = self.state();
        if state.origins.insert((partition, offset), ip).is_none() {
            state.origin_order.push_back((partition, offset));
        }
        while state.origin_order.len() > MAX_ORIGINS {
            if let Some(old) = state.origin_order.pop_front() {
                state.origins.remove(&old);
            }
        }
    }

    /// Applies one moderation event (a JSON value written by `mk-moderator`)
    /// and tells the open tabs. Returns the update, or `None` for an event
    /// that is malformed, about another topic, or already applied.
    pub fn apply(&self, event: &[u8]) -> Option<Update> {
        let v: Value = serde_json::from_slice(event).ok()?;
        if v["topic"].as_str()? != self.chat_topic {
            return None;
        }
        let partition = i32::try_from(v["partition"].as_i64()?).ok()?;
        let offset = v["offset"].as_i64()?;
        let update = {
            let mut state = self.state();
            match v["action"].as_str()? {
                "hide" => state
                    .hidden
                    .insert((partition, offset))
                    .then_some(Update::Hide { partition, offset }),
                "ban" => {
                    let user = v["user"].as_str()?.to_owned();
                    let ip = state.origins.get(&(partition, offset)).copied();
                    let new_ip = ip.is_some_and(|ip| state.banned_ips.insert(ip));
                    let new_user = state.banned_users.insert(user.clone());
                    (new_user || new_ip).then(|| Update::Ban {
                        user,
                        room: v["room"].as_str().unwrap_or_default().to_owned(),
                        ip,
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

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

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
    fn ban_takes_the_name_and_the_remembered_address() {
        let m = Moderation::new("chat");
        m.remember(2, 9, ip("203.0.113.7"));
        let update = m.apply(
            br#"{"action":"ban","topic":"chat","partition":2,"offset":9,"room":"r","user":"bob"}"#,
        );
        assert_eq!(
            update,
            Some(Update::Ban {
                user: "bob".into(),
                room: "r".into(),
                ip: Some(ip("203.0.113.7"))
            })
        );
        assert!(m.is_banned("bob", ip("198.51.100.1")), "by name");
        assert!(m.is_banned("bobby", ip("203.0.113.7")), "by address");
        assert!(!m.is_banned("amy", ip("198.51.100.1")));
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

    #[test]
    fn remembers_a_bounded_number_of_senders() {
        let m = Moderation::new("chat");
        for offset in 0..(MAX_ORIGINS as i64 + 5) {
            m.remember(0, offset, ip("192.0.2.1"));
        }
        let state = m.state();
        assert_eq!(state.origins.len(), MAX_ORIGINS);
        assert!(
            !state.origins.contains_key(&(0, 0)),
            "the oldest went first"
        );
    }
}
