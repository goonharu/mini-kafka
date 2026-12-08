//! The chat screen: what it holds, how keys change it, and how it is drawn.
//!
//! Kept free of I/O so it can be tested: `main.rs` feeds it keys and reader
//! events and carries out the [`Action`]s it returns.

use mk_cli::consume::Event;
use ratatui::Frame;
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Position};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph};

use crate::chat::{self, ChatLine};

/// Most lines kept on screen; older ones are dropped.
const MAX_LINES: usize = 1000;

/// Longest message a user can type, in characters. Far below the 1 MiB
/// message limit (D6); it keeps one message on a few screen lines.
pub const MAX_INPUT_CHARS: usize = 500;

/// One line of the message pane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// A message read back from the log.
    Chat(ChatLine),
    /// Something the app says: a warning, a failed send.
    Notice(String),
}

/// What `main.rs` should do after a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Nothing.
    None,
    /// Produce this text as a message from the user.
    Send(String),
    /// Leave the app.
    Quit,
}

/// The chat screen's state.
#[derive(Debug, Clone)]
pub struct App {
    /// The room being shown; only records keyed with it are shown.
    pub room: String,
    /// The user typing here.
    pub user: String,
    /// Shown in the title: topic and partition being read.
    pub source: String,
    /// The message pane, oldest first.
    pub entries: Vec<Entry>,
    /// The line being typed.
    pub input: String,
}

impl App {
    /// An empty screen for `user` in `room`, reading `topic`/`partition`.
    pub fn new(room: &str, user: &str, topic: &str, partition: i32) -> Self {
        Self {
            room: room.to_owned(),
            user: user.to_owned(),
            source: format!("{topic}/{partition}"),
            entries: Vec::new(),
            input: String::new(),
        }
    }

    /// Handles one key press.
    pub fn on_key(&mut self, key: KeyEvent) -> Action {
        if key.kind != KeyEventKind::Press {
            return Action::None;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Esc => Action::Quit,
            KeyCode::Char('c' | 'd') if ctrl => Action::Quit,
            KeyCode::Char('u') if ctrl => {
                self.input.clear();
                Action::None
            }
            KeyCode::Char(c) if !ctrl => {
                if self.input.chars().count() < MAX_INPUT_CHARS {
                    self.input.push(c);
                }
                Action::None
            }
            KeyCode::Backspace => {
                self.input.pop();
                Action::None
            }
            KeyCode::Enter => {
                let text = self.input.trim().to_owned();
                self.input.clear();
                if text.is_empty() {
                    Action::None
                } else {
                    Action::Send(text)
                }
            }
            _ => Action::None,
        }
    }

    /// Takes in one event from the partition reader.
    pub fn on_reader(&mut self, event: Event) {
        match event {
            Event::Message { message, .. } => {
                if let Some(line) =
                    chat::decode(&self.room, message.key.as_ref(), message.value.as_ref())
                {
                    self.push(Entry::Chat(line));
                }
            }
            Event::Warning(text) => self.notice(format!("warning: {text}")),
            Event::Failed(text) => self.notice(format!("stopped reading: {text}")),
        }
    }

    /// Adds a line from the app itself.
    pub fn notice(&mut self, text: String) {
        self.push(Entry::Notice(text));
    }

    fn push(&mut self, entry: Entry) {
        self.entries.push(entry);
        if self.entries.len() > MAX_LINES {
            let extra = self.entries.len() - MAX_LINES;
            self.entries.drain(..extra);
        }
    }

    /// Draws the message pane over a one-line input box.
    pub fn render(&self, frame: &mut Frame) {
        let [messages_area, input_area] =
            Layout::vertical([Constraint::Min(3), Constraint::Length(3)]).areas(frame.area());

        let title = format!(" #{} · {} · {} ", self.room, self.source, self.user);
        let messages_block = Block::bordered().title(title);
        let inner = messages_block.inner(messages_area);
        // Newest at the bottom: show the last lines that fit.
        let height = usize::from(inner.height);
        let skip = self.entries.len().saturating_sub(height);
        let lines: Vec<Line> = self.entries[skip..]
            .iter()
            .map(|e| self.entry_line(e))
            .collect();
        frame.render_widget(Paragraph::new(lines).block(messages_block), messages_area);

        let input_block = Block::bordered().title(" message · Enter sends · Esc quits ");
        let input_inner = input_block.inner(input_area);
        // Keep the end of a long input visible.
        let width = usize::from(input_inner.width.saturating_sub(1));
        let typed = self.input.chars().count();
        let shown: String = self
            .input
            .chars()
            .skip(typed.saturating_sub(width))
            .collect();
        let cursor_x = u16::try_from(shown.chars().count()).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(shown).block(input_block), input_area);
        frame.set_cursor_position(Position::new(
            input_inner.x.saturating_add(cursor_x),
            input_inner.y,
        ));
    }

    fn entry_line<'a>(&self, entry: &'a Entry) -> Line<'a> {
        match entry {
            Entry::Chat(line) if line.user.is_empty() => Line::raw(line.text.as_str()),
            Entry::Chat(line) => {
                let color = if line.user == self.user {
                    Color::Green
                } else {
                    Color::Cyan
                };
                Line::from(vec![
                    Span::styled(
                        line.user.as_str(),
                        Style::new().fg(color).add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(chat::SEPARATOR),
                    Span::raw(line.text.as_str()),
                ])
            }
            Entry::Notice(text) => Line::styled(
                text.as_str(),
                Style::new()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::ITALIC),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use mk_protocol::Message;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;

    fn app() -> App {
        App::new("room1", "alice", "chat", 3)
    }

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn ctrl(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn type_text(app: &mut App, text: &str) {
        for c in text.chars() {
            assert_eq!(app.on_key(key(KeyCode::Char(c))), Action::None);
        }
    }

    fn record(key: &'static str, value: &'static str) -> Event {
        Event::Message {
            partition: 3,
            message: Message {
                offset: 0,
                timestamp: 0,
                key: Some(Bytes::from_static(key.as_bytes())),
                value: Some(Bytes::from_static(value.as_bytes())),
            },
        }
    }

    #[test]
    fn typing_and_enter_sends_trimmed_text() {
        let mut app = app();
        type_text(&mut app, "  hello  ");
        assert_eq!(
            app.on_key(key(KeyCode::Enter)),
            Action::Send("hello".into())
        );
        assert!(app.input.is_empty());
        // Nothing to send.
        type_text(&mut app, "   ");
        assert_eq!(app.on_key(key(KeyCode::Enter)), Action::None);
    }

    #[test]
    fn editing_keys() {
        let mut app = app();
        type_text(&mut app, "hey");
        app.on_key(key(KeyCode::Backspace));
        assert_eq!(app.input, "he");
        app.on_key(ctrl('u'));
        assert!(app.input.is_empty());
        type_text(&mut app, &"x".repeat(MAX_INPUT_CHARS + 5));
        assert_eq!(app.input.chars().count(), MAX_INPUT_CHARS);
    }

    #[test]
    fn quit_keys() {
        let mut app = app();
        assert_eq!(app.on_key(key(KeyCode::Esc)), Action::Quit);
        assert_eq!(app.on_key(ctrl('c')), Action::Quit);
        assert_eq!(app.on_key(ctrl('d')), Action::Quit);
    }

    #[test]
    fn key_releases_are_ignored() {
        let mut app = app();
        let mut release = key(KeyCode::Char('x'));
        release.kind = KeyEventKind::Release;
        assert_eq!(app.on_key(release), Action::None);
        assert!(app.input.is_empty());
    }

    #[test]
    fn only_this_rooms_messages_are_shown() {
        let mut app = app();
        app.on_reader(record("room1", "bob: hi"));
        app.on_reader(record("room2", "carol: elsewhere"));
        app.on_reader(Event::Warning("chat/3: no leader right now".into()));
        assert_eq!(
            app.entries,
            [
                Entry::Chat(ChatLine {
                    user: "bob".into(),
                    text: "hi".into()
                }),
                Entry::Notice("warning: chat/3: no leader right now".into()),
            ]
        );
    }

    #[test]
    fn old_lines_are_dropped() {
        let mut app = app();
        for i in 0..MAX_LINES + 10 {
            app.notice(i.to_string());
        }
        assert_eq!(app.entries.len(), MAX_LINES);
        assert_eq!(app.entries[0], Entry::Notice("10".into()));
    }

    #[test]
    fn renders_title_newest_lines_and_input() {
        let mut app = app();
        for i in 0..20 {
            app.notice(format!("old {i}"));
        }
        app.on_reader(record("room1", "bob: newest"));
        type_text(&mut app, "draft");
        let mut terminal = Terminal::new(TestBackend::new(40, 10)).unwrap();
        terminal.draw(|f| app.render(f)).unwrap();
        let screen: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        assert!(screen.contains("#room1 · chat/3 · alice"), "{screen}");
        assert!(screen.contains("bob: newest"), "{screen}");
        assert!(screen.contains("draft"), "{screen}");
        assert!(!screen.contains("old 0"), "{screen}");
    }
}
