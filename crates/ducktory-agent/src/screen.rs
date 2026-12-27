use avt::{
    Row, Terminal,
    observer::{Observation, Observer},
};

use crate::container::{COLUMNS, ROWS};

const WHERE_IS_THE_CURSOR: &str = "\x1b[6n";

type Answers = String;

#[derive(Default)]
struct Settled {
    lines: String,
    unfinished: String,
}

impl Observer for Settled {
    type Output = ();

    fn evicted(&mut self, _: &mut Observation<'_>, row: &Row) {
        self.unfinished.extend(row.chars());
        if !row.wraps_to_next() {
            self.lines.push_str(self.unfinished.trim_end());
            self.lines.push('\n');
            self.unfinished.clear();
        }
    }

    fn end(&mut self, _: &mut Observation<'_>) {}
}

pub struct Screen {
    terminal: Terminal,
    settled: Settled,
    undecoded: Vec<u8>,
}

impl Screen {
    pub fn new() -> Screen {
        Screen {
            terminal: Terminal::new(COLUMNS.into(), ROWS.into()).expect("the size is not zero"),
            settled: Settled::default(),
            undecoded: Vec::new(),
        }
    }

    pub fn feed(&mut self, bytes: &[u8]) -> Answers {
        self.undecoded.extend_from_slice(bytes);
        let whole = whole_characters(&self.undecoded);
        let text = String::from_utf8_lossy(&self.undecoded[..whole]).into_owned();
        self.undecoded.drain(..whole);
        let mut answers = String::new();
        let mut rest = text.as_str();
        while let Some(at) = rest.find(WHERE_IS_THE_CURSOR) {
            self.terminal.feed_with(&rest[..at], &mut self.settled);
            let cursor = self.terminal.cursor_position();
            answers.push_str(&format!("\x1b[{};{}R", cursor.row + 1, cursor.col + 1));
            rest = &rest[at + WHERE_IS_THE_CURSOR.len()..];
        }
        self.terminal.feed_with(rest, &mut self.settled);
        answers
    }

    pub fn take_settled(&mut self) -> String {
        std::mem::take(&mut self.settled.lines)
    }

    pub fn shown(&self) -> String {
        let mut shown = self.settled.unfinished.clone();
        shown.push_str(&self.terminal.screen().text().join("\n"));
        shown.truncate(shown.trim_end().len());
        if !shown.is_empty() {
            shown.push('\n');
        }
        shown
    }
}

fn whole_characters(bytes: &[u8]) -> usize {
    let start = bytes.len().saturating_sub(3);
    for at in (start..bytes.len()).rev() {
        let needed = match bytes[at] {
            0xC0..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF7 => 4,
            0x80..=0xBF => continue,
            _ => 1,
        };
        return if at + needed > bytes.len() {
            at
        } else {
            bytes.len()
        };
    }
    bytes.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(screen: &mut Screen) -> String {
        screen.take_settled() + &screen.shown()
    }

    #[test]
    fn a_progress_bar_and_colors_leave_the_text_a_person_sees() {
        let mut screen = Screen::new();
        screen.feed(b"\x1b[1;32mbuilding\x1b[0m\r\n10%\r50%\r100%\r\ndone");
        assert_eq!(text(&mut screen), "building\n100%\ndone\n");
    }

    #[test]
    fn lines_that_scrolled_off_settle_and_the_screen_can_still_change() {
        let mut screen = Screen::new();
        for number in 1..=100 {
            screen.feed(format!("line {number}\r\n").as_bytes());
        }
        screen.feed(b"working");
        let settled = screen.take_settled();
        assert!(settled.starts_with("line 1\nline 2\n"));
        assert!(screen.shown().ends_with("line 100\nworking\n"));
        assert_eq!((settled + &screen.shown()).lines().count(), 101);
        screen.feed(b"\r\x1b[Kready");
        assert!(screen.shown().ends_with("line 100\nready\n"));
        assert_eq!(screen.take_settled(), "");
    }

    #[test]
    fn a_line_longer_than_the_terminal_stays_one_line() {
        let long = "x".repeat(500);
        let mut screen = Screen::new();
        screen.feed(format!("{long}\r\nnext").as_bytes());
        assert_eq!(text(&mut screen), format!("{long}\nnext\n"));
        screen.feed("\r\n".repeat(28).as_bytes());
        assert_eq!(text(&mut screen), format!("{long}\nnext\n"));
    }

    #[test]
    fn a_character_split_between_two_reads_is_whole() {
        let mut screen = Screen::new();
        for byte in "héllo ✓ 🦆".as_bytes() {
            screen.feed(&[*byte]);
        }
        screen.feed(&[0xff, b'!']);
        assert_eq!(text(&mut screen), "héllo ✓ 🦆\u{fffd}!\n");
    }

    #[test]
    fn a_program_that_asks_for_the_cursor_is_answered() {
        let mut screen = Screen::new();
        assert_eq!(screen.feed(b"one\r\ntwo\x1b[6nmore"), "\x1b[2;4R");
        assert_eq!(text(&mut screen), "one\ntwomore\n");
    }
}
