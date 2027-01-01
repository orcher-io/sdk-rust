//! Values as they go into a log line.

use std::fmt::{self, Display, Write};

/// A value written into a log field with its control characters, and the
/// Unicode line and paragraph separators, as escapes, so that a value cannot
/// end the line or start one that looks like the worker's own. `\n`, `\r`
/// and `\t` keep their short forms; the rest become `\uXXXX`. Nothing else
/// changes, backslashes included.
pub(crate) struct LogText<T>(pub T);

impl<T: Display> Display for LogText<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(Escaping(f), "{}", self.0)
    }
}

/// Writes what it is given to the formatter, escaping as it goes.
struct Escaping<'a, 'b>(&'a mut fmt::Formatter<'b>);

impl Write for Escaping<'_, '_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let mut plain = 0;
        for (at, c) in s.char_indices() {
            let short = match c {
                '\n' => "\\n",
                '\r' => "\\r",
                '\t' => "\\t",
                c if c.is_control() || c == '\u{2028}' || c == '\u{2029}' => "",
                _ => continue,
            };
            self.0.write_str(&s[plain..at])?;
            if short.is_empty() {
                write!(self.0, "\\u{:04X}", c as u32)?;
            } else {
                self.0.write_str(short)?;
            }
            plain = at + c.len_utf8();
        }
        self.0.write_str(&s[plain..])
    }
}

#[cfg(test)]
mod tests {
    use super::LogText;

    #[test]
    fn line_breaks_and_tabs_get_their_short_escapes() {
        assert_eq!(
            LogText("order-1\nTask failed: other").to_string(),
            "order-1\\nTask failed: other"
        );
        assert_eq!(LogText("a\r\nb\tc").to_string(), "a\\r\\nb\\tc");
    }

    #[test]
    fn other_control_characters_and_separators_become_u_escapes() {
        assert_eq!(
            LogText("a\u{0}b\u{1b}c\u{7f}d\u{85}e\u{2028}f\u{2029}").to_string(),
            "a\\u0000b\\u001Bc\\u007Fd\\u0085e\\u2028f\\u2029"
        );
    }

    #[test]
    fn everything_else_is_left_as_it_is() {
        assert_eq!(
            LogText("ordre-ø 注文 \\n \"x\"").to_string(),
            "ordre-ø 注文 \\n \"x\""
        );
        assert_eq!(LogText(42).to_string(), "42");
    }
}
