//! Zero-dependency human-friendly terminal formatting + JSON output helpers.
//!
//! Automatically disables ANSI styling when stdout is not a TTY or `NO_COLOR` is set.

use std::io::IsTerminal;

use anyhow::Result;
use serde::Serialize;

#[derive(Debug, Clone, Copy)]
pub struct Term {
    color: bool,
}

impl Term {
    pub fn stdout() -> Self {
        let no_color = std::env::var_os("NO_COLOR").is_some();
        let dumb = std::env::var("TERM").ok().as_deref() == Some("dumb");
        Self {
            color: std::io::stdout().is_terminal() && !no_color && !dumb,
        }
    }

    pub fn bold(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[1m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }

    pub fn dim(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[2m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }

    pub fn green(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[32m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }

    pub fn yellow(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[33m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }

    pub fn cyan(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[36m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }

    pub fn ok_badge(&self, label: &str) -> String {
        if self.color {
            format!("\x1b[32m●\x1b[0m {label}")
        } else {
            format!("● {label}")
        }
    }

    pub fn off_badge(&self, label: &str) -> String {
        if self.color {
            format!("\x1b[2m○ {label}\x1b[0m")
        } else {
            format!("○ {label}")
        }
    }

    pub fn warn_badge(&self, label: &str) -> String {
        if self.color {
            format!("\x1b[33m▲\x1b[0m {label}")
        } else {
            format!("▲ {label}")
        }
    }

    pub fn check_line(&self, msg: &str) {
        if self.color {
            println!("\x1b[32m✓\x1b[0m {msg}");
        } else {
            println!("✓ {msg}");
        }
    }

    pub fn section(&self, title: &str) {
        println!("{}", self.bold(title));
    }

    pub fn kv(&self, label: &str, value: &str) {
        let padded = format!("{label:<14}");
        println!("  {}  {value}", self.dim(&padded));
    }

    /// Print an ANSI-aware auto-aligned table.
    pub fn table(&self, headers: &[&str], rows: &[Vec<String>]) {
        let cols = headers.len();
        let mut widths: Vec<usize> = headers.iter().map(|h| visible_width(h)).collect();
        for row in rows {
            for (i, cell) in row.iter().enumerate().take(cols) {
                widths[i] = widths[i].max(visible_width(cell));
            }
        }

        // Header row
        let mut hdr_line = String::new();
        for (i, h) in headers.iter().enumerate() {
            if i > 0 {
                hdr_line.push_str("  ");
            }
            if i + 1 == cols {
                hdr_line.push_str(&self.dim(h));
            } else {
                let pad = widths[i].saturating_sub(visible_width(h));
                hdr_line.push_str(&self.dim(h));
                for _ in 0..pad {
                    hdr_line.push(' ');
                }
            }
        }
        println!("{hdr_line}");

        // Body rows
        for row in rows {
            let mut line = String::new();
            for (i, cell) in row.iter().enumerate().take(cols) {
                if i > 0 {
                    line.push_str("  ");
                }
                line.push_str(cell);
                if i + 1 < cols {
                    let pad = widths[i].saturating_sub(visible_width(cell));
                    for _ in 0..pad {
                        line.push(' ');
                    }
                }
            }
            println!("{line}");
        }
    }
}

/// Visible character width ignoring ANSI SGR escape sequences.
pub fn visible_width(s: &str) -> usize {
    let mut count = 0usize;
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            count += 1;
        }
    }
    count
}

pub fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visible_width_strips_ansi_sequences() {
        assert_eq!(visible_width("\x1b[32m●\x1b[0m online"), 8);
        assert_eq!(visible_width("plain"), 5);
    }
}
