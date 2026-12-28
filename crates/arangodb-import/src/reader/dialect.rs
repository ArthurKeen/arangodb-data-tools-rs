//! CSV/TSV dialect settings.
//!
//! A delimited file in the wild is often not comma-separated with a header on
//! the first line. It may use semicolons (common wherever the comma is a
//! decimal separator), escape quotes with a backslash, carry a preamble before
//! the header, or have no header at all. Without these settings such a file
//! cannot be loaded, which is a harsher failure than any missing feature: the
//! tool cannot be evaluated at all.
//!
//! The names and defaults follow `arangoimport`, so a command written for one
//! tool reads the same against the other. Behaviour was established by running
//! ArangoDB 3.12's `arangoimport` against fixtures rather than from its
//! documentation; the two notes below are the results that were not obvious.

use arangodb_tools_core::{Error, Result};

/// How a delimited file is parsed.
#[derive(Debug, Clone)]
pub struct DelimitedOptions {
    /// Field separator. `None` takes the format's default: `,` for CSV, tab
    /// for TSV.
    pub separator: Option<u8>,
    /// Quote character.
    pub quote: u8,
    /// Treat `\` as the escape character for quotes, rather than the doubled
    /// quote (`""`) that CSV uses by default.
    pub backslash_escape: bool,
    /// Lines to discard before the header is read.
    ///
    /// The header is whatever follows the skipped lines, matching
    /// `arangoimport`: `--skip-lines 2` over a two-line preamble makes line 3
    /// the header.
    pub skip_lines: u64,
    /// A header supplied from elsewhere, for a file that has none. Parsed with
    /// these same dialect settings.
    pub header_line: Option<String>,
    /// Accept a row whose field count differs from the header's.
    ///
    /// Off by default, which is both `arangoimport`'s behaviour and the safe
    /// one: a short row silently yields a document missing attributes, and a
    /// long row silently discards the surplus. Neither is visible in a count.
    pub ignore_missing: bool,
    /// Detect `null`, `true`, `false` and numbers, rather than keeping every
    /// field as text.
    ///
    /// On by default. `--datatype` is more specific and still wins over this,
    /// so a single column can be typed while the rest stay text.
    pub convert: bool,
    /// Text that stands for NULL, such as `\N`. `None` recognizes no marker.
    ///
    /// A field exactly equal to it becomes `null` in every column, whatever the
    /// column's type or [`convert`](Self::convert) says. Without a marker a
    /// text column cannot be loaded exactly: detection retypes text that looks
    /// like a boolean, and forcing the column to a string turns NULL into `""`.
    ///
    /// The comparison runs after unquoting, because the CSV parser does not
    /// report whether a field was quoted. A quoted field holding the same text
    /// is therefore null too, so the marker must not occur as real data.
    pub null_value: Option<String>,
}

impl Default for DelimitedOptions {
    fn default() -> Self {
        Self {
            separator: None,
            quote: b'"',
            backslash_escape: false,
            skip_lines: 0,
            header_line: None,
            ignore_missing: false,
            convert: true,
            null_value: None,
        }
    }
}

impl DelimitedOptions {
    /// Resolves the separator for `format_default`, the delimiter implied by
    /// the file format.
    #[must_use]
    pub fn separator_or(&self, format_default: u8) -> u8 {
        self.separator.unwrap_or(format_default)
    }

    /// Whether `field`, already unquoted, is the configured NULL marker.
    #[must_use]
    pub fn is_null_marker(&self, field: &str) -> bool {
        self.null_value.as_deref() == Some(field)
    }
}

/// Parses a single-character option such as `--separator` or `--quote`.
///
/// Accepts a bare character, or the escapes `\t`, `\n`, `\r`, `\\` and `\0`, so
/// a tab can be given on a command line that would otherwise swallow it. The
/// character must be a single byte: a multi-byte one cannot act as a delimiter
/// in a byte-oriented CSV parser, and accepting it silently would mis-split
/// every row.
///
/// # Errors
/// Returns [`Error::Config`] when the text is empty, names an unknown escape,
/// or is not a single byte.
pub fn parse_char(text: &str, flag: &str) -> Result<u8> {
    let bad = |reason: &str| {
        Error::config(format!(
            "invalid {flag} '{text}': {reason}. Give one character, or an \
             escape: \\t, \\n, \\r, \\\\ or \\0"
        ))
    };
    let resolved = match text {
        "" => return Err(bad("it is empty")),
        "\\t" => b'\t',
        "\\n" => b'\n',
        "\\r" => b'\r',
        "\\\\" => b'\\',
        "\\0" => b'\0',
        other => {
            let mut bytes = other.bytes();
            let first = bytes.next().ok_or_else(|| bad("it is empty"))?;
            if bytes.next().is_some() {
                return Err(bad(
                    "it is more than one byte; a multi-byte character cannot \
                     separate fields",
                ));
            }
            first
        }
    };
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_arangoimport() {
        let d = DelimitedOptions::default();
        assert_eq!(d.quote, b'"');
        assert!(d.convert, "conversion is on by default");
        assert!(!d.backslash_escape);
        assert!(
            !d.ignore_missing,
            "a ragged row is an error by default, as in arangoimport"
        );
        assert_eq!(d.skip_lines, 0);
        assert!(d.null_value.is_none(), "no text stands for NULL by default");
    }

    #[test]
    fn separator_falls_back_to_the_format_default() {
        let d = DelimitedOptions::default();
        assert_eq!(d.separator_or(b','), b',');
        assert_eq!(d.separator_or(b'\t'), b'\t');
        let explicit = DelimitedOptions {
            separator: Some(b';'),
            ..DelimitedOptions::default()
        };
        assert_eq!(explicit.separator_or(b','), b';', "explicit wins");
    }

    #[test]
    fn parse_char_takes_a_bare_character() {
        assert_eq!(parse_char(";", "--separator").unwrap(), b';');
        assert_eq!(parse_char("|", "--separator").unwrap(), b'|');
        assert_eq!(parse_char("'", "--quote").unwrap(), b'\'');
    }

    /// A tab is hard to type as a literal argument, so the escape matters.
    #[test]
    fn parse_char_takes_escapes() {
        assert_eq!(parse_char("\\t", "--separator").unwrap(), b'\t');
        assert_eq!(parse_char("\\n", "--separator").unwrap(), b'\n');
        assert_eq!(parse_char("\\r", "--separator").unwrap(), b'\r');
        assert_eq!(parse_char("\\\\", "--separator").unwrap(), b'\\');
        assert_eq!(parse_char("\\0", "--separator").unwrap(), b'\0');
    }

    /// A multi-byte character would mis-split every row, so it is refused
    /// rather than truncated to its first byte.
    #[test]
    fn parse_char_refuses_multi_byte_and_empty() {
        for (text, needle) in [
            ("", "it is empty"),
            ("ab", "more than one byte"),
            ("€", "more than one byte"),
        ] {
            let err = parse_char(text, "--separator").unwrap_err().to_string();
            assert!(err.contains(needle), "for {text:?}: {err}");
            assert!(err.contains("--separator"), "names the flag: {err}");
        }
    }
}
