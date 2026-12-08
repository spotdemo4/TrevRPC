//! What swift-protobuf's text format decoder (`TextFormatDecoder` and `TextFormatScanner`) does
//! with a `SwiftProtobuf_GenSwift_ModuleMappings`, the message of a `ProtoPathModuleMappings`
//! file: its fields, its errors, and which error it reports first.
//!
//! ```text
//! message ModuleMappings {
//!   message Entry {
//!     string module_name = 1;
//!     repeated string proto_file_path = 2;
//!   }
//!   repeated Entry mapping = 1;
//! }
//! ```
//!
//! The decoder rejects unknown fields, and these messages have no extensions, message fields
//! below `Entry` or reserved names, so its paths for skipping fields and for the depth limit
//! never run.

/// One `Entry`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Entry {
    pub module_name: String,
    pub proto_file_path: Vec<String>,
}

/// A decoding error, as the plugin describes it.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// `TextFormatDecodingError.malformedText`.
    MalformedText,
    /// `TextFormatDecodingError.unknownField`.
    UnknownField,
    /// `SwiftProtobufError.TextFormatDecoding.duplicateSingularField()`, thrown from
    /// `TextFormatDecoder.checkSingularField`.
    DuplicateSingularField,
}

impl Error {
    /// `String(describing:)` of the error.
    pub const fn describe(&self) -> &'static str {
        match self {
            Self::MalformedText => "malformedText",
            Self::UnknownField => "unknownField",
            Self::DuplicateSingularField => {
                "TextFormat decoding error (at SourceLocation(function: \"checkSingularField()\", \
                 file: \"SwiftProtobuf/TextFormatDecoder.swift\", line: 93)): A singular field \
                 occurred more than once in the same message."
            }
        }
    }
}

/// The longest field number the scanner reads.
const MAX_FIELD_NUMBER_LENGTH: usize = 9;

/// Decodes the entries of a `ModuleMappings` in text format, as
/// `ModuleMappings(textFormatString:)` does.
pub fn decode_module_mappings(text: &str) -> Result<Vec<Entry>, Error> {
    let mut entries = Vec::new();
    if text.is_empty() {
        return Ok(entries);
    }
    let mut scanner = Scanner {
        text: text.as_bytes(),
        p: 0,
    };
    scanner.skip_whitespace();
    let mut field_count = 0_usize;
    loop {
        if field_count > 0 {
            scanner.skip_optional_separator();
        }
        // Field 1 is the only field of ModuleMappings.
        let Some(_) = scanner.next_field_number(&["mapping"], None)? else {
            break;
        };
        field_count = field_count.saturating_add(1);
        scanner.decode_repeated_message(&mut entries)?;
    }
    // `trailingGarbage` can't happen: only the end of the text ends the top-level message.
    Ok(entries)
}

struct Scanner<'a> {
    text: &'a [u8],
    p: usize,
}

impl Scanner<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.p).copied()
    }

    fn at_end(&self) -> bool {
        self.p >= self.text.len()
    }

    fn advance(&mut self) {
        self.p = self.p.saturating_add(1);
    }

    /// `skipWhitespace`: whitespace and `#` comments, which a carriage return ends too.
    fn skip_whitespace(&mut self) {
        while let Some(c) = self.peek() {
            match c {
                b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r' => self.advance(),
                b'#' => {
                    self.advance();
                    while let Some(c) = self.peek() {
                        self.advance();
                        if c == b'\n' || c == b'\r' {
                            break;
                        }
                    }
                }
                _ => return,
            }
        }
    }

    /// `parseUTF8Identifier`.
    fn parse_identifier(&mut self) -> &str {
        let start = self.p;
        while let Some(c) = self.peek() {
            if c.is_ascii_alphanumeric() || c == b'_' {
                self.advance();
            } else {
                break;
            }
        }
        let end = self.p;
        self.skip_whitespace();
        // ASCII, so always UTF-8.
        self.text
            .get(start..end)
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .unwrap_or_default()
    }

    /// `nextFieldNumber`: the number of the next field of a message whose fields are `names`,
    /// numbered from 1, or `None` at the end of the message: of the text, without a terminator,
    /// or at the terminator.
    fn next_field_number(
        &mut self,
        names: &[&str],
        terminator: Option<u8>,
    ) -> Result<Option<usize>, Error> {
        self.skip_whitespace();
        let Some(c) = self.peek() else {
            return match terminator {
                None => Ok(None),
                // Never got the terminator.
                Some(_) => Err(Error::MalformedText),
            };
        };
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {
                let key = self.parse_identifier();
                names
                    .iter()
                    .position(|name| *name == key)
                    .map(|index| Some(index.saturating_add(1)))
                    .ok_or(Error::UnknownField)
            }
            b'[' => {
                // An extension, which these messages don't have, once it parses.
                self.parse_extension_name()?;
                Err(Error::UnknownField)
            }
            b'1'..=b'9' => {
                let start = self.p;
                let mut number = usize::from(c.saturating_sub(b'0'));
                self.advance();
                while let Some(c) = self.peek().filter(u8::is_ascii_digit) {
                    number = number
                        .wrapping_mul(10)
                        .wrapping_add(usize::from(c.saturating_sub(b'0')));
                    self.advance();
                    if self.p.saturating_sub(start) > MAX_FIELD_NUMBER_LENGTH {
                        return Err(Error::MalformedText);
                    }
                }
                self.skip_whitespace();
                if (1..=names.len()).contains(&number) {
                    Ok(Some(number))
                } else {
                    Err(Error::UnknownField)
                }
            }
            _ if Some(c) == terminator => {
                self.skip_optional_character(c);
                Ok(None)
            }
            _ => Err(Error::MalformedText),
        }
    }

    /// `parseComplexFieldName(allowAnyName: false)`, from the `[`, which only checks the name.
    fn parse_extension_name(&mut self) -> Result<(), Error> {
        self.advance();
        self.skip_whitespace();
        match self.peek() {
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'_') => self.advance(),
            _ => return Err(Error::MalformedText),
        }
        while let Some(c) = self.peek() {
            match c {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'.' => self.advance(),
                b']' => break,
                b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r' | b'#' => self.skip_whitespace(),
                _ => return Err(Error::MalformedText),
            }
        }
        if self.peek() != Some(b']') {
            return Err(Error::MalformedText);
        }
        self.advance();
        self.skip_whitespace();
        Ok(())
    }

    /// `skipOptionalCharacter`.
    fn skip_optional_character(&mut self, c: u8) -> bool {
        if self.peek() == Some(c) {
            self.advance();
            self.skip_whitespace();
            true
        } else {
            false
        }
    }

    /// `skipRequiredCharacter`.
    fn skip_required_character(&mut self, c: u8) -> Result<(), Error> {
        self.skip_whitespace();
        if self.skip_optional_character(c) {
            Ok(())
        } else {
            Err(Error::MalformedText)
        }
    }

    /// `skipOptionalSeparator`.
    fn skip_optional_separator(&mut self) {
        if matches!(self.peek(), Some(b',' | b';')) {
            self.advance();
            self.skip_whitespace();
        }
    }

    /// `skipObjectStart`: the character that ends the message that starts here.
    fn skip_object_start(&mut self) -> Result<u8, Error> {
        let Some(c) = self.peek() else {
            return Err(Error::MalformedText);
        };
        self.advance();
        self.skip_whitespace();
        match c {
            b'{' => Ok(b'}'),
            b'<' => Ok(b'>'),
            _ => Err(Error::MalformedText),
        }
    }

    /// `decodeRepeatedMessageField` for `mapping`: one entry or a list of them.
    fn decode_repeated_message(&mut self, entries: &mut Vec<Entry>) -> Result<(), Error> {
        self.skip_optional_character(b':');
        if self.skip_optional_character(b'[') {
            let mut first = true;
            loop {
                if self.skip_optional_character(b']') {
                    return Ok(());
                }
                if first {
                    first = false;
                } else {
                    self.skip_required_character(b',')?;
                }
                entries.push(self.decode_entry()?);
            }
        }
        entries.push(self.decode_entry()?);
        Ok(())
    }

    /// An `Entry`, from its opening bracket to its closing one.
    fn decode_entry(&mut self) -> Result<Entry, Error> {
        let terminator = self.skip_object_start()?;
        let mut entry = Entry::default();
        let mut field_count = 0_usize;
        let mut has_module_name = false;
        loop {
            if field_count > 0 {
                self.skip_optional_separator();
            }
            let Some(number) =
                self.next_field_number(&["module_name", "proto_file_path"], Some(terminator))?
            else {
                return Ok(entry);
            };
            field_count = field_count.saturating_add(1);
            if number == 1 {
                if has_module_name {
                    return Err(Error::DuplicateSingularField);
                }
                has_module_name = true;
                self.skip_required_character(b':')?;
                entry.module_name = self.next_string()?;
            } else {
                self.decode_repeated_string(&mut entry.proto_file_path)?;
            }
        }
    }

    /// `decodeRepeatedStringField`: one string or a list of them.
    fn decode_repeated_string(&mut self, values: &mut Vec<String>) -> Result<(), Error> {
        self.skip_required_character(b':')?;
        if self.skip_optional_character(b'[') {
            let mut first = true;
            loop {
                if self.skip_optional_character(b']') {
                    return Ok(());
                }
                if first {
                    first = false;
                } else {
                    self.skip_required_character(b',')?;
                }
                values.push(self.next_string()?);
            }
        }
        values.push(self.next_string()?);
        Ok(())
    }

    /// `nextStringValue`: quoted strings, single or double, one after another joined.
    fn next_string(&mut self) -> Result<String, Error> {
        self.skip_whitespace();
        let mut result = String::new();
        let mut first = true;
        while let Some(quote) = self.peek().filter(|c| *c == b'\'' || *c == b'"') {
            self.advance();
            result.push_str(&self.parse_string_segment(quote)?);
            first = false;
        }
        if first {
            return Err(Error::MalformedText);
        }
        Ok(result)
    }

    /// `parseStringSegment`, after the opening quote.
    fn parse_string_segment(&mut self, terminator: u8) -> Result<String, Error> {
        let start = self.p;
        let mut saw_backslash = false;
        while let Some(c) = self.peek() {
            if c == terminator {
                let raw = self.text.get(start..self.p).unwrap_or_default();
                self.advance();
                self.skip_whitespace();
                // The segment ends at an ASCII quote, so it is UTF-8.
                let raw = std::str::from_utf8(raw).map_err(|_| Error::MalformedText)?;
                return if saw_backslash {
                    unescape(raw).ok_or(Error::MalformedText)
                } else {
                    Ok(raw.to_owned())
                };
            }
            self.advance();
            if c == b'\\' {
                if self.at_end() {
                    return Err(Error::MalformedText);
                }
                saw_backslash = true;
                self.advance();
            }
            if c == b'\n' || c == b'\r' {
                return Err(Error::MalformedText);
            }
        }
        // Unterminated.
        Err(Error::MalformedText)
    }
}

/// `decodeString`: the C escapes of a string, or `None` for a bad escape or bytes that aren't
/// UTF-8.
fn unescape(text: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut bytes = text.bytes().peekable();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let escaped = bytes.next()?;
        match escaped {
            b'0'..=b'7' => {
                // One to three octal digits, which roll over past \377 as C++ protobuf's do.
                let mut value = escaped.wrapping_sub(b'0');
                for _ in 0..2 {
                    match bytes.next_if(|c| (b'0'..=b'7').contains(c)) {
                        Some(digit) => {
                            value = value.wrapping_mul(8).wrapping_add(digit.wrapping_sub(b'0'));
                        }
                        None => break,
                    }
                }
                out.push(value);
            }
            b'u' | b'U' => {
                let digits = if escaped == b'U' { 8 } else { 4 };
                let mut code_point = 0_u32;
                for _ in 0..digits {
                    let digit = char::from(bytes.next()?).to_digit(16)?;
                    code_point = code_point.wrapping_shl(4).wrapping_add(digit);
                }
                push_utf8(&mut out, code_point)?;
            }
            b'x' => {
                let mut value = hex_digit(bytes.next()?)?;
                if let Some(digit) = bytes.peek().copied().and_then(hex_digit) {
                    bytes.next();
                    value = value.wrapping_mul(16).wrapping_add(digit);
                }
                out.push(value);
            }
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(0x0b),
            b'"' | b'\'' | b'?' | b'\\' => out.push(escaped),
            _ => return None,
        }
    }
    String::from_utf8(out).ok()
}

fn hex_digit(c: u8) -> Option<u8> {
    char::from(c)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// The UTF-8 encoding of `code_point`, surrogates included as the decoder encodes them (which
/// then fail as UTF-8), or `None` past U+10FFFF.
fn push_utf8(out: &mut Vec<u8>, code_point: u32) -> Option<()> {
    let byte = |value: u32| u8::try_from(value & 0xff).unwrap_or_default();
    match code_point {
        0..=0x7f => out.push(byte(code_point)),
        0x80..=0x7ff => {
            out.push(0xc0 | byte(code_point >> 6));
            out.push(0x80 | byte(code_point & 0x3f));
        }
        0x800..=0xffff => {
            out.push(0xe0 | byte(code_point >> 12));
            out.push(0x80 | byte((code_point >> 6) & 0x3f));
            out.push(0x80 | byte(code_point & 0x3f));
        }
        0x1_0000..=0x10_ffff => {
            out.push(0xf0 | byte(code_point >> 18));
            out.push(0x80 | byte((code_point >> 12) & 0x3f));
            out.push(0x80 | byte((code_point >> 6) & 0x3f));
            out.push(0x80 | byte(code_point & 0x3f));
        }
        _ => return None,
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(module: &str, paths: &[&str]) -> Entry {
        Entry {
            module_name: module.to_owned(),
            proto_file_path: paths.iter().map(|path| (*path).to_owned()).collect(),
        }
    }

    #[test]
    fn mappings_decode_in_every_syntax() {
        assert_eq!(
            decode_module_mappings(
                "# comment\nmapping { module_name: \"A\" proto_file_path: [\"a\", 'b' \"c\"] }\n\
                 mapping: < 1: 'B'; 2: \"\\x41\\101\\u00e9\" >, 1 [{module_name: \"C\"}]"
            ),
            Ok(vec![
                entry("A", &["a", "bc"]),
                entry("B", &["AAé"]),
                entry("C", &[])
            ])
        );
        assert_eq!(decode_module_mappings(""), Ok(Vec::new()));
    }

    #[test]
    fn errors_are_those_of_the_swift_decoder() {
        for (text, error) in [
            ("bogus {}", Error::UnknownField),
            ("3 {}", Error::UnknownField),
            ("[ext] {}", Error::UnknownField),
            ("[1] {}", Error::MalformedText),
            ("0 {}", Error::MalformedText),
            ("1234567890 {}", Error::MalformedText),
            ("mapping { module_name: \"\\xff\" }", Error::MalformedText),
            ("mapping { module_name: \"\\ud800\" }", Error::MalformedText),
            ("mapping { module_name: \"a\nb\" }", Error::MalformedText),
            ("mapping { module_name \"a\" }", Error::MalformedText),
            (
                "mapping { module_name: \"a\" module_name: \"b\" }",
                Error::DuplicateSingularField,
            ),
            ("mapping {", Error::MalformedText),
        ] {
            assert_eq!(decode_module_mappings(text), Err(error), "{text:?}");
        }
    }
}
