/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL tokens: whitespace and comments, keywords, variables, IRIs, prefixed names, blank
//! nodes and literals, and the strict/lenient parse mode

use nom::bytes::complete::take_while1;
use nom::character::complete::char;
use nom::{IResult, Parser};

/// One or more alphanumerics, `_` or `-`
pub(super) fn identifier(input: &str) -> IResult<&str, &str> {
    take_while1(|c: char| c.is_alphanumeric() || c == '_' || c == '-').parse(input)
}

/// Removes SPARQL whitespace and `#` comments
pub(super) fn sparql_skip_ws(mut input: &str) -> &str {
    loop {
        let before = input.len();
        input = input.trim_start_matches(|character: char| character.is_whitespace());
        if let Some(comment) = input.strip_prefix('#') {
            input = comment
                .find(['\r', '\n'])
                .map_or("", |newline| &comment[newline..]);
            continue;
        }
        if input.len() == before {
            return input;
        }
    }
}

pub(super) fn sparql_error<'a, T>(
    input: &'a str,
    kind: nom::error::ErrorKind,
) -> IResult<&'a str, T> {
    Err(nom::Err::Error(nom::error::Error::new(input, kind)))
}

pub(super) fn sparql_name_character(character: char) -> bool {
    character.is_alphanumeric() || matches!(character, '_' | '-' | ':')
}

/// A case-insensitive keyword parser with a SPARQL token boundary
pub(super) fn sparql_keyword<'a>(input: &'a str, keyword: &str) -> IResult<&'a str, &'a str> {
    let input = sparql_skip_ws(input);
    let (remaining, matched) = nom::bytes::complete::tag_no_case(keyword).parse(input)?;
    if remaining.chars().next().is_some_and(sparql_name_character) {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }
    Ok((remaining, matched))
}

pub(super) fn sparql_starts_keyword(input: &str, keyword: &str) -> bool {
    sparql_keyword(input, keyword).is_ok()
}

pub(super) fn sparql_char(input: &str, expected: char) -> IResult<&str, char> {
    char(expected).parse(sparql_skip_ws(input))
}

pub(super) fn sparql_variable(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let Some(sigil) = input.chars().next() else {
        return sparql_error(input, nom::error::ErrorKind::Eof);
    };
    if !matches!(sigil, '?' | '$') {
        return sparql_error(input, nom::error::ErrorKind::Char);
    }
    let name_start = sigil.len_utf8();
    let mut name_end = name_start;
    for (offset, character) in input[name_start..].char_indices() {
        if sparql_varname_char(character) {
            name_end = name_start + offset + character.len_utf8();
        } else {
            break;
        }
    }
    if name_end == name_start {
        return sparql_error(input, nom::error::ErrorKind::TakeWhile1);
    }
    Ok((&input[name_end..], &input[..name_end]))
}

/// A character allowed in a variable name (`VARNAME`)
pub(super) fn sparql_varname_char(character: char) -> bool {
    sparql_pn_chars_u(character)
        || character.is_ascii_digit()
        || matches!(
            character,
            '\u{00B7}' | '\u{0300}'..='\u{036F}' | '\u{203F}'..='\u{2040}'
        )
}

pub(super) fn sparql_unicode_escape_len(input: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let digits = match bytes.get(1) {
        Some(b'u') => 4,
        Some(b'U') => 8,
        _ => return None,
    };
    let end = 2 + digits;
    let hexadecimal = bytes.get(2..end)?;
    if !hexadecimal.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let value = u32::from_str_radix(&input[2..end], 16).ok()?;
    char::from_u32(value)?;
    Some(end)
}

pub(super) fn sparql_pn_chars_base(character: char) -> bool {
    character.is_ascii_alphabetic()
        || character.is_alphabetic()
        || matches!(
            character,
            '\u{00C0}'..='\u{00D6}'
                | '\u{00D8}'..='\u{00F6}'
                | '\u{00F8}'..='\u{02FF}'
                | '\u{0370}'..='\u{037D}'
                | '\u{037F}'..='\u{1FFF}'
                | '\u{200C}'..='\u{200D}'
                | '\u{2070}'..='\u{218F}'
                | '\u{2C00}'..='\u{2FEF}'
                | '\u{3001}'..='\u{D7FF}'
                | '\u{F900}'..='\u{FDCF}'
                | '\u{FDF0}'..='\u{FFFD}'
                | '\u{10000}'..='\u{EFFFF}'
        )
}

pub(super) fn sparql_pn_chars_u(character: char) -> bool {
    character == '_' || sparql_pn_chars_base(character)
}

pub(super) fn sparql_pn_chars(character: char) -> bool {
    sparql_pn_chars_u(character)
        || character.is_ascii_digit()
        || matches!(
            character,
            '-' | '\u{00B7}' | '\u{0300}'..='\u{036F}' | '\u{203F}'..='\u{2040}'
        )
}

pub(super) fn sparql_invalid_pn_prefix(prefix: &str) -> Option<&str> {
    let Some(first) = prefix.chars().next() else {
        return None;
    };
    if !sparql_pn_chars_base(first) {
        return Some(prefix);
    }

    let mut previous_was_dot = false;
    for (offset, character) in prefix[first.len_utf8()..].char_indices() {
        if character == '.' {
            previous_was_dot = true;
        } else if sparql_pn_chars(character) {
            previous_was_dot = false;
        } else {
            return Some(&prefix[first.len_utf8() + offset..]);
        }
    }
    previous_was_dot.then(|| &prefix[prefix.len() - 1..])
}

pub(super) fn sparql_iri(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    if !input.starts_with('<') {
        return sparql_error(input, nom::error::ErrorKind::Char);
    }

    let mut index = 1;
    while index < input.len() {
        let tail = &input[index..];
        if tail.starts_with('>') {
            let end = index + 1;
            return Ok((&input[end..], &input[..end]));
        }
        if tail.starts_with('\\') {
            let Some(escape_len) = sparql_unicode_escape_len(tail) else {
                return sparql_error(tail, nom::error::ErrorKind::Escaped);
            };
            index += escape_len;
            continue;
        }

        let character = tail.chars().next().expect("valid UTF-8 boundary");
        if character <= '\u{20}' || matches!(character, '<' | '"' | '{' | '}' | '|' | '^' | '`') {
            return sparql_error(tail, nom::error::ErrorKind::Verify);
        }
        index += character.len_utf8();
    }

    sparql_error(input, nom::error::ErrorKind::TakeUntil)
}

pub(super) fn sparql_blank_node(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let Some(body) = input.strip_prefix("_:") else {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    };
    let Some(first) = body.chars().next() else {
        return sparql_error(input, nom::error::ErrorKind::TakeWhile1);
    };
    if !(sparql_pn_chars_u(first) || first.is_ascii_digit()) {
        return sparql_error(body, nom::error::ErrorKind::Verify);
    }

    let mut index = first.len_utf8();
    let mut token_end = index;
    while index < body.len() {
        let character = body[index..].chars().next().expect("valid UTF-8 boundary");
        if sparql_pn_chars(character) {
            index += character.len_utf8();
            token_end = index;
        } else if character == '.' {
            index += 1;
        } else {
            break;
        }
    }

    Ok((&body[token_end..], &input[..2 + token_end]))
}

pub(super) fn sparql_prefixed_name(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let colon = input
        .char_indices()
        .find(|(_, character)| !(sparql_pn_chars(*character) || *character == '.'))
        .map_or(input.len(), |(offset, _)| offset);
    if !input[colon..].starts_with(':') {
        return sparql_error(input, nom::error::ErrorKind::Verify);
    }
    let prefix = &input[..colon];
    if let Some(offending) = sparql_invalid_pn_prefix(prefix) {
        return sparql_error(offending, nom::error::ErrorKind::Verify);
    }

    let local = &input[colon + 1..];
    let mut index = 0usize;
    let mut token_end = 0usize;
    let mut first = true;
    while index < local.len() {
        let tail = &local[index..];
        let character = tail.chars().next().expect("valid UTF-8 boundary");
        let ordinary = if first {
            sparql_pn_chars_u(character) || character.is_ascii_digit() || character == ':'
        } else {
            sparql_pn_chars(character) || character == ':'
        };
        if ordinary {
            index += character.len_utf8();
            token_end = index;
            first = false;
            continue;
        }
        if character == '.' {
            if first {
                break;
            }
            index += 1;
            continue;
        }
        if character == '%' {
            let escape = tail.as_bytes();
            if escape.len() < 3 || !escape[1].is_ascii_hexdigit() || !escape[2].is_ascii_hexdigit()
            {
                return sparql_error(tail, nom::error::ErrorKind::Escaped);
            }
            index += 3;
            token_end = index;
            first = false;
            continue;
        }
        if character == '\\' {
            let Some(escaped) = tail[1..].chars().next() else {
                return sparql_error(tail, nom::error::ErrorKind::Escaped);
            };
            if !matches!(
                escaped,
                '_' | '~'
                    | '.'
                    | '-'
                    | '!'
                    | '$'
                    | '&'
                    | '\''
                    | '('
                    | ')'
                    | '*'
                    | '+'
                    | ','
                    | ';'
                    | '='
                    | '/'
                    | '?'
                    | '#'
                    | '@'
                    | '%'
            ) {
                return sparql_error(tail, nom::error::ErrorKind::Escaped);
            }
            index += 1 + escaped.len_utf8();
            token_end = index;
            first = false;
            continue;
        }
        break;
    }

    let token_end = colon + 1 + token_end;
    Ok((&input[token_end..], &input[..token_end]))
}

pub(super) fn sparql_bare_identifier(input: &str) -> IResult<&str, &str> {
    identifier(sparql_skip_ws(input))
}

pub(super) fn sparql_numeric_literal(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let bytes = input.as_bytes();
    let mut index = usize::from(matches!(bytes.first(), Some(b'+') | Some(b'-')));
    let integer_start = index;
    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
    }
    let integer_digits = index - integer_start;
    let mut fractional_digits = 0;
    if bytes.get(index) == Some(&b'.') && bytes.get(index + 1).is_some_and(u8::is_ascii_digit) {
        index += 1;
        let fraction_start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        fractional_digits = index - fraction_start;
    } else if integer_digits > 0
        && bytes.get(index) == Some(&b'.')
        && matches!(bytes.get(index + 1), Some(b'e') | Some(b'E'))
    {
        // `1.e5`: a DOUBLE whose fraction is empty, accepted only when an exponent follows
        let mut exponent = index + 2;
        if matches!(bytes.get(exponent), Some(b'+') | Some(b'-')) {
            exponent += 1;
        }
        if bytes.get(exponent).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
    }
    if integer_digits == 0 && fractional_digits == 0 {
        return sparql_error(input, nom::error::ErrorKind::Digit);
    }
    if matches!(bytes.get(index), Some(b'e') | Some(b'E')) {
        let exponent_marker = index;
        index += 1;
        if matches!(bytes.get(index), Some(b'+') | Some(b'-')) {
            index += 1;
        }
        let exponent_start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if exponent_start == index {
            index = exponent_marker;
        }
    }
    if input[index..]
        .chars()
        .next()
        .is_some_and(|character| character.is_alphabetic() || character == '_')
    {
        return sparql_error(input, nom::error::ErrorKind::Verify);
    }
    Ok((&input[index..], &input[..index]))
}

pub(super) fn sparql_quoted_literal(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let Some(quote) = input
        .chars()
        .next()
        .filter(|quote| matches!(quote, '\'' | '"'))
    else {
        return sparql_error(input, nom::error::ErrorKind::Char);
    };
    let triple_quoted = input.starts_with(&quote.to_string().repeat(3));
    let delimiter_len = if triple_quoted { 3 } else { 1 };
    let delimiter = if quote == '"' {
        if triple_quoted {
            "\"\"\""
        } else {
            "\""
        }
    } else if triple_quoted {
        "'''"
    } else {
        "'"
    };

    let mut close_end = None;
    let mut index = delimiter_len;
    while index < input.len() {
        if input[index..].starts_with(delimiter) {
            close_end = Some(index + delimiter_len);
            break;
        }
        let character = input[index..].chars().next().expect("valid UTF-8 boundary");
        if !triple_quoted && matches!(character, '\r' | '\n') {
            return sparql_error(&input[index..], nom::error::ErrorKind::Escaped);
        }
        if character == '\\' {
            let escape = &input[index + 1..];
            let Some(escaped) = escape.chars().next() else {
                return sparql_error(&input[index..], nom::error::ErrorKind::Escaped);
            };
            let escape_len = match escaped {
                't' | 'b' | 'n' | 'r' | 'f' | '"' | '\'' | '\\' => escaped.len_utf8(),
                'u' | 'U' => {
                    let digits = if escaped == 'u' { 4 } else { 8 };
                    let hexadecimal = &escape[escaped.len_utf8()..];
                    if hexadecimal.len() < digits
                        || !hexadecimal.as_bytes()[..digits]
                            .iter()
                            .all(u8::is_ascii_hexdigit)
                    {
                        return sparql_error(&input[index..], nom::error::ErrorKind::Escaped);
                    }
                    let value = u32::from_str_radix(&hexadecimal[..digits], 16)
                        .expect("validated hexadecimal escape");
                    if char::from_u32(value).is_none() {
                        return sparql_error(&input[index..], nom::error::ErrorKind::Escaped);
                    }
                    escaped.len_utf8() + digits
                }
                _ => return sparql_error(&input[index..], nom::error::ErrorKind::Escaped),
            };
            index += 1 + escape_len;
            continue;
        }
        index += character.len_utf8();
    }
    let Some(mut literal_end) = close_end else {
        return sparql_error(input, nom::error::ErrorKind::Escaped);
    };

    let suffix = &input[literal_end..];
    if let Some(language) = suffix.strip_prefix('@') {
        let primary_end = language.bytes().take_while(u8::is_ascii_alphabetic).count();
        if primary_end == 0 {
            return sparql_error(suffix, nom::error::ErrorKind::Verify);
        }
        let mut language_end = primary_end;
        while language.as_bytes().get(language_end) == Some(&b'-') {
            let subtag_start = language_end + 1;
            let subtag_len = language[subtag_start..]
                .bytes()
                .take_while(u8::is_ascii_alphanumeric)
                .count();
            if subtag_len == 0 {
                return sparql_error(suffix, nom::error::ErrorKind::Verify);
            }
            language_end = subtag_start + subtag_len;
        }
        if language[language_end..]
            .chars()
            .next()
            .is_some_and(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
            })
        {
            return sparql_error(suffix, nom::error::ErrorKind::Verify);
        }
        literal_end += 1 + language_end;
    } else if let Some(datatype) = sparql_skip_ws(suffix).strip_prefix("^^") {
        let datatype = sparql_skip_ws(datatype);
        let (remaining, _) = sparql_iri(datatype).or_else(|_| sparql_prefixed_name(datatype))?;
        literal_end = input.len() - remaining.len();
    }

    Ok((&input[literal_end..], &input[..literal_end]))
}

thread_local! {
    static SPARQL_STRICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the parse in progress accepts only standard SPARQL 1.1, without Kolibrie's extensions
pub(super) fn sparql_strict() -> bool {
    SPARQL_STRICT.with(std::cell::Cell::get)
}

/// Sets the parse mode for the current thread until dropped, then restores the previous one
pub(super) struct SparqlModeGuard {
    previous: bool,
}

impl SparqlModeGuard {
    pub(super) fn enter(strict: bool) -> Self {
        Self {
            previous: SPARQL_STRICT.with(|mode| mode.replace(strict)),
        }
    }
}

impl Drop for SparqlModeGuard {
    fn drop(&mut self) {
        let previous = self.previous;
        SPARQL_STRICT.with(|mode| mode.set(previous));
    }
}

/// The text between `start` and `rest`, where `rest` is a suffix of `start`
pub(super) fn sparql_consumed<'a>(start: &'a str, rest: &str) -> &'a str {
    &start[..start.len() - rest.len()]
}

/// A rejection that stops the parse instead of letting an alternative be tried
pub(super) fn sparql_reject(at: &str) -> nom::Err<nom::error::Error<&str>> {
    nom::Err::Failure(nom::error::Error::new(at, nom::error::ErrorKind::Verify))
}

pub(super) fn sparql_failure<T>(at: &str) -> IResult<&str, T> {
    Err(sparql_reject(at))
}

/// Outcome of a static check the grammar alone cannot express
pub(super) type SparqlCheck<'a> = Result<(), nom::Err<nom::error::Error<&'a str>>>;

/// Whether `text` is exactly one token accepted by `parser`
pub(super) fn sparql_whole<'a>(
    text: &'a str,
    parser: fn(&'a str) -> IResult<&'a str, &'a str>,
) -> bool {
    parser(text).is_ok_and(|(rest, token)| rest.is_empty() && token.len() == text.len())
}

/// The variable's name without its `?` or `$` sigil, so `?x` and `$x` compare equal
pub(super) fn sparql_var_name(variable: &str) -> &str {
    &variable[1..]
}
