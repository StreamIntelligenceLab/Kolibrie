/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! RDF terms as the evaluation tests compare them: N-Triples and TSV term syntax, and Kolibrie's
//! own spelling, all read into [`Node`]

use n3::syntax::Node;

/// The XML Schema namespace
pub const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

/// The node with the differences RDF 1.1 does not count removed: `xsd:string` is a plain
/// literal, `rdf:langString` is implied by a language tag, and tags compare case-insensitively
pub fn normalize(node: Node) -> Node {
    match node {
        Node::Literal {
            lexical,
            datatype,
            language,
        } => {
            let language = language.map(|tag| tag.to_ascii_lowercase());
            let datatype = if language.is_some() {
                None
            } else {
                datatype.filter(|datatype| *datatype != format!("{XSD}string"))
            };
            Node::Literal {
                lexical,
                datatype,
                language,
            }
        }
        other => other,
    }
}

/// A plain or typed literal node
pub fn literal(lexical: &str, datatype: Option<&str>, language: Option<&str>) -> Node {
    normalize(Node::Literal {
        lexical: lexical.to_string(),
        datatype: datatype.map(str::to_string),
        language: language.map(str::to_string),
    })
}

/// A term as Kolibrie spells it in a solution or a dump
pub fn from_kolibrie(spelling: &str) -> Result<Node, String> {
    let text = shared::rdf_term::to_ntriples_term(spelling);
    let (node, rest) = read_term(&text)?;
    if !rest.trim().is_empty() {
        return Err(format!("trailing text after term {spelling:?}"));
    }
    Ok(normalize(node))
}

/// One term at the start of `input`, in N-Triples syntax or as a bare Turtle number or boolean,
/// and the text after it
pub fn read_term(input: &str) -> Result<(Node, &str), String> {
    let input = input.trim_start();
    if let Some(rest) = input.strip_prefix('<') {
        let end = rest.find('>').ok_or("unterminated IRI")?;
        return Ok((Node::Iri(unescape(&rest[..end])?), &rest[end + 1..]));
    }
    if let Some(rest) = input.strip_prefix("_:") {
        let mut end = rest
            .char_indices()
            .find(|(_, c)| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '.')))
            .map_or(rest.len(), |(index, _)| index);
        while end > 0 && rest[..end].ends_with('.') {
            end -= 1;
        }
        return Ok((Node::Blank(rest[..end].to_string()), &rest[end..]));
    }
    if input.starts_with('"') || input.starts_with('\'') {
        return read_literal(input);
    }
    let end = input
        .find(|c: char| c.is_whitespace())
        .unwrap_or(input.len());
    let token = &input[..end];
    let token = token.strip_suffix('.').unwrap_or(token);
    let node = bare_literal(token).ok_or_else(|| format!("not a term: {token:?}"))?;
    Ok((node, &input[token.len()..]))
}

/// A bare Turtle number or boolean as the typed literal it abbreviates
fn bare_literal(token: &str) -> Option<Node> {
    let datatype = if token == "true" || token == "false" {
        "boolean"
    } else {
        let digits = token.trim_start_matches(['+', '-']);
        if digits.is_empty() {
            return None;
        }
        let valid = digits
            .chars()
            .all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'));
        if !valid || !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
            return None;
        }
        if digits.contains(['e', 'E']) {
            "double"
        } else if digits.contains('.') {
            "decimal"
        } else {
            "integer"
        }
    };
    Some(literal(token, Some(&format!("{XSD}{datatype}")), None))
}

fn read_literal(input: &str) -> Result<(Node, &str), String> {
    let quote = input.chars().next().unwrap();
    let long = input.starts_with(&quote.to_string().repeat(3));
    let delimiter = if long {
        quote.to_string().repeat(3)
    } else {
        quote.to_string()
    };
    let body = &input[delimiter.len()..];
    let mut escaped = false;
    let mut end = None;
    for (index, character) in body.char_indices() {
        if escaped {
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if body[index..].starts_with(&delimiter) {
            end = Some(index);
            break;
        }
    }
    let end = end.ok_or("unterminated literal")?;
    let lexical = unescape(&body[..end])?;
    let rest = &body[end + delimiter.len()..];
    if let Some(after) = rest.strip_prefix('@') {
        let tag_end = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
            .unwrap_or(after.len());
        return Ok((
            literal(&lexical, None, Some(&after[..tag_end])),
            &after[tag_end..],
        ));
    }
    if let Some(after) = rest.strip_prefix("^^") {
        let (datatype, after) = read_term(after)?;
        let Node::Iri(datatype) = datatype else {
            return Err("a datatype must be an IRI".to_string());
        };
        return Ok((literal(&lexical, Some(&datatype), None), after));
    }
    Ok((literal(&lexical, None, None), rest))
}

/// The text with N-Triples string escapes resolved
fn unescape(text: &str) -> Result<String, String> {
    let mut output = String::with_capacity(text.len());
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            output.push(character);
            continue;
        }
        let escape = characters.next().ok_or("dangling escape")?;
        let resolved = match escape {
            't' => '\t',
            'b' => '\u{8}',
            'n' => '\n',
            'r' => '\r',
            'f' => '\u{c}',
            '"' | '\'' | '\\' => escape,
            'u' | 'U' => {
                let width = if escape == 'u' { 4 } else { 8 };
                let hex: String = characters.by_ref().take(width).collect();
                u32::from_str_radix(&hex, 16)
                    .ok()
                    .and_then(char::from_u32)
                    .ok_or_else(|| format!("bad escape \\{escape}{hex}"))?
            }
            other => return Err(format!("unknown escape \\{other}")),
        };
        output.push(resolved);
    }
    Ok(output)
}

/// The terms of one N-Triples or N-Quads line, without its final `.`
pub fn read_quad_line(line: &str) -> Result<Vec<Node>, String> {
    let mut rest = line.trim();
    let mut terms = Vec::new();
    while !rest.is_empty() && rest != "." {
        let (node, after) = read_term(rest)?;
        terms.push(normalize(node));
        rest = after.trim_start();
    }
    Ok(terms)
}
