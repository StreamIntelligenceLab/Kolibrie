/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! `WINDOW` blocks, Kolibrie's extension for stream reasoning: finding them, and rewriting a rule
//! set so each triple's predicate names the window it is read in or concluded into

use crate::error::N3Error;
use crate::syntax::srl::{Element, Group, Negation, Rule, RuleSet, TriplesBlock};
use crate::syntax::{Node, Statement};

/// Whether any rule of the set has a `WINDOW` block in its body or its head
pub fn has_windows(set: &RuleSet) -> bool {
    fn any(elements: &[Element]) -> bool {
        elements.iter().any(|element| match element {
            Element::Window { .. } => true,
            Element::Negation(negation) => any(&negation.elements),
            Element::Group(group) => any(&group.pattern),
            _ => false,
        })
    }
    set.rules
        .iter()
        .any(|rule| !rule.head_windows.is_empty() || any(&rule.body))
}

/// Refuses a rule set with `WINDOW` blocks, which only a stream query gives a meaning to
pub(crate) fn refuse_windows(set: &RuleSet) -> Result<(), N3Error> {
    if has_windows(set) {
        return Err(N3Error::unsupported(
            "WINDOW blocks outside the RSP engine, which reads them in a stream query's windows",
        ));
    }
    Ok(())
}

/// The rule set with its `WINDOW` blocks removed and every triple's predicate replaced by what
/// `place` makes of it, given the window it is read in or concluded into, `None` outside any
///
/// # Errors
/// Returns [`N3Error::Unsupported`] for a triple whose predicate is a variable, which no window
/// can be told apart by, and whatever `place` returns
pub fn place_in_windows(set: &RuleSet, place: Place<'_>) -> Result<RuleSet, N3Error> {
    let mut rules = Vec::with_capacity(set.rules.len());
    for rule in &set.rules {
        let mut head = statements(&rule.head, None, place)?;
        for block in &rule.head_windows {
            head.extend(statements(&block.triples, Some(&block.window), place)?);
        }
        rules.push(Rule {
            name: rule.name.clone(),
            head,
            head_windows: Vec::new(),
            ground: rule.ground,
            body: elements(&rule.body, None, place)?,
        });
    }
    Ok(RuleSet {
        rules,
        data: statements(&set.data, None, place)?,
        imports: set.imports.clone(),
        prefixes: set.prefixes.clone(),
        base: set.base.clone(),
    })
}

/// What [`place_in_windows`] makes of a predicate, given the window it is in, `None` outside any
pub type Place<'a> = &'a mut dyn FnMut(Option<&str>, &str) -> Result<String, N3Error>;

fn statements(
    triples: &[Statement],
    window: Option<&str>,
    place: Place<'_>,
) -> Result<Vec<Statement>, N3Error> {
    triples
        .iter()
        .map(|statement| {
            let Node::Iri(predicate) = &statement.predicate else {
                return Err(N3Error::unsupported(format!(
                    "the variable predicate of {statement} in a rule that reads windows: a \
                     triple is placed in a window by its predicate"
                )));
            };
            Ok(Statement::new(
                statement.subject.clone(),
                Node::Iri(place(window, predicate)?),
                statement.object.clone(),
            ))
        })
        .collect()
}

fn elements(
    body: &[Element],
    window: Option<&str>,
    place: Place<'_>,
) -> Result<Vec<Element>, N3Error> {
    let mut out = Vec::with_capacity(body.len());
    for element in body {
        match element {
            Element::Triples(block) => out.push(Element::Triples(TriplesBlock {
                triples: statements(&block.triples, window, place)?,
                labels: block.labels.clone(),
            })),
            Element::Negation(negation) => out.push(Element::Negation(Negation {
                ground: negation.ground,
                elements: elements(&negation.elements, window, place)?,
            })),
            Element::Group(group) => out.push(Element::Group(Group {
                keys: group.keys.clone(),
                pattern: elements(&group.pattern, window, place)?,
                aggregates: group.aggregates.clone(),
            })),
            Element::Window {
                window: inner,
                elements: inside,
            } => out.extend(elements(inside, Some(inner), place)?),
            other => out.push(other.clone()),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_ruleset_with_windows;

    #[test]
    fn triples_are_placed_in_the_window_their_block_names() {
        let set = parse_ruleset_with_windows(
            "PREFIX : <http://e/>
             RULE { WINDOW :w1 { ?s :alarm ?b } ?s :seen true }
             WHERE { WINDOW :w1 { ?s :reading ?v NOT { ?s :ok true } } ?s :in ?b }",
            None,
        )
        .expect("parses");
        assert!(has_windows(&set));
        let placed = place_in_windows(&set, &mut |window, predicate| {
            Ok(format!("{}|{predicate}", window.unwrap_or("static")))
        })
        .expect("placed");
        assert!(!has_windows(&placed));
        let rule = &placed.rules[0];
        let predicates = |triples: &[Statement]| -> Vec<String> {
            triples.iter().map(|t| t.predicate.to_string()).collect()
        };
        assert_eq!(
            predicates(&rule.head),
            ["<static|http://e/seen>", "<http://e/w1|http://e/alarm>"]
        );
        let Element::Triples(read) = &rule.body[0] else {
            panic!("triples first");
        };
        assert_eq!(
            predicates(&read.triples),
            ["<http://e/w1|http://e/reading>"]
        );
        let Element::Negation(negation) = &rule.body[1] else {
            panic!("the negation, still in the window");
        };
        let Element::Triples(negated) = &negation.elements[0] else {
            panic!("negated triples");
        };
        assert_eq!(predicates(&negated.triples), ["<http://e/w1|http://e/ok>"]);
    }

    #[test]
    fn the_standard_parser_and_the_evaluator_refuse_window_blocks() {
        let text = "PREFIX : <http://e/> RULE { ?s :q 1 } WHERE { WINDOW :w { ?s :p 1 } }";
        assert!(crate::srl::parse_ruleset(text, None).is_err());
        let set = parse_ruleset_with_windows(text, None).expect("parses");
        let mut reasoner = crate::srl::SrlReasoner::new();
        assert!(matches!(reasoner.infer(&set), Err(N3Error::Unsupported(_))));
    }
}
