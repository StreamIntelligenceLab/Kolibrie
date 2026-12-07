"""SPARQL 1.2 RL: rule sets with negation and aggregation, materialised into the store"""

import kolibrie

EX = "http://example.org/"


def heading(text):
    print(f"\n-- {text} " + "-" * max(0, 68 - len(text)))


def tickets():
    database = kolibrie.KolibrieDB()
    database.parse_turtle(
        f"""@prefix ex: <{EX}> .
ex:t1 a ex:Ticket ; ex:assignee ex:ann .
ex:t2 a ex:Ticket .
ex:t3 a ex:Ticket ; ex:assignee ex:ann .
"""
    )
    return database


def negation_and_counting():
    heading("NOT and GROUP, stratified")
    database = tickets()
    added = database.materialize_srl(
        f"""PREFIX ex: <{EX}>
RULE {{ ?t a ex:Unassigned }} WHERE {{ ?t a ex:Ticket NOT {{ ?t ex:assignee ?who }} }}
RULE {{ ?who ex:load ?n }} WHERE {{ GROUP BY ?who {{ ?t ex:assignee ?who }} [ ?n := COUNT(*) ] }}
"""
    )
    print(f"  triples added: {added}")
    assert added == 2, added

    unassigned = database.exec_query(f"SELECT ?t WHERE {{ ?t a <{EX}Unassigned> }}")
    print(f"  unassigned: {unassigned}")
    assert unassigned == [[f"{EX}t2"]], unassigned


def a_rule_set_with_no_outcome():
    heading("A rule set that does not stratify")
    database = tickets()
    try:
        database.materialize_srl(
            f"""PREFIX ex: <{EX}>
RULE {{ ?t ex:open true }} WHERE {{ ?t a ex:Ticket NOT {{ ?t ex:open true }} }}
"""
        )
        raise AssertionError("an unstratifiable rule set should raise")
    except ValueError as error:
        print(f"  refused: {error}")


def over_named_graphs():
    heading("Rules over several named graphs, into another")
    database = kolibrie.KolibrieDB()
    database.parse_trig(
        f"""@prefix ex: <{EX}> .
ex:t9 a ex:Ticket .
ex:backlog {{ ex:t1 a ex:Ticket ; ex:assignee ex:ann . ex:t2 a ex:Ticket . }}
ex:sprint {{ ex:t3 a ex:Ticket . }}
ex:archive {{ ex:t4 a ex:Ticket . }}
"""
    )
    rules = f"""PREFIX ex: <{EX}>
RULE {{ ?t a ex:Unassigned }} WHERE {{ ?t a ex:Ticket NOT {{ ?t ex:assignee ?who }} }}
"""
    added = database.materialize_srl(
        rules, graphs=[f"{EX}backlog", f"{EX}sprint"], into=f"{EX}triage"
    )
    print(f"  triples added to ex:triage: {added}")
    assert added == 2, added

    found = sorted(
        database.exec_query(f"SELECT ?g ?t WHERE {{ GRAPH ?g {{ ?t a <{EX}Unassigned> }} }}")
    )
    print(f"  unassigned, by graph: {found}")
    assert found == [[f"{EX}triage", f"{EX}t2"], [f"{EX}triage", f"{EX}t3"]], found
    # the default graph's t9 and the archive's t4 are not read
    assert database.exec_query(f"SELECT ?t WHERE {{ ?t a <{EX}Unassigned> }}") == []

    added = database.materialize_srl(rules, graphs=["DEFAULT"])
    print(f"  the default graph alone, by name: {added} added")
    assert added == 1, added


if __name__ == "__main__":
    negation_and_counting()
    a_rule_set_with_no_outcome()
    over_named_graphs()
