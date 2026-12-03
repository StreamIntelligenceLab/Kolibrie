"""Entailment the store keeps up to date as triples are added and removed"""

import kolibrie

EX = "http://example.org/"

RULES = f"""PREFIX ex: <{EX}>
RULE {{ ?x ex:ancestor ?y }} WHERE {{ ?x ex:parent ?y }}
RULE {{ ?x ex:ancestor ?z }} WHERE {{ ?x ex:ancestor ?y . ?y ex:ancestor ?z }}
RULE {{ ?x a ex:Root }} WHERE {{ ?x ex:parent ?y NOT {{ ?z ex:parent ?x }} }}
"""

ALL = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"


def heading(text):
    print(f"\n-- {text} " + "-" * max(0, 68 - len(text)))


def edge(child, parent):
    return f"<{EX}{child}> <{EX}parent> <{EX}{parent}> ."


def fresh(edges):
    """A new store holding `edges` and what the rules add to them once"""
    database = kolibrie.KolibrieDB()
    if edges:
        database.update(f"INSERT DATA {{ {' '.join(edges)} }}")
    database.materialize_srl(RULES)
    return sorted(database.exec_query(ALL))


def kept_up_to_date():
    heading("Each change, compared with entailing from scratch")
    database = kolibrie.KolibrieDB()
    database.set_entailment(RULES)
    assert database.has_entailment()
    edges = set()
    steps = [
        ("INSERT", ["a", "b"]),
        ("INSERT", ["b", "c"]),
        ("INSERT", ["c", "d"]),
        ("DELETE", ["b", "c"]),
        ("INSERT", ["x", "a"]),
        ("DELETE", ["a", "b"]),
        ("INSERT", ["b", "c"]),
    ]
    for operation, (child, parent) in steps:
        triple = edge(child, parent)
        database.update(f"{operation} DATA {{ {triple} }}")
        if operation == "INSERT":
            edges.add(triple)
        else:
            edges.discard(triple)
        rows = sorted(database.exec_query(ALL))
        assert rows == fresh(edges), (operation, child, parent, rows)
        print(f"  {operation} {child} parent {parent}: {len(rows)} triples, as from scratch")


def entailed_triples_stay():
    heading("Deleting an entailed triple")
    database = kolibrie.KolibrieDB()
    database.update(f"INSERT DATA {{ {edge('a', 'b')} }}")
    database.set_entailment(RULES)
    ancestor = f"<{EX}a> <{EX}ancestor> <{EX}b> ."
    database.update(f"DELETE DATA {{ {ancestor} }}")
    rows = database.exec_query(f"SELECT ?x WHERE {{ ?x <{EX}ancestor> <{EX}b> }}")
    assert rows == [[f"{EX}a"]], rows
    print("  still entailed while its support holds")
    database.clear_entailment()
    rows = database.exec_query(f"SELECT ?x WHERE {{ ?x <{EX}ancestor> ?y }}")
    assert rows == [], rows
    print("  gone once the entailment is cleared")


if __name__ == "__main__":
    kept_up_to_date()
    entailed_triples_stay()
