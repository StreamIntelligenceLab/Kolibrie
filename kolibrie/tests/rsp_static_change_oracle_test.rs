//! Cross-window reasoning held to an oracle while the static data changes: each report is
//! derived from scratch from the window contents and the static data at that report

use kolibrie::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine,
    ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

const QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :w1 ON :stream1 [RANGE 20 STEP 10]
FROM NAMED WINDOW :w2 ON :stream2 [RANGE 30 STEP 10]
WHERE {
    WINDOW :w1 { ?s <http://test/alarm> ?b . }
    WINDOW :w2 { ?s <http://test/alert> ?c . }
    ?b <http://test/inCampus> ?c .
}"#;

/// A window-to-window rule through static data, a rule concluding outside any window, and one
/// reading that conclusion back into a window
const RULES: &str = r#"
{ { ?s <http://test/reading> ?v } <urn:kolibrie:window> :w1 .
  { ?s <http://test/at> ?r } <urn:kolibrie:window> :w2 .
  ?r <http://test/inBuilding> ?b }
=> { { ?s <http://test/alarm> ?b } <urn:kolibrie:window> :w1 } .
{ { ?s <http://test/alarm> ?b } <urn:kolibrie:window> :w1 .
  ?b <http://test/inCampus> ?c }
=> { ?s <http://test/campusAlarm> ?c } .
{ ?s <http://test/campusAlarm> ?c .
  { ?s <http://test/at> ?r } <urn:kolibrie:window> :w2 }
=> { { ?s <http://test/alert> ?c } <urn:kolibrie:window> :w2 }
"#;

const TICKS: usize = 14;
const SENSORS: usize = 5;
const ROOMS: usize = 4;
const BUILDINGS: usize = 3;
const CAMPUSES: usize = 2;

/// A small deterministic generator, so a failing seed can be rerun
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

fn iri(name: &str, i: usize) -> String {
    format!("http://test/{name}{i}")
}

fn ntriple(s: &str, p: &str, o: &str) -> String {
    format!("<{s}> <http://test/{p}> <{o}> .")
}

/// How a tick changes the static data, through each way the engine offers
#[derive(Clone, Debug)]
enum StaticChange {
    Add(String),
    Remove(String),
    AddTriples(String),
    RemoveTriples(String),
    Update {
        delete: Option<String>,
        insert: Option<String>,
    },
}

/// Stream items of one tick, as (stream, N-Triple, timestamp), and its static changes
#[derive(Clone, Debug)]
struct Tick {
    items: Vec<(&'static str, String, usize)>,
    changes: Vec<StaticChange>,
}

/// The static facts, kept as the oracle sees them
#[derive(Clone, Default)]
struct StaticFacts {
    in_building: BTreeSet<(usize, usize)>,
    in_campus: BTreeSet<(usize, usize)>,
}

impl StaticFacts {
    fn initial() -> Self {
        StaticFacts {
            in_building: (0..ROOMS).map(|r| (r, r % BUILDINGS)).collect(),
            in_campus: (0..BUILDINGS).map(|b| (b, b % CAMPUSES)).collect(),
        }
    }

    fn ntriples(&self) -> String {
        let rooms = self
            .in_building
            .iter()
            .map(|&(r, b)| ntriple(&iri("r", r), "inBuilding", &iri("b", b)));
        let buildings = self
            .in_campus
            .iter()
            .map(|&(b, c)| ntriple(&iri("b", b), "inCampus", &iri("c", c)));
        rooms.chain(buildings).collect::<Vec<_>>().join("\n")
    }

    /// A random fact, as the triple text and the change it makes to the oracle's facts
    fn random_fact(rng: &mut Lcg) -> (String, bool, (usize, usize)) {
        if rng.below(2) == 0 {
            let (r, b) = (rng.below(ROOMS), rng.below(BUILDINGS));
            (
                ntriple(&iri("r", r), "inBuilding", &iri("b", b)),
                true,
                (r, b),
            )
        } else {
            let (b, c) = (rng.below(BUILDINGS), rng.below(CAMPUSES));
            (
                ntriple(&iri("b", b), "inCampus", &iri("c", c)),
                false,
                (b, c),
            )
        }
    }

    fn set(&mut self, in_building: bool, fact: (usize, usize), present: bool) {
        let facts = if in_building {
            &mut self.in_building
        } else {
            &mut self.in_campus
        };
        if present {
            facts.insert(fact);
        } else {
            facts.remove(&fact);
        }
    }
}

/// A random run, and the static facts in force at each tick's report
fn scenario(seed: u64) -> (Vec<Tick>, Vec<StaticFacts>) {
    let mut rng = Lcg(seed);
    let mut facts = StaticFacts::initial();
    let mut ticks = Vec::new();
    let mut in_force = Vec::new();
    for tick in 0..TICKS {
        let start = tick * 10 + 1;
        let mut items = Vec::new();
        for offset in 0..9 {
            let s = iri("s", rng.below(SENSORS));
            match rng.below(3) {
                0 => items.push((
                    "stream1",
                    ntriple(&s, "reading", &iri("v", tick)),
                    start + offset,
                )),
                1 => items.push((
                    "stream2",
                    ntriple(&s, "at", &iri("r", rng.below(ROOMS))),
                    start + offset,
                )),
                _ => {}
            }
        }
        // Both windows hold an item every tick, so both report every tick
        items.push((
            "stream1",
            ntriple(&iri("s", 0), "reading", &iri("v", tick)),
            start + 8,
        ));
        items.push((
            "stream2",
            ntriple(&iri("s", 0), "at", &iri("r", 0)),
            start + 8,
        ));
        let mut changes = Vec::new();
        for _ in 0..rng.below(3) {
            let (text, in_building, fact) = StaticFacts::random_fact(&mut rng);
            let change = match rng.below(6) {
                0 => {
                    facts.set(in_building, fact, true);
                    StaticChange::Add(text)
                }
                1 => {
                    facts.set(in_building, fact, false);
                    StaticChange::Remove(text)
                }
                2 => {
                    facts.set(in_building, fact, true);
                    StaticChange::AddTriples(text)
                }
                3 => {
                    facts.set(in_building, fact, false);
                    StaticChange::RemoveTriples(text)
                }
                4 => {
                    facts.set(in_building, fact, true);
                    StaticChange::Update {
                        delete: None,
                        insert: Some(text),
                    }
                }
                _ => {
                    let (other, other_in_building, other_fact) = StaticFacts::random_fact(&mut rng);
                    facts.set(in_building, fact, false);
                    facts.set(other_in_building, other_fact, true);
                    StaticChange::Update {
                        delete: Some(text),
                        insert: Some(other),
                    }
                }
            };
            changes.push(change);
        }
        ticks.push(Tick { items, changes });
        in_force.push(facts.clone());
    }
    (ticks, in_force)
}

/// The rows of the report closing at `close`, derived from scratch
fn oracle_rows(ticks: &[Tick], facts: &StaticFacts, close: usize) -> Vec<String> {
    let in_window = |stream: &str, width: usize| -> BTreeSet<(String, String, String)> {
        ticks
            .iter()
            .flat_map(|tick| &tick.items)
            .filter(|(s, _, ts)| *s == stream && *ts + width >= close && *ts < close)
            .map(|(_, text, _)| {
                let terms: Vec<&str> = text
                    .split_whitespace()
                    .take(3)
                    .map(|t| t.trim_matches(|c| c == '<' || c == '>'))
                    .collect();
                (terms[0].into(), terms[1].into(), terms[2].into())
            })
            .collect()
    };
    let w1 = in_window("stream1", 20);
    let w2 = in_window("stream2", 30);
    let index = |name: &str, i: usize| iri(name, i);
    let mut alarm = BTreeSet::new();
    for (s, _, _) in w1.iter().filter(|(_, p, _)| p.ends_with("/reading")) {
        for (s2, _, room) in w2.iter().filter(|(_, p, _)| p.ends_with("/at")) {
            for &(r, b) in &facts.in_building {
                if s == s2 && *room == index("r", r) {
                    alarm.insert((s.clone(), index("b", b)));
                }
            }
        }
    }
    let mut campus_alarm = BTreeSet::new();
    for (s, b) in &alarm {
        for &(fb, c) in &facts.in_campus {
            if *b == index("b", fb) {
                campus_alarm.insert((s.clone(), index("c", c)));
            }
        }
    }
    let located: BTreeSet<&String> = w2
        .iter()
        .filter(|(_, p, _)| p.ends_with("/at"))
        .map(|(s, _, _)| s)
        .collect();
    let alert: BTreeSet<_> = campus_alarm
        .into_iter()
        .filter(|(s, _)| located.contains(s))
        .collect();
    let mut rows = Vec::new();
    for (s, b) in &alarm {
        for (s2, c) in &alert {
            let campus_of_b = facts
                .in_campus
                .iter()
                .any(|&(fb, fc)| *b == index("b", fb) && *c == index("c", fc));
            if s == s2 && campus_of_b {
                rows.push(format!("b={b}|c={c}|s={s}"));
            }
        }
    }
    rows.sort();
    rows
}

fn apply(engine: &mut RSPEngine<Triple, Vec<(String, String)>>, change: &StaticChange) {
    match change {
        StaticChange::Add(text) => engine.add_static_ntriples(text),
        StaticChange::Remove(text) => {
            engine.remove_static_ntriples(text);
        }
        StaticChange::AddTriples(text) => {
            let triples = engine.parse_data(text);
            engine.add_static_triples(&triples);
        }
        StaticChange::RemoveTriples(text) => {
            let triples = engine.parse_data(text);
            engine.remove_static_triples(&triples);
        }
        StaticChange::Update { delete, insert } => {
            // The update parser takes one operation, so a change of both is one DELETE/INSERT
            let update = match (delete, insert) {
                (Some(d), Some(i)) => format!("DELETE {{ {d} }} INSERT {{ {i} }} WHERE {{ }}"),
                (Some(d), None) => format!("DELETE DATA {{ {d} }}"),
                (None, Some(i)) => format!("INSERT DATA {{ {i} }}"),
                (None, None) => return,
            };
            engine
                .update_static(&update)
                .unwrap_or_else(|e| panic!("{update}: {e}"));
        }
    }
}

/// The rows of each tick's report, from an engine fed `ticks`
fn engine_rows(mode: CrossWindowReasoningMode, ticks: &[Tick]) -> Vec<Vec<String>> {
    let results = Arc::new(Mutex::new(Vec::<Vec<(String, String)>>::new()));
    let sink = Arc::clone(&results);
    let initial = StaticFacts::initial().ntriples();
    let mut engine: RSPEngine<Triple, Vec<(String, String)>> = RSPBuilder::new()
        .add_rsp_ql_query(QUERY)
        .add_rules(RULES)
        .add_triples(&initial)
        .set_cross_window_reasoning_mode(mode)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |r: Vec<(String, String)>| sink.lock().unwrap().push(r)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(OperationMode::SingleThread)
        .build()
        .expect("builds");
    let mut reports = Vec::new();
    for (tick, step) in ticks.iter().enumerate() {
        // Half the changes land before the tick's items and half after, all before its report
        let (early, late) = step.changes.split_at(step.changes.len() / 2);
        early.iter().for_each(|change| apply(&mut engine, change));
        for (stream, text, ts) in &step.items {
            for triple in engine.parse_data(text) {
                engine.add_to_stream(stream, triple, *ts);
            }
        }
        late.iter().for_each(|change| apply(&mut engine, change));
        engine.advance_time(tick * 10 + 10);
        let mut rows: Vec<String> = results
            .lock()
            .unwrap()
            .drain(..)
            .map(|mut row| {
                row.sort();
                row.iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect();
        rows.sort();
        reports.push(rows);
    }
    reports
}

fn assert_matches_oracle(mode: CrossWindowReasoningMode) {
    let mut reports_with_rows = 0;
    let mut changes = 0;
    for seed in 0..30 {
        let (ticks, in_force) = scenario(seed);
        let actual = engine_rows(mode, &ticks);
        for (tick, facts) in in_force.iter().enumerate() {
            let expected = oracle_rows(&ticks, facts, tick * 10 + 10);
            reports_with_rows += usize::from(!expected.is_empty());
            assert_eq!(
                actual[tick],
                expected,
                "{mode:?}, seed {seed}, report closing at {}, static changes {:?}",
                tick * 10 + 10,
                ticks[tick].changes
            );
        }
        changes += ticks.iter().map(|tick| tick.changes.len()).sum::<usize>();
    }
    assert!(
        reports_with_rows > 100,
        "the runs derive rows: {reports_with_rows}"
    );
    assert!(changes > 200, "the runs change the static data: {changes}");
}

/// Naive cross-window reasoning reports, after every static change, what reasoning from scratch
/// over the windows and the current static data derives
#[test]
fn naive_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    assert_matches_oracle(CrossWindowReasoningMode::Naive);
}

/// Incremental cross-window reasoning reports, after every static change, what reasoning from
/// scratch over the windows and the current static data derives
#[test]
fn incremental_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    assert_matches_oracle(CrossWindowReasoningMode::Incremental);
}
