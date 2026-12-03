//! RSP queries over windows and static data held to an oracle while the static data changes:
//! each report is derived from scratch from the window contents and the static data at that
//! report, without rules and with each kind of cross-window reasoning, in both operation modes

use kolibrie::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, QueryExecutionMode, RSPBuilder, RSPEngine,
    ResultConsumer, SimpleR2R,
};
use shared::triple::Triple;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :w1 ON :stream1 [RANGE 20 STEP 10]
FROM NAMED WINDOW :w2 ON :stream2 [RANGE 30 STEP 10]
WHERE {
    WINDOW :w1 { ?s <http://test/alarm> ?b . }
    WINDOW :w2 { ?s <http://test/alert> ?c . }
    ?b <http://test/inCampus> ?c .
}"#;

/// The windows joined with two static patterns, without rules
const PLAIN_QUERY: &str = r#"REGISTER RSTREAM <http://out/stream> AS
SELECT *
FROM NAMED WINDOW :w1 ON :stream1 [RANGE 20 STEP 10]
FROM NAMED WINDOW :w2 ON :stream2 [RANGE 30 STEP 10]
WHERE {
    WINDOW :w1 { ?s <http://test/reading> ?v . }
    WINDOW :w2 { ?s <http://test/at> ?r . }
    ?r <http://test/inBuilding> ?b .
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

/// [`RULES`] with a negation that always holds, which the N3 reasoner derives from scratch
const FROM_SCRATCH_RULES: &str = r#"
@prefix log: <http://www.w3.org/2000/10/swap/log#> .
{ { ?s <http://test/reading> ?v } <urn:kolibrie:window> :w1 .
  { ?s <http://test/at> ?r } <urn:kolibrie:window> :w2 .
  ?r <http://test/inBuilding> ?b .
  ?scope log:notIncludes { ?s <http://test/never> ?x } }
=> { { ?s <http://test/alarm> ?b } <urn:kolibrie:window> :w1 } .
{ { ?s <http://test/alarm> ?b } <urn:kolibrie:window> :w1 .
  ?b <http://test/inCampus> ?c }
=> { ?s <http://test/campusAlarm> ?c } .
{ ?s <http://test/campusAlarm> ?c .
  { ?s <http://test/at> ?r } <urn:kolibrie:window> :w2 }
=> { { ?s <http://test/alert> ?c } <urn:kolibrie:window> :w2 }
"#;

/// [`RULES`] as a SPARQL 1.2 RL rule set, with `WINDOW` blocks: triple patterns only, which
/// incremental reasoning maintains
const SRL_RULES: &str = r#"
RULE { WINDOW :w1 { ?s <http://test/alarm> ?b } } WHERE {
  WINDOW :w1 { ?s <http://test/reading> ?v }
  WINDOW :w2 { ?s <http://test/at> ?r }
  ?r <http://test/inBuilding> ?b }
RULE { ?s <http://test/campusAlarm> ?c } WHERE {
  WINDOW :w1 { ?s <http://test/alarm> ?b }
  ?b <http://test/inCampus> ?c }
RULE { WINDOW :w2 { ?s <http://test/alert> ?c } } WHERE {
  ?s <http://test/campusAlarm> ?c
  WINDOW :w2 { ?s <http://test/at> ?r } }
"#;

/// [`SRL_RULES`] with a negation that always holds, which the SPARQL 1.2 RL engine derives from
/// scratch
const SRL_FROM_SCRATCH_RULES: &str = r#"
RULE { WINDOW :w1 { ?s <http://test/alarm> ?b } } WHERE {
  WINDOW :w1 { ?s <http://test/reading> ?v }
  WINDOW :w2 { ?s <http://test/at> ?r }
  ?r <http://test/inBuilding> ?b
  NOT { ?s <http://test/never> ?x } }
RULE { ?s <http://test/campusAlarm> ?c } WHERE {
  WINDOW :w1 { ?s <http://test/alarm> ?b }
  ?b <http://test/inCampus> ?c }
RULE { WINDOW :w2 { ?s <http://test/alert> ?c } } WHERE {
  ?s <http://test/campusAlarm> ?c
  WINDOW :w2 { ?s <http://test/at> ?r } }
"#;

/// What an engine reasons with
#[derive(Clone, Copy, Debug)]
enum Reasoning {
    /// [`PLAIN_QUERY`], without rules
    None,
    /// [`QUERY`] with [`RULES`], plain joins reasoned in this mode
    Datalog(CrossWindowReasoningMode),
    /// [`QUERY`] with [`FROM_SCRATCH_RULES`], which the N3 reasoner derives on every report
    /// unless the mode asks for delete and rederive
    FromScratch(Option<CrossWindowReasoningMode>),
    /// [`QUERY`] with [`SRL_RULES`], reasoned in this mode
    Srl(CrossWindowReasoningMode),
    /// [`QUERY`] with [`SRL_FROM_SCRATCH_RULES`], which the SPARQL 1.2 RL engine derives on every
    /// report unless the mode asks for delete and rederive
    SrlFromScratch(Option<CrossWindowReasoningMode>),
}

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

    /// A random fact, as the triple text and the change it makes to the oracle's facts; never
    /// `r0 inBuilding b0` or `b0 inCampus c0`, so sensor `s0`, at `r0` every tick, gives every
    /// report a row
    fn random_fact(rng: &mut Lcg) -> (String, bool, (usize, usize)) {
        loop {
            let fact = Self::any_fact(rng);
            if fact.2 != (0, 0) {
                return fact;
            }
        }
    }

    fn any_fact(rng: &mut Lcg) -> (String, bool, (usize, usize)) {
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

/// The rows of the report closing at `close` under `reasoning`, derived from scratch
fn oracle_rows(
    reasoning: Reasoning,
    ticks: &[Tick],
    facts: &StaticFacts,
    close: usize,
) -> Vec<String> {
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
    if let Reasoning::None = reasoning {
        let mut rows = Vec::new();
        for (s, _, v) in w1.iter().filter(|(_, p, _)| p.ends_with("/reading")) {
            for (s2, _, room) in w2.iter().filter(|(_, p, _)| p.ends_with("/at")) {
                for &(r, b) in facts.in_building.iter().filter(|_| s == s2) {
                    for &(fb, c) in facts.in_campus.iter().filter(|&&(fb, _)| fb == b) {
                        if *room == index("r", r) {
                            let (b, c) = (index("b", fb), index("c", c));
                            rows.push(format!("b={b}|c={c}|r={room}|s={s}|v={v}"));
                        }
                    }
                }
            }
        }
        rows.sort();
        return rows;
    }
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

fn build(
    reasoning: Reasoning,
    operation_mode: OperationMode,
    mode: Option<CrossWindowReasoningMode>,
) -> Result<
    (
        RSPEngine<Triple, Vec<(String, String)>>,
        Arc<Mutex<Vec<Vec<(String, String)>>>>,
    ),
    String,
> {
    let results = Arc::new(Mutex::new(Vec::<Vec<(String, String)>>::new()));
    let sink = Arc::clone(&results);
    let initial = StaticFacts::initial().ntriples();
    let (query, rules, srl) = match reasoning {
        Reasoning::None => (PLAIN_QUERY, "", None),
        Reasoning::Datalog(_) => (QUERY, RULES, None),
        Reasoning::FromScratch(_) => (QUERY, FROM_SCRATCH_RULES, None),
        Reasoning::Srl(_) => (QUERY, "", Some(SRL_RULES)),
        Reasoning::SrlFromScratch(_) => (QUERY, "", Some(SRL_FROM_SCRATCH_RULES)),
    };
    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(query)
        .add_rules(rules)
        .add_triples(&initial)
        .add_consumer(ResultConsumer {
            function: Arc::new(move |r: Vec<(String, String)>| sink.lock().unwrap().push(r)),
        })
        .add_r2r(Box::new(SimpleR2R::with_execution_mode(
            QueryExecutionMode::Volcano,
        )))
        .set_operation_mode(operation_mode);
    if let Some(mode) = mode {
        builder = builder.set_cross_window_reasoning_mode(mode);
    }
    if let Some(srl) = srl {
        builder = builder.add_srl_rules(srl);
    }
    Ok((builder.build()?, results))
}

/// The rows of each tick's report, from an engine fed `ticks`; reports arrive on other threads
/// in multi-threaded mode, so each tick waits for the `expected` rows before the static data
/// changes again, and rows reported late fail the next tick
fn engine_rows(
    reasoning: Reasoning,
    operation_mode: OperationMode,
    ticks: &[Tick],
    expected: &[usize],
) -> Vec<Vec<String>> {
    let mode = match reasoning {
        Reasoning::Datalog(mode) | Reasoning::Srl(mode) => Some(mode),
        Reasoning::FromScratch(mode) | Reasoning::SrlFromScratch(mode) => mode,
        Reasoning::None => None,
    };
    let (mut engine, results) = build(reasoning, operation_mode, mode).expect("builds");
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
        let deadline = Instant::now() + Duration::from_secs(5);
        while results.lock().unwrap().len() < expected[tick] && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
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
    engine.stop();
    reports
}

fn assert_matches_oracle(reasoning: Reasoning, operation_mode: OperationMode, seeds: u64) {
    let mut reports_with_rows = 0;
    let mut changes = 0;
    for seed in 0..seeds {
        let (ticks, in_force) = scenario(seed);
        let expected: Vec<Vec<String>> = in_force
            .iter()
            .enumerate()
            .map(|(tick, facts)| oracle_rows(reasoning, &ticks, facts, tick * 10 + 10))
            .collect();
        let counts: Vec<usize> = expected.iter().map(Vec::len).collect();
        let actual = engine_rows(reasoning, operation_mode, &ticks, &counts);
        for (tick, expected) in expected.iter().enumerate() {
            reports_with_rows += usize::from(!expected.is_empty());
            assert_eq!(
                &actual[tick],
                expected,
                "{reasoning:?}, {operation_mode:?}, seed {seed}, report closing at {}, static \
                 changes {:?}",
                tick * 10 + 10,
                ticks[tick].changes
            );
        }
        changes += ticks.iter().map(|tick| tick.changes.len()).sum::<usize>();
    }
    let reports = seeds as usize * TICKS;
    assert_eq!(reports_with_rows, reports, "every report has a row");
    assert!(
        changes >= reports / 2,
        "the runs change the static data: {changes}"
    );
}

const SINGLE: OperationMode = OperationMode::SingleThread;
const MULTI: OperationMode = OperationMode::MultiThread;
const NAIVE: Reasoning = Reasoning::Datalog(CrossWindowReasoningMode::Naive);
const INCREMENTAL: Reasoning = Reasoning::Datalog(CrossWindowReasoningMode::Incremental);
const DRED: Reasoning = Reasoning::Datalog(CrossWindowReasoningMode::Dred);
const N3_DRED: Reasoning = Reasoning::FromScratch(Some(CrossWindowReasoningMode::Dred));
const SRL_DRED: Reasoning = Reasoning::SrlFromScratch(Some(CrossWindowReasoningMode::Dred));

/// A query joining windows with static data, without rules, reports after every static change
/// what the oracle derives
#[test]
fn a_static_join_follows_static_changes_like_the_oracle() {
    assert_matches_oracle(Reasoning::None, SINGLE, 30);
}

/// Naive cross-window reasoning reports, after every static change, what reasoning from scratch
/// over the windows and the current static data derives
#[test]
fn naive_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    assert_matches_oracle(NAIVE, SINGLE, 30);
}

/// Incremental cross-window reasoning reports, after every static change, what reasoning from
/// scratch over the windows and the current static data derives
#[test]
fn incremental_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    assert_matches_oracle(INCREMENTAL, SINGLE, 30);
}

/// Delete-and-rederive cross-window reasoning reports, after every static change, what reasoning
/// from scratch over the windows and the current static data derives, for plain Datalog rules
/// and for N3 and SPARQL 1.2 RL rules with negation alike
#[test]
fn dred_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    for reasoning in [
        DRED,
        N3_DRED,
        SRL_DRED,
        Reasoning::Srl(CrossWindowReasoningMode::Dred),
    ] {
        assert_matches_oracle(reasoning, SINGLE, 30);
    }
}

/// Rules the N3 reasoner derives from scratch report, after every static change, what the
/// oracle derives
#[test]
fn n3_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    let incremental = build(
        Reasoning::FromScratch(None),
        SINGLE,
        Some(CrossWindowReasoningMode::Incremental),
    );
    assert!(
        incremental.is_err(),
        "the rules must take the N3 path, which refuses incremental reasoning"
    );
    assert_matches_oracle(Reasoning::FromScratch(None), SINGLE, 30);
}

/// SPARQL 1.2 RL rules of triple patterns only, reasoned incrementally or naively, report after
/// every static change what the oracle derives
#[test]
fn srl_cross_window_reasoning_follows_static_changes_like_the_oracle() {
    for mode in [
        CrossWindowReasoningMode::Incremental,
        CrossWindowReasoningMode::Naive,
    ] {
        assert_matches_oracle(Reasoning::Srl(mode), SINGLE, 30);
    }
}

/// SPARQL 1.2 RL rules with a negation, which the SPARQL 1.2 RL engine derives from scratch,
/// report after every static change what the oracle derives
#[test]
fn srl_from_scratch_reasoning_follows_static_changes_like_the_oracle() {
    let incremental = build(
        Reasoning::SrlFromScratch(None),
        SINGLE,
        Some(CrossWindowReasoningMode::Incremental),
    );
    assert!(
        incremental.is_err(),
        "the rules must take the SPARQL 1.2 RL path, which refuses incremental reasoning"
    );
    assert_matches_oracle(Reasoning::SrlFromScratch(None), SINGLE, 30);
}

/// The coordinator thread re-evaluates the static join after every static change, as the
/// single-threaded mode does
#[test]
fn every_kind_of_reasoning_follows_static_changes_in_multi_threaded_mode() {
    let srl_incremental = Reasoning::Srl(CrossWindowReasoningMode::Incremental);
    for reasoning in [
        Reasoning::None,
        NAIVE,
        INCREMENTAL,
        DRED,
        Reasoning::FromScratch(None),
        N3_DRED,
        srl_incremental,
        Reasoning::SrlFromScratch(None),
        SRL_DRED,
    ] {
        assert_matches_oracle(reasoning, MULTI, 8);
    }
}
