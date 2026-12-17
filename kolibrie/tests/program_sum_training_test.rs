#![cfg(feature = "ml")]

//! Training a neural relation from a statement the rules derive from its predictions, here the
//! sum of two classes, with no label for any single item

mod ml_local {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/common/ml_local.rs"
    ));
}

use kolibrie::database::KolibrieDB;
use kolibrie::program::{compile_program_with_n3, execute_program, ProgramError, ProgramOptions};
use ml::{MlpNeuralPredicate, OutputType};

const EX: &str = "http://example.org/";

fn ex(local: &str) -> String {
    format!("{EX}{local}")
}

fn integer(value: usize) -> String {
    format!("\"{value}\"^^<http://www.w3.org/2001/XMLSchema#integer>")
}

const SUM_RULE: &str = r#"@prefix ex: <http://example.org/> .
@prefix math: <http://www.w3.org/2000/10/swap/math#> .
{
    ?q ex:left ?x .
    ?q ex:right ?y .
    ?x ex:cls ?a .
    ?y ex:cls ?b .
    (?a ?b) math:sum ?s .
} => { ?q ex:sum ?s . } .
"#;

/// Class `class` with a little noise that differs per item
fn features(class: usize, item: usize) -> [f64; 3] {
    let mut values = [0.05 * ((item % 4) as f64) / 4.0; 3];
    values[class] = 1.0 - 0.1 * ((item % 3) as f64) / 3.0;
    values
}

fn add_item(db: &mut KolibrieDB, name: &str, split: &str, values: [f64; 3]) {
    let subject = ex(name);
    db.add_triple_parts(&subject, &ex("split"), &ex(split));
    for (index, value) in values.iter().enumerate() {
        db.add_triple_parts(&subject, &ex(&format!("x{index}")), &value.to_string());
    }
}

fn add_pair(db: &mut KolibrieDB, name: &str, left: &str, right: &str, sum: usize) {
    let pair = ex(name);
    db.add_triple_parts(&pair, &ex("left"), &ex(left));
    db.add_triple_parts(&pair, &ex("right"), &ex(right));
    db.add_triple_parts(&pair, &ex("observedSum"), &integer(sum));
}

fn add_eval_items(db: &mut KolibrieDB) {
    for class in 0..3 {
        add_item(db, &format!("e{class}"), "eval", features(class, 100 + class));
    }
}

fn program(save_to: &str, epochs: usize, target: &str) -> String {
    format!(
        r#"PREFIX ex: <http://example.org/>
MODEL "cls3" {{ ARCH MLP {{ HIDDEN [8] }} OUTPUT EXCLUSIVE {{ 0, 1, 2 }} }}
NEURAL RELATION ex:cls USING MODEL "cls3" {{
    INPUT {{ ?item ex:x0 ?x0 . ?item ex:x1 ?x1 . ?item ex:x2 ?x2 . }}
    FEATURES {{ ?x0, ?x1, ?x2 }}
}}
TRAIN NEURAL RELATION ex:cls {{
    DATA {{ ?q ex:observedSum ?s . }}
    LABEL ?s
    TARGET {{ {target} }}
    LOSS cross_entropy
    OPTIMIZER adam
    LEARNING_RATE 0.05
    EPOCHS {epochs}
    BATCH_SIZE 8
    SAVE_TO "{save_to}"
}}
ML.PREDICT(MODEL "cls3",
    INPUT {{ SELECT ?item ?x0 ?x1 ?x2 WHERE {{ ?item ex:split ex:eval . ?item ex:x0 ?x0 . ?item ex:x1 ?x1 . ?item ex:x2 ?x2 . }} }},
    OUTPUT ?c DISTRIBUTION)
"#
    )
}

fn options(seed: u64) -> ProgramOptions {
    ProgramOptions {
        training_seed: Some(seed),
        required_choices: Some((0..3).map(|c| (ex("cls"), ex(&format!("e{c}")))).collect()),
        ..Default::default()
    }
}

fn argmax(values: &[f64]) -> usize {
    values
        .iter()
        .enumerate()
        .max_by(|a, b| a.1.total_cmp(b.1))
        .map(|(index, _)| index)
        .unwrap()
}

#[test]
fn classes_are_learned_from_sums_alone() {
    let mut db = ml_local::database();
    let items: Vec<usize> = (0..12).map(|i| i % 3).collect();
    for (i, class) in items.iter().enumerate() {
        add_item(&mut db, &format!("t{i}"), "train", features(*class, i));
    }
    add_eval_items(&mut db);
    let mut pairs = 0;
    for i in 0..items.len() {
        for j in i + 1..items.len() {
            add_pair(
                &mut db,
                &format!("q{i}_{j}"),
                &format!("t{i}"),
                &format!("t{j}"),
                items[i] + items[j],
            );
            pairs += 1;
        }
    }
    assert_eq!(pairs, 66);

    let compiled = compile_program_with_n3(
        &program("sum_cls.bin", 30, "?q ex:sum ?s"),
        SUM_RULE,
        &db.ml_context(),
    )
    .unwrap();
    let result = execute_program(&mut db, &compiled, &options(7)).unwrap();
    for class in 0..3 {
        let distribution = result
            .snapshot()
            .distribution(&ex("cls"), &ex(&format!("e{class}")))
            .unwrap()
            .to_vec();
        assert_eq!(argmax(&distribution), class, "e{class}: {distribution:?}");
        assert!(distribution[class] > 0.8, "e{class}: {distribution:?}");
    }
}

/// Predictions of the model `seed` starts from, before any update
fn untrained(seed: u64) -> Vec<Vec<f64>> {
    let model = MlpNeuralPredicate::new_seeded(3, &[8], OutputType::Categorical(3), seed).unwrap();
    (0..3)
        .map(|class| {
            model
                .predict(&[features(class, 100 + class).to_vec()])
                .unwrap()
                .remove(0)
        })
        .collect()
}

fn self_pair_predictions(sum: usize, save_to: &str) -> Vec<Vec<f64>> {
    let mut db = ml_local::database();
    add_item(&mut db, "t0", "train", features(1, 0));
    add_eval_items(&mut db);
    add_pair(&mut db, "q0", "t0", "t0", sum);
    let compiled = compile_program_with_n3(
        &program(save_to, 5, "?q ex:sum ?s"),
        SUM_RULE,
        &db.ml_context(),
    )
    .unwrap();
    let result = execute_program(&mut db, &compiled, &options(3)).unwrap();
    (0..3)
        .map(|class| {
            result
                .snapshot()
                .distribution(&ex("cls"), &ex(&format!("e{class}")))
                .unwrap()
                .to_vec()
        })
        .collect()
}

#[test]
fn an_item_paired_with_itself_has_one_class() {
    // t0 + t0 = 1 needs two different classes for one item: impossible, so P(sum = 1) is zero
    // whatever the model says and training leaves it untouched. Read as two independent copies,
    // 0 + 1 would make it possible and training would move the model
    assert_eq!(self_pair_predictions(1, "self_odd.bin"), untrained(3));
    // An even sum is reachable (1 + 1), so the same run does train
    assert_ne!(self_pair_predictions(2, "self_even.bin"), untrained(3));
}

#[test]
fn a_target_no_rule_derives_is_rejected_before_training() {
    let mut db = ml_local::database();
    add_item(&mut db, "t0", "train", features(0, 0));
    add_eval_items(&mut db);
    add_pair(&mut db, "q0", "t0", "t0", 0);
    let compiled = compile_program_with_n3(
        &program("no_rule.bin", 1, "?q ex:total ?s"),
        SUM_RULE,
        &db.ml_context(),
    )
    .unwrap();
    let error = execute_program(&mut db, &compiled, &options(1)).unwrap_err();
    assert!(
        matches!(&error, ProgramError::Unsupported(message) if message.contains("no rule concludes")),
        "{error:?}"
    );
}

#[test]
fn an_asserted_target_is_rejected() {
    let mut db = ml_local::database();
    add_item(&mut db, "t0", "train", features(0, 0));
    add_eval_items(&mut db);
    add_pair(&mut db, "q0", "t0", "t0", 0);
    db.add_triple_parts(&ex("q0"), &ex("sum"), &integer(0));
    let compiled = compile_program_with_n3(
        &program("asserted.bin", 1, "?q ex:sum ?s"),
        SUM_RULE,
        &db.ml_context(),
    )
    .unwrap();
    let error = execute_program(&mut db, &compiled, &options(1)).unwrap_err();
    assert!(
        matches!(&error, ProgramError::Execution(message) if message.contains("asserted in the input")),
        "{error:?}"
    );
}
