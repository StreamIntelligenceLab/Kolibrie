#[allow(dead_code, unreachable_pub)]
mod mnist_program {
    use std::collections::BTreeMap;

    use kolibrie::database::KolibrieDB;

    pub const MNIST: &str = "http://mnist/";
    pub const DIGIT: &str = "http://mnist/digit";
    pub const SUM: &str = "http://mnist/sum";
    pub const ANSWER: &str = "http://mnist/answer";
    pub const LEFT: &str = "http://mnist/left";
    pub const RIGHT: &str = "http://mnist/right";
    pub const LABEL: &str = "http://mnist/label";
    pub const SPLIT: &str = "http://mnist/split";
    pub const OBSERVED_SUM: &str = "http://mnist/observedSum";
    pub const ANSWER_KINDS: [&str; 6] = [
        "even",
        "prime",
        "evenOrPrime",
        "evenAndPrime",
        "repeatEven",
        "contradiction",
    ];

    pub const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";
    pub const PRIMES: &str = "http://mnist/primes";
    pub const CONTAINS: &str = "http://mnist/contains";

    /// Prefixes of the Kolibrie program text: the neural statements and the baseline RULE
    pub const PREFIXES: &str = "PREFIX mnist: <http://mnist/>\nPREFIX : <http://mnist/rules/>\n";

    /// The N3 addition rule, `mnist_addition_rule.n3`
    pub const ADDITION_RULE: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/sparql_syntax/ml_train/mnist_addition_rule.n3"
    ));

    /// The N3 checks on the left image, `mnist_check_rules.n3`
    pub const CHECK_RULES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/sparql_syntax/ml_train/mnist_check_rules.n3"
    ));

    /// The reference rules: one N3 document, the two files one after the other. A program
    /// takes it apart from its Kolibrie statements, through `compile_program_with_n3`
    pub const N3_RULES: &str = concat!(
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/sparql_syntax/ml_train/mnist_addition_rule.n3"
        )),
        "\n",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/sparql_syntax/ml_train/mnist_check_rules.n3"
        ))
    );

    /// The former encoding of addition, kept as a regression baseline: a RULE joining against
    /// the 100 facts of [`addition_table`], loaded with [`load_addition_table`]. It runs with
    /// [`CHECK_RULES`] as its N3 rules
    pub const TABLE_PROGRAM: &str = r#"PREFIX mnist: <http://mnist/>
PREFIX : <http://mnist/rules/>

RULE :Addition PROB(combination=sdd) :-
CONSTRUCT { ?q mnist:sum ?s . }
WHERE {
    ?q mnist:left ?x .
    ?q mnist:right ?y .
    ?x mnist:digit ?a .
    ?y mnist:digit ?b .
    ?t mnist:addend1 ?a .
    ?t mnist:addend2 ?b .
    ?t mnist:total ?s .
}
"#;

    pub const SUM_ANNOTATIONS: &str = "PREFIX mnist: <http://mnist/>\nPREFIX prob: <http://www.w3.org/ns/prob#>\nSELECT ?q ?s ?p WHERE { << ?q mnist:sum ?s >> prob:value ?p . }";
    pub const ANSWER_ANNOTATIONS: &str = "PREFIX mnist: <http://mnist/>\nPREFIX prob: <http://www.w3.org/ns/prob#>\nSELECT ?q ?k ?p WHERE { << ?q mnist:answer ?k >> prob:value ?p . }";

    pub fn term(local: &str) -> String {
        format!("{MNIST}{local}")
    }

    /// An integer as Kolibrie spells the literal `3`, i.e. "3"^^xsd:integer
    pub fn integer(value: usize) -> String {
        format!("\"{value}\"^^<{XSD_INTEGER}>")
    }

    /// The object of `?image mnist:digit ?d`: the digit itself, as DeepProbLog's
    /// `nn(mnist_net,[X],Y,[0,...,9]) :: digit(X,Y)` gives it
    pub fn digit_label(digit: usize) -> String {
        integer(digit)
    }

    pub fn digit_labels() -> Vec<String> {
        (0..10).map(digit_label).collect()
    }

    pub fn sum_term(sum: usize) -> String {
        integer(sum)
    }

    pub fn image_term(index: usize) -> String {
        term(&format!("img/{index}"))
    }

    pub fn pair_term(index: usize) -> String {
        term(&format!("q/{index}"))
    }

    pub fn addition_table() -> Vec<(String, String, String)> {
        let mut rows = Vec::with_capacity(300);
        for a in 0..10 {
            for b in 0..10 {
                let fact = term(&format!("add/{a}_{b}"));
                rows.push((fact.clone(), term("addend1"), digit_label(a)));
                rows.push((fact.clone(), term("addend2"), digit_label(b)));
                rows.push((fact, term("total"), sum_term(a + b)));
            }
        }
        rows
    }

    pub fn validate_addition_table(rows: &[(String, String, String)]) -> Result<(), String> {
        let mut facts: BTreeMap<&str, (Vec<&str>, Vec<&str>, Vec<&str>)> = BTreeMap::new();
        for (subject, predicate, object) in rows {
            let entry = facts.entry(subject.as_str()).or_default();
            match predicate.strip_prefix(MNIST) {
                Some("addend1") => entry.0.push(object),
                Some("addend2") => entry.1.push(object),
                Some("total") => entry.2.push(object),
                _ => return Err(format!("unexpected addition-table predicate {predicate}")),
            }
        }
        let labels = digit_labels();
        let digit = |value: &str| labels.iter().position(|label| label == value);
        let mut totals: BTreeMap<(usize, usize), Vec<&str>> = BTreeMap::new();
        for (fact, (left, right, total)) in &facts {
            let ([left], [right], [total]) = (left.as_slice(), right.as_slice(), total.as_slice())
            else {
                return Err(format!(
                    "{fact} needs exactly one addend1, addend2 and total"
                ));
            };
            let (Some(a), Some(b)) = (digit(left), digit(right)) else {
                return Err(format!("{fact} has an addend outside the digit domain"));
            };
            totals.entry((a, b)).or_default().push(total);
        }
        for a in 0..10 {
            for b in 0..10 {
                match totals.get(&(a, b)).map(Vec::as_slice) {
                    Some([total]) if *total == sum_term(a + b) => {}
                    Some([total]) => return Err(format!("{a}+{b} has total {total}")),
                    Some(many) => return Err(format!("{a}+{b} has {} totals", many.len())),
                    None => return Err(format!("{a}+{b} has no total")),
                }
            }
        }
        if totals.len() != 100 {
            return Err(format!(
                "expected 100 ordered pairs, found {}",
                totals.len()
            ));
        }
        Ok(())
    }

    /// The background facts the N3 rules read: which digits are prime. Addition and parity are
    /// computed by math: built-ins, so they need no facts
    pub fn knowledge_triples() -> Vec<(String, String, String)> {
        [2, 3, 5, 7]
            .into_iter()
            .map(|digit| (PRIMES.to_string(), CONTAINS.to_string(), integer(digit)))
            .collect()
    }

    pub fn load_knowledge(db: &mut KolibrieDB) -> Result<(), String> {
        for (subject, predicate, object) in &knowledge_triples() {
            db.add_triple_parts(subject, predicate, object);
        }
        Ok(())
    }

    /// The 100 addition facts [`TABLE_PROGRAM`] joins against, checked before loading
    pub fn load_addition_table(db: &mut KolibrieDB) -> Result<(), String> {
        let rows = addition_table();
        validate_addition_table(&rows)?;
        for (subject, predicate, object) in &rows {
            db.add_triple_parts(subject, predicate, object);
        }
        Ok(())
    }

    pub fn load_pair(db: &mut KolibrieDB, query: &str, left: &str, right: &str) {
        db.add_triple_parts(query, LEFT, left);
        db.add_triple_parts(query, RIGHT, right);
    }

    pub fn answer_targets(query: &str) -> Vec<(String, String, String)> {
        (0..19)
            .map(|sum| (query.to_string(), SUM.to_string(), sum_term(sum)))
            .chain(
                ANSWER_KINDS
                    .iter()
                    .map(|kind| (query.to_string(), ANSWER.to_string(), term(kind))),
            )
            .collect()
    }

    pub fn load_image(
        db: &mut KolibrieDB,
        image: &str,
        pixels: &[f64],
        split: &str,
        label: Option<usize>,
    ) {
        db.add_triple_parts(image, SPLIT, &term(split));
        if let Some(label) = label {
            db.add_triple_parts(image, LABEL, &digit_label(label));
        }
        for (index, pixel) in pixels.iter().enumerate() {
            db.add_triple_parts(image, &term(&format!("p{index}")), &pixel.to_string());
        }
    }

    pub fn neural_program(
        learning_rate: f64,
        epochs: usize,
        batch_size: usize,
        save_to: &str,
        predict_split: &str,
    ) -> String {
        format!(
            "{PREFIXES}\n{}",
            neural_statements(learning_rate, epochs, batch_size, save_to, predict_split)
        )
    }

    pub fn neural_statements(
        learning_rate: f64,
        epochs: usize,
        batch_size: usize,
        save_to: &str,
        predict_split: &str,
    ) -> String {
        statements(
            DIGIT_TRAINING,
            learning_rate,
            epochs,
            batch_size,
            save_to,
            predict_split,
        )
    }

    /// The images with a digit label, each supervised by its own digit
    const DIGIT_TRAINING: &str = r#"DATA {
        ?sample mnist:split mnist:train .
        ?sample mnist:label ?label .
    }
    LABEL ?label
    TARGET { ?sample mnist:digit ?label }"#;

    /// Pairs with an observed sum and no digit label: the model learns from the sum the
    /// addition rule derives, as DeepProbLog's addition(X,Y,Z) example does. The observed value
    /// sits on mnist:observedSum, so the target mnist:sum is derived and scored, never asserted
    const SUM_TRAINING: &str = r#"DATA {
        ?q mnist:observedSum ?s .
    }
    LABEL ?s
    TARGET { ?q mnist:sum ?s }"#;

    /// As [`neural_program`], trained from pair sums alone; run it with [`ADDITION_RULE`]
    pub fn sum_program(
        learning_rate: f64,
        epochs: usize,
        batch_size: usize,
        save_to: &str,
        predict_split: &str,
    ) -> String {
        format!(
            "{PREFIXES}\n{}",
            statements(
                SUM_TRAINING,
                learning_rate,
                epochs,
                batch_size,
                save_to,
                predict_split,
            )
        )
    }

    fn statements(
        training: &str,
        learning_rate: f64,
        epochs: usize,
        batch_size: usize,
        save_to: &str,
        predict_split: &str,
    ) -> String {
        let patterns = (0..784)
            .map(|j| format!("?sample mnist:p{j} ?p{j} ."))
            .collect::<Vec<_>>()
            .join("\n        ");
        let features = (0..784).map(|j| format!("?p{j}")).collect::<Vec<_>>();
        let labels = (0..10)
            .map(|d| d.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            r#"MODEL "digit_net" {{
    ARCH MLP {{ HIDDEN [64, 32] }}
    OUTPUT EXCLUSIVE {{ {labels} }}
}}

NEURAL RELATION mnist:digit USING MODEL "digit_net" {{
    INPUT {{
        {patterns}
    }}
    FEATURES {{ {feature_list} }}
}}

TRAIN NEURAL RELATION mnist:digit {{
    {training}
    LOSS cross_entropy
    OPTIMIZER adam
    LEARNING_RATE {learning_rate}
    EPOCHS {epochs}
    BATCH_SIZE {batch_size}
    SAVE_TO "{save_to}"
}}

ML.PREDICT(MODEL "digit_net",
    INPUT {{
        SELECT ?sample {feature_select}
        WHERE {{
        ?sample mnist:split mnist:{predict_split} .
        {patterns}
        }}
    }},
    OUTPUT ?digit DISTRIBUTION
)
"#,
            feature_list = features.join(", "),
            feature_select = features.join(" "),
        )
    }
}
