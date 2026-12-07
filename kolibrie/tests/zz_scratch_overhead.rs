use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::execute;
use std::time::Instant;

#[test]
#[ignore]
fn totals() {
    let sets = std::env::var("ZZ_SETS").unwrap_or("b1,b4".into());
    for set in sets.split(",") {
        let mut db = KolibrieDB::new();
        db.parse_ntriples_and_add(&std::fs::read_to_string(format!("C:/Users/Lenovo/AppData/Local/Temp/claude/d06f8eb683ae5500/a0747029-563d-495b-8e3e-5f1da3557ee4/scratchpad/ovh/{set}.nt")).unwrap());
        let queries: Vec<String> = serde_json::from_str(&std::fs::read_to_string(format!("C:/Users/Lenovo/AppData/Local/Temp/claude/d06f8eb683ae5500/a0747029-563d-495b-8e3e-5f1da3557ee4/scratchpad/ovh/{set}_queries.json")).unwrap()).unwrap();
        for (qi, q) in queries.iter().enumerate() {
            for _ in 0..(n_warm(set)) { execute(q, &mut db).unwrap().into_rows(); }
            let n = if set == "b32" { 300 } else if set == "b16" { 600 } else { 3000 };
            let mut totals = Vec::with_capacity(n);
            let mut rows = 0;
            for _ in 0..n {
                let t = Instant::now();
                rows = execute(q, &mut db).unwrap().into_rows().len();
                totals.push(t.elapsed().as_nanos() as u64);
            }
            totals.sort();
            let mean = totals.iter().sum::<u64>() / n as u64;
            println!("{set} q{qi} rows={rows} median={:.1}us mean={:.1}us", totals[n/2] as f64/1e3, mean as f64/1e3);
        }
    }
}
fn n_warm(set: &str) -> usize { if set == "b32" || set == "b16" { 30 } else { 200 } }
