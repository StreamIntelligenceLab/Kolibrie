//! MNIST digits learned from pair sums alone, as in DeepProbLog's addition example.
//!
//! Training images get no digit label: consecutive images form a pair whose observed sum is
//! stored as `?q mnist:observedSum ?s`. The program's `TRAIN` raises the probability of the
//! derived `?q mnist:sum ?s`, which the N3 addition rule computes from the two predicted digits.
//! Digit accuracy is then measured on test images the model never saw.
//!
//! Arguments: `[dataset dir] [training pairs] [epochs] [test images] [seed]`

use std::{error::Error, fs, path::PathBuf, time::Instant};

use kolibrie::{
    database::KolibrieDB,
    ml_policy::MlExecutionContext,
    program::{compile_program_with_n3, execute_program, ProgramOptions},
};

include!("mnist_program.rs");
use mnist_program::*;

const PIXELS: usize = 784;

fn arg(index: usize, default: usize) -> Result<usize, Box<dyn Error>> {
    match std::env::args().nth(index) {
        Some(value) => Ok(value.parse()?),
        None => Ok(default),
    }
}

fn dataset_dir() -> PathBuf {
    std::env::args()
        .nth(1)
        .or_else(|| std::env::var("MNIST_DATASET_DIR").ok())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/sparql_syntax/ml_train/mnist-dataset"
            ))
        })
}

fn read_idx(dir: &PathBuf, stem: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    for name in [stem.replace("-idx", ".idx"), stem.to_string()] {
        let path = dir.join(&name);
        if path.is_file() {
            return Ok(fs::read(path)?);
        }
    }
    Err(format!("missing {stem} in {}", dir.display()).into())
}

fn be_u32(bytes: &[u8], offset: usize) -> usize {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ]) as usize
}

fn load_images(dir: &PathBuf, stem: &str, count: usize) -> Result<Vec<Vec<f64>>, Box<dyn Error>> {
    let raw = read_idx(dir, stem)?;
    if be_u32(&raw, 0) != 2051 || be_u32(&raw, 4) < count {
        return Err(format!("{stem} is not an IDX image file with {count} images").into());
    }
    Ok((0..count)
        .map(|i| {
            raw[16 + i * PIXELS..16 + (i + 1) * PIXELS]
                .iter()
                .map(|&p| p as f64 / 255.0)
                .collect()
        })
        .collect())
}

fn load_labels(dir: &PathBuf, stem: &str, count: usize) -> Result<Vec<usize>, Box<dyn Error>> {
    let raw = read_idx(dir, stem)?;
    if be_u32(&raw, 0) != 2049 || be_u32(&raw, 4) < count {
        return Err(format!("{stem} is not an IDX label file with {count} labels").into());
    }
    Ok(raw[8..8 + count].iter().map(|&l| l as usize).collect())
}

fn main() -> Result<(), Box<dyn Error>> {
    let dir = dataset_dir();
    let pairs = arg(2, 1500)?;
    let epochs = arg(3, 1)?;
    let test_count = arg(4, 1000)?;
    let seed = arg(5, 0)? as u64;

    let train_images = load_images(&dir, "train-images-idx3-ubyte", 2 * pairs)?;
    let train_labels = load_labels(&dir, "train-labels-idx1-ubyte", 2 * pairs)?;
    let test_images = load_images(&dir, "t10k-images-idx3-ubyte", test_count)?;
    let test_labels = load_labels(&dir, "t10k-labels-idx1-ubyte", test_count)?;

    let output = std::env::temp_dir().join(format!(
        "kolibrie-mnist-sum-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let mut db = KolibrieDB::with_ml_context(MlExecutionContext::trusted_local(&output)?);
    for (index, image) in train_images.iter().enumerate() {
        // No digit label: the only supervision is the sum of each pair
        load_image(&mut db, &term(&format!("train/{index}")), image, "train", None);
    }
    for k in 0..pairs {
        let query = term(&format!("trainpair/{k}"));
        load_pair(
            &mut db,
            &query,
            &term(&format!("train/{}", 2 * k)),
            &term(&format!("train/{}", 2 * k + 1)),
        );
        db.add_triple_parts(
            &query,
            OBSERVED_SUM,
            &sum_term(train_labels[2 * k] + train_labels[2 * k + 1]),
        );
    }
    for (index, image) in test_images.iter().enumerate() {
        load_image(&mut db, &image_term(index), image, "test", None);
    }

    let text = sum_program(0.001, epochs, 2, "digit_net_sum.bin", "test");
    let started = Instant::now();
    let program = compile_program_with_n3(&text, ADDITION_RULE, &db.ml_context())?;
    let options = ProgramOptions {
        training_seed: Some(seed),
        required_choices: Some(
            (0..test_count)
                .map(|i| (DIGIT.to_string(), image_term(i)))
                .collect(),
        ),
        ..Default::default()
    };
    let result = execute_program(&mut db, &program, &options)?;
    let timings = result.timings().clone();
    println!(
        "{pairs} training pairs ({} images, no digit labels), {epochs} epoch(s), seed {seed}",
        2 * pairs
    );
    println!(
        "Executed in {:.2}s: training {:.2}s, ML.PREDICT {:.3}s",
        started.elapsed().as_secs_f64(),
        timings.training.as_secs_f64(),
        timings.neural_inference.as_secs_f64(),
    );

    let mut hits = 0;
    for (index, label) in test_labels.iter().enumerate() {
        let probabilities = result
            .snapshot()
            .distribution(DIGIT, &image_term(index))
            .ok_or("missing prediction")?;
        let best = (0..10)
            .max_by(|a, b| probabilities[*a].total_cmp(&probabilities[*b]))
            .unwrap();
        hits += usize::from(best == *label);
    }
    println!(
        "Digit accuracy on {test_count} test images: {hits}/{test_count} ({:.1}%)",
        100.0 * hits as f64 / test_count as f64
    );
    Ok(())
}
