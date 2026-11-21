// frugal: ISS-314  one adapter per library (DES-052): `process(rec, extract, checks, sums)` in the extract/5 rule of eval/benches/SPEC.md
// (adapters/hl7_parser_02.rs is the reference shape). --lib NAME (= manifest contestant name) selects one.
use crate::records::{number, number_f32};
use crate::{ExtractSum, Lib, Op, RUSTC};

pub mod er7_tree;
pub mod hl7_parser_02;
pub mod hl7_parser_03;
pub mod rust_hl7;
#[cfg(feature = "agpl")]
pub mod hl7v2;

/// extract/5 waveform class (literal `^`): the first MSH-9 is ORU^R01 (alone or followed by `^`) and the first OBR-4 starts with
/// `69121^MDC_OBS_WAVE_`.
#[inline]
pub fn wave_class(m9: &str, o4: &str) -> bool {
    (m9 == "ORU^R01" || m9.starts_with("ORU^R01^")) && o4.starts_with("69121^MDC_OBS_WAVE_")
}

/// extract/5 OBX-2 gate: None = add nothing; Some(true) = float32 (NA in the waveform class); Some(false) = double.
#[inline]
pub fn gate(t2: &str, wave: bool) -> Option<bool> {
    match t2 {
        "NM" => Some(false),
        "NA" => Some(wave),
        _ => None,
    }
}

/// One OBX-5 token: the shared number rule, added to the running sum.
#[inline]
pub fn token(t: &str, f32c: bool, numeric: &mut u64, sum: &mut f64) {
    if let Some(x) = if f32c { number_f32(t) } else { number(t) } {
        *numeric += 1;
        *sum += x;
    }
}

/// The record's sums are committed only for a parsed message (a parse error leaves the accumulators untouched).
#[inline]
pub fn commit(ex: &mut ExtractSum, numeric: u64, touched: u64, sum: f64) {
    ex.numeric += numeric;
    ex.touched += touched;
    ex.sum = sum;
}

fn ver(lib: &str) -> String {
    format!("{lib} ({RUSTC}, release)")
}

/// The MIT/Apache-licensed libraries of bin hl7bench-rust.
pub fn libs() -> Vec<Lib> {
    vec![
        // records only for the pinned 0.2.0 contestant (ISS-168); its tag stays `rust` (existing --extract-checksum consumers)
        Lib { name: "rust-hl7-parser", tag: "rust", version: ver("hl7-parser 0.2.0"), process: hl7_parser_02::process, records: true,
              prep: Some(hl7_parser_02::prep), tree_raw: Some(hl7_parser_02::tree_raw), ops: &[Op::Get, Op::Tree] },
        Lib { name: "rust-hl7-parser-0.3", tag: "rust-hl7-parser-0.3", version: ver("hl7-parser 0.3.0"), process: hl7_parser_03::process, records: false,
              prep: Some(hl7_parser_03::prep), tree_raw: Some(hl7_parser_03::tree_raw), ops: &[Op::Get, Op::Tree, Op::Render] },
        Lib { name: "rust-hl7-2", tag: "rust-hl7-2", version: ver("hl7-2 0.3.2 (generic, er7 0.2.2)"), process: er7_tree::process_hl7_2, records: false,
              prep: Some(er7_tree::prep_hl7_2), tree_raw: Some(er7_tree::tree_raw_hl7_2), ops: &[Op::Get, Op::Tree, Op::Validate, Op::Render] },
        Lib { name: "rust-er7", tag: "rust-er7", version: ver("er7 0.2.2"), process: er7_tree::process_er7, records: false,
              prep: Some(er7_tree::prep_er7), tree_raw: Some(er7_tree::tree_raw_er7), ops: &[Op::Get, Op::Tree, Op::Render] },
        Lib { name: "rust-rusthl7", tag: "rust-rusthl7", version: ver("rust-hl7 0.5.0"), process: rust_hl7::process, records: false,
              prep: Some(rust_hl7::prep), tree_raw: Some(rust_hl7::tree_raw), ops: &[Op::Get, Op::Tree] },
    ]
}

/// The AGPL-3.0-or-later libraries of bin hl7bench-rust-agpl (feature `agpl`, owner Q1).
#[cfg(feature = "agpl")]
pub fn agpl_libs() -> Vec<Lib> {
    vec![
        Lib { name: "rust-hl7v2", tag: "rust-hl7v2", version: ver("hl7v2 1.5.0 (default features off)"), process: hl7v2::process_hl7v2, records: false,
              prep: Some(hl7v2::prep_hl7v2), tree_raw: Some(hl7v2::tree_raw_hl7v2), ops: &[Op::Tree, Op::Render] },
        Lib { name: "rust-hl7v2-parser", tag: "rust-hl7v2-parser", version: ver("hl7v2-parser 1.2.0"), process: hl7v2::process_hl7v2_parser, records: false,
              prep: Some(hl7v2::prep_hl7v2_parser), tree_raw: Some(hl7v2::tree_raw_hl7v2_parser), ops: &[Op::Tree] },
    ]
}

/// A library that panics on malformed input (rust-hl7 0.5.0: `Separators::new` unwraps on a truncated MSH): the panic is that
/// record's parse error. The panic message of vendored library code is not printed (one per record); harness panics still are.
#[inline]
pub fn guarded<T>(f: impl FnOnce() -> Option<T>) -> Option<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).ok().flatten()
}

fn quiet_library_panics() {
    let dflt = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if !info.location().is_some_and(|l| l.file().contains("rust-vendor") || l.file().contains("/registry/src/")) {
            dflt(info);
        }
    }));
}

/// Entry of both bins: `--lib NAME` (default: the first library) picks the adapter; the pair is removed before the harness parses args.
pub fn main_with(libs: Vec<Lib>) {
    quiet_library_panics();
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut name = libs[0].name.to_string();
    if let Some(k) = args.iter().position(|a| a == "--lib") {
        if k + 1 >= args.len() {
            eprintln!("--lib needs a NAME");
            std::process::exit(2);
        }
        name = args.remove(k + 1);
        args.remove(k);
    }
    match libs.iter().find(|l| l.name == name) {
        Some(lib) => crate::run(lib, args),
        None => {
            let known: Vec<&str> = libs.iter().map(|l| l.name).collect();
            eprintln!("unknown --lib {name} (known: {})", known.join(" "));
            std::process::exit(2);
        }
    }
}
