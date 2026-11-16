// hl7bench/1 runner for the AGPL-3.0-or-later Rust libraries (frugal: ISS-314; owner Q1): hl7v2 and hl7v2-parser, linked only into this
// bin (feature `agpl`, never distributed; only numbers are published). --lib rust-hl7v2 | rust-hl7v2-parser.
fn main() {
    hl7bench_rust::adapters::main_with(hl7bench_rust::adapters::agpl_libs());
}
