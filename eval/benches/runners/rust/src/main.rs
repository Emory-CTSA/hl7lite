// hl7bench/1 runner for Rust (frugal: ISS-314, DES-052): the MIT/Apache-licensed libraries; --lib NAME selects one (default
// rust-hl7-parser = hl7-parser 0.2.0, pinned, eval/benches/RESULTS_NOTES.md). Harness: src/lib.rs; adapters: src/adapters.
fn main() {
    hl7bench_rust::adapters::main_with(hl7bench_rust::adapters::libs());
}
