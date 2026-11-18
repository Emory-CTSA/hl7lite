// frugal: ISS-169, ISS-206  hl7-parser 0.2.0 (contestant rust-hl7-parser; pinned, eval/benches/RESULTS_NOTES.md). Moved from main.rs unchanged (ISS-314).
use crate::records::{fld, number, number_f32};
use crate::{Checks, ExtractSum};
use hl7_parser::ParsedMessage;
use std::num::NonZeroUsize;

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

// returns false on parse error. extract (frugal: ISS-169, extract/3): every field of every PID, PV1 and OBR segment read (raw text length),
// every OBX-5 component of every repetition tested with the shared number rule (records::number, no OBX-2 gate) and summed; `values`
// is the number of those components (a by-product, as for the Python contestants). tokenize (ISS-173) counts no values: `raw_values` runs after the timer.
pub fn process(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    let msg = match ParsedMessage::parse(rec, true) {
        Ok(m) => m,
        Err(_) => return false,
    };
    let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
    // extract/5 class test (literal `^`; first MSH-9 is ORU^R01 and first OBR-4 starts with 69121^MDC_OBS_WAVE_)
    let wave = extract && {
        let m9 = msg.segments.get("MSH").and_then(|g| g.0.first()).map_or("", |s| fld(s, 9, rec));
        let o4 = msg.segments.get("OBR").and_then(|g| g.0.first()).map_or("", |s| fld(s, 4, rec));
        (m9 == "ORU^R01" || m9.starts_with("ORU^R01^")) && o4.starts_with("69121^MDC_OBS_WAVE_")
    };
    for (name, segs) in msg.segments.iter() {
        c.seg += segs.0.len() as i64;
        if extract && (*name == "PID" || *name == "PV1" || *name == "OBR") {
            for s in segs.0.iter() {
                for f in s.fields.iter() {
                    touched += f.source(rec).len() as u64;
                }
            }
        }
        if *name != "OBX" {
            continue;
        }
        for s in segs.0.iter() {
            c.obx += 1;
            let f5 = match s.field(nz(5)) {
                Some(f) => f,
                None => continue,
            };
            if f5.source(rec).is_empty() {
                continue;
            }
            if !extract {
                continue; // frugal: ISS-173  tokenize does no value work: `values` is counted from the raw text after the timer (raw_values)
            }
            // extract/5: OBX-2 NM -> f64, NA -> f32 in the waveform class (f64 otherwise), any other OBX-2 adds nothing
            let t2 = fld(s, 2, rec);
            let f32_conv = t2 == "NA" && wave;
            let convert = t2 == "NM" || t2 == "NA";
            for r in f5.repeats.iter() {
                for comp in r.components.iter() {
                    c.val += 1;
                    if !convert {
                        continue;
                    }
                    let x = if f32_conv { number_f32(comp.source(rec)) } else { number(comp.source(rec)) };
                    if let Some(x) = x {
                        numeric += 1;
                        sum += x;
                    }
                }
            }
        }
    }
    ex.numeric += numeric;
    ex.touched += touched;
    ex.sum = sum;
    true
}

// ---------------------------------------------------------------- operation tasks (frugal: ISS-332): get = query_value (no segment
// occurrence in its query syntax: the last OBX is the last of the library's OBX list, field 5 via its field API); tree = the parsed
// position tree (tree_in_parse, partial: positions, no names; parse + visit timed, tree_raw): the visit of every sub-component. No validate, no render.
use crate::{Op, OpSum, Parsed};

struct P02<'s>(ParsedMessage<'s>);

impl Parsed for P02<'_> {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        let m = &self.0;
        match op {
            Op::Get => {
                for q in ["MSH.10", "PID.3.1", "PID.5.1", "PV1.3", "OBR.4.1"] {
                    match m.query_value(q) {
                        Ok(v) => s.read(v.map_or(0, str::len)),
                        Err(_) => return false,
                    }
                }
                s.read(m.segments.get("OBX").and_then(|g| g.0.last()).and_then(|x| x.field(nz(5))).map_or(0, |f| f.source(m.source).len()));
            }
            Op::Tree => visit(m, s),
            _ => return false,
        }
        true
    }
}

fn visit(m: &ParsedMessage, s: &mut OpSum) {
    for (name, segs) in m.segments.iter() {
        for sg in segs.0.iter() {
            let skip = if *name == "MSH" { 1 } else { 0 }; // its MSH fields start at MSH-2
            for f in sg.fields.iter().skip(skip) {
                for r in &f.repeats {
                    for c in &r.components {
                        for x in &c.sub_components {
                            s.leaf(x.range.len());
                        }
                    }
                }
            }
        }
    }
}

/// tree: the parse is the tree (owner 2026-11-17): parse + visit, timed together.
pub fn tree_raw(rec: &str, s: &mut OpSum) -> bool {
    ParsedMessage::parse(rec, true).map(|m| visit(&m, s)).is_ok()
}

pub fn prep(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    ParsedMessage::parse(rec, true).ok().map(|m| Box::new(P02(m)) as Box<dyn Parsed>)
}
