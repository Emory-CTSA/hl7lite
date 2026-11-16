// frugal: ISS-314  rust-hl7 0.5.0 (wokket; contestant rust-rusthl7). Borrowed slices of the source (no unescape). Segments are split on
// the segment separator `\r` only (an LF-only record is one segment); fields[0] is the segment name, for MSH fields[1] is MSH-2 (so
// MSH-n = fields[n-1], other segments field n = fields[n]). An empty line between CRs is a segment of its own. The library panics on a
// header shorter than its separators (separators.rs:53 unwrap): caught, counted as that record's parse error (adapters::guarded).
use super::{commit, gate, token, wave_class};
use crate::{Checks, ExtractSum};
use rusthl7::message::Message;
use rusthl7::segments::Segment;

#[inline]
fn fld<'a>(s: &Segment<'a>, n: usize) -> &'a str {
    let k = if s.fields.first().map(|f| f.source) == Some("MSH") { n - 1 } else { n };
    s.fields.get(k).map_or("", |f| f.source)
}

#[inline]
fn name<'a>(s: &Segment<'a>) -> &'a str {
    s.fields.first().map_or("", |f| f.source)
}

pub fn process(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    let msg = match super::guarded(|| Message::try_from(rec).ok()) {
        Some(m) => m,
        None => return false, // a parse error, or a library panic (truncated MSH header: separators.rs unwrap)
    };
    let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
    let wave = extract && {
        let m9 = msg.segments.iter().find(|s| name(s) == "MSH").map_or("", |s| fld(s, 9));
        let o4 = msg.segments.iter().find(|s| name(s) == "OBR").map_or("", |s| fld(s, 4));
        wave_class(m9, o4)
    };
    c.seg += msg.segments.len() as i64;
    for s in &msg.segments {
        let nm = name(s);
        if extract && (nm == "PID" || nm == "PV1" || nm == "OBR") {
            for f in s.fields.iter().skip(1) {
                touched += f.source.len() as u64;
            }
        }
        if nm != "OBX" {
            continue;
        }
        c.obx += 1;
        let f5 = match s.fields.get(5) {
            Some(f) if !f.source.is_empty() => f,
            _ => continue,
        };
        if !extract {
            continue; // frugal: ISS-173
        }
        let g = gate(fld(s, 2), wave);
        for r in &f5.components {
            for comp in r {
                c.val += 1;
                if let Some(f32c) = g {
                    token(comp, f32c, &mut numeric, &mut sum);
                }
            }
        }
    }
    commit(ex, numeric, touched, sum);
    true
}
