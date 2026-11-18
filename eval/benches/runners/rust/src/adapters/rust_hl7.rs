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

// ---------------------------------------------------------------- operation tasks (frugal: ISS-332): get = Message::query for the
// first-segment paths (it panics on a missing segment: caught, one error) and Segment::query("F5") of the last OBX (its query has no
// segment occurrence; the last OBX's index is found at parse, untimed, as the other runners' n); tree = the parsed borrowed slices (tree_in_parse, partial): the visit of every subcomponent slice.
// render: unsupported (as_str returns the source; no writer).
use crate::{Op, OpSum, Parsed};

struct RH<'a>(Message<'a>, Option<usize>);

impl Parsed for RH<'_> {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        let m = &self.0;
        match op {
            Op::Get => {
                // its MSH field numbers start at MSH-2 (fields[1]): MSH-10 is "MSH.F9"; a missing segment panics: caught, not found
                for q in ["MSH.F9", "PID.F3.R1.C1", "PID.F5.R1.C1", "PV1.F3", "OBR.F4.R1.C1"] {
                    s.read(super::guarded(|| Some(m.query(q).len())).unwrap_or(0));
                }
                s.read(self.1.map_or(0, |k| m.segments[k].query("F5").len()));
                true
            }
            Op::Tree => {
                visit(m, s);
                true
            }
            _ => false,
        }
    }
}

fn visit(m: &Message, s: &mut OpSum) {
    for sg in &m.segments {
        let skip = if name(sg) == "MSH" { 2 } else { 1 }; // fields[0] = the name; MSH fields[1] = MSH-2
        for f in sg.fields.iter().skip(skip) {
            for r in &f.subcomponents {
                for c in r {
                    for x in c {
                        s.leaf(x.len());
                    }
                }
            }
        }
    }
}

/// tree: the parse is the tree (owner 2026-11-17): parse (panic guarded) + visit, timed together.
pub fn tree_raw(rec: &str, s: &mut OpSum) -> bool {
    super::guarded(|| Message::try_from(rec).ok()).map(|m| visit(&m, s)).is_some()
}

pub fn prep(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    super::guarded(|| Message::try_from(rec).ok()).map(|m| {
        let last = m.segments.iter().rposition(|x| name(x) == "OBX");
        Box::new(RH(m, last)) as Box<dyn Parsed>
    })
}
