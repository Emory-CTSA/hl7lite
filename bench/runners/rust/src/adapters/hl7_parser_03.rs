// frugal: ISS-314  hl7-parser 0.3.0 (rust-hl7-parser-0.3), beside the pinned 0.2.0 (owner Q5). Borrowed tree, raw_value = text as sent;
// lenient newlines (\r, \n, \r\n), as the 0.2.0 contestant.
use super::{commit, gate, token, wave_class};
use crate::{Checks, ExtractSum};
use hl7_parser_03::Message;

#[inline]
fn fv<'m>(s: &hl7_parser_03::message::Segment<'m>, n: usize) -> &'m str {
    s.field(n).map_or("", |f| f.raw_value())
}

pub fn process(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    let msg = match Message::parse_with_lenient_newlines(rec, true) {
        Ok(m) => m,
        Err(_) => return false,
    };
    let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
    let wave = extract && {
        let m9 = msg.segment("MSH").map_or("", |s| fv(s, 9));
        let o4 = msg.segment("OBR").map_or("", |s| fv(s, 4));
        wave_class(m9, o4)
    };
    for s in msg.segments() {
        c.seg += 1;
        if extract && (s.name == "PID" || s.name == "PV1" || s.name == "OBR") {
            for f in s.fields() {
                touched += f.raw_value().len() as u64;
            }
        }
        if s.name != "OBX" {
            continue;
        }
        c.obx += 1;
        let f5 = match s.field(5) {
            Some(f) if !f.raw_value().is_empty() => f,
            _ => continue,
        };
        if !extract {
            continue; // frugal: ISS-173
        }
        let g = gate(fv(s, 2), wave);
        for r in f5.repeats() {
            for comp in r.components() {
                c.val += 1;
                if let Some(f32c) = g {
                    token(comp.raw_value(), f32c, &mut numeric, &mut sum);
                }
            }
        }
    }
    commit(ex, numeric, touched, sum);
    true
}
