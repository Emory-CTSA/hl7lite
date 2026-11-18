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

// ---------------------------------------------------------------- operation tasks (frugal: ISS-332): get = query (raw_value); tree =
// the parsed borrowed tree (tree_in_parse, partial: positions, no names; parse + visit timed, tree_raw): the visit of every subcomponent; render = the library's
// MessageBuilder from the parsed message, then its Display. No validate.
use crate::{Op, OpSum, Parsed};

struct P03<'m> {
    m: Message<'m>,
    last_obx: String,
}

impl Parsed for P03<'_> {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        let m = &self.m;
        match op {
            Op::Get => {
                for q in ["MSH.10", "PID.3.1", "PID.5.1", "PV1.3", "OBR.4.1", self.last_obx.as_str()] {
                    s.read(m.query(q).map_or(0, |v| v.raw_value().len()));
                }
            }
            Op::Tree => visit(m, s),
            Op::Render => s.rendered(hl7_parser_03::builder::MessageBuilder::from(m).to_string()),
            Op::Validate => return false,
        }
        true
    }
}

fn visit(m: &Message, s: &mut OpSum) {
    for sg in m.segments() {
        let skip = if sg.name == "MSH" { 2 } else { 0 }; // MSH-1, MSH-2: the separators
        for f in sg.fields.iter().skip(skip) {
            for r in &f.repeats {
                for c in &r.components {
                    for x in &c.subcomponents {
                        s.leaf(x.value.len());
                    }
                }
            }
        }
    }
}

/// tree: the parse is the tree (owner 2026-11-17): parse + visit, timed together.
pub fn tree_raw(rec: &str, s: &mut OpSum) -> bool {
    Message::parse_with_lenient_newlines(rec, true).map(|m| visit(&m, s)).is_ok()
}

pub fn prep(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    let m = Message::parse_with_lenient_newlines(rec, true).ok()?;
    let n = m.segments().filter(|s| s.name == "OBX").count().max(1);
    Some(Box::new(P03 { m, last_obx: format!("OBX[{n}].5") }))
}
