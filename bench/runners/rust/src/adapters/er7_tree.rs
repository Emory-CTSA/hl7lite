// frugal: ISS-314  er7 0.2.2 (rust-er7) and hl7-2 0.3.2 generic mode (rust-hl7-2; hl7_2::parse = normalize + er7::parse + release
// lookup, the tree is er7's). er7 keeps every subcomponent's text as sent (no unescape): raw field text = the tree joined with the
// message's own separators; its length is summed from the tree (no string built). er7 skips blank/whitespace-only segment lines.
use super::{commit, gate, token, wave_class};
use crate::{Checks, ExtractSum};
use er7::{Component, Field, Message, Segment, Separators};
use std::borrow::Cow;

fn comp_len(c: &Component, sub: usize) -> usize {
    if c.subcomponents.is_empty() {
        return 0;
    }
    c.subcomponents.iter().map(|s| s.raw.len()).sum::<usize>() + (c.subcomponents.len() - 1) * sub
}

fn field_len(f: &Field, sp: &Separators) -> usize {
    let (rep, cmp, sub) = (sp.repetition.len_utf8(), sp.component.len_utf8(), sp.subcomponent.len_utf8());
    if f.repetitions.is_empty() {
        return 0;
    }
    let mut n = (f.repetitions.len() - 1) * rep;
    for r in &f.repetitions {
        if !r.components.is_empty() {
            n += (r.components.len() - 1) * cmp;
            for c in &r.components {
                n += comp_len(c, sub);
            }
        }
    }
    n
}

/// A component's raw text (borrowed when it has one subcomponent).
fn comp_text<'a>(c: &'a Component, sp: &Separators) -> Cow<'a, str> {
    match c.subcomponents.len() {
        0 => Cow::Borrowed(""),
        1 => Cow::Borrowed(c.subcomponents[0].raw.as_str()),
        _ => Cow::Owned(c.subcomponents.iter().map(|s| s.raw.as_str()).collect::<Vec<_>>().join(&sp.subcomponent.to_string())),
    }
}

/// Field n's raw text (borrowed for a single-repetition single-component single-subcomponent field).
fn field_text<'a>(s: &'a Segment, n: usize, sp: &Separators) -> Cow<'a, str> {
    match s.field(n) {
        None => Cow::Borrowed(""),
        Some(f) if f.repetitions.is_empty() => Cow::Borrowed(""),
        Some(f) if f.repetitions.len() == 1 && f.repetitions[0].components.len() == 1 => comp_text(&f.repetitions[0].components[0], sp),
        Some(f) => Cow::Owned(f.to_er7(sp)),
    }
}

fn walk(msg: &Message, extract: bool, c: &mut Checks, ex: &mut ExtractSum) {
    let sp = &msg.separators;
    let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
    let wave = extract && {
        let m9 = msg.segments.iter().find(|s| s.name == "MSH").map_or(Cow::Borrowed(""), |s| field_text(s, 9, sp));
        let o4 = msg.segments.iter().find(|s| s.name == "OBR").map_or(Cow::Borrowed(""), |s| field_text(s, 4, sp));
        wave_class(&m9, &o4)
    };
    c.seg += msg.segments.len() as i64;
    for s in &msg.segments {
        let name = s.name.as_str();
        if extract && (name == "PID" || name == "PV1" || name == "OBR") {
            for f in &s.fields {
                touched += field_len(f, sp) as u64;
            }
        }
        if name != "OBX" {
            continue;
        }
        c.obx += 1;
        let f5 = match s.field(5) {
            Some(f) if !f.repetitions.is_empty() => f,
            _ => continue,
        };
        if !extract {
            continue; // frugal: ISS-173  tokenize: `values` is counted from the raw text after the timer
        }
        let g = gate(&field_text(s, 2, sp), wave);
        for r in &f5.repetitions {
            for comp in &r.components {
                c.val += 1;
                if let Some(f32c) = g {
                    token(&comp_text(comp, sp), f32c, &mut numeric, &mut sum);
                }
            }
        }
    }
    commit(ex, numeric, touched, sum);
}

pub fn process_er7(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    match er7::parse(rec) {
        Ok(m) => {
            walk(&m, extract, c, ex);
            true
        }
        Err(_) => false,
    }
}

pub fn process_hl7_2(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    match hl7_2::parse(rec) {
        Ok(m) => {
            walk(m.raw(), extract, c, ex);
            true
        }
        Err(_) => false,
    }
}
