// frugal: ISS-314  AGPL-3.0-or-later (feature `agpl`, bin hl7bench-rust-agpl only; owner Q1): hl7v2 1.5.0 (rust-hl7v2, default features
// off) and hl7v2-parser 1.2.0 (rust-hl7v2-parser), same project and the same owned tree. Both split segments on `\r` only and reject a
// field holding `\n` (an LF-only record is a parse error), and both UNESCAPE every subcomponent (`""` becomes Atom::Null): the tree
// has no raw text, so a field's raw length is rebuilt from the tree with the library's own re-escape (escape_text, only where
// needs_escaping) and 2 for a null; equal to the text as sent for canonical escapes. MSH: the library's fields[0] is MSH-2
// (MSH-n = fields[n-2]); other segments field n = fields[n-1].
use super::{commit, gate, token, wave_class};
use crate::{Checks, ExtractSum};
use std::borrow::Cow;

macro_rules! tree_walk {
    ($m:ident, $parse:path, $esc:path, $needs:path) => {
        pub mod $m {
            use super::*;

            fn atom_len(a: &Atom, d: &Delims) -> usize {
                match a {
                    Atom::Null => 2,
                    Atom::Text(t) if $needs(t, d) => $esc(t, d).len(),
                    Atom::Text(t) => t.len(),
                }
            }

            fn field_len(f: &Field, d: &Delims) -> usize {
                let mut n = f.reps.len().saturating_sub(1) * d.rep.len_utf8();
                for r in &f.reps {
                    n += r.comps.len().saturating_sub(1) * d.comp.len_utf8();
                    for c in &r.comps {
                        n += c.subs.len().saturating_sub(1) * d.sub.len_utf8();
                        n += c.subs.iter().map(|a| atom_len(a, d)).sum::<usize>();
                    }
                }
                n
            }

            /// A component's text as the library holds it (unescaped; null = empty).
            fn comp_text<'a>(c: &'a Comp, d: &Delims) -> Cow<'a, str> {
                match c.subs.len() {
                    0 => Cow::Borrowed(""),
                    1 => Cow::Borrowed(c.subs[0].as_text().unwrap_or("")),
                    _ => Cow::Owned(c.subs.iter().map(|a| a.as_text().unwrap_or("")).collect::<Vec<_>>().join(&d.sub.to_string())),
                }
            }

            fn fld<'a>(s: &'a Segment, n: usize, d: &Delims) -> Cow<'a, str> {
                let k = if &s.id == b"MSH" { n.checked_sub(2) } else { n.checked_sub(1) };
                match k.and_then(|k| s.fields.get(k)) {
                    Some(f) if f.reps.len() == 1 && f.reps[0].comps.len() == 1 => comp_text(&f.reps[0].comps[0], d),
                    Some(f) if f.reps.is_empty() => Cow::Borrowed(""),
                    Some(f) => Cow::Owned(
                        f.reps
                            .iter()
                            .map(|r| r.comps.iter().map(|c| comp_text(c, d).into_owned()).collect::<Vec<_>>().join(&d.comp.to_string()))
                            .collect::<Vec<_>>()
                            .join(&d.rep.to_string()),
                    ),
                    None => Cow::Borrowed(""),
                }
            }

            pub fn process(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
                let msg = match $parse(rec.as_bytes()) {
                    Ok(m) => m,
                    Err(_) => return false,
                };
                let d = &msg.delims;
                let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
                let wave = extract && {
                    let m9 = msg.segments.iter().find(|s| &s.id == b"MSH").map_or(Cow::Borrowed(""), |s| fld(s, 9, d));
                    let o4 = msg.segments.iter().find(|s| &s.id == b"OBR").map_or(Cow::Borrowed(""), |s| fld(s, 4, d));
                    wave_class(&m9, &o4)
                };
                c.seg += msg.segments.len() as i64;
                for s in &msg.segments {
                    if extract && (&s.id == b"PID" || &s.id == b"PV1" || &s.id == b"OBR") {
                        for f in &s.fields {
                            touched += field_len(f, d) as u64;
                        }
                    }
                    if &s.id != b"OBX" {
                        continue;
                    }
                    c.obx += 1;
                    let f5 = match s.fields.get(4) {
                        Some(f) if field_len(f, d) > 0 => f,
                        _ => continue,
                    };
                    if !extract {
                        continue; // frugal: ISS-173
                    }
                    let g = gate(&fld(s, 2, d), wave);
                    for r in &f5.reps {
                        for comp in &r.comps {
                            c.val += 1;
                            if let Some(f32c) = g {
                                token(&comp_text(comp, d), f32c, &mut numeric, &mut sum);
                            }
                        }
                    }
                }
                commit(ex, numeric, touched, sum);
                true
            }

            /// frugal: ISS-332  tree: the owned model is the tree (tree_in_parse): the visit of every atom (timed: its decoded
            /// length; `keep`, the untimed checksum: the raw length rebuilt with the library's escape, as extract); MSH-1/MSH-2 are
            /// not atoms of its MSH (fields[0] = MSH-3... see fld).
            pub fn tree(m: &Message, s: &mut OpSum) {
                let d = &m.delims;
                for sg in &m.segments {
                    let skip = if &sg.id == b"MSH" { 1 } else { 0 }; // its MSH fields[0] = MSH-2
                    for f in sg.fields.iter().skip(skip) {
                        for r in &f.reps {
                            for c in &r.comps {
                                for a in &c.subs {
                                    s.leaf(if s.keep { atom_len(a, d) } else { a.as_text().map_or(0, str::len) });
                                }
                            }
                        }
                    }
                }
            }
        }
    };
}

pub mod a {
    use super::{commit, gate, token, wave_class, Checks, Cow, ExtractSum};
    use crate::OpSum;
    use hl7v2::{Atom, Comp, Delims, Field, Message, Segment};
    tree_walk!(w, hl7v2::parse, hl7v2::escape_text, hl7v2::needs_escaping);
}
pub mod b {
    use super::{commit, gate, token, wave_class, Checks, Cow, ExtractSum};
    use crate::OpSum;
    use hl7v2_model::{Atom, Comp, Delims, Field, Message, Segment};
    tree_walk!(w, hl7v2_parser::parse, hl7v2_escape::escape_text, hl7v2_escape::needs_escaping);
}

pub use a::w::process as process_hl7v2;
pub use b::w::process as process_hl7v2_parser;

// ---------------------------------------------------------------- operation tasks (frugal: ISS-332). get: unsupported (its `get` returns
// one atom of the first segment of a name: no whole-field read, no segment occurrence; owner rule: no own get logic). tree: the visit of
// the owned model. render: hl7v2's writer `write` (hl7v2-parser has none). validate: unsupported (the `profile` feature pulls sqlx,
// reqwest and tokio and needs a profile YAML: owner decision pending, RESULTS_NOTES.md).
use crate::{Op, OpSum, Parsed};

struct V2(hl7v2::Message);

impl Parsed for V2 {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        match op {
            Op::Tree => a::w::tree(&self.0, s),
            Op::Render => s.rendered_bytes(hl7v2::write(&self.0)),
            _ => return false,
        }
        true
    }
}

/// tree: the parse is the tree (owner 2026-11-17): parse + visit, timed together (hl7v2 and hl7v2-parser).
pub fn tree_raw_hl7v2(rec: &str, s: &mut OpSum) -> bool {
    hl7v2::parse(rec.as_bytes()).map(|m| a::w::tree(&m, s)).is_ok()
}

pub fn tree_raw_hl7v2_parser(rec: &str, s: &mut OpSum) -> bool {
    hl7v2_parser::parse(rec.as_bytes()).map(|m| b::w::tree(&m, s)).is_ok()
}

pub fn prep_hl7v2(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    hl7v2::parse(rec.as_bytes()).ok().map(|m| Box::new(V2(m)) as Box<dyn Parsed>)
}

struct V2p(hl7v2_model::Message);

impl Parsed for V2p {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        match op {
            Op::Tree => b::w::tree(&self.0, s),
            _ => return false,
        }
        true
    }
}

pub fn prep_hl7v2_parser(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    hl7v2_parser::parse(rec.as_bytes()).ok().map(|m| Box::new(V2p(m)) as Box<dyn Parsed>)
}
