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

// ---------------------------------------------------------------- operation tasks (frugal: ISS-332, DES-054)
// hl7-2: its own get (decoded text: its length), tree() + visit of every leaf node (timed: its decoded text length; the checksum
// re-escapes each leaf with er7's escape, untimed: OpSum::keep), validate(),
// to_er7(). er7: query_path_raw (raw text), the parsed tree is the tree (tree/4, ISS-437: parse + visit timed, tree_raw_er7), to_er7(). The last OBX's
// occurrence n is counted at parse time (untimed); the paths are the library's path strings.
use crate::{Op, OpSum, Parsed};

/// The 5 fixed get paths plus `OBX[n]-5` of the last OBX (n counted untimed).
fn get_paths(n_obx: usize) -> [String; 6] {
    ["MSH-10".into(), "PID-3.1".into(), "PID-5.1".into(), "PV1-3".into(), "OBR-4.1".into(), format!("OBX[{}]-5", n_obx.max(1))]
}

/// MSH-1 / MSH-2 nodes (path `MSH[k]-1...` / `MSH[k]-2...`): the separators, not leaves of the definition.
fn msh_separator(p: &str) -> bool {
    p.starts_with("MSH") && p.split_once('-').is_some_and(|(_, f)| {
        let d: String = f.chars().take_while(|c| c.is_ascii_digit()).collect();
        d == "1" || d == "2"
    })
}

struct Hl72 {
    m: hl7_2::Message,
    paths: [String; 6],
}

impl Parsed for Hl72 {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        match op {
            Op::Get => {
                for p in &self.paths {
                    match self.m.get(p) {
                        Ok(v) => s.read(v.map_or(0, |v| v.len())), // decoded text: its length (<= the raw length)
                        Err(_) => return false,
                    }
                }
            }
            Op::Tree => hl72_visit(&self.m, s),
            Op::Validate => {
                for d in self.m.validate() {
                    if d.severity == hl7_2::Severity::Error { s.a += 1 } else { s.b += 1 }
                }
            }
            Op::Render => s.rendered(self.m.to_er7()),
        }
        true
    }
}

fn hl72_visit(m: &hl7_2::Message, s: &mut OpSum) {
    let sp = m.separators();
    let t = m.tree();
    for n in t.descendants().filter(|n| n.is_leaf() && !msh_separator(n.path())) {
        s.leaf(if s.keep { er7::escape::escape(n.text(), sp).len() } else { n.text().len() });
    }
}

/// frugal: ISS-437  hl7-2 tree/4: parse + tree() + visit, timed together; false = the parse failed.
pub fn tree_raw_hl7_2(rec: &str, s: &mut OpSum) -> bool {
    hl7_2::parse(rec).map(|m| hl72_visit(&m, s)).is_ok()
}

pub fn prep_hl7_2(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    let m = hl7_2::parse(rec).ok()?;
    let n = m.raw().segments_named("OBX").count();
    Some(Box::new(Hl72 { m, paths: get_paths(n) }))
}

struct Er7 {
    m: Message,
    paths: [er7::Path; 6],
}

impl Parsed for Er7 {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        match op {
            Op::Get => {
                for p in &self.paths {
                    s.read(self.m.query_path_raw(p).first().map_or(0, |v| v.len()));
                }
            }
            Op::Tree => er7_visit(&self.m, s),
            Op::Validate => return false,
            Op::Render => s.rendered(self.m.to_er7()),
        }
        true
    }
}

fn er7_visit(m: &Message, s: &mut OpSum) {
    for sg in &m.segments {
        let skip = if sg.name == "MSH" { 2 } else { 0 }; // MSH-1, MSH-2: the separators
        for f in sg.fields.iter().skip(skip) {
            for r in &f.repetitions {
                for c in &r.components {
                    for x in &c.subcomponents {
                        s.leaf(x.raw.len());
                    }
                }
            }
        }
    }
}

/// frugal: ISS-437  er7 tree/4: parse + visit, timed together.
pub fn tree_raw_er7(rec: &str, s: &mut OpSum) -> bool {
    er7::parse(rec).map(|m| er7_visit(&m, s)).is_ok()
}

pub fn prep_er7(rec: &str) -> Option<Box<dyn Parsed + '_>> {
    let m = er7::parse(rec).ok()?;
    let n = m.segments_named("OBX").count();
    let paths = get_paths(n).map(|p| er7::Path::parse(&p).expect("fixed path"));
    Some(Box::new(Er7 { m, paths }))
}
