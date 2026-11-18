// Equal-work `records` task for the Rust runner (ISS-168; definition: eval/benches/records.py docstring, eval/benches/SPEC.md).
// The number rule and checksum re-implement eval/benches/records.py. ISS-194 OPEN: Rust's std has no calendar and no chrono/time crate is
// vendored offline, so `epoch_parts` below is still a hand routine (to be replaced by chrono/time once vendored).
use hl7_parser::{ParsedMessage, Segment};
use std::num::NonZeroUsize;

/// Checksum of the accepted messages (message order); the epoch sum wraps modulo 2^64.
#[derive(Default, Clone, Copy)]
pub struct RecSum {
    pub messages: u64,
    pub rows: u64,
    pub epoch: u64,
    pub str_len: u64,
    pub num: f64,
}

impl RecSum {
    pub fn text(&self) -> String {
        format!("{}:{}:{:016x}:{}:{}", self.messages, self.rows, self.num.to_bits(), self.epoch, self.str_len)
    }
}

// frugal: ISS-168
/// HL7 timestamp text -> UTC epoch ns as (secs, frac_ns) (value = secs * 1e9 + frac; grammar: eval/benches/records.py). The text is cut at
/// the first '^' or '~'. None = null.
pub fn epoch_parts(t: &str) -> Option<(i64, i64)> {
    let t = match t.find(|c| c == '^' || c == '~') {
        Some(k) => &t[..k],
        None => t,
    };
    let b = t.as_bytes();
    let n = b.len();
    let dig = |i: usize| i < n && b[i].is_ascii_digit();
    let mut nd = 0;
    while dig(nd) {
        nd += 1;
    }
    if !matches!(nd, 4 | 6 | 8 | 10 | 12 | 14) {
        return None;
    }
    let two = |i: usize| ((b[i] - b'0') * 10 + (b[i + 1] - b'0')) as i64;
    let y = ((b[0] - b'0') as i64) * 1000 + ((b[1] - b'0') as i64) * 100 + ((b[2] - b'0') as i64) * 10 + (b[3] - b'0') as i64;
    let mo = if nd >= 6 { two(4) } else { 1 };
    let d = if nd >= 8 { two(6) } else { 1 };
    let hh = if nd >= 10 { two(8) } else { 0 };
    let mi = if nd >= 12 { two(10) } else { 0 };
    let ss = if nd >= 14 { two(12) } else { 0 };
    let mut p = nd;
    let mut ns: i64 = 0;
    if p < n && b[p] == b'.' {
        // the fraction only follows the 14-digit form
        if nd != 14 {
            return None;
        }
        p += 1;
        let mut q = p;
        while dig(q) {
            q += 1;
        }
        let k = q - p;
        if !(1..=9).contains(&k) {
            return None;
        }
        for j in 0..9 {
            ns = ns * 10 + if j < k { (b[p + j] - b'0') as i64 } else { 0 };
        }
        p = q;
    }
    let mut off: i64 = 0;
    if p < n {
        if !(b[p] == b'+' || b[p] == b'-') || n - p != 5 || !dig(p + 1) || !dig(p + 2) || !dig(p + 3) || !dig(p + 4) {
            return None;
        }
        let (oh, om) = (two(p + 1), two(p + 3));
        if oh > 23 || om > 59 {
            return None;
        }
        off = oh * 3600 + om * 60;
        if b[p] == b'-' {
            off = -off;
        }
    }
    const DIM: [i64; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    if y < 1 || !(1..=12).contains(&mo) || hh > 23 || mi > 59 || ss > 59 {
        return None;
    }
    if d < 1 || d > DIM[(mo - 1) as usize] + if mo == 2 && leap { 1 } else { 0 } {
        return None;
    }
    let y2 = y - if mo <= 2 { 1 } else { 0 };
    let era = y2 / 400;
    let yoe = y2 - 400 * era;
    let doy = (153 * (mo + if mo > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let days = 146097 * era + 365 * yoe + yoe / 4 - yoe / 100 + doy - 719468;
    Some((days * 86400 + hh * 3600 + mi * 60 + ss - off, ns))
}

// frugal: ISS-168  the epoch ns modulo 2^64 (what the checksum sums); None = null
#[inline]
pub fn epoch_wrap(t: &str) -> Option<u64> {
    epoch_parts(t).map(|(s, f)| (s as u64).wrapping_mul(1_000_000_000).wrapping_add(f as u64))
}

// frugal: ISS-168
/// The number rule: [+-]? (digits+ ("." digits*)? | "." digits+), ASCII digits, correctly rounded IEEE double.
#[inline]
pub fn number(t: &str) -> Option<f64> {
    if lex_number(t) {
        t.parse::<f64>().ok() // out of range gives +-inf, as Python's float()
    } else {
        None
    }
}

/// extract/5 (ISS-206): the same rule with a float32 conversion (`parse::<f32>()`, out of range gives +-inf) widened for the sum.
pub fn number_f32(t: &str) -> Option<f64> {
    if lex_number(t) {
        t.parse::<f32>().ok().map(|x| x as f64)
    } else {
        None
    }
}

fn lex_number(t: &str) -> bool {
    let b = t.as_bytes();
    let n = b.len();
    let mut i = 0;
    if i < n && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let (mut a, mut c) = (0, 0);
    while i < n && b[i].is_ascii_digit() {
        i += 1;
        a += 1;
    }
    if i < n && b[i] == b'.' {
        i += 1;
        while i < n && b[i].is_ascii_digit() {
            i += 1;
            c += 1;
        }
        if a == 0 && c == 0 {
            return false;
        }
    } else if a == 0 {
        return false;
    }
    i == n
}

#[inline]
pub fn fld<'a>(s: &Segment, n: usize, rec: &'a str) -> &'a str {
    match NonZeroUsize::new(n).and_then(|k| s.field(k)) {
        Some(f) => f.source(rec),
        None => "",
    }
}

// frugal: ISS-168
/// Parse one message with hl7-parser (ParsedMessage::parse, lenient separators as the other tasks) and accumulate its record into `cs`.
/// Raw field text = Field::source (as written). PID-3's first component = the first repetition's first component. A message that
/// fails to parse, has an empty MSH-10 or MSH-12 or an MSH-7 that is not a timestamp adds nothing. The library groups segments by name
/// (IndexMap), OBX keep their message order.
pub fn process_records(rec: &str, cs: &mut RecSum) -> bool {
    let msg = match ParsedMessage::parse(rec, true) {
        Ok(m) => m,
        Err(_) => return false,
    };
    let (mut rows, mut n, mut e) = (0u64, 0u64, 0u64);
    let mut acc = cs.num;
    let (mut cid, mut ts7, mut ver, mut bed, mut pid3) = ("", "", "", "", "");
    for (name, segs) in msg.segments.iter() {
        match *name {
            "OBX" => {
                for s in segs.0.iter() {
                    rows += 1;
                    let (t3, t4, t5, t6, t11, t14) =
                        (fld(s, 3, rec), fld(s, 4, rec), fld(s, 5, rec), fld(s, 6, rec), fld(s, 11, rec), fld(s, 14, rec));
                    n += (t3.len() + t4.len() + t6.len() + t11.len()) as u64;
                    match number(t5) {
                        Some(d) => acc += d,
                        None => n += t5.len() as u64,
                    }
                    if let Some(v) = epoch_wrap(t14) {
                        e = e.wrapping_add(v);
                    }
                }
            }
            "MSH" => {
                if let Some(s) = segs.0.first() {
                    cid = fld(s, 10, rec);
                    ts7 = fld(s, 7, rec);
                    ver = fld(s, 12, rec);
                }
            }
            "PV1" => {
                if let Some(s) = segs.0.first() {
                    bed = fld(s, 3, rec);
                }
            }
            "PID" => {
                if let Some(s) = segs.0.first() {
                    if let Some(f) = NonZeroUsize::new(3).and_then(|k| s.field(k)) {
                        if let Some(r) = f.repeats.first() {
                            pid3 = match r.components.first() {
                                Some(c) => c.source(rec),
                                None => r.source(rec),
                            };
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if cid.is_empty() || ver.is_empty() {
        return false;
    }
    let v7 = match epoch_wrap(ts7) {
        Some(v) => v,
        None => return false,
    };
    cs.num = acc;
    cs.messages += 1;
    cs.rows += rows;
    cs.epoch = cs.epoch.wrapping_add(e.wrapping_add(v7));
    cs.str_len += n + (cid.len() + bed.len() + pid3.len()) as u64;
    true
}

/// Lexical (segments, obx) of one raw record (SPEC.md equivalence checks; every record, accepted or not).
pub fn lex_counts(rec: &[u8], seg: &mut i64, obx: &mut i64) {
    for s in rec.split(|&c| c == b'\r' || c == b'\n') {
        if !s.is_empty() {
            *seg += 1;
            if s.starts_with(b"OBX|") {
                *obx += 1;
            }
        }
    }
}
