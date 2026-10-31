// hl7bench/1 runner for Rust: hl7-parser crate (pinned 0.2.0, see bench/RESULTS_NOTES.md).
mod records; // frugal: ISS-168 equal-work records task
use hl7_parser::ParsedMessage;
use records::{fld, lex_counts, number, number_f32, process_records, RecSum};
use std::fs;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Barrier, Mutex};
use std::time::Instant;

const CONTESTANT: &str = "rust-hl7-parser";
const VERSION: &str = "hl7-parser 0.2.0 (rustc 1.99, release)";

#[derive(Default, Clone, Copy)]
struct Checks {
    seg: i64,
    obx: i64,
    val: i64,
}

// Canonical split (bench/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
fn split_records(d: &[u8]) -> Vec<(usize, usize)> {
    let mut v = Vec::new();
    let n = d.len();
    let emit = |v: &mut Vec<(usize, usize)>, mut s: usize, mut e: usize| {
        while s < e && (d[s] == b'\r' || d[s] == b'\n') {
            s += 1;
        }
        while e > s && (d[e - 1] == b'\r' || d[e - 1] == b'\n') {
            e -= 1;
        }
        if e > s {
            v.push((s, e - s));
        }
    };
    let (mut start, mut i) = (0usize, 0usize);
    while i < n {
        if d[i] == b'\n' || (d[i] == b'\r' && i + 1 < n && d[i + 1] == b'\n') {
            let (mut j, mut cnt) = (i, 0);
            loop {
                if j < n && d[j] == b'\n' {
                    j += 1;
                } else if j + 1 < n && d[j] == b'\r' && d[j + 1] == b'\n' {
                    j += 2;
                } else {
                    break;
                }
                cnt += 1;
            }
            if cnt >= 2 {
                emit(&mut v, start, i);
                start = j;
            }
            i = j;
        } else {
            i += 1;
        }
    }
    emit(&mut v, start, n);
    v
}

fn seg_count(b: &[u8]) -> usize {
    b.split(|&c| c == b'\r' || c == b'\n').filter(|x| !x.is_empty()).count()
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

// frugal: ISS-169  extract/3 accumulators of one worker (bench/SPEC.md "extract"): numeric OBX-5 tokens, characters of every PID/PV1/OBR
// field read, and the running double sum of the numeric tokens (message order, token order).
#[derive(Default, Clone, Copy)]
struct ExtractSum {
    numeric: u64,
    touched: u64,
    sum: f64,
}

// returns false on parse error. extract (frugal: ISS-169, extract/3): every field of every PID, PV1 and OBR segment read (raw text length),
// every OBX-5 component of every repetition tested with the shared number rule (records::number, no OBX-2 gate) and summed; `values`
// is the number of those components (a by-product, as for the Python contestants). tokenize (ISS-173) counts no values: `raw_values` runs after the timer.
fn process(rec: &str, extract: bool, c: &mut Checks, ex: &mut ExtractSum) -> bool {
    let msg = match ParsedMessage::parse(rec, true) {
        Ok(m) => m,
        Err(_) => return false,
    };
    let (mut numeric, mut touched, mut sum) = (0u64, 0u64, ex.sum);
    // extract/4 class test (literal `^`; first MSH-9 is ORU^R01 and first OBR-4 starts with 69121^MDC_OBS_WAVE_)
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
            // extract/4: OBX-2 NM -> f64, NA -> f32 in the waveform class (f64 otherwise), any other OBX-2 adds nothing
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

/// frugal: ISS-173  lexical `values` of one raw record (SPEC.md): per OBX segment, 0 if OBX-5 is empty or absent, else 1 + (#'~' + #'^').
fn raw_values(rec: &str, c: &mut Checks) {
    for s in rec.as_bytes().split(|&b| b == b'\r' || b == b'\n') {
        if !s.starts_with(b"OBX|") {
            continue;
        }
        let mut it = s.split(|&b| b == b'|');
        if let Some(f5) = it.nth(5) {
            if !f5.is_empty() {
                c.val += 1 + f5.iter().filter(|&&b| b == b'~' || b == b'^').count() as i64;
            }
        }
    }
}

fn peak_rss() -> i64 {
    if let Ok(s) = fs::read_to_string("/proc/self/status") {
        for l in s.lines() {
            if let Some(r) = l.strip_prefix("VmHWM:") {
                return r.trim().split_whitespace().next().and_then(|x| x.parse().ok()).unwrap_or(0);
            }
        }
    }
    0
}

fn cpu_model() -> String {
    if let Ok(s) = fs::read_to_string("/proc/cpuinfo") {
        for l in s.lines() {
            if l.starts_with("model name") {
                if let Some(i) = l.find(':') {
                    return l[i + 1..].trim().to_string();
                }
            }
        }
    }
    "unknown".into()
}

fn jesc(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).flat_map(|c| if c == '"' || c == '\\' { vec!['\\', c] } else { vec![c] }).collect()
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(k) = args.iter().position(|a| a == "--records-checksum") { // frugal: ISS-168 `[--limit N] FILE...`: per file `BASENAME checksum errors`
        let (mut limit, mut fl) = (usize::MAX, Vec::new());
        let mut i = k + 1;
        while i < args.len() {
            if args[i] == "--limit" && i + 1 < args.len() { i += 1; limit = args[i].parse().unwrap_or(usize::MAX); } else if !args[i].starts_with('-') { fl.push(args[i].clone()); }
            i += 1;
        }
        for f in fl {
            let raw = fs::read(&f).unwrap_or_else(|_| { eprintln!("cannot read file"); std::process::exit(1) });
            let (mut cs, mut errs) = (RecSum::default(), 0);
            for &(o, l) in split_records(&raw).iter().take(limit) {
                if !process_records(&String::from_utf8_lossy(&raw[o..o + l]), &mut cs) { errs += 1; }
            }
            println!("rust {} {} {}", std::path::Path::new(&f).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default(), cs.text(), errs);
        }
        return;
    }
    if let Some(k) = args.iter().position(|a| a == "--extract-checksum") { // frugal: ISS-169 `[--limit N] FILE...`: per file `rust BASENAME numeric:touched:sum_bits errors`
        let (mut limit, mut fl) = (usize::MAX, Vec::new());
        let mut i = k + 1;
        while i < args.len() {
            if args[i] == "--limit" && i + 1 < args.len() { i += 1; limit = args[i].parse().unwrap_or(usize::MAX); } else if !args[i].starts_with('-') { fl.push(args[i].clone()); }
            i += 1;
        }
        for f in fl {
            let raw = fs::read(&f).unwrap_or_else(|_| { eprintln!("cannot read file"); std::process::exit(1) });
            let (mut ex, mut c, mut errs) = (ExtractSum::default(), Checks::default(), 0);
            for &(o, l) in split_records(&raw).iter().take(limit) {
                if !process(&String::from_utf8_lossy(&raw[o..o + l]), true, &mut c, &mut ex) { errs += 1; }
            }
            println!("rust {} {}:{}:{:016x} {}", std::path::Path::new(&f).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default(), ex.numeric, ex.touched, ex.sum.to_bits(), errs);
        }
        return;
    }
    let (mut task, mut out, mut files) = (String::new(), String::new(), Vec::<String>::new());
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let mut threads = cores;
    let mut list_path = String::new();
    let mut budget = f64::INFINITY; // optional --budget SECS: stop after a pass once timed total >= budget
    let mut grp = 1usize;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--task" => { i += 1; task = args[i].clone(); }
            "--out" => { i += 1; out = args[i].clone(); }
            "--threads" => { i += 1; threads = args[i].parse().unwrap_or(1).max(1); }
            "--group" => { i += 1; grp = args[i].parse().unwrap_or(1).max(1); } // frugal: ISS-189
            "--budget" => { i += 1; budget = args[i].parse().unwrap_or(f64::INFINITY); }
            "--corpus-list" => { i += 1; list_path = args[i].clone(); }
            "--corpus" => {
                while i + 1 < args.len() && !args[i + 1].starts_with('-') { i += 1; files.push(args[i].clone()); }
            }
            _ => {}
        }
        i += 1;
    }
    if !list_path.is_empty() {
        match fs::read(&list_path) {
            Ok(b) => files.extend(String::from_utf8_lossy(&b).lines().map(|l| l.trim_end_matches('\r')).filter(|l| !l.is_empty()).map(String::from)),
            Err(_) => { eprintln!("cannot read corpus list"); std::process::exit(1); }
        }
    }
    if (task != "tokenize" && task != "extract" && task != "records") || out.is_empty() || files.is_empty() {
        eprintln!("usage: --task tokenize|extract|records --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]");
        std::process::exit(2);
    }
    let extract = task == "extract";
    let records = task == "records"; // frugal: ISS-168
    let os = format!("Linux {}", fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default().trim());
    let mut rows: Vec<String> = Vec::new();
    // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
    let mut pre = Checks::default();
    let mut pre_rec = RecSum::default();
    {
        let mut pex = ExtractSum::default();
        let mut left = 100usize;
        let mut pbytes = 0usize;
        for f in &files {
            if left == 0 { break; }
            let raw = match fs::read(f) { Ok(r) => r, Err(_) => { eprintln!("cannot read corpus file"); std::process::exit(1); } };
            for &(o, l) in split_records(&raw).iter() {
                if left == 0 { break; }
                if records {
                    let r = String::from_utf8_lossy(&raw[o..o + l]);
                    if process_records(&r, &mut pre_rec) { // the counts are of accepted records only (as the passes)
                        lex_counts(r.as_bytes(), &mut pre.seg, &mut pre.obx);
                    }
                } else {
                    let r = String::from_utf8_lossy(&raw[o..o + l]);
                    if process(&r, extract, &mut pre, &mut pex) && !extract { raw_values(&r, &mut pre); } // frugal: ISS-173  untimed
                }
                left -= 1;
                pbytes += l;
                if pbytes >= 1_048_576 { left = 0; }
            }
        }
        std::hint::black_box(pex.sum);
    }
    struct WRes { secs: f64, lat: Vec<f64>, c: Checks, errs: i64, msgs: usize, bytes: usize, ep: Vec<[usize; 4]> }
    struct PassTot { secs: f64, lat: Vec<f64>, c: Checks, errs: i64, msgs: usize, bytes: usize, cut: bool, ep: Vec<[usize; 4]> }
    // Per-pass wall deadline (pass start + budget), as ns since t_base; u64::MAX = unlimited.
    let t_base = Instant::now();
    let deadline_ns = AtomicU64::new(u64::MAX);
    let cut = AtomicBool::new(false);
    let any_done = AtomicBool::new(false);
    let expired = || any_done.load(Ordering::Relaxed) && (t_base.elapsed().as_nanos() as u64) > deadline_ns.load(Ordering::Relaxed);
    let n_w = threads.min(files.len()).max(1);
    let next = AtomicUsize::new(0);
    let keep = AtomicBool::new(false);
    let stop = AtomicBool::new(false);
    let start_b = Barrier::new(n_w + 1);
    let end_b = Barrier::new(n_w + 1);
    let results: Mutex<Vec<WRes>> = Mutex::new(Vec::new());
    let base = std::path::Path::new(if list_path.is_empty() { &files[0] } else { &list_path })
        .file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let mut passes: Vec<PassTot> = Vec::new();
    let mut subset = false;
    let mut first_ep: Vec<[usize; 4]> = Vec::new();
    std::thread::scope(|sc| {
        for _ in 0..n_w {
            sc.spawn(|| loop {
                start_b.wait();
                if stop.load(Ordering::SeqCst) { break; }
                let kp = keep.load(Ordering::SeqCst);
                let mut w = WRes { secs: 0.0, lat: Vec::new(), c: Checks::default(), errs: 0, msgs: 0, bytes: 0, ep: Vec::new() };
                let mut ex = ExtractSum::default();
                let mut rs = RecSum::default();
                loop {
                    if cut.load(Ordering::Relaxed) { break; }
                    if expired() { cut.store(true, Ordering::SeqCst); break; }
                    let fi = next.fetch_add(1, Ordering::SeqCst);
                    if fi >= files.len() { break; }
                    let raw = match fs::read(&files[fi]) { Ok(r) => r, Err(_) => { eprintln!("cannot read corpus file"); std::process::exit(1); } };
                    let recs = split_records(&raw);
                    // ASCII corpora: offsets identical; keep raw bytes only when lossy conversion was needed
                    let (text, rawk) = match String::from_utf8(raw) {
                        Ok(s) => (s, None),
                        Err(e) => { let b = e.into_bytes(); (String::from_utf8_lossy(&b).into_owned(), Some(b)) }
                    };
                    if kp { w.lat.reserve(recs.len()); }
                    let mut dur = 0f64;
                    let mut oks: Vec<bool> = Vec::with_capacity(grp);
                    let mut g0 = 0usize;
                    while g0 < recs.len() {
                        if cut.load(Ordering::Relaxed) || expired() { cut.store(true, Ordering::SeqCst); break; }
                        // frugal: ISS-189 one clock pair per call of `grp` records; the file's last call takes the remainder
                        let g1 = (g0 + grp).min(recs.len());
                        let gr: Vec<std::borrow::Cow<str>> = recs[g0..g1].iter().map(|&(o, l)| match &rawk {
                            Some(b) => String::from_utf8_lossy(b.get(o..o + l).unwrap_or(&[])),
                            None => std::borrow::Cow::Borrowed(text.get(o..o + l).unwrap_or("")),
                        }).collect();
                        oks.clear();
                        let t0 = Instant::now();
                        for r in &gr {
                            oks.push(if records { process_records(r, &mut rs) } else { process(r, extract, &mut w.c, &mut ex) });
                        }
                        let d_rec = t0.elapsed().as_secs_f64(); // the timer stops before the untimed counts of accepted records
                        for (k, r) in gr.iter().enumerate() {
                            let (o, l) = recs[g0 + k];
                            w.bytes += l;
                            w.msgs += 1;
                            let ok = oks[k];
                            if records && ok { lex_counts(r.as_bytes(), &mut w.c.seg, &mut w.c.obx); }
                            if !records && !extract && ok { raw_values(r, &mut w.c); } // frugal: ISS-173  tokenize: untimed lexical value count
                            if !ok {
                                w.errs += 1;
                                if kp && w.ep.len() < 20 {
                                    let rb: &[u8] = match &rawk { Some(b) => b.get(o..o + l).unwrap_or(&[]), None => &text.as_bytes()[o..o + l] };
                                    w.ep.push([fi, g0 + k, l, seg_count(rb)]);
                                }
                            }
                        }
                        g0 = g1;
                        let d = d_rec;
                        dur += d;
                        if kp { w.lat.push(d * 1e6); }
                        if !any_done.load(Ordering::Relaxed) { any_done.store(true, Ordering::Relaxed); }
                    }
                    w.secs += dur;
                }
                std::hint::black_box((ex.sum, rs.num));
                results.lock().unwrap().push(w);
                end_b.wait();
            });
        }
        let run_pass = |kp: bool| -> PassTot {
            next.store(0, Ordering::SeqCst);
            cut.store(false, Ordering::SeqCst);
            any_done.store(false, Ordering::SeqCst);
            deadline_ns.store(
                if budget.is_finite() && budget < 1e9 && budget > 0.0 { t_base.elapsed().as_nanos() as u64 + (budget * 1e9) as u64 } else { u64::MAX },
                Ordering::SeqCst);
            keep.store(kp, Ordering::SeqCst);
            start_b.wait();
            end_b.wait();
            let mut t = PassTot { secs: 0.0, lat: Vec::new(), c: Checks::default(), errs: 0, msgs: 0, bytes: 0, cut: false, ep: Vec::new() };
            t.cut = false;
            for w in results.lock().unwrap().drain(..) {
                t.secs = t.secs.max(w.secs);
                t.lat.extend(w.lat);
                t.c.seg += w.c.seg; t.c.obx += w.c.obx; t.c.val += w.c.val;
                t.errs += w.errs; t.ep.extend(w.ep); t.msgs += w.msgs; t.bytes += w.bytes;
            }
            t.cut = cut.load(Ordering::SeqCst);
            t
        };
        run_pass(false);
        let mut total = 0.0;
        loop {
            let p = run_pass(true);
            total += p.secs;
            let was_cut = p.cut;
            if passes.is_empty() { first_ep = p.ep.clone(); }
            passes.push(p);
            if was_cut { subset = true; break; }
            if total >= budget || (passes.len() >= 3 && total >= 2.0) { break; }
        }
        stop.store(true, Ordering::SeqCst);
        start_b.wait();
    });
    let mut idx: Vec<usize> = (0..passes.len()).collect();
    idx.sort_by(|&a, &b| passes[a].secs.partial_cmp(&passes[b].secs).unwrap());
    let np = passes.len();
    let t_n = n_w;
    let m = &mut passes[idx[idx.len() / 2]];
    let (msgs, nbytes) = (m.msgs, m.bytes);
    let mut ep = std::mem::take(&mut first_ep);
    ep.sort(); ep.truncate(20);
    let eps = if m.errs > 0 && !ep.is_empty() {
        format!(",\"error_positions\":[{}]", ep.iter().map(|e| format!("[{},{},{},{}]", e[0], e[1], e[2], e[3])).collect::<Vec<_>>().join(","))
    } else { String::new() };
    m.lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pct = |q: f64| -> f64 { if m.lat.is_empty() { 0.0 } else { m.lat[((q * m.lat.len() as f64) as usize).min(m.lat.len() - 1)] } };
    let n = msgs as f64;
    // frugal: ISS-168 records: `values` is not defined for the task (null); the row carries the checksum strings of the prefix and (uncut pass) the whole stream, untimed
    let (mv, pv) = if records { ("null".to_string(), "null".to_string()) } else { (m.c.val.to_string(), pre.val.to_string()) };
    let rj = if records {
        let full = if subset {
            "null".to_string()
        } else {
            let mut cs = RecSum::default();
            for f in &files {
                let raw = fs::read(f).unwrap_or_else(|_| { eprintln!("cannot read corpus file"); std::process::exit(1) });
                for &(o, l) in split_records(&raw).iter() { process_records(&String::from_utf8_lossy(&raw[o..o + l]), &mut cs); }
            }
            format!("\"{}\"", cs.text())
        };
        format!(",\"records_checksum\":{{\"prefix\":\"{}\",\"full\":{}}}", pre_rec.text(), full)
    } else { String::new() };
    rows.push(format!(
        "{{\"schema\":\"hl7bench/1\",\"contestant\":\"{}\",\"version\":\"{}\",\"task\":\"{}\",\"class\":\"{}\",\"messages\":{},\"bytes\":{},\"passes\":{},\"seconds\":{:.6},\"msgs_per_s\":{:.2},\"mb_per_s\":{:.2},\"p50_us\":{:.3},\"p99_us\":{:.3},\"peak_rss_kb\":{},\"threads\":{},\"errors\":{},\"checks\":{{\"segments\":{},\"obx\":{},\"values\":{}}},\"prefix_checks\":{{\"segments\":{},\"obx\":{},\"values\":{}}},\"machine\":{{\"cpu_model\":\"{}\",\"cores\":{},\"os\":\"{}\"}}{}{}{},\"group\":{}}}",
        CONTESTANT, VERSION, task, jesc(&base), msgs, nbytes, np, m.secs, n / m.secs, nbytes as f64 / 1e6 / m.secs,
        pct(0.5), pct(0.99), peak_rss(), t_n, m.errs, m.c.seg, m.c.obx, mv, pre.seg, pre.obx, pv, jesc(&cpu_model()), cores, jesc(&os),
        eps, if subset { ",\"msgs_subset\":true" } else { "" }, rj, grp
    ));
    fs::write(&out, format!("[\n{}\n]\n", rows.join(",\n"))).unwrap_or_else(|_| std::process::exit(1));
}
