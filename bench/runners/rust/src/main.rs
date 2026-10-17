// hl7bench/1 runner for Rust: hl7-parser crate (pinned 0.2.0, see bench/RESULTS_NOTES.md).
use hl7_parser::ParsedMessage;
use std::fs;
use std::num::NonZeroUsize;
use std::time::Instant;

const CONTESTANT: &str = "rust-hl7-parser";
const VERSION: &str = "hl7-parser 0.2.0 (rustc 1.75, release)";

#[derive(Default, Clone, Copy)]
struct Checks {
    seg: i64,
    obx: i64,
    val: i64,
}

fn split_records(d: &[u8]) -> Vec<(usize, usize)> {
    let mut v = Vec::new();
    let n = d.len();
    let (mut start, mut i) = (0usize, 0usize);
    while i < n {
        let mut sep = 0;
        if d[i] == b'\n' && i + 1 < n && d[i + 1] == b'\n' {
            sep = 2;
        } else if d[i] == b'\r' && i + 3 < n && d[i + 1] == b'\n' && d[i + 2] == b'\r' && d[i + 3] == b'\n' {
            sep = 4;
        }
        if sep > 0 {
            if i > start {
                v.push((start, i - start));
            }
            i += sep;
            while i < n && (d[i] == b'\n' || d[i] == b'\r') {
                i += 1;
            }
            start = i;
        } else {
            i += 1;
        }
    }
    if n > start {
        v.push((start, n - start));
    }
    v
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

// returns false on parse error
fn process(rec: &str, extract: bool, c: &mut Checks, acc: &mut f64) -> bool {
    let msg = match ParsedMessage::parse(rec, true) {
        Ok(m) => m,
        Err(_) => return false,
    };
    for (name, segs) in msg.segments.iter() {
        c.seg += segs.0.len() as i64;
        let isx = extract && (*name == "PID" || *name == "PV1" || *name == "OBR");
        if isx {
            for s in segs.0.iter() {
                for f in s.fields.iter() {
                    *acc += f.source(rec).len() as f64;
                    for r in f.repeats.iter() {
                        *acc += r.components.len() as f64;
                    }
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
            let vtype = s.field(nz(2)).map(|f| f.source(rec)).unwrap_or("");
            c.val += f5.repeats.len() as i64;
            if extract {
                for r in f5.repeats.iter() {
                    match vtype {
                        "NM" => {
                            if let Ok(x) = r.source(rec).parse::<f64>() {
                                *acc += x;
                            }
                        }
                        "NA" => {
                            for comp in r.components.iter() {
                                if let Ok(x) = comp.source(rec).parse::<f64>() {
                                    *acc += x;
                                }
                            }
                        }
                        _ => *acc += r.source(rec).len() as f64,
                    }
                }
            }
        }
    }
    true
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

struct Pass {
    secs: f64,
    lat: Vec<f64>,
    c: Checks,
    errs: i64,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (mut task, mut out, mut files) = (String::new(), String::new(), Vec::<String>::new());
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let mut threads = cores;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--task" => { i += 1; task = args[i].clone(); }
            "--out" => { i += 1; out = args[i].clone(); }
            "--threads" => { i += 1; threads = args[i].parse().unwrap_or(1).max(1); }
            "--corpus" => {
                while i + 1 < args.len() && !args[i + 1].starts_with('-') { i += 1; files.push(args[i].clone()); }
            }
            _ => {}
        }
        i += 1;
    }
    if (task != "tokenize" && task != "extract") || out.is_empty() || files.is_empty() {
        eprintln!("usage: --task tokenize|extract --corpus FILE... --out report.json [--threads N]");
        std::process::exit(2);
    }
    let extract = task == "extract";
    let os = format!("Linux {}", fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default().trim());
    let mut rows: Vec<String> = Vec::new();
    for fnm in &files {
        let raw = match fs::read(fnm) { Ok(r) => r, Err(_) => { eprintln!("cannot read corpus file"); std::process::exit(1); } };
        let recs_idx = split_records(&raw);
        let text = String::from_utf8_lossy(&raw).into_owned(); // ASCII corpora: offsets identical
        let nbytes: usize = recs_idx.iter().map(|r| r.1).sum();
        let base = std::path::Path::new(fnm).file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let t_n = threads.min(recs_idx.len().max(1));
        let run_pass = |keep: bool| -> Pass {
            let s0 = Instant::now();
            let mut results: Vec<(Vec<f64>, Checks, i64)> = Vec::new();
            std::thread::scope(|sc| {
                let hs: Vec<_> = (0..t_n).map(|t| {
                    let (recs, text) = (&recs_idx, &text);
                    sc.spawn(move || {
                        let (lo, hi) = (recs.len() * t / t_n, recs.len() * (t + 1) / t_n);
                        let mut lat = Vec::with_capacity(if keep { hi - lo } else { 0 });
                        let (mut c, mut acc, mut errs) = (Checks::default(), 0f64, 0i64);
                        for k in lo..hi {
                            let (o, l) = recs[k];
                            let r = text.get(o..o + l).unwrap_or("");
                            let t0 = Instant::now();
                            if !process(r, extract, &mut c, &mut acc) { errs += 1; }
                            if keep { lat.push(t0.elapsed().as_secs_f64() * 1e6); }
                        }
                        std::hint::black_box(acc);
                        (lat, c, errs)
                    })
                }).collect();
                for h in hs { results.push(h.join().unwrap()); }
            });
            let secs = s0.elapsed().as_secs_f64();
            let mut p = Pass { secs, lat: Vec::new(), c: Checks::default(), errs: 0 };
            for (l, c, e) in results {
                p.lat.extend(l); p.c.seg += c.seg; p.c.obx += c.obx; p.c.val += c.val; p.errs += e;
            }
            p
        };
        run_pass(false);
        let mut passes: Vec<Pass> = Vec::new();
        let mut total = 0.0;
        while total < 2.0 || passes.len() < 3 {
            let p = run_pass(true);
            total += p.secs;
            passes.push(p);
        }
        let mut idx: Vec<usize> = (0..passes.len()).collect();
        idx.sort_by(|&a, &b| passes[a].secs.partial_cmp(&passes[b].secs).unwrap());
        let np = passes.len();
        let m = &mut passes[idx[idx.len() / 2]];
        m.lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let pct = |q: f64| -> f64 { if m.lat.is_empty() { 0.0 } else { m.lat[((q * m.lat.len() as f64) as usize).min(m.lat.len() - 1)] } };
        let n = recs_idx.len() as f64;
        rows.push(format!(
            "{{\"schema\":\"hl7bench/1\",\"contestant\":\"{}\",\"version\":\"{}\",\"task\":\"{}\",\"class\":\"{}\",\"messages\":{},\"bytes\":{},\"passes\":{},\"seconds\":{:.6},\"msgs_per_s\":{:.2},\"mb_per_s\":{:.2},\"p50_us\":{:.3},\"p99_us\":{:.3},\"peak_rss_kb\":{},\"threads\":{},\"errors\":{},\"checks\":{{\"segments\":{},\"obx\":{},\"values\":{}}},\"machine\":{{\"cpu_model\":\"{}\",\"cores\":{},\"os\":\"{}\"}}}}",
            CONTESTANT, VERSION, task, jesc(&base), recs_idx.len(), nbytes, np, m.secs, n / m.secs, nbytes as f64 / 1e6 / m.secs,
            pct(0.5), pct(0.99), peak_rss(), t_n, m.errs, m.c.seg, m.c.obx, m.c.val, jesc(&cpu_model()), cores, jesc(&os)
        ));
    }
    fs::write(&out, format!("[\n{}\n]\n", rows.join(",\n"))).unwrap_or_else(|_| std::process::exit(1));
}
