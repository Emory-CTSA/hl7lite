// hl7bench/1 harness for the Rust contestants (frugal: ISS-314, DES-052): canonical split, untimed prefix checks, timed passes, report row.
// One adapter per library (src/adapters); src/main.rs (and the AGPL bin) select it with --lib NAME (NAME = manifest contestant name).
pub mod adapters;
pub mod records; // frugal: ISS-168 equal-work records task (hl7-parser 0.2.0 only)
use records::{lex_counts, process_records, RecSum};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Barrier, Mutex};
use std::time::Instant;

/// `rustc -V` of the toolchain that built this runner (build.rs), carried in every row's version string.
pub const RUSTC: &str = env!("HL7BENCH_RUSTC");

#[derive(Default, Clone, Copy)]
pub struct Checks {
    pub seg: i64,
    pub obx: i64,
    pub val: i64,
}

/// One library: `process(rec, extract, checks, sums)` parses one record through the library and returns false on a parse error
/// (extract/5 rule, eval/benches/SPEC.md; tokenize = parse + the library's segment and OBX counts, no value work).
pub type ProcessFn = fn(&str, bool, &mut Checks, &mut ExtractSum) -> bool;

/// frugal: ISS-332  the operations of eval/benches/SPEC.md "Operation tasks" (parse is `process` with extract = false).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Op {
    Get,
    Tree,
    Validate,
    Render,
}

impl Op {
    pub fn from_name(t: &str) -> Option<Op> {
        match t {
            "get" => Some(Op::Get),
            "tree" => Some(Op::Tree),
            "validate" => Some(Op::Validate),
            "render" => Some(Op::Render),
            _ => None,
        }
    }
}

/// The timed operation's sink: get (found, raw length), tree (leaves, leaf length), validate (errors, warnings), render (-, length).
/// `keep` (--op-checksum only, untimed): render stores its output in `last` for the round-trip comparison, and an adapter whose timed
/// operation returns the library's own (decoded) values rebuilds the raw (escaped) lengths of the checksum here, never in the timer
/// (owner rule 2026-11-17).
#[derive(Default)]
pub struct OpSum {
    pub a: u64,
    pub b: u64,
    pub keep: bool,
    pub last: String,
}

impl OpSum {
    /// One `get` read: found when non-empty; `len` = its raw (escaped) length.
    #[inline]
    pub fn read(&mut self, len: usize) {
        if len > 0 {
            self.a += 1;
            self.b += len as u64;
        }
    }
    /// One `tree` leaf: counted when non-empty.
    #[inline]
    pub fn leaf(&mut self, len: usize) {
        if len > 0 {
            self.a += 1;
            self.b += len as u64;
        }
    }
    /// One `render` output as the library's bytes (no text conversion in the timer; `keep` converts for the comparison).
    #[inline]
    pub fn rendered_bytes(&mut self, out: Vec<u8>) {
        self.b += out.len() as u64;
        if self.keep {
            self.last = String::from_utf8_lossy(&out).into_owned();
        }
    }
    /// One `render` output.
    #[inline]
    pub fn rendered(&mut self, out: String) {
        self.b += out.len() as u64;
        if self.keep {
            self.last = out;
        }
    }
}

/// A message the library parsed (untimed), ready for one timed operation; false = the operation failed (one error).
pub trait Parsed {
    fn op(&self, op: Op, s: &mut OpSum) -> bool;
}

/// The library's parse for the operation tasks (None = parse error).
pub type PrepFn = for<'a> fn(&'a str) -> Option<Box<dyn Parsed + 'a>>;

/// frugal: ISS-437  tree/4 (owner 2026-11-21), every library: parse + visit in one call, timed together;
/// false = the parse failed (one error, timed as a parse row's).
pub type TreeFn = fn(&str, &mut OpSum) -> bool;

/// The raw record of the tree task: nothing is parsed before the clock.
struct RawTree<'a>(&'a str, TreeFn);

impl Parsed for RawTree<'_> {
    fn op(&self, op: Op, s: &mut OpSum) -> bool {
        op == Op::Tree && (self.1)(self.0, s)
    }
}

/// The untimed preparation of one record for `op`: the library's parse, or for the tree the raw text.
pub fn prepare<'a>(lib: &Lib, op: Op, r: &'a str) -> Option<Box<dyn Parsed + 'a>> {
    match (op, lib.tree_raw) {
        (Op::Tree, Some(t)) => Some(Box::new(RawTree(r, t))),
        _ => (lib.prep?)(r),
    }
}

/// frugal: ISS-372  one file kept by `--reuse-parsed`: record offsets, the records' text (leaked: it lives until the process ends, which
/// is the point of reuse) and the library's parse results (None = rejected).
struct FileCache {
    recs: Vec<(usize, usize)>,
    texts: Vec<&'static str>,
    parsed: Vec<Option<Box<dyn Parsed + 'static>>>,
}

/// A parse result may hold non-Send state (Rc, Cell); a file's cache is touched by one worker per pass (its Mutex is held for the file)
/// and the passes are separated by barriers, so the whole object graph only ever moves between threads, never runs on two at once.
struct Kept(FileCache);
unsafe impl Send for Kept {}

fn build_cache(lib: &Lib, op: Op, path: &str) -> FileCache {
    let raw = fs::read(path).unwrap_or_else(|_| { eprintln!("cannot read corpus file"); std::process::exit(1) });
    let recs = split_records(&raw);
    let texts: Vec<&'static str> = recs.iter().map(|&(o, l)| &*Box::leak(String::from_utf8_lossy(&raw[o..o + l]).into_owned().into_boxed_str())).collect();
    let parsed = texts.iter().map(|&t| prepare(lib, op, t)).collect();
    FileCache { recs, texts, parsed }
}

pub struct Lib {
    /// manifest contestant name (= --lib value), written into the row
    pub name: &'static str,
    /// first word of an --extract-checksum line
    pub tag: &'static str,
    pub version: String,
    pub process: ProcessFn,
    /// the records task (ISS-168): hl7-parser 0.2.0 only (owner Q6: the new contestants run tokenize + extract)
    pub records: bool,
    /// frugal: ISS-332  the parse of the operation tasks and the operations it supports (manifest `tasks`; others: unsupported_op)
    pub prep: Option<PrepFn>,
    /// frugal: ISS-437  the tree task (tree/4): parse + visit timed (TreeFn); Some for every library that has Op::Tree
    pub tree_raw: Option<TreeFn>,
    pub ops: &'static [Op],
}
// Canonical split (eval/benches/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
pub fn split_records(d: &[u8]) -> Vec<(usize, usize)> {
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

pub fn seg_count(b: &[u8]) -> usize {
    b.split(|&c| c == b'\r' || c == b'\n').filter(|x| !x.is_empty()).count()
}

// frugal: ISS-169  extract accumulators of one worker (eval/benches/SPEC.md "extract"): numeric OBX-5 tokens, characters of every PID/PV1/OBR
// field read, and the running double sum of the numeric tokens (message order, token order).
#[derive(Default, Clone, Copy)]
pub struct ExtractSum {
    pub numeric: u64,
    pub touched: u64,
    pub sum: f64,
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

/// The harness: `--records-checksum`, `--extract-checksum` and the timed `--task` run of one library (args without the --lib pair).
pub fn run(lib: &Lib, args: Vec<String>) {
    let process = lib.process;
    if let Some(k) = args.iter().position(|a| a == "--records-checksum").filter(|_| lib.records) { // frugal: ISS-168 `[--limit N] FILE...`: per file `BASENAME checksum errors`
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
            println!("{} {} {} {}", lib.tag, std::path::Path::new(&f).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default(), cs.text(), errs);
        }
        return;
    }
    if let Some(k) = args.iter().position(|a| a == "--op-checksum") { // frugal: ISS-332 `TASK [--limit N] FILE...`: per file `TAG BASENAME CHECKSUM errors`
        let task = args.get(k + 1).cloned().unwrap_or_default();
        let task = if task == "tokenize" { "parse".to_string() } else { task };
        let op = Op::from_name(&task);
        if task != "parse" && !op.is_some_and(|o| lib.ops.contains(&o)) {
            eprintln!("--op-checksum: task not run by this library");
            std::process::exit(2);
        }
        let (mut limit, mut fl) = (usize::MAX, Vec::new());
        let mut reuse_ck = false; // frugal: ISS-372  --reuse: the operation runs twice on the parsed message, the second run is the checksum
        let mut i = k + 2;
        while i < args.len() {
            if args[i] == "--limit" && i + 1 < args.len() { i += 1; limit = args[i].parse().unwrap_or(usize::MAX); } else if args[i] == "--reuse" { reuse_ck = true; } else if !args[i].starts_with('-') { fl.push(args[i].clone()); }
            i += 1;
        }
        for f in fl {
            let raw = fs::read(&f).unwrap_or_else(|_| { eprintln!("cannot read file"); std::process::exit(1) });
            let (mut c, mut ex, mut os, mut errs, mut exact) = (Checks::default(), ExtractSum::default(), OpSum { keep: true, ..Default::default() }, 0, 0u64);
            for &(o, l) in split_records(&raw).iter().take(limit) {
                let r = String::from_utf8_lossy(&raw[o..o + l]);
                let ok = match op {
                    None => { let ok = process(&r, false, &mut c, &mut ex); if ok { raw_values(&r, &mut c); } ok }
                    Some(op) => match prepare(lib, op, &r) {
                        None => false,
                        Some(p) => {
                            if reuse_ck && !p.op(op, &mut OpSum { keep: true, ..Default::default() }) { errs += 1; continue; }
                            let b0 = os.b;
                            let ok = p.op(op, &mut os);
                            if ok && op == Op::Render {
                                let out = os.last.trim_end_matches(['\r', '\n']);
                                let want: String = r.replace("\r\n", "\r").replace('\n', "\r");
                                exact += (out == want) as u64;
                                os.b = b0 + out.len() as u64;
                            }
                            ok
                        }
                    },
                };
                if !ok { errs += 1; }
            }
            let ck = match op { None => format!("{}:{}:{}", c.seg, c.obx, c.val), Some(Op::Render) => format!("{}:{}", exact, os.b), Some(_) => format!("{}:{}", os.a, os.b) };
            println!("{} {} {} {}", lib.tag, std::path::Path::new(&f).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default(), ck, errs);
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
            println!("{} {} {}:{}:{:016x} {}", lib.tag, std::path::Path::new(&f).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default(), ex.numeric, ex.touched, ex.sum.to_bits(), errs);
        }
        return;
    }
    let (mut task, mut out, mut files) = (String::new(), String::new(), Vec::<String>::new());
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let mut threads = cores;
    let mut list_path = String::new();
    let mut budget = f64::INFINITY; // optional --budget SECS: stop after a pass once timed total >= budget
    let (mut min_passes, mut zero_passes) = (3usize, 1usize); // --min-passes N sets both; at --budget 0 exactly zero_passes passes (ISS-187)
    let mut grp = 1usize;
    let mut reuse_parsed = false; // frugal: ISS-372  --reuse-parsed: parse once per row, every pass runs the operation on the kept parsed messages
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--task" => { i += 1; task = args[i].clone(); }
            "--out" => { i += 1; out = args[i].clone(); }
            "--threads" => { i += 1; threads = args[i].parse().unwrap_or(1).max(1); }
            "--reuse-parsed" => { reuse_parsed = true; }
            "--group" => { i += 1; grp = args[i].parse().unwrap_or(1).max(1); } // frugal: ISS-189
            "--min-passes" => { i += 1; if let Ok(n) = args[i].parse::<usize>() { if n >= 1 { min_passes = n; zero_passes = n; } } }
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
    let op = Op::from_name(&task).filter(|o| lib.ops.contains(o)); // frugal: ISS-332
    if (task != "tokenize" && task != "parse" && task != "extract" && !(task == "records" && lib.records) && op.is_none()) || out.is_empty() || files.is_empty() {
        eprintln!("usage: --task parse|tokenize|extract|records|get|tree|validate|render --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]");
        std::process::exit(2);
    }
    let extract = task == "extract";
    let reuse = reuse_parsed && op.is_some() && op != Some(Op::Tree); // frugal: ISS-372, ISS-437  nothing is parsed outside the tree timer
    let cache: Vec<Mutex<Option<Kept>>> = (0..files.len()).map(|_| Mutex::new(None)).collect();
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
                } else if let Some(op) = op { // frugal: ISS-332  untimed parse + operation; lexical counts of an accepted record
                    let r = String::from_utf8_lossy(&raw[o..o + l]);
                    let mut os = OpSum::default();
                    if prepare(&lib, op, &r).is_some_and(|p| p.op(op, &mut os)) {
                        lex_counts(r.as_bytes(), &mut pre.seg, &mut pre.obx);
                        raw_values(&r, &mut pre);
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
                let mut os = OpSum::default();
                loop {
                    if cut.load(Ordering::Relaxed) { break; }
                    if expired() { cut.store(true, Ordering::SeqCst); break; }
                    let fi = next.fetch_add(1, Ordering::SeqCst);
                    if fi >= files.len() { break; }
                    // frugal: ISS-372  reuse: the file's cache (built untimed by the first worker that needs it) is held for the file
                    let mut cg = if reuse { Some(cache[fi].lock().unwrap()) } else { None };
                    if let Some(g) = cg.as_mut() { if g.is_none() { **g = Some(Kept(build_cache(&lib, op.unwrap(), &files[fi]))); } }
                    let fc: Option<&FileCache> = cg.as_ref().map(|g| &g.as_ref().unwrap().0);
                    let (recs, text, rawk) = if let Some(fc) = fc { (fc.recs.clone(), String::new(), None) } else {
                    let raw = match fs::read(&files[fi]) { Ok(r) => r, Err(_) => { eprintln!("cannot read corpus file"); std::process::exit(1); } };
                    let recs = split_records(&raw);
                    // ASCII corpora: offsets identical; keep raw bytes only when lossy conversion was needed
                    let (text, rawk) = match String::from_utf8(raw) {
                        Ok(s) => (s, None),
                        Err(e) => { let b = e.into_bytes(); (String::from_utf8_lossy(&b).into_owned(), Some(b)) }
                    };
                    (recs, text, rawk) };
                    if kp { w.lat.reserve(recs.len()); }
                    let mut dur = 0f64;
                    let mut oks: Vec<bool> = Vec::with_capacity(grp);
                    let mut g0 = 0usize;
                    while g0 < recs.len() {
                        if cut.load(Ordering::Relaxed) || expired() { cut.store(true, Ordering::SeqCst); break; }
                        // frugal: ISS-189 one clock pair per call of `grp` records; the file's last call takes the remainder
                        let g1 = (g0 + grp).min(recs.len());
                        let gr: Vec<std::borrow::Cow<str>> = recs[g0..g1].iter().enumerate().map(|(k, &(o, l))| match (&rawk, fc) {
                            (_, Some(fc)) => std::borrow::Cow::Borrowed(fc.texts[g0 + k]),
                            (Some(b), _) => String::from_utf8_lossy(b.get(o..o + l).unwrap_or(&[])),
                            (None, _) => std::borrow::Cow::Borrowed(text.get(o..o + l).unwrap_or("")),
                        }).collect();
                        oks.clear();
                        // frugal: ISS-332  operation tasks: the library parses the call's records before the clock starts
                        let parsed: Vec<Option<Box<dyn Parsed + '_>>> = match (op, fc) { (Some(o), None) => gr.iter().map(|r| prepare(&lib, o, r)).collect(), _ => Vec::new() };
                        let prs: Vec<&Option<Box<dyn Parsed + '_>>> = match fc { Some(fc) => fc.parsed[g0..g1].iter().collect(), None => parsed.iter().collect() };
                        let t0 = Instant::now();
                        if let Some(op) = op {
                            for p in &prs {
                                oks.push(match p { Some(p) => p.op(op, &mut os), None => false });
                            }
                        } else {
                            for r in &gr {
                                oks.push(if records { process_records(r, &mut rs) } else { process(r, extract, &mut w.c, &mut ex) });
                            }
                        }
                        let d_rec = t0.elapsed().as_secs_f64(); // the timer stops before the untimed counts of accepted records
                        drop(prs);
                        drop(parsed);
                        for (k, r) in gr.iter().enumerate() {
                            let (o, l) = recs[g0 + k];
                            w.bytes += l;
                            w.msgs += 1;
                            let ok = oks[k];
                            if (records || op.is_some()) && ok { lex_counts(r.as_bytes(), &mut w.c.seg, &mut w.c.obx); }
                            if !records && !extract && ok { raw_values(r, &mut w.c); } // frugal: ISS-173  tokenize: untimed lexical value count
                            if !ok {
                                w.errs += 1;
                                if kp && w.ep.len() < 20 {
                                    let rb: &[u8] = match (&rawk, fc) { (_, Some(_)) => r.as_bytes(), (Some(b), _) => b.get(o..o + l).unwrap_or(&[]), (None, _) => &text.as_bytes()[o..o + l] };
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
                std::hint::black_box((ex.sum, rs.num, os.a, os.b));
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
        let loop_t0 = Instant::now(); // wall cap (SPEC.md Operation tasks); frugal: ISS-371 shared by every adapter incl. the agpl bin
        loop {
            let p = run_pass(true);
            total += p.secs;
            let was_cut = p.cut;
            if passes.is_empty() { first_ep = p.ep.clone(); }
            passes.push(p);
            if was_cut { subset = true; break; }
            if if budget <= 0.0 { passes.len() >= zero_passes } else { total >= budget || (passes.len() >= min_passes && (total >= 2.0 || loop_t0.elapsed().as_secs_f64() >= budget.max(2.0) * 3.0)) } { break; } // frugal: ISS-373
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
        lib.name, jesc(&lib.version), task, jesc(&base), msgs, nbytes, np, m.secs, n / m.secs, nbytes as f64 / 1e6 / m.secs,
        pct(0.5), pct(0.99), peak_rss(), t_n, m.errs, m.c.seg, m.c.obx, mv, pre.seg, pre.obx, pv, jesc(&cpu_model()), cores, jesc(&os),
        eps, if subset { ",\"msgs_subset\":true" } else { "" }, rj, grp
    ));
    fs::write(&out, format!("[\n{}\n]\n", rows.join(",\n"))).unwrap_or_else(|_| std::process::exit(1));
}
