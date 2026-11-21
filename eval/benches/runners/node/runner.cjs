'use strict';
// hl7bench/1 runner for three npm libraries (frugal: ISS-318); same protocol as eval/benches/runners/rust/src/lib.rs (the reference).
// `--lib NAME`: node-hl7 (npm hl7 1.1.1), node-hl7-parser (npm hl7-parser 0.2.1), node-health-level-seven-parser (npm health-level-seven-parser 1.2.2).
// Usage: --lib NAME --task parse|tokenize|extract|get|tree|validate|render --corpus FILE... | --corpus-list LIST --out OUT [--threads N] [--group G] [--budget SECS]
//        --lib NAME --extract-checksum [--limit N] FILE...
//        --lib NAME --op-checksum TASK [--limit N] FILE...
// Library notes (the adapters below do the extract/5 rule on each library's own result, nothing is worked around):
//  - hl7: segments split on '\r' only; a result is [name, field...] with field = [repeat][component][string | [subcomponent]]; parse returns null unless
//    the text starts with 'MSH'. Raw text is rebuilt from the tree with the literal separators '&', '^', '~'.
//  - hl7-parser: segments split on '\r' only, grouped by name in `.raw` (order kept within a name only); an empty line counts as a segment.
//  - health-level-seven-parser: segments split on '\n' only, so the text is converted CR -> LF (`replace(/\r/g, '\n')`) INSIDE the timer
//    (part of its cost); a line of <= 3 characters or without '|' after position 2 gives an undefined child (skipped, not counted).
//    OBX-5 repetitions/components come from the library's element tree (RepeatingField -> SubField -> Field).
// Sizes are UTF-8 bytes (the corpus is decoded per record as utf8, invalid bytes -> U+FFFD, as from_utf8_lossy does).
const fs = require('fs');
const os = require('os');
const path = require('path');
const { createRequire } = require('module');
const { isAscii } = require('buffer');
const { Worker, isMainThread, parentPort, workerData } = require('worker_threads');

const LIBS = { // name -> [npm package, version suffix]
  'node-hl7': ['hl7', ' (amida-tech)'],
  'node-hl7-parser': ['hl7-parser', ' (dugword)'],
  'node-health-level-seven-parser': ['health-level-seven-parser', ' (GoygovRustam)'],
};
const TP = path.join(__dirname, '../../third_party/node/package.json');

// ---- shared helpers -------------------------------------------------------------------------------------------------------------------
const NUM = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/; // the number rule (records.rs lex_number); \d is ASCII-only without the u flag
let asc = true; // the file being processed is pure ASCII: string length = byte length
const L = (s) => (asc ? s.length : Buffer.byteLength(s));
let sink = 0;

// Canonical split (eval/benches/SPEC.md): separator = run of >= 2 line terminators; pieces trimmed of \r/\n only. Returns [offset, length] pairs.
function splitRecords(d) {
  const v = [], n = d.length;
  const emit = (s, e) => {
    while (s < e && (d[s] === 13 || d[s] === 10)) s++;
    while (e > s && (d[e - 1] === 13 || d[e - 1] === 10)) e--;
    if (e > s) v.push([s, e - s]);
  };
  let start = 0, i = 0;
  while (i < n) {
    if (d[i] === 10 || (d[i] === 13 && i + 1 < n && d[i + 1] === 10)) {
      let j = i, cnt = 0;
      for (;;) {
        if (j < n && d[j] === 10) j += 1;
        else if (j + 1 < n && d[j] === 13 && d[j + 1] === 10) j += 2;
        else break;
        cnt++;
      }
      if (cnt >= 2) { emit(start, i); start = j; }
      i = j;
    } else i++;
  }
  emit(start, n);
  return v;
}
function segCount(b, o, l) { // non-empty pieces split on \r and \n
  let n = 0, inp = false;
  for (let i = o; i < o + l; i++) {
    if (b[i] === 13 || b[i] === 10) inp = false; else if (!inp) { inp = true; n++; }
  }
  return n;
}
// lexical `values` (SPEC.md): per OBX segment, 0 if OBX-5 is empty or absent, else 1 + (#'~' + #'^'); untimed
function rawValues(rec, c) {
  for (const s of rec.split(/[\r\n]/)) {
    if (!s.startsWith('OBX|')) continue;
    const f5 = s.split('|')[5];
    if (f5 !== undefined && f5.length) c.val += 1 + f5.split('~').length - 1 + f5.split('^').length - 1;
  }
}
// one token of OBX-5: convert when it satisfies the number rule (f32 for waveform NA), add to the running sum; returns the new sum or null
const conv = (t, f32) => (NUM.test(t) ? (f32 ? Math.fround(Number(t)) : Number(t)) : null);

// ---- adapters: process(rec, extract, c, ex) -> false on a parse error; accumulators are committed only on success ----------------------
function adapters(name) {
  const req = createRequire(TP);
  const pkg = LIBS[name][0];
  if (name === 'node-hl7') {
    const parseString = req('hl7').parseString;
    const flen = (f) => { // raw length of a field tree
      if (f === undefined) return 0;
      let n = f.length - 1;
      for (const rep of f) {
        n += rep.length - 1;
        for (const c of rep) {
          if (typeof c === 'string') n += L(c);
          else { n += c.length - 1; for (const s of c) n += L(s); }
        }
      }
      return n;
    };
    const rt = (f) => (f === undefined ? '' : f.map((rep) => rep.map((c) => (typeof c === 'string' ? c : c.join('&'))).join('^')).join('~'));
    return (rec, extract, c, ex) => {
      let segs;
      try { segs = parseString(rec); } catch (e) { return false; }
      if (!segs) return false;
      let obx = 0, val = 0, numeric = 0, touched = 0, sum = ex.sum;
      try {
        let wave = false;
        if (extract) {
          let m9, o4;
          for (const s of segs) {
            if (s[0] === 'MSH' && m9 === undefined) m9 = rt(s[9]);
            else if (s[0] === 'OBR' && o4 === undefined) o4 = rt(s[4]);
          }
          wave = (m9 === 'ORU^R01' || (m9 !== undefined && m9.startsWith('ORU^R01^'))) && o4 !== undefined && o4.startsWith('69121^MDC_OBS_WAVE_');
        }
        for (const s of segs) {
          const nm = s[0];
          if (nm === 'OBX') {
            obx++;
            const f5 = s[5];
            if (f5 === undefined || flen(f5) === 0 || !extract) continue;
            const t2 = rt(s[2]), f32 = t2 === 'NA' && wave, cv = t2 === 'NM' || t2 === 'NA';
            for (const rep of f5) for (const comp of rep) {
              val++;
              if (!cv) continue;
              const x = conv(typeof comp === 'string' ? comp : comp.join('&'), f32);
              if (x !== null) { numeric++; sum += x; }
            }
          } else if (extract && (nm === 'PID' || nm === 'PV1' || nm === 'OBR')) {
            for (let k = 1; k < s.length; k++) touched += flen(s[k]);
          }
        }
        c.seg += segs.length; c.obx += obx; c.val += val; ex.numeric += numeric; ex.touched += touched; ex.sum = sum;
        return true;
      } catch (e) { return false; }
    };
  }
  if (name === 'node-hl7-parser') {
    const parse = req('hl7-parser').parse;
    const flen = (f) => { // f = [repeat][component][subcomponent] strings
      if (f === undefined) return 0;
      let n = f.length - 1;
      for (const rep of f) {
        n += rep.length - 1;
        for (const c of rep) { n += c.length - 1; for (const s of c) n += L(s); }
      }
      return n;
    };
    const rt = (f) => (f === undefined ? '' : f.map((rep) => rep.map((c) => c.join('&')).join('^')).join('~'));
    return (rec, extract, c, ex) => {
      let r;
      try { const m = parse(rec); r = m && m.raw; } catch (e) { return false; }
      if (!r) return false;
      let seg = 0, obx = 0, val = 0, numeric = 0, touched = 0, sum = ex.sum;
      try {
        for (const k in r) seg += r[k].length;
        if (r.OBX) obx = r.OBX.length;
        if (extract) {
          const m9 = r.MSH ? rt(r.MSH[0].segment[8]) : '', o4 = r.OBR ? rt(r.OBR[0].segment[4]) : '';
          const wave = (m9 === 'ORU^R01' || m9.startsWith('ORU^R01^')) && o4.startsWith('69121^MDC_OBS_WAVE_');
          for (const k of ['PID', 'PV1', 'OBR']) {
            if (!r[k]) continue;
            for (const e of r[k]) { const s = e.segment; for (let i = 1; i < s.length; i++) touched += flen(s[i]); }
          }
          if (r.OBX) for (const e of r.OBX) {
            const s = e.segment, f5 = s[5];
            if (f5 === undefined || flen(f5) === 0) continue;
            const t2 = rt(s[2]), f32 = t2 === 'NA' && wave, cv = t2 === 'NM' || t2 === 'NA';
            for (const rep of f5) for (const comp of rep) {
              val++;
              if (!cv) continue;
              const x = conv(comp.join('&'), f32);
              if (x !== null) { numeric++; sum += x; }
            }
          }
        }
        c.seg += seg; c.obx += obx; c.val += val; ex.numeric += numeric; ex.touched += touched; ex.sum = sum;
        return true;
      } catch (e) { return false; }
    };
  }
  // node-health-level-seven-parser
  // Library bug: data/fieldDefinitions.js requires '../models/FieldDefinition' but the file is fieldDefinition.js (loads on case-insensitive
  // file systems only). That module is used only with withDefinitions=true; resolve that one request case-insensitively while loading.
  const Mod = require('module'), orig = Mod._resolveFilename;
  Mod._resolveFilename = function (r, ...a) { return orig.call(this, r === '../models/FieldDefinition' ? '../models/fieldDefinition' : r, ...a); };
  let M; try { M = req('health-level-seven-parser'); } finally { Mod._resolveFilename = orig; }
  const parser = new M.Hl7Parser();
  const RF = M.RepeatingField, SF = M.SubField;
  const fv = (e) => (e === undefined ? '' : e.value);
  return (rec, extract, c, ex) => {
    let kids;
    try { kids = parser.getHl7Model(rec.replace(/\r/g, '\n')).children; } catch (e) { return false; } // CR -> LF inside the timer (see top)
    if (!kids) return false;
    let seg = 0, obx = 0, val = 0, numeric = 0, touched = 0, sum = ex.sum;
    try {
      let wave = false;
      if (extract) {
        let m9, o4;
        for (const s of kids) {
          if (!s) continue;
          if (s.name === 'MSH' && m9 === undefined) m9 = fv(s.children[8]);
          else if (s.name === 'OBR' && o4 === undefined) o4 = fv(s.children[4]);
        }
        wave = (m9 === 'ORU^R01' || (m9 !== undefined && m9.startsWith('ORU^R01^'))) && o4 !== undefined && o4.startsWith('69121^MDC_OBS_WAVE_');
      }
      for (const s of kids) {
        if (!s) continue;
        seg++;
        const nm = s.name;
        if (nm === 'OBX') {
          obx++;
          const f5 = s.children[5];
          if (f5 === undefined || f5.value.length === 0 || !extract) continue;
          const t2 = fv(s.children[2]), f32 = t2 === 'NA' && wave, cv = t2 === 'NM' || t2 === 'NA';
          for (const rep of (f5 instanceof RF ? f5.children : [f5])) for (const comp of (rep instanceof SF ? rep.children : [rep])) {
            val++;
            if (!cv) continue;
            const x = conv(comp.value, f32);
            if (x !== null) { numeric++; sum += x; }
          }
        } else if (extract && (nm === 'PID' || nm === 'PV1' || nm === 'OBR')) {
          const ch = s.children;
          for (let k = 1; k < ch.length; k++) touched += L(ch[k].value);
        }
      }
      c.seg += seg; c.obx += obx; c.val += val; ex.numeric += numeric; ex.touched += touched; ex.sum = sum;
      return true;
    } catch (e) { return false; }
  };
}

// ---- operation tasks (frugal: ISS-332, DES-054; eval/benches/SPEC.md "Operation tasks", shape of the Rust runner) ----------------------------
// operations(name) -> { ops: Set of task names, prep(rec) -> the library's parse (null = parse error, untimed), op(parsed, task, s) -> false =
// the operation failed }. s = { a, b, keep, last }: get (found, raw length), tree (leaves, leaf length), render (-, length).
//  - hl7: tree = the parseString result itself (tree/4: parse + visit timed, see operations()), MSH entries 1/2 are the separators; render = serializeJSON.
//    No get (no accessor API), no validation.
//  - hl7-parser: tree = parse().raw (segments grouped by name; each [field][repeat][component][subcomponent] strings). No get (`get` is an empty
//    stub), no validation, no message serializer (collapse() joins one segment or field, and the grouping loses the segment order).
//  - health-level-seven-parser: tree = the getHl7Model element tree (CR -> LF before the parse, timed with it: the library splits on \n);
//    it stops at components (SubField children), so the visit splits a leaf on '&' (tree_component_leaves). No get (getElementByName returns
//    the first element of a name in the whole message: no occurrence for the last OBX, no component of a field without '^'), no validation,
//    no render (getRawHl7Message is a TODO stub).
function subLeaves(v, s) { for (const x of v.split('&')) if (x.length) { s.a++; s.b += L(x); } }
// tree/4 (frugal: ISS-437, owner 2026-11-21): the tree task times the library's parse + visit in one call (each library's tree is its parse result):
// prepFor('tree') hands the raw record to the timed op, which parses it (prep) and visits; other tasks parse untimed (prep).
function operations(name) {
  const o = libOperations(name), { prep, op } = o;
  return {
    ops: o.ops,
    prepFor: (t) => (t === 'tree' ? (r) => r : prep),
    op: (x, t, s) => {
      if (t !== 'tree') return op(x, t, s);
      const p = prep(x);
      return p !== null && op(p, t, s);
    },
  };
}
function libOperations(name) {
  const req = createRequire(TP);
  if (name === 'node-hl7') {
    const { parseString, serializeJSON } = req('hl7');
    return {
      ops: new Set(['tree', 'render']),
      prep: (rec) => { try { return parseString(rec) || null; } catch (e) { return null; } },
      op: (segs, task, s) => {
        try {
          if (task === 'render') { const out = serializeJSON(segs); s.b += L(out); if (s.keep) s.last = out; return true; }
          for (const sg of segs) {
            for (let k = sg[0] === 'MSH' ? 3 : 1; k < sg.length; k++) {
              for (const rep of sg[k]) for (const c of rep) {
                if (typeof c === 'string') { if (c.length) { s.a++; s.b += L(c); } } else for (const x of c) if (x.length) { s.a++; s.b += L(x); }
              }
            }
          }
          return true;
        } catch (e) { return false; }
      },
    };
  }
  if (name === 'node-hl7-parser') {
    const parse = req('hl7-parser').parse;
    return {
      ops: new Set(['tree']),
      prep: (rec) => { try { const m = parse(rec); return (m && m.raw) || null; } catch (e) { return null; } },
      op: (r, task, s) => {
        try {
          for (const nm in r) {
            for (const e of r[nm]) {
              const sg = e.segment;
              for (let k = nm === 'MSH' ? 2 : 1; k < sg.length; k++) {
                for (const rep of sg[k]) for (const c of rep) for (const x of c) if (x.length) { s.a++; s.b += L(x); }
              }
            }
          }
          return true;
        } catch (e) { return false; }
      },
    };
  }
  const M = req('health-level-seven-parser'); // loaded (and its file-name bug worked around) by adapters()
  const parser = new M.Hl7Parser();
  const visit = (el, s) => { if (el.children) for (const c of el.children) visit(c, s); else subLeaves(el.value, s); };
  return {
    ops: new Set(['tree']),
    prep: (rec) => { try { const m = parser.getHl7Model(rec.replace(/\r/g, '\n')); return m && m.children ? m : null; } catch (e) { return null; } },
    op: (m, task, s) => {
      try {
        for (const sg of m.children) {
          if (!sg) continue;
          for (let k = sg.name === 'MSH' ? 2 : 1; k < sg.children.length; k++) visit(sg.children[k], s);
        }
        return true;
      } catch (e) { return false; }
    },
  };
}
const OPS = ['get', 'tree', 'validate', 'render'];
const lexCounts = (rec, c) => { for (const x of rec.split(/[\r\n]/)) if (x.length) { c.seg++; if (x.startsWith('OBX|')) c.obx++; } };

function versionOf(name) {
  const pkg = LIBS[name][0];
  const v = JSON.parse(fs.readFileSync(path.join(path.dirname(TP), 'node_modules', pkg, 'package.json'), 'utf8')).version;
  return `${pkg} ${v}${LIBS[name][1]}, node ${process.version}`;
}
function readFile(f, msg) { try { return fs.readFileSync(f); } catch (e) { throw new Error(msg || 'cannot read corpus file'); } }
const rec = (buf, ascii, text, o, l) => (ascii ? text.slice(o, o + l) : buf.toString('utf8', o, o + l));

// ---- worker ---------------------------------------------------------------------------------------------------------------------------
if (!isMainThread) {
  const { lib, files, extract, grp, ctlSab, dlSab, task, reuse } = workerData;
  const keptFiles = new Map(); // frugal: ISS-372  --reuse-parsed: this worker's files (buffer, records, parse results; null = rejected), kept until the row ends
  const process_ = adapters(lib);
  const opr = OPS.includes(task) ? operations(lib) : null; // frugal: ISS-332
  const oprep = opr ? opr.prepFor(task) : null;
  const so = { a: 0, b: 0, keep: false, last: '' };
  const ctl = new Int32Array(ctlSab), dl = new Float64Array(dlSab); // ctl: [0] next file, [1] cut, [2] any call done
  const expired = () => Atomics.load(ctl, 2) === 1 && Date.now() > dl[0];
  parentPort.on('message', (m) => {
    if (m.cmd === 'stop') { parentPort.close(); return; }
    const kp = m.keep;
    const w = { secs: 0, lat: [], c: { seg: 0, obx: 0, val: 0 }, errs: 0, msgs: 0, bytes: 0, ep: [] };
    const ex = { numeric: 0, touched: 0, sum: 0 };
    for (;;) {
      if (Atomics.load(ctl, 1)) break;
      if (expired()) { Atomics.store(ctl, 1, 1); break; }
      const fi = Atomics.add(ctl, 0, 1);
      if (fi >= files.length) break;
      let buf, recs, ascii, text, keptParsed = null;
      const fc = reuse ? keptFiles.get(fi) : undefined;
      if (fc) ({ buf, recs, ascii, text, keptParsed } = fc);
      else {
        buf = readFile(files[fi]);
        recs = splitRecords(buf);
        ascii = isAscii(buf); text = ascii ? buf.latin1Slice() : null;
        asc = ascii;
        if (reuse) { // untimed: the library parses the whole file once; later passes reuse the results
          keptParsed = recs.map(([o, l]) => oprep(rec(buf, ascii, text, o, l)));
          keptFiles.set(fi, { buf, recs, ascii, text, keptParsed });
        }
      }
      asc = ascii;
      let dur = 0;
      for (let g0 = 0; g0 < recs.length;) {
        if (Atomics.load(ctl, 1) || expired()) { Atomics.store(ctl, 1, 1); break; }
        const g1 = Math.min(g0 + grp, recs.length); // one clock pair per call of `grp` records; the file's last call takes the remainder
        const gr = [], oks = [];
        for (let k = g0; k < g1; k++) gr.push(rec(buf, ascii, text, recs[k][0], recs[k][1]));
        const parsed = opr ? (keptParsed ? keptParsed.slice(g0, g1) : gr.map(oprep)) : null; // frugal: ISS-332  the library parses the call's records before the clock starts
        const t0 = performance.now();
        if (opr) for (let k = 0; k < gr.length; k++) oks.push(parsed[k] !== null && opr.op(parsed[k], task, so));
        else for (let k = 0; k < gr.length; k++) oks.push(process_(gr[k], extract, w.c, ex));
        const d = (performance.now() - t0) / 1e3; // the timer stops before the untimed lexical value counts
        for (let k = 0; k < gr.length; k++) {
          const [o, l] = recs[g0 + k];
          w.bytes += l; w.msgs++;
          if (oks[k]) { if (opr) lexCounts(gr[k], w.c); if (!extract) rawValues(gr[k], w.c); } else {
            w.errs++;
            if (kp && w.ep.length < 20) w.ep.push([fi, g0 + k, l, segCount(buf, o, l)]);
          }
        }
        g0 = g1;
        dur += d;
        if (kp) w.lat.push(d * 1e6);
        if (!Atomics.load(ctl, 2)) Atomics.store(ctl, 2, 1);
      }
      w.secs += dur;
    }
    sink = ex.sum + so.a + so.b;
    w.lat = Float64Array.from(w.lat);
    parentPort.postMessage(w);
  });
  return;
}

// ---- main -----------------------------------------------------------------------------------------------------------------------------
const peakRss = () => { try { const m = /^VmHWM:\s+(\d+)/m.exec(fs.readFileSync('/proc/self/status', 'utf8')); return m ? Number(m[1]) : 0; } catch (e) { return 0; } };
const cpuModel = () => { try { const m = /^model name\s*:\s*(.*)$/m.exec(fs.readFileSync('/proc/cpuinfo', 'utf8')); return m ? m[1].trim() : 'unknown'; } catch (e) { return 'unknown'; } };
const jesc = (s) => s.replace(/[\x00-\x1f\x7f-\x9f]/g, '').replace(/["\\]/g, '\\$&');
const base = (f) => path.basename(f);
const die = (m, code) => { console.error(m); process.exit(code || 1); };

async function main() {
  let args = process.argv.slice(2);
  const li = args.indexOf('--lib');
  const lib = li >= 0 ? args[li + 1] : undefined;
  if (li >= 0) args = args.slice(0, li).concat(args.slice(li + 2));
  if (!lib || !LIBS[lib]) die(`usage: --lib ${Object.keys(LIBS).join('|')} ...`, 2);
  const process_ = adapters(lib);
  const ec = args.indexOf('--extract-checksum');
  if (ec >= 0) { // [--limit N] FILE...: per file `NAME BASENAME numeric:touched:sum_bits errors`
    let limit = Infinity; const fl = [];
    for (let i = ec + 1; i < args.length; i++) {
      if (args[i] === '--limit' && i + 1 < args.length) { i++; limit = Number(args[i]); if (!(limit >= 0)) limit = Infinity; } else if (!args[i].startsWith('-')) fl.push(args[i]);
    }
    const dv = new DataView(new ArrayBuffer(8));
    for (const f of fl) {
      let buf; try { buf = fs.readFileSync(f); } catch (e) { die('cannot read file'); }
      const ascii = isAscii(buf), text = ascii ? buf.latin1Slice() : null;
      asc = ascii;
      const ex = { numeric: 0, touched: 0, sum: 0 }, c = { seg: 0, obx: 0, val: 0 };
      let errs = 0;
      for (const [o, l] of splitRecords(buf).slice(0, limit)) if (!process_(rec(buf, ascii, text, o, l), true, c, ex)) errs++;
      dv.setFloat64(0, ex.sum);
      console.log(`${lib} ${base(f)} ${ex.numeric}:${ex.touched}:${dv.getBigUint64(0).toString(16).padStart(16, '0')} ${errs}`);
    }
    return;
  }
  const oc = args.indexOf('--op-checksum');
  if (oc >= 0) { // frugal: ISS-332  TASK [--limit N] FILE...: per file `NAME BASENAME CHECKSUM ERRORS`
    const t = args[oc + 1] === 'tokenize' ? 'parse' : args[oc + 1];
    const opr = operations(lib);
    if (t !== 'parse' && !opr.ops.has(t)) die('--op-checksum: task not run by this library', 2);
    let limit = Infinity, reuseCk = false; const fl = []; // frugal: ISS-372  --reuse: the operation runs twice on the parsed message, the second run is the checksum
    for (let i = oc + 2; i < args.length; i++) {
      if (args[i] === '--limit' && i + 1 < args.length) { i++; limit = Number(args[i]); if (!(limit >= 0)) limit = Infinity; } else if (args[i] === '--reuse') reuseCk = true; else if (!args[i].startsWith('-')) fl.push(args[i]);
    }
    for (const f of fl) {
      let buf; try { buf = fs.readFileSync(f); } catch (e) { die('cannot read file'); }
      const ascii = isAscii(buf), text = ascii ? buf.latin1Slice() : null;
      asc = ascii;
      const c = { seg: 0, obx: 0, val: 0 }, ex = { numeric: 0, touched: 0, sum: 0 }, s = { a: 0, b: 0, keep: true, last: '' };
      let errs = 0, exact = 0;
      for (const [o, l] of splitRecords(buf).slice(0, limit)) {
        const r = rec(buf, ascii, text, o, l);
        let ok;
        if (t === 'parse') { ok = process_(r, false, c, ex); if (ok) rawValues(r, c); } else {
          const p = opr.prepFor(t)(r), b0 = s.b;
          ok = p !== null && (!reuseCk || opr.op(p, t, { a: 0, b: 0, keep: true, last: '' })) && opr.op(p, t, s);
          if (ok && t === 'render') {
            const outr = s.last.replace(/[\r\n]+$/, '');
            if (outr === r.replace(/\r\n|\n/g, '\r')) exact++;
            s.b = b0 + L(outr);
          }
        }
        if (!ok) errs++;
      }
      const ck = t === 'parse' ? `${c.seg}:${c.obx}:${c.val}` : t === 'render' ? `${exact}:${s.b}` : `${s.a}:${s.b}`;
      console.log(`${lib} ${base(f)} ${ck} ${errs}`);
    }
    return;
  }
  let minPasses = 3, zeroPasses = 1; // --min-passes N sets both; at --budget 0 exactly zeroPasses passes (ISS-187)
  let task = '', out = '', listPath = '', budget = Infinity, grp = 1, reuseParsed = false; // frugal: ISS-372
  const files = [];
  const cores = os.availableParallelism();
  let threads = cores;
  for (let i = 0; i < args.length; i++) {
    switch (args[i]) {
      case '--task': task = args[++i] || ''; break;
      case '--out': out = args[++i] || ''; break;
      case '--threads': threads = Math.max(1, parseInt(args[++i], 10) || 1); break;
      case '--reuse-parsed': reuseParsed = true; break;
      case '--group': grp = Math.max(1, parseInt(args[++i], 10) || 1); break;
      case '--min-passes': { const n = parseInt(args[++i], 10); if (n >= 1) { minPasses = n; zeroPasses = n; } break; }
      case '--budget': { const b = parseFloat(args[++i]); budget = Number.isNaN(b) ? Infinity : b; break; }
      case '--corpus-list': listPath = args[++i] || ''; break;
      case '--corpus': while (i + 1 < args.length && !args[i + 1].startsWith('-')) files.push(args[++i]); break;
      default:
    }
  }
  if (listPath) {
    let b; try { b = fs.readFileSync(listPath, 'latin1'); } catch (e) { die('cannot read corpus list'); }
    files.push(...b.split('\n').map((l) => l.replace(/\r$/, '')).filter((l) => l));
  }
  const opr = OPS.includes(task) ? operations(lib) : null; // frugal: ISS-332
  if ((task !== 'tokenize' && task !== 'parse' && task !== 'extract' && !(opr && opr.ops.has(task))) || !out || !files.length) die('usage: --lib NAME --task parse|tokenize|extract|get|tree|validate|render --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N] [--group G] [--budget SECS]', 2);
  const extract = task === 'extract';
  // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
  const pre = { seg: 0, obx: 0, val: 0 }, pex = { numeric: 0, touched: 0, sum: 0 };
  let left = 100, pbytes = 0;
  for (const f of files) {
    if (left === 0) break;
    let buf; try { buf = fs.readFileSync(f); } catch (e) { die('cannot read corpus file'); }
    const ascii = isAscii(buf), text = ascii ? buf.latin1Slice() : null;
    asc = ascii;
    for (const [o, l] of splitRecords(buf)) {
      if (left === 0) break;
      const r = rec(buf, ascii, text, o, l);
      if (opr) { const p = opr.prepFor(task)(r); if (p !== null && opr.op(p, task, { a: 0, b: 0, keep: false, last: '' })) { lexCounts(r, pre); rawValues(r, pre); } } // ISS-332
      else if (process_(r, extract, pre, pex) && !extract) rawValues(r, pre);
      left--; pbytes += l;
      if (pbytes >= 1048576) left = 0;
    }
  }
  sink = pex.sum;
  const nW = Math.max(1, Math.min(threads, files.length));
  const ctlSab = new SharedArrayBuffer(16), dlSab = new SharedArrayBuffer(8);
  const ctl = new Int32Array(ctlSab), dl = new Float64Array(dlSab);
  const workers = [];
  for (let i = 0; i < nW; i++) {
    const w = new Worker(__filename, { workerData: { lib, files, extract, grp, ctlSab, dlSab, task, reuse: reuseParsed && opr !== null && task !== 'tree' } });
    w.on('error', (e) => die(`worker failed: ${e && e.message}`));
    workers.push(w);
  }
  const runPass = async (kp) => {
    ctl[0] = 0; ctl[1] = 0; ctl[2] = 0;
    dl[0] = budget > 0 && budget < 1e9 ? Date.now() + budget * 1e3 : Infinity;
    const waits = workers.map((w) => new Promise((res) => w.once('message', res)));
    for (const w of workers) w.postMessage({ cmd: 'pass', keep: kp });
    const rs = await Promise.all(waits);
    const t = { secs: 0, lat: [], c: { seg: 0, obx: 0, val: 0 }, errs: 0, msgs: 0, bytes: 0, cut: false, ep: [] };
    for (const w of rs) {
      t.secs = Math.max(t.secs, w.secs); t.lat.push(...Array.from(w.lat));
      t.c.seg += w.c.seg; t.c.obx += w.c.obx; t.c.val += w.c.val;
      t.errs += w.errs; t.ep.push(...w.ep); t.msgs += w.msgs; t.bytes += w.bytes;
    }
    t.cut = ctl[1] === 1;
    return t;
  };
  const passes = []; let subset = false, firstEp = [], total = 0, loopT0 = Date.now(); // wall cap (SPEC.md Operation tasks)
  await runPass(false); // warm-up
  for (;;) {
    const p = await runPass(true);
    total += p.secs;
    if (!passes.length) firstEp = p.ep.slice();
    passes.push(p);
    if (p.cut) { subset = true; break; }
    if (budget <= 0 ? passes.length >= zeroPasses : (total >= budget || (passes.length >= minPasses && (total >= 2.0 || (Date.now() - loopT0) / 1e3 >= Math.max(budget, 2.0) * 3)))) break; // frugal: ISS-373
  }
  for (const w of workers) w.postMessage({ cmd: 'stop' });
  await Promise.all(workers.map((w) => w.terminate()));
  const idx = passes.map((_, i) => i).sort((a, b) => passes[a].secs - passes[b].secs);
  const m = passes[idx[Math.floor(idx.length / 2)]];
  const ep = firstEp.sort((a, b) => a[0] - b[0] || a[1] - b[1] || a[2] - b[2] || a[3] - b[3]).slice(0, 20);
  const eps = m.errs > 0 && ep.length ? `,"error_positions":[${ep.map((e) => `[${e.join(',')}]`).join(',')}]` : '';
  m.lat.sort((a, b) => a - b);
  const pct = (q) => (m.lat.length ? m.lat[Math.min(Math.floor(q * m.lat.length), m.lat.length - 1)] : 0);
  const cls = path.parse(listPath || files[0]).name;
  const osn = `Linux ${(() => { try { return fs.readFileSync('/proc/sys/kernel/osrelease', 'utf8').trim(); } catch (e) { return ''; } })()}`;
  const row = `{"schema":"hl7bench/1","contestant":"${lib}","version":"${jesc(versionOf(lib))}","task":"${task}","class":"${jesc(cls)}","messages":${m.msgs},"bytes":${m.bytes},"passes":${passes.length},"seconds":${m.secs.toFixed(6)},"msgs_per_s":${(m.msgs / m.secs).toFixed(2)},"mb_per_s":${(m.bytes / 1e6 / m.secs).toFixed(2)},"p50_us":${pct(0.5).toFixed(3)},"p99_us":${pct(0.99).toFixed(3)},"peak_rss_kb":${peakRss()},"threads":${nW},"errors":${m.errs},"checks":{"segments":${m.c.seg},"obx":${m.c.obx},"values":${m.c.val}},"prefix_checks":{"segments":${pre.seg},"obx":${pre.obx},"values":${pre.val}},"machine":{"cpu_model":"${jesc(cpuModel())}","cores":${cores},"os":"${jesc(osn)}"}${eps}${subset ? ',"msgs_subset":true' : ''},"group":${grp}}`;
  try { fs.writeFileSync(out, `[\n${row}\n]\n`); } catch (e) { process.exit(1); }
}
main().catch((e) => die(e && e.message));
