// hl7bench/1 runner for HAPI HL7v2 (generic parser, validation off). Streams files one at a time.
import ca.uhn.hl7v2.DefaultHapiContext;
import ca.uhn.hl7v2.HapiContext;
import ca.uhn.hl7v2.model.*;
import ca.uhn.hl7v2.model.GenericMessage;
import ca.uhn.hl7v2.parser.EncodingCharacters;
import ca.uhn.hl7v2.parser.GenericModelClassFactory;
import ca.uhn.hl7v2.parser.PipeParser;
import ca.uhn.hl7v2.util.Terser;
import ca.uhn.hl7v2.validation.impl.ValidationContextFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class Runner {
    static final String CONTESTANT = "java-hapi-hl7v2";
    static final EncodingCharacters ENC = new EncodingCharacters('|', '^', '~', '\\', '&');

    static final class Checks { long seg, obx, val; }

    /** frugal: ISS-169  extract/3 accumulators of one worker (eval/benches/SPEC.md "extract"): numeric OBX-5 tokens, characters of every
     *  PID/PV1/OBR field read, and the running double sum of the numeric tokens (message order, token order). */
    static final class Ex { long numeric, touched; double sum; boolean wave; }

    /** frugal: ISS-169  extract (extract = true) of one parsed message: every field of every PID, PV1 and OBR segment read (raw text length: the encoded
     *  repetitions plus their `~`), every `^`-separated token of every OBX-5 repetition tested with the shared number rule (isNumber, no
     *  OBX-2 gate) and summed. The lexical `values` count of an extract record is taken by the caller after the timer (rawValues).
     *  Nothing is added to `w` when the walk throws. */
    static void walkMsg(Structure s, boolean extract, Checks c, Ex w) throws Exception {
        final long n0 = w.numeric, t0 = w.touched;
        final double s0 = w.sum;
        if (extract) {  // extract/5 class test: first MSH-9 is ORU^R01 and first OBR-4 starts with 69121^MDC_OBS_WAVE_ (literal `^`)
            String[] f = new String[2];
            firstFields(s, f);
            w.wave = f[0] != null && (f[0].equals("ORU^R01") || f[0].startsWith("ORU^R01^")) && f[1] != null && f[1].startsWith("69121^MDC_OBS_WAVE_");
        }
        try { walk(s, extract, c, w); } catch (Exception e) { w.numeric = n0; w.touched = t0; w.sum = s0; throw e; }
    }

    /** Raw text of field i of a segment ("" when absent): the encoded repetitions joined by `~`. */
    static String rawField(Segment seg, int i) throws Exception {
        if (i > seg.numFields()) return "";
        Type[] reps = seg.getField(i);
        StringBuilder b = new StringBuilder();
        for (int k = 0; k < reps.length; k++) { if (k > 0) b.append('~'); b.append(PipeParser.encode(reps[k], ENC)); }
        return b.toString();
    }

    /** f[0] = MSH-9 of the first MSH, f[1] = OBR-4 of the first OBR (document order); null when absent. */
    static void firstFields(Structure s, String[] f) throws Exception {
        if (s instanceof Segment) {
            Segment seg = (Segment) s;
            String name = seg.getName();
            if (name.equals("MSH") && f[0] == null) f[0] = rawField(seg, 9);
            else if (name.equals("OBR") && f[1] == null) f[1] = rawField(seg, 4);
        } else if (s instanceof Group) {
            Group g = (Group) s;
            for (String n : g.getNames()) for (Structure x : g.getAll(n)) firstFields(x, f);
        }
    }

    static void walk(Structure s, boolean extract, Checks c, Ex w) throws Exception {
        if (s instanceof Segment) {
            Segment seg = (Segment) s;
            c.seg++;
            String name = seg.getName();
            boolean isx = extract && (name.equals("PID") || name.equals("PV1") || name.equals("OBR"));
            if (isx) {
                for (int i = 1; i <= seg.numFields(); i++) {
                    Type[] reps = seg.getField(i);
                    for (Type t : reps) w.touched += PipeParser.encode(t, ENC).length();
                    if (reps.length > 1) w.touched += reps.length - 1;
                }
            }
            if (name.equals("OBX")) {
                c.obx++;
                // extract/5: OBX-2 NM -> double, NA -> float32 in the waveform class (double otherwise), any other OBX-2 adds nothing
                String t2 = extract && seg.numFields() >= 5 ? rawField(seg, 2) : "";
                final boolean f32 = t2.equals("NA") && w.wave;
                if (extract && seg.numFields() >= 5 && (t2.equals("NM") || t2.equals("NA"))) {
                    for (Type t : seg.getField(5)) {
                        String v = PipeParser.encode(t, ENC);
                        final int n = v.length();
                        for (int a = 0, k = 0; k <= n; k++) {
                            if (k == n || v.charAt(k) == '^') {
                                if (k > a && isNumber(v, a, k)) {
                                    w.numeric++;
                                    String tok = v.substring(a, k);
                                    w.sum += f32 ? (double) Float.parseFloat(tok) : Double.parseDouble(tok);
                                }
                                a = k + 1;
                            }
                        }
                    }
                }
            }
        } else if (s instanceof Group) {
            Group g = (Group) s;
            for (String n : g.getNames()) for (Structure x : g.getAll(n)) walk(x, extract, c, w);
        }
    }

    // Lexical OBX.5 value count from the raw record text (segments separated by \r): 0 if empty, else 1 + (#'~' + #'^').
    static void rawValues(String rec, Checks c) {
        int n = rec.length(), i = 0;
        while (i < n) {
            int j = rec.indexOf('\r', i);
            if (j < 0) j = n;
            if (j - i >= 4 && rec.startsWith("OBX|", i)) {
                int p = i;
                for (int k = 0; k < 5 && p < j; k++) { p = rec.indexOf('|', p); if (p < 0 || p >= j) { p = -1; break; } p++; }
                if (p >= 0) {
                    int e = rec.indexOf('|', p);
                    if (e < 0 || e > j) e = j;
                    if (e > p) {
                        long cnt = 1;
                        for (int q = p; q < e; q++) { char ch = rec.charAt(q); if (ch == '~' || ch == '^') cnt++; }
                        c.val += cnt;
                    }
                }
            }
            i = j + 1;
        }
    }

    // ---------------------------------------------------------------- equal-work `records` task (frugal: ISS-168)
    // Definition: eval/benches/records.py docstring and eval/benches/SPEC.md. The timestamp is read with java.time (ISS-194); the number rule and
    // checksum are re-implementations of eval/benches/records.py.
    /** Checksum of the accepted messages (message order); the epoch sum wraps modulo 2^64 (long arithmetic). */
    // frugal: ISS-168
    static final class RecSum {
        long messages, rows, epoch, strLen; double num;
        String text() { return String.format(Locale.ROOT, "%d:%d:%016x:%s:%s", messages, rows, Double.doubleToRawLongBits(num), Long.toUnsignedString(epoch), Long.toUnsignedString(strLen)); }
    }

    /** A message the task rejects (no stack trace: rejection must not cost a trace). */
    static final class Reject extends Exception { Reject() { super("rejected", null, false, false); } }
    static final Reject REJECT = new Reject();

    /** frugal: ISS-194  Java's own java.time: an explicit-offset timestamp (yyyyMMddHHmmss[.F]+/-HHMM) -> o[0] = UTC epoch ns; false = null. */
    static final java.time.format.DateTimeFormatter TS = new java.time.format.DateTimeFormatterBuilder()
        .appendValue(java.time.temporal.ChronoField.YEAR, 4).appendValue(java.time.temporal.ChronoField.MONTH_OF_YEAR, 2)
        .appendValue(java.time.temporal.ChronoField.DAY_OF_MONTH, 2).appendValue(java.time.temporal.ChronoField.HOUR_OF_DAY, 2)
        .appendValue(java.time.temporal.ChronoField.MINUTE_OF_HOUR, 2).appendValue(java.time.temporal.ChronoField.SECOND_OF_MINUTE, 2)
        .optionalStart().appendFraction(java.time.temporal.ChronoField.NANO_OF_SECOND, 1, 9, true).optionalEnd()
        .appendOffset("+HHMM", "+0000").toFormatter().withResolverStyle(java.time.format.ResolverStyle.STRICT);
    static boolean epochNs(String t, long[] o) {
        try {
            final java.time.Instant i = java.time.OffsetDateTime.parse(t, TS).toInstant();
            o[0] = i.getEpochSecond() * 1000000000L + i.getNano();
            return true;
        } catch (java.time.DateTimeException e) {
            return false;
        }
    }

    /** The number rule: [+-]? (digits+ ("." digits*)? | "." digits+), ASCII digits, correctly rounded IEEE double; null = a string. */
    // frugal: ISS-168
    static boolean isNumber(String t) { return isNumber(t, 0, t.length()); }

    /** The same rule on t[from, to) (frugal: ISS-169, the OBX-5 tokens of extract). */
    static boolean isNumber(String t, int from, int n) {
        int i = from;
        if (i < n && (t.charAt(i) == '+' || t.charAt(i) == '-')) i++;
        int a = 0, b = 0;
        while (i < n && t.charAt(i) >= '0' && t.charAt(i) <= '9') { i++; a++; }
        if (i < n && t.charAt(i) == '.') {
            i++;
            while (i < n && t.charAt(i) >= '0' && t.charAt(i) <= '9') { i++; b++; }
            if (a == 0 && b == 0) return false;
        } else if (a == 0) return false;
        return i == n;
    }

    /** Raw text of field n of a segment through HAPI's accessors: the repetitions encoded (as the library gives them back) and joined with `~`; "" when absent. */
    // frugal: ISS-168
    static String fieldText(Segment seg, int n) throws Exception {
        if (n > seg.numFields()) return "";
        Type[] reps = seg.getField(n);
        if (reps.length == 0) return "";
        if (reps.length == 1) return PipeParser.encode(reps[0], ENC);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < reps.length; i++) { if (i > 0) sb.append('~'); sb.append(PipeParser.encode(reps[i], ENC)); }
        return sb.toString();
    }

    static final class RecFirst { String cid = "", ts7 = "", ver = "", bed = "", pid3 = ""; boolean msh, pv1, pid; long rows, n, e; double acc; }

    static void recSegment(Structure s, RecFirst f) throws Exception {
        if (s instanceof Segment) {
            final Segment seg = (Segment) s;
            final String name = seg.getName();
            switch (name) {
                case "OBX": {
                    f.rows++;
                    final String t3 = fieldText(seg, 3), t4 = fieldText(seg, 4), t5 = fieldText(seg, 5), t6 = fieldText(seg, 6), t11 = fieldText(seg, 11), t14 = fieldText(seg, 14);
                    f.n += t3.length() + t4.length() + t6.length() + t11.length();
                    if (isNumber(t5)) f.acc += Double.parseDouble(t5); else f.n += t5.length();
                    long[] o = new long[2];
                    if (epochNs(t14, o)) f.e += o[0];
                    break;
                }
                case "MSH":
                    if (!f.msh) { f.msh = true; f.cid = fieldText(seg, 10); f.ts7 = fieldText(seg, 7); f.ver = fieldText(seg, 12); }
                    break;
                case "PV1":
                    if (!f.pv1) { f.pv1 = true; f.bed = fieldText(seg, 3); }
                    break;
                case "PID":
                    if (!f.pid) {
                        f.pid = true;
                        if (3 <= seg.numFields()) {
                            Type[] reps = seg.getField(3);
                            if (reps.length > 0) { // first repetition, first component: the encoded repetition up to its first `^`
                                String r = PipeParser.encode(reps[0], ENC);
                                int k = r.indexOf('^');
                                f.pid3 = k < 0 ? r : r.substring(0, k);
                            }
                        }
                    }
                    break;
                default:
            }
        } else if (s instanceof Group) {
            final Group g = (Group) s;
            for (String n : g.getNames()) for (Structure x : g.getAll(n)) recSegment(x, f);
        }
    }

    /** One parsed message -> record -> cs. Throws REJECT for an empty MSH-10 or MSH-12 or an MSH-7 that is not a timestamp (adds nothing). */
    // frugal: ISS-168
    static void processRecords(Message m, RecSum cs) throws Exception {
        final RecFirst f = new RecFirst();
        f.acc = cs.num;
        recSegment(m, f);
        final long[] o = new long[2];
        if (!f.msh || f.cid.isEmpty() || f.ver.isEmpty() || !epochNs(f.ts7, o)) throw REJECT;
        cs.num = f.acc;
        cs.messages++;
        cs.rows += f.rows;
        cs.epoch += f.e + o[0];
        cs.strLen += f.n + f.cid.length() + f.bed.length() + f.pid3.length();
    }

    /** Lexical (segments, obx) of one normalised record (segments end with \r), accepted or not. */
    static void lexCounts(String rec, Checks c) {
        int n = rec.length(), i = 0;
        while (i < n) {
            int j = rec.indexOf('\r', i);
            if (j < 0) j = n;
            if (j > i) { c.seg++; if (rec.startsWith("OBX|", i)) c.obx++; }
            i = j + 1;
        }
    }

    // ---------------------------------------------------------------- operation tasks (frugal: ISS-332, eval/benches/SPEC.md "Operation tasks")
    static final int GET = 0, TREE = 1, VALIDATE = 2, RENDER = 3;
    static int opOf(String t) { switch (t) { case "get": return GET; case "tree": return TREE; case "validate": return VALIDATE; case "render": return RENDER; default: return -1; } }

    /** The timed operation's sink: get (found, raw length), tree (leaves, leaf length), validate (errors, warnings), render (-, length);
     *  `keep` (--op-checksum only, untimed) stores the render output in `last`, and get/tree then take the raw lengths with
     *  PipeParser.encode: the timed get/tree touch only HAPI's model (no encode in the timer, owner rule 2026-11-17). */
    static final class OpSum {
        long a, b; boolean keep; String last = "";
        void read(int len) { if (len > 0) { a++; b += len; } }
    }

    /** get: segment name, field, first component only (`.1`) or the whole field; the 6th read is OBX-5 of the last OBX. */
    static final String[] GET_S = {"MSH", "PID", "PID", "PV1", "OBR", "OBX"};
    static final int[] GET_F = {10, 3, 5, 3, 4, 5};
    static final boolean[] GET_C = {false, true, true, false, true, false};

    /** A message HAPI parsed (untimed) and the Terser paths of the get reads (null = segment absent). The generic model holds every
     *  segment at the root; a name repeated after another segment is renamed (OBX, OBX2), so the paths are taken from the root names. */
    static final class Prepared { Message m; Terser t; final String[] path = new String[6]; }

    static Prepared prep(PipeParser p, String rec) throws Exception {
        Prepared x = new Prepared();
        x.m = p.parse(rec);
        x.t = new Terser(x.m);
        for (String n : x.m.getNames()) {
            Structure[] all = x.m.getAll(n);
            if (all.length == 0) continue;
            String s = all[0].getName();
            for (int k = 0; k < 6; k++) if (s.equals(GET_S[k]) && (k == 5 || x.path[k] == null)) x.path[k] = k == 5 ? "/." + n + "(" + (all.length - 1) + ")" : "/." + n;
        }
        return x;
    }

    /** First repetition, first component (subcomponents included) of field n, encoded by HAPI; 0 when absent. */
    static int firstComponent(Segment g, int n) throws Exception {
        if (n > g.numFields()) return 0;
        Type[] reps = g.getField(n);
        if (reps.length == 0) return 0;
        Type t = reps[0] instanceof Varies ? ((Varies) reps[0]).getData() : reps[0];
        if (t instanceof Composite) t = ((Composite) t).getComponent(0);
        return PipeParser.encode(t, ENC).length();
    }

    /** get, timed: HAPI's field model only (field n's repetitions; `.1` reads also take the first repetition's first component); the
     *  sink holds the model's size. The text (PipeParser.encode) is the checksum's, after the clock (keep). */
    static void getModel(Segment g, int n, boolean comp, OpSum s) throws Exception {
        if (n > g.numFields()) return;
        Type[] reps = g.getField(n);
        if (reps.length == 0) return;
        if (!comp) { s.a += reps.length; return; }
        Type t = reps[0] instanceof Varies ? ((Varies) reps[0]).getData() : reps[0];
        if (t instanceof Composite) t = ((Composite) t).getComponent(0);
        s.a += t == null ? 0 : 1;
    }

    /** tree leaves: HAPI's model below a field repetition (Varies -> data, Composite -> components); a primitive is a leaf. Timed: its
     *  stored value's length; keep (untimed checksum): its length as encoded (re-escaped). */
    static void leaves(Type t, OpSum s) throws Exception {
        if (t instanceof Varies) t = ((Varies) t).getData();
        if (t instanceof Composite) { for (Type c : ((Composite) t).getComponents()) leaves(c, s); }
        else if (s.keep) s.read(PipeParser.encode(t, ENC).length());
        else if (t instanceof Primitive) { String v = ((Primitive) t).getValue(); s.read(v == null ? 0 : v.length()); }
        else s.read(1);
    }

    /** validate: HAPI's DefaultValidator reports each diagnostic to this handler; ERROR counts as an error, any other severity a warning. */
    static final class Diag implements ca.uhn.hl7v2.validation.ValidationExceptionHandler<Boolean> {
        long e, w;
        public void onExceptions(ca.uhn.hl7v2.validation.ValidationException... xs) { for (ca.uhn.hl7v2.validation.ValidationException x : xs) { if (x.getSeverity() == ca.uhn.hl7v2.Severity.ERROR) e++; else w++; } }
        public Boolean result() { return e == 0; }
        public void setValidationSubject(Object o) { }
        public boolean hasFailed() { return e > 0; }
    }

    static ca.uhn.hl7v2.validation.DefaultValidator<Boolean> newValidator() {
        return new ca.uhn.hl7v2.validation.DefaultValidator<>(ValidationContextFactory.defaultValidation());
    }

    /** The tree visit of a parsed message: every leaf below the fields (MSH-1, MSH-2: the separators). */
    static void visitTree(Message m, OpSum s) throws Exception {
        for (String n : m.getNames()) for (Structure st : m.getAll(n)) {
            Segment g = (Segment) st;
            for (int i = g.getName().equals("MSH") ? 3 : 1; i <= g.numFields(); i++) for (Type t : g.getField(i)) leaves(t, s);
        }
    }

    /** One timed operation on a prepared message; an exception is the record's error. */
    static void op(int op, Prepared x, PipeParser p, ca.uhn.hl7v2.validation.DefaultValidator<Boolean> v, OpSum s) throws Exception {
        switch (op) {
            case GET:
                for (int k = 0; k < 6; k++) {
                    if (x.path[k] == null) continue;
                    Segment g = x.t.getSegment(x.path[k]);
                    if (s.keep) s.read(GET_C[k] ? firstComponent(g, GET_F[k]) : rawField(g, GET_F[k]).length());
                    else getModel(g, GET_F[k], GET_C[k], s);
                }
                break;
            case TREE:
                visitTree(x.m, s);
                break;
            case VALIDATE: {
                Diag d = new Diag();
                v.validate(x.m, d);
                s.a += d.e; s.b += d.w;
                break;
            }
            default: {
                String o = p.encode(x.m);
                s.b += o.length();
                if (s.keep) s.last = o;
            }
        }
    }

    /** `--op-checksum TASK [--limit N] FILE...`: per file `java-hapi-hl7v2 BASENAME CHECKSUM errors`, parsing and operating untimed. */
    static int opChecksumMode(String[] a, int from) throws Exception {
        String task = from < a.length ? a[from] : "";
        if (task.equals("tokenize")) task = "parse";
        final int op = opOf(task);
        if (!task.equals("parse") && op < 0) { System.err.println("--op-checksum: task not run by this library"); return 2; }
        int limit = -1;
        boolean reuseCk = false;  // frugal: ISS-372  --reuse: the operation runs twice on the parsed message, the second run is the checksum
        List<String> fl = new ArrayList<>();
        for (int i = from + 1; i < a.length; i++) {
            if (a[i].equals("--limit") && i + 1 < a.length) limit = Integer.parseInt(a[++i]);
            else if (a[i].equals("--reuse")) reuseCk = true;
            else if (!a[i].startsWith("-")) fl.add(a[i]);
        }
        final PipeParser parser = newParser();
        final ca.uhn.hl7v2.validation.DefaultValidator<Boolean> v = newValidator();
        for (String fn : fl) {
            byte[] raw = Files.readAllBytes(Paths.get(fn));
            Checks c = new Checks();
            Ex w = new Ex();
            OpSum s = new OpSum();
            s.keep = true;
            long errs = 0, exact = 0, bytes = 0;
            int k = 0;
            for (int[] ix : splitRecords(raw)) {
                if (limit >= 0 && k++ >= limit) break;
                String r = normalise(raw, ix);
                try {
                    if (op < 0) { walkMsg(parser.parse(r), false, c, w); rawValues(r, c); continue; }
                    Prepared pp = prep(parser, r);
                    if (reuseCk) { OpSum s0 = new OpSum(); s0.keep = true; op(op, pp, parser, v, s0); }
                    op(op, pp, parser, v, s);
                    if (op == RENDER) {
                        String o = s.last;
                        int e = o.length();
                        while (e > 0 && (o.charAt(e - 1) == '\r' || o.charAt(e - 1) == '\n')) e--;
                        if (o.regionMatches(0, r, 0, e) && e == r.length()) exact++;
                        bytes += e;
                    }
                } catch (Exception e) { errs++; }
            }
            String ck = op < 0 ? c.seg + ":" + c.obx + ":" + c.val : op == RENDER ? exact + ":" + bytes : s.a + ":" + s.b;
            System.out.println(CONTESTANT + " " + Paths.get(fn).getFileName() + " " + ck + " " + errs);
        }
        return 0;
    }

    /** frugal: ISS-372  one file kept by --reuse-parsed: record offsets, normalised records and HAPI's parse results (null = rejected). */
    static final class FileCache { List<int[]> idx; String[] recs; Prepared[] parsed; }

    static FileCache buildCache(String path, PipeParser parser) {
        byte[] raw;
        try { raw = Files.readAllBytes(Paths.get(path)); } catch (IOException e) { System.err.println("cannot read corpus file"); System.exit(1); return null; }
        FileCache fc = new FileCache();
        fc.idx = splitRecords(raw);
        fc.recs = new String[fc.idx.size()];
        fc.parsed = new Prepared[fc.recs.length];
        for (int k = 0; k < fc.recs.length; k++) {
            fc.recs[k] = normalise(raw, fc.idx.get(k));
            try { fc.parsed[k] = prep(parser, fc.recs[k]); } catch (Exception e) { fc.parsed[k] = null; }
        }
        return fc;
    }

    static PipeParser newParser() {
        HapiContext ctx = new DefaultHapiContext();
        ctx.setValidationContext(ValidationContextFactory.noValidation());
        ctx.setModelClassFactory(new GenericModelClassFactory());
        return ctx.getPipeParser();
    }

    static String normalise(byte[] raw, int[] ix) {
        return new String(raw, ix[0], ix[1], StandardCharsets.ISO_8859_1).replace("\r\n", "\r").replace('\n', '\r');
    }

    /** frugal: ISS-169  `--extract-checksum [--limit N] FILE...`: per file `java BASENAME numeric:touched:sum_bits errors` of its first N records, run sequentially. */
    static int extractChecksumMode(String[] a, int from) throws Exception {
        int limit = -1;
        List<String> fl = new ArrayList<>();
        for (int i = from; i < a.length; i++) {
            if (a[i].equals("--limit") && i + 1 < a.length) limit = Integer.parseInt(a[++i]);
            else if (!a[i].startsWith("-")) fl.add(a[i]);
        }
        final PipeParser parser = newParser();
        for (String fn : fl) {
            byte[] raw = Files.readAllBytes(Paths.get(fn));
            Ex w = new Ex();
            Checks c = new Checks();
            int errs = 0, k = 0;
            for (int[] ix : splitRecords(raw)) {
                if (limit >= 0 && k++ >= limit) break;
                try { walkMsg(parser.parse(normalise(raw, ix)), true, c, w); } catch (Exception e) { errs++; }
            }
            System.out.println("java " + Paths.get(fn).getFileName() + " " + w.numeric + ":" + w.touched + ":" + String.format(Locale.ROOT, "%016x", Double.doubleToRawLongBits(w.sum)) + " " + errs);
        }
        return 0;
    }

    /** `--records-checksum [--limit N] FILE...`: per file `BASENAME checksum errors` of its first N records. */
    static int recordsChecksumMode(String[] a, int from) throws Exception {
        int limit = -1;
        List<String> fl = new ArrayList<>();
        for (int i = from; i < a.length; i++) {
            if (a[i].equals("--limit") && i + 1 < a.length) limit = Integer.parseInt(a[++i]);
            else if (!a[i].startsWith("-")) fl.add(a[i]);
        }
        final PipeParser parser = newParser();
        for (String fn : fl) {
            byte[] raw = Files.readAllBytes(Paths.get(fn));
            RecSum cs = new RecSum();
            int errs = 0, k = 0;
            for (int[] ix : splitRecords(raw)) {
                if (limit >= 0 && k++ >= limit) break;
                try { processRecords(parser.parse(normalise(raw, ix)), cs); } catch (Exception e) { errs++; }
            }
            System.out.println("java " + Paths.get(fn).getFileName() + " " + cs.text() + " " + errs);
        }
        return 0;
    }

    // Canonical split (eval/benches/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
    static List<int[]> splitRecords(byte[] d) {
        List<int[]> v = new ArrayList<>();
        int n = d.length, start = 0, i = 0;
        while (i < n) {
            if (d[i] == '\n' || (d[i] == '\r' && i + 1 < n && d[i + 1] == '\n')) {
                int j = i, cnt = 0;
                while (true) {
                    if (j < n && d[j] == '\n') j++;
                    else if (j + 1 < n && d[j] == '\r' && d[j + 1] == '\n') j += 2;
                    else break;
                    cnt++;
                }
                if (cnt >= 2) { emitRec(v, d, start, i); start = j; }
                i = j;
            } else i++;
        }
        emitRec(v, d, start, n);
        return v;
    }

    static void emitRec(List<int[]> v, byte[] d, int s, int e) {
        while (s < e && (d[s] == '\r' || d[s] == '\n')) s++;
        while (e > s && (d[e - 1] == '\r' || d[e - 1] == '\n')) e--;
        if (e > s) v.add(new int[]{s, e - s});
    }

    static long peakRss() {
        try { for (String l : Files.readAllLines(Paths.get("/proc/self/status"))) if (l.startsWith("VmHWM:")) return Long.parseLong(l.substring(6).trim().split("\\s+")[0]); } catch (Exception e) {}
        return 0;
    }

    static String cpuModel() {
        try { for (String l : Files.readAllLines(Paths.get("/proc/cpuinfo"))) if (l.startsWith("model name")) return l.substring(l.indexOf(':') + 1).trim(); } catch (Exception e) {}
        return "unknown";
    }

    static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "\\\"").replaceAll("[\\p{Cntrl}]", ""); }

    static final class Pass { double secs; double[] lat; Checks c = new Checks(); long errs, bytes; int msgs, T = 1; boolean cut; List<int[]> ep = new ArrayList<>(); }

    static int segCount(String r) {
        int n = 0, i = 0, L = r.length();
        while (i < L) {
            while (i < L && (r.charAt(i) == '\r' || r.charAt(i) == '\n')) i++;
            if (i < L) { n++; while (i < L && r.charAt(i) != '\r' && r.charAt(i) != '\n') i++; }
        }
        return n;
    }

    public static void main(String[] a) throws Exception {
        String task = "", out = "";
        List<String> files = new ArrayList<>();
        String listPath = "";
        double budget = Double.POSITIVE_INFINITY; // optional --budget SECS: stop after a pass once timed total >= budget
        int minPasses = 3; // optional --min-passes N: the early-stop rule is passes >= N and timed total >= 2.0 s
        int cores = Runtime.getRuntime().availableProcessors(), threads = cores;
        int grp = 1;
        boolean reuseParsed = false;  // frugal: ISS-372  --reuse-parsed: parse once per row, every pass runs the operation on the kept parsed messages
        for (int i = 0; i < a.length; i++) {
            switch (a[i]) {
                case "--records-checksum": System.exit(recordsChecksumMode(a, i + 1)); break;  // frugal: ISS-168
                case "--extract-checksum": System.exit(extractChecksumMode(a, i + 1)); break;  // frugal: ISS-169
                case "--op-checksum": System.exit(opChecksumMode(a, i + 1)); break;  // frugal: ISS-332
                case "--task": task = a[++i]; break;
                case "--out": out = a[++i]; break;
                case "--threads": threads = Math.max(1, Integer.parseInt(a[++i])); break;
                case "--group": grp = Math.max(1, Integer.parseInt(a[++i])); break;  // frugal: ISS-189
                case "--reuse-parsed": reuseParsed = true; break;
                case "--budget": budget = Double.parseDouble(a[++i]); break;
                case "--min-passes": minPasses = Math.max(1, Integer.parseInt(a[++i])); break;
                case "--corpus-list": listPath = a[++i]; break;
                case "--corpus": while (i + 1 < a.length && !a[i + 1].startsWith("-")) files.add(a[++i]); break;
                default:
            }
        }
        if (!listPath.isEmpty()) {
            for (String l : Files.readAllLines(Paths.get(listPath), StandardCharsets.UTF_8)) {
                while (l.endsWith("\r")) l = l.substring(0, l.length() - 1);
                if (!l.isEmpty()) files.add(l);
            }
        }
        final int op = opOf(task);  // frugal: ISS-332  get|tree|validate|render; parse = tokenize
        if ((!task.equals("tokenize") && !task.equals("parse") && !task.equals("extract") && !task.equals("records") && op < 0) || out.isEmpty() || files.isEmpty()) {
            System.err.println("usage: --task parse|tokenize|extract|records|get|tree|validate|render --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]");
            System.exit(2);
        }
        final int G = grp;
        final boolean extract = task.equals("extract");
        final boolean records = task.equals("records");  // frugal: ISS-168
        String os = "Linux " + new String(Files.readAllBytes(Paths.get("/proc/sys/kernel/osrelease"))).trim();
        String version = "hapi-base (generic parser, validation off) java " + System.getProperty("java.version");
        StringBuilder rows = new StringBuilder();
        String base = Paths.get(listPath.isEmpty() ? files.get(0) : listPath).getFileName().toString();
        if (base.contains(".")) base = base.substring(0, base.lastIndexOf('.'));
        final int Tmax = Math.min(threads, files.size());
        ExecutorService ex = Executors.newFixedThreadPool(Tmax); // created once, reused by every pass
        final PipeParser[] parsers = new PipeParser[Tmax];
        final List<ca.uhn.hl7v2.validation.DefaultValidator<Boolean>> validators = new ArrayList<>();
        for (int t = 0; t < Tmax; t++) {
            parsers[t] = newParser();
            validators.add(newValidator());
        }
        // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
        final Checks pre = new Checks();
        final RecSum preRec = new RecSum();  // frugal: ISS-168
        {
            int left = 100;
            long pbytes = 0;
            Ex pex = new Ex();
            for (int fi = 0; fi < files.size() && left > 0; fi++) {
                byte[] raw = Files.readAllBytes(Paths.get(files.get(fi)));
                for (int[] ix : splitRecords(raw)) {
                    if (left == 0) break;
                    String r = new String(raw, ix[0], ix[1], StandardCharsets.ISO_8859_1).replace("\r\n", "\r").replace('\n', '\r');
                    if (records) {
                        try { processRecords(parsers[0].parse(r), preRec); lexCounts(r, pre); } catch (Exception e) { }  // counts: accepted records only (as the passes)
                    } else if (op >= 0) {  // frugal: ISS-332  untimed parse + operation; lexical counts of an accepted record
                        try { op(op, prep(parsers[0], r), parsers[0], validators.get(0), new OpSum()); lexCounts(r, pre); rawValues(r, pre); } catch (Exception e) { }
                    } else {
                        try { walkMsg(parsers[0].parse(r), extract, pre, pex); rawValues(r, pre); } catch (Exception e) { }
                    }
                    left--;
                    pbytes += ix[1];
                    if (pbytes >= 1048576L) left = 0;
                }
            }
        }
        final List<String> fl = files;
        // Per-pass wall deadline (pass start + budget); unlimited when no/huge budget. Always process >= 1 record.
        final long[] dl = new long[1];
        final boolean[] limited = new boolean[1];
        final java.util.concurrent.atomic.AtomicBoolean cutFlag = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicBoolean anyDone = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.function.BooleanSupplier expired = () -> limited[0] && anyDone.get() && System.nanoTime() - dl[0] > 0;
        final double budgetF = budget;
        final boolean reuse = reuseParsed && op >= 0 && op != TREE;  // frugal: ISS-437  tree/4: nothing is parsed outside the tree timer
        final FileCache[] fcs = new FileCache[fl.size()];
        final Object[] fcLock = new Object[fl.size()];
        for (int k = 0; k < fcLock.length; k++) fcLock[k] = new Object();
        java.util.function.Function<Boolean, Pass> runPass = (keep) -> {
            final java.util.concurrent.atomic.AtomicInteger next = new java.util.concurrent.atomic.AtomicInteger();
            cutFlag.set(false); anyDone.set(false);
            limited[0] = !Double.isInfinite(budgetF) && budgetF < 1e9 && budgetF > 0;
            dl[0] = System.nanoTime() + (limited[0] ? (long) (budgetF * 1e9) : 0L);
            final Pass[] res = new Pass[Tmax];
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < Tmax; w++) {
                final int ww = w;
                fs.add(ex.submit(() -> {
                    Pass p = new Pass();
                    double[] lat = new double[keep ? 1024 : 0];
                    int nl = 0;
                    final Ex wex = new Ex();
                    final RecSum rs = new RecSum();
                    final OpSum osum = new OpSum();
                    final Prepared[] prepd = new Prepared[op >= 0 ? G : 0];
                    long dur = 0;
                    for (int fi; !cutFlag.get() && (fi = next.getAndIncrement()) < fl.size(); ) {
                        if (expired.getAsBoolean()) { cutFlag.set(true); break; }
                        final List<int[]> idx;
                        final String[] recs;
                        final Prepared[] kept;  // frugal: ISS-372  reuse: the file's parse results from the first pass that needed it (untimed)
                        if (reuse) {
                            FileCache fc;
                            synchronized (fcLock[fi]) { if (fcs[fi] == null) fcs[fi] = buildCache(fl.get(fi), parsers[ww]); fc = fcs[fi]; }
                            idx = fc.idx; recs = fc.recs; kept = fc.parsed;
                        } else {
                        byte[] raw;
                        try { raw = Files.readAllBytes(Paths.get(fl.get(fi))); } catch (IOException e) { System.err.println("cannot read corpus file"); System.exit(1); return; }
                        idx = splitRecords(raw);
                        kept = null;
                        // HAPI requires \r segment separators: normalise \r\n and \n to \r per file (outside timing).
                        recs = new String[idx.size()];
                        for (int k = 0; k < recs.length; k++) {
                            String r = new String(raw, idx.get(k)[0], idx.get(k)[1], StandardCharsets.ISO_8859_1);
                            recs[k] = r.replace("\r\n", "\r").replace('\n', '\r');
                        }
                        raw = null;
                        }
                        if (keep && nl + recs.length > lat.length) lat = Arrays.copyOf(lat, Math.max(lat.length * 2, nl + recs.length));
                        final boolean[] oks = new boolean[G];
                        for (int g0 = 0; g0 < recs.length; g0 += G) {
                            if (cutFlag.get() || expired.getAsBoolean()) { cutFlag.set(true); break; }
                            final int g1 = Math.min(recs.length, g0 + G);  // frugal: ISS-189 one clock pair per call of G records; the file's last call takes the remainder
                            // frugal: ISS-332  operation tasks: HAPI parses the call's records before the clock starts
                            if (op >= 0 && op != TREE) for (int k = g0; k < g1; k++) { if (kept != null) { prepd[k - g0] = kept[k]; continue; } try { prepd[k - g0] = prep(parsers[ww], recs[k]); } catch (Exception e) { prepd[k - g0] = null; } }
                            long t0 = System.nanoTime();
                            for (int k = g0; k < g1; k++) {
                                boolean accepted = true;
                                try {
                                    if (op == TREE) {  // frugal: ISS-437  tree/4: HAPI's parse of the record + the visit, timed together (a rejected record throws: one error)
                                        visitTree(parsers[ww].parse(recs[k]), osum);
                                        oks[k - g0] = true;
                                        continue;
                                    }
                                    if (op >= 0) {  // frugal: ISS-332  the operation on the prepared message (null: HAPI rejected the record)
                                        if (prepd[k - g0] == null) accepted = false;
                                        else op(op, prepd[k - g0], parsers[ww], validators.get(ww), osum);
                                        oks[k - g0] = accepted;
                                        continue;
                                    }
                                    Message m = parsers[ww].parse(recs[k]);
                                    if (records) {
                                        processRecords(m, rs);
                                    } else {
                                        walkMsg(m, extract, p.c, wex);
                                    }
                                } catch (Exception e) {
                                    accepted = false;
                                }
                                oks[k - g0] = accepted;
                            }
                            long d = System.nanoTime() - t0;
                            for (int k = g0; k < g1; k++) {  // untimed: error accounting and the equivalence counts of accepted records
                                p.bytes += idx.get(k)[1];
                                p.msgs++;
                                if (!oks[k - g0]) {
                                    p.errs++;
                                    if (keep && p.ep.size() < 20) p.ep.add(new int[]{fi, k, idx.get(k)[1], segCount(recs[k])});
                                } else if (records) lexCounts(recs[k], p.c);  // frugal: ISS-168
                                else rawValues(recs[k], p.c);  // frugal: ISS-169 ISS-173
                                if (oks[k - g0] && op >= 0) lexCounts(recs[k], p.c);  // frugal: ISS-332  operation rows: segments/obx lexical
                            }
                            if (op >= 0) Arrays.fill(prepd, null);
                            dur += d;
                            if (keep) lat[nl++] = d / 1000.0;
                            if (!anyDone.get()) anyDone.set(true);
                        }
                    }
                    if (wex.sum == 0.123456789 || rs.num == 0.123456789 || osum.a + osum.b == 123456789L) System.err.print("");
                    p.secs = dur / 1e9;
                    p.lat = Arrays.copyOf(lat, nl);
                    res[ww] = p;
                }));
            }
            for (Future<?> f : fs) { try { f.get(); } catch (Exception e) { throw new RuntimeException(e); } }
            Pass tot = new Pass();
            tot.T = Tmax;
            tot.cut = cutFlag.get();
            int n = 0; for (Pass p : res) n += p.lat.length;
            tot.lat = new double[n];
            int o = 0;
            for (Pass p : res) {
                tot.secs = Math.max(tot.secs, p.secs);
                System.arraycopy(p.lat, 0, tot.lat, o, p.lat.length); o += p.lat.length;
                tot.c.seg += p.c.seg; tot.c.obx += p.c.obx; tot.c.val += p.c.val;
                tot.ep.addAll(p.ep); tot.errs += p.errs; tot.bytes += p.bytes; tot.msgs += p.msgs;
            }
            return tot;
        };
        runPass.apply(false);
        List<Pass> passes = new ArrayList<>();
        double total = 0;
        boolean subset = false;
        final long loopT0 = System.nanoTime();
        while (true) {
            Pass p = runPass.apply(true); total += p.secs; passes.add(p);
            if (p.cut) { subset = true; break; }
            if (budget <= 0 ? passes.size() >= minPasses : (total >= budget || (passes.size() >= minPasses && (total >= 2.0 || (System.nanoTime() - loopT0) * 1e-9 >= Math.max(budget, 2.0) * 3)))) break; // frugal: ISS-373 wall cap (SPEC.md Operation tasks) // ISS-187: budget 0 = no time stop
        }
        ex.shutdown();
        List<Pass> sorted = new ArrayList<>(passes);
        sorted.sort(Comparator.comparingDouble(p -> p.secs));
        Pass m = sorted.get(sorted.size() / 2);
        List<int[]> epl = new ArrayList<>(passes.get(0).ep);
        epl.sort((x, y) -> x[0] != y[0] ? Integer.compare(x[0], y[0]) : Integer.compare(x[1], y[1]));
        StringBuilder eps = new StringBuilder();
        if (m.errs > 0 && !epl.isEmpty()) {
            eps.append(",\"error_positions\":[");
            for (int q = 0; q < Math.min(20, epl.size()); q++) {
                int[] e = epl.get(q);
                eps.append(q > 0 ? "," : "").append('[').append(e[0]).append(',').append(e[1]).append(',').append(e[2]).append(',').append(e[3]).append(']');
            }
            eps.append(']');
        }
        // frugal: ISS-168 records: `values` is not defined for the task (null); the row carries the checksum strings of the prefix and
        // (uncut pass) the whole stream, untimed
        String mval = records ? "null" : Long.toString(m.c.val), pval = records ? "null" : Long.toString(pre.val), rj = "";
        if (records) {
            String full = "null";
            if (!subset) {
                RecSum fs = new RecSum();
                for (String fn : fl) {
                    byte[] raw = Files.readAllBytes(Paths.get(fn));
                    for (int[] ix : splitRecords(raw)) { try { processRecords(parsers[0].parse(normalise(raw, ix)), fs); } catch (Exception e) { } }
                }
                full = "\"" + fs.text() + "\"";
            }
            rj = ",\"records_checksum\":{\"prefix\":\"" + preRec.text() + "\",\"full\":" + full + "}";
        }
        Arrays.sort(m.lat);
        double p50 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.5 * m.lat.length))];
        double p99 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.99 * m.lat.length))];
        rows.append(String.format(Locale.ROOT,
            "{\"schema\":\"hl7bench/1\",\"contestant\":\"%s\",\"version\":\"%s\",\"task\":\"%s\",\"class\":\"%s\",\"messages\":%d,\"bytes\":%d,\"passes\":%d,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%d,\"threads\":%d,\"errors\":%d,\"checks\":{\"segments\":%d,\"obx\":%d,\"values\":%s},\"prefix_checks\":{\"segments\":%d,\"obx\":%d,\"values\":%s},\"machine\":{\"cpu_model\":\"%s\",\"cores\":%d,\"os\":\"%s\"}%s%s%s,\"group\":%d}",
            CONTESTANT, esc(version), task, esc(base), m.msgs, m.bytes, passes.size(), m.secs, m.msgs / m.secs, m.bytes / 1e6 / m.secs,
            p50, p99, peakRss(), m.T, m.errs, m.c.seg, m.c.obx, mval, pre.seg, pre.obx, pval, esc(cpuModel()), cores, esc(os), eps.toString(), subset ? ",\"msgs_subset\":true" : "", rj, G));
        Files.write(Paths.get(out), ("[\n" + rows + "\n]\n").getBytes(StandardCharsets.UTF_8));
    }
}
