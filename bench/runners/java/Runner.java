// hl7bench/1 runner for HAPI HL7v2 (generic parser, validation off). Streams files one at a time.
import ca.uhn.hl7v2.DefaultHapiContext;
import ca.uhn.hl7v2.HapiContext;
import ca.uhn.hl7v2.model.*;
import ca.uhn.hl7v2.model.GenericMessage;
import ca.uhn.hl7v2.parser.EncodingCharacters;
import ca.uhn.hl7v2.parser.GenericModelClassFactory;
import ca.uhn.hl7v2.parser.PipeParser;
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

    static double parseNum(String s) { try { return Double.parseDouble(s); } catch (Exception e) { return 0; } }

    static void walk(Structure s, boolean extract, Checks c, double[] acc) throws Exception {
        if (s instanceof Segment) {
            Segment seg = (Segment) s;
            c.seg++;
            String name = seg.getName();
            boolean isx = extract && (name.equals("PID") || name.equals("PV1") || name.equals("OBR"));
            if (isx) {
                for (int i = 1; i <= seg.numFields(); i++)
                    for (Type t : seg.getField(i)) acc[0] += PipeParser.encode(t, ENC).length();
            }
            if (name.equals("OBX")) {
                c.obx++;
                if (seg.numFields() >= 5) {
                    Type[] reps = seg.getField(5);
                    String vt = seg.getField(2).length > 0 ? PipeParser.encode(seg.getField(2)[0], ENC) : "";
                    for (Type t : reps) {
                        String v = PipeParser.encode(t, ENC);
                        if (v.isEmpty()) continue;
                        if (extract) {
                            if (vt.equals("NM")) acc[0] += parseNum(v);
                            else if (vt.equals("NA")) { for (String x : v.split("\\^", -1)) acc[0] += parseNum(x); }
                            else acc[0] += v.length();
                        }
                    }
                }
            }
        } else if (s instanceof Group) {
            Group g = (Group) s;
            for (String n : g.getNames()) for (Structure x : g.getAll(n)) walk(x, extract, c, acc);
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

    // Canonical split (bench/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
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
        for (int i = 0; i < a.length; i++) {
            switch (a[i]) {
                case "--task": task = a[++i]; break;
                case "--out": out = a[++i]; break;
                case "--threads": threads = Math.max(1, Integer.parseInt(a[++i])); break;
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
        if ((!task.equals("tokenize") && !task.equals("extract")) || out.isEmpty() || files.isEmpty()) {
            System.err.println("usage: --task tokenize|extract --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]");
            System.exit(2);
        }
        final boolean extract = task.equals("extract");
        String os = "Linux " + new String(Files.readAllBytes(Paths.get("/proc/sys/kernel/osrelease"))).trim();
        String version = "hapi-base (generic parser, validation off) java " + System.getProperty("java.version");
        StringBuilder rows = new StringBuilder();
        String base = Paths.get(listPath.isEmpty() ? files.get(0) : listPath).getFileName().toString();
        if (base.contains(".")) base = base.substring(0, base.lastIndexOf('.'));
        final int Tmax = Math.min(threads, files.size());
        ExecutorService ex = Executors.newFixedThreadPool(Tmax); // created once, reused by every pass
        final PipeParser[] parsers = new PipeParser[Tmax];
        for (int t = 0; t < Tmax; t++) {
            HapiContext ctx = new DefaultHapiContext();
            ctx.setValidationContext(ValidationContextFactory.noValidation());
            ctx.setModelClassFactory(new GenericModelClassFactory());
            parsers[t] = ctx.getPipeParser();
        }
        // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
        final Checks pre = new Checks();
        {
            int left = 100;
            long pbytes = 0;
            double[] pacc = new double[1];
            for (int fi = 0; fi < files.size() && left > 0; fi++) {
                byte[] raw = Files.readAllBytes(Paths.get(files.get(fi)));
                for (int[] ix : splitRecords(raw)) {
                    if (left == 0) break;
                    String r = new String(raw, ix[0], ix[1], StandardCharsets.ISO_8859_1).replace("\r\n", "\r").replace('\n', '\r');
                    try { walk(parsers[0].parse(r), extract, pre, pacc); rawValues(r, pre); } catch (Exception e) { }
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
        java.util.function.Function<Boolean, Pass> runPass = (keep) -> {
            final java.util.concurrent.atomic.AtomicInteger next = new java.util.concurrent.atomic.AtomicInteger();
            cutFlag.set(false); anyDone.set(false);
            limited[0] = !Double.isInfinite(budgetF) && budgetF < 1e9;
            dl[0] = System.nanoTime() + (limited[0] ? (long) (budgetF * 1e9) : 0L);
            final Pass[] res = new Pass[Tmax];
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < Tmax; w++) {
                final int ww = w;
                fs.add(ex.submit(() -> {
                    Pass p = new Pass();
                    double[] lat = new double[keep ? 1024 : 0];
                    int nl = 0;
                    double[] acc = new double[1];
                    long dur = 0;
                    for (int fi; !cutFlag.get() && (fi = next.getAndIncrement()) < fl.size(); ) {
                        if (expired.getAsBoolean()) { cutFlag.set(true); break; }
                        byte[] raw;
                        try { raw = Files.readAllBytes(Paths.get(fl.get(fi))); } catch (IOException e) { System.err.println("cannot read corpus file"); System.exit(1); return; }
                        List<int[]> idx = splitRecords(raw);
                        // HAPI requires \r segment separators: normalise \r\n and \n to \r per file (outside timing).
                        final String[] recs = new String[idx.size()];
                        for (int k = 0; k < recs.length; k++) {
                            String r = new String(raw, idx.get(k)[0], idx.get(k)[1], StandardCharsets.ISO_8859_1);
                            recs[k] = r.replace("\r\n", "\r").replace('\n', '\r');
                        }
                        raw = null;
                        if (keep && nl + recs.length > lat.length) lat = Arrays.copyOf(lat, Math.max(lat.length * 2, nl + recs.length));
                        for (int k = 0; k < recs.length; k++) {
                            if (cutFlag.get() || expired.getAsBoolean()) { cutFlag.set(true); break; }
                            p.bytes += idx.get(k)[1];
                            p.msgs++;
                            long t0 = System.nanoTime();
                            try {
                                Message m = parsers[ww].parse(recs[k]);
                                walk(m, extract, p.c, acc);
                                rawValues(recs[k], p.c);
                            } catch (Exception e) {
                                p.errs++;
                                if (keep && p.ep.size() < 20) p.ep.add(new int[]{fi, k, idx.get(k)[1], segCount(recs[k])});
                            }
                            long d = System.nanoTime() - t0;
                            dur += d;
                            if (keep) lat[nl++] = d / 1000.0;
                            if (!anyDone.get()) anyDone.set(true);
                        }
                    }
                    if (acc[0] == 0.123456789) System.err.print("");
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
        while (true) {
            Pass p = runPass.apply(true); total += p.secs; passes.add(p);
            if (p.cut) { subset = true; break; }
            if (total >= budget || (passes.size() >= minPasses && total >= 2.0)) break;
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
        Arrays.sort(m.lat);
        double p50 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.5 * m.lat.length))];
        double p99 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.99 * m.lat.length))];
        rows.append(String.format(Locale.ROOT,
            "{\"schema\":\"hl7bench/1\",\"contestant\":\"%s\",\"version\":\"%s\",\"task\":\"%s\",\"class\":\"%s\",\"messages\":%d,\"bytes\":%d,\"passes\":%d,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%d,\"threads\":%d,\"errors\":%d,\"checks\":{\"segments\":%d,\"obx\":%d,\"values\":%d},\"prefix_checks\":{\"segments\":%d,\"obx\":%d,\"values\":%d},\"machine\":{\"cpu_model\":\"%s\",\"cores\":%d,\"os\":\"%s\"}%s%s}",
            CONTESTANT, esc(version), task, esc(base), m.msgs, m.bytes, passes.size(), m.secs, m.msgs / m.secs, m.bytes / 1e6 / m.secs,
            p50, p99, peakRss(), m.T, m.errs, m.c.seg, m.c.obx, m.c.val, pre.seg, pre.obx, pre.val, esc(cpuModel()), cores, esc(os), eps.toString(), subset ? ",\"msgs_subset\":true" : ""));
        Files.write(Paths.get(out), ("[\n" + rows + "\n]\n").getBytes(StandardCharsets.UTF_8));
    }
}
