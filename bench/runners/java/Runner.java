// hl7bench/1 runner for HAPI HL7v2 (generic parser, validation off). NOT YET COMPILED/TESTED:
// the HAPI jars could not be fetched (curl denied in the agent sandbox), see bench/RESULTS_NOTES.md.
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
                        c.val++;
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

    static List<int[]> splitRecords(byte[] d) {
        List<int[]> v = new ArrayList<>();
        int n = d.length, start = 0, i = 0;
        while (i < n) {
            int sep = 0;
            if (d[i] == '\n' && i + 1 < n && d[i + 1] == '\n') sep = 2;
            else if (d[i] == '\r' && i + 3 < n && d[i + 1] == '\n' && d[i + 2] == '\r' && d[i + 3] == '\n') sep = 4;
            if (sep > 0) {
                if (i > start) v.add(new int[]{start, i - start});
                i += sep;
                while (i < n && (d[i] == '\n' || d[i] == '\r')) i++;
                start = i;
            } else i++;
        }
        if (n > start) v.add(new int[]{start, n - start});
        return v;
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

    static final class Pass { double secs; double[] lat; Checks c = new Checks(); long errs; }

    public static void main(String[] a) throws Exception {
        String task = "", out = "";
        List<String> files = new ArrayList<>();
        int cores = Runtime.getRuntime().availableProcessors(), threads = cores;
        for (int i = 0; i < a.length; i++) {
            switch (a[i]) {
                case "--task": task = a[++i]; break;
                case "--out": out = a[++i]; break;
                case "--threads": threads = Math.max(1, Integer.parseInt(a[++i])); break;
                case "--corpus": while (i + 1 < a.length && !a[i + 1].startsWith("-")) files.add(a[++i]); break;
                default:
            }
        }
        if ((!task.equals("tokenize") && !task.equals("extract")) || out.isEmpty() || files.isEmpty()) {
            System.err.println("usage: --task tokenize|extract --corpus FILE... --out report.json [--threads N]");
            System.exit(2);
        }
        final boolean extract = task.equals("extract");
        String os = "Linux " + new String(Files.readAllBytes(Paths.get("/proc/sys/kernel/osrelease"))).trim();
        String version = "hapi-base (generic parser, validation off) java " + System.getProperty("java.version");
        StringBuilder rows = new StringBuilder();
        for (String fn : files) {
            byte[] raw = Files.readAllBytes(Paths.get(fn));
            List<int[]> idx = splitRecords(raw);
            // HAPI requires \r segment separators: normalise \r\n and \n to \r once at load (outside timing).
            final String[] recs = new String[idx.size()];
            long nbytes = 0;
            for (int k = 0; k < recs.length; k++) {
                String r = new String(raw, idx.get(k)[0], idx.get(k)[1], StandardCharsets.ISO_8859_1);
                recs[k] = r.replace("\r\n", "\r").replace('\n', '\r');
                nbytes += idx.get(k)[1];
            }
            String base = Paths.get(fn).getFileName().toString();
            if (base.contains(".")) base = base.substring(0, base.lastIndexOf('.'));
            final int T = Math.max(1, Math.min(threads, recs.length));
            ExecutorService ex = Executors.newFixedThreadPool(T);
            final PipeParser[] parsers = new PipeParser[T];
            for (int t = 0; t < T; t++) {
                HapiContext ctx = new DefaultHapiContext();
                ctx.setValidationContext(ValidationContextFactory.noValidation());
                ctx.setModelClassFactory(new GenericModelClassFactory());
                parsers[t] = ctx.getPipeParser();
            }
            final boolean[] keepFlag = new boolean[1];
            java.util.function.Supplier<Pass> runPass = () -> {
                Pass p = new Pass();
                final boolean keep = keepFlag[0];
                double[][] lats = new double[T][];
                Checks[] cs = new Checks[T];
                long[] es = new long[T];
                List<Future<?>> fs = new ArrayList<>();
                long s0 = System.nanoTime();
                for (int t = 0; t < T; t++) {
                    final int tt = t;
                    fs.add(ex.submit(() -> {
                        int lo = (int) ((long) recs.length * tt / T), hi = (int) ((long) recs.length * (tt + 1) / T);
                        double[] lat = new double[keep ? hi - lo : 0];
                        Checks c = new Checks();
                        double[] acc = new double[1];
                        for (int k = lo; k < hi; k++) {
                            long t0 = System.nanoTime();
                            try {
                                Message m = parsers[tt].parse(recs[k]);
                                walk(m, extract, c, acc);
                            } catch (Exception e) { es[tt]++; }
                            if (keep) lat[k - lo] = (System.nanoTime() - t0) / 1000.0;
                        }
                        if (acc[0] == 0.123456789) System.err.print("");
                        lats[tt] = lat; cs[tt] = c;
                    }));
                }
                for (Future<?> f : fs) { try { f.get(); } catch (Exception e) { throw new RuntimeException(e); } }
                p.secs = (System.nanoTime() - s0) / 1e9;
                int total = 0; for (int t = 0; t < T; t++) total += lats[t].length;
                p.lat = new double[total];
                int o = 0;
                for (int t = 0; t < T; t++) { System.arraycopy(lats[t], 0, p.lat, o, lats[t].length); o += lats[t].length; p.c.seg += cs[t].seg; p.c.obx += cs[t].obx; p.c.val += cs[t].val; p.errs += es[t]; }
                return p;
            };
            keepFlag[0] = false; runPass.get();
            keepFlag[0] = true;
            List<Pass> passes = new ArrayList<>();
            double total = 0;
            while (total < 2.0 || passes.size() < 3) { Pass p = runPass.get(); total += p.secs; passes.add(p); }
            ex.shutdown();
            List<Pass> sorted = new ArrayList<>(passes);
            sorted.sort(Comparator.comparingDouble(p -> p.secs));
            Pass m = sorted.get(sorted.size() / 2);
            Arrays.sort(m.lat);
            double p50 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.5 * m.lat.length))];
            double p99 = m.lat.length == 0 ? 0 : m.lat[Math.min(m.lat.length - 1, (int) (0.99 * m.lat.length))];
            if (rows.length() > 0) rows.append(",\n");
            rows.append(String.format(Locale.ROOT,
                "{\"schema\":\"hl7bench/1\",\"contestant\":\"%s\",\"version\":\"%s\",\"task\":\"%s\",\"class\":\"%s\",\"messages\":%d,\"bytes\":%d,\"passes\":%d,\"seconds\":%.6f,\"msgs_per_s\":%.2f,\"mb_per_s\":%.2f,\"p50_us\":%.3f,\"p99_us\":%.3f,\"peak_rss_kb\":%d,\"threads\":%d,\"errors\":%d,\"checks\":{\"segments\":%d,\"obx\":%d,\"values\":%d},\"machine\":{\"cpu_model\":\"%s\",\"cores\":%d,\"os\":\"%s\"}}",
                CONTESTANT, esc(version), task, esc(base), recs.length, nbytes, passes.size(), m.secs, recs.length / m.secs, nbytes / 1e6 / m.secs,
                p50, p99, peakRss(), T, m.errs, m.c.seg, m.c.obx, m.c.val, esc(cpuModel()), cores, esc(os)));
        }
        Files.write(Paths.get(out), ("[\n" + rows + "\n]\n").getBytes(StandardCharsets.UTF_8));
    }
}
