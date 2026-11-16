// hl7bench/1 harness for the .NET contestants (frugal: ISS-319): canonical split, untimed prefix checks, timed passes, report row.
// One project, three libraries, selected with --lib NAME (NAME = manifest contestant name):
//   dotnet-nhapi            NHapi.Base 3.2.3, PipeParser + GenericMessage (version-independent, no model assembly; see AdaptNhapi)
//   dotnet-hl7-v2           Efferent.HL7.V2 (package "HL7-V2") 3.8.1, Message(string).ParseMessage(true)
//   dotnet-hl7-dotnetcore   HL7.Dotnetcore (package "HL7-dotnetcore") 2.39.1, the predecessor of HL7-V2 with the same shape
// Protocol, split, prefix rule, pass loop and row keys copy bench/runners/rust/src/lib.rs; extract/4 copies the adapter
// bench/runners/rust/src/adapters/hl7_parser_02.rs; the number rule copies records.rs (lex_number, number, number_f32).
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;

namespace Hl7Bench
{
    public sealed class Checks { public long Seg, Obx, Val; }

    // extract accumulators of one worker (SPEC.md "extract"): numeric OBX-5 tokens, characters of every PID/PV1/OBR field read, one sequential double sum
    public sealed class ExSum { public ulong Numeric, Touched; public double Sum; }

    public delegate bool ProcessFn(string rec, bool extract, Checks c, ExSum ex);

    public sealed class Lib
    {
        public string Name, Version;
        public ProcessFn Process;
    }

    public static class Program
    {
        // ---- number rule (records.rs) ----
        static bool LexNumber(string t)
        {
            int n = t.Length, i = 0;
            if (i < n && (t[i] == '+' || t[i] == '-')) i++;
            int a = 0, c = 0;
            while (i < n && t[i] >= '0' && t[i] <= '9') { i++; a++; }
            if (i < n && t[i] == '.')
            {
                i++;
                while (i < n && t[i] >= '0' && t[i] <= '9') { i++; c++; }
                if (a == 0 && c == 0) return false;
            }
            else if (a == 0) return false;
            return i == n;
        }

        // out of range gives +-infinity (.NET Core 3.0+), as Python's float()
        static bool Number(string t, out double x)
        {
            x = 0;
            return LexNumber(t) && double.TryParse(t, NumberStyles.Float, CultureInfo.InvariantCulture, out x);
        }

        static bool NumberF32(string t, out double x)
        {
            x = 0;
            if (LexNumber(t) && float.TryParse(t, NumberStyles.Float, CultureInfo.InvariantCulture, out float f)) { x = f; return true; }
            return false;
        }

        // ---- canonical split (SPEC.md): separator = run of >= 2 line terminators (\n or \r\n); pieces trimmed of \r/\n only ----
        static List<(int o, int l)> SplitRecords(byte[] d)
        {
            var v = new List<(int, int)>();
            int n = d.Length;
            void Emit(int s, int e)
            {
                while (s < e && (d[s] == '\r' || d[s] == '\n')) s++;
                while (e > s && (d[e - 1] == '\r' || d[e - 1] == '\n')) e--;
                if (e > s) v.Add((s, e - s));
            }
            int start = 0, i = 0;
            while (i < n)
            {
                if (d[i] == '\n' || (d[i] == '\r' && i + 1 < n && d[i + 1] == '\n'))
                {
                    int j = i, cnt = 0;
                    while (true)
                    {
                        if (j < n && d[j] == '\n') j++;
                        else if (j + 1 < n && d[j] == '\r' && d[j + 1] == '\n') j += 2;
                        else break;
                        cnt++;
                    }
                    if (cnt >= 2) { Emit(start, i); start = j; }
                    i = j;
                }
                else i++;
            }
            Emit(start, n);
            return v;
        }

        static int SegCount(byte[] b, int o, int l)
        {
            int cnt = 0; bool inSeg = false;
            for (int i = o; i < o + l; i++)
            {
                if (b[i] == '\r' || b[i] == '\n') inSeg = false;
                else if (!inSeg) { inSeg = true; cnt++; }
            }
            return cnt;
        }

        // lexical `values` of one raw record (SPEC.md): per OBX segment, 0 if OBX-5 is empty or absent, else 1 + (#'~' + #'^')
        static void RawValues(string rec, Checks c)
        {
            int n = rec.Length, p = 0;
            while (p < n)
            {
                int e = p;
                while (e < n && rec[e] != '\r' && rec[e] != '\n') e++;
                if (e - p >= 4 && rec[p] == 'O' && rec[p + 1] == 'B' && rec[p + 2] == 'X' && rec[p + 3] == '|')
                {
                    int q = p, k = 0;
                    while (k < 5 && q < e) { if (rec[q] == '|') k++; q++; }
                    if (k == 5)
                    {
                        int s = q, f = s;
                        while (f < e && rec[f] != '|') f++;
                        if (f > s)
                        {
                            long cnt = 1;
                            for (int i = s; i < f; i++) if (rec[i] == '~' || rec[i] == '^') cnt++;
                            c.Val += cnt;
                        }
                    }
                }
                p = e + 1;
            }
        }

        // ---- shared extract/4 pieces ----
        static bool IsWave(string m9, string o4) =>
            (m9 == "ORU^R01" || m9.StartsWith("ORU^R01^", StringComparison.Ordinal)) && o4.StartsWith("69121^MDC_OBS_WAVE_", StringComparison.Ordinal);

        // one OBX-5 token under the extract/4 OBX-2 gate (NM -> f64, NA -> f32 in the waveform class else f64, anything else adds nothing)
        static void Token(string tok, bool convert, bool f32, ref ulong numeric, ref double sum)
        {
            if (!convert) return;
            if (f32 ? NumberF32(tok, out double x) : Number(tok, out x)) { numeric++; sum += x; }
        }

        // ---- Efferent.HL7.V2 (HL7-V2 3.8.1) ----
        // Message(string).ParseMessage(true) (bypassValidation: parse only, no MSH checks). Segments() is the flat, ordered list; the raw (undecoded,
        // as written) text of field n is Segment.GetAllFields()[n-1].UndecodedValue (MSH-1 is element 0, so the index is n-1 for every segment; trailing
        // empty fields are kept). Field.Repetitions() is null without repetitions, Components() is empty for a repeating field that is not componentized;
        // both are handled below. Value is the decoded text (escapes resolved) and is NOT used.
        static bool ProcV2(string rec, bool extract, Checks c, ExSum ex)
        {
            Efferent.HL7.V2.Message msg;
            List<Efferent.HL7.V2.Segment> segs;
            try { msg = new Efferent.HL7.V2.Message(rec); msg.ParseMessage(true); segs = msg.Segments(); }
            catch (Exception) { return false; }
            try
            {
                long seg = segs.Count, obx = 0, val = 0;
                ulong numeric = 0, touched = 0; double sum = ex.Sum;
                bool wave = false;
                if (extract)
                {
                    string m9 = "", o4 = "";
                    foreach (var s in segs) if (s.Name == "MSH") { var f = s.GetAllFields(); if (f.Count > 8) m9 = f[8].UndecodedValue ?? ""; break; }
                    foreach (var s in segs) if (s.Name == "OBR") { var f = s.GetAllFields(); if (f.Count > 3) o4 = f[3].UndecodedValue ?? ""; break; }
                    wave = IsWave(m9, o4);
                }
                foreach (var s in segs)
                {
                    string name = s.Name;
                    if (extract && (name == "PID" || name == "PV1" || name == "OBR"))
                    {
                        foreach (var f in s.GetAllFields()) touched += (ulong)(f.UndecodedValue?.Length ?? 0);
                    }
                    if (name != "OBX") continue;
                    obx++;
                    var fs = s.GetAllFields();
                    if (fs.Count < 5) continue;
                    var f5 = fs[4];
                    string raw5 = f5.UndecodedValue ?? "";
                    if (raw5.Length == 0 || !extract) continue;
                    string t2 = fs[1].UndecodedValue ?? "";
                    bool f32 = t2 == "NA" && wave, convert = t2 == "NM" || t2 == "NA";
                    var reps = f5.HasRepetitions ? f5.Repetitions() : null;
                    if (reps == null)
                    {
                        V2Comps(f5, convert, f32, ref val, ref numeric, ref sum);
                    }
                    else foreach (var r in reps) V2Comps(r, convert, f32, ref val, ref numeric, ref sum);
                }
                c.Seg += seg; c.Obx += obx; _ = val; ex.Numeric += numeric; ex.Touched += touched; ex.Sum = sum;
                return true;
            }
            catch (Exception) { return false; }
        }

        static void V2Comps(Efferent.HL7.V2.Field f, bool convert, bool f32, ref long val, ref ulong numeric, ref double sum)
        {
            var comps = f.IsComponentized ? f.Components() : null;
            if (comps == null || comps.Count == 0) { val++; Token(f.UndecodedValue ?? "", convert, f32, ref numeric, ref sum); return; }
            foreach (var comp in comps) { val++; Token(comp.UndecodedValue ?? "", convert, f32, ref numeric, ref sum); }
        }

        // ---- HL7.Dotnetcore (HL7-dotnetcore 2.39.1): same API shape as HL7-V2 in the namespace HL7.Dotnetcore (same notes as ProcV2) ----
        static bool ProcDotnetcore(string rec, bool extract, Checks c, ExSum ex)
        {
            HL7.Dotnetcore.Message msg;
            List<HL7.Dotnetcore.Segment> segs;
            try { msg = new HL7.Dotnetcore.Message(rec); msg.ParseMessage(true); segs = msg.Segments(); }
            catch (Exception) { return false; }
            try
            {
                long seg = segs.Count, obx = 0, val = 0;
                ulong numeric = 0, touched = 0; double sum = ex.Sum;
                bool wave = false;
                if (extract)
                {
                    string m9 = "", o4 = "";
                    foreach (var s in segs) if (s.Name == "MSH") { var f = s.GetAllFields(); if (f.Count > 8) m9 = f[8].UndecodedValue ?? ""; break; }
                    foreach (var s in segs) if (s.Name == "OBR") { var f = s.GetAllFields(); if (f.Count > 3) o4 = f[3].UndecodedValue ?? ""; break; }
                    wave = IsWave(m9, o4);
                }
                foreach (var s in segs)
                {
                    string name = s.Name;
                    if (extract && (name == "PID" || name == "PV1" || name == "OBR"))
                    {
                        foreach (var f in s.GetAllFields()) touched += (ulong)(f.UndecodedValue?.Length ?? 0);
                    }
                    if (name != "OBX") continue;
                    obx++;
                    var fs = s.GetAllFields();
                    if (fs.Count < 5) continue;
                    var f5 = fs[4];
                    string raw5 = f5.UndecodedValue ?? "";
                    if (raw5.Length == 0 || !extract) continue;
                    string t2 = fs[1].UndecodedValue ?? "";
                    bool f32 = t2 == "NA" && wave, convert = t2 == "NM" || t2 == "NA";
                    var reps = f5.HasRepetitions ? f5.Repetitions() : null;
                    if (reps == null) DcComps(f5, convert, f32, ref val, ref numeric, ref sum);
                    else foreach (var r in reps) DcComps(r, convert, f32, ref val, ref numeric, ref sum);
                }
                c.Seg += seg; c.Obx += obx; _ = val; ex.Numeric += numeric; ex.Touched += touched; ex.Sum = sum;
                return true;
            }
            catch (Exception) { return false; }
        }

        static void DcComps(HL7.Dotnetcore.Field f, bool convert, bool f32, ref long val, ref ulong numeric, ref double sum)
        {
            var comps = f.IsComponentized ? f.Components() : null;
            if (comps == null || comps.Count == 0) { val++; Token(f.UndecodedValue ?? "", convert, f32, ref numeric, ref sum); return; }
            foreach (var comp in comps) { val++; Token(comp.UndecodedValue ?? "", convert, f32, ref numeric, ref sum); }
        }

        // ---- NHapi.Base 3.2.3 ----
        // PipeParser.Parse(string) with no model assembly installed: the parser falls back to the generic model (NHapi.Base.Model.GenericMessage.Vnn,
        // chosen by MSH-12), i.e. version-independent parsing; every segment becomes a GenericSegment. Message.Names lists the segments in message order
        // (the library renames a repeated name after another segment in between: OBR, OBX, OBR2, OBX2, so the name is cut to its 3 characters) and
        // IMessage.GetAll(name) the occurrences. The raw (as written) text of field n is PipeParser.Encode(IType, EncodingCharacters) over
        // ISegment.GetField(n) joined with '~'. NHapi re-encodes: it DROPS trailing empty fields, trailing empty components/repetitions
        // ("a^b^~~^" is written "a^b"), and the library escapes MSH-1 and MSH-2 (not read here). A message without a valid MSH-12 version throws.
        [ThreadStatic] static NHapi.Base.Parser.PipeParser nhParser;
        static readonly NHapi.Base.Parser.EncodingCharacters NhEnc = new NHapi.Base.Parser.EncodingCharacters('|', "^~\\&");

        static string NhField(NHapi.Base.Model.ISegment s, int n)
        {
            if (n > s.NumFields()) return "";
            var reps = s.GetField(n);
            if (reps.Length == 0) return "";
            if (reps.Length == 1) return NHapi.Base.Parser.PipeParser.Encode(reps[0], NhEnc);
            var sb = new StringBuilder();
            for (int i = 0; i < reps.Length; i++) { if (i > 0) sb.Append('~'); sb.Append(NHapi.Base.Parser.PipeParser.Encode(reps[i], NhEnc)); }
            return sb.ToString();
        }

        static string NhName(NHapi.Base.Model.ISegment s) { string n = s.GetStructureName(); return n.Length > 3 ? n.Substring(0, 3) : n; }

        static bool ProcNhapi(string rec, bool extract, Checks c, ExSum ex)
        {
            var parser = nhParser ??= new NHapi.Base.Parser.PipeParser();
            NHapi.Base.Model.IMessage msg;
            try { msg = parser.Parse(rec); }
            catch (Exception) { return false; }
            try
            {
                long seg = 0, obx = 0, val = 0;
                ulong numeric = 0, touched = 0; double sum = ex.Sum;
                var names = msg.Names;
                var all = new List<NHapi.Base.Model.ISegment>();
                foreach (var nm in names)
                    foreach (var st in msg.GetAll(nm))
                        if (st is NHapi.Base.Model.ISegment sg) all.Add(sg);
                seg = all.Count;
                bool wave = false;
                if (extract)
                {
                    string m9 = "", o4 = "";
                    foreach (var s in all) if (NhName(s) == "MSH") { m9 = NhField(s, 9); break; }
                    foreach (var s in all) if (NhName(s) == "OBR") { o4 = NhField(s, 4); break; }
                    wave = IsWave(m9, o4);
                }
                foreach (var s in all)
                {
                    string name = NhName(s);
                    if (extract && (name == "PID" || name == "PV1" || name == "OBR"))
                    {
                        int nf = s.NumFields();
                        for (int i = 1; i <= nf; i++) touched += (ulong)NhField(s, i).Length;
                    }
                    if (name != "OBX") continue;
                    obx++;
                    if (s.NumFields() < 5 || !extract) continue;
                    var reps = s.GetField(5);
                    if (reps.Length == 0) continue;
                    string t2 = NhField(s, 2);
                    bool f32 = t2 == "NA" && wave, convert = t2 == "NM" || t2 == "NA";
                    foreach (var r in reps)
                    {
                        var d = r is NHapi.Base.Model.Varies v ? v.Data : r;
                        if (d is NHapi.Base.Model.IComposite comp && comp.Components.Length > 0)
                        {
                            foreach (var cc in comp.Components) { val++; Token(NHapi.Base.Parser.PipeParser.Encode(cc, NhEnc), convert, f32, ref numeric, ref sum); }
                        }
                        else { val++; Token(NHapi.Base.Parser.PipeParser.Encode(r, NhEnc), convert, f32, ref numeric, ref sum); }
                    }
                }
                c.Seg += seg; c.Obx += obx; _ = val; ex.Numeric += numeric; ex.Touched += touched; ex.Sum = sum;
                return true;
            }
            catch (Exception) { return false; }
        }

        // ---- environment ----
        static string AsmVersion(Type t)
        {
            var a = t.Assembly;
            string v = a.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? a.GetName().Version?.ToString() ?? "?";
            int plus = v.IndexOf('+');
            return plus >= 0 ? v.Substring(0, plus) : v;
        }

        static Lib MakeLib(string name)
        {
            string fw = RuntimeInformation.FrameworkDescription;
            switch (name)
            {
                case "dotnet-nhapi":
                    return new Lib { Name = name, Version = "NHapi " + AsmVersion(typeof(NHapi.Base.Parser.PipeParser)) + " (generic), " + fw, Process = ProcNhapi };
                case "dotnet-hl7-v2":
                    return new Lib { Name = name, Version = "HL7-V2 " + AsmVersion(typeof(Efferent.HL7.V2.Message)) + ", " + fw, Process = ProcV2 };
                case "dotnet-hl7-dotnetcore":
                    return new Lib { Name = name, Version = "HL7-dotnetcore " + AsmVersion(typeof(HL7.Dotnetcore.Message)) + ", " + fw, Process = ProcDotnetcore };
                default:
                    return null;
            }
        }

        static long PeakRss()
        {
            try
            {
                foreach (var l in File.ReadLines("/proc/self/status"))
                    if (l.StartsWith("VmHWM:", StringComparison.Ordinal))
                        return long.Parse(l.Substring(6).Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries)[0], CultureInfo.InvariantCulture);
            }
            catch (Exception) { }
            return 0;
        }

        static string CpuModel()
        {
            try
            {
                foreach (var l in File.ReadLines("/proc/cpuinfo"))
                    if (l.StartsWith("model name", StringComparison.Ordinal)) { int i = l.IndexOf(':'); if (i >= 0) return l.Substring(i + 1).Trim(); }
            }
            catch (Exception) { }
            return "unknown";
        }

        static string Jesc(string s)
        {
            var sb = new StringBuilder();
            foreach (char ch in s)
            {
                if (char.IsControl(ch)) continue;
                if (ch == '"' || ch == '\\') sb.Append('\\');
                sb.Append(ch);
            }
            return sb.ToString();
        }

        static string F(double x, int d) => x.ToString("F" + d, CultureInfo.InvariantCulture);
        static string Utf8(byte[] b, int o, int l) => Encoding.UTF8.GetString(b, o, l); // lenient: invalid bytes become U+FFFD (Rust from_utf8_lossy)
        static byte[] ReadFile(string f)
        {
            try { return File.ReadAllBytes(f); }
            catch (Exception) { Console.Error.WriteLine("cannot read corpus file"); Environment.Exit(1); return null; }
        }

        sealed class WRes { public double Secs; public List<double> Lat = new List<double>(); public Checks C = new Checks(); public long Errs; public long Msgs, Bytes; public List<int[]> Ep = new List<int[]>(); }
        sealed class PassTot { public double Secs; public List<double> Lat = new List<double>(); public Checks C = new Checks(); public long Errs; public long Msgs, Bytes; public bool Cut; public List<int[]> Ep = new List<int[]>(); }

        public static int Main(string[] args)
        {
            string libName = "";
            var rest = new List<string>();
            for (int i = 0; i < args.Length; i++)
            {
                if (args[i] == "--lib" && i + 1 < args.Length) libName = args[++i]; else rest.Add(args[i]);
            }
            var lib = MakeLib(libName);
            if (lib == null) { Console.Error.WriteLine("usage: --lib dotnet-nhapi|dotnet-hl7-v2|dotnet-hl7-dotnetcore ..."); return 2; }
            return Run(lib, rest);
        }

        static int Run(Lib lib, List<string> args)
        {
            var process = lib.Process;
            int k = args.IndexOf("--extract-checksum");
            if (k >= 0) // `[--limit N] FILE...`: per file `NAME BASENAME numeric:touched:sum_bits errors`
            {
                int limit = int.MaxValue; var fl = new List<string>();
                for (int i = k + 1; i < args.Count; i++)
                {
                    if (args[i] == "--limit" && i + 1 < args.Count) { i++; if (!int.TryParse(args[i], out limit)) limit = int.MaxValue; }
                    else if (!args[i].StartsWith("-")) fl.Add(args[i]);
                }
                foreach (var f in fl)
                {
                    var raw = ReadFile(f);
                    var ex = new ExSum(); var c = new Checks(); long errs = 0;
                    foreach (var (o, l) in SplitRecords(raw).Take(limit))
                        if (!process(Utf8(raw, o, l), true, c, ex)) errs++;
                    Console.WriteLine("{0} {1} {2}:{3}:{4} {5}", lib.Name, Path.GetFileName(f), ex.Numeric, ex.Touched, BitConverter.DoubleToInt64Bits(ex.Sum).ToString("x16", CultureInfo.InvariantCulture), errs);
                }
                return 0;
            }
            string task = "", outp = "", listPath = "";
            var files = new List<string>();
            int cores = Environment.ProcessorCount, threads = cores, grp = 1;
            double budget = double.PositiveInfinity;
            for (int i = 0; i < args.Count; i++)
            {
                switch (args[i])
                {
                    case "--task": if (i + 1 < args.Count) task = args[++i]; break;
                    case "--out": if (i + 1 < args.Count) outp = args[++i]; break;
                    case "--threads": if (i + 1 < args.Count) { if (!int.TryParse(args[++i], out threads)) threads = 1; threads = Math.Max(threads, 1); } break;
                    case "--group": if (i + 1 < args.Count) { if (!int.TryParse(args[++i], out grp)) grp = 1; grp = Math.Max(grp, 1); } break;
                    case "--budget": if (i + 1 < args.Count) { if (!double.TryParse(args[++i], NumberStyles.Float, CultureInfo.InvariantCulture, out budget)) budget = double.PositiveInfinity; } break;
                    case "--corpus-list": if (i + 1 < args.Count) listPath = args[++i]; break;
                    case "--corpus": while (i + 1 < args.Count && !args[i + 1].StartsWith("-")) files.Add(args[++i]); break;
                }
            }
            if (listPath.Length > 0)
            {
                try
                {
                    var text = Encoding.UTF8.GetString(File.ReadAllBytes(listPath));
                    files.AddRange(text.Split('\n').Select(l => l.TrimEnd('\r')).Where(l => l.Length > 0));
                }
                catch (Exception) { Console.Error.WriteLine("cannot read corpus list"); return 1; }
            }
            if ((task != "tokenize" && task != "extract") || outp.Length == 0 || files.Count == 0)
            {
                Console.Error.WriteLine("usage: --lib NAME --task tokenize|extract --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N] [--group G] [--budget SECS]");
                return 2;
            }
            bool extract = task == "extract";
            string os = "Linux " + (File.Exists("/proc/sys/kernel/osrelease") ? File.ReadAllText("/proc/sys/kernel/osrelease").Trim() : "");

            // Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
            var pre = new Checks();
            {
                var pex = new ExSum();
                int left = 100; long pbytes = 0;
                foreach (var f in files)
                {
                    if (left == 0) break;
                    var raw = ReadFile(f);
                    foreach (var (o, l) in SplitRecords(raw))
                    {
                        if (left == 0) break;
                        var r = Utf8(raw, o, l);
                        if (process(r, extract, pre, pex)) RawValues(r, pre); // `values` is lexical for both tasks (SPEC.md; NHapi drops trailing empties)
                        left--;
                        pbytes += l;
                        if (pbytes >= 1_048_576) left = 0;
                    }
                }
                GC.KeepAlive(pex);
            }

            var tBase = Stopwatch.StartNew();
            long deadlineNs = long.MaxValue;
            int cut = 0, anyDone = 0, keep = 0, stop = 0, next = 0;
            bool Expired() => Volatile.Read(ref anyDone) != 0 && (long)(tBase.Elapsed.TotalMilliseconds * 1e6) > Volatile.Read(ref deadlineNs);
            int nW = Math.Max(Math.Min(threads, files.Count), 1);
            var startB = new Barrier(nW + 1);
            var endB = new Barrier(nW + 1);
            var results = new List<WRes>();
            var passes = new List<PassTot>();
            bool subset = false;
            List<int[]> firstEp = new List<int[]>();
            var ths = new List<Thread>();
            for (int wi = 0; wi < nW; wi++)
            {
                var th = new Thread(() =>
                {
                    while (true)
                    {
                        startB.SignalAndWait();
                        if (Volatile.Read(ref stop) != 0) break;
                        bool kp = Volatile.Read(ref keep) != 0;
                        var w = new WRes();
                        var ex = new ExSum();
                        while (true)
                        {
                            if (Volatile.Read(ref cut) != 0) break;
                            if (Expired()) { Volatile.Write(ref cut, 1); break; }
                            int fi = Interlocked.Increment(ref next) - 1;
                            if (fi >= files.Count) break;
                            var raw = ReadFile(files[fi]);
                            var recs = SplitRecords(raw);
                            double dur = 0;
                            var oks = new bool[grp];
                            var gr = new string[grp];
                            int g0 = 0;
                            while (g0 < recs.Count)
                            {
                                if (Volatile.Read(ref cut) != 0 || Expired()) { Volatile.Write(ref cut, 1); break; }
                                int g1 = Math.Min(g0 + grp, recs.Count), gn = g1 - g0;
                                for (int j = 0; j < gn; j++) gr[j] = Utf8(raw, recs[g0 + j].o, recs[g0 + j].l);
                                long t0 = Stopwatch.GetTimestamp();
                                for (int j = 0; j < gn; j++) oks[j] = process(gr[j], extract, w.C, ex);
                                double d = (Stopwatch.GetTimestamp() - t0) / (double)Stopwatch.Frequency; // the timer stops before the untimed counts
                                for (int j = 0; j < gn; j++)
                                {
                                    var (o, l) = recs[g0 + j];
                                    w.Bytes += l; w.Msgs++;
                                    if (oks[j])
                                    {
                                        RawValues(gr[j], w.C); // untimed lexical value count (tokenize and extract, as the Go runner)
                                    }
                                    else
                                    {
                                        w.Errs++;
                                        if (kp && w.Ep.Count < 20) w.Ep.Add(new[] { fi, g0 + j, l, SegCount(raw, o, l) });
                                    }
                                }
                                g0 = g1;
                                dur += d;
                                if (kp) w.Lat.Add(d * 1e6);
                                if (Volatile.Read(ref anyDone) == 0) Volatile.Write(ref anyDone, 1);
                            }
                            w.Secs += dur;
                        }
                        GC.KeepAlive(ex);
                        lock (results) results.Add(w);
                        endB.SignalAndWait();
                    }
                });
                th.IsBackground = true;
                th.Start();
                ths.Add(th);
            }
            PassTot RunPass(bool kp)
            {
                Volatile.Write(ref next, 0);
                Volatile.Write(ref cut, 0);
                Volatile.Write(ref anyDone, 0);
                Volatile.Write(ref deadlineNs, (!double.IsInfinity(budget) && budget < 1e9 && budget > 0.0)
                    ? (long)(tBase.Elapsed.TotalMilliseconds * 1e6) + (long)(budget * 1e9) : long.MaxValue);
                Volatile.Write(ref keep, kp ? 1 : 0);
                startB.SignalAndWait();
                endB.SignalAndWait();
                var t = new PassTot();
                lock (results)
                {
                    foreach (var w in results)
                    {
                        t.Secs = Math.Max(t.Secs, w.Secs);
                        t.Lat.AddRange(w.Lat);
                        t.C.Seg += w.C.Seg; t.C.Obx += w.C.Obx; t.C.Val += w.C.Val;
                        t.Errs += w.Errs; t.Ep.AddRange(w.Ep); t.Msgs += w.Msgs; t.Bytes += w.Bytes;
                    }
                    results.Clear();
                }
                t.Cut = Volatile.Read(ref cut) != 0;
                return t;
            }
            RunPass(false); // warm-up pass (also covers JIT)
            double total = 0;
            while (true)
            {
                var p = RunPass(true);
                total += p.Secs;
                bool wasCut = p.Cut;
                if (passes.Count == 0) firstEp = new List<int[]>(p.Ep);
                passes.Add(p);
                if (wasCut) { subset = true; break; }
                if (total >= budget || (passes.Count >= 3 && total >= 2.0)) break;
            }
            Volatile.Write(ref stop, 1);
            startB.SignalAndWait();
            foreach (var th in ths) th.Join();

            var idx = Enumerable.Range(0, passes.Count).OrderBy(i => passes[i].Secs).ToList();
            var m = passes[idx[idx.Count / 2]];
            long msgs = m.Msgs, nbytes = m.Bytes;
            firstEp.Sort((a, b) => { for (int i = 0; i < 4; i++) { int cmp = a[i].CompareTo(b[i]); if (cmp != 0) return cmp; } return 0; });
            if (firstEp.Count > 20) firstEp.RemoveRange(20, firstEp.Count - 20);
            string eps = m.Errs > 0 && firstEp.Count > 0
                ? ",\"error_positions\":[" + string.Join(",", firstEp.Select(e => "[" + e[0] + "," + e[1] + "," + e[2] + "," + e[3] + "]")) + "]" : "";
            m.Lat.Sort();
            double Pct(double q) => m.Lat.Count == 0 ? 0.0 : m.Lat[Math.Min((int)(q * m.Lat.Count), m.Lat.Count - 1)];
            double n = msgs;
            string bn = Path.GetFileNameWithoutExtension(listPath.Length == 0 ? files[0] : listPath);
            string row = string.Format(CultureInfo.InvariantCulture,
                "{{\"schema\":\"hl7bench/1\",\"contestant\":\"{0}\",\"version\":\"{1}\",\"task\":\"{2}\",\"class\":\"{3}\",\"messages\":{4},\"bytes\":{5},\"passes\":{6},\"seconds\":{7},\"msgs_per_s\":{8},\"mb_per_s\":{9},\"p50_us\":{10},\"p99_us\":{11},\"peak_rss_kb\":{12},\"threads\":{13},\"errors\":{14},\"checks\":{{\"segments\":{15},\"obx\":{16},\"values\":{17}}},\"prefix_checks\":{{\"segments\":{18},\"obx\":{19},\"values\":{20}}},\"machine\":{{\"cpu_model\":\"{21}\",\"cores\":{22},\"os\":\"{23}\"}}{24}{25},\"group\":{26}}}",
                lib.Name, Jesc(lib.Version), task, Jesc(bn), msgs, nbytes, passes.Count, F(m.Secs, 6), F(n / m.Secs, 2), F(nbytes / 1e6 / m.Secs, 2),
                F(Pct(0.5), 3), F(Pct(0.99), 3), PeakRss(), nW, m.Errs, m.C.Seg, m.C.Obx, m.C.Val, pre.Seg, pre.Obx, pre.Val,
                Jesc(CpuModel()), cores, Jesc(os), eps, subset ? ",\"msgs_subset\":true" : "", grp);
            try { File.WriteAllText(outp, "[\n" + row + "\n]\n"); } catch (Exception) { return 1; }
            return 0;
        }
    }
}
