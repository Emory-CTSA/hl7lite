// hl7bench/1 runner for Go: github.com/esequiel378/hl7 (generic schema-less parser).
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/esequiel378/hl7"
)

// frugal: ISS-314  --lib NAME (= manifest contestant name) selects the library: go-esequiel378-hl7 (default) or go-bugs5382-hl7
// (bugs5382.go). Both run tokenize and extract; records only for go-esequiel378-hl7.
var (
	contestant = "go-esequiel378-hl7"
	ckTag      = "go" // first word of an --extract-checksum line (the --lib name for a non-default library)
	libVersion = "esequiel378/hl7 v0.1.0"
	processFn  = process
	hasRecords = true
)

// selectLib applies `--lib NAME` and returns args without the pair; false for an unknown name.
func selectLib(args []string) ([]string, bool) {
	for i := 0; i < len(args); i++ {
		if args[i] != "--lib" || i+1 >= len(args) {
			continue
		}
		switch args[i+1] {
		case "go-esequiel378-hl7":
		case "go-bugs5382-hl7":
			contestant, ckTag, libVersion, processFn, hasRecords = "go-bugs5382-hl7", "go-bugs5382-hl7", bugsVersion, processBugs, false
			prepFn, libOps, treeRaw = prepBugs, map[int]bool{opGet: true, opTree: true, opRender: true}, treeRawBugs // frugal: ISS-332, ISS-437
		default:
			return nil, false
		}
		return append(append([]string{}, args[:i]...), args[i+2:]...), true
	}
	return args, true
}

type checks struct {
	Segments int64 `json:"segments"`
	Obx      int64 `json:"obx"`
	Values   int64 `json:"values"`
}

type machine struct {
	CPU   string `json:"cpu_model"`
	Cores int    `json:"cores"`
	OS    string `json:"os"`
}

type row struct {
	Schema     string   `json:"schema"`
	Contestant string   `json:"contestant"`
	Version    string   `json:"version"`
	Task       string   `json:"task"`
	Class      string   `json:"class"`
	Messages   int      `json:"messages"`
	Bytes      int64    `json:"bytes"`
	Passes     int      `json:"passes"`
	Seconds    float64  `json:"seconds"`
	MsgsPerS   float64  `json:"msgs_per_s"`
	MBPerS     float64  `json:"mb_per_s"`
	P50us      float64  `json:"p50_us"`
	P99us      float64  `json:"p99_us"`
	PeakRSSKB  int64    `json:"peak_rss_kb"`
	Threads    int      `json:"threads"`
	Errors     int64    `json:"errors"`
	Checks     any      `json:"checks"`
	Prefix     any      `json:"prefix_checks"`
	Machine    machine  `json:"machine"`
	MsgsSubset bool     `json:"msgs_subset,omitempty"`
	ErrPos     [][4]int `json:"error_positions,omitempty"`
	RecCk      *recCk   `json:"records_checksum,omitempty"` // frugal: ISS-168 task records only
	Group      int      `json:"group"`                      // frugal: ISS-189 messages per timed call
}

// Canonical split (eval/benches/SPEC.md): separator = run of >=2 line terminators (\n or \r\n); pieces trimmed of \r/\n only.
func splitRecords(d []byte) [][]byte {
	var v [][]byte
	n, start, i := len(d), 0, 0
	emit := func(s, e int) {
		for s < e && (d[s] == '\r' || d[s] == '\n') {
			s++
		}
		for e > s && (d[e-1] == '\r' || d[e-1] == '\n') {
			e--
		}
		if e > s {
			v = append(v, d[s:e])
		}
	}
	for i < n {
		if d[i] == '\n' || (d[i] == '\r' && i+1 < n && d[i+1] == '\n') {
			j, cnt := i, 0
			for {
				if j < n && d[j] == '\n' {
					j++
				} else if j+1 < n && d[j] == '\r' && d[j+1] == '\n' {
					j += 2
				} else {
					break
				}
				cnt++
			}
			if cnt >= 2 {
				emit(start, i)
				start = j
			}
			i = j
		} else {
			i++
		}
	}
	emit(start, n)
	return v
}

var sink float64
var opSink uint64 // frugal: ISS-332 keeps the operation results live

// rawValues adds the lexical value count of every OBX.5 in the raw record: 0 if empty, else 1 + (#'~' + #'^').
func rawValues(rec []byte, c *checks) {
	n := len(rec)
	for i := 0; i < n; {
		j := i
		for j < n && rec[j] != '\r' && rec[j] != '\n' {
			j++
		}
		if j-i >= 4 && string(rec[i:i+4]) == "OBX|" {
			seg := rec[i:j]
			p, ok := 0, true
			for k := 0; k < 5; k++ {
				q := bytes.IndexByte(seg[p:], '|')
				if q < 0 {
					ok = false
					break
				}
				p += q + 1
			}
			if ok {
				e := bytes.IndexByte(seg[p:], '|')
				if e < 0 {
					e = len(seg) - p
				}
				if e > 0 {
					cnt := int64(1)
					for _, ch := range seg[p : p+e] {
						if ch == '~' || ch == '^' {
							cnt++
						}
					}
					c.Values += cnt
				}
			}
		}
		i = j + 1
	}
}

// frugal: ISS-169  extract/3 accumulators of one worker (eval/benches/SPEC.md "extract"): numeric OBX-5 tokens, characters of every PID/PV1/OBR
// field read, and the running double sum of the numeric tokens (message order, token order).
type extractSum struct {
	numeric, touched uint64
	sum              float64
}

// addNum tests one OBX-5 token with the shared number rule (numberBits, records.go) and adds a number to sum; bits is 32 for a
// waveform-class NA token (float32, widened for the sum) and 64 otherwise (extract/5).
func addNum(t string, bits int, n *uint64, sum *float64) {
	if d, ok := numberBits(t, bits); ok {
		*n++
		*sum += d
	}
}

// waveformClass: extract/5 class test, literal `^` (benchmark data uses `^~\&`): the first MSH-9 is ORU^R01 (alone or followed by `^`)
// and the first OBR-4 starts with `69121^MDC_OBS_WAVE_`.
func waveformClass(msg *hl7.GenericMessage) bool {
	var msh9, obr4 string
	var gotM, gotO bool
	for si := range msg.Segments {
		s := &msg.Segments[si]
		if s.Name == "MSH" && !gotM {
			gotM, msh9 = true, fld(s, 9)
		} else if s.Name == "OBR" && !gotO {
			gotO, obr4 = true, fld(s, 4)
		}
	}
	return (msh9 == "ORU^R01" || strings.HasPrefix(msh9, "ORU^R01^")) && strings.HasPrefix(obr4, "69121^MDC_OBS_WAVE_")
}

// process parses one record and updates checks; returns false on parse error. extract (frugal: ISS-169, extract/3): every field of every PID,
// PV1 and OBR segment read (raw text length), every OBX-5 repetition/component tested with the number rule and summed; the lexical `values`
// count of an extract or tokenize record (ISS-173: tokenize does no value work) is taken by the caller after the timer stops (rawValues), as for the
// other equivalence counts.
func process(rec []byte, extract bool, c *checks, ex *extractSum) bool {
	msg, err := hl7.ParseGeneric(rec)
	if err != nil {
		return false
	}
	c.Segments += int64(len(msg.Segments))
	var numeric, touched uint64
	sum := ex.sum
	wave := extract && waveformClass(msg)
	for si := range msg.Segments {
		s := &msg.Segments[si]
		if extract && (s.Name == "PID" || s.Name == "PV1" || s.Name == "OBR") {
			for fi := range s.Fields {
				touched += uint64(len(s.Fields[fi].Value))
			}
		}
		if s.Name != "OBX" {
			continue
		}
		c.Obx++
		if !extract || len(s.Fields) < 5 || s.Fields[4].Index != 5 {
			continue
		}
		f := &s.Fields[4]
		if f.Value == "" {
			continue
		}
		bits := 64 // extract/5: OBX-2 NM -> double, NA -> float32 in the waveform class (double otherwise), any other OBX-2 adds nothing
		switch fld(s, 2) {
		case "NM":
		case "NA":
			if wave {
				bits = 32
			}
		default:
			continue
		}
		if len(f.Repeats) > 0 {
			for ri := range f.Repeats {
				r := &f.Repeats[ri]
				if len(r.Components) > 0 {
					for ci := range r.Components {
						addNum(r.Components[ci].Value, bits, &numeric, &sum)
					}
				} else {
					addNum(r.Value, bits, &numeric, &sum)
				}
			}
		} else if len(f.Components) > 0 {
			for ci := range f.Components {
				addNum(f.Components[ci].Value, bits, &numeric, &sum)
			}
		} else {
			addNum(f.Value, bits, &numeric, &sum)
		}
	}
	ex.numeric += numeric
	ex.touched += touched
	ex.sum = sum
	return true
}

// frugal: ISS-169  `--extract-checksum [--limit N] FILE...`: per file `go BASENAME numeric:touched:sum_bits errors` of its first N records,
// run sequentially (the Python audit hook run_bench.extract_checksum prints the same string).
func extractChecksumMode(args []string) int {
	limit := -1
	var files []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--limit" && i+1 < len(args) {
			i++
			limit, _ = strconv.Atoi(args[i])
		} else if !strings.HasPrefix(args[i], "-") {
			files = append(files, args[i])
		}
	}
	for _, fn := range files {
		data, err := os.ReadFile(fn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "cannot read file")
			return 1
		}
		var ex extractSum
		var c checks
		errs := 0
		for k, r := range splitRecords(data) {
			if limit >= 0 && k >= limit {
				break
			}
			if !processFn(r, true, &c, &ex) {
				errs++
			}
		}
		fmt.Printf("%s %s %d:%d:%016x %d\n", ckTag, filepath.Base(fn), ex.numeric, ex.touched, math.Float64bits(ex.sum), errs)
	}
	return 0
}

func peakRSS() int64 {
	fh, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "VmHWM:") {
			f := strings.Fields(sc.Text())
			v, _ := strconv.ParseInt(f[1], 10, 64)
			return v
		}
	}
	return 0
}

func cpuModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "model name") {
			if i := strings.Index(l, ":"); i >= 0 {
				return strings.TrimSpace(l[i+1:])
			}
		}
	}
	return "unknown"
}

func osName() string {
	b, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "Linux"
	}
	return "Linux " + strings.TrimSpace(string(b))
}

type pass struct {
	secs  float64
	lat   []float64
	c     checks
	errs  int64
	msgs  int
	bytes int64
	T     int
	cut   bool
	ep    [][4]int
}

func segCount(b []byte) int {
	n := 0
	for _, s := range bytes.FieldsFunc(b, func(r rune) bool { return r == '\r' || r == '\n' }) {
		if len(s) > 0 {
			n++
		}
	}
	return n
}

func main() {
	var task, out string
	var files []string
	var listPath string
	minPasses, zeroPasses := 3, 1 // --min-passes N sets both: the early-stop rule is passes >= N and total >= 2 s; at --budget 0 exactly zeroPasses passes (ISS-187)
	budget := math.Inf(1)         // optional --budget SECS: stop after a pass once timed total >= budget
	threads := runtime.NumCPU()
	grp := 1
	args, okLib := selectLib(os.Args[1:])
	if !okLib {
		fmt.Fprintln(os.Stderr, "unknown --lib (known: go-esequiel378-hl7 go-bugs5382-hl7)")
		os.Exit(2)
	}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--records-checksum": // frugal: ISS-168
			if !hasRecords {
				fmt.Fprintln(os.Stderr, "no records task for this --lib")
				os.Exit(2)
			}
			os.Exit(recordsChecksumMode(args[i+1:]))
		case "--extract-checksum": // frugal: ISS-169
			os.Exit(extractChecksumMode(args[i+1:]))
		case "--op-checksum": // frugal: ISS-332
			os.Exit(opChecksumMode(args[i+1:]))
		case "--task":
			i++
			task = args[i]
		case "--out":
			i++
			out = args[i]
		case "--threads":
			i++
			threads, _ = strconv.Atoi(args[i])
		case "--group": // frugal: ISS-189 messages per timed call (batches never span files)
			i++
			grp, _ = strconv.Atoi(args[i])
			if grp < 1 {
				grp = 1
			}
		case "--reuse-parsed": // frugal: ISS-372  accepted, nothing to keep: the tree task parses inside the timer (tree/4, ISS-437) and go-bugs5382 is not given the flag (its lazy node split would time a warm cache)
		case "--min-passes":
			i++
			if n, err := strconv.Atoi(args[i]); err == nil && n >= 1 {
				minPasses, zeroPasses = n, n
			}
		case "--budget":
			i++
			budget, _ = strconv.ParseFloat(args[i], 64)
		case "--corpus-list":
			i++
			listPath = args[i]
		case "--corpus":
			for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				files = append(files, args[i])
			}
		}
	}
	if listPath != "" {
		lb, err := os.ReadFile(listPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "cannot read corpus list")
			os.Exit(1)
		}
		for _, l := range strings.Split(string(lb), "\n") {
			l = strings.TrimRight(l, "\r")
			if l != "" {
				files = append(files, l)
			}
		}
	}
	opK := opNames[task] // frugal: ISS-332  operation task (0: none); parse = tokenize
	if !libOps[opK] {
		opK = 0
	}
	if (task != "tokenize" && task != "parse" && task != "extract" && !(task == "records" && hasRecords) && opK == 0) || out == "" || len(files) == 0 || threads < 1 {
		fmt.Fprintln(os.Stderr, "usage: --task parse|tokenize|extract|records|get|tree|validate|render --corpus FILE... | --corpus-list LISTFILE --out report.json [--threads N]")
		os.Exit(2)
	}
	extract := task == "extract"
	records := task == "records" // frugal: ISS-168 equal-work records task (records.go)
	runtime.GOMAXPROCS(threads)
	debug.SetGCPercent(100)
	version := libVersion + " " + runtime.Version()
	mach := machine{cpuModel(), runtime.NumCPU(), osName()}
	var rows []row
	// Untimed prefix checks: first records in file order until 100 records or >= 1 MiB of record bytes (SPEC.md).
	var pre checks
	var preRec recSum
	{
		var pex extractSum
		left := 100
		pbytes := 0
		for _, fn := range files {
			if left <= 0 {
				break
			}
			data, err := os.ReadFile(fn)
			if err != nil {
				fmt.Fprintln(os.Stderr, "cannot read corpus file")
				os.Exit(1)
			}
			for _, r := range splitRecords(data) {
				if left <= 0 {
					break
				}
				if records {
					if processRecords(r, &preRec) { // the counts are of accepted records only (as the passes)
						lexCounts(r, &pre)
					}
				} else if opK != 0 { // frugal: ISS-332  untimed parse + operation; lexical counts of an accepted record
					var s opSum
					if runOp(r, opK, &s) {
						opCheckLexical(r, &pre)
					}
				} else {
					if processFn(r, extract, &pre, &pex) {
						rawValues(r, &pre) // frugal: ISS-169 ISS-173  untimed, as in the passes
					}
				}
				left--
				pbytes += len(r)
				if pbytes >= 1048576 {
					left = 0
				}
			}
		}
	}
	nW := threads
	if nW > len(files) {
		nW = len(files)
	}
	var nextFile int64
	var cutFlag, anyDone int32
	var deadline time.Time // per-pass wall deadline (pass start + budget); zero = unlimited
	expired := func() bool {
		return !deadline.IsZero() && atomic.LoadInt32(&anyDone) != 0 && time.Now().After(deadline)
	}
	starts := make([]chan bool, nW)
	resCh := make(chan pass, nW)
	for w := 0; w < nW; w++ {
		starts[w] = make(chan bool)
		go func(st chan bool) { // started once per run, reused across passes
			for keep := range st {
				var p pass
				var ex extractSum
				var cs checks
				var rs recSum
				var oks []bool
				var os_ opSum         // frugal: ISS-332 operation sink
				var parsed []opParsed // the call's records parsed untimed
				for atomic.LoadInt32(&cutFlag) == 0 {
					if expired() {
						atomic.StoreInt32(&cutFlag, 1)
						break
					}
					fi := int(atomic.AddInt64(&nextFile, 1)) - 1
					if fi >= len(files) {
						break
					}
					data, err := os.ReadFile(files[fi])
					if err != nil {
						fmt.Fprintln(os.Stderr, "cannot read corpus file")
						os.Exit(1)
					}
					recs := splitRecords(data)
					var dur time.Duration
					for g0 := 0; g0 < len(recs); g0 += grp {
						if atomic.LoadInt32(&cutFlag) != 0 || expired() {
							atomic.StoreInt32(&cutFlag, 1)
							break
						}
						g1 := g0 + grp // frugal: ISS-189 one clock pair per call of grp records; the file's last call takes the remainder
						if g1 > len(recs) {
							g1 = len(recs)
						}
						oks = oks[:0]
						if opK != 0 { // frugal: ISS-332  the library parses the call's records before the clock starts
							parsed = parsed[:0]
							for _, r := range recs[g0:g1] {
								parsed = append(parsed, prepare(r, opK))
							}
						}
						t0 := time.Now()
						if opK != 0 {
							for _, p := range parsed {
								oks = append(oks, p != nil && p.op(opK, &os_))
							}
						}
						for _, r := range recs[g0:g1] {
							if opK != 0 {
								break
							}
							if records {
								oks = append(oks, processRecords(r, &rs))
							} else {
								oks = append(oks, processFn(r, extract, &cs, &ex))
							}
						}
						d := time.Since(t0)
						for k, r := range recs[g0:g1] { // untimed: the equivalence counts of accepted records and the error accounting
							p.bytes += int64(len(r))
							p.msgs++
							if oks[k] {
								if opK != 0 {
									opCheckLexical(r, &cs) // frugal: ISS-332
								} else if records {
									lexCounts(r, &cs) // frugal: ISS-168
								} else {
									rawValues(r, &cs) // frugal: ISS-169 ISS-173
								}
							} else {
								p.errs++
								if keep && len(p.ep) < 20 {
									p.ep = append(p.ep, [4]int{fi, g0 + k, len(r), segCount(r)})
								}
							}
						}
						dur += d
						if keep {
							p.lat = append(p.lat, float64(d.Nanoseconds())/1000.0)
						}
						if atomic.LoadInt32(&anyDone) == 0 {
							atomic.StoreInt32(&anyDone, 1)
						}
					}
					p.secs += dur.Seconds()
					data, recs = nil, nil // release this file before the next one
				}
				_, _ = ex.sum, rs
				atomic.AddUint64(&opSink, os_.a+os_.b)
				clear(parsed)
				p.c = cs
				resCh <- p
			}
		}(starts[w])
	}
	runPass := func(keep bool) pass {
		atomic.StoreInt64(&nextFile, 0)
		atomic.StoreInt32(&cutFlag, 0)
		atomic.StoreInt32(&anyDone, 0)
		if math.IsInf(budget, 1) || budget >= 1e9 || budget <= 0 { // ISS-187: --budget 0 = no time stop
			deadline = time.Time{}
		} else {
			deadline = time.Now().Add(time.Duration(budget * float64(time.Second)))
		}
		for _, s := range starts {
			s <- keep
		}
		var tot pass
		tot.T = nW
		for w := 0; w < nW; w++ {
			r := <-resCh
			if r.secs > tot.secs {
				tot.secs = r.secs
			}
			tot.c.Segments += r.c.Segments
			tot.c.Obx += r.c.Obx
			tot.c.Values += r.c.Values
			tot.errs += r.errs
			tot.ep = append(tot.ep, r.ep...)
			tot.msgs += r.msgs
			tot.bytes += r.bytes
			tot.lat = append(tot.lat, r.lat...)
		}
		tot.cut = atomic.LoadInt32(&cutFlag) != 0
		return tot
	}
	cls := files[0]
	if listPath != "" {
		cls = listPath
	}
	cls = strings.TrimSuffix(filepath.Base(cls), filepath.Ext(cls))
	runPass(false)
	var passes []pass
	total := 0.0
	loopT0 := time.Now() // wall cap (SPEC.md Operation tasks)
	subset := false
	for {
		p := runPass(true)
		total += p.secs
		passes = append(passes, p)
		if p.cut {
			subset = true
			break
		}
		if (budget <= 0 && len(passes) >= zeroPasses) || (budget > 0 && (total >= budget || (len(passes) >= minPasses && (total >= 2.0 || time.Since(loopT0).Seconds() >= math.Max(budget, 2.0)*3)))) { // frugal: ISS-373
			break
		}
	}
	idx := make([]int, len(passes))
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return passes[idx[a]].secs < passes[idx[b]].secs })
	ep := passes[0].ep
	sort.Slice(ep, func(a, b int) bool {
		if ep[a][0] != ep[b][0] {
			return ep[a][0] < ep[b][0]
		}
		return ep[a][1] < ep[b][1]
	})
	if len(ep) > 20 {
		ep = ep[:20]
	}
	m := passes[idx[len(idx)/2]]
	if m.errs == 0 {
		ep = nil
	}
	sort.Float64s(m.lat)
	pct := func(q float64) float64 {
		if len(m.lat) == 0 {
			return 0
		}
		i := int(q * float64(len(m.lat)))
		if i >= len(m.lat) {
			i = len(m.lat) - 1
		}
		return m.lat[i]
	}
	var mc, pc any = m.c, pre
	var rck *recCk
	if records { // frugal: ISS-168 `values` is not defined for records; the checksum strings of the prefix and (uncut pass) the whole stream, untimed
		mc, pc = checksRec{m.c.Segments, m.c.Obx}, checksRec{pre.Segments, pre.Obx}
		ps := preRec.String()
		rck = &recCk{Prefix: &ps}
		if !subset {
			var full recSum
			for _, fn := range files {
				data, err := os.ReadFile(fn)
				if err != nil {
					fmt.Fprintln(os.Stderr, "cannot read corpus file")
					os.Exit(1)
				}
				for _, r := range splitRecords(data) {
					processRecords(r, &full)
				}
			}
			fs := full.String()
			rck.Full = &fs
		}
	}
	rows = append(rows, row{"hl7bench/1", contestant, version, task, cls, m.msgs, m.bytes, len(passes), m.secs,
		float64(m.msgs) / m.secs, float64(m.bytes) / 1e6 / m.secs, pct(0.5), pct(0.99), peakRSS(), m.T, m.errs, mc, pc, mach, subset, ep, rck, grp})
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", " ")
	enc.Encode(rows)
	if err := os.WriteFile(out, buf.Bytes(), 0o644); err != nil {
		os.Exit(1)
	}
}
