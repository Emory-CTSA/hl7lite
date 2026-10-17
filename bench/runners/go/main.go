// hl7bench/1 runner for Go: github.com/esequiel378/hl7 (generic schema-less parser).
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/esequiel378/hl7"
)

const contestant = "go-esequiel378-hl7"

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
	Schema     string  `json:"schema"`
	Contestant string  `json:"contestant"`
	Version    string  `json:"version"`
	Task       string  `json:"task"`
	Class      string  `json:"class"`
	Messages   int     `json:"messages"`
	Bytes      int64   `json:"bytes"`
	Passes     int     `json:"passes"`
	Seconds    float64 `json:"seconds"`
	MsgsPerS   float64 `json:"msgs_per_s"`
	MBPerS     float64 `json:"mb_per_s"`
	P50us      float64 `json:"p50_us"`
	P99us      float64 `json:"p99_us"`
	PeakRSSKB  int64   `json:"peak_rss_kb"`
	Threads    int     `json:"threads"`
	Errors     int64   `json:"errors"`
	Checks     checks  `json:"checks"`
	Machine    machine `json:"machine"`
}

func splitRecords(d []byte) [][]byte {
	var v [][]byte
	n, start, i := len(d), 0, 0
	for i < n {
		sep := 0
		if d[i] == '\n' && i+1 < n && d[i+1] == '\n' {
			sep = 2
		} else if d[i] == '\r' && i+3 < n && d[i+1] == '\n' && d[i+2] == '\r' && d[i+3] == '\n' {
			sep = 4
		}
		if sep > 0 {
			if i > start {
				v = append(v, d[start:i])
			}
			i += sep
			for i < n && (d[i] == '\n' || d[i] == '\r') {
				i++
			}
			start = i
		} else {
			i++
		}
	}
	if n > start {
		v = append(v, d[start:])
	}
	return v
}

var sink float64

func parseNum(s string, acc *float64) {
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		*acc += f
	}
}

// process parses one record and updates checks; returns false on parse error.
func process(rec []byte, extract bool, c *checks, acc *float64) bool {
	msg, err := hl7.ParseGeneric(rec)
	if err != nil {
		return false
	}
	c.Segments += int64(len(msg.Segments))
	for si := range msg.Segments {
		s := &msg.Segments[si]
		isx := extract && (s.Name == "PID" || s.Name == "PV1" || s.Name == "OBR")
		if isx {
			for fi := range s.Fields {
				f := &s.Fields[fi]
				*acc += float64(len(f.Value))
				for _, r := range f.Repeats {
					*acc += float64(len(r.Value))
				}
				*acc += float64(len(f.Components))
			}
		}
		if s.Name != "OBX" {
			continue
		}
		c.Obx++
		if len(s.Fields) < 5 || s.Fields[4].Index != 5 {
			continue
		}
		f := &s.Fields[4]
		if f.Value == "" {
			continue
		}
		vtype := ""
		if len(s.Fields) > 1 {
			vtype = s.Fields[1].Value
		}
		if len(f.Repeats) > 0 {
			c.Values += int64(len(f.Repeats))
		} else {
			c.Values++
		}
		if extract {
			one := func(val string, comps []hl7.GenericComponent) {
				switch vtype {
				case "NM":
					parseNum(val, acc)
				case "NA":
					if len(comps) > 0 {
						for _, x := range comps {
							parseNum(x.Value, acc)
						}
					} else {
						parseNum(val, acc)
					}
				default:
					*acc += float64(len(val))
				}
			}
			if len(f.Repeats) > 0 {
				for _, r := range f.Repeats {
					one(r.Value, r.Components)
				}
			} else {
				one(f.Value, f.Components)
			}
		}
	}
	return true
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
	secs float64
	lat  []float64
	c    checks
	errs int64
}

func main() {
	var task, out string
	var files []string
	threads := runtime.NumCPU()
	args := os.Args[1:]
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--task":
			i++
			task = args[i]
		case "--out":
			i++
			out = args[i]
		case "--threads":
			i++
			threads, _ = strconv.Atoi(args[i])
		case "--corpus":
			for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				files = append(files, args[i])
			}
		}
	}
	if (task != "tokenize" && task != "extract") || out == "" || len(files) == 0 || threads < 1 {
		fmt.Fprintln(os.Stderr, "usage: --task tokenize|extract --corpus FILE... --out report.json [--threads N]")
		os.Exit(2)
	}
	extract := task == "extract"
	runtime.GOMAXPROCS(threads)
	debug.SetGCPercent(100)
	version := "esequiel378/hl7 v0.1.0 " + runtime.Version()
	mach := machine{cpuModel(), runtime.NumCPU(), osName()}
	var rows []row
	for _, fn := range files {
		data, err := os.ReadFile(fn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "cannot read corpus file")
			os.Exit(1)
		}
		recs := splitRecords(data)
		var nbytes int64
		for _, r := range recs {
			nbytes += int64(len(r))
		}
		cls := strings.TrimSuffix(filepath.Base(fn), filepath.Ext(fn))
		T := threads
		if T > len(recs) {
			T = len(recs)
		}
		if T < 1 {
			T = 1
		}
		runPass := func(keep bool) pass {
			var p pass
			lats := make([][]float64, T)
			cs := make([]checks, T)
			es := make([]int64, T)
			var wg sync.WaitGroup
			s0 := time.Now()
			for t := 0; t < T; t++ {
				wg.Add(1)
				go func(t int) {
					defer wg.Done()
					lo, hi := len(recs)*t/T, len(recs)*(t+1)/T
					if keep {
						lats[t] = make([]float64, 0, hi-lo)
					}
					var acc float64
					for k := lo; k < hi; k++ {
						t0 := time.Now()
						if !process(recs[k], extract, &cs[t], &acc) {
							es[t]++
						}
						if keep {
							lats[t] = append(lats[t], float64(time.Since(t0).Nanoseconds())/1000.0)
						}
					}
					_ = acc
				}(t)
			}
			wg.Wait()
			p.secs = time.Since(s0).Seconds()
			for t := 0; t < T; t++ {
				p.c.Segments += cs[t].Segments
				p.c.Obx += cs[t].Obx
				p.c.Values += cs[t].Values
				p.errs += es[t]
				p.lat = append(p.lat, lats[t]...)
			}
			return p
		}
		runPass(false)
		var passes []pass
		total := 0.0
		for total < 2.0 || len(passes) < 3 {
			p := runPass(true)
			total += p.secs
			passes = append(passes, p)
		}
		idx := make([]int, len(passes))
		for i := range idx {
			idx[i] = i
		}
		sort.Slice(idx, func(a, b int) bool { return passes[idx[a]].secs < passes[idx[b]].secs })
		m := passes[idx[len(idx)/2]]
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
		rows = append(rows, row{"hl7bench/1", contestant, version, task, cls, len(recs), nbytes, len(passes), m.secs,
			float64(len(recs)) / m.secs, float64(nbytes) / 1e6 / m.secs, pct(0.5), pct(0.99), peakRSS(), T, m.errs, m.c, mach})
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", " ")
	enc.Encode(rows)
	if err := os.WriteFile(out, buf.Bytes(), 0o644); err != nil {
		os.Exit(1)
	}
}
