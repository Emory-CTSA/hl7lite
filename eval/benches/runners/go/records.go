// Equal-work `records` task for the Go runner (ISS-168; definition: eval/benches/records.py docstring, eval/benches/SPEC.md).
// The timestamp is read with Go's time package (ISS-194); the number rule and checksum re-implement eval/benches/records.py.
package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/esequiel378/hl7"
)

// recSum is the checksum of the accepted messages (message order); epoch is summed modulo 2^64 by uint64 wrap-around.
type recSum struct {
	messages, rows, epoch, strLen uint64
	num                           float64
}

func (c *recSum) String() string {
	return fmt.Sprintf("%d:%d:%016x:%d:%d", c.messages, c.rows, math.Float64bits(c.num), c.epoch, c.strLen)
}

type recCk struct {
	Prefix *string `json:"prefix"`
	Full   *string `json:"full"`
}

// checksRec is the `checks` object of a records row: `values` is not defined for the task, so it is left out.
type checksRec struct {
	Segments int64 `json:"segments"`
	Obx      int64 `json:"obx"`
}

// frugal: ISS-168, ISS-194
// epochWrap: the UTC epoch ns of an explicit-offset timestamp (YYYYMMDDHHMMSS[.F]+/-HHMM) by Go's own time package; ok=false is null.
// time.Parse reads fractional seconds after the seconds field without a layout element. The value is summed modulo 2^64.
func epochWrap(t string) (uint64, bool) {
	tm, err := time.Parse("20060102150405-0700", t)
	if err != nil {
		return 0, false
	}
	return uint64(tm.UnixNano()), true
}

// frugal: ISS-168
// number: the value rule [+-]? (digits+ ("." digits*)? | "." digits+), ASCII digits, correctly rounded IEEE double.
func number(t string) (float64, bool) { return numberBits(t, 64) }

// numberBits is number with the conversion type of extract/5: bits 32 parses to a float32 (float32(strconv.ParseFloat(t, 32))) which
// widens to the returned double, 64 to a double.
func numberBits(t string, bits int) (float64, bool) {
	i, n := 0, len(t)
	if i < n && (t[i] == '+' || t[i] == '-') {
		i++
	}
	a, b := 0, 0
	for i < n && t[i] >= '0' && t[i] <= '9' {
		i++
		a++
	}
	if i < n && t[i] == '.' {
		i++
		for i < n && t[i] >= '0' && t[i] <= '9' {
			i++
			b++
		}
		if a == 0 && b == 0 {
			return 0, false
		}
	} else if a == 0 {
		return 0, false
	}
	if i != n {
		return 0, false
	}
	if bits == 32 {
		f, _ := strconv.ParseFloat(t, 32) // frugal: ISS-206  out of float32 range gives +-Inf
		return float64(float32(f)), true
	}
	f, _ := strconv.ParseFloat(t, 64) // out of range gives +-Inf, as Python's float()
	return f, true
}

// fld is the raw text of field n (1-based, HL7 numbering) of a generic segment, "" when the segment is shorter.
func fld(s *hl7.GenericSegment, n int) string {
	if n <= len(s.Fields) {
		return s.Fields[n-1].Value
	}
	return ""
}

// frugal: ISS-168
// processRecords parses one message with esequiel378/hl7 (ParseGeneric) and accumulates its record into cs. Raw field text is
// GenericField.Value (the library keeps it as written); PID-3's first component comes from the library's own split (first
// repetition's first component). A message that fails to parse, has an empty MSH-10 or MSH-12 or an MSH-7 that is not a timestamp adds nothing.
func processRecords(rec []byte, cs *recSum) bool {
	msg, err := hl7.ParseGeneric(rec)
	if err != nil {
		return false
	}
	var cid, ts7, ver, bed, pid3 string
	var msh, pv1, pid bool
	var rows, n, e uint64
	acc := cs.num
	for si := range msg.Segments {
		s := &msg.Segments[si]
		switch s.Name {
		case "OBX":
			rows++
			t3, t4, t5, t6, t11, t14 := fld(s, 3), fld(s, 4), fld(s, 5), fld(s, 6), fld(s, 11), fld(s, 14)
			n += uint64(len(t3) + len(t4) + len(t6) + len(t11))
			if d, ok := number(t5); ok {
				acc += d
			} else {
				n += uint64(len(t5))
			}
			if v, ok := epochWrap(t14); ok {
				e += v
			}
		case "MSH":
			if !msh {
				msh = true
				cid, ts7, ver = fld(s, 10), fld(s, 7), fld(s, 12)
			}
		case "PV1":
			if !pv1 {
				pv1 = true
				bed = fld(s, 3)
			}
		case "PID":
			if !pid {
				pid = true
				if len(s.Fields) >= 3 {
					f := &s.Fields[2]
					if len(f.Repeats) > 0 {
						r := &f.Repeats[0]
						if len(r.Components) > 0 {
							pid3 = r.Components[0].Value
						} else {
							pid3 = r.Value
						}
					} else if len(f.Components) > 0 {
						pid3 = f.Components[0].Value
					} else {
						pid3 = f.Value
					}
				}
			}
		}
	}
	if !msh || cid == "" || ver == "" {
		return false
	}
	v7, ok := epochWrap(ts7)
	if !ok {
		return false
	}
	cs.num = acc
	cs.messages++
	cs.rows += rows
	cs.epoch += e + v7
	cs.strLen += n + uint64(len(cid)+len(bed)+len(pid3))
	return true
}

// lexCounts adds the lexical (segments, obx) of one raw record (SPEC.md equivalence checks; every record, accepted or not).
func lexCounts(rec []byte, c *checks) {
	n := len(rec)
	for i := 0; i < n; {
		j := i
		for j < n && rec[j] != '\r' && rec[j] != '\n' {
			j++
		}
		if j > i {
			c.Segments++
			if j-i >= 4 && string(rec[i:i+4]) == "OBX|" {
				c.Obx++
			}
		}
		i = j + 1
	}
}

// frugal: ISS-168  `--records-checksum [--limit N] FILE...`: per file `BASENAME checksum errors` of its first N records.
func recordsChecksumMode(args []string) int {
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
		var cs recSum
		errs := 0
		for k, r := range splitRecords(data) {
			if limit >= 0 && k >= limit {
				break
			}
			if !processRecords(r, &cs) {
				errs++
			}
		}
		fmt.Println("go", filepath.Base(fn), cs.String(), errs)
	}
	return 0
}
