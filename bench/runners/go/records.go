// Equal-work `records` task for the Go runner (ISS-168; definition: bench/records.py docstring, bench/SPEC.md).
// The epoch routine, number rule and checksum are re-implementations of bench/records.py, validated against
// bench/records_golden.json by tests/test_bench_records_runners.py (`hl7bench-go --epoch-ns FILE`).
package main

import (
	"bufio"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"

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

// frugal: ISS-168
// epochParts: HL7 timestamp text -> UTC epoch ns as secs*1e9+frac (grammar: bench/records.py). The text is cut at the first '^' or '~'.
func epochParts(t string) (secs, frac int64, ok bool) {
	if k := strings.IndexAny(t, "^~"); k >= 0 {
		t = t[:k]
	}
	n := len(t)
	dig := func(i int) bool { return i < n && t[i] >= '0' && t[i] <= '9' }
	nd := 0
	for dig(nd) {
		nd++
	}
	if nd != 4 && nd != 6 && nd != 8 && nd != 10 && nd != 12 && nd != 14 {
		return 0, 0, false
	}
	two := func(i int) int { return int(t[i]-'0')*10 + int(t[i+1]-'0') }
	y := int(t[0]-'0')*1000 + int(t[1]-'0')*100 + int(t[2]-'0')*10 + int(t[3]-'0')
	mo, d, hh, mi, ss := 1, 1, 0, 0, 0
	if nd >= 6 {
		mo = two(4)
	}
	if nd >= 8 {
		d = two(6)
	}
	if nd >= 10 {
		hh = two(8)
	}
	if nd >= 12 {
		mi = two(10)
	}
	if nd >= 14 {
		ss = two(12)
	}
	p := nd
	var ns int64
	if p < n && t[p] == '.' { // the fraction only follows the 14-digit form
		if nd != 14 {
			return 0, 0, false
		}
		p++
		q := p
		for dig(q) {
			q++
		}
		k := q - p
		if k < 1 || k > 9 {
			return 0, 0, false
		}
		for j := 0; j < 9; j++ {
			ns *= 10
			if j < k {
				ns += int64(t[p+j] - '0')
			}
		}
		p = q
	}
	var off int64
	if p < n {
		if (t[p] != '+' && t[p] != '-') || n-p != 5 || !dig(p+1) || !dig(p+2) || !dig(p+3) || !dig(p+4) {
			return 0, 0, false
		}
		oh, om := two(p+1), two(p+3)
		if oh > 23 || om > 59 {
			return 0, 0, false
		}
		off = int64(oh*3600 + om*60)
		if t[p] == '-' {
			off = -off
		}
	}
	dim := [12]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	leap := y%4 == 0 && (y%100 != 0 || y%400 == 0)
	if y < 1 || mo < 1 || mo > 12 || hh > 23 || mi > 59 || ss > 59 {
		return 0, 0, false
	}
	md := dim[mo-1]
	if mo == 2 && leap {
		md++
	}
	if d < 1 || d > md {
		return 0, 0, false
	}
	y2 := int64(y)
	if mo <= 2 {
		y2--
	}
	era := y2 / 400
	yoe := y2 - 400*era
	m3 := mo + 9
	if mo > 2 {
		m3 = mo - 3
	}
	doy := int64((153*m3+2)/5 + d - 1)
	days := 146097*era + 365*yoe + yoe/4 - yoe/100 + doy - 719468
	return days*86400 + int64(hh*3600+mi*60+ss) - off, ns, true
}

// frugal: ISS-168  epochWrap: the epoch ns modulo 2^64 (what the checksum sums); ok=false is null
func epochWrap(t string) (uint64, bool) {
	s, f, ok := epochParts(t)
	if !ok {
		return 0, false
	}
	return uint64(s)*1000000000 + uint64(f), true
}

// epochText is the exact decimal epoch ns (golden test), or "null".
func epochText(t string) string {
	s, f, ok := epochParts(t)
	if !ok {
		return "null"
	}
	v := new(big.Int).Mul(big.NewInt(s), big.NewInt(1000000000))
	return v.Add(v, big.NewInt(f)).String()
}

// frugal: ISS-168
// number: the value rule [+-]? (digits+ ("." digits*)? | "." digits+), ASCII digits, correctly rounded IEEE double.
func number(t string) (float64, bool) {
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

// frugal: ISS-168  `--epoch-ns FILE`: one timestamp text per line -> exact epoch ns or null (golden-table test).
func epochMode(path string) int {
	fh, err := os.Open(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot open file")
		return 1
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		fmt.Println(epochText(sc.Text()))
	}
	return 0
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
