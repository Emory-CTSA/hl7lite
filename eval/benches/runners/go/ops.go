package main

// frugal: ISS-332  the operation tasks of eval/benches/SPEC.md "Operation tasks" (DES-054), same shape as the Rust runner (lib.rs Op/OpSum/Parsed):
// the library parses the call's records untimed (prepFn), then one clock pair around the operation on all of them. parse = tokenize.
// esequiel378/hl7: tree only. ParseGeneric's GenericMessage is the tree (tree_in_parse: parse + visit timed, treeRaw); it stops at components, so the
// visit splits a component on the subcomponent separator (tree_component_leaves). No path get (struct-tag / schema mapping only), no
// validation, and Marshal serializes hl7-tagged structs only (not a GenericMessage): get, validate, render unsupported.

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/esequiel378/hl7"
)

// operation kinds; opNames maps a task name to one
const (
	opGet = iota + 1
	opTree
	opValidate
	opRender
)

var opNames = map[string]int{"get": opGet, "tree": opTree, "validate": opValidate, "render": opRender}

// opSum is the timed operation's sink: get (found, raw length), tree (leaves, leaf length), validate (errors, warnings), render (-, length).
// keep (--op-checksum only): render keeps its output in last for the untimed round-trip comparison.
type opSum struct {
	a, b uint64
	keep bool
	last string
}

// read: one get read, found when non-empty; leaf: one tree leaf, counted when non-empty.
func (s *opSum) read(n int) {
	if n > 0 {
		s.a++
		s.b += uint64(n)
	}
}
func (s *opSum) leaf(n int) { s.read(n) }
func (s *opSum) rendered(out string) {
	s.b += uint64(len(out))
	if s.keep {
		s.last = out
	}
}

// opParsed is a message the library parsed (untimed); op returns false when the operation failed (one error).
type opParsed interface {
	op(k int, s *opSum) bool
}

// prepFn is the library's parse for the operation tasks (nil = parse error); libOps the operations it runs (manifest `tasks`).
// treeRaw (owner 2026-11-17): a library whose tree is its parse result times parse + visit in one call (false = parse error);
// nil = the tree is the visit of the untimed prepFn parse (go-bugs5382's lazy node tree).
var (
	prepFn  = prepEseq
	libOps  = map[int]bool{opTree: true}
	treeRaw = treeRawEseq
)

// rawTree carries the record itself: the timed call parses it.
type rawTree []byte

func (r rawTree) op(k int, s *opSum) bool { return k == opTree && treeRaw(r, s) }

// prepare is the untimed preparation of one record for operation k: the library's parse, or the raw text for a treeRaw tree.
func prepare(r []byte, k int) opParsed {
	if k == opTree && treeRaw != nil {
		return rawTree(r)
	}
	return prepFn(r)
}

// treeRawEseq: ParseGeneric (the tree) + the visit, timed together.
func treeRawEseq(r []byte, s *opSum) bool {
	m, err := hl7.ParseGeneric(r)
	if err != nil {
		return false
	}
	return eseqParsed{m}.op(opTree, s)
}

type eseqParsed struct{ m *hl7.GenericMessage }

func prepEseq(rec []byte) opParsed {
	m, err := hl7.ParseGeneric(rec)
	if err != nil {
		return nil
	}
	return eseqParsed{m}
}

// subLeaves adds the non-empty pieces of v split on sub (the library's components are the deepest level).
func subLeaves(v string, sub byte, s *opSum) {
	for {
		i := strings.IndexByte(v, sub)
		if i < 0 {
			s.leaf(len(v))
			return
		}
		s.leaf(i)
		v = v[i+1:]
	}
}

func (p eseqParsed) op(k int, s *opSum) bool {
	if k != opTree {
		return false
	}
	sub := byte('&')
	for si := range p.m.Segments {
		sg := &p.m.Segments[si]
		if sg.Name == "MSH" && len(sg.Fields) > 1 && len(sg.Fields[1].Value) > 3 {
			sub = sg.Fields[1].Value[3]
		}
		for fi := range sg.Fields {
			f := &sg.Fields[fi]
			if sg.Name == "MSH" && f.Index <= 2 { // MSH-1, MSH-2: the separators
				continue
			}
			if len(f.Repeats) > 0 {
				for ri := range f.Repeats {
					r := &f.Repeats[ri]
					if len(r.Components) == 0 {
						subLeaves(r.Value, sub, s)
					}
					for ci := range r.Components {
						subLeaves(r.Components[ci].Value, sub, s)
					}
				}
			} else if len(f.Components) > 0 {
				for ci := range f.Components {
					subLeaves(f.Components[ci].Value, sub, s)
				}
			} else {
				subLeaves(f.Value, sub, s)
			}
		}
	}
	return true
}

// opCheckLexical: the row checks of an accepted record of an operation task (segments/obx lexical, values lexical), untimed.
func opCheckLexical(r []byte, c *checks) {
	lexCounts(r, c)
	rawValues(r, c)
}

// runOp parses one record and runs the operation (untimed callers: prefix checks, --op-checksum).
func runOp(r []byte, k int, s *opSum) bool {
	p := prepare(r, k)
	return p != nil && p.op(k, s)
}

// frugal: ISS-332  `--op-checksum TASK [--limit N] FILE...`: per file `TAG BASENAME CHECKSUM ERRORS` (eval/benches/SPEC.md "Operation tasks").
func opChecksumMode(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "--op-checksum: TASK missing")
		return 2
	}
	task := args[0]
	if task == "tokenize" {
		task = "parse"
	}
	k := opNames[task]
	if task != "parse" && !libOps[k] {
		fmt.Fprintln(os.Stderr, "--op-checksum: task not run by this library")
		return 2
	}
	limit := -1
	var files []string
	for i := 1; i < len(args); i++ {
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
		var c checks
		var ex extractSum
		s := opSum{keep: true}
		var errs, exact uint64
		for n, r := range splitRecords(data) {
			if limit >= 0 && n >= limit {
				break
			}
			var ok bool
			if k == 0 {
				if ok = processFn(r, false, &c, &ex); ok {
					rawValues(r, &c)
				}
			} else {
				b0 := s.b
				if ok = runOp(r, k, &s); ok && k == opRender {
					out := strings.TrimRight(s.last, "\r\n")
					want := strings.ReplaceAll(strings.ReplaceAll(string(r), "\r\n", "\r"), "\n", "\r")
					if out == want {
						exact++
					}
					s.b = b0 + uint64(len(out))
				}
			}
			if !ok {
				errs++
			}
		}
		var ck string
		switch k {
		case 0:
			ck = fmt.Sprintf("%d:%d:%d", c.Segments, c.Obx, c.Values)
		case opRender:
			ck = fmt.Sprintf("%d:%d", exact, s.b)
		default:
			ck = fmt.Sprintf("%d:%d", s.a, s.b)
		}
		fmt.Printf("%s %s %s %d\n", ckTag, filepath.Base(fn), ck, errs)
	}
	return 0
}
