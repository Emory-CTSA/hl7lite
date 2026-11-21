package main

// frugal: ISS-314, ISS-317  --lib go-bugs5382-hl7: github.com/Bugs5382/go-hl7 v1.1.1 (client/builder), built with the pinned go1.26
// toolchain (eval/benches/third_party/go1.26.11, GOTOOLCHAIN=local; module copies eval/benches/third_party/bugs5382-go-hl7 and x-text via replace).
// builder.NewMessage parses the text: it must start with MSH, holds exactly one MSH, splits segments on \r when the text has one (else \n)
// and drops blank segments. The tree is lazy: children are split on first access, Raw() is the text as sent (no unescape). tokenize =
// NewMessage + counting the segments (and OBX) through the library; extract walks fields/repetitions/components through the tree.
// Field numbering through ToArray(): child 0 is the segment name; MSH-n = child n-1 (MSH-1 is the separator itself), other segments
// field n = child n. A library panic is a parse error (recovered); the accumulators change only for a completed message.

import (
	"strings"

	"github.com/Bugs5382/go-hl7/client/builder"
)

const bugsVersion = "Bugs5382/go-hl7 v1.1.1"

func bugsField(seg builder.HL7Node, name string, n int) string {
	ch := seg.ToArray()
	k := n
	if name == "MSH" {
		k = n - 1
	}
	if k <= 0 || k >= len(ch) || ch[k] == nil {
		return ""
	}
	return ch[k].Raw()
}

func processBugs(rec []byte, extract bool, c *checks, ex *extractSum) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	msg, err := builder.NewMessage(builder.MessageOptions{Text: string(rec)})
	if err != nil {
		return false
	}
	segs := msg.ToArray()
	var nseg, nobx int64
	var numeric, touched uint64
	sum := ex.sum
	wave := false
	if extract {
		var msh9, obr4 string
		var gotM, gotO bool
		for _, s := range segs {
			nm := s.Name()
			if nm == "MSH" && !gotM {
				gotM, msh9 = true, bugsField(s, nm, 9)
			} else if nm == "OBR" && !gotO {
				gotO, obr4 = true, bugsField(s, nm, 4)
			}
		}
		wave = (msh9 == "ORU^R01" || strings.HasPrefix(msh9, "ORU^R01^")) && strings.HasPrefix(obr4, "69121^MDC_OBS_WAVE_")
	}
	for _, s := range segs {
		nseg++
		nm := s.Name()
		if extract && (nm == "PID" || nm == "PV1" || nm == "OBR") {
			for k, f := range s.ToArray() {
				if k > 0 && f != nil {
					touched += uint64(len(f.Raw()))
				}
			}
		}
		if nm != "OBX" {
			continue
		}
		nobx++
		if !extract {
			continue // ISS-173: tokenize does no value work
		}
		ch := s.ToArray()
		if len(ch) <= 5 || ch[5] == nil || ch[5].Raw() == "" {
			continue
		}
		bits := 64 // extract/5: OBX-2 NM -> double, NA -> float32 in the waveform class (double otherwise), other OBX-2 adds nothing
		switch bugsField(s, nm, 2) {
		case "NM":
		case "NA":
			if wave {
				bits = 32
			}
		default:
			continue
		}
		for _, r := range ch[5].ToArray() {
			comps := r.ToArray()
			if len(comps) == 0 {
				addNum(r.Raw(), bits, &numeric, &sum)
				continue
			}
			for _, cp := range comps {
				addNum(cp.Raw(), bits, &numeric, &sum)
			}
		}
	}
	c.Segments += nseg
	c.Obx += nobx
	ex.numeric += numeric
	ex.touched += touched
	ex.sum = sum
	return true
}

// frugal: ISS-332  operation tasks: get through the library's path Get (the last OBX through Get("OBX")'s SegmentList, its occurrence n
// counted at parse), tree = its lazy node tree visited down to the SubComponent leaves (Raw: the text as sent), render = String() (the
// unmodified message's stored text: segments joined by its newline, LF for LF input). validate is unsupported (the library checks builder
// MessageHeader specs only, not a parsed message). Splitting nodes is lazy, so the first access inside the timer pays for it; a library
// panic in an operation is one error.
type bugsParsed struct {
	m    *builder.Message
	nObx int
}

func prepBugs(rec []byte) (p opParsed) {
	defer func() {
		if recover() != nil {
			p = nil
		}
	}()
	m, err := builder.NewMessage(builder.MessageOptions{Text: string(rec)})
	if err != nil {
		return nil
	}
	return bugsParsed{m, m.TotalSegment("OBX")}
}

// treeRawBugs (frugal: ISS-437, tree/4): NewMessage (the parse, with the []byte->string copy) + the visit of its lazy tree, timed together; false = parse error.
func treeRawBugs(rec []byte, s *opSum) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	m, err := builder.NewMessage(builder.MessageOptions{Text: string(rec)})
	if err != nil {
		return false
	}
	return bugsParsed{m, 0}.op(opTree, s)
}

// bugsRaw: the raw length of a Get result (0 for the library's EmptyNode, whose Raw panics).
func bugsRaw(n builder.HL7Node) int {
	if _, e := n.(*builder.EmptyNode); e || n == nil {
		return 0
	}
	return len(n.Raw())
}

var bugsPaths = [...]string{"MSH.10", "PID.3.1", "PID.5.1", "PV1.3", "OBR.4.1"}

func (p bugsParsed) op(k int, s *opSum) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	switch k {
	case opGet:
		for _, q := range bugsPaths {
			s.read(bugsRaw(p.m.Get(q)))
		}
		if l, isList := p.m.Get("OBX").(*builder.SegmentList); isList && p.nObx > 0 {
			s.read(bugsRaw(l.Segments()[p.nObx-1].Read([]string{"5"})))
		}
	case opTree:
		for _, sg := range p.m.ToArray() {
			start := 1 // child 0: the segment name
			if sg.Name() == "MSH" {
				start = 2 // and MSH-2 (MSH-1 is no child)
			}
			for fi, f := range sg.ToArray() {
				if fi < start {
					continue
				}
				for _, r := range f.ToArray() {
					for _, c := range r.ToArray() {
						for _, x := range c.ToArray() {
							s.leaf(len(x.Raw()))
						}
					}
				}
			}
		}
	case opRender:
		s.rendered(p.m.String())
	default:
		return false
	}
	return true
}
