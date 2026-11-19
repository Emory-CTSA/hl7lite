#!/usr/bin/env bash
# frugal: ISS-273  per-function code hash of a static or shared library: one line per function symbol, "<hash> <demangled name>".
# The hash covers `objdump -d -r --no-show-raw-insn` of the symbol with layout noise stripped: instruction addresses, absolute
# branch targets, renumbered local labels, section offsets of relocations, and jumps into the function's cold part (a target past
# its last instruction, placed by whatever precedes it). Compare two builds: diff <(eval/perf/symhash.sh a.a) <(eval/perf/symhash.sh b.a).
# Relocations (-r) keep the call/data targets of a static library's objects in the hash. A symbol emitted in several objects
# (inline, template) prints once per distinct body.
set -euo pipefail
lib=${1:?usage: eval/perf/symhash.sh LIBRARY}
objdump -d -r -C --no-show-raw-insn "$lib" | python3 -I -c '
import hashlib, re, sys
head = re.compile(r"^([0-9a-f]+) <(.*)>:$")
addr = re.compile(r"^\s*([0-9a-f]+):\s*")
target = re.compile(r"\b[0-9a-f]+ <(.*?)(?:\+0x([0-9a-f]+))?>")   # objdump names an unrelocated operand after whatever sits there
local = re.compile(r"(\.L[A-Za-z_]*)[0-9]+|(\.(?:text|rodata|data|bss)[\w.]*)[+-]0x[0-9a-f]+")   # renumbered labels, section offsets
out, name, start, body = set(), None, 0, []
def flush():
    if name is None:
        return
    end = max((a for a, _ in body if a is not None), default=start) - start
    def tgt(t):
        if t.group(1) != name:
            return "<?>"
        off = int(t.group(2) or "0", 16)
        return "<.+%x>" % off if off <= end else "<cold>"
    text = "\n".join(target.sub(tgt, s) for _, s in body)
    out.add(hashlib.sha1(text.encode()).hexdigest()[:16] + " " + name)
for line in sys.stdin:
    line = line.rstrip("\n")
    m = head.match(line)
    if m:
        flush(); start, name, body = int(m.group(1), 16), m.group(2), []
    elif name is not None and line and not line.startswith(("Disassembly of", "In archive")) and "file format" not in line:
        a = addr.match(line)
        reloc = "R_" in line[:40] and a is not None and line.lstrip()[len(a.group(1)) + 1:].lstrip().startswith("R_")
        at = int(a.group(1), 16) if a and not reloc else None
        body.append((at, local.sub(lambda t: t.group(1) or t.group(2), addr.sub("", line))))
flush()
print("\n".join(sorted(out, key=lambda s: (s[17:], s))))
'
