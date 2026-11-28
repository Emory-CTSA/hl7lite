"""cabi/src/c_api.cpp is a thin C wrapper: hl7c_* exports plus allowlisted marshaling helpers, no framing or byte logic.

ISS-311, CON-010. Static scan of the source (comments and string literals removed, line splices applied).
"""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
CAPI = ROOT / "cabi" / "src" / "c_api.cpp"
PUBLIC = tuple(p for p in sorted((ROOT / "core").rglob("include")) if p.is_dir()) + (ROOT / "cabi" / "include",)   # public include roots: every core module's include dir (step-10 S5) and cabi's own
C_HEADER = ROOT / "cabi" / "include" / "hl7core" / "cabi" / "hl7core_c.h"

# Non-export functions c_api.cpp may define (names as the lint sees them), each with its reason. Adding one is a review decision.
HELPER_ALLOWLIST = {
    "ok": "builds the HL7C_OK status",
    "err": "builds an error status",
    "create": "new hl7c_batch from a kind, mapping exceptions to status codes",
    "resolve": "maps (col, child) handles to a Column with range checks",
    "make_extractor": "builds the hl7c_parse_plan_extractor handle from site JSON (object wiring, no parsing logic)",
    "pack_tag": "packs a row_segment C string into the core tag integer (marshaling of one argument)",
    "store": "argument checks, one core store_record call, core error kind to HL7C_E_* mapping",
    "build_counters": "copies core counters into the handle's name/value list",
    "fill_outcome": "copies the core Outcome into hl7c_outcome",
    "hl7c_session": "constructor of the session handle struct (forwards to core Session)",
    "isa_status": "ISS-406: HL7C_E_INTERNAL plus text when the CPU lacks the build's ISA (core isa_error)",
    "guard": "ISS-398: runs an entry body, maps std::bad_alloc / any exception to a status or a zero value",
    "guard_fail": "ISS-398: the error value guard returns for a status, void or value entry",
}
# Local headers c_api.cpp may include (the lint scans c_api.cpp only). frugal: REQ-084  adt_store_adapter.hpp: the ADT store adapter
# (owner review 2026-11-28: the marshaling of hl7c_adt_store lives beside batch_internal.hpp, c_api.cpp keeps the entries)
LOCAL_INCLUDES = {"batch_internal.hpp", "adt_store_adapter.hpp"}

FORBIDDEN_CALLS = re.compile(
    r"(?<![\w])(?:memchr|memrchr|memcmp|memmem|strchr|strrchr|strstr|strpbrk|strcspn|strspn|strtok|strcmp|strncmp|"
    r"find|rfind|find_first_of|find_last_of|find_first_not_of|find_last_not_of|find_if|search|count|count_if|"
    r"compare|starts_with|ends_with|equal|mismatch)\s*(?:\(|<|\{)|\b\w*(?:Splitter|splitter)\b")
# a character literal next to a comparison or in a case label: byte compares / scans
CHAR_CMP = re.compile(r"(?:[=!<>]=|<|>|\bcase)\s*'[^']*'|'[^']*'\s*(?:[=!<>]=|<|>)")
FORBIDDEN_TEXT = (
    ("##", "token pasting"),
    ("__has_include", "__has_include"),
)


def strip_source(text, keep_strings=False):
    """Return text with line splices applied, comments blanked, string literal bodies emptied; char literals kept."""
    text = text.replace("\\\r\n", "").replace("\\\n", "")
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            out.append(" ")
        elif c == "R" and text.startswith('R"', i) and not (i and (text[i - 1].isalnum() or text[i - 1] == "_")):
            m = re.compile(r'R"([^(\s]*)\(').match(text, i)
            end = text.find(")" + m.group(1) + '"', m.end()) if m else -1
            if end < 0:
                raise ValueError("unterminated raw string")
            i = end + len(m.group(1)) + 2
            out.append('""')
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[i:j + 1] if keep_strings else '""')
            i = j + 1
        elif c == "'" and not (i and text[i - 1].isalnum() and text[i - 1] not in "uULR"):  # not a digit separator
            j = i + 1
            while j < n and text[j] != "'":
                j += 2 if text[j] == "\\" else 1
            out.append(text[i:j + 1])
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def top_level_functions(code):
    """Names of functions defined outside function bodies, plus 'problems' for scopes the scan cannot classify."""
    funcs, problems, depth_kinds = [], [], []
    start = 0  # start of the current header (text since the last ; { })
    i, n = 0, len(code)
    inside_body = 0
    while i < n:
        c = code[i]
        if c == "{":
            header = code[start:i].strip()
            if inside_body:
                depth_kinds.append("body")
                inside_body += 1
            else:
                kind = _classify(header, funcs, problems)
                depth_kinds.append(kind)
                if kind == "body":
                    inside_body = 1
            start = i + 1
        elif c == "}":
            kind = depth_kinds.pop() if depth_kinds else "?"
            if inside_body:
                inside_body -= 1
            start = i + 1
            if kind == "type" and not inside_body:
                pass
        elif c == ";" and not inside_body:
            start = i + 1
        i += 1
    return funcs, problems


def _classify(header, funcs, problems):
    h = re.sub(r"\s+", " ", header)
    h = re.sub(r"^(?:#.*?\n)+", "", header).strip() if header.startswith("#") else h
    if re.match(r"^(?:namespace\b[\w: ]*|extern\s*\"\")$", h):
        return "scope"
    if re.match(r"^(?:template\s*<.*?>\s*)?(?:struct|class|union|enum)\b[^()=]*$", h):
        return "type"
    if "=" in h.split("(")[0] or h.endswith("="):
        # initializer braces; a lambda here is logic
        if re.search(r"\[[^\]]*\]\s*(?:\(|$)", h):
            problems.append("lambda at namespace scope: " + h[-60:])
        return "init"
    m = re.search(r"([~\w:]+)\s*\(", h)
    if m and h.rstrip().endswith((")", "const", "noexcept", "override")) or (m and ":" in h and ")" in h):
        funcs.append(m.group(1).split("::")[-1])
        return "body"
    problems.append("unclassified scope: " + (h[-60:] or "{"))
    return "init"


def _matching(code, i, open_c, close_c):
    """Index just after the bracket that closes the one at code[i]."""
    depth = 0
    while i < len(code):
        depth += (code[i] == open_c) - (code[i] == close_c)
        i += 1
        if depth == 0:
            return i
    return len(code)


def _uses_guard(code, name):
    """True when every definition of `name` in code has a body containing a guard( call."""
    found = False
    for m in re.finditer(rf"\b{name}\s*\(", code):
        after = _matching(code, m.end() - 1, "(", ")")
        j = after
        while j < len(code) and code[j].isspace():
            j += 1
        if j >= len(code) or code[j] != "{":
            continue  # a call or a declaration
        found = True
        if not re.search(r"\bguard\s*\(", code[j:_matching(code, j, "{", "}")]):
            return False
    return found


def includes(code):
    return re.findall(r'^\s*#\s*include\s*([<"][^>"]+[>"])', code, flags=re.M)


def check(text, exports, allowlist=HELPER_ALLOWLIST, public=None, check_stale=True):
    """List of violations in c_api.cpp source text."""
    code = strip_source(text)
    incs = includes(strip_source(text, keep_strings=True))
    code = re.sub(r"^\s*#\s*include\b.*$", "", code, flags=re.M)
    bad = []
    funcs, problems = top_level_functions(code)
    bad += problems
    for f in funcs:
        if f in exports or f in allowlist:
            continue
        bad.append(f"function not an export or allowlisted helper: {f}")
    for f in funcs:
        if f.startswith("hl7c_") and f not in exports and f not in allowlist:
            bad.append(f"hl7c_ function not declared in hl7core_c.h: {f}")
    for f in funcs:   # ISS-398: no exception crosses the C ABI
        if f in exports and not _uses_guard(code, f):
            bad.append(f"export does not run its body through guard(): {f}")
    if check_stale:
        bad += [f"stale allowlist entry: {a}" for a in allowlist if a not in funcs]
    for m in FORBIDDEN_CALLS.finditer(code):
        bad.append("forbidden call or type: " + m.group(0).strip())
    for m in CHAR_CMP.finditer(code):
        bad.append("character-literal compare: " + m.group(0).strip())
    for s, why in FORBIDDEN_TEXT:
        if s in code:
            bad.append(f"forbidden {why}")
    if re.search(r"^\s*#\s*(?:define|undef)\b", code, flags=re.M):
        bad.append("#define/#undef (macros hide logic)")
    for inc in incs:
        body = inc[1:-1]
        if inc[0] == "<":
            ok_inc = re.fullmatch(r"[a-z_]+", body) is not None  # std headers only
        else:
            ok_inc = body in LOCAL_INCLUDES or (body.startswith("hl7core/") and (public is None or any((root / body).is_file() for root in public)))
        if not ok_inc:
            bad.append("include not allowed: " + inc)
    return bad


def _exports():
    return set(re.findall(r"\b(hl7c_\w+)\s*\(", C_HEADER.read_text()))


# frugal: verifies ISS-311, CON-010
def test_c_api_is_thin_wrapper():
    bad = check(CAPI.read_text(), _exports(), public=PUBLIC)
    assert not bad, "cabi/src/c_api.cpp holds more than wrappers and allowlisted helpers:\n  " + "\n  ".join(bad)


GOOD = r'''
#include "hl7core/cabi/hl7core_c.h"
#include <cstring>
#include "batch_internal.hpp"
// comment with memchr( and 'x' == c is ignored
struct hl7c_session { explicit hl7c_session(int p) : rb(p) {} int rb; };
namespace {
static const char k[] = R"(x == 'a' memchr(1))";
int ok() { return 0; }
template <class F> auto guard(F f) { return f(); }
}
extern "C" {
int hl7c_a(int x) { return guard([&]() -> int { return x == 1 ? ok() : 2; }); }
}
'''
SELF_EXPORTS = {"hl7c_a"}
SELF_ALLOW = {"ok": "r", "hl7c_session": "r", "guard": "r"}


def _self(text, **kw):
    return check(text, SELF_EXPORTS, allowlist=kw.pop("allow", SELF_ALLOW), **kw)


def test_self_good_passes():
    assert _self(GOOD) == []


@pytest.mark.parametrize("name,patch", [
    ("extra helper", lambda t: t.replace("int ok()", "int sneaky() { return 1; }\nint ok()")),
    ("undeclared hl7c_", lambda t: t.replace("int ok()", "int hl7c_b() { return 1; }\nint ok()")),
    ("memchr", lambda t: t.replace("return x == 1", "std::memchr(0, 0, 0); return x == 1")),
    ("::memchr", lambda t: t.replace("return x == 1", "::memchr (0, 0, 0); return x == 1")),
    ("string find", lambda t: t.replace("return x == 1", "s.find ('a'); return x == 1")),
    ("char compare", lambda t: t.replace("x == 1", "x == '\\n'")),
    ("char compare split", lambda t: t.replace("x == 1", "x\n==\n'\\n'")),
    ("char compare left", lambda t: t.replace("x == 1", "'\\r' != x")),
    ("case label", lambda t: t.replace("return x == 1", "switch (x) { case '\\n': break; } return x == 1")),
    ("RecordSplitter", lambda t: t.replace("return x == 1", "hl7core::RecordSplitter r; return x == 1")),
    ("line splice", lambda t: t.replace("return x == 1", "mem\\\nchr(0, 0, 0); return x == 1")),
    ("token paste", lambda t: t.replace("// comment", "#define P(a, b) a##b\n// comment")),
    ("macro", lambda t: t.replace("// comment", "#define F 1\n// comment")),
    ("bad include", lambda t: t.replace("#include <cstring>", '#include "other/x.hpp"')),
    ("private include", lambda t: t.replace("#include <cstring>", '#include "framing_impl.hpp"')),
    ("c header", lambda t: t.replace("#include <cstring>", "#include <string.h>")),
    ("lambda at scope", lambda t: t.replace("int ok()", "auto f = [](int a) { return a; };\nint ok()")),
    ("method in struct", lambda t: t.replace("int rb; }", "int rb; int m() const { return rb; } }")),
    ("function in extra namespace", lambda t: t + "\nnamespace n { int g() { return 0; } }\n"),
    ("export without guard", lambda t: t.replace("return guard([&]() -> int { return x == 1 ? ok() : 2; });", "return x == 1 ? ok() : 2;")),  # frugal: verifies ISS-398
])
def test_self_bypass_fails(name, patch):
    assert _self(patch(GOOD)), name


def test_self_stale_allowlist_entry_fails():
    assert _self(GOOD, allow={**SELF_ALLOW, "gone": "r"})


def test_self_real_include_checked_against_public_dir():
    assert _self(GOOD, public=PUBLIC) == []
    assert _self(GOOD.replace('"hl7core/cabi/hl7core_c.h"','"hl7core/absent.h"'), public=PUBLIC)


# frugal: verifies ISS-409
def test_core_holds_no_buffer_splitting():
    """Record splitting and message framing are test/tool/benchmark support (tools/io, hl7core_split), not libhl7core: no
    RecordSplitter, split_buffer or find_boundary under core/ or cabi/ (the frozen ABI 7 copy left with ABI 8)."""
    pat = re.compile(r"\b(RecordSplitter|split_buffer|find_boundary\w*)\b")
    bad = [f"{p.relative_to(ROOT)}:{i}" for d in ("core", "cabi") for p in sorted((ROOT / d).rglob("*"))
           if p.suffix in (".cpp", ".hpp", ".h", ".cc", ".txt") and p.is_file()
           for i, line in enumerate(p.read_text(errors="replace").splitlines(), 1) if pat.search(line)]
    assert not bad, "buffer splitting belongs in tools/io (ISS-409):\n  " + "\n  ".join(bad)
