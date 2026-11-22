#include "matcher.hpp"

#include <algorithm>
#include <limits>
#include <unordered_map>

namespace hl7core::rx {

namespace {

// Language rules (docs/PROFILES.md): a count is at most kMaxCount, and so is the product of nested counts (RE2's limit).
constexpr std::uint32_t kMaxCount = 1000;
constexpr std::uint32_t kInf = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint32_t kNoSlot = std::numeric_limits<std::uint32_t>::max();
constexpr std::size_t kUnset = std::numeric_limits<std::size_t>::max();

using Set = std::bitset<256>;

bool is_word(unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'; }
unsigned char lower(unsigned char c) { return c >= 'A' && c <= 'Z' ? static_cast<unsigned char>(c + 32) : c; }
unsigned char upper(unsigned char c) { return c >= 'a' && c <= 'z' ? static_cast<unsigned char>(c - 32) : c; }
bool is_punct(unsigned char c) { return c > 0x20 && c < 0x7F && !is_word(c); }
int hex(unsigned char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

Set class_set(char e) {  // \d \w \s and their negations ("C" locale)
  Set s;
  for (int b = 0; b < 256; ++b) {
    const auto c = static_cast<unsigned char>(b);
    switch (e | 0x20) {
      case 'd': s[b] = c >= '0' && c <= '9'; break;
      case 'w': s[b] = is_word(c); break;
      default: s[b] = c == ' ' || (c >= '\t' && c <= '\r'); break;  // s: space \t \n \v \f \r
    }
  }
  return (e >= 'A' && e <= 'Z') ? ~s : s;
}

// ---- parser: pattern -> postfix node list ----------------------------------------------------------------------------

enum class N : std::uint8_t { set, bol, eol, wb, nwb, empty, cat, alt, group, rep };

struct Node {
  N k;
  std::uint32_t a = 0;      // set: set index; group: group number; rep: min; cat/alt: child count
  std::uint32_t b = 0;      // rep: max (kInf: unbounded)
  bool greedy = true;
  std::uint32_t first = 0;  // index of the first node of this node's subtree
};

class Parser {
 public:
  Parser(std::string_view p, bool icase) : p_(p), icase_(icase) {}

  // frugal: REQ-019
  bool run() {
    frames_.push_back({0, false, 0, 0, 0});
    bool quantifiable = false;  // the last piece of the current concatenation may take a quantifier
    while (i_ < p_.size()) {
      const auto c = static_cast<unsigned char>(p_[i_]);
      switch (c) {
        case '|':
          end_concat();
          ++frames_.back().alts;
          frames_.back().items = 0;
          frames_.back().concat_first = size();
          quantifiable = false;
          ++i_;
          break;
        case '(': {
          bool capture = true;
          if (i_ + 1 < p_.size() && p_[i_ + 1] == '?') {
            if (i_ + 2 >= p_.size() || p_[i_ + 2] != ':') return false;  // lookaround, named group, inline flags
            capture = false;
            i_ += 3;
          } else {
            ++i_;
          }
          frames_.push_back({capture ? ++groups_ : 0, capture, 0, size(), size()});
          quantifiable = false;
          break;
        }
        case ')': {
          if (frames_.size() == 1) return false;
          end_alts();
          const Frame f = frames_.back();
          frames_.pop_back();
          if (f.capture) emit({N::group, f.group, 0, true, f.first});
          ++frames_.back().items;
          quantifiable = true;
          ++i_;
          break;
        }
        case '*':
        case '+':
        case '?':
        case '{':
          if (!quantifiable || !quantifier()) return false;
          quantifiable = false;  // a second quantifier has nothing to repeat
          break;
        case '^': piece({N::bol}); quantifiable = false; ++i_; break;
        case '$': piece({N::eol}); quantifiable = false; ++i_; break;
        case '.': {
          Set s;
          s.set();
          s[static_cast<unsigned char>('\n')] = false;
          s[static_cast<unsigned char>('\r')] = false;
          piece({N::set, add_set(s)});
          quantifiable = true;
          ++i_;
          break;
        }
        case '[':
          if (!bracket()) return false;
          quantifiable = true;
          break;
        case '\\': {
          if (i_ + 1 >= p_.size()) return false;
          const char e = p_[i_ + 1];
          if (e == 'b' || e == 'B') {
            piece({e == 'b' ? N::wb : N::nwb});
            quantifiable = false;
            i_ += 2;
            break;
          }
          Set s;
          if (!escape(false, s)) return false;
          piece({N::set, add_set(s)});
          quantifiable = true;
          break;
        }
        case ']':
        case '}':
          return false;
        default:
          piece({N::set, add_set(literal(c))});
          quantifiable = true;
          ++i_;
          break;
      }
    }
    if (frames_.size() != 1) return false;
    end_alts();
    return true;
  }

  std::vector<Node> nodes;
  std::vector<Set> sets;
  std::uint32_t groups() const { return groups_; }

 private:
  struct Frame {
    std::uint32_t group;
    bool capture;
    std::uint32_t alts, items;
    std::uint32_t first, concat_first = 0;
    Frame(std::uint32_t g, bool c, std::uint32_t al, std::uint32_t f, std::uint32_t cf)
        : group(g), capture(c), alts(al), items(0), first(f), concat_first(cf) {}
  };

  std::uint32_t size() const { return static_cast<std::uint32_t>(nodes.size()); }
  void emit(Node n) { nodes.push_back(n); }
  void piece(Node n) {
    n.first = size();
    emit(n);
    ++frames_.back().items;
  }
  void end_concat() {
    Frame& f = frames_.back();
    if (f.items == 0) emit({N::empty, 0, 0, true, size()});
    else if (f.items > 1) emit({N::cat, f.items, 0, true, f.concat_first});
  }
  void end_alts() {
    end_concat();
    Frame& f = frames_.back();
    if (f.alts > 0) emit({N::alt, f.alts + 1, 0, true, f.first});
  }

  std::uint32_t add_set(const Set& s) {
    const auto it = set_index_.find(s);
    if (it != set_index_.end()) return it->second;
    sets.push_back(s);
    const auto id = static_cast<std::uint32_t>(sets.size() - 1);
    set_index_.emplace(s, id);
    return id;
  }
  Set literal(unsigned char c) const {
    Set s;
    s[c] = true;
    if (icase_) {
      s[lower(c)] = true;
      s[upper(c)] = true;
    }
    return s;
  }

  // Reads a decimal count at i_ (at least one digit); false when absent or above the limit.
  bool count(std::uint32_t& v) {
    const std::size_t b = i_;
    v = 0;
    while (i_ < p_.size() && p_[i_] >= '0' && p_[i_] <= '9') {
      v = v * 10 + static_cast<std::uint32_t>(p_[i_] - '0');
      if (v > kMaxCount) return false;
      ++i_;
    }
    return i_ > b;
  }

  bool quantifier() {
    std::uint32_t lo = 0, hi = kInf;
    const char c = p_[i_++];
    if (c == '+') {
      lo = 1;
    } else if (c == '?') {
      hi = 1;
    } else if (c == '{') {
      if (!count(lo)) return false;
      hi = lo;
      if (i_ < p_.size() && p_[i_] == ',') {
        ++i_;
        hi = kInf;
        if (i_ < p_.size() && p_[i_] != '}' && !count(hi)) return false;
      }
      if (i_ >= p_.size() || p_[i_] != '}') return false;
      ++i_;
      if (hi != kInf && lo > hi) return false;
    }
    bool greedy = true;
    if (i_ < p_.size() && p_[i_] == '?') {
      greedy = false;
      ++i_;
    }
    // the repeated piece is the last node; its subtree starts at its `first`
    const std::uint32_t body_first = nodes.back().first;
    emit({N::rep, lo, hi, greedy, body_first});
    return true;
  }

  // An escape at i_ ('\\'), outside or inside a class, giving one byte or a class set. False: not in the subset.
  // `single` (inside a class) is set to the byte for an escape that names one byte, else -1.
  bool escape(bool in_class, Set& s, int* single = nullptr) {
    const auto e = static_cast<unsigned char>(p_[i_ + 1]);
    i_ += 2;
    int byte = -1;
    switch (e) {
      case 'd': case 'D': case 'w': case 'W': case 's': case 'S':
        s = class_set(static_cast<char>(e));
        if (single) *single = -1;
        return true;
      case 't': byte = '\t'; break;
      case 'n': byte = '\n'; break;
      case 'r': byte = '\r'; break;
      case 'f': byte = '\f'; break;
      case 'v': byte = '\v'; break;
      case 'b':
        if (!in_class) return false;
        byte = 0x08;
        break;
      case 'x': {
        if (i_ + 2 > p_.size()) return false;
        const int h = hex(static_cast<unsigned char>(p_[i_])), l = hex(static_cast<unsigned char>(p_[i_ + 1]));
        if (h < 0 || l < 0 || h > 7) return false;  // \x00-\x7F only
        byte = h * 16 + l;
        i_ += 2;
        break;
      }
      default:
        if (!is_punct(e)) return false;  // \0-\9 (backreferences), \c \u \p \k, unknown letters, space, non-ASCII
        byte = e;
        break;
    }
    if (single) *single = byte;
    s = literal(static_cast<unsigned char>(byte));
    return true;
  }

  // One class member byte at i_: a plain ASCII byte other than '\\' and ']', or a byte escape. -1: not a single byte (a class
  // escape follows), -2: not in the subset.
  int class_byte(Set& cls) {
    const auto c = static_cast<unsigned char>(p_[i_]);
    if (c == '\\') {
      if (i_ + 1 >= p_.size()) return -2;
      int single = -1;
      if (!escape(true, cls, &single)) return -2;
      return single;
    }
    if (c >= 0x80) return -2;
    if (c == '[' && i_ + 1 < p_.size() && (p_[i_ + 1] == ':' || p_[i_ + 1] == '.' || p_[i_ + 1] == '=')) return -2;  // POSIX
    ++i_;
    return c;
  }

  bool bracket() {
    ++i_;  // '['
    bool neg = false;
    if (i_ < p_.size() && p_[i_] == '^') {
      neg = true;
      ++i_;
    }
    std::array<bool, 256> in{};
    Set classes;
    bool any = false;
    bool first = true;
    for (;;) {
      if (i_ >= p_.size()) return false;
      const char c = p_[i_];
      if (c == ']') {
        if (!any) return false;  // [] and [^]
        ++i_;
        break;
      }
      if (c == '-') {
        const bool last = i_ + 1 < p_.size() && p_[i_ + 1] == ']';
        if (!first && !last) return false;  // a '-' that is neither first, last nor a range
        in['-'] = true;
        ++i_;
        any = true;
        first = false;
        continue;
      }
      Set cls;
      const int lo = class_byte(cls);
      if (lo == -2) return false;
      any = true;
      first = false;
      const bool range = i_ + 1 < p_.size() && p_[i_] == '-' && p_[i_ + 1] != ']';
      if (lo == -1) {  // \d \w \s ...
        if (range) return false;
        classes |= cls;
        continue;
      }
      if (!range) {
        in[static_cast<std::size_t>(lo)] = true;
        continue;
      }
      ++i_;  // '-'
      const int hi = class_byte(cls);
      if (hi < 0 || hi < lo) return false;  // a class escape as range end, or a reverse range
      for (int b = lo; b <= hi; ++b) in[static_cast<std::size_t>(b)] = true;
    }
    Set s;
    for (int b = 0; b < 256; ++b) {
      const auto u = static_cast<unsigned char>(b);
      bool m = in[u] || classes[u];
      if (icase_ && !m) m = in[lower(u)] || in[upper(u)];  // libstdc++: c, tolower(c) or toupper(c) in a member
      s[b] = m;
    }
    if (neg) s = ~s;
    piece({N::set, add_set(s)});
    return true;
  }

  std::string_view p_;
  std::size_t i_ = 0;
  bool icase_;
  std::vector<Frame> frames_;
  std::uint32_t groups_ = 0;
  std::unordered_map<Set, std::uint32_t> set_index_;
};

// Shape checks over the postfix list: the count product limit, and no unbounded repeat (* + {n,}) of a body that can match
// empty. libstdc++ lets such a body run twice at one position, which changes the match and its groups (e.g. /((?:.??)*)/ on "a"
// gives an empty match there, a span of 1 in a leftmost-first NFA); the shape is rejected rather than copied.
bool check_shapes(const std::vector<Node>& nodes) {
  struct Info {
    std::uint32_t w;
    bool nullable, cap;
  };
  std::vector<Info> st;
  for (const Node& n : nodes) {
    Info r{1, false, false};
    switch (n.k) {
      case N::set: break;
      case N::bol: case N::eol: case N::wb: case N::nwb: case N::empty: r.nullable = true; break;
      case N::cat:
      case N::alt: {
        r.nullable = n.k == N::cat;
        for (std::uint32_t j = 0; j < n.a; ++j) {
          const Info k = st.back();
          st.pop_back();
          r.w = std::max(r.w, k.w);
          r.nullable = n.k == N::cat ? (r.nullable && k.nullable) : (r.nullable || k.nullable);
          r.cap = r.cap || k.cap;
        }
        break;
      }
      case N::group:
        r = st.back();
        st.pop_back();
        r.cap = true;
        break;
      case N::rep: {
        const Info k = st.back();
        st.pop_back();
        const std::uint32_t c = n.b == kInf ? std::max<std::uint32_t>(n.a, 1) : n.b;
        if (static_cast<std::uint64_t>(c) * k.w > kMaxCount) return false;
        if (n.b == kInf && k.nullable) return false;
        r.w = c * k.w;
        r.nullable = n.a == 0 || k.nullable;
        r.cap = k.cap;
        break;
      }
    }
    st.push_back(r);
  }
  return true;
}

// ---- compiler: postfix nodes -> Thompson NFA ---------------------------------------------------------------------------

class Compiler {
 public:
  Compiler(const std::vector<Node>& nodes, Prog& p) : nodes_(nodes), p_(p) {}

  void run() {
    const std::uint32_t s0 = emit({Op::save, 0, 0});
    Frag f = gen(0, static_cast<std::uint32_t>(nodes_.size()));
    p_.inst[s0].out = f.start;
    const std::uint32_t s1 = emit({Op::save, 0, 1});
    patch(f.outs, s1);
    p_.inst[s1].out = emit({Op::match, 0, 0});
    p_.start = s0;
  }

 private:
  struct Frag {
    std::uint32_t start;
    std::vector<std::uint32_t> outs;  // dangling exits: pc * 2 (out) or pc * 2 + 1 (arg)
  };

  std::uint32_t emit(Inst i) {
    p_.inst.push_back(i);
    return static_cast<std::uint32_t>(p_.inst.size() - 1);
  }
  void patch(const std::vector<std::uint32_t>& outs, std::uint32_t to) {
    for (const std::uint32_t s : outs) (s & 1 ? p_.inst[s >> 1].arg : p_.inst[s >> 1].out) = to;
  }
  static void join(std::vector<std::uint32_t>& a, const std::vector<std::uint32_t>& b) { a.insert(a.end(), b.begin(), b.end()); }

  Frag one(Op op, std::uint32_t arg = 0) {
    const std::uint32_t pc = emit({op, 0, arg});
    return {pc, {pc * 2}};
  }
  Frag cat(Frag a, Frag b) {
    patch(a.outs, b.start);
    return {a.start, std::move(b.outs)};
  }
  // split: greedy prefers the body, lazy the exit
  Frag optional(Frag f, bool greedy) {
    const std::uint32_t s = greedy ? emit({Op::split, f.start, 0}) : emit({Op::split, 0, f.start});
    f.outs.push_back(s * 2 + (greedy ? 1u : 0u));
    return {s, std::move(f.outs)};
  }
  Frag star(Frag f, bool greedy) {
    const std::uint32_t s = greedy ? emit({Op::split, f.start, 0}) : emit({Op::split, 0, f.start});
    patch(f.outs, s);
    return {s, {s * 2 + (greedy ? 1u : 0u)}};
  }
  Frag plus(Frag f, bool greedy) {
    const std::uint32_t s = greedy ? emit({Op::split, f.start, 0}) : emit({Op::split, 0, f.start});
    patch(f.outs, s);
    return {f.start, {s * 2 + (greedy ? 1u : 0u)}};
  }

  // Code for nodes [lo, hi) (one subtree). Iterative over the postfix list; it calls itself only to copy the body of a counted
  // repeat, so the depth is at most log2 of the count limit.
  Frag gen(std::uint32_t lo, std::uint32_t hi) {
    std::vector<Frag> st;
    for (std::uint32_t i = lo; i < hi; ++i) {
      const Node& n = nodes_[i];
      switch (n.k) {
        case N::set: st.push_back(one(Op::byte, n.a)); break;
        case N::bol: st.push_back(one(Op::bol)); break;
        case N::eol: st.push_back(one(Op::eol)); break;
        case N::wb: st.push_back(one(Op::word_b)); break;
        case N::nwb: st.push_back(one(Op::not_word_b)); break;
        case N::empty: st.push_back(one(Op::nop)); break;
        case N::cat: {
          const std::size_t b = st.size() - n.a;
          Frag f = std::move(st[b]);
          for (std::size_t j = b + 1; j < st.size(); ++j) f = cat(std::move(f), std::move(st[j]));
          st.resize(b);
          st.push_back(std::move(f));
          break;
        }
        case N::alt: {
          const std::size_t b = st.size() - n.a;
          std::uint32_t next = st.back().start;
          std::vector<std::uint32_t> outs;
          for (std::size_t j = st.size() - 1; j-- > b;) next = emit({Op::split, st[j].start, next});
          for (std::size_t j = b; j < st.size(); ++j) join(outs, st[j].outs);
          st.resize(b);
          st.push_back({next, std::move(outs)});
          break;
        }
        case N::group: {
          Frag f = std::move(st.back());
          st.pop_back();
          const std::uint32_t s0 = emit({Op::save, f.start, 2 * n.a});
          const std::uint32_t s1 = emit({Op::save, 0, 2 * n.a + 1});
          patch(f.outs, s1);
          st.push_back({s0, {s1 * 2}});
          break;
        }
        case N::rep: {
          Frag body = std::move(st.back());
          st.pop_back();
          st.push_back(repeat(std::move(body), n, i));
          break;
        }
      }
    }
    return std::move(st.back());
  }

  // x{lo,hi}: lo copies, then x* (unbounded; x+ for the last required copy) or hi - lo nested optional copies.
  Frag repeat(Frag body, const Node& n, std::uint32_t at) {
    const std::uint32_t lo = n.a, hi = n.b;
    const std::uint32_t copies = hi == kInf ? std::max<std::uint32_t>(lo, 1) : hi;
    if (copies == 0) return one(Op::nop);
    std::vector<Frag> fs;
    fs.push_back(std::move(body));
    for (std::uint32_t j = 1; j < copies; ++j) fs.push_back(gen(n.first, at));
    if (hi == kInf) {
      Frag loop = lo == 0 ? star(std::move(fs.back()), n.greedy) : plus(std::move(fs.back()), n.greedy);
      fs.pop_back();
      for (std::size_t j = fs.size(); j-- > 0;) loop = cat(std::move(fs[j]), std::move(loop));
      return loop;
    }
    if (lo == hi) {
      Frag f = std::move(fs[0]);
      for (std::size_t j = 1; j < fs.size(); ++j) f = cat(std::move(f), std::move(fs[j]));
      return f;
    }
    Frag opt = optional(std::move(fs.back()), n.greedy);
    for (std::size_t j = fs.size() - 1; j-- > lo;) opt = optional(cat(std::move(fs[j]), std::move(opt)), n.greedy);
    for (std::size_t j = lo; j-- > 0;) opt = cat(std::move(fs[j]), std::move(opt));
    return opt;
  }

  const std::vector<Node>& nodes_;
  Prog& p_;
};

// ---- Pike VM ---------------------------------------------------------------------------------------------------------

struct Run {
  const Prog& p;
  std::string_view t;
  std::size_t begin;  // where this search starts
  bool prev_avail;    // libstdc++ match_prev_avail: the byte before `begin` is visible to ^ and \b
  // frugal: ISS-392
  // Dead-state bits of replace_all (row pos, dw words per row); null: no pruning. A search leaves the bits of positions after its
  // match end (or after begin when it fails): no thread there reached a match, and ^ / \b read the same bytes in every later
  // search at those positions, so a later search skips them. Rows begin..end are cleared (their states may be alive).
  std::uint64_t* dead = nullptr;
  std::size_t dw = 0;
  // frugal: ISS-449  the bits hold a window of `rows` rows from begin (a ring: row pos is at slot (pos - begin + slot0) mod rows);
  // a position past the window is not pruned. Searches only move forward, so the window advances with begin: the slots it
  // leaves behind hold rows begin..end of earlier searches, already cleared.
  std::size_t rows = 0;
  std::size_t slot0 = 0;  // slot of row begin
  // Slot of row pos (begin <= pos < begin + rows).
  std::size_t slot(std::size_t pos) const {
    const std::size_t i = pos - begin + slot0;
    return i >= rows ? i - rows : i;
  }
};

bool holds(Op op, const Run& r, std::size_t pos) {
  const std::size_t n = r.t.size();
  switch (op) {
    case Op::bol: return pos == r.begin && !r.prev_avail;
    case Op::eol: return pos == n;
    default: {
      const bool left = pos > 0 && (pos > r.begin || r.prev_avail) && is_word(static_cast<unsigned char>(r.t[pos - 1]));
      const bool right = pos < n && is_word(static_cast<unsigned char>(r.t[pos]));
      return (left != right) == (op == Op::word_b);
    }
  }
}

// Adds pc0's epsilon closure at pos to l in priority order; cap holds the thread's slots (restored on return).
void add(Scratch& s, Scratch::List& l, const Run& r, std::uint32_t pc0, std::size_t* cap, std::size_t pos) {
  auto& st = s.stack;
  st.clear();
  st.push_back({pc0, kNoSlot, 0});
  while (!st.empty()) {
    const Scratch::Entry e = st.back();
    st.pop_back();
    if (e.slot != kNoSlot) {
      cap[e.slot] = e.val;
      continue;
    }
    const std::uint32_t pc = e.pc;
    if (r.dead && pos - r.begin < r.rows) {  // frugal: ISS-392, ISS-449
      std::uint64_t& w = r.dead[r.slot(pos) * r.dw + (pc >> 6)];
      const std::uint64_t bit = std::uint64_t{1} << (pc & 63);
      if (w & bit) continue;
      w |= bit;
      if (pos > s.dead_hi) s.dead_hi = pos;
    }
    const std::uint32_t d = l.sparse[pc];
    if (d < l.n && l.dense[d] == pc) continue;
    l.sparse[pc] = l.n;
    l.dense[l.n] = pc;
    const std::uint32_t idx = l.n++;
    ++s.steps;
    const Inst& in = r.p.inst[pc];
    switch (in.op) {
      case Op::byte:
      case Op::match: std::copy(cap, cap + s.ncap, l.caps.begin() + static_cast<std::ptrdiff_t>(idx) * s.ncap); break;
      case Op::nop: st.push_back({in.out, kNoSlot, 0}); break;
      case Op::split:
        st.push_back({in.arg, kNoSlot, 0});
        st.push_back({in.out, kNoSlot, 0});
        break;
      case Op::save:
        if (in.arg < s.ncap) {
          st.push_back({0, in.arg, cap[in.arg]});
          cap[in.arg] = pos;
        }
        st.push_back({in.out, kNoSlot, 0});
        break;
      default:
        if (holds(in.op, r, pos)) st.push_back({in.out, kNoSlot, 0});
        break;
    }
  }
}

// Leftmost-first search from r.begin (continuous: the match starts at r.begin; not_null: an empty match does not count).
// On a match s.best holds the slots.
bool pike(Scratch& s, const Run& r, bool continuous, bool not_null) {
  s.reserve(r.p);
  const std::size_t n = r.t.size();
  Scratch::List* cl = &s.a;
  Scratch::List* nl = &s.b;
  cl->n = 0;
  bool matched = false;
  for (std::size_t pos = r.begin; pos <= n; ++pos) {
    if (!matched && (!continuous || pos == r.begin)) {
      std::fill(s.cap.begin(), s.cap.begin() + s.ncap, kUnset);
      add(s, *cl, r, r.p.start, s.cap.data(), pos);
    }
    if (cl->n == 0) {
      if (matched || continuous) break;
      continue;
    }
    nl->n = 0;
    for (std::uint32_t i = 0; i < cl->n; ++i) {
      const Inst& in = r.p.inst[cl->dense[i]];
      std::size_t* caps = cl->caps.data() + static_cast<std::size_t>(i) * s.ncap;
      if (in.op == Op::byte) {
        ++s.steps;
        if (pos < n && r.p.sets[in.arg][static_cast<unsigned char>(r.t[pos])]) add(s, *nl, r, in.out, caps, pos + 1);
      } else if (in.op == Op::match) {
        if (not_null && caps[0] == pos) continue;
        std::copy(caps, caps + s.ncap, s.best.begin());
        matched = true;
        break;  // lower-priority threads lose
      }
    }
    std::swap(cl, nl);
  }
  if (r.dead) {  // frugal: ISS-392, ISS-449  clear rows begin..end that lie in the window (a ring: up to two spans)
    const std::size_t end = matched ? s.best[1] : r.begin;
    const std::size_t cnt = std::min(end - r.begin + 1, r.rows);
    const std::size_t first = std::min(cnt, r.rows - r.slot0);
    std::fill(r.dead + r.slot0 * r.dw, r.dead + (r.slot0 + first) * r.dw, std::uint64_t{0});
    std::fill(r.dead, r.dead + (cnt - first) * r.dw, std::uint64_t{0});
  }
  return matched;
}

// ---- lazy DFA (match-only search) -----------------------------------------------------------------------------------

constexpr std::uint8_t kMatch = 1, kDead = 2, kEndKnown = 4, kEndMatch = 8;

void new_gen(Scratch& s) {
  if (++s.gen == 0) {
    std::fill(s.mark.begin(), s.mark.end(), 0u);
    s.gen = 1;
  }
}

// Adds pc0's epsilon closure to s.work: byte and match pcs, and $ pcs unless `eol` ($ holds: followed). `bol`: ^ holds.
void dfa_close(Scratch& s, const Prog& p, std::uint32_t pc0, bool bol, bool eol) {
  auto& st = s.dstack;
  st.clear();
  st.push_back(pc0);
  while (!st.empty()) {
    const std::uint32_t pc = st.back();
    st.pop_back();
    if (s.mark[pc] == s.gen) continue;
    s.mark[pc] = s.gen;
    ++s.steps;
    const Inst& in = p.inst[pc];
    switch (in.op) {
      case Op::byte:
      case Op::match: s.work.push_back(pc); break;
      case Op::eol:
        if (eol) st.push_back(in.out);
        else s.work.push_back(pc);
        break;
      case Op::bol:
        if (bol) st.push_back(in.out);
        break;
      case Op::split:
        st.push_back(in.arg);
        st.push_back(in.out);
        break;
      default: st.push_back(in.out); break;  // nop, save (\b \B never reach the DFA)
    }
  }
}

// The state for the pc set in s.work, added when new; -1 when the cache holds Prog::size() states already.
std::int32_t intern(Scratch& s, Dfa& d, const Prog& p) {
  auto& w = s.work;
  std::sort(w.begin(), w.end());
  std::uint64_t h = 1469598103934665603ULL;
  for (const std::uint32_t pc : w) h = (h ^ pc) * 1099511628211ULL;
  const auto [lo, hi] = d.index.equal_range(h);
  for (auto it = lo; it != hi; ++it) {
    const auto st = static_cast<std::size_t>(it->second);
    if (std::equal(w.begin(), w.end(), d.pcs.begin() + d.off[st], d.pcs.begin() + d.off[st + 1])) return it->second;
  }
  if (d.flags.size() >= p.size()) return -1;
  const auto id = static_cast<std::int32_t>(d.flags.size());
  std::uint8_t f = w.empty() ? kDead : 0;
  for (const std::uint32_t pc : w)
    if (p.inst[pc].op == Op::match) f |= kMatch;
  d.pcs.insert(d.pcs.end(), w.begin(), w.end());
  d.off.push_back(static_cast<std::uint32_t>(d.pcs.size()));
  d.flags.push_back(f);
  d.next.resize(d.next.size() + p.class_byte.size(), -1);
  d.index.emplace(h, id);
  return id;
}

void dfa_init(Scratch& s, Dfa& d, const Prog& p) {
  d.off.assign(1, 0);
  new_gen(s);
  s.work.clear();
  dfa_close(s, p, p.start, false, false);
  d.restart = s.work;
  new_gen(s);
  s.work.clear();
  dfa_close(s, p, p.start, true, false);
  intern(s, d, p);  // state 0: the start at the first position (the cache bound is at least the 3 fixed instructions)
  d.ready = true;
}

// The state after reading a byte of class c in state st; -1 when the cache is full.
std::int32_t dfa_step(Scratch& s, Dfa& d, const Prog& p, std::int32_t st, std::uint32_t c) {
  new_gen(s);
  s.work.clear();
  const unsigned char b = p.class_byte[c];
  const auto u = static_cast<std::size_t>(st);
  for (std::uint32_t k = d.off[u]; k < d.off[u + 1]; ++k) {
    const Inst& in = p.inst[d.pcs[k]];
    if (in.op == Op::byte && p.sets[in.arg][b]) dfa_close(s, p, in.out, false, false);
  }
  for (const std::uint32_t pc : d.restart) dfa_close(s, p, pc, false, false);  // a match may start at the next position
  return intern(s, d, p);
}

// Does state st accept at the end of the text? ($ holds there; ^ too when the text is empty.)
bool dfa_end(Scratch& s, const Dfa& d, const Prog& p, std::int32_t st, bool bol) {
  new_gen(s);
  s.work.clear();
  const auto u = static_cast<std::size_t>(st);
  for (std::uint32_t k = d.off[u]; k < d.off[u + 1]; ++k)
    if (p.inst[d.pcs[k]].op == Op::eol) dfa_close(s, p, p.inst[d.pcs[k]].out, bol, true);
  for (const std::uint32_t pc : s.work)
    if (p.inst[pc].op == Op::match) return true;
  return false;
}

void append_group(std::string& out, std::string_view t, const std::vector<std::size_t>& c, std::uint32_t g) {
  if (c[2 * g] != kUnset && c[2 * g + 1] != kUnset) out.append(t.substr(c[2 * g], c[2 * g + 1] - c[2 * g]));
}

}  // namespace

// ---- public ------------------------------------------------------------------------------------------------------------

Scratch::Scratch(std::span<const std::shared_ptr<const Prog>> progs) : dfas(progs.size()) {
  for (const auto& p : progs)
    if (p) reserve(*p);
}
Scratch::~Scratch() = default;

void Scratch::reserve(const Prog& p) {
  const std::uint32_t pm = p.size(), pc = 2 * (p.groups() + 1);
  if (pm <= m && pc <= ncap) return;
  m = std::max(m, pm);
  ncap = std::max(ncap, pc);
  for (List* l : {&a, &b}) {
    l->dense.assign(m, 0);
    l->sparse.assign(m, 0);
    l->caps.assign(static_cast<std::size_t>(m) * ncap, kUnset);
    l->n = 0;
  }
  cap.assign(ncap, kUnset);
  best.assign(ncap, kUnset);
  stack.reserve(2 * static_cast<std::size_t>(m) + 1);
  mark.assign(m, 0);
  gen = 0;
  dstack.reserve(2 * static_cast<std::size_t>(m) + 1);
  work.reserve(m);
}

std::shared_ptr<const Prog> compile(std::string_view pattern, bool icase) {
  Parser ps(pattern, icase);
  if (!ps.run() || !check_shapes(ps.nodes)) return nullptr;
  auto p = std::make_shared<Prog>();
  p->source = std::string(pattern);
  p->icase = icase;
  p->ngroups = ps.groups();
  p->sets = std::move(ps.sets);
  for (const Node& n : ps.nodes)
    if (n.k == N::wb || n.k == N::nwb) p->word_boundary = true;
  Compiler(ps.nodes, *p).run();
  // byte classes: refine one partition of the 256 bytes by every set
  std::array<std::uint32_t, 256> cls{};
  std::uint32_t k = 1;
  std::vector<std::int32_t> remap;
  for (const Set& set : p->sets) {
    remap.assign(2 * static_cast<std::size_t>(k), -1);
    std::uint32_t nk = 0;
    for (int b = 0; b < 256; ++b) {
      std::int32_t& r = remap[2 * cls[static_cast<std::size_t>(b)] + (set[static_cast<std::size_t>(b)] ? 1 : 0)];
      if (r < 0) r = static_cast<std::int32_t>(nk++);
      cls[static_cast<std::size_t>(b)] = static_cast<std::uint32_t>(r);
    }
    k = nk;
  }
  p->class_byte.assign(k, 0);
  std::vector<bool> seen(k, false);
  for (int b = 0; b < 256; ++b) {
    const std::uint32_t c = cls[static_cast<std::size_t>(b)];
    p->byte_class[static_cast<std::size_t>(b)] = static_cast<std::uint8_t>(c);
    if (!seen[c]) {
      seen[c] = true;
      p->class_byte[c] = static_cast<std::uint8_t>(b);
    }
  }
  return p;
}

// The lazy DFA, unless the Prog has \b or \B; a search that needs a state beyond the cache bound runs on the Pike VM.
bool search(Scratch& s, std::uint32_t id, const Prog& p, std::string_view text) {
  if (p.word_boundary) return pike(s, Run{p, text, 0, false}, false, false);
  s.reserve(p);
  if (id >= s.dfas.size()) s.dfas.resize(static_cast<std::size_t>(id) + 1);
  Dfa& d = s.dfas[id];
  if (!d.ready) dfa_init(s, d, p);
  const std::size_t n = text.size(), nc = p.class_byte.size();
  std::int32_t st = 0;
  for (std::size_t i = 0; i < n; ++i) {
    const std::uint8_t f = d.flags[static_cast<std::size_t>(st)];
    if (f & (kMatch | kDead)) {
      s.steps += i;
      return f & kMatch;
    }
    const std::uint32_t c = p.byte_class[static_cast<unsigned char>(text[i])];
    std::int32_t nx = d.next[static_cast<std::size_t>(st) * nc + c];
    if (nx < 0) {
      nx = dfa_step(s, d, p, st, c);
      if (nx < 0) {  // cache full: the whole search on the Pike VM (still linear)
        s.steps += i;
        return pike(s, Run{p, text, 0, false}, false, false);
      }
      d.next[static_cast<std::size_t>(st) * nc + c] = nx;
    }
    st = nx;
  }
  s.steps += n;
  std::uint8_t& f = d.flags[static_cast<std::size_t>(st)];
  if (f & (kMatch | kDead)) return f & kMatch;
  if (n == 0) return dfa_end(s, d, p, st, true);
  if (!(f & kEndKnown)) f |= kEndKnown | (dfa_end(s, d, p, st, false) ? kEndMatch : 0);
  return f & kEndMatch;
}

bool captures(Scratch& s, const Prog& p, std::string_view text, std::vector<std::pair<int, int>>& out) {
  if (!pike(s, Run{p, text, 0, false}, false, false)) return false;
  out.clear();
  for (std::uint32_t g = 0; g <= p.groups(); ++g) {
    const std::size_t b = s.best[2 * g], e = s.best[2 * g + 1];
    if (b == kUnset || e == kUnset) out.emplace_back(-1, 0);
    else out.emplace_back(static_cast<int>(b), static_cast<int>(e - b));
  }
  return true;
}

Format parse_format(std::string_view repl) {
  Format f;
  repl = repl.substr(0, repl.find('\0'));  // libstdc++ takes the replacement string's c_str()
  auto lit = [&](std::string_view t) {
    if (t.empty()) return;
    if (f.pieces.empty() || f.pieces.back().k != Format::K::lit) f.pieces.push_back({Format::K::lit, 0, {}});
    f.pieces.back().text.append(t);
  };
  std::size_t i = 0;
  while (i < repl.size()) {
    const std::size_t d = repl.find('$', i);
    if (d == std::string_view::npos) break;
    lit(repl.substr(i, d - i));
    i = d + 1;
    if (i == repl.size()) {
      lit("$");
      break;
    }
    const char c = repl[i];
    if (c == '$') {
      lit("$");
      ++i;
    } else if (c == '&') {
      f.pieces.push_back({Format::K::group, 0, {}});
      ++i;
    } else if (c == '`') {
      f.pieces.push_back({Format::K::prefix, 0, {}});
      ++i;
    } else if (c == '\'') {
      f.pieces.push_back({Format::K::suffix, 0, {}});
      ++i;
    } else if (c >= '0' && c <= '9') {
      std::uint32_t num = static_cast<std::uint32_t>(c - '0');
      ++i;
      if (i < repl.size() && repl[i] >= '0' && repl[i] <= '9') num = num * 10 + static_cast<std::uint32_t>(repl[i++] - '0');
      f.pieces.push_back({Format::K::group, num, {}});
    } else {
      lit("$");  // `$x`: the '$' stays and x is read as text
    }
  }
  if (i < repl.size()) lit(repl.substr(i));
  return f;
}

// The libstdc++ regex_iterator walk: after an empty match at p, retry at p as continuous and not_null (match_prev_avail only once
// set); if that fails, go on from p + 1. Each match is replaced by the format.
void replace_all(Scratch& s, std::uint32_t id, const Prog& p, const Format& f, std::string_view in, std::string& out) {
  out.clear();
  if (!search(s, id, p, in)) {
    out.assign(in);
    return;
  }
  // frugal: ISS-392
  // Dead-state bits cost (n + 1) * program size bits; a field past the budget keeps a window of the rows the budget holds
  // (frugal: ISS-449).
  const std::size_t max_words = (s.dead_budget ? s.dead_budget : kDeadBudgetPolicy) / sizeof(std::uint64_t);
  const std::size_t dw = (p.size() + 63) / 64;
  const std::size_t rows = std::min(in.size() + 1, max_words / dw);
  const bool prune = rows > 0;
  if (prune) {
    if (s.dead.size() < rows * dw) s.dead.resize(rows * dw, 0);
    s.dead_hi = 0;
  }
  std::uint64_t* const dead = prune ? s.dead.data() : nullptr;
  const auto run = [&](std::size_t begin, bool pa) { return Run{p, in, begin, pa, dead, dw, rows, prune ? begin % rows : 0}; };
  bool prev_avail = false;
  bool found = pike(s, run(0, false), false, false);
  std::size_t prefix_first = 0, last = 0;
  while (found) {
    const std::size_t ms = s.best[0], me = s.best[1];
    out.append(in.substr(prefix_first, ms - prefix_first));
    for (const Format::Piece& pc : f.pieces) {
      switch (pc.k) {
        case Format::K::lit: out += pc.text; break;
        case Format::K::group:
          if (pc.n <= p.groups()) append_group(out, in, s.best, pc.n);
          break;
        case Format::K::prefix: out.append(in.substr(prefix_first, ms - prefix_first)); break;
        case Format::K::suffix: out.append(in.substr(me)); break;
      }
    }
    last = me;
    prefix_first = me;
    std::size_t start = me;
    if (ms == me) {
      if (me == in.size()) break;
      if (pike(s, run(start, prev_avail), true, true)) continue;
      ++start;
    }
    prev_avail = true;
    found = pike(s, run(start, true), false, false);
  }
  // Rows 0..dead_hi sit in slots 0..dead_hi until the window wraps; then any slot may hold bits.
  if (prune) {
    const std::size_t used = std::min(s.dead_hi + 1, rows);
    std::fill(s.dead.begin(), s.dead.begin() + static_cast<std::ptrdiff_t>(used * dw), std::uint64_t{0});
  }
  out.append(in.substr(last));
}

}  // namespace hl7core::rx
