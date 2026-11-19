"""Pure-Python canonical JSON-lines writer (DES-012); reads only through the binding."""
import numpy as np

# hl7c_type values (core/generated/records/include/hl7core/generated/records/hl7core_schema.h)
_BOOL, _STRING, _BYTES, _LIST, _EXTRAS = 0, 7, 8, 10, 11
_FLOAT32, _FLOAT64 = 5, 6
_NAN_BITS = 0x7FF8000000000000


def _esc_str(s):
    out = ['"']
    for ch in s:
        cp = ord(ch)
        if ch == '"' or ch == "\\":
            out.append("\\" + ch)
        elif 0x20 <= cp <= 0x7E:
            out.append(ch)
        elif cp < 0x10000:
            out.append("\\u%04x" % cp)
        else:
            cp -= 0x10000
            out.append("\\u%04x\\u%04x" % (0xD800 + (cp >> 10), 0xDC00 + (cp & 0x3FF)))
    out.append('"')
    return "".join(out)


def _values(batch, col, child, d, n):
    """Canonical text of the first n values of a (child) column, as a list of str."""
    t = d["type"]
    if t == _BOOL:
        return ["true" if v else "false" for v in batch.data(col, child).tolist()]
    if t in (_FLOAT32, _FLOAT64):
        bits = batch.data(col, child).astype(np.float64)
        u = bits.view(np.uint64).copy()
        u[np.isnan(bits)] = _NAN_BITS
        return ['"%016x"' % v for v in u.tolist()]
    if t in (_STRING, _BYTES):
        arena = batch.data(col, child).tobytes()
        off = batch.offsets(col, child).tolist()
        if t == _STRING:
            return [_esc_str(arena[off[i]:off[i + 1]].decode("utf-8")) for i in range(n)]
        return ['"%s"' % arena[off[i]:off[i + 1]].hex() for i in range(n)]
    return [str(v) for v in batch.data(col, child).tolist()]  # ints, timestamps


# frugal: DES-014
# frugal: REQ-035
def canonical_text(batch):
    rows, ncols = batch.rows, batch.column_count
    cols = []  # per column: (prefix, nullable, validity, list-offsets, child names, child values)
    for ci in range(ncols):
        d = batch.column_info(ci)
        prefix = '"%s":' % d["name"]
        valid = batch.validity(ci).tolist() if d["nullable"] else None
        if d["type"] in (_LIST, _EXTRAS):
            off = batch.offsets(ci).tolist()
            total = off[-1]
            kids = []
            for k in range(d["child_count"]):
                kd = batch.column_info(ci, k)
                kids.append(('"%s":' % kd["name"], _values(batch, ci, k, kd, total)))
            cols.append((prefix, valid, d["type"], off, kids))
        else:
            cols.append((prefix, valid, d["type"], None, _values(batch, ci, -1, d, rows)))
    lines = []
    for r in range(rows):
        parts = []
        for prefix, valid, t, off, vals in cols:
            if valid is not None and not (valid[r >> 3] >> (r & 7)) & 1:
                parts.append(prefix + "null")
            elif t == _LIST:
                parts.append(prefix + "[" + ",".join(vals[0][1][off[r]:off[r + 1]]) + "]")
            elif t == _EXTRAS:
                items = ["{" + ",".join(p + v[i] for p, v in vals) + "}" for i in range(off[r], off[r + 1])]
                parts.append(prefix + "[" + ",".join(items) + "]")
            else:
                parts.append(prefix + vals[r])
        lines.append("{" + ",".join(parts) + "}\n")
    return "".join(lines)


def fnv1a64(data):
    if isinstance(data, str):
        data = data.encode("ascii")
    h = 0xCBF29CE484222325
    for b in data:
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h
