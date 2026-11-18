"""Library benchmark reproduction classes (ISS-335, DES-054): each library's own published benchmark message, repeated to at least
1 MiB, one file per case under eval/benches/corpus_repro/ (gitignored, regenerated), class = file stem `repro-<lib>-<case>`.

Sources (all synthetic test data of the libraries, copied verbatim; segment terminators written as CR):
- hl7-2 0.3.2 benches/parse.rs: `small` (177 B ADT^A08) and `large` (ORU^R01, 200 OBR/OBX/NTE, 29,104 B).
- esequiel378/hl7 v0.1.0 benchmark_test.go: `simple` (MSH only), `multi` (MSH/PID/PV1), `repetitions` (PID-3 with 5 repetitions);
  its Go raw strings end segments with LF: written with CR here (the bench record format).
- hl7-parser 0.3.0 bin profiled-parse: test_assets/sample_adt_a08.hl7, when the vendored crate is present (else skipped, said so).

Usage: python eval/benches/gen_repro_corpus.py [--out eval/benches/corpus_repro] [--min-bytes 1048576]
"""
import argparse
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
MIN_BYTES = 1 << 20  # each file holds at least 1 MiB of records (the equivalence prefix bound)
HL7_PARSER_ASSET = ROOT / "eval" / "benches" / "third_party" / "rust-vendor" / "hl7-parser-0.3.0" / "test_assets" / "sample_adt_a08.hl7"


def hl7_2_small():
    return ("MSH|^~\\&|LAB|ACME|EHR|CLINIC|20260814080000||ADT^A08|MSG00042|P|2.5\r"
            "EVN|A08|20260814080000\r"
            "PID|1||444333222^^^ACME&1.2.3.4&ISO^MR||EVERYWOMAN^EVE^E||19620320|F\r"
            "PV1|1|O|OP^^^ACME")


def hl7_2_large():
    t = "MSH|^~\\&|LAB|ACME|EHR|CLINIC|20260814080000||ORU^R01|MSG00042|P|2.5\r"
    t += "PID|1||444333222^^^ACME&1.2.3.4&ISO^MR||EVERYWOMAN^EVE^E||19620320|F\r"
    for i in range(1, 201):
        t += (f"OBR|{i}|ORD{i}||24331-1^Lipid Panel^LN\r"
              f"OBX|{i}|NM|2093-3^Cholesterol^LN||187|mg/dL|<200|N|||F\r"
              f"NTE|{i}||Fasting sample, drawn \\T\\ processed at ACME\r")
    return t[:-1]


ESEQ = {
    "simple": "MSH|^~\\&|App1|Fac1|App2|Fac2|20250205120000||ADT^A01|1234|P|2.3",
    "multi": ("MSH|^~\\&|HIS|RIH|EKG|EKG|200101011230||ADT^A01|MSG00001|P|2.3\n"
              "PID|1||123456^^^HOSP^MR||Doe^John^A||19700101|M||2106-3|123 Main St^^Metropolis^NY^10101||555-1234|||S||123456789|"
              "987-65-4321\n"
              "PV1|1|I|2000^2012^01||||1234^Jones^Bob|||SUR|||||1234567|A0|"),
    "repetitions": ("MSH|^~\\&|App|Fac|||20250205120000||ADT^A01|123|P|2.3\n"
                    "PID|1||ID001~ID002~ID003~ID004~ID005|||||||||||||||"),
}


def cases():
    """-> [(class, message, note)] in a fixed order."""
    out = [("repro-hl7-2-small", hl7_2_small(), ""), ("repro-hl7-2-large", hl7_2_large(), "")]
    out += [(f"repro-esequiel378-{k}", v.replace("\n", "\r"), "") for k, v in ESEQ.items()]
    if HL7_PARSER_ASSET.exists():
        m = HL7_PARSER_ASSET.read_bytes().decode("latin-1").strip("\r\n")
        out.append(("repro-hl7-parser-adt-a08", "\r".join(re.split(r"\r\n|\n|\r", m)), ""))
    else:
        out.append(("repro-hl7-parser-adt-a08", None, "hl7-parser 0.3.0 not vendored"))
    return out


def write(out, min_bytes=MIN_BYTES):
    """Write every case as `<class>.hl7`: the message repeated (blank-line separated) until the record bytes reach min_bytes.
    -> [(class, messages, bytes per message)]; a skipped case has messages 0."""
    out.mkdir(parents=True, exist_ok=True)
    res = []
    for cls, msg, note in cases():
        if msg is None:
            print(f"{cls}: skipped ({note})")
            res.append((cls, 0, 0))
            continue
        n = -(-min_bytes // len(msg))
        (out / f"{cls}.hl7").write_bytes(("\n\n".join([msg] * n) + "\n\n").encode("latin-1"))
        res.append((cls, n, len(msg)))
        print(f"{cls}: {n} messages x {len(msg)} B")
    return res


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(ROOT / "eval" / "benches" / "corpus_repro"))
    ap.add_argument("--min-bytes", dest="min_bytes", type=int, default=MIN_BYTES)
    a = ap.parse_args(argv)
    write(Path(a.out), a.min_bytes)


if __name__ == "__main__":
    main()
