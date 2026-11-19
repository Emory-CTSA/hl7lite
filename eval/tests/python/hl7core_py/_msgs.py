"""Synthetic HL7 messages for the hl7core binding tests (segments joined by CR)."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[4]
FIXTURES = ROOT / "eval" / "tests" / "python" / "fixtures"
EMORY = ROOT / "profiles" / "sites" / "emory.profile.json"


def oru(code="182777000", *, cid="C1", ts="20240102030405-0500", obr_ts=None, mrn="MRN7", bed="EUH-4TN-T434",
        obx=("147842^MDC_ECG_HEART_RATE^MDC||72|bpm",), pid=True, msh9="ORU^R01"):
    segs = [f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{ts}||{msh9}|{cid}|P|2.3"]
    if pid:
        segs.append(f"PID|1||{mrn}||DOE^JANE^Q||19800101|F")
    segs.append(f"PV1|1|I|{bed}")
    segs.append(f"OBR|1||OBS1|{code}^monitoring^SCT|||{obr_ts or ts}")
    for i, x in enumerate(obx, 1):
        segs.append(f"OBX|{i}|NM|{x}||N|||F|||{ts}")
    return "\r".join(segs)


def adt(event="A01", *, cid="A1", ts="20240102030405-0500", mrn="MRN7", bed="EUH-4TN-T434"):
    return "\r".join([f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{ts}||ADT^{event}|{cid}|P|2.3", f"EVN|{event}|{ts}",
                      f"PID|1||{mrn}||DOE^JANE||19800101|F", f"PV1|1|I|{bed}"])


def fixture_bytes(name):
    return (FIXTURES / name).read_bytes()
