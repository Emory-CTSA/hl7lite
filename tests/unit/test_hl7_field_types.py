"""tools/hl7_field_types.py: conformance profile XML to the field-type table (frugal: ISS-060)."""
import importlib.util
import pathlib
import subprocess
import sys

TOOL = pathlib.Path(__file__).resolve().parents[2] / "tools" / "hl7_field_types.py"

CLASSIC = """<HL7v2xConformanceProfile><HL7v2xStaticDef>
 <Segment Name="PID"><Field Name="Set ID" Datatype="SI"/><Field Name="Id" Datatype="CX"/></Segment>
 <Segment Name="ZPD"><Field Name="a" Datatype="NM"/><Field Name="b" Datatype="ST"/></Segment>
</HL7v2xStaticDef></HL7v2xConformanceProfile>"""

IDREF = """<ConformanceProfile xmlns="urn:x"><Datatypes><Datatype ID="d1" Name="TS"/><Datatype ID="d2" Name="NM"/></Datatypes>
 <Segments><Segment ID="s1" Name="PV1"><Field Name="x" Datatype="d1" Position="44"/><Field Name="y" Datatype="d2"/></Segment>
 <Segment Name="PID"><Field Name="override" Datatype="XX"/></Segment></Segments></ConformanceProfile>"""


def run(tmp_path, *docs):
    paths = []
    for i, d in enumerate(docs):
        p = tmp_path / f"p{i}.xml"
        p.write_text(d)
        paths.append(str(p))
    r = subprocess.run([sys.executable, "-I", str(TOOL), *paths], check=True, capture_output=True, text=True)
    return [l.split("\t") for l in r.stdout.splitlines()]


def test_classic_profile_and_site_segment(tmp_path):
    rows = run(tmp_path, CLASSIC)
    assert ["PID", "1", "SI"] in rows and ["PID", "2", "CX"] in rows and ["ZPD", "1", "NM"] in rows and ["ZPD", "2", "ST"] in rows


def test_id_reference_style_position_and_first_profile_wins(tmp_path):
    rows = run(tmp_path, CLASSIC, IDREF)
    assert ["PV1", "44", "TS"] in rows and ["PV1", "2", "NM"] in rows
    assert ["PID", "1", "SI"] in rows and ["PID", "1", "XX"] not in rows   # the first profile defines PID.1


def test_unsupported_layout_fails_instead_of_printing_an_empty_table(tmp_path):
    p = tmp_path / "x.xml"
    p.write_text("<Profile><Message/></Profile>")
    r = subprocess.run([sys.executable, "-I", str(TOOL), str(p)], capture_output=True, text=True)
    assert r.returncode != 0 and r.stdout == ""
