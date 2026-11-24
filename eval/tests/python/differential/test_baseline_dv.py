"""hl7lite baselines (v0.1.0, v0.1.5, v0.2.0) vs the hl7core binding: one pinned test per divergence-register row (ISS-133).

Each case is a synthetic message; PINS holds what every backend does TODAY (first row's fields, row and patient-observation
counts, hl7core's report). A pin is not a verdict: every row is `pending` in docs/HL7LITE_HL7CORE_DIVERGENCES.md until the owner
decides. When a backend changes, the matching pin fails; update it only with the owner's decision. Test ids carry the DV id.
"""
from functools import lru_cache

import pytest

from tests.python.differential import _harness as H
from tests.python.differential._harness import BED, T, adt, alarm, core, core_obs, msh, oru, pid, ref_obs, vitals, wave

pytestmark = [H.needs_refs(), pytest.mark.skipif(__import__("importlib").util.find_spec("hl7core") is None, reason="hl7core missing")]


def nm(v, u="Cel", code="150364^MDC_TEMP^MDC"):
    return f"NM|{code}||{v}|{u}||N|||F|||{T}"


def pv1_19(m, v):  # set PV1-19 (visit number)
    return m.replace("PV1|1|I|" + BED, "PV1|1|I|" + BED + "|" * 16 + v)


VR = (["channel", "values", "value_type"], ["channel", "value", "value_type"], ("numbers", "errors"))
TM = (["msh_time", "start_t", "obx_start_t"], ["msg_time_ns", "obr_start_ns", "obx_time_ns"], ("time", "errors"))
PB = ("visit_to_bed",)
# ISS-144 (one schema bump): hl7core field lists name the new columns; a dropped column pins as "<absent>"
W_CH = (["channel", "values", "pd_samp_ms", "nsamp"], ["channel", "samples", "sample_period_ms", "samples_text", "nsamp"], ())
MIDDLE = (["first_name", "middle_initial"], ["given_name", "middle_initial", "patient_name"], ("errors",))
EVT = (["hl7_type"], ["event_code", "event_time_ns", "event_code_msh", "event_code_evn"], ())
MRN_OBX = f"ST|3426^MRN^CAPSULE||OBXMRN||||||F|||{T}"
LEAD = "NA|MDC_ECG_LEAD_{n}^MDC_ECG_LEAD_{n}^Local||{v}||mV||N|||F|||" + T
PD = "NM|MDC_ATTR_TIME_PD_SAMP^X^MDC||125|ms||N|||F|||" + T

# (dv, name, message, baseline fields, hl7core fields, hl7core report keys)
CASES = [
    ("DV-01", "empty_nm", vitals(obx=(nm(""),)), *VR),
    ("DV-01", "absent_nm", vitals(obx=("NM|150364^MDC_TEMP^MDC",)), *VR),
    ("DV-01", "empty_st", alarm(obx=(f"ST|196616^MDC_EVT_ALARM^MDC||||||||F|||{T}",)), ["values", "value_type"],
     ["value_text", "value_type"], ("numbers", "errors")),
    ("DV-02", "obr4_c2_unknown", oru("182777000", "FOO BAR"), ["msg_type", "channel"], ["service", "service_code", "channel"],
     ("errors",)),
    ("DV-02", "obr4_unknown_code", oru("999999", "MDC_EVT_ALARM"), ["msg_type"], ["service"], ("errors",)),
    ("DV-03", "obx3_empty", vitals(obx=(nm("39.1", code=""),)), *VR),
    ("DV-03", "obx3_unknown", vitals(obx=(nm("39.1", code="zzz^QQ^MDC"),)), ["channel", "channel_type"],
     ["channel", "channel_type"], ("errors",)),
    ("DV-04", "bad_msh7", vitals(ts="2024AB02030405-0500"), *TM),
    ("DV-04", "bad_obx14", vitals(obx=("NM|150364^MDC_TEMP^MDC||39.1|Cel||N|||F|||2024ZZ",)), *TM),
    ("DV-04", "bad_obr7", vitals(obr7="notatime"), *TM),
    ("DV-05", "short_offset", vitals(ts="20240102030405-05"), *TM),
    ("DV-05", "off_grid_offset", vitals(ts="20240102030405-0437"), *TM),
    ("DV-05", "long_fraction", vitals(ts="20240102030405.123456789012-0500"), *TM),
    ("DV-05", "no_offset", vitals(ts="20240102030405"), *TM),
    ("DV-06", "leap_second_offset", vitals(ts="20240102235960-0500"), *TM),
    ("DV-06", "leap_second_no_offset", vitals(ts="20240102235960"), *TM),
    ("DV-06", "leap_second_real_dec31", vitals(ts="20241231235960-0500"), *TM),
    ("DV-07", "second_60", vitals(ts="20240102030460-0500"), *TM),
    ("DV-07", "second_61", vitals(ts="20240102030461-0500"), *TM),
    ("DV-08", "rejected_message", vitals(ts="2024AB02030405-0500"), ["control_id"], ["control_id"], ("errors", "time")),
    ("DV-11", "pid_vs_obx_patient", vitals(obx=(nm("39.1"), MRN_OBX)), ["pid"],
     ["patient_id", "patient_id_pid", "patient_id_obx", "source"], PB),
    ("DV-12", "empty_pid_only", vitals(p=""), ["pid"], ["patient_id"], PB),
    ("DV-12", "empty_pid_with_obx_pid", vitals(p="", obx=(nm("39.1"), MRN_OBX)), ["pid"],
     ["patient_id", "patient_id_pid", "patient_id_obx"], PB),
    ("DV-13", "profile_names", vitals(), ["profile"], ["profile", "msg_profile", "sending_app", "sending_facility", "processing_id"],
     ()),
    ("DV-13", "msh_whole_fields", vitals().replace("|SYNTH|TESTHOSP|", "|SYNTH^1|TESTHOSP^2~X|", 1)
     .replace("|P|2.3\n", "|P^T|2.3|||||||||PRF^9~IHE\n", 1), ["profile", "deployment"],
     ["msg_profile", "sending_app", "sending_facility", "processing_id"], ()),
    ("DV-14", "hospital_pv1_vs_msh4", adt(), ["hospital"], ["hospital", "hospital_pv1", "hospital_msh4", "sending_facility"], ()),
    ("DV-15", "visit_pid18_and_pv119", pv1_19(adt(), "VPV"), ["visit_id"], ["visit_id", "visit_id_pid18", "visit_id_pv119"], ()),
    ("DV-15", "visit_pv119_only", pv1_19(adt(visit=""), "VPV"), ["visit_id"], ["visit_id", "visit_id_pid18", "visit_id_pv119"], ()),
    ("DV-16", "channel_id_obx4_obx21", vitals(obx=("NM|150364^MDC_TEMP^MDC|1.2.3.4|39.1|Cel||N|||F|||" + T + "|||||||SUB",)),
     ["channel", "channel_id"], ["channel", "obx_id", "obx_subid", "obx_instance_id", "channel_id"], ()),
    ("DV-16", "alarm_code", alarm(), ["channel", "channel_id"],
     ["channel", "obx_id", "obx_subid", "obx_instance_id", "code"], ()),
    ("DV-17", "duplicate_channel", vitals(obx=(nm("39.1"), nm("40.2"))), ["values"], ["value"], ()),
    ("DV-18", "waveform_two_channels", wave(obx=(LEAD.format(n="I", v="1^2"), LEAD.format(n="II", v="3^4"), PD)), *W_CH),
    ("DV-18", "waveform_no_period", wave(obx=(LEAD.format(n="I", v="1^2"),)), *W_CH),
    ("DV-19", "inexact_decimal", vitals(obx=(nm("0.1"),)), ["values"], ["value", "value_text"], ("numbers",)),
    ("DV-19", "wide_integer", vitals(obx=(nm("123456789012"),)), ["values"], ["value", "value_text"], ("numbers",)),
    ("DV-19", "non_numeric_nm", vitals(obx=(nm("abc"),)), ["values"], ["value", "value_text"], ("numbers",)),
    ("DV-19", "multi_token", vitals(obx=(nm("5^6"),)), ["values"], ["value", "value_text"], ("numbers",)),
    ("DV-20", "separators_hash", vitals().replace("|", "#"), ["channel", "pid"], ["channel", "patient_id"], ("errors",)),
    ("DV-20", "two_msh", vitals() + "\n" + msh(cid="C2"), ["control_id"], ["control_id"], ("errors",)),
    ("DV-21", "two_obr_kinds",
     vitals() + "\nOBR|2||OBS2|196616^MDC_EVT_ALARM^SCT|||" + T + "\nOBX|1|ST|196616^MDC_EVT_ALARM^MDC||X||||||F|||" + T,
     ["msg_type"], ["service"], ()),
    ("DV-22", "oru_code_in_orm", oru("182777000", "m", kind="ORM^O01"), ["msg_type"], ["service"],
     ("errors", "message_unrouted")),  # ISS-146
    ("DV-23", "missing_pid", vitals(with_pid=False), ["pid"], ["patient_id"], ("errors", "visit_to_bed")),
    ("DV-23", "adt_missing_pid", "\n".join(s for s in adt().split("\n") if not s.startswith("PID")), ["pid"], ["patient_id"],
     ("errors", "visit_to_bed", "message_error")),  # frugal: ISS-137 (message_error: ISS-146)
    ("DV-23", "missing_pv1", vitals(with_pv1=False), ["bed_id"], ["bed_id"], ("errors",)),
    ("DV-23", "adt_missing_pv1", adt().rsplit("\n", 1)[0], ["bed_id"], ["bed_id"], ("errors",)),
    ("DV-24", "event_msh_vs_evn", adt("A01", evn="A08"), *EVT),
    ("DV-24", "event_no_evn", adt("A01").replace("EVN|A01|" + T + "\n", ""), *EVT),
    ("DV-25", "v2b_patient_and_visit", pv1_19(vitals(), "VPV"), ["pid", "visit_id"],
     ["patient_id", "patient_id_raw", "visit_id", "visit_id_pv119", "patient_name", "event_code", "bed_raw"], PB),
    ("DV-25", "v2b_adt_event_code", adt("A03"), ["pid", "hl7_type"], ["event_code", "patient_id_raw", "patient_name"], PB),
    ("DV-26", "bed_raw_patient_class", adt(), ["bed_id", "bed_raw", "patient_class"], ["bed_id", "bed_raw", "patient_class"], ()),
    ("DV-29", "pid5_three_components", adt(mid="Q"), *MIDDLE),
    ("DV-29", "pid5_seven_components", adt().replace("LEE^ANN", "LEE^ANN^Q^^^^L"), *MIDDLE),
    ("DV-30", "hl7_type_raw", adt(), ["hl7_type"], ["hl7_type"], ()),
    ("DV-34", "empty_fields", vitals(), ["visit_id", "middle_initial", "src", "ref_range", "end_t"],
     ["visit_id", "middle_initial", "src", "ref_range", "obr_end_ns"], ()),
    ("DV-35", "vitals_columns", vitals(), ["pd_samp_ms", "nsamp"], ["pd_samp_ms", "nsamp"], ()),
    ("DV-36", "vitals_patient_observations", vitals(), ["pid"], ["patient_id"], PB),
    ("DV-37", "orm_message", msh("ORM^O01") + "\n" + pid() + "\nPV1|1|I|" + BED, ["control_id"], ["control_id"],
     ("errors", "message_unrouted")),  # ISS-146
    ("DV-37", "empty_message", "", [], [], ("errors", "message_error")),
    ("DV-37", "garbage_message", "hello world", [], [], ("errors", "message_error")),
    ("DV-38", "bed_unparseable", vitals(bed="ZZZ"), ["bed_id"], ["bed_id", "bed_raw"], ("errors",)),
]
BACKENDS = (*H.VERSIONS, "core")


@lru_cache(maxsize=1)
def _all():
    msgs = [c[2] for c in CASES]
    R = {v: H.ref(v, *msgs) for v in H.VERSIONS}
    C = core(*msgs)
    out = {}
    for i, (dv, name, _m, rf, cf, rep) in enumerate(CASES):
        d = {v: ref_obs(R[v][i], rf) for v in H.VERSIONS}
        d["core"] = core_obs(C[i], cf, rep)
        out[name] = d
    return out


def _clean(o):
    return o if not isinstance(o, tuple) else tuple(_clean(x) for x in o)


# frugal: verifies ISS-133
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("dv,name", [(c[0], c[1]) for c in CASES], ids=[f"{c[0]}-{c[1]}" for c in CASES])
def test_dv_pin(dv, name, backend):
    """Pins the CURRENT behaviour of `backend` for the register row `dv` (status pending: not a verdict)."""
    assert _all()[name][backend] == PINS[name][backend], f"{dv} {name} {backend}"


def test_pins_cover_every_case():
    assert set(PINS) == {c[1] for c in CASES} and all(set(p) == set(BACKENDS) for p in PINS.values())


PINS = {
    # DV-01
    'empty_nm': {
        '0.1.0': ('err', 'KeyError'),
        '0.1.5': ('vitals', 1, ['P1', ''], {'channel': 'MDC_TEMP', 'value_type': 'NM', 'values': ['']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'channel': 'MDC_TEMP', 'value_type': 'NM', 'values': ['']}),
        'core': ('vitals', None, 1, ['P1'], {'channel': 'MDC_TEMP', 'value': None, 'value_type': 'NM'}, {'numbers': {'empty': 1}}),
    },
    # DV-01
    'absent_nm': {
        '0.1.0': ('err', 'IndexError'),
        '0.1.5': ('err', 'IndexError'),
        '0.2.0': ('err', 'IndexError'),
        'core': ('vitals', None, 1, ['P1'], {'channel': 'MDC_TEMP', 'value': None, 'value_type': 'NM'}, {'numbers': {'empty': 1}}),
    },
    # DV-01
    'empty_st': {
        '0.1.0': ('alarm', 1, ['P1'], {'value_type': 'ST', 'values': ['']}),
        '0.1.5': ('alarm', 1, ['P1'], {'value_type': 'ST', 'values': ['']}),
        '0.2.0': ('alarm', 1, ['P1'], {'value_type': 'ST', 'values': ['']}),
        'core': ('alarm', None, 1, ['P1'], {'value_text': None, 'value_type': 'ST'}, {}),  # ISS-144: no extras
    },
    # DV-02
    'obr4_c2_unknown': {
        '0.1.0': ('err', 'AttributeError'),
        '0.1.5': ('vitals', 0, ['P1', ''], {'channel': '<absent>', 'msg_type': '<absent>'}),
        '0.2.0': ('vitals', 0, ['P1', ''], {'channel': '<absent>', 'msg_type': '<absent>'}),
        # ISS-144 (DV-02): OBR-4 whole in `service`, dispatch on service_code
        'core': ('vitals', None, 1, ['P1'], {'service': '182777000^FOO BAR^SCT', 'service_code': '182777000', 'channel': 'MDC_TEMP'},
                 {}),
    },
    # DV-02
    'obr4_unknown_code': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('unknown', None, 0, [], {'service': '<absent>'}, {'errors': {'unknown_kind': 1}}),
    },
    # DV-03
    'obx3_empty': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'channel': None, 'value': 39.099998474121094, 'value_type': 'NM'}, {'errors': {'empty_channel': 1}}),
    },
    # DV-03
    'obx3_unknown': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'channel': 'QQ', 'channel_type': 'other'}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'channel': 'QQ', 'channel_type': 'other'}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'channel': 'QQ', 'channel_type': 'other'}),
        'core': ('vitals', None, 1, ['P1'], {'channel': 'QQ', 'channel_type': 'other'}, {}),
    },
    # DV-04
    'bad_msh7': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_char': 2}}),
    },
    # DV-04
    'bad_obx14': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': 1704182645000000000, 'obr_start_ns': 1704182645000000000, 'obx_time_ns': None}, {'time': {'bad_char': 1}}),
    },
    # DV-04
    'bad_obr7': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': 1704182645000000000, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_char': 1}}),
    },
    # DV-05
    'short_offset': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_char': 2}}),
    },
    # DV-05
    'off_grid_offset': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704181265000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704181265000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704181265000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704181265000000000}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704181265000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704181265000000000}),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_offset': 2}}),
    },
    # DV-05
    'long_fraction': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1827639434012000000, 'obx_start_t': 1704182645000000000, 'start_t': 1827639434012000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1827639434012000000, 'obx_start_t': 1704182645000000000, 'start_t': 1827639434012000000}),
        '0.2.0': ('err', 'ValueError'),
        # ISS-143 (DV-05/DV-40): a fraction over 9 digits is rounded to 9, not rejected
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': 1704182645123456789, 'obr_start_ns': 1704182645123456789, 'obx_time_ns': 1704182645000000000}, {}),
    },
    # DV-05
    'no_offset': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182645000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182645000000000}),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': 1704182645000000000, 'obr_start_ns': 1704182645000000000, 'obx_time_ns': 1704182645000000000}, {}),
    },
    # DV-06
    'leap_second_offset': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704258000000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704258000000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704258000000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704258000000000000}),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_time': 2}}),
    },
    # DV-06: a real leap second (12-31) is next-day 00:00 local in every backend
    'leap_second_real_dec31': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1735707600000000000, 'start_t': 1735707600000000000, 'obx_start_t': 1704182645000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1735707600000000000, 'start_t': 1735707600000000000, 'obx_start_t': 1704182645000000000}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'msh_time': 1735707600000000000, 'start_t': 1735707600000000000, 'obx_start_t': 1704182645000000000}),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': 1735707600000000000, 'obr_start_ns': 1735707600000000000, 'obx_time_ns': 1704182645000000000}, {}),
    },
    # DV-06
    'leap_second_no_offset': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704258000000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704258000000000000}),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_time': 2}}),
    },
    # DV-07
    'second_60': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182700000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182700000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704182700000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182700000000000}),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_time': 2}}),
    },
    # DV-07
    'second_61': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'msh_time': 1704182701000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182701000000000}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'msh_time': 1704182701000000000, 'obx_start_t': 1704182645000000000, 'start_t': 1704182701000000000}),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_time_ns': None, 'obr_start_ns': None, 'obx_time_ns': 1704182645000000000}, {'time': {'bad_time': 2}}),
    },
    # DV-08
    'rejected_message': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('vitals', None, 1, ['P1'], {'control_id': 'C1'}, {'time': {'bad_char': 2}}),
    },
    # DV-11
    'pid_vs_obx_patient': {
        '0.1.0': ('vitals', 2, ['P1', 'OBXMRN'], {'pid': 'P1'}),
        '0.1.5': ('vitals', 2, ['P1', 'OBXMRN'], {'pid': 'P1'}),
        '0.2.0': ('vitals', 2, ['P1', 'OBXMRN'], {'pid': 'P1'}),
        # ISS-145 (DV-11 done): the disagreement is counted (and warned); ISS-513: the two ids are one placement, the PID
        # observation's row carries both, the OBX observation is unchanged
        'core': ('vitals', None, 2, ['P1'], {'patient_id': 'P1', 'patient_id_obx': 'OBXMRN', 'patient_id_pid': 'P1', 'source': 1},
 {'visit_to_bed': {'obs': 2, 'pid_conflict': 1, 'rows': 1, 'unchanged': 1}}),
    },
    # DV-12
    'empty_pid_only': {
        '0.1.0': ('vitals', 1, ['', ''], {'pid': ''}),
        '0.1.5': ('vitals', 1, ['', ''], {'pid': ''}),
        '0.2.0': ('vitals', 1, ['', ''], {'pid': ''}),
        # ISS-145 (DV-12 done): no pid, no visit_to_bed row; the bed row is kept; counted (and warned)
        'core': ('vitals', None, 1, [], {'patient_id': '<absent>'}, {'visit_to_bed': {'dropped_no_pid': 1}}),
    },
    # DV-12
    'empty_pid_with_obx_pid': {
        '0.1.0': ('vitals', 2, ['', 'OBXMRN'], {'pid': ''}),
        '0.1.5': ('vitals', 2, ['', 'OBXMRN'], {'pid': ''}),
        '0.2.0': ('vitals', 2, ['', 'OBXMRN'], {'pid': ''}),
        # ISS-145 (DV-12 done, O-5): the PID observation is dropped, the OBX-code one stands on its own id
        'core': ('vitals', None, 2, ['OBXMRN'], {'patient_id': 'OBXMRN', 'patient_id_obx': 'OBXMRN', 'patient_id_pid': None},
 {'visit_to_bed': {'dropped_no_pid': 1, 'obs': 1, 'rows': 1}}),
    },
    # DV-13
    'profile_names': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'profile': ''}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'profile': ''}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'profile': ''}),
        # ISS-144 (DV-13 done): profile is Outputs.profile metadata, not a row column; MSH-3/4 whole, MSH-11 c1
        'core': ('vitals', None, 1, ['P1'], {'profile': '<absent>', 'msg_profile': None, 'sending_app': 'SYNTH',
                                             'sending_facility': 'TESTHOSP', 'processing_id': 'P'}, {}),
    },
    # DV-13
    'msh_whole_fields': {  # composite MSH-3/4/11/21: the baselines raise; hl7core keeps the whole fields
        '0.1.0': ('err', 'TypeError'),
        '0.1.5': ('err', 'TypeError'),
        '0.2.0': ('err', 'TypeError'),
        'core': ('vitals', None, 1, ['P1'], {'msg_profile': 'PRF^9~IHE', 'sending_app': 'SYNTH^1',
                                             'sending_facility': 'TESTHOSP^2~X', 'processing_id': 'P'}, {}),
    },
    # DV-14
    'hospital_pv1_vs_msh4': {
        '0.1.0': ('adt', 1, ['P1'], {'hospital': 'EUH'}),
        '0.1.5': ('adt', 1, ['P1'], {'hospital': 'EUH'}),
        '0.2.0': ('adt', 1, ['P1'], {'hospital': 'EUH'}),
        # ISS-144: hospital_pv1 (a duplicate of hospital) dropped, hospital_msh4 -> sending_facility (MSH-4 whole)
        'core': ('adt', None, 1, ['P1'], {'hospital': 'EUH', 'hospital_msh4': '<absent>', 'hospital_pv1': '<absent>',
                                          'sending_facility': 'TESTHOSP'}, {}),
    },
    # DV-15
    'visit_pid18_and_pv119': {
        '0.1.0': ('adt', 1, ['P1'], {'visit_id': 'V1'}),
        '0.1.5': ('adt', 1, ['P1'], {'visit_id': 'V1'}),
        '0.2.0': ('adt', 1, ['P1'], {'visit_id': 'V1'}),
        # ISS-507 (plan N1, N3): the visit ID rule of the shipped site (options.visit_id_sources default: PV1-19, then PID-18)
        'core': ('adt', None, 1, ['P1'], {'visit_id': 'VPV', 'visit_id_pid18': 'V1', 'visit_id_pv119': 'VPV'}, {}),
    },
    # DV-15
    'visit_pv119_only': {
        '0.1.0': ('adt', 1, ['P1'], {'visit_id': 'VPV'}),
        '0.1.5': ('adt', 1, ['P1'], {'visit_id': 'VPV'}),
        '0.2.0': ('adt', 1, ['P1'], {'visit_id': 'VPV'}),
        'core': ('adt', None, 1, ['P1'], {'visit_id': 'VPV', 'visit_id_pid18': None, 'visit_id_pv119': 'VPV'}, {}),
    },
    # DV-16
    'channel_id_obx4_obx21': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'channel': 'MDC_TEMP', 'channel_id': '1.2.3.4:SUB'}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'channel': 'MDC_TEMP', 'channel_id': '1.2.3.4:SUB'}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'channel': 'MDC_TEMP', 'channel_id': '1.2.3.4:SUB'}),
        # ISS-144 (DV-16 done): OBX-3/4/21 whole as obx_id/obx_subid/obx_instance_id; no composite channel_id
        'core': ('vitals', None, 1, ['P1'], {'channel': 'MDC_TEMP', 'obx_id': '150364^MDC_TEMP^MDC', 'obx_subid': '1.2.3.4',
                                             'obx_instance_id': 'SUB', 'channel_id': '<absent>'}, {}),
    },
    # DV-16
    'alarm_code': {
        '0.1.0': ('alarm', 1, ['P1'], {'channel': 'MDC_EVT_ALARM', 'channel_id': ':'}),
        '0.1.5': ('alarm', 1, ['P1'], {'channel': 'MDC_EVT_ALARM', 'channel_id': ':'}),
        '0.2.0': ('alarm', 1, ['P1'], {'channel': 'MDC_EVT_ALARM', 'channel_id': ':'}),
        # ISS-144 (DV-16 done): alarm `channel` like the other kinds, OBX-3 whole in obx_id (no `code`), no ":" sentinel
        'core': ('alarm', None, 1, ['P1'], {'channel': 'MDC_EVT_ALARM', 'obx_id': '196616^MDC_EVT_ALARM^MDC', 'obx_subid': None,
                                            'obx_instance_id': None, 'code': '<absent>'}, {}),
    },
    # DV-17
    'duplicate_channel': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'values': ['40.2']}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'values': ['40.2']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'values': ['40.2']}),
        'core': ('vitals', None, 2, ['P1'], {'value': 39.099998474121094}, {}),
    },
    # DV-18
    'waveform_two_channels': {
        '0.1.0': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_II', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['3', '4']}),
        '0.1.5': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_II', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['3', '4']}),
        '0.2.0': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_II', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['3', '4']}),
        'core': ('waveform', None, 2, ['P1'], {'channel': 'MDC_ECG_LEAD_I', 'nsamp': '<absent>', 'sample_period_ms': None,
                                               'samples': [1.0, 2.0], 'samples_text': None}, {}),  # ISS-144: nsamp dropped
    },
    # DV-18
    'waveform_no_period': {
        '0.1.0': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_I', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['1', '2']}),
        '0.1.5': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_I', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['1', '2']}),
        '0.2.0': ('waveform', 1, ['P1'], {'channel': 'MDC_ECG_LEAD_I', 'nsamp': 2, 'pd_samp_ms': None, 'values': ['1', '2']}),
        'core': ('waveform', None, 1, ['P1'], {'channel': 'MDC_ECG_LEAD_I', 'nsamp': '<absent>', 'sample_period_ms': None,
                                               'samples': [1.0, 2.0], 'samples_text': None}, {}),
    },
    # DV-19
    'inexact_decimal': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'values': ['0.1']}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'values': ['0.1']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'values': ['0.1']}),
        'core': ('vitals', None, 1, ['P1'], {'value_text': None, 'value': 0.10000000149011612}, {}),  # ISS-144: value_text
    },
    # DV-19
    'wide_integer': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'values': ['123456789012']}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'values': ['123456789012']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'values': ['123456789012']}),
        'core': ('vitals', None, 1, ['P1'], {'value_text': '123456789012', 'value': 123456790528.0}, {'numbers': {'first_too_wide_pos': 261, 'too_wide': 1}}),  # ISS-223 (index 0 hidden as zero)
    },
    # DV-19
    'non_numeric_nm': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'values': ['abc']}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'values': ['abc']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'values': ['abc']}),
        'core': ('vitals', None, 1, ['P1'], {'value_text': 'abc', 'value': None}, {'numbers': {'bad': 1}}),
    },
    # DV-19
    'multi_token': {  # more than one OBX-5 token: value = the first, value_text = OBX-5 whole (ISS-144)
        '0.1.0': ('vitals', 1, ['P1', ''], {'values': ['5', '6']}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'values': ['5', '6']}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'values': ['5', '6']}),
        'core': ('vitals', None, 1, ['P1'], {'value': 5.0, 'value_text': '5^6'}, {}),
    },
    # DV-20
    'separators_hash': {
        '0.1.0': ('err', 'AttributeError'),
        '0.1.5': ('err', 'AttributeError'),
        '0.2.0': ('err', 'AttributeError'),
        'core': ('vitals', None, 1, ['P1'], {'channel': 'MDC_TEMP', 'patient_id': 'P1'}, {}),
    },
    # DV-20
    'two_msh': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'control_id': 'C2'}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'control_id': 'C2'}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'control_id': 'C2'}),
        'core': ('', 'multiple_msh', 0, [], {'control_id': '<absent>'}, {'errors': {'multiple_msh': 1}}),
    },
    # DV-21
    'two_obr_kinds': {
        '0.1.0': ('vitals', 2, ['P1', ''], {'msg_type': 'monitoring of patient'}),
        '0.1.5': ('vitals', 2, ['P1', ''], {'msg_type': 'monitoring of patient'}),
        '0.2.0': ('vitals', 2, ['P1', ''], {'msg_type': 'monitoring of patient'}),
        'core': ('vitals', None, 2, ['P1'], {'service': '196616^MDC_EVT_ALARM^SCT'}, {}),  # ISS-144: OBR-4 whole
    },
    # DV-22
    'oru_code_in_orm': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # ISS-146 (DV-22 done): unknown -> message_unrouted (whole MSH-9 in hl7_type) and a warning
        'core': ('unknown', None, 0, [], {'service': '<absent>'},
                 {'errors': {'unknown_kind': 1}, 'message_unrouted': [('unknown_kind', 'ORM^O01', False)]}),
    },
    # DV-23
    'missing_pid': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # bed rows kept, no visit_to_bed row (Q36, ISS-137); the dropped PID observation is counted (ISS-145, F14)
        'core': ('vitals', None, 1, [], {'patient_id': '<absent>'}, {'visit_to_bed': {'dropped_no_pid': 1}}),
    },
    # DV-23
    'adt_missing_pid': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # Q36, ISS-137; the rejected message is kept in message_error (ISS-146)
        'core': ('', 'missing_pid', 0, [], {'patient_id': '<absent>'},
                 {'errors': {'missing_pid': 1}, 'message_error': [('missing_pid', 'ADT^A01', False)]}),
    },
    # DV-23
    'missing_pv1': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # ISS-476: no bed is no change of the visit-to-bed mapping: no visit_to_bed row (counted unchanged)
        'core': ('vitals', None, 1, [], {'bed_id': None}, {'errors': {'missing_segment': 1}}),
    },
    # DV-23
    'adt_missing_pv1': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('adt', None, 1, [], {'bed_id': None}, {'errors': {'missing_segment': 1}}),
    },
    # DV-24
    'event_msh_vs_evn': {
        '0.1.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.1.5': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.2.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        # ISS-144 (DV-24 done): event_code = MSH-9 c2 else EVN-1, event_time_ns = EVN-2; the candidate columns are gone
        'core': ('adt', None, 1, ['P1'], {'event_code': 'A01', 'event_time_ns': 1704182645000000000, 'event_code_evn': '<absent>',
                                          'event_code_msh': '<absent>'}, {}),
    },
    # DV-24
    'event_no_evn': {
        '0.1.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.1.5': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.2.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        'core': ('adt', None, 1, ['P1'], {'event_code': 'A01', 'event_time_ns': None, 'event_code_evn': '<absent>',
                                          'event_code_msh': '<absent>'}, {}),
    },
    # DV-25
    'v2b_patient_and_visit': {  # ISS-144 (DV-25 done): patient and visit ids, raw PID-3/PID-5, bed_raw on visit_to_bed
        '0.1.0': ('vitals', 1, ['P1', ''], {'pid': 'P1', 'visit_id': 'VPV'}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'pid': 'P1', 'visit_id': 'VPV'}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'pid': 'P1', 'visit_id': 'VPV'}),
        'core': ('vitals', None, 1, ['P1'], {'patient_id': 'P1', 'patient_id_raw': 'P1', 'visit_id': 'VPV', 'visit_id_pv119': 'VPV',
                                             'patient_name': 'LEE^ANN', 'event_code': None, 'bed_raw': 'EUH-4TN-T434'},
                 {'visit_to_bed': {'obs': 1, 'rows': 1}}),
    },
    # DV-25
    'v2b_adt_event_code': {  # ISS-144 (F11): the ADT event code on the visit_to_bed row (a discharge is distinguishable)
        '0.1.0': ('adt', 1, ['P1'], {'pid': 'P1', 'hl7_type': ['ADT', 'A03']}),
        '0.1.5': ('adt', 1, ['P1'], {'pid': 'P1', 'hl7_type': ['ADT', 'A03']}),
        '0.2.0': ('adt', 1, ['P1'], {'pid': 'P1', 'hl7_type': ['ADT', 'A03']}),
        # ISS-476: an A03 alone has no stay to end (no row, unchanged); after a start it is an end row with event_code A03
        'core': ('adt', None, 1, [], {'event_code': 'A03', 'patient_id_raw': '<absent>', 'patient_name': '<absent>'},
                 {'visit_to_bed': {'obs': 1, 'unchanged': 1}}),
    },
    # DV-26
    'bed_raw_patient_class': {
        '0.1.0': ('adt', 1, ['P1'], {'bed_id': 'T434-01', 'bed_raw': '<absent>', 'patient_class': '<absent>'}),
        '0.1.5': ('adt', 1, ['P1'], {'bed_id': 'T434-01', 'bed_raw': '<absent>', 'patient_class': '<absent>'}),
        '0.2.0': ('adt', 1, ['P1'], {'bed_id': 'T434-01', 'bed_raw': '<absent>', 'patient_class': '<absent>'}),
        'core': ('adt', None, 1, ['P1'], {'bed_id': 'T434-01', 'bed_raw': 'EUH-4TN-T434', 'patient_class': 'I'}, {}),
    },
    # DV-29
    'pid5_three_components': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # ISS-142: pid_5 total; ISS-144 (DV-29 done): PID-5 whole (all repetitions) in patient_name
        'core': ('adt', None, 1, ['P1'], {'given_name': 'ANN', 'middle_initial': 'Q', 'patient_name': 'LEE^ANN^Q'}, {}),
    },
    # DV-29
    'pid5_seven_components': {
        '0.1.0': ('adt', 1, ['P1'], {'first_name': 'ANN', 'middle_initial': ''}),
        '0.1.5': ('adt', 1, ['P1'], {'first_name': 'ANN', 'middle_initial': ''}),
        '0.2.0': ('adt', 1, ['P1'], {'first_name': 'ANN', 'middle_initial': ''}),
        'core': ('adt', None, 1, ['P1'], {'given_name': 'ANN', 'middle_initial': 'Q', 'patient_name': 'LEE^ANN^Q^^^^L'}, {}),
    },
    # DV-30
    'hl7_type_raw': {
        '0.1.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.1.5': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        '0.2.0': ('adt', 1, ['P1'], {'hl7_type': ['ADT', 'A01']}),
        'core': ('adt', None, 1, ['P1'], {'hl7_type': 'ADT^A01'}, {}),
    },
    # DV-34
    'empty_fields': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'end_t': -9223372036854775808, 'middle_initial': '', 'ref_range': '', 'src': '', 'visit_id': ''}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'end_t': -9223372036854775808, 'middle_initial': '', 'ref_range': '', 'src': '', 'visit_id': ''}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'end_t': -9223372036854775808, 'middle_initial': '', 'ref_range': '', 'src': '', 'visit_id': ''}),
        'core': ('vitals', None, 1, ['P1'], {'middle_initial': None, 'obr_end_ns': 1704182645000000000, 'ref_range': None, 'src': None, 'visit_id': None}, {}),  # ISS-143 (DV-41): empty OBR-8 = OBR-7
    },
    # DV-35
    'vitals_columns': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'nsamp': 1, 'pd_samp_ms': None}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'nsamp': 1, 'pd_samp_ms': None}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'nsamp': 1, 'pd_samp_ms': None}),
        'core': ('vitals', None, 1, ['P1'], {'nsamp': '<absent>', 'pd_samp_ms': '<absent>'}, {}),
    },
    # DV-36
    'vitals_patient_observations': {
        '0.1.0': ('vitals', 1, ['P1', ''], {'pid': 'P1'}),
        '0.1.5': ('vitals', 1, ['P1', ''], {'pid': 'P1'}),
        '0.2.0': ('vitals', 1, ['P1', ''], {'pid': 'P1'}),
        'core': ('vitals', None, 1, ['P1'], {'patient_id': 'P1'}, {'visit_to_bed': {'obs': 1, 'rows': 1}}),
    },
    # DV-37
    'orm_message': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # ISS-146 (DV-22/DV-37 done): kept in message_unrouted
        'core': ('unknown', None, 0, [], {'control_id': '<absent>'},
                 {'errors': {'unknown_kind': 1}, 'message_unrouted': [('unknown_kind', 'ORM^O01', False)]}),
    },
    # DV-37
    'empty_message': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        # ISS-146 (DV-37 merged into DV-22, done): the unusable text is kept in message_error
        'core': ('', 'parse', 0, [], {}, {'errors': {'parse': 1}, 'message_error': [('parse', None, False)]}),
    },
    # DV-37
    'garbage_message': {
        '0.1.0': ('err', 'ValueError'),
        '0.1.5': ('err', 'ValueError'),
        '0.2.0': ('err', 'ValueError'),
        'core': ('', 'parse', 0, [], {}, {'errors': {'parse': 1}, 'message_error': [('parse', None, False)]}),
    },
    # DV-38
    'bed_unparseable': {
        '0.1.0': ('err', 'IndexError'),
        '0.1.5': ('err', 'IndexError'),
        '0.2.0': ('err', 'IndexError'),
        'core': ('vitals', None, 1, ['P1'], {'bed_id': None, 'bed_raw': 'ZZZ'}, {'errors': {'recipe': 1}}),
    },
}


# ------------------------------------------------------------------ sequences and file-level rows
NEVER = -9223372036854775808  # the baselines' open-ended stay sentinel
STAY_SEQ = [adt("A01", "A1", "20240102030005-0500", p="P1", visit="V1"), adt("A08", "A2", "20240102031005-0500", p="P2", visit="V1"),
            adt("A08", "A3", "20240102032005-0500", p="P1", visit="V1"), adt("A08", "A4", "20240102033005-0500", p="P1", visit="V2")]
E0 = 1704182405000000000  # 20240102030005-0500


# frugal: verifies ISS-133
@pytest.mark.parametrize("v", H.VERSIONS)
def test_dv09_dv10_dv25_baseline_stays(v):
    """DV-09/10/25: update_patient_info keeps the first stay per patient; A,B,A and a new visit_id add no stay."""
    st = H.ref_stays(v, *STAY_SEQ)
    open_end = "" if v == "0.1.0" else NEVER  # v0.1.0 leaves an empty string where later versions use INT64_MIN
    want = [("P1", "V1", E0, E0 + 600 * 10**9), ("P2", "V1", E0 + 600 * 10**9, open_end)]
    assert [(r["pid"], r["visit_id"], r["start_t"], r["end_t"]) for r in st["history"]] == want
    assert [(r["pid"], r["start_t"]) for r in st["current"]] == [("P2", E0 + 600 * 10**9)]


# frugal: verifies ISS-133
def test_dv09_dv10_dv25_core_has_no_stays():
    """DV-09/10/25: hl7core keeps no stays, one visit_to_bed row per change (ISS-476): P1 starts; P2 in the bed ends P1 (displaced)
    and starts; P1 back ends P2 and starts; P1's new visit V2 in the bed its visit V1 holds ends V1 and starts V2 (owner decision
    2026-11-23: placements are keyed on the visit, ISS-502)."""
    assert H.core_seq(*STAY_SEQ) == [("P1", "V1", "T434-01", E0), ("P1", "V1", "T434-01", E0 + 600 * 10**9),
                                     ("P2", "V1", "T434-01", E0 + 600 * 10**9), ("P2", "V1", "T434-01", E0 + 1200 * 10**9),
                                     ("P1", "V1", "T434-01", E0 + 1200 * 10**9), ("P1", "V1", "T434-01", E0 + 1800 * 10**9),
                                     ("P1", "V2", "T434-01", E0 + 1800 * 10**9)]


# frugal: verifies ISS-476
def test_collapse_applies_the_change_rule_to_baseline_observations():
    """Q6: the baseline's per-observation rows of one message, collapsed as hl7core's visit_to_bed (no bed, repeats, ends)."""
    bed = {"hospital": "EUH", "bed_unit": "4TN", "bed_id": "T434-01"}
    p1, p2, nobed = dict(bed, pid="P1"), dict(bed, pid="P2"), {"pid": "P1", "hospital": "", "bed_unit": "", "bed_id": ""}
    assert H.collapse([p1, p1, nobed, p2], "A01") == [p1, p2]
    assert H.collapse([p1], "A03") == [] and H.collapse([p1], "A05") == []
    assert H.collapse([p1, dict(p1, pid="")]) == [p1, dict(p1, pid="")]   # DV-12: an empty pid stays a difference
    assert H._event({"rows": [{"hl7_type": ["ADT", "A11"]}]}) == "A11" and H._event({"rows": []}) is None


_VERIFY = ("from hl7lite.hl7_io import read_hl7_file\n"
           "read_hl7_file(sys.argv[1], sys.argv[2], sys.argv[3], verify_message=True)\n"
           "print('OK')")


# frugal: verifies ISS-133
@pytest.mark.parametrize("v", H.VERSIONS)
def test_dv31_baseline_verify_message_runs(v, tmp_path):
    """DV-31: v0.1.5/v0.2.0 verify; v0.1.0 raises TypeError (len(NaT)) on a vitals message with an empty OBR-8."""
    p = tmp_path / "f-1.hl7"
    p.write_text(vitals() + "\n\n")
    assert H.ref_py(v, _VERIFY, str(p), str(tmp_path / "h.parquet"), str(tmp_path / "c.parquet")) == ("ERR:TypeError" if v == "0.1.0" else "OK")


# frugal: verifies ISS-147
def test_dv31_core_verify_message_warns_and_continues(tmp_path):
    """DV-31 (core side): compat warns that verify_message is unsupported and still reads the file."""
    from tests.python.hl7core_py import compat
    p = tmp_path / "f-1.hl7"
    p.write_text(vitals() + "\n\n")
    with pytest.warns(UserWarning, match="verify_message is not supported by hl7core"):
        data, _ = compat.read_hl7_file(str(p), str(tmp_path / "h.parquet"), str(tmp_path / "c.parquet"), verify_message=True)
    assert data


# frugal: verifies ISS-133
def test_dv33_seg_id_is_not_a_core_row_column():
    """DV-33: the baselines add seg_id in extract_bed_channel_data; hl7core rows (and compat only) carry no such column."""
    for v in H.VERSIONS:
        assert "'seg_id': int(seg_id)" in (H.ref_dir(v) / "hl7lite" / "hl7_io.py").read_text()
    assert not any("seg_id" in r for r in core(vitals())[0]["rows"])


# frugal: verifies ISS-147
def test_dv33_compat_extract_has_no_seg_id():
    """DV-33 (core side): compat extract_bed_channel_data adds dir/file but no seg_id."""
    from tests.python.hl7core_py import compat
    compat.get_profile()
    rows = compat.extract_bed_channel_data(compat.hl7_data_factory(compat.HierarchicalMessage(vitals())), "d", "f-5.hl7", 5)
    assert rows and not any("seg_id" in r for r in rows) and rows[0]["dir"] == "d"


# frugal: verifies ISS-147
def test_dv17_compat_one_row_per_obx():
    """DV-17 (core side): compat keeps both same-code OBX (the baselines keep only the last)."""
    from tests.python.hl7core_py import compat
    compat.get_profile()
    rows = compat.hl7_data_factory(compat.HierarchicalMessage(vitals(obx=(nm("39.1"), nm("40.2"))))).to_row_dicts()
    assert [r["values"] for r in rows] == [["39.1"], ["40.2"]]


# frugal: verifies ISS-147
def test_dv09_compat_update_patient_info_passes_through():
    """DV-09 (core side): compat update_patient_info keeps every observation; stays are neither closed nor first-only."""
    from tests.python.hl7core_py import compat
    base ={"hospital": "H", "bed_unit": "U", "bed_id": "B", "visit_id": "V", "first_name": "", "last_name": "",
            "middle_initial": "", "end_t": NA}
    obs = [dict(base, pid=p, start_t=t) for p, t in (("P1", 1), ("P2", 2), ("P1", 3))]
    hist, cur, nxt = compat.update_patient_info(None, None, obs)
    assert [(r.pid, r.start_t) for r in hist.itertuples()] == [("P1", 1), ("P2", 2), ("P1", 3)]
    assert [r["end_t"] for r in cur[("H", "U", "B")]] == [NA, NA, NA]


# ------------------------------------------------------------------ corpus sweep
NA = -9223372036854775808


def classify(fname, fld, a, b):
    """Register row of a field-level difference between a baseline row and the hl7core row, or None (unclassified)."""
    if fld == "profile":
        return "DV-13"
    if fld == "hl7_type":
        return "DV-30"
    if b is None and a in ("", NA):
        return "DV-34"
    if fld in ("pd_samp_ms", "nsamp") and b == "<absent>":
        return "DV-35"
    if fld in ("channel", "channel_id") and b == "<absent>":
        return "DV-16"
    if fld in ("values", "pd_samp_ms"):
        return "DV-19"
    if fld == "msg_type" and isinstance(b, str) and H.service_name(b) == a:  # ISS-144: service = OBR-4 whole
        return "DV-02"
    if fld == "UoM" and isinstance(b, str) and a in b.split("~", 1)[0].split("^"):  # ISS-144: unit = OBX-6 whole (O-3)
        return "DV-44"
    if fld == "n_rows":
        return "DV-17"
    if fld == "n_pats":
        return "DV-36"
    if fld == "kind" and a == "error:AttributeError" and fname == "repeats.hl7":
        return "DV-02"
    if fld == "kind" and a == "error:KeyError":
        return "DV-01"
    return None


# What each baseline differs on across eval/tests/fixtures/*.hl7 and eval/benches/corpus/*.hl7 (synthetic; first 150 messages per file),
# as (register row, field). Core-wide: a new entry means a new difference: add a DV row, then pin it.
_COMMON = {("DV-13", "profile"), ("DV-30", "hl7_type"), ("DV-34", "visit_id"), ("DV-34", "middle_initial"), ("DV-34", "src"),
           ("DV-34", "ref_range"), ("DV-34", "UoM"), ("DV-34", "obx_start_t"), ("DV-34", "pat.visit_id"),
           ("DV-34", "pat.middle_initial"), ("DV-35", "pd_samp_ms"), ("DV-35", "nsamp"),
           ("DV-16", "channel_id"), ("DV-19", "values"), ("DV-17", "n_rows"), ("DV-36", "n_pats"),
           # ISS-144: `service` = OBR-4 whole vs msg_type = its component 2; alarm rows now carry `channel` (no DV-16 there)
           ("DV-02", "msg_type")}
SWEEP = {"0.1.0": _COMMON | {("DV-02", "kind"), ("DV-01", "kind")}, "0.1.5": _COMMON, "0.2.0": _COMMON}


# bench *_edge.hl7 fixtures (records_edge, extract_edge, ...) are deliberately malformed (rejects), not differential corpora


def _sweep_files():
    fx = [f for f in sorted((H.ROOT / "eval/tests/fixtures").glob("*.hl7")) if not f.name.endswith("_edge.hl7")]
    return fx + sorted((H.ROOT / "eval/benches/corpus").glob("*.hl7"))


# frugal: verifies ISS-133
@pytest.mark.parametrize("v", [pytest.param(x, marks=pytest.mark.slow) for x in H.VERSIONS])  # ~14 s each
def test_corpus_sweep_every_difference_is_a_register_row(v):
    seen, unclassified = set(), []
    for f in _sweep_files():
        text = f.read_text().replace("\r\n", "\n").replace("\r", "\n")
        msgs = [m for m in text.split("\n\n") if m][:150]
        if not msgs:
            continue
        R, C = H.ref(v, *msgs), core(*msgs)
        for r, c in zip(R, C):
            for fld, a, b in H.diff(r, c):
                dv = classify(f.name, fld, a, b)
                (seen.add((dv, fld)) if dv else unclassified.append((f.name, fld, a, b)))
    assert not unclassified, unclassified[:5]
    assert seen == SWEEP[v]
