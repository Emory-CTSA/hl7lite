from hl7lite.hl7_tokenizer import tokenize_hl7_message, FIELD_SEPARATOR
import os
from hl7lite.hl7_ds import HierarchicalMessage, HL7ORUData, HL7ADTData, hl7_data_factory
from hl7lite.hl7_aecg_test import _verify_hl7_msg
from hl7lite.hl7_datatypes import missing_values
from hl7lite.hl7_time import TimeStream
import pandas as pd
import numpy as np
import json

import logging
log = logging.getLogger(__name__)

# %%
# process the HL7ECGData, and returns
# dict of bed, channel (OBX) to tuple of (obr start, obr end, OBR src, obx count, obx samples)
def extract_bed_channel_data(msg: HL7ORUData, dirname: str, filename: str, seg_id: int = -1):
    waveforms = []
    file_common = {
        'seg_id': int(seg_id),
        'dir': dirname,
        'file': filename
    }
    
    for d in msg.to_row_dicts(time_as_epoch=True):  # frugal: REQ-020 epoch ns internally (ISS-120)
        # frugal: REQ-068  rows carry first_name/last_name; the parquet schema and the merge use pat_fn/pat_ln (R-02).
        if 'first_name' in d:
            d['pat_fn'] = d.pop('first_name')
        if 'last_name' in d:
            d['pat_ln'] = d.pop('last_name')
        d.update(file_common)
        waveforms.append(d)
        
    return waveforms


 
class _CoreMsg:
    """One message's hl7core rows, standing in for an HL7*Data object in read_hl7_file (ISS-107)."""
    def __init__(self, kind, rows):
        self.is_adt = kind == "adt"
        self._rows = rows

    def to_row_dicts(self, time_as_epoch: bool = False):
        if not time_as_epoch:
            return [dict(r) for r in self._rows]
        return [{k: _epoch_or_missing(v) if k in _TIME_COLS else v for k, v in r.items()} for r in self._rows]


_TIME_COLS = ('msh_time', 'start_t', 'end_t', 'obx_start_t')


def _epoch_or_missing(t):
    """datetime-like / NaT / int -> int epoch ns, missing_values[int] when missing (the time_as_epoch convention)."""
    v = _to_epoch_ns(t)
    return missing_values[int] if v is None else v


def _convert_core(messages: list, hl7_file: str, verify_message: bool):
    """hl7core path of read_hl7_file: (converted, pat_infos). A message hl7core rejects is logged and skipped
    (design D8: the Python path raises for some of them)."""
    from hl7lite.hl7_core_path import CoreRows
    msgs = [m for m in messages if len(m.strip()) > 0]
    converted, pat_infos = [], []
    for i, (kind, err, rows, pats) in enumerate(CoreRows().extract(msgs)):
        if err:
            log.error(f"in file {hl7_file}, message {i}: hl7core {err}")
            continue
        if verify_message and kind != "adt":
            parsed, segnames = tokenize_hl7_message(msgs[i])
            verify_result = _verify_hl7_msg(hl7_data_factory(HierarchicalMessage(parsed, segnames)))
            if len(verify_result['errs']) > 0:
                log.error(f"Types: {verify_result['wavetypes']}:  {verify_result['errs']}")
            if len(verify_result['warns']) > 0:
                log.warning(f"Types: {verify_result['wavetypes']}:  {verify_result['warns']}")
        converted.append(_CoreMsg(kind, rows))
        pat_infos.extend(pats)
    return converted, pat_infos


_OPEN_END = missing_values[int]  # INT64_MIN: open-ended stay


def _to_epoch_ns(t):
    """datetime-like or int epoch ns -> int epoch ns; None when missing."""
    if t is None or pd.isna(t):
        return None
    if isinstance(t, (int, np.integer)):
        return None if t == _OPEN_END else int(t)
    return int(pd.Timestamp(t).value)


_PAT_COLS = {'hospital': object, 'bed_unit': object, 'bed_id': object, 'pid': object, 'visit_id': object,
             'first_name': object, 'last_name': object, 'middle_initial': object,
             'start_t': np.int64, 'end_t': np.int64}


def _empty_patients():
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _PAT_COLS.items()})


def _epoch_stays(df):
    """start_t / end_t as int64 epoch ns (missing -> missing_values[int]); None passes through."""
    if df is None:
        return None
    df = df.copy()
    for c in ('start_t', 'end_t'):
        if c in df.columns and df[c].dtype != np.int64:
            df[c] = np.array([_epoch_or_missing(v) for v in df[c]], dtype=np.int64)
    return df


#%%
# frugal: REQ-068
def read_hl7_file(hl7_file: str, history_fn: str, current_fn: str, verify_message:bool = False, engine: str = None):
    """engine: hl7lite.hl7_core_path.selected_engine (HL7LITE_ENGINE: auto | hl7core | python)."""
    from hl7lite.hl7_core_path import selected_engine
    use_core = selected_engine(engine) == "hl7core"
    segment_id = int(hl7_file.split('-')[-1].split('.')[0])
    data = []
    pat_infos = []
    count = 0
    
    with open(hl7_file, 'r') as file:
                        
        # read the whole file
        file_content = file.read()
            
        # next split the file_content by double newlines
        # the double newlines are of the format \r\n\r\n or \n\n, but never \r\r
        # we do not see double newlines within a message between segments, only \r\n, \r, or \n
        # note that some tools only accept \r as line terminator.  ours does not have this limitation.
        # approach for split is to convert \r\n to \n, then target \n\n
        # should be faster than using regex.
        messages = file_content.replace('\r\n', '\n').replace('\r', '\n').split('\n\n')
        # messages = message_separator.split(file_content)
            
        converted = []
        stream = TimeStream()  # frugal: REQ-020 fold state of this file's message stream (hl7core: one per CoreRows)
        if use_core:
            converted, pat_infos = _convert_core(messages, hl7_file, verify_message)
            messages = []
        for msg in messages:
            if len(msg.strip()) <= 0:  # empty or whitespace-only chunk: skip silently
                log.debug(f"in file {hl7_file}: skipping blank chunk")
                continue
            
            # tokenize_hl7_message works has to split the segments anyways, so dont bother split then rejoin.
            # segs = segment_separator.split(msg)
            # hl7_msg = '\r'.join(segs)
            
            # parsed is the dict of segments.  segnames is name of hl7 segments.
            parsed, segnames = tokenize_hl7_message(msg)
            
            # first organize the parsed data
            omsg = HierarchicalMessage(parsed, segnames)
            
            # then extract the data and metadata.
            try:
                data_msg = hl7_data_factory(omsg, stream)
            except ValueError as e:
                log.error(f"in file {hl7_file}, message {count}: {e}")
                continue

            if verify_message and (not isinstance(data_msg, HL7ADTData)):
                verify_result = _verify_hl7_msg(data_msg)
                if len(verify_result['errs']) > 0:
                    log.error(f"Types: {verify_result['wavetypes']}:  {verify_result['errs']}")
                if len(verify_result['warns']) > 0:
                    log.warning(f"Types: {verify_result['wavetypes']}:  {verify_result['warns']}")

                    
            converted.append(data_msg)
            
            # extract patient information
            info_dicts = data_msg.get_pid_loc_mapping()
            pat_infos.extend(info_dicts)
        
                
    # open history of past patient info
    if os.path.exists(history_fn):
        history_df = pd.read_parquet(history_fn, engine='fastparquet')
    else:
        history_df = None
    # this represents the starting point of the current period
    if os.path.exists(current_fn):
        current_df = pd.read_parquet(current_fn, engine='fastparquet')
    else:
        current_df = None

    # update the patient info
    history_df, bed_to_pat, next_df = update_patient_info(history_df, current_df, pat_infos)

    # write out
    history_df.to_parquet(history_fn, engine='fastparquet', compression='snappy', index=False)
    next_df.to_parquet(current_fn, engine='fastparquet', compression='snappy', index=False)

    # extract bed info, including using patient info.
    for data_msg in converted:    
                    
        # extract the channel info
        if not isinstance(data_msg, HL7ADTData) and not getattr(data_msg, "is_adt", False):
            data_dict = extract_bed_channel_data(data_msg, dirname = os.path.basename(os.path.dirname(hl7_file)), filename = os.path.basename(hl7_file), seg_id = segment_id)
            
            # look up in current_df the patient id, name, visit id, etc.
            if (bed_to_pat is not None):
                for ddict in data_dict:
                    # get the patient info for this bed
                    bed_key = (ddict['hospital'], ddict['bed_unit'], ddict['bed_id'])
                    # patient stays are epoch ns ints; rows hold datetimes.  compare in epoch ns.
                    start_t = _to_epoch_ns(ddict['start_t'])
                    if (start_t is not None) and (bed_key in bed_to_pat):
                        for pat_info in bed_to_pat[bed_key]:
                            pstart = pat_info['start_t']
                            pend = pat_info['end_t']
                            
                            if (pstart <= start_t) and ((pend is None) or pd.isna(pend) or (pend == _OPEN_END) or (start_t < pend)):
                                # this is the patient info for this bed
                                ddict['pid'] = pat_info['pid'] if ddict['pid'] == missing_values[str] else ddict['pid']
                                ddict['visit_id'] = pat_info['visit_id'] if ddict['visit_id'] == missing_values[str] else ddict['visit_id']
                                ddict['pat_fn'] = pat_info['first_name'] if ddict['pat_fn'] == missing_values[str] else ddict['pat_fn']
                                ddict['pat_ln'] = pat_info['last_name'] if ddict['pat_ln'] == missing_values[str] else ddict['pat_ln']
                    # else no patient info, no change.

            data.extend(data_dict)
                        
        count += 1
    log.info(f"Read {count} HL7 messages with total of {len(data)} waveforms from {hl7_file}")
    return data, pat_infos


def _join_field(v):
    """Field value -> text: components joined by '^'; a repeating field (list of lists) by '~'. frugal: REQ-068"""
    if not isinstance(v, list):
        return v
    if len(v) > 0 and all(isinstance(e, list) for e in v):
        return '~'.join(_join_field(e) for e in v)
    return '^'.join(_join_field(e) if isinstance(e, list) else str(e) for e in v)


#%%
def _extract_field(target_segment: list, target_field: int):
    # filter for the target fields
    if target_field is not None:
        # log.debug(f"extracting fields {fields} from segment {segment} in {hl7_file}")
        output = target_segment[target_field] if (len(target_segment) > target_field) else ''
        output = _join_field(output)
    else:
        # log.debug(f"extracting all fields from segment {segment} in {hl7_file}")
        output = []
        for segf in target_segment:
            output.append(_join_field(segf))
        output = '|'.join(output)
    return output

#%%
def read_hl7_file_for_segment(hl7_file: str, fields: list = None, verify_message:bool = False) -> list:

    # log.debug(f"reading {hl7_file} for fields '{fields}'.")

    # organize the target fields a bit.
    target_fields = {}
    for field in fields:
        tokens = field.split(".")
        segment = tokens[0].upper()
        if len(tokens) == 1:
            f = None
        else:
            f = int(tokens[1])

        if segment not in target_fields:
            target_fields[segment] = []

        target_fields[segment].append(f)
        

    data = []
    count = 0
    with open(hl7_file, 'r') as file:
            
        # read the whole file
        file_content = file.read()
            
        # next split the file_content by double newlines
        # the double newlines are of the format \r\n\r\n or \n\n, but never \r\r
        # we do not see double newlines within a message between segments, only \r\n, \r, or \n
        # note that some tools only accept \r as line terminator.  ours does not have this limitation.
        # approach for split is to convert \r\n to \n, then target \n\n
        # should be faster than using regex.
        messages = file_content.replace('\r\n', '\n').replace('\r', '\n').split('\n\n')
        # messages = message_separator.split(file_content)
            
        for msg in messages:
            if len(msg.strip()) <= 0:  # empty or whitespace-only chunk: skip silently
                log.debug(f"in file {hl7_file}: skipping blank chunk")
                continue
            
            # tokenize_hl7_message works has to split the segments anyways, so dont bother split then rejoin.
            # segs = segment_separator.split(msg)
            # hl7_msg = '\r'.join(segs)
            
            # parsed is the dict of segments.  segnames is name of hl7 segments.
            parsed, segnames = tokenize_hl7_message(msg)
            
            # first organize the parsed data
            omsg = HierarchicalMessage(parsed, segnames)
            
            # then extract the data and metadata and check
            if verify_message:
                try:
                    data_msg = hl7_data_factory(omsg)
                except ValueError as e:
                    log.error(f"in file {hl7_file}, message {count}: {e}")
                    continue
                
                if not isinstance(data_msg, HL7ADTData):
                    verify_result = _verify_hl7_msg(data_msg)
                    if len(verify_result['errs']) > 0:
                        log.error(f"Types: {verify_result['wavetypes']}:  {verify_result['errs']}")
                    if len(verify_result['warns']) > 0:
                        log.warning(f"Types: {verify_result['wavetypes']}:  {verify_result['warns']}")



            output = []
            
            msg_out = {}
            
            # first handle the OBR and OBX.
            if ('OBR' in target_fields) and ('OBX' not in target_fields):
                obrs = [obr['obr'] for obr in omsg.obrs]  # get just the obr text lines
                for obr in obrs:
                    obr_out = msg_out.copy()
                    for target_field in target_fields['OBR']:
                        field_str = _extract_field(obr, target_field)
                        obr_out[f'_OBR.{target_field}'] = field_str
                    output.append(obr_out)
            elif ('OBR' not in target_fields) and ('OBX' in target_fields):
                obxs = [obx for obr in omsg.obrs for obx in obr['obx']]  # get all the obx text lines
                for obx in obxs:
                    obx_out = msg_out.copy()
                    for target_field in target_fields['OBX']:
                        field_str = _extract_field(obx, target_field)
                        obx_out[f'_OBX.{target_field}'] = field_str
                    output.append(obx_out)
            elif ('OBR' in target_fields) and ('OBX' in target_fields):
                for obr in omsg.obrs:
                    obr_out = msg_out.copy()
                    # proccess OBR line
                    obr_str = obr['obr']
                    for target_field in target_fields['OBR']:
                        field_str = _extract_field(obr_str, target_field)
                        obr_out[f'_OBR.{target_field}'] = field_str
                    output.append(obr_out)
                    # process OBX lines
                    for obx in obr['obx']:
                        obx_out = obr_out.copy()
                        for target_field in target_fields['OBX']:
                            field_str = _extract_field(obx, target_field)
                            obx_out[f'_OBX.{target_field}'] = field_str
                        output.append(obx_out)

            # then iterate over target fields.
            for (name, ids) in target_fields.items():
                msg_out = {}
                if name in ['OBR', 'OBX']:
                    continue  # already processed above.
                
                # process the MSH/PID/PV1/EVN/PV2 parts first - single entry per message.
                if name in ['MSH']: # MSH is a bit special because of the field separator, so we need to handle it separately.
                    for target_field in ids:
                        if target_field is None:
                            field_str = _extract_field(omsg.msh, None)
                        elif target_field == 1:
                            field_str = FIELD_SEPARATOR
                        else:
                            field_str = _extract_field(omsg.msh, target_field - 1) # MSH_1 is the field separator so the actual list indices are shifted by -1
                        msg_out[f'{name}.{target_field}'] = field_str
                    output.append(msg_out)
                                    
                elif name in ['PID']:
                    for target_field in ids:
                        field_str = _extract_field(omsg.pid, target_field)
                        msg_out[f'{name}.{target_field}'] = field_str
                    output.append(msg_out)
                elif name in ['PV1']:
                    for target_field in ids:
                        field_str = _extract_field(omsg.pv1, target_field)
                        msg_out[f'{name}.{target_field}'] = field_str
                    output.append(msg_out)
                        
                else:
                    segments = omsg.all.get(name, None)

                    if segments is None or len(segments) == 0:  # there may be more than one.
                        continue
                    for segment in segments:
                        msg_out = {}  # one dict per repeated segment
                        for target_field in ids:
                            field_str = _extract_field(segment, target_field)
                            msg_out[f'{name}.{target_field}'] = field_str
                        output.append(msg_out)
                        
                
            for out in output:
                # make 1 string
                keys = sorted(out.keys())
                out_str = []
                for key in keys:
                    out_str.append(f"{key}:{out[key]}")
                data.append("\t".join(out_str))
                                            
                count += 1
    # log.debug(f"Read {count} HL7 messages with total of {len(data)} items from {hl7_file} (for MSH, PV1, PID, counts should be same)")

    return data


# update patient info in a database.
# frugal: REQ-020  stays are int64 epoch ns (ISS-120)
def update_patient_info(history: pd.DataFrame, current: pd.DataFrame, patient_ids: list):
    # database has columns: ['hospital', 'bed_unit', 'bed_id', 'pid', 'visit_id', 'first_name', 'last_name', 'middle_initial', 'start_t', 'end_t']

    # no patient infos: nothing changes.
    if len(patient_ids) == 0:
        hist = history if history is not None else _empty_patients()
        cur = current if (current is not None) else _empty_patients()
        return hist, {}, cur.reset_index(drop=True)

    # create the new patient list and merge with recent rows.  stays are epoch ns int64 (ISS-120), whatever the input.
    pid_df = _epoch_stays(pd.DataFrame(patient_ids))
    current = _epoch_stays(current)
    history = _epoch_stays(history)

    # from database, get the most recent rows for each bed.  note current may have more than 1 patient for a bed.  use just the latest.
    if (current is not None) and (not current.empty):
        merged = pd.concat([current, pid_df], ignore_index=True)
    else:
        merged = pid_df

    # group by hospital, bed_unit, bed_id, sort by time.
    grouped = merged.groupby(['hospital', 'bed_unit', 'bed_id'])

    filtered_rows = []
    for _, group in grouped:
        
        # sort by time
        group = group.sort_values('start_t')
        
        # check the number of unique patients.
        n_pids = group['pid'].nunique()
        # if there is only 1 patient, we are already keeping the oldest one, so are done.
        if n_pids == 1:
            # always keep the oldest one and the newest one.
            filtered_rows.append(group.iloc[[0]].copy())
            
        elif n_pids > 1:
            # now we need to scan and find the last entry for each patient, and first entry for each patient.
            pgroups = group.groupby('pid')
            first_entries = pgroups.nth(0).copy()
            # Shift start_t back by 1 row for each patient group
            
            first_entries['end_t'] = first_entries['start_t'].shift(-1, fill_value=missing_values[int]).values
            filtered_rows.append(first_entries)


    current = pd.concat(filtered_rows, ignore_index=True).sort_values('start_t')
    next = current.drop_duplicates(subset=['hospital', 'bed_unit', 'bed_id'], keep='last').reset_index(drop=True)
    history = pd.concat([history, current], ignore_index=True).sort_values('start_t')
    history = history.drop_duplicates(subset=['hospital', 'bed_unit', 'bed_id', 'pid', 'visit_id', 'start_t'], keep='last').reset_index(drop=True)

    current_dict = {}
    for row in current.itertuples():
        key = (row.hospital, row.bed_unit, row.bed_id)
        if key not in current_dict:
            current_dict[key] = []
            
        current_dict[key].append({'pid': row.pid, 
                                  'visit_id': row.visit_id, 
                                  'first_name': row.first_name, 
                                  'last_name': row.last_name, 
                                  'middle_initial': row.middle_initial,
                                  'start_t': row.start_t, 
                                  'end_t': row.end_t})
        
    return history, current_dict, next



#%%
def convert_msg_to_json(msg: str) -> str:
    # tokenize_hl7_message works has to split the segments anyways, so dont bother split then rejoin.
    # segs = segment_separator.split(msg)
    # hl7_msg = '\r'.join(segs)

    # parsed is the dict of segments.  segnames is name of hl7 segments.
    parsed, segnames = tokenize_hl7_message(msg)

    # first organize the parsed data
    omsg = HierarchicalMessage(parsed, segnames)

    try:
        data_msg = hl7_data_factory(omsg)
    except ValueError as e:
        raise ValueError(f"[ERROR] could not create data message from HL7 message type {omsg.msh[8]}") from e
    
    return data_msg.to_row_json(time_as_epoch=True)
        
