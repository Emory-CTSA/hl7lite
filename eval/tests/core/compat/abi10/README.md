# Pinned ABI 10 baseline (ISS-186; ABI 10: REQ-084, DES-059)

`hl7core_c.h` and `hl7core/generated/records/hl7core_schema.h` here are frozen copies of the headers as ABI 10 shipped them (the
schema header sits at the path the public header includes, `hl7core/generated/records/hl7core_schema.h`). Never edit them.
ABI 10 added the ADT store: `hl7c_adt_store` (a table of C callbacks a caller implements), its records (`hl7c_text`,
`hl7c_adt_position`, `hl7c_adt_meta`, `hl7c_adt_group`, `hl7c_adt_bed`, `hl7c_adt_placement`, `hl7c_adt_closed`, `hl7c_adt_top`,
`hl7c_adt_sink`), `HL7C_E_STORE`, and `hl7c_session_attach_adt_store`, `_adt_save`, `_adt_load`, `_adt_position`,
`_set_adt_closed_window` with their site-extractor forms, and `hl7c_format_time` with `HL7C_TIME_*` (ISS-556; docs/ABI_CHANGES.md).
Re-pinned 2026-11-29 before ABI 10 shipped (owner: closed stays live in the store only): the table's closed-stay callbacks
(`put_closed(feed, ...)`, `find_closed`, `remove_closed`), `save_begin`'s prune bound, and the closed window setters. Re-pinned
again 2026-11-29 for the commit seq (`remove_closed` replaced by `rollback_closed`, `seq` in the position and meta; 0126fe4),
and again 2026-11-29 (ISS-551): the fold stream in the checkpoint (`hl7c_adt_time`, the table's `put_time`, the sink's `time`,
`hl7c_adt_meta.time_last` of type `hl7c_adt_time_last`), and again 2026-11-29 (ISS-552): the merge-group cap setters
(`hl7c_session_set_adt_max_groups` and the site-extractor form), and again 2026-11-29 (ISS-552 restart): `put_merge(feed, seq,
...)` and the table's `rollback_groups` (merge groups versioned by commit seq, rolled back by a writer's load). Each baseline directory holds its own old client and stand-ins, so an earlier ABI's
client stays as it was written:

- `compat_client.c`: built against ONLY this directory, run against the current library (ctest `abi_compat_abi10`): the ABI 9
  flows plus a checkpoint, load, failure, closed stays and detach through an ADT store written in C, and hl7c_format_time; `abi_surface_test compat` checks that
  everything declared here still exists unchanged in the live header and library exports (`abi_compat_abi10_surface`, negative
  test `abi_compat_abi10_detects_break`).
- `older_lib_shim.c`, `detect_client.c`, `stand_ins.cmake`: the live client's feature detection against stand-in older
  libraries (`abi_compat_older_library_detection`): an ABI 9 library (refused by version; no store calls), the ABI 10 shape, a
  non-hl7core module.

Pinning and skipping follow `../abi6/README.md`: CMake registers the `compat/abi*/` whose `HL7C_ABI_VERSION` equals the live one.
