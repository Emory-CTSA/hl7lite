# Proposed issue status changes (not applied; evidence: overnight-verify.md and overnight-log.md)
Verified DONE: ISS-003 004 005 006 007 008 028 029 034 035 036 061 062 063 064 065 066 068 069 070 072 074 076 077 078 079 080 081 084 086 090 097 (+ tonight: 092 094 095 096 098 099 104)
Partial, keep open: ISS-009 (no Parquet/HDF5/SQL writers), ISS-085 (number_walk, see new ISS-106), ISS-093 (REQ-068 gap, ISS-107), ISS-103 (warnings fatal, ISS-110), ISS-091, ISS-100 (ISS-105)
Not done: ISS-010 (no shim), ISS-082 (no date32 engine)
Skipped by decision: ISS-087, ISS-101, ISS-102, ISS-022, ISS-023, ISS-067, ISS-088, ISS-089, ISS-083
Apply with: frugal issue set-status ISS-nnn <done-status per .frugal/config.toml>  (one per ID)
New items dry run: frugal items apply .frugal/plans/overnight-2026-10-28-items.json --by claude-code:sonnet-5-5 [--apply]
