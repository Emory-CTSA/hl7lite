/* Benchmark number / time / equal-work hooks (ISS-289; the Python _bench module's former direct C++ calls). Not part of the hl7core
 * C ABI and not installed. Link hl7core_bench_c. Return codes are hl7c_status of hl7core_c.h. */
#ifndef HL7CORE_BENCH_EQ_C_H
#define HL7CORE_BENCH_EQ_C_H

#include <stdint.h>

#include "hl7core/cabi/hl7core_c.h"

#ifdef __cplusplus
extern "C" {
#endif

/* The f64 number engine over one OBX-5 text with single-ASCII separators comp / rep: writes the parsed numbers to out[0..cap)
 * and their count to *n. HL7C_E_RANGE when cap is too small; cap = len / 2 + 1 always suffices. */
hl7c_status hl7cb_decode_f64(const char* text, int64_t len, char comp, char rep, double* out, int64_t cap, int64_t* n);

/* The time parser (no tz block: offset-less text is UTC) over one text. *ok = 1 and *ns = the instant, or *ok = 0 and *ns = 0
 * (parse error, which includes an instant beyond int64 ns). */
hl7c_status hl7cb_epoch_ns(const char* text, int64_t len, int64_t* ns, int32_t* ok);

/* The equal-work route of the C++ runner (process_eq): parse, plan per OBX-5 of an OBX whose OBX-2 is NM or NA, the plan's number
 * engine. A handle is single-threaded; arrays stay valid until the next run or close. */
typedef struct hl7cb_eq hl7cb_eq;

#define HL7CB_EQ_F32 0 /* the array holds float32 */
#define HL7CB_EQ_F64 1 /* the array holds float64 */

hl7c_status hl7cb_eq_open(const char* profile_json, int64_t len, hl7cb_eq** out); /* HL7C_E_PROFILE when rejected */
void hl7cb_eq_close(hl7cb_eq* h);
/* *touched = bytes of every PID/PV1/OBR field; *tokens = 1 + '~' and '^' bytes per non-empty OBX-5; *arrays = decoded arrays in
 * message order. HL7C_E_PARSE when the message does not parse. */
hl7c_status hl7cb_eq_run(hl7cb_eq* h, const char* msg, int64_t len, uint64_t* touched, int64_t* tokens, int64_t* arrays);
/* Array i of the last run: *kind (HL7CB_EQ_*), *data (owned by the handle), *n elements. HL7C_E_RANGE when i is out of range. */
hl7c_status hl7cb_eq_array(const hl7cb_eq* h, int64_t i, int32_t* kind, const void** data, int64_t* n);

#ifdef __cplusplus
}
#endif
#endif
