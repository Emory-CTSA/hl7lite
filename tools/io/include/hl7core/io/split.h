/* Buffer splitting for tests, tools and benchmarks (ISS-409): C entry point of hl7core_split (tools/io). Not part of libhl7core or
 * the hl7core C ABI (no hl7c_ prefix, not exported by libhl7core-c, not installed). Plain C: includes no other hl7core header. */
#ifndef HL7CORE_IO_SPLIT_H
#define HL7CORE_IO_SPLIT_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define HL7IO_SPLIT_AUTO 0  /* mllp when the first non-whitespace byte is 0x0B, else msh */
#define HL7IO_SPLIT_BLANK 1 /* records between runs of two or more line terminators */
#define HL7IO_SPLIT_MLLP 2  /* frames 0x0B ... 0x1C [0x0D]; a frame also ends at the next 0x0B or the end of the buffer */
#define HL7IO_SPLIT_MSH 3   /* a new message at every "MSH" that starts the buffer or a line */

typedef struct hl7io_split_stats {
  int64_t ignored_bytes;       /* mllp: bytes outside frames, CR and LF excluded */
  int64_t unterminated_frames; /* mllp: frames that did not end at 0x1C */
} hl7io_split_stats;

/* Message spans (offset, length) of buf[0..len). Writes the first cap spans into offsets/lengths and sets *n to the number of all spans
 * (cap 0: count only; offsets and lengths may then be NULL). stats may be NULL; otherwise it is overwritten.
 * Returns 0 ok, 1 bad argument (buf NULL with len != 0, len or cap < 0, offsets or lengths NULL with cap > 0, n NULL), 2 unknown mode. */
int32_t hl7io_split_buffer(const char* buf, int64_t len, int32_t mode, int64_t* offsets, int64_t* lengths, int64_t cap, int64_t* n,
                           hl7io_split_stats* stats);

#ifdef __cplusplus
}
#endif
#endif
