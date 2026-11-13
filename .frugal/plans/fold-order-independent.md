# Anchored DST fold resolution (REQ-020)

Trace: OBJ-001 > CAP-002 > REQ-020. Builds on DES-033 / ISS-123 (stateful fold resolution), DES-022 (offset
repair as data) and ISS-205 (state persists across take/flush). Independent of R1 (ISS-261): R1 keeps the visit
order (.frugal/plans/r1-redesign-1.md).

## Today

One TimeResolver per stream, fed in visit order (Session: MSH-7, EVN-2, then per OBR: OBR-7, OBR-8, OBX-14 rows).
A step back of more than `tz.ambiguous_walkback_minutes` (default 5) behind the last instant takes the second
occurrence; the state is then sticky. A cell's result depends on what was visited before it, and a delayed or
interleaved sender can flip the state for everyone.

## Owner decisions (2026-11-11)

- MSH-7 is the anchor. The Extractor always reads MSH-7 (one parse per message), whatever the binding.
- Session gets the same rule: new Session through PlanExtractor, and old Session (BedRowBuilder) too.
- The MSH flag is kept per sender (MSH-3/MSH-4), not per stream.
- When nothing resolves a time, use the first occurrence (as today), and count it.
- Device and HL7 server clocks are not assumed synchronized: content may run ahead of MSH-7 by a small tolerance.
- MSH-13 / MSH-10 carry no required sequential semantic. They are not used to decide.

## Rule, in order (first that applies wins)

1. **Explicit offset:** any time with +/-HHMM is exact and sets the message-local flag.
2. **Skip:** an MSH-7 more than the anchor window from every fold window means no content time near it can be
   ambiguous through the anchor. One check per message.
3. **Anchor (MSH-7) side:** per sender, in message order. A step back of about one fold length (60 min, 30 for
   half-hour zones), within the fold window, takes the second occurrence and sets the sender's sticky flag. Any
   other step back is out of order: counted, logged in debug, and not sticky.
4. **Content by anchor:** each content time takes the occurrence in (anchor − max delay, anchor + skew].
   - max delay ≤ fold length;
   - skew = the clock tolerance.

   Exactly one candidate qualifies, so the result is independent of order. Rows that cross the rollback inside a
   message (start 01:59:58, end 01:00:01) resolve per time.
5. **Content on its own:** applies when MSH-7 is missing, invalid, or farther than the max delay.
   - Message-local evidence: an end before its start, or a step back between starts, of about one fold length.
   - Otherwise the per-sender content flag: a step back of about one fold length from that sender's last content
     instant (waveform chunks, OBX-14 columns).
   - Needs the message's evidence first, so the affected cells are listed and patched at message end. This is
     rare: only near a fold with no usable anchor.
6. **Unresolved:** first occurrence; counter `fold_unresolved`. Example: one ADT admit time days before MSH-7.

Reject rolls back the resolver state by snapshot, as today.

## Profile data (tz.*)

| Key | Meaning |
|---|---|
| `fold_anchor_window_minutes` | how close to the rollback MSH-7 must be for rules 3–4 to engage |
| `max_message_delay_minutes` | content-to-MSH delay accepted by rule 4; at most one fold length |
| `ambiguous_walkback_minutes` | reused as the skew: how far content may run ahead of MSH-7 |
| `ambiguous_default` | first (default) or second, for rule 6 |

The start and end roles come from the field plan (OBR-7 start, OBR-8 end; a single time counts as start). They are
not hard-coded tags.

## Not in scope

- MSH-13/MSH-10 ordering: possible later, only under a profile flag that declares them monotonic.
- Devices that never switch DST, or switch late: DES-022 offset repair.

## Behaviour change and review

Fold-hour results change where visit order, an interleaved sender or a delayed message mattered. The
`extract.canon` and `session.canon` diffs go to the owner before re-baseline. BedRowBuilder changes in step, so
session_diff stays a zero-divergence check.

## Items

- DES-049: the rule above.
- ISS-267: anchor and content-by-anchor (rules 1–4, 6), MSH-7 always read, per-sender flag, profile keys,
  BedRowBuilder, canon re-baseline.
- ISS-268: content-on-its-own fallback (rule 5), depends on ISS-267.
- ISS-269: checks, counters and debug warnings (out of order, unresolved, end before start), depends on ISS-267.
