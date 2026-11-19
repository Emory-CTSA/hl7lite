// The five delimiters of an HL7 v2 message (MSH-1 and MSH-2), a base header shared by the tokenizer (message.hpp) and the slicer
// (plan_routing.hpp) so neither depends on the other (R8, DES-041).
// MSH-2 of v2.7+ may carry a fifth character, the truncation character ('#'). It is deliberately not carried here (R13): it only
// marks a value cut by the sender, appears after the last character of that value, is never a delimiter the tokenizer or the
// slicer splits on, and is not escaped, so no scan depends on it. A truncated number or date decodes as `bad` (the '#' is not a
// digit). parse() accepts and ignores it.
#pragma once

namespace hl7core {

struct Separators {
  char field = '|';
  char comp = '^';
  char rep = '~';
  char esc = '\\';
  char sub = '&';
};

}  // namespace hl7core
