// The registered engines: every engine header and the Engines list (the only place engines are listed, over the EngineList
// of engine.hpp). Include this for Engines / engine_ops / engine_instantiated or for several engines; include one
// <name>_engine.hpp for one engine.
#pragma once

#include "hl7core/parse/dispatch/engines/cmp_engine.hpp"
#include "hl7core/parse/dispatch/engines/code_engine.hpp"
#include "hl7core/parse/dispatch/engines/dec_engine.hpp"
#include "hl7core/parse/dispatch/engines/dt_engine.hpp"
#include "hl7core/parse/dispatch/engines/engine.hpp"
#include "hl7core/parse/dispatch/engines/f32_engine.hpp"
#include "hl7core/parse/dispatch/engines/f64_engine.hpp"
#include "hl7core/parse/dispatch/engines/i64_engine.hpp"
#include "hl7core/parse/dispatch/engines/int_engine.hpp"
#include "hl7core/parse/dispatch/engines/tod_engine.hpp"

namespace hl7core {

// The registered engines (every id of engine_ids.yaml except none; a retired id, engine_ids.yaml `retired`, would have none).
using Engines = EngineList<I16, I32, I64, U16, U32, F32, F64, Dt, Dec, Tod, Code16, Cmp>;

inline const EngineOps* engine_ops(EngineId id) { return Engines::ops(id); }
inline bool engine_instantiated(EngineId id) { return Engines::has(id); }

static_assert(Engine<I16> && Engine<I32> && Engine<U16> && Engine<U32> && Engine<F32> && Engine<F64> && Engine<Dt> && Engine<Tod> && Engine<I64> && Engine<Dec> && Engine<Code16> && Engine<Code8> && Engine<Cmp>);

}  // namespace hl7core
