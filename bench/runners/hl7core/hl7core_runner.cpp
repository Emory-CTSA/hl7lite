// hl7core hl7bench/1 runner: parses each record with the hl7core library; CLI, threading and report are harness.hpp.
#include <string>
#include <string_view>
#include <vector>

#include "../cpp/harness.hpp"
#include "hl7core/corpus.hpp"
#include "hl7core/message.hpp"
#include "hl7core/text.hpp"

#ifndef HL7CORE_RUNNER_FLAGS
#define HL7CORE_RUNNER_FLAGS ""
#endif

using hl7bench::Checks;
using sv = std::string_view;

static volatile double g_sink;

namespace {

struct Hl7coreRunner {
    static const char* name() { return "hl7core"; }
    static std::string version() {
        return "hl7core g++-" + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__) + " " + HL7CORE_RUNNER_FLAGS;
    }
    struct State { hl7core::Message msg; };  // one Message per worker, capacity reused across records
    struct File {
        hl7core::MappedFile map;
        bool open(const char* path) { return map.open(path); }
        // frugal: REQ-016
        void records(std::vector<sv>& out) {
            hl7core::RecordSplitter sp(map.view());
            sv r;
            while (sp.next(r)) out.push_back(r);
        }
    };

    // A record that fails to parse is an error (false, checks untouched); the rest of the stream still runs.
    // frugal: REQ-034
    // frugal: REQ-015
    static bool process(State& st, sv rec, bool extract, Checks& c) {
        const hl7core::Message& m = st.msg;
        if (!hl7core::parse(rec, st.msg).ok()) return false;
        double acc = 0;
        long obx = 0, val = 0;
        const std::size_t n = m.segment_count();
        for (std::size_t i = 0; i < n; ++i) {
            const sv name = m.segment_name(i);
            if (name == "OBX") {
                ++obx;
                const sv v = m.field(i, 5);
                if (!v.empty()) {
                    val += 1;
                    for (char ch : v) val += (ch == '~' || ch == '^');
                    if (extract) {
                        const sv type = m.field(i, 2);
                        if (type == "NM" || type == "NA") {
                            hl7core::for_each_number(v, m.separators(), [&](double d) { acc += d; });
                        } else {
                            hl7core::for_each_repetition(v, m.separators(), [&](sv rep) { acc += (double)rep.size(); });
                        }
                    }
                }
            } else if (extract && (name == "PID" || name == "PV1" || name == "OBR")) {
                const std::size_t fc = m.field_count(i);
                for (std::size_t f = 1; f <= fc; ++f) acc += (double)m.field(i, f).size();
            }
        }
        c.seg += (long)n; c.obx += obx; c.val += val;
        g_sink = g_sink + acc;
        return true;
    }
};

}  // namespace

int main(int argc, char** argv) { return hl7bench::run<Hl7coreRunner>(argc, argv); }
