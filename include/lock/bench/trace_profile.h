#pragma once
#include <cstddef>
#include <stdexcept>
#include <string>

namespace lock {
struct TraceProfile {
    size_t width;
    size_t key_bytes;
    unsigned get_percent;
    double zipf;
    size_t value_bytes() const { return width - key_bytes; }
};
inline TraceProfile trace_profile(const std::string& distribution) {
    if (distribution == "twitter14") return {414, 96, 65, 1.2959};
    if (distribution == "twitter53") return {9213, 36, 89, 1.2061};
    throw std::invalid_argument("unknown Twitter workload profile");
}
}

