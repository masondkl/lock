#pragma once
#include <stdexcept>
#include <string>
namespace lock {
enum class Backend { Cas, Mu, Handoff, DecLock, ShiftLock };
inline bool uses_replicated_log(Backend backend) {
    return backend == Backend::Mu || backend == Backend::Handoff;
}
inline const char* backend_name(Backend backend) {
    switch (backend) {
    case Backend::Cas: return "cas";
    case Backend::Mu: return "mu";
    case Backend::Handoff: return "handoff";
    case Backend::DecLock: return "declock";
    case Backend::ShiftLock: return "shiftlock";
    }
    throw std::invalid_argument("unknown backend");
}
inline Backend parse_backend(const std::string& name) {
    if (name == "cas") return Backend::Cas;
    if (name == "mu") return Backend::Mu;
    if (name == "handoff") return Backend::Handoff;
    if (name == "declock") return Backend::DecLock;
    if (name == "shiftlock") return Backend::ShiftLock;
    throw std::invalid_argument("unknown backend: " + name);
}
} // namespace lock
