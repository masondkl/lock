#pragma once
#include "lock/types.h"
#include "lock/bench/declock_random.h"
#include "lock/bench/trace_profile.h"
namespace lock {
class LockPicker {
public:
    LockPicker(size_t locks, const std::string& distribution, uint64_t seed)
      : profile_(trace_profile(distribution)), rng_(seed, 0, locks) {
        rng_.init_zipfian(profile_.zipf);
    }
    LockId next() {
        rng_.next_uniform_long(); // Artifact draws for zero-percent locality before every request.
        const auto lock = rng_.next_zipfian();
        get_ = (rng_.next_uniform_long() % 100) < profile_.get_percent;
        return lock;
    }
    bool get() const { return get_; }
private:
    TraceProfile profile_;
    Random rng_;
    bool get_ = false;
};
}
