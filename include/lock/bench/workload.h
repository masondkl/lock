#pragma once
#include "lock/types.h"
#include <cstddef>
#include <cstdint>
#include <random>
#include <optional>
#ifdef LOCK_TWITTER_KV
#include <declock_random.h>
#endif
#include <string>
namespace lock {
class LockPicker {
public:
    LockPicker(size_t locks, std::string distribution, uint64_t seed);
    LockId next();
    std::optional<bool> trace_get() const { return trace_get_; }
private:
    std::mt19937_64 rng_;
    std::discrete_distribution<uint32_t> zipf_;
    std::uniform_int_distribution<uint32_t> uniform_;
    bool use_zipf_ = false;
    std::optional<bool> trace_get_;
#ifdef LOCK_TWITTER_KV
    std::optional<Random> trace_rng_;
    unsigned trace_percent_ = 0;
#endif
};
} // namespace lock
