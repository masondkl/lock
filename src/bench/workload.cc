#include "lock/bench/workload.h"
#include <cmath>
#include <stdexcept>
#include <vector>
namespace lock {
LockPicker::LockPicker(size_t locks, std::string distribution, uint64_t seed)
    : rng_(seed), uniform_(0, static_cast<uint32_t>(locks - 1)) {
    if (locks == 0 || locks > 10000000)
        throw std::invalid_argument("invalid lock count");
#ifdef LOCK_TWITTER_KV
    if (distribution == "twitter14" || distribution == "twitter53") {
        if (locks != 100000) throw std::invalid_argument("Twitter profiles require 100,000 records");
        trace_percent_ = distribution == "twitter14" ? 65 : 89;
        trace_rng_.emplace(seed, 0, locks);
        trace_rng_->init_zipfian(distribution == "twitter14" ? 1.2959 : 1.2061);
        return;
    }
#endif
    double skew = 0.0;
    if (distribution == "zipf_0.5") skew = 0.5;
    else if (distribution == "zipf_0.99") skew = 0.99;
    else if (distribution != "uniform")
        throw std::invalid_argument("invalid lock distribution");
    if (skew > 0) {
        use_zipf_ = true;
        std::vector<double> weights(locks);
        for (size_t i = 0; i < locks; ++i)
            weights[i] = 1.0 / std::pow(static_cast<double>(i + 1), skew);
        zipf_ = std::discrete_distribution<uint32_t>(weights.begin(), weights.end());
    }
}
LockId LockPicker::next() {
#ifdef LOCK_TWITTER_KV
    if (trace_rng_) {
        trace_rng_->next_uniform_long(); // The artifact draws for locality even at zero percent.
        const auto key = trace_rng_->next_zipfian();
        trace_get_ = trace_rng_->next_uniform_long() % 100 < trace_percent_;
        return key;
    }
#endif
    return use_zipf_ ? zipf_(rng_) : uniform_(rng_);
}
} // namespace lock
